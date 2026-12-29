// Package autonomy provides a native Agent Autonomy Kit for LuckyAgent.
// It enables proactive, self-directed agent work through:
//   - WorkerPool: goroutine-based concurrent agent execution
//   - TaskQueue: persistent priority task queue (Ready/InProgress/Blocked/Done)
//   - HeartbeatEngine: proactive heartbeat that does work, not just checks
//   - AutonomyKit: top-level orchestrator combining all components
package autonomy

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	utils "github.com/yurika0211/luckyagent-orchestrator/internal/fileutil"
)

// ---------------------------------------------------------------------------
// Task Queue
// ---------------------------------------------------------------------------

// TaskPriority represents task priority.
type TaskPriority int

const (
	PriorityLow TaskPriority = iota
	PriorityNormal
	PriorityHigh
	PriorityCritical
)

func (p TaskPriority) String() string {
	switch p {
	case PriorityLow:
		return "low"
	case PriorityNormal:
		return "normal"
	case PriorityHigh:
		return "high"
	case PriorityCritical:
		return "critical"
	default:
		return "unknown"
	}
}

// ParseTaskPriority parses a priority string.
func ParseTaskPriority(s string) TaskPriority {
	switch s {
	case "low":
		return PriorityLow
	case "high":
		return PriorityHigh
	case "critical":
		return PriorityCritical
	default:
		return PriorityNormal
	}
}

// TaskState represents the state of a task in the queue.
type TaskState string

const (
	TaskReady      TaskState = "ready"
	TaskInProgress TaskState = "in_progress"
	TaskBlocked    TaskState = "blocked"
	TaskSuspended  TaskState = "suspended"
	TaskExpired    TaskState = "expired"
	TaskDone       TaskState = "done"
)

// QueueTask represents a task in the autonomy task queue.
type QueueTask struct {
	SessionID          string    `json:"session_id,omitempty"`
	Attempts           int       `json:"attempts,omitempty"`
	BudgetStartAttempt int       `json:"budget_start_attempt,omitempty"`
	Retries            int       `json:"retries,omitempty"`
	Continuations      int       `json:"continuations,omitempty"`
	FirstStartedAt     time.Time `json:"first_started_at,omitempty"`
	// ExecutedNanos is active worker time; queue waits, backoff, and blocked
	// periods are intentionally excluded from the total execution budget.
	ExecutedNanos       int64             `json:"executed_nanos,omitempty"`
	ValidUntil          time.Time         `json:"valid_until,omitempty"`
	TokensUsed          int               `json:"tokens_used,omitempty"`
	MaxTokens           int               `json:"max_tokens,omitempty"`
	MaxActiveTimeNanos  int64             `json:"max_active_time_nanos,omitempty"`
	LeaseOwner          string            `json:"lease_owner,omitempty"`
	LeaseExpiresAt      time.Time         `json:"lease_expires_at,omitempty"`
	LastHeartbeatAt     time.Time         `json:"last_heartbeat_at,omitempty"`
	NextRunAt           time.Time         `json:"next_run_at,omitempty"`
	CheckpointAt        time.Time         `json:"checkpoint_at,omitempty"`
	Checkpoint          json.RawMessage   `json:"checkpoint,omitempty"`
	Operations          []Operation       `json:"operations,omitempty"`
	AcceptanceCriteria  []string          `json:"acceptance_criteria,omitempty"`
	Verified            bool              `json:"verified,omitempty"`
	Verification        string            `json:"verification,omitempty"`
	ID                  string            `json:"id"`
	Title               string            `json:"title"`
	Description         string            `json:"description,omitempty"`
	Priority            TaskPriority      `json:"priority"`
	State               TaskState         `json:"state"`
	AssignedTo          string            `json:"assigned_to,omitempty"` // worker ID
	BlockReason         string            `json:"block_reason,omitempty"`
	PauseReason         string            `json:"pause_reason,omitempty"`
	IntentSeq           int64             `json:"intent_seq,omitempty"`
	ExecutionGeneration int64             `json:"execution_generation,omitempty"`
	Result              string            `json:"result,omitempty"`
	Error               string            `json:"error,omitempty"`
	Tags                []string          `json:"tags,omitempty"`
	DeliverySessionID   string            `json:"delivery_session_id,omitempty"`
	DeliveryScopeID     string            `json:"delivery_scope_id,omitempty"`
	OutcomeKind         string            `json:"outcome_kind,omitempty"`
	Metadata            map[string]string `json:"metadata,omitempty"`
	CreatedAt           time.Time         `json:"created_at"`
	UpdatedAt           time.Time         `json:"updated_at,omitempty"`
	StartedAt           time.Time         `json:"started_at,omitempty"`
	CompletedAt         time.Time         `json:"completed_at,omitempty"`
}

// TaskQueue is a concurrent-safe, persistent task queue.
type TaskQueue struct {
	mu                 sync.RWMutex
	tasks              map[string]*QueueTask
	nextID             atomic.Int64
	persistPath        string
	policy             RunPolicy
	persistenceError   error
	sessionInitializer func(*QueueTask) (string, error)
	checkpointBytes    int64 // prefix committed by the queue snapshot
	checkpointLog      map[string]bool
	checkpointSeq      map[string]uint64
	checkpointSnapshot map[string]uint64
	checkpointAttempt  map[string]int
	checkpointGen      map[string]int64
	bgBudget           BackgroundBudgetConfig
	fgTokensUsed       int
	bgReservedTokens   map[string]int
}

type persistedTaskQueue struct {
	// nil is a legacy snapshot whose entire journal must be replayed.
	CheckpointBytes *int64      `json:"checkpoint_bytes,omitempty"`
	Version         int         `json:"version"`
	NextID          int64       `json:"next_id"`
	Tasks           []QueueTask `json:"tasks"`
}

// NewTaskQueue creates a new task queue.
func NewTaskQueue(bufferSize int) *TaskQueue {
	if bufferSize <= 0 {
		bufferSize = 64
	}
	return &TaskQueue{
		tasks:              make(map[string]*QueueTask, bufferSize),
		policy:             DefaultRunPolicy(),
		checkpointLog:      make(map[string]bool),
		checkpointSeq:      make(map[string]uint64),
		checkpointSnapshot: make(map[string]uint64),
		checkpointAttempt:  make(map[string]int),
		checkpointGen:      make(map[string]int64),
		bgReservedTokens:   make(map[string]int),
	}
}

// SetSessionInitializer provisions a conversation when work enters the queue,
// so queued tasks already have a usable conversation link before a worker is
// available. Existing ready tasks without a session are backfilled as well.
// The callback must not call back into this queue.
func (q *TaskQueue) SetSessionInitializer(fn func(*QueueTask) (string, error)) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.sessionInitializer = fn
	if fn == nil {
		return nil
	}
	for id, current := range q.tasks {
		if current.State != TaskReady || strings.TrimSpace(current.SessionID) != "" {
			continue
		}
		next := cloneTask(current)
		sessionID, err := fn(next)
		if err != nil {
			return fmt.Errorf("initialize queued task session: %w", err)
		}
		next.SessionID = strings.TrimSpace(sessionID)
		if next.SessionID == "" {
			return fmt.Errorf("initialize queued task session: empty session ID")
		}
		q.tasks[id] = next
	}
	return q.persistLocked()
}

// Add adds a new task to the queue.
func (q *TaskQueue) Add(title, description string, priority TaskPriority, tags []string) *QueueTask {
	task, _ := q.AddWithError(title, description, priority, tags)
	return task
}

// AddWithError adds a task and returns persistence errors to callers that need
// to surface operational failures.
func (q *TaskQueue) AddWithError(title, description string, priority TaskPriority, tags []string) (*QueueTask, error) {
	return q.AddWithMetadata(title, description, priority, tags, nil)
}

// AddWithMetadata adds a task with caller-supplied metadata.
func (q *TaskQueue) AddWithMetadata(title, description string, priority TaskPriority, tags []string, metadata map[string]string) (*QueueTask, error) {
	task, _, err := q.AddWithAcceptance(title, description, priority, tags, metadata, nil)
	return task, err
}

func (q *TaskQueue) AddWithAcceptance(title, description string, priority TaskPriority, tags []string, metadata map[string]string, criteria []string) (*QueueTask, bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if key := strings.TrimSpace(metadata["idempotency_key"]); key != "" {
		for _, existing := range q.tasks {
			if existing.Metadata["idempotency_key"] == key &&
				existing.Metadata["parent_session_id"] == metadata["parent_session_id"] {
				return cloneTask(existing), true, nil
			}
		}
	}
	task, err := q.addLocked(title, description, priority, tags, metadata, criteria, nil)
	if err != nil {
		return nil, false, err
	}
	return task, false, nil
}

func (q *TaskQueue) addLocked(title, description string, priority TaskPriority, tags []string, metadata map[string]string, criteria []string, initFn func(*QueueTask)) (*QueueTask, error) {
	meta := make(map[string]string, len(metadata))
	for k, v := range metadata {
		if strings.TrimSpace(k) == "" {
			continue
		}
		meta[k] = v
	}
	id := fmt.Sprintf("tq-%d", q.nextID.Add(1))
	now := time.Now()
	task := &QueueTask{
		ID:                 id,
		Title:              title,
		Description:        description,
		Priority:           priority,
		State:              TaskReady,
		Tags:               append([]string(nil), tags...),
		AcceptanceCriteria: append([]string(nil), criteria...),
		Metadata:           meta,
		DeliverySessionID:  strings.TrimSpace(meta["parent_session_id"]),
		CreatedAt:          now,
		UpdatedAt:          now,
	}
	if initFn != nil {
		initFn(task)
	}
	if q.sessionInitializer != nil {
		sessionID, err := q.sessionInitializer(cloneTask(task))
		if err != nil {
			return nil, fmt.Errorf("initialize queued task session: %w", err)
		}
		task.SessionID = strings.TrimSpace(sessionID)
		if task.SessionID == "" {
			return nil, fmt.Errorf("initialize queued task session: empty session ID")
		}
	}

	q.tasks[id] = task

	if err := q.persistLocked(); err != nil {
		delete(q.tasks, id)
		return nil, err
	}
	return cloneTask(task), nil
}

// Pull pulls the highest-priority ready task and marks it in-progress.
// Returns nil if no ready tasks.
func (q *TaskQueue) Pull(workerID string) *QueueTask {
	task, _ := q.claim(workerID, "")
	return task
}

// claim persists ownership before exposing work to a worker. A requested ID
// never accidentally claims another, higher-priority task.
func (q *TaskQueue) claim(workerID, taskID string) (*QueueTask, error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	now := time.Now()
	// Reclaim crashed workers after their lease expires while preserving the
	// checkpoint and operation ledger for the next attempt.
	for _, current := range q.tasks {
		if current.State != TaskInProgress || current.LeaseExpiresAt.IsZero() || now.Before(current.LeaseExpiresAt) {
			continue
		}
		if err := q.updateLocked(current.ID, func(next *QueueTask) error {
			next.State = TaskReady
			next.AssignedTo = ""
			next.LeaseOwner = ""
			next.LeaseExpiresAt = time.Time{}
			next.LastHeartbeatAt = time.Time{}
			next.StartedAt = time.Time{}
			if next.ExecutionGeneration > 0 {
				next.ExecutionGeneration++
			}
			next.Error = strings.TrimSpace(joinNonEmpty(next.Error, "worker lease expired; task requeued"))
			return nil
		}); err != nil {
			return nil, err
		}
	}
	var best *QueueTask
	for _, t := range q.tasks {
		if t.State != TaskReady || (taskID != "" && t.ID != taskID) || now.Before(t.NextRunAt) {
			continue
		}
		if isProactiveTask(t) && !t.ValidUntil.IsZero() && !now.Before(t.ValidUntil) {
			if err := q.expireProactiveLocked(t, now); err != nil {
				return nil, err
			}
			continue
		}
		if isProactiveTask(t) && !q.canClaimProactiveLocked(t, now) {
			continue
		}
		if reason := q.budgetExceeded(t, now); reason != "" {
			if err := q.updateLocked(t.ID, func(next *QueueTask) error {
				next.State, next.BlockReason, next.CompletedAt = TaskBlocked, reason, now
				return nil
			}); err != nil {
				return nil, err
			}
			continue
		}
		if best == nil || t.Priority > best.Priority || (t.Priority == best.Priority && t.CreatedAt.Before(best.CreatedAt)) {
			best = t
		}
	}

	if best == nil {
		return nil, nil
	}

	if err := q.updateLocked(best.ID, func(t *QueueTask) error {
		t.State, t.AssignedTo, t.StartedAt = TaskInProgress, workerID, now
		t.LeaseOwner = workerID
		t.LeaseExpiresAt = now.Add(q.policy.LeaseDuration)
		t.LastHeartbeatAt = now
		t.NextRunAt, t.CompletedAt = time.Time{}, time.Time{}
		t.BlockReason = ""
		t.Attempts++
		if t.FirstStartedAt.IsZero() {
			t.FirstStartedAt = now
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return cloneTask(q.tasks[best.ID]), nil
}

// PullChan returns a channel that yields ready tasks.
// Blocks until a task is available or context is cancelled.
func (q *TaskQueue) PullChan(ctx context.Context, workerID string) <-chan *QueueTask {
	out := make(chan *QueueTask, 1)
	go func() {
		defer close(out)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			if ctx.Err() != nil {
				return
			}
			if t, err := q.claim(workerID, ""); err != nil {
				return
			} else if t != nil {
				out <- t
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return out
}

// Complete marks a task as done.
func (q *TaskQueue) Complete(taskID, result string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	return q.updateLocked(taskID, func(t *QueueTask) error {
		if t.OutcomeKind == OutcomeCancelled {
			return fmt.Errorf("task %s is cancelled", taskID)
		}
		if strings.TrimSpace(result) == "" {
			return fmt.Errorf("completion requires an observed result")
		}
		switch t.State {
		case TaskInProgress:
			return fmt.Errorf("cannot manually complete a running task; block it first")
		case TaskSuspended, TaskExpired, TaskDone:
			return fmt.Errorf("cannot complete task %s in state %s", taskID, t.State)
		}
		for _, op := range t.Operations {
			if op.State == "started" {
				return fmt.Errorf("resolve operation %s before completing", op.ID)
			}
		}
		t.State, t.Result, t.CompletedAt = TaskDone, result, time.Now()
		t.AssignedTo, t.LeaseOwner = "", ""
		t.LeaseExpiresAt, t.LastHeartbeatAt = time.Time{}, time.Time{}
		t.Verified, t.Verification = true, "operator supplied completion result"
		t.OutcomeKind = ""
		return nil
	})
}

// Fail marks a task as failed (moves back to ready for retry, or blocked).
func (q *TaskQueue) Fail(taskID, errMsg string, retry bool) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	return q.updateLocked(taskID, func(t *QueueTask) error {
		if t.State == TaskSuspended || t.State == TaskExpired || t.State == TaskDone || t.OutcomeKind == OutcomeCancelled {
			return fmt.Errorf("cannot fail task %s in state %s", taskID, t.State)
		}
		t.Error, t.AssignedTo = errMsg, ""
		t.LeaseOwner, t.LeaseExpiresAt, t.LastHeartbeatAt = "", time.Time{}, time.Time{}
		t.StartedAt = time.Time{}
		if t.ExecutionGeneration > 0 {
			t.ExecutionGeneration++
		}
		t.Retries++
		if retry && t.Retries <= q.policy.MaxRetries {
			t.State = TaskReady
			t.NextRunAt = time.Now().Add(q.policy.RetryInitial)
		} else {
			t.State, t.BlockReason, t.CompletedAt = TaskBlocked, errMsg, time.Now()
		}
		return nil
	})
}

// Block marks a task as blocked.
func (q *TaskQueue) Block(taskID, reason string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	return q.updateLocked(taskID, func(t *QueueTask) error {
		if t.State == TaskSuspended || t.State == TaskExpired || t.State == TaskDone || t.OutcomeKind == OutcomeCancelled {
			return fmt.Errorf("cannot block task %s in state %s", taskID, t.State)
		}
		t.State, t.BlockReason, t.AssignedTo = TaskBlocked, reason, ""
		t.LeaseOwner, t.LeaseExpiresAt, t.LastHeartbeatAt = "", time.Time{}, time.Time{}
		t.StartedAt = time.Time{}
		if t.ExecutionGeneration > 0 {
			t.ExecutionGeneration++
		}
		return nil
	})
}

// Unblock moves a blocked task back to ready.
func (q *TaskQueue) Unblock(taskID string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	return q.updateLocked(taskID, func(t *QueueTask) error {
		if t.State != TaskBlocked || t.OutcomeKind == OutcomeCancelled {
			return fmt.Errorf("task %s is not blocked", taskID)
		}
		for _, op := range t.Operations {
			if op.State == "started" {
				return fmt.Errorf("resolve operation %s before unblocking", op.ID)
			}
		}
		t.State, t.BlockReason, t.Error = TaskReady, "", ""
		t.OutcomeKind = ""
		t.NextRunAt, t.CompletedAt = time.Time{}, time.Time{}
		// Explicit intervention invalidates the old claim, but active-time and
		// slice budgets remain consumed; checkpoints survive.
		t.Attempts++
		if t.ExecutionGeneration > 0 {
			t.ExecutionGeneration++
		}
		t.Retries = 0
		t.AssignedTo = ""
		t.LeaseOwner = ""
		t.LeaseExpiresAt = time.Time{}
		t.LastHeartbeatAt = time.Time{}
		return nil
	})
}

// Get retrieves a task by ID.
func (q *TaskQueue) Get(taskID string) (*QueueTask, bool) {
	q.mu.RLock()
	defer q.mu.RUnlock()

	t, ok := q.tasks[taskID]
	if !ok {
		return nil, false
	}
	return cloneTask(t), true
}

// ListByState lists tasks filtered by state.
func (q *TaskQueue) ListByState(state TaskState) []*QueueTask {
	q.mu.RLock()
	defer q.mu.RUnlock()

	var result []*QueueTask
	for _, t := range q.tasks {
		if t.State == state {
			result = append(result, cloneTask(t))
		}
	}
	return result
}

// ListAll lists all tasks.
func (q *TaskQueue) ListAll() []*QueueTask {
	q.mu.RLock()
	defer q.mu.RUnlock()

	result := make([]*QueueTask, 0, len(q.tasks))
	for _, t := range q.tasks {
		result = append(result, cloneTask(t))
	}
	return result
}

// Stats returns queue statistics.
func (q *TaskQueue) Stats() (ready, inProgress, blocked, done int) {
	q.mu.RLock()
	defer q.mu.RUnlock()

	for _, t := range q.tasks {
		switch t.State {
		case TaskReady:
			ready++
		case TaskInProgress:
			inProgress++
		case TaskBlocked:
			blocked++
		case TaskDone:
			done++
		}
	}
	return
}

// ProactiveStats returns suspended and expired task counts.
func (q *TaskQueue) ProactiveStats() (suspended, expired int) {
	q.mu.RLock()
	defer q.mu.RUnlock()

	for _, t := range q.tasks {
		switch t.State {
		case TaskSuspended:
			suspended++
		case TaskExpired:
			expired++
		}
	}
	return
}

// CleanDone removes completed tasks older than the given duration.
func (q *TaskQueue) CleanDone(olderThan time.Duration) int {
	q.mu.Lock()
	defer q.mu.Unlock()

	now := time.Now()
	removed := 0
	for id, t := range q.tasks {
		if t.State == TaskDone && !t.CompletedAt.IsZero() && now.Sub(t.CompletedAt) > olderThan {
			delete(q.tasks, id)
			removed++
		}
	}
	_ = q.persistLocked()
	return removed
}

// EnablePersistence loads queue state from path and persists subsequent
// mutations. In-progress tasks from a previous process are restored as ready so
// they can be retried instead of remaining stuck forever.
func (q *TaskQueue) EnablePersistence(path string) (int, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return 0, nil
	}

	data, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		loadErr := fmt.Errorf("read autonomy queue store: %w", err)
		q.mu.Lock()
		q.persistenceError = loadErr
		q.mu.Unlock()
		return 0, loadErr
	}

	q.mu.Lock()
	defer q.mu.Unlock()
	q.persistPath = path
	q.checkpointBytes = 0
	q.checkpointLog = make(map[string]bool)
	q.checkpointSeq = make(map[string]uint64)
	q.checkpointSnapshot = make(map[string]uint64)
	q.checkpointAttempt = make(map[string]int)
	q.checkpointGen = make(map[string]int64)

	if os.IsNotExist(err) {
		q.persistenceError = nil
		return 0, nil
	}

	var state persistedTaskQueue
	if err := json.Unmarshal(data, &state); err != nil {
		q.persistenceError = fmt.Errorf("parse autonomy queue store: %w", err)
		return 0, q.persistenceError
	}
	if state.Version != 1 {
		q.persistenceError = fmt.Errorf("unsupported autonomy queue version %d", state.Version)
		return 0, q.persistenceError
	}
	q.persistenceError = nil

	q.tasks = make(map[string]*QueueTask, len(state.Tasks))

	maxID := state.NextID
	for _, stored := range state.Tasks {
		task := stored
		if strings.TrimSpace(task.ID) == "" {
			continue
		}
		if task.Metadata == nil {
			task.Metadata = make(map[string]string)
		}
		q.tasks[task.ID] = &task
		if n := parseTaskNumericID(task.ID); n > maxID {
			maxID = n
		}
	}
	if err := q.replayCheckpointEventsLocked(state.CheckpointBytes); err != nil {
		q.persistenceError = err
		return 0, err
	}
	for _, task := range q.tasks {
		if task.State == TaskInProgress {
			task.State = TaskReady
			task.AssignedTo = ""
			task.LeaseOwner = ""
			task.LeaseExpiresAt = time.Time{}
			task.LastHeartbeatAt = time.Time{}
			task.StartedAt = time.Time{}
			if task.ExecutionGeneration > 0 {
				task.ExecutionGeneration++
			}
			task.Error = strings.TrimSpace(joinNonEmpty(task.Error, "restored from interrupted autonomy run"))
		}
		if task.State == TaskSuspended || task.State == TaskExpired {
			task.AssignedTo = ""
			task.LeaseOwner = ""
			task.LeaseExpiresAt = time.Time{}
			task.LastHeartbeatAt = time.Time{}
			task.StartedAt = time.Time{}
		}
	}
	q.nextID.Store(maxID)

	if err := q.persistLocked(); err != nil {
		return len(q.tasks), err
	}
	return len(q.tasks), nil
}

// RenewLease extends the active worker lease without changing task state.
// An expired or stale owner cannot revive a claim after it is reclaimed.
func (q *TaskQueue) RenewLease(taskID, workerID string) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := time.Now()
	return q.updateLocked(taskID, func(t *QueueTask) error {
		if t.State != TaskInProgress || t.LeaseOwner != workerID || t.AssignedTo != workerID {
			return ErrStaleExecution
		}
		t.LastHeartbeatAt = now
		t.LeaseExpiresAt = now.Add(q.policy.LeaseDuration)
		return nil
	})
}

// RenewLeaseForExecution extends the active worker lease only when the owner,
// attempt, and execution generation all still match the current claim.
func (q *TaskQueue) RenewLeaseForExecution(taskID, workerID string, attempt int, generation int64) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := time.Now()
	return q.updateLocked(taskID, func(t *QueueTask) error {
		if t.State != TaskInProgress || t.LeaseOwner != workerID || t.AssignedTo != workerID || t.Attempts != attempt || t.ExecutionGeneration != generation {
			return ErrStaleExecution
		}
		t.LastHeartbeatAt = now
		t.LeaseExpiresAt = now.Add(q.policy.LeaseDuration)
		return nil
	})
}

// PersistencePath returns the queue store path, if persistence is enabled.
func (q *TaskQueue) PersistencePath() string {
	if q == nil {
		return ""
	}
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.persistPath
}

func (q *TaskQueue) PersistenceError() error {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.persistenceError
}

// Persist flushes the current queue state.
func (q *TaskQueue) Persist() error {
	if q == nil {
		return nil
	}
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.persistLocked()
}

func (q *TaskQueue) persistLocked() error { return q.writeSnapshotLocked(false) }

func (q *TaskQueue) writeSnapshotLocked(inline bool) error {
	if q.persistenceError != nil {
		return q.persistenceError
	}
	if q == nil || strings.TrimSpace(q.persistPath) == "" {
		return nil
	}

	tasks := make([]QueueTask, 0, len(q.tasks))
	for _, t := range q.tasks {
		if t == nil {
			continue
		}
		cp := *t
		canElideCheckpoint := !inline && q.checkpointLog[t.ID] &&
			q.checkpointSnapshot[t.ID] != q.checkpointSeq[t.ID] &&
			q.checkpointAttempt[t.ID] == t.Attempts &&
			q.checkpointGen[t.ID] == t.ExecutionGeneration
		if canElideCheckpoint {
			cp.Checkpoint = nil
		}
		tasks = append(tasks, cp)
	}
	sort.Slice(tasks, func(i, j int) bool {
		return tasks[i].ID < tasks[j].ID
	})

	committed := q.checkpointBytes
	if inline {
		committed = 0
	}
	state := persistedTaskQueue{
		CheckpointBytes: &committed,
		Version:         1,
		NextID:          q.nextID.Load(),
		Tasks:           tasks,
	}
	// Whitespace is not part of the version-1 snapshot contract. Compact JSON
	// avoids repeatedly expanding embedded checkpoints while holding the lock.
	data, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("marshal autonomy queue store: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(q.persistPath), 0o700); err != nil {
		return fmt.Errorf("create autonomy queue store dir: %w", err)
	}
	err = utils.WriteFileAtomic(q.persistPath, data, 0o600)
	// Directory sync can fail after rename. Do not let a caller roll back
	// in-memory state and overwrite a prefix that may already be committed.
	if err != nil {
		if current, readErr := os.ReadFile(q.persistPath); readErr == nil && bytes.Equal(current, data) {
			q.persistenceError = fmt.Errorf("snapshot commit uncertain, reopen queue: %w", err)
			return q.persistenceError
		}
	}
	return err
}

const checkpointSnapshotInterval = 32

type checkpointEvent struct {
	TaskID     string
	Attempt    int
	Generation int64 `json:",omitempty"`
	Sequence   uint64
	Data       string
}

func (q *TaskQueue) checkpointEventsPath() string {
	if q == nil || strings.TrimSpace(q.persistPath) == "" {
		return ""
	}
	return q.persistPath + ".checkpoint-events.jsonl"
}

func encodeCheckpointEvent(data []byte) (string, error) {
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	if _, err := writer.Write(data); err != nil {
		_ = writer.Close()
		return "", err
	}
	if err := writer.Close(); err != nil {
		return "", err
	}
	return base64.RawStdEncoding.EncodeToString(compressed.Bytes()), nil
}

func decodeCheckpointEvent(data string) ([]byte, error) {
	compressed, err := base64.RawStdEncoding.DecodeString(data)
	if err != nil {
		return nil, err
	}
	reader, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	return io.ReadAll(reader)
}

func (q *TaskQueue) saveCheckpointLocked(taskID string, current *QueueTask, data []byte) error {
	if q.checkpointLog == nil {
		q.checkpointLog = make(map[string]bool)
	}
	if q.checkpointSeq == nil {
		q.checkpointSeq = make(map[string]uint64)
	}
	if q.checkpointSnapshot == nil {
		q.checkpointSnapshot = make(map[string]uint64)
	}
	if q.checkpointAttempt == nil {
		q.checkpointAttempt = make(map[string]int)
	}
	if q.checkpointGen == nil {
		q.checkpointGen = make(map[string]int64)
	}
	if q.persistenceError != nil {
		return q.persistenceError
	}
	previousBytes := q.checkpointBytes
	previousLog := q.checkpointLog[taskID]
	previousSequence := q.checkpointSeq[taskID]
	previousSnapshot := q.checkpointSnapshot[taskID]
	previousAttempt := q.checkpointAttempt[taskID]
	previousGen := q.checkpointGen[taskID]
	if err := q.appendCheckpointEventLocked(current, data); err != nil {
		return err
	}
	err := q.updateLocked(taskID, func(t *QueueTask) error {
		t.Checkpoint = append(json.RawMessage(nil), data...)
		t.CheckpointAt = time.Now()
		return nil
	})
	if err != nil {
		q.checkpointBytes = previousBytes
		q.checkpointLog[taskID] = previousLog
		q.checkpointSeq[taskID] = previousSequence
		q.checkpointSnapshot[taskID] = previousSnapshot
		q.checkpointAttempt[taskID] = previousAttempt
		q.checkpointGen[taskID] = previousGen
	}
	return err
}

func (q *TaskQueue) appendCheckpointEventLocked(task *QueueTask, data []byte) error {
	path := q.checkpointEventsPath()
	if path == "" {
		return nil
	}
	encoded, err := encodeCheckpointEvent(data)
	if err != nil {
		return fmt.Errorf("compress checkpoint event: %w", err)
	}
	event, err := json.Marshal(checkpointEvent{
		TaskID:     task.ID,
		Attempt:    task.Attempts,
		Generation: task.ExecutionGeneration,
		Sequence:   q.checkpointSeq[task.ID] + 1,
		Data:       encoded,
	})
	if err != nil {
		return fmt.Errorf("marshal checkpoint event: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("create checkpoint event dir: %w", err)
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("open checkpoint event log: %w", err)
	}
	// The fsynced journal can contain an uncommitted suffix after a
	// failed snapshot or a crash. Only the published prefix may survive.
	size, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return fmt.Errorf("stat checkpoint log: %w", err)
	}
	if size.Size() < q.checkpointBytes {
		_ = file.Close()
		return fmt.Errorf("checkpoint log shorter than committed prefix: %d < %d", size.Size(), q.checkpointBytes)
	}
	if size.Size() > q.checkpointBytes {
		// Before discarding a suffix, verify the disk snapshot still agrees.
		// A second opener may already have published a newer prefix.
		raw, readErr := os.ReadFile(q.persistPath)
		var state struct {
			CheckpointBytes *int64 `json:"checkpoint_bytes"`
		}
		if readErr != nil || json.Unmarshal(raw, &state) != nil || state.CheckpointBytes == nil || *state.CheckpointBytes != q.checkpointBytes {
			_ = file.Close()
			return fmt.Errorf("cannot confirm checkpoint prefix, reopen queue")
		}
		if err := file.Truncate(q.checkpointBytes); err != nil {
			_ = file.Close()
			return fmt.Errorf("discard uncommitted checkpoint tail: %w", err)
		}
	}
	if _, err := file.WriteAt(append(event, '\n'), q.checkpointBytes); err != nil {
		_ = file.Close()
		return fmt.Errorf("append checkpoint event: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("sync checkpoint event: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close checkpoint event log: %w", err)
	}
	q.checkpointBytes += int64(len(event)) + 1
	sequence := q.checkpointSeq[task.ID] + 1
	q.checkpointSeq[task.ID] = sequence
	q.checkpointLog[task.ID] = true
	q.checkpointAttempt[task.ID] = task.Attempts
	q.checkpointGen[task.ID] = task.ExecutionGeneration
	if sequence%checkpointSnapshotInterval == 0 {
		q.checkpointSnapshot[task.ID] = sequence
	}
	return nil
}

func (q *TaskQueue) replayCheckpointEventsLocked(committed *int64) error {
	if committed != nil {
		if *committed < 0 {
			return fmt.Errorf("negative committed checkpoint length")
		}
		if *committed == 0 {
			return nil
		}
	}
	path := q.checkpointEventsPath()
	if path == "" {
		return nil
	}
	file, err := os.Open(path)
	if os.IsNotExist(err) && committed == nil {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open checkpoint event log: %w", err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return fmt.Errorf("stat checkpoint log: %w", err)
	}
	limit := info.Size()
	if committed != nil {
		if limit < *committed {
			return fmt.Errorf("checkpoint log shorter than committed prefix: %d < %d", limit, *committed)
		}
		limit = *committed
	}
	q.checkpointBytes = limit
	scanner := bufio.NewScanner(io.LimitReader(file, limit))
	scanner.Buffer(make([]byte, 64*1024), 64*1024*1024)
	for scanner.Scan() {
		var event checkpointEvent
		if err := json.Unmarshal(scanner.Bytes(), &event); err != nil {
			return fmt.Errorf("parse checkpoint event: %w", err)
		}
		task, ok := q.tasks[event.TaskID]
		if !ok || event.Sequence <= q.checkpointSeq[event.TaskID] || event.Attempt != task.Attempts || event.Generation != task.ExecutionGeneration {
			continue
		}
		checkpoint, err := decodeCheckpointEvent(event.Data)
		if err != nil {
			return fmt.Errorf("decode checkpoint event %s/%d: %w", event.TaskID, event.Sequence, err)
		}
		if !json.Valid(checkpoint) {
			return fmt.Errorf("checkpoint event %s/%d is invalid JSON", event.TaskID, event.Sequence)
		}
		task.Checkpoint = append(json.RawMessage(nil), checkpoint...)
		q.checkpointSeq[event.TaskID] = event.Sequence
		q.checkpointLog[event.TaskID] = true
		q.checkpointAttempt[event.TaskID] = event.Attempt
		q.checkpointGen[event.TaskID] = event.Generation
		if event.Sequence%checkpointSnapshotInterval == 0 {
			q.checkpointSnapshot[event.TaskID] = event.Sequence
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read checkpoint event log: %w", err)
	}
	return nil
}

func parseTaskNumericID(id string) int64 {
	n, err := strconv.ParseInt(strings.TrimPrefix(id, "tq-"), 10, 64)
	if err != nil {
		return 0
	}
	return n
}

func joinNonEmpty(parts ...string) string {
	kept := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			kept = append(kept, part)
		}
	}
	return strings.Join(kept, "; ")
}
