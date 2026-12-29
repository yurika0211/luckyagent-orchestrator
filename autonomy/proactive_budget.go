package autonomy

import (
	"errors"
	"fmt"
	"time"
)

var (
	// ErrTaskExpired indicates a proactive task passed its wall-clock validity window.
	ErrTaskExpired = errors.New("proactive task validity expired")
	// ErrBudgetExceeded indicates active time, token quota, or foreground reserve is exhausted.
	ErrBudgetExceeded = errors.New("proactive budget exceeded")
)

// BackgroundBudgetConfig configures shared, foreground-reserved, and background
// quotas alongside background concurrency limits. Zero values leave that limit unset.
type BackgroundBudgetConfig struct {
	SharedTokenHardCap       int
	ForegroundReservedTokens int
	BackgroundTokenCap       int
	BackgroundMaxConcurrency int
	TaskMaxTokens            int
	TaskMaxActiveTime        time.Duration
}

// ProactiveTaskOptions configures per-task wall-clock validity and budgets.
type ProactiveTaskOptions struct {
	DeliverySessionID string
	DeliveryScopeID   string
	ValidUntil        time.Time
	MaxTokens         int
	MaxActiveTime     time.Duration
}

// SetBackgroundBudget updates the queue's background budget and concurrency policy.
func (q *TaskQueue) SetBackgroundBudget(cfg BackgroundBudgetConfig) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if cfg.SharedTokenHardCap < 0 {
		cfg.SharedTokenHardCap = 0
	}
	if cfg.ForegroundReservedTokens < 0 {
		cfg.ForegroundReservedTokens = 0
	}
	if cfg.BackgroundTokenCap < 0 {
		cfg.BackgroundTokenCap = 0
	}
	if cfg.BackgroundMaxConcurrency < 0 {
		cfg.BackgroundMaxConcurrency = 0
	}
	if cfg.TaskMaxTokens < 0 {
		cfg.TaskMaxTokens = 0
	}
	if cfg.TaskMaxActiveTime < 0 {
		cfg.TaskMaxActiveTime = 0
	}
	q.bgBudget = cfg
}

// RecordForegroundTokens records foreground token consumption against the shared pool.
func (q *TaskQueue) RecordForegroundTokens(tokens int) {
	if tokens <= 0 {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.fgTokensUsed += tokens
}

// ForegroundTokensUsed returns cumulative foreground tokens recorded on the queue.
func (q *TaskQueue) ForegroundTokensUsed() int {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.fgTokensUsed
}

// AdmitProactiveCall atomically verifies wall-clock validity, active bounded
// operation time, per-task token cap, background sub-quota, and shared pool
// foreground reserve, reserving estimatedTokens on success.
func (q *TaskQueue) AdmitProactiveCall(taskID string, generation int64, estimatedTokens int, now time.Time) error {
	if estimatedTokens < 0 {
		return fmt.Errorf("estimated tokens must be non-negative")
	}
	if now.IsZero() {
		now = time.Now()
	}
	q.mu.Lock()
	defer q.mu.Unlock()

	t, ok := q.tasks[taskID]
	if !ok {
		return fmt.Errorf("task %s not found", taskID)
	}
	if generation <= 0 || generation != t.ExecutionGeneration {
		return fmt.Errorf("%w: stale execution generation %d", ErrStaleExecution, generation)
	}
	if t.State != TaskInProgress {
		return fmt.Errorf("task %s is not in progress (state: %s)", taskID, t.State)
	}
	if !t.ValidUntil.IsZero() && !now.Before(t.ValidUntil) {
		if err := q.expireProactiveLocked(t, now); err != nil {
			return err
		}
		return fmt.Errorf("%w: task %s expired at %s", ErrTaskExpired, taskID, t.ValidUntil.Format(time.RFC3339))
	}
	if err := q.checkProactiveAdmissionLocked(t, estimatedTokens); err != nil {
		return err
	}
	if q.bgReservedTokens == nil {
		q.bgReservedTokens = make(map[string]int)
	}
	q.bgReservedTokens[taskID] += estimatedTokens
	return nil
}

// FinishProactiveCall settles an already-started bounded call, recording active
// elapsed time and actual tokens (or conservatively falling back to reservedTokens
// when actualTokens <= 0). An already-started bounded operation is allowed to finish
// even if the task was suspended or expired while it was running.
func (q *TaskQueue) FinishProactiveCall(taskID string, generation int64, reservedTokens, actualTokens int, activeElapsed time.Duration) error {
	if reservedTokens < 0 {
		reservedTokens = 0
	}
	if actualTokens < 0 {
		actualTokens = 0
	}
	if activeElapsed < 0 {
		activeElapsed = 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()

	t, ok := q.tasks[taskID]
	if !ok {
		return fmt.Errorf("task %s not found", taskID)
	}
	if generation <= 0 || generation > t.ExecutionGeneration {
		return fmt.Errorf("%w: invalid execution generation %d", ErrStaleExecution, generation)
	}

	if q.bgReservedTokens != nil {
		cur := q.bgReservedTokens[taskID] - reservedTokens
		if cur <= 0 {
			delete(q.bgReservedTokens, taskID)
		} else {
			q.bgReservedTokens[taskID] = cur
		}
	}

	billed := actualTokens
	if billed == 0 {
		billed = reservedTokens
	}
	return q.updateLocked(taskID, func(next *QueueTask) error {
		next.TokensUsed += billed
		next.ExecutedNanos += int64(activeElapsed)
		return nil
	})
}

func isProactiveTask(t *QueueTask) bool {
	if t == nil {
		return false
	}
	if t.IntentSeq > 0 || t.Metadata[proposalMetadataKey] != "" {
		return true
	}
	for _, tag := range t.Tags {
		if tag == "proactive" {
			return true
		}
	}
	return false
}

func (q *TaskQueue) expireProactiveLocked(t *QueueTask, now time.Time) error {
	return q.updateLocked(t.ID, func(next *QueueTask) error {
		next.State = TaskExpired
		next.PauseReason = "validity expired"
		next.AssignedTo = ""
		next.LeaseOwner = ""
		next.LeaseExpiresAt = time.Time{}
		next.LastHeartbeatAt = time.Time{}
		next.StartedAt = time.Time{}
		next.CompletedAt = now
		if next.ExecutionGeneration > 0 {
			next.ExecutionGeneration++
		}
		return nil
	})
}

func (q *TaskQueue) canClaimProactiveLocked(t *QueueTask, now time.Time) bool {
	if q.bgBudget.BackgroundMaxConcurrency > 0 && q.inProgressProactiveCountLocked() >= q.bgBudget.BackgroundMaxConcurrency {
		return false
	}
	return q.checkProactiveAdmissionLocked(t, 0) == nil
}

func (q *TaskQueue) inProgressProactiveCountLocked() int {
	count := 0
	for _, t := range q.tasks {
		if t.State == TaskInProgress && isProactiveTask(t) {
			count++
		}
	}
	return count
}

func (q *TaskQueue) totalBackgroundTokensLocked() int {
	total := 0
	for _, t := range q.tasks {
		if isProactiveTask(t) {
			total += t.TokensUsed
		}
	}
	for _, r := range q.bgReservedTokens {
		total += r
	}
	return total
}

func (q *TaskQueue) checkProactiveAdmissionLocked(t *QueueTask, estimatedTokens int) error {
	maxActive := t.MaxActiveTimeNanos
	if maxActive <= 0 && q.bgBudget.TaskMaxActiveTime > 0 {
		maxActive = int64(q.bgBudget.TaskMaxActiveTime)
	}
	if maxActive > 0 && t.ExecutedNanos >= maxActive {
		return fmt.Errorf("%w: task active time %s reached limit %s", ErrBudgetExceeded, time.Duration(t.ExecutedNanos), time.Duration(maxActive))
	}

	taskReserved := q.bgReservedTokens[t.ID]
	taskMaxTokens := t.MaxTokens
	if taskMaxTokens <= 0 {
		taskMaxTokens = q.bgBudget.TaskMaxTokens
	}
	if taskMaxTokens > 0 && t.TokensUsed+taskReserved+estimatedTokens > taskMaxTokens {
		return fmt.Errorf("%w: task tokens %d+%d would exceed task limit %d", ErrBudgetExceeded, t.TokensUsed+taskReserved, estimatedTokens, taskMaxTokens)
	}

	bgTotal := q.totalBackgroundTokensLocked()
	if q.bgBudget.BackgroundTokenCap > 0 && bgTotal+estimatedTokens > q.bgBudget.BackgroundTokenCap {
		return fmt.Errorf("%w: background tokens %d+%d would exceed cap %d", ErrBudgetExceeded, bgTotal, estimatedTokens, q.bgBudget.BackgroundTokenCap)
	}

	if q.bgBudget.SharedTokenHardCap > 0 {
		sharedRemaining := q.bgBudget.SharedTokenHardCap - (q.fgTokensUsed + bgTotal)
		// Reject new background calls whenever remaining shared pool tokens are at
		// or below the configured foreground reserve floor (or this call would dip into it).
		if sharedRemaining <= q.bgBudget.ForegroundReservedTokens || sharedRemaining-estimatedTokens < q.bgBudget.ForegroundReservedTokens {
			return fmt.Errorf("%w: foreground reserve %d exhausted (shared remaining %d)", ErrBudgetExceeded, q.bgBudget.ForegroundReservedTokens, sharedRemaining)
		}
	}
	return nil
}
