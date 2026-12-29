package autonomy

import (
	"strings"
	"time"
)

// TaskDeliverySnapshot omits operation payloads and execution checkpoints. It
// is sufficient to project a small inbox from the durable queue on restart.
type TaskDeliverySnapshot struct {
	ID, Title, Result, ExecutionSessionID       string
	OriginSessionID, DeliverySessionID, ScopeID string
	State                                       TaskState
	OutcomeKind                                 string
	UpdatedAt                                   time.Time
	RunGeneration                               int64
	Verified, HasError, ObservedToolResult      bool
}

func (q *TaskQueue) DeliveryTasks() []TaskDeliverySnapshot {
	q.mu.RLock()
	defer q.mu.RUnlock()
	var out []TaskDeliverySnapshot
	for _, task := range q.tasks {
		if snapshot, ok := taskDeliverySnapshot(task); ok {
			out = append(out, snapshot)
		}
	}
	return out
}

func (q *TaskQueue) DeliveryTask(id string) (TaskDeliverySnapshot, bool) {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return taskDeliverySnapshot(q.tasks[id])
}

func taskDeliverySnapshot(task *QueueTask) (TaskDeliverySnapshot, bool) {
	if task == nil || task.Metadata["delegate_task_id"] != "" {
		return TaskDeliverySnapshot{}, false
	}
	origin := strings.TrimSpace(task.Metadata["parent_session_id"])
	target := task.DeliverySessionID
	if target == "" {
		// Explicit origin metadata predates delivery routing.
		target = origin
	}
	if target == "" {
		return TaskDeliverySnapshot{}, false
	}
	updated := task.UpdatedAt
	if updated.IsZero() {
		updated = task.CreatedAt
	}
	snapshot := TaskDeliverySnapshot{
		ID: task.ID, Title: task.Title, Result: task.Result, OriginSessionID: origin,
		ExecutionSessionID: task.SessionID, DeliverySessionID: target, ScopeID: task.DeliveryScopeID,
		State: task.State, OutcomeKind: task.OutcomeKind, UpdatedAt: updated,
		RunGeneration: max(task.ExecutionGeneration, int64(task.Attempts)),
		Verified:      task.Verified, HasError: strings.TrimSpace(task.Error) != "",
	}
	for _, op := range task.Operations {
		if op.State == "completed" && !op.Failed {
			snapshot.ObservedToolResult = true
			break
		}
	}
	return snapshot, true
}

// DeliveryByExecution resolves a worker conversation to its scoped task.
func (q *TaskQueue) DeliveryByExecution(id string) (TaskDeliverySnapshot, bool) {
	q.mu.RLock()
	defer q.mu.RUnlock()
	if id != "" {
		for _, task := range q.tasks {
			if task.SessionID == id {
				return taskDeliverySnapshot(task)
			}
		}
	}
	return TaskDeliverySnapshot{}, false
}
