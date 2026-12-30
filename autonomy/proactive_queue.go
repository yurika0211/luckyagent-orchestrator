package autonomy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

const proposalMetadataKey = "proposal_id"

// SubmitProactive enqueues one task for a research proposal.
// Repeating the same proposal id returns the existing task without waking
// suspended or expired tasks and without colliding with non-proactive tasks.
func (q *TaskQueue) SubmitProactive(proposalID, title, description string, intentSeq int64) (*QueueTask, bool, error) {
	return q.SubmitProactiveWithOptions(proposalID, title, description, intentSeq, ProactiveTaskOptions{})
}

// SubmitProactiveWithOptions enqueues one task for a research proposal with
// explicit validity and budget limits.
func (q *TaskQueue) SubmitProactiveWithOptions(proposalID, title, description string, intentSeq int64, opts ProactiveTaskOptions) (*QueueTask, bool, error) {
	proposalID = strings.TrimSpace(proposalID)
	if proposalID == "" {
		return nil, false, fmt.Errorf("proposal id is required")
	}
	if intentSeq <= 0 {
		return nil, false, fmt.Errorf("intent_seq must be positive")
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	for _, existing := range q.tasks {
		if existing.Metadata[proposalMetadataKey] == proposalID {
			return cloneTask(existing), true, nil
		}
	}

	task, err := q.addLocked(title, description, PriorityNormal, []string{"proactive"}, map[string]string{
		proposalMetadataKey: proposalID,
		"intent_seq":        fmt.Sprintf("%d", intentSeq),
	}, nil, func(t *QueueTask) {
		t.IntentSeq = intentSeq
		t.DeliverySessionID = opts.DeliverySessionID
		t.DeliveryScopeID = opts.DeliveryScopeID
		t.ExecutionGeneration = 1
		if !opts.ValidUntil.IsZero() {
			t.ValidUntil = opts.ValidUntil
		}
		if opts.MaxTokens > 0 {
			t.MaxTokens = opts.MaxTokens
		}
		if opts.MaxActiveTime > 0 {
			t.MaxActiveTimeNanos = int64(opts.MaxActiveTime)
		}
	})
	if err != nil {
		return nil, false, err
	}
	return task, false, nil
}

// SuspendProactive pauses a task until an explicit resume supplies a strictly
// newer intent sequence. Claim, heartbeat, normal retries, and process restart
// do not move a suspended task back to ready.
func (q *TaskQueue) SuspendProactive(taskID, reason string, intentSeq int64) error {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return fmt.Errorf("pause reason is required")
	}
	if intentSeq <= 0 {
		return fmt.Errorf("intent_seq must be positive")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.updateLocked(taskID, func(t *QueueTask) error {
		if t.State == TaskDone || t.State == TaskExpired || t.OutcomeKind == OutcomeCancelled {
			return fmt.Errorf("task %s cannot be suspended from %s", taskID, t.State)
		}
		if intentSeq < t.IntentSeq {
			return fmt.Errorf("suspend intent_seq %d must be >= current %d", intentSeq, t.IntentSeq)
		}
		t.State = TaskSuspended
		t.PauseReason = reason
		t.IntentSeq = intentSeq
		t.ExecutionGeneration++
		t.AssignedTo = ""
		t.LeaseOwner = ""
		t.LeaseExpiresAt = time.Time{}
		t.LastHeartbeatAt = time.Time{}
		t.StartedAt = time.Time{}
		return nil
	})
}

// ResumeProactive continues the same task only when the caller supplies an
// intent sequence strictly greater than the one recorded on the task and the
// wall-clock validity window has not elapsed.
func (q *TaskQueue) ResumeProactive(taskID string, intentSeq int64) error {
	return q.ResumeProactiveAt(taskID, intentSeq, time.Now())
}

// ResumeProactiveAt is ResumeProactive evaluated at a caller-supplied clock.
func (q *TaskQueue) ResumeProactiveAt(taskID string, intentSeq int64, now time.Time) error {
	if intentSeq <= 0 {
		return fmt.Errorf("intent_seq must be positive")
	}
	if now.IsZero() {
		now = time.Now()
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if current, ok := q.tasks[taskID]; ok && current.State == TaskSuspended && !current.ValidUntil.IsZero() && !now.Before(current.ValidUntil) {
		if err := q.expireProactiveLocked(current, now); err != nil {
			return err
		}
		return fmt.Errorf("%w: task %s validity expired", ErrTaskExpired, taskID)
	}
	return q.updateLocked(taskID, func(t *QueueTask) error {
		if t.State != TaskSuspended {
			return fmt.Errorf("task %s is not suspended", taskID)
		}
		if intentSeq <= t.IntentSeq {
			return fmt.Errorf("resume intent_seq %d must be greater than %d", intentSeq, t.IntentSeq)
		}
		for _, op := range t.Operations {
			if op.State == "started" {
				return fmt.Errorf("resolve operation %s before resuming", op.ID)
			}
		}
		t.State = TaskReady
		t.IntentSeq = intentSeq
		t.PauseReason = ""
		t.NextRunAt = time.Time{}
		t.AssignedTo = ""
		t.LeaseOwner = ""
		t.LeaseExpiresAt = time.Time{}
		t.LastHeartbeatAt = time.Time{}
		t.StartedAt = time.Time{}
		t.ExecutionGeneration++
		return nil
	})
}

// CommitProactiveGeneration persists a checkpoint for a running proactive task
// only when the task is in progress and the caller's execution generation
// matches the task's current generation.
func (q *TaskQueue) CommitProactiveGeneration(taskID string, generation int64, checkpoint []byte) error {
	if len(bytes.TrimSpace(checkpoint)) == 0 || !json.Valid(checkpoint) {
		return fmt.Errorf("invalid checkpoint JSON")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	current, ok := q.tasks[taskID]
	if !ok {
		return fmt.Errorf("task %s not found", taskID)
	}
	if generation <= 0 || generation != current.ExecutionGeneration {
		return fmt.Errorf("%w: stale execution generation %d", ErrStaleExecution, generation)
	}
	if current.State != TaskInProgress {
		return fmt.Errorf("task %s is not in progress (state: %s)", taskID, current.State)
	}
	return q.saveCheckpointLocked(taskID, current, checkpoint)
}

// CompleteProactiveGeneration finishes a running proactive task only when the
// task is in progress and the caller's execution generation matches the task's
// current generation.
func (q *TaskQueue) CompleteProactiveGeneration(taskID string, generation int64, result, verification string, verified bool) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.updateLocked(taskID, func(t *QueueTask) error {
		if generation <= 0 || generation != t.ExecutionGeneration {
			return fmt.Errorf("%w: stale execution generation %d", ErrStaleExecution, generation)
		}
		if t.State != TaskInProgress {
			return fmt.Errorf("task %s is not in progress (state: %s)", taskID, t.State)
		}
		if verified {
			if strings.TrimSpace(result) == "" {
				return fmt.Errorf("completion requires an observed result")
			}
			for _, op := range t.Operations {
				if op.State == "started" {
					return fmt.Errorf("resolve operation %s before completing", op.ID)
				}
			}
		}
		t.AssignedTo = ""
		t.LeaseOwner = ""
		t.LeaseExpiresAt = time.Time{}
		t.LastHeartbeatAt = time.Time{}
		t.Error = ""
		t.CompletedAt = time.Now()
		if !verified {
			t.State = TaskBlocked
			t.BlockReason = "completion was not verified"
			t.Verified = false
			t.Verification = verification
			if strings.TrimSpace(result) != "" {
				t.Result = result
			}
			return nil
		}
		t.State = TaskDone
		t.Result = result
		t.Verified = true
		t.Verification = verification
		return nil
	})
}

// ProactiveStatus returns the persisted proactive control fields.
func (q *TaskQueue) ProactiveStatus(taskID string) (TaskState, string, int64, int64, bool) {
	task, ok := q.Get(taskID)
	if !ok {
		return "", "", 0, 0, false
	}
	return task.State, task.PauseReason, task.IntentSeq, task.ExecutionGeneration, true
}
