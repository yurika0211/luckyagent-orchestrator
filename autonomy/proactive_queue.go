package autonomy

import (
	"fmt"
	"strings"
	"time"
)

const proposalMetadataKey = "proposal_id"

// SubmitProactive enqueues one task for a research proposal.
// Repeating the same proposal id returns the existing task.
func (q *TaskQueue) SubmitProactive(proposalID, title, description string, intentSeq int64) (*QueueTask, bool, error) {
	proposalID = strings.TrimSpace(proposalID)
	if proposalID == "" {
		return nil, false, fmt.Errorf("proposal id is required")
	}
	return q.AddWithAcceptance(title, description, PriorityNormal, []string{"proactive"}, map[string]string{
		proposalMetadataKey: proposalID,
		"idempotency_key":   "proposal:" + proposalID,
		"intent_seq":        fmt.Sprintf("%d", intentSeq),
	}, nil)
}

// SuspendProactive pauses a task until an explicit resume supplies a new
// matching intent sequence. Claim, heartbeat and process restart do not
// move a suspended task back to ready.
func (q *TaskQueue) SuspendProactive(taskID, reason string, intentSeq int64) error {
	if strings.TrimSpace(reason) == "" {
		return fmt.Errorf("pause reason is required")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.updateLocked(taskID, func(t *QueueTask) error {
		if t.State == TaskDone || t.State == TaskExpired {
			return fmt.Errorf("task %s cannot be suspended from %s", taskID, t.State)
		}
		t.State = TaskSuspended
		t.PauseReason = reason
		t.IntentSeq = intentSeq
		t.AssignedTo = ""
		t.LeaseOwner = ""
		t.LeaseExpiresAt = time.Time{}
		t.LastHeartbeatAt = time.Time{}
		t.StartedAt = time.Time{}
		return nil
	})
}

// ResumeProactive continues the same task only when the caller supplies an
// intent sequence different from the one recorded at suspend.
func (q *TaskQueue) ResumeProactive(taskID string, intentSeq int64) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.updateLocked(taskID, func(t *QueueTask) error {
		if t.State != TaskSuspended {
			return fmt.Errorf("task %s is not suspended", taskID)
		}
		if intentSeq == t.IntentSeq {
			return fmt.Errorf("resume requires a new intent sequence")
		}
		t.State = TaskReady
		t.IntentSeq = intentSeq
		t.PauseReason = ""
		t.NextRunAt = time.Time{}
		t.ExecutionGeneration++
		return nil
	})
}

// CommitProactiveGeneration rejects a checkpoint or completion whose
// execution generation is older than the task's current generation.
func (q *TaskQueue) CommitProactiveGeneration(taskID string, generation int64, checkpoint []byte) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.updateLocked(taskID, func(t *QueueTask) error {
		if generation != t.ExecutionGeneration {
			return fmt.Errorf("stale execution generation %d", generation)
		}
		if t.State == TaskSuspended || t.State == TaskExpired {
			return fmt.Errorf("task %s is not writable", taskID)
		}
		if len(checkpoint) > 0 {
			t.Checkpoint = append([]byte(nil), checkpoint...)
			t.CheckpointAt = time.Now()
		}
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
