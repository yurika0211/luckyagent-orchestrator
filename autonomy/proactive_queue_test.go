package autonomy

import (
	"path/filepath"
	"testing"
	"time"
)

func TestProposalSubmitIsIdempotent(t *testing.T) {
	q := NewTaskQueue(4)
	first, existed, err := q.SubmitProactive("prop-1", "research", "goal", 3)
	if err != nil || existed || first == nil {
		t.Fatalf("first=%v existed=%v err=%v", first, existed, err)
	}
	second, existed, err := q.SubmitProactive("prop-1", "research", "goal", 3)
	if err != nil || !existed || second.ID != first.ID {
		t.Fatalf("second=%v existed=%v err=%v", second, existed, err)
	}
	if len(q.ListAll()) != 1 {
		t.Fatal(len(q.ListAll()))
	}
}

func TestSuspendedTaskIsNotClaimedOrRestoredReady(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.json")
	q := NewTaskQueue(4)
	if _, err := q.EnablePersistence(path); err != nil {
		t.Fatal(err)
	}
	task, _, err := q.SubmitProactive("prop-2", "research", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := q.ClaimTask(task.ID, "worker")
	if err != nil || claimed.State != TaskInProgress {
		t.Fatalf("claim=%+v err=%v", claimed, err)
	}
	if err := q.SuspendProactive(task.ID, "grant revoked", 1); err != nil {
		t.Fatal(err)
	}
	if again, err := q.ClaimTask(task.ID, "worker"); err != nil || again != nil {
		t.Fatalf("suspended claim=%v err=%v", again, err)
	}
	if pulled := q.Pull("heartbeat"); pulled != nil {
		t.Fatalf("heartbeat pulled suspended task %s", pulled.ID)
	}
	state, reason, seq, _, ok := q.ProactiveStatus(task.ID)
	if !ok || state != TaskSuspended || reason != "grant revoked" || seq != 1 {
		t.Fatalf("status=%s %s %d", state, reason, seq)
	}

	restarted := NewTaskQueue(4)
	if _, err := restarted.EnablePersistence(path); err != nil {
		t.Fatal(err)
	}
	state, _, _, _, ok = restarted.ProactiveStatus(task.ID)
	if !ok || state != TaskSuspended {
		t.Fatalf("restart state=%s", state)
	}
	if pulled := restarted.Pull("heartbeat"); pulled != nil {
		t.Fatal("restart claim")
	}
	if err := restarted.ResumeProactive(task.ID, 1); err == nil {
		t.Fatal("same seq resumed")
	}
	if err := restarted.ResumeProactive(task.ID, 2); err != nil {
		t.Fatal(err)
	}
	ready, err := restarted.ClaimTask(task.ID, "worker")
	if err != nil || ready.State != TaskInProgress || ready.ID != task.ID || ready.SessionID != task.SessionID {
		t.Fatalf("resumed=%+v err=%v", ready, err)
	}
}

func TestOldGenerationCommitRejected(t *testing.T) {
	q := NewTaskQueue(4)
	task, _, err := q.SubmitProactive("prop-3", "research", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.SuspendProactive(task.ID, "pause", 1); err != nil {
		t.Fatal(err)
	}
	if err := q.ResumeProactive(task.ID, 4); err != nil {
		t.Fatal(err)
	}
	_, _, _, generation, _ := q.ProactiveStatus(task.ID)
	if generation != 1 {
		t.Fatal(generation)
	}
	if err := q.CommitProactiveGeneration(task.ID, 0, []byte(`{"ok":true}`)); err == nil {
		t.Fatal("old generation committed")
	}
	if err := q.CommitProactiveGeneration(task.ID, generation, []byte(`{"ok":true}`)); err != nil {
		t.Fatal(err)
	}
	got, _ := q.Get(task.ID)
	if string(got.Checkpoint) != `{"ok":true}` || got.CheckpointAt.IsZero() {
		t.Fatalf("checkpoint=%s at=%s", got.Checkpoint, got.CheckpointAt)
	}
	_ = time.Second
}
