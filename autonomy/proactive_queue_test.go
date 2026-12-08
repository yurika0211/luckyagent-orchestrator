package autonomy

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestProposalSubmitIsIdempotent(t *testing.T) {
	q := NewTaskQueue(4)

	// Non-proactive task with idempotency_key "proposal:prop-1" must NOT collide
	// with SubmitProactive("prop-1", ...).
	other, existed, err := q.AddWithAcceptance("other", "non-proactive", PriorityNormal, nil, map[string]string{
		"idempotency_key": "proposal:prop-1",
	}, nil)
	if err != nil || existed || other == nil {
		t.Fatalf("other=%v existed=%v err=%v", other, existed, err)
	}

	first, existed, err := q.SubmitProactive("prop-1", "research", "goal", 3)
	if err != nil || existed || first == nil {
		t.Fatalf("first=%v existed=%v err=%v", first, existed, err)
	}
	if first.ID == other.ID {
		t.Fatalf("proactive submit collided with non-proactive task %s", other.ID)
	}
	if first.IntentSeq != 3 || first.ExecutionGeneration != 1 {
		t.Fatalf("expected intent_seq=3 generation=1, got seq=%d gen=%d", first.IntentSeq, first.ExecutionGeneration)
	}

	second, existed, err := q.SubmitProactive("prop-1", "research", "goal", 3)
	if err != nil || !existed || second.ID != first.ID {
		t.Fatalf("second=%v existed=%v err=%v", second, existed, err)
	}
	if len(q.ListAll()) != 2 {
		t.Fatalf("expected 2 tasks (1 non-proactive + 1 proactive), got %d", len(q.ListAll()))
	}

	// Duplicate submit with higher intentSeq must NOT wake a suspended task.
	if err := q.SuspendProactive(first.ID, "paused", 3); err != nil {
		t.Fatal(err)
	}
	dup, existed, err := q.SubmitProactive("prop-1", "research", "goal", 9)
	if err != nil || !existed || dup.ID != first.ID {
		t.Fatalf("dup=%v existed=%v err=%v", dup, existed, err)
	}
	state, reason, seq, _, ok := q.ProactiveStatus(first.ID)
	if !ok || state != TaskSuspended || reason != "paused" || seq != 3 {
		t.Fatalf("duplicate submit mutated suspended task: state=%s reason=%q seq=%d", state, reason, seq)
	}
}

func TestProposalSubmitConcurrentIsIdempotent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.json")
	q := NewTaskQueue(16)
	if _, err := q.EnablePersistence(path); err != nil {
		t.Fatal(err)
	}

	const workers = 32
	ids := make([]string, workers)
	errs := make([]error, workers)
	var created atomic.Int64

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			task, existed, err := q.SubmitProactive("prop-race", "research", "goal", 7)
			if err != nil {
				errs[idx] = err
				return
			}
			ids[idx] = task.ID
			if !existed {
				created.Add(1)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("goroutine %d failed: %v", i, err)
		}
	}
	if created.Load() != 1 {
		t.Fatalf("expected exactly 1 creation, got %d", created.Load())
	}
	for i := 1; i < workers; i++ {
		if ids[i] != ids[0] {
			t.Fatalf("mismatched task IDs: %s vs %s", ids[0], ids[i])
		}
	}
	if len(q.ListAll()) != 1 {
		t.Fatalf("expected 1 task in queue, got %d", len(q.ListAll()))
	}
	state, _, seq, gen, ok := q.ProactiveStatus(ids[0])
	if !ok || state != TaskReady || seq != 7 || gen != 1 {
		t.Fatalf("unexpected proactive status: ok=%v state=%s seq=%d gen=%d", ok, state, seq, gen)
	}
}

func TestIntentSeqMonotonicValidation(t *testing.T) {
	q := NewTaskQueue(4)

	if _, _, err := q.SubmitProactive("", "research", "", 1); err == nil {
		t.Fatal("empty proposal id accepted")
	}
	if _, _, err := q.SubmitProactive("prop-zero", "research", "", 0); err == nil {
		t.Fatal("zero intent_seq accepted on submit")
	}
	if _, _, err := q.SubmitProactive("prop-neg", "research", "", -3); err == nil {
		t.Fatal("negative intent_seq accepted on submit")
	}

	task, _, err := q.SubmitProactive("prop-mono", "research", "", 5)
	if err != nil {
		t.Fatal(err)
	}

	if err := q.SuspendProactive(task.ID, "", 5); err == nil {
		t.Fatal("empty pause reason accepted")
	}
	if err := q.SuspendProactive(task.ID, "stale", 0); err == nil {
		t.Fatal("zero intent_seq accepted on suspend")
	}
	if err := q.SuspendProactive(task.ID, "stale", -1); err == nil {
		t.Fatal("negative intent_seq accepted on suspend")
	}
	if err := q.SuspendProactive(task.ID, "stale", 4); err == nil {
		t.Fatal("older intent_seq accepted on suspend")
	}

	// Equal intent_seq on suspend succeeds and bumps generation.
	if err := q.SuspendProactive(task.ID, "pause-5", 5); err != nil {
		t.Fatalf("suspend at equal seq failed: %v", err)
	}
	state, reason, seq, gen, ok := q.ProactiveStatus(task.ID)
	if !ok || state != TaskSuspended || reason != "pause-5" || seq != 5 || gen != 2 {
		t.Fatalf("after suspend: state=%s reason=%q seq=%d gen=%d", state, reason, seq, gen)
	}

	// Resume must strictly require intentSeq > current.
	for _, badSeq := range []int64{-5, 0, 1, 4, 5} {
		if err := q.ResumeProactive(task.ID, badSeq); err == nil {
			t.Fatalf("resume accepted non-increasing intent_seq %d", badSeq)
		}
	}
	// Stale suspend cannot downgrade seq while suspended.
	if err := q.SuspendProactive(task.ID, "downgrade", 3); err == nil {
		t.Fatal("stale suspend downgraded intent_seq")
	}

	if err := q.ResumeProactive(task.ID, 6); err != nil {
		t.Fatalf("resume with seq=6 failed: %v", err)
	}
	state, reason, seq, gen, ok = q.ProactiveStatus(task.ID)
	if !ok || state != TaskReady || reason != "" || seq != 6 || gen != 3 {
		t.Fatalf("after resume: state=%s reason=%q seq=%d gen=%d", state, reason, seq, gen)
	}

	// Resume on non-suspended task must fail.
	if err := q.ResumeProactive(task.ID, 7); err == nil {
		t.Fatal("resume accepted on ready task")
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
	state, reason, seq, gen, ok := q.ProactiveStatus(task.ID)
	if !ok || state != TaskSuspended || reason != "grant revoked" || seq != 1 || gen != 2 {
		t.Fatalf("status=%s %s %d %d", state, reason, seq, gen)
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

func TestSuspendedAndExpiredCannotBeBypassedByQueueMutations(t *testing.T) {
	for _, targetState := range []TaskState{TaskSuspended, TaskExpired, TaskDone} {
		t.Run(string(targetState), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "queue.json")
			cfg := DefaultAutonomyConfig()
			cfg.Pool.MinWorkers = 1
			cfg.Pool.MaxWorkers = 1
			kit := NewAutonomyKit(cfg, &reliabilityExecutor{run: func(ctx context.Context, _ string, _ LoopConfig) (*LoopResult, error) {
				return &LoopResult{Response: "unexpected", Verified: true}, nil
			}})
			q := kit.Queue()
			if _, err := q.EnablePersistence(path); err != nil {
				t.Fatal(err)
			}
			td := NewToolDefinitions(kit)

			task, _, err := q.SubmitProactive("prop-bypass-"+string(targetState), "research", "goal", 2)
			if err != nil {
				t.Fatal(err)
			}
			switch targetState {
			case TaskSuspended:
				if err := q.SuspendProactive(task.ID, "paused", 2); err != nil {
					t.Fatal(err)
				}
			case TaskExpired:
				q.mu.Lock()
				err = q.updateLocked(task.ID, func(gt *QueueTask) error {
					gt.State = TaskExpired
					gt.PauseReason = "expired"
					return nil
				})
				q.mu.Unlock()
				if err != nil {
					t.Fatal(err)
				}
			case TaskDone:
				claimed, err := q.ClaimTask(task.ID, "w1")
				if err != nil {
					t.Fatal(err)
				}
				if err := q.CompleteProactiveGeneration(task.ID, claimed.ExecutionGeneration, "finished", "verified", true); err != nil {
					t.Fatal(err)
				}
			}

			// Direct queue mutation attempts must all fail and leave state unchanged.
			if err := q.Fail(task.ID, "retry err", true); err == nil {
				t.Fatalf("Fail(retry=true) bypassed %s", targetState)
			}
			if err := q.Fail(task.ID, "fatal err", false); err == nil {
				t.Fatalf("Fail(retry=false) bypassed %s", targetState)
			}
			if err := q.Block(task.ID, "manual block"); err == nil {
				t.Fatalf("Block bypassed %s", targetState)
			}
			if err := q.Unblock(task.ID); err == nil {
				t.Fatalf("Unblock bypassed %s", targetState)
			}
			if err := q.Complete(task.ID, "manual complete"); err == nil {
				t.Fatalf("Complete bypassed %s", targetState)
			}
			// CancelTask must not mutate state on done/suspended/expired.
			if err := kit.Pool().CancelTask(task.ID, "cancel"); err != nil {
				t.Fatalf("CancelTask returned unexpected error: %v", err)
			}

			// LLM tool updates must also be rejected.
			for _, args := range []map[string]any{
				{"task_id": task.ID, "action": "fail", "error": "err", "retry": true},
				{"task_id": task.ID, "action": "fail", "error": "err", "retry": false},
				{"task_id": task.ID, "action": "block", "reason": "block"},
				{"task_id": task.ID, "action": "unblock"},
				{"task_id": task.ID, "action": "complete", "result": "done"},
			} {
				if _, err := td.HandleQueueUpdate(args); err == nil {
					t.Fatalf("HandleQueueUpdate(%v) bypassed %s", args["action"], targetState)
				}
			}

			// Pull, ClaimTask, duplicate SubmitProactive, and HeartbeatEngine.Trigger must not claim/wake.
			if got := q.Pull("w1"); got != nil {
				t.Fatalf("Pull claimed %s task", targetState)
			}
			if got, err := q.ClaimTask(task.ID, "w1"); err != nil || got != nil {
				t.Fatalf("ClaimTask returned task=%v err=%v for %s", got, err, targetState)
			}
			if _, existed, err := q.SubmitProactive("prop-bypass-"+string(targetState), "research", "goal", 99); err != nil || !existed {
				t.Fatalf("SubmitProactive existed=%v err=%v", existed, err)
			}
			if targetState != TaskSuspended {
				if err := q.ResumeProactive(task.ID, 99); err == nil {
					t.Fatalf("ResumeProactive bypassed %s", targetState)
				}
				if err := q.SuspendProactive(task.ID, "re-suspend", 99); err == nil {
					t.Fatalf("SuspendProactive bypassed %s", targetState)
				}
			}

			ev := kit.Heartbeat().Trigger(context.Background())
			if ev.TasksPulled != 0 {
				t.Fatalf("heartbeat pulled %d tasks for %s", ev.TasksPulled, targetState)
			}

			got, _ := q.Get(task.ID)
			if got.State != targetState {
				t.Fatalf("state changed from %s to %s", targetState, got.State)
			}

			// Restart via EnablePersistence must preserve state and clear leases.
			restarted := NewTaskQueue(4)
			if _, err := restarted.EnablePersistence(path); err != nil {
				t.Fatal(err)
			}
			after, ok := restarted.Get(task.ID)
			if !ok || after.State != targetState {
				t.Fatalf("after restart: ok=%v state=%s want %s", ok, after.State, targetState)
			}
			if after.LeaseOwner != "" || after.AssignedTo != "" || !after.LeaseExpiresAt.IsZero() {
				t.Fatalf("lease fields not cleared on %s: %+v", targetState, after)
			}
		})
	}
}

func TestOldGenerationCommitRejected(t *testing.T) {
	q := NewTaskQueue(4)
	task, _, err := q.SubmitProactive("prop-3", "research", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	// Commit on TaskReady (not in progress) must be rejected.
	if err := q.CommitProactiveGeneration(task.ID, 1, []byte(`{"ok":true}`)); err == nil {
		t.Fatal("commit succeeded on TaskReady")
	}

	if err := q.SuspendProactive(task.ID, "pause", 1); err != nil {
		t.Fatal(err)
	}
	if err := q.ResumeProactive(task.ID, 4); err != nil {
		t.Fatal(err)
	}
	_, _, _, generation, _ := q.ProactiveStatus(task.ID)
	if generation != 3 {
		t.Fatalf("expected generation=3 (submit=1, suspend=2, resume=3), got %d", generation)
	}

	claimed, err := q.ClaimTask(task.ID, "w1")
	if err != nil || claimed == nil {
		t.Fatalf("claim failed: %v", err)
	}

	// Stale generations and zero generation rejected.
	for _, staleGen := range []int64{0, 1, 2, 4} {
		if err := q.CommitProactiveGeneration(task.ID, staleGen, []byte(`{"ok":true}`)); !errors.Is(err, ErrStaleExecution) {
			t.Fatalf("generation %d error = %v, want ErrStaleExecution", staleGen, err)
		}
	}
	// Empty or invalid JSON rejected.
	if err := q.CommitProactiveGeneration(task.ID, generation, nil); err == nil {
		t.Fatal("empty checkpoint accepted")
	}
	if err := q.CommitProactiveGeneration(task.ID, generation, []byte("not-json")); err == nil {
		t.Fatal("invalid JSON checkpoint accepted")
	}

	if err := q.CommitProactiveGeneration(task.ID, generation, []byte(`{"ok":true}`)); err != nil {
		t.Fatal(err)
	}
	got, _ := q.Get(task.ID)
	if string(got.Checkpoint) != `{"ok":true}` || got.CheckpointAt.IsZero() {
		t.Fatalf("checkpoint=%s at=%s", got.Checkpoint, got.CheckpointAt)
	}

	// After completion, further commits with the same generation must be rejected.
	if err := q.CompleteProactiveGeneration(task.ID, generation, "all done", "checked", true); err != nil {
		t.Fatal(err)
	}
	if err := q.CommitProactiveGeneration(task.ID, generation, []byte(`{"overwrite":true}`)); err == nil {
		t.Fatal("commit succeeded on TaskDone")
	}
}

func TestOldGenerationRejectedAcrossAllExecutionPaths(t *testing.T) {
	q := NewTaskQueue(8)
	task, _, err := q.SubmitProactive("prop-gen-all", "research", "goal", 1)
	if err != nil {
		t.Fatal(err)
	}

	// Worker 1 claims at gen=1.
	claim1, err := q.ClaimTask(task.ID, "w1")
	if err != nil || claim1 == nil || claim1.ExecutionGeneration != 1 {
		t.Fatalf("claim1=%+v err=%v", claim1, err)
	}
	exec1 := NewExecution(q, claim1)
	if err := exec1.SaveCheckpoint(json.RawMessage(`{"step":1}`)); err != nil {
		t.Fatal(err)
	}

	// Suspend (gen=2), Resume (gen=3), Worker 2 (even with SAME worker ID "w1"!) claims at gen=3.
	if err := q.SuspendProactive(task.ID, "intent changed", 1); err != nil {
		t.Fatal(err)
	}
	if err := q.ResumeProactive(task.ID, 2); err != nil {
		t.Fatal(err)
	}
	claim2, err := q.ClaimTask(task.ID, "w1")
	if err != nil || claim2 == nil || claim2.ExecutionGeneration != 3 {
		t.Fatalf("claim2=%+v err=%v", claim2, err)
	}
	exec2 := NewExecution(q, claim2)

	// Every path using Worker 1's stale execution/generation MUST fail with ErrStaleExecution.
	if _, err := exec1.Snapshot(); !errors.Is(err, ErrStaleExecution) {
		t.Fatalf("exec1.Snapshot err=%v, want ErrStaleExecution", err)
	}
	if err := exec1.BindSession("stale-session"); !errors.Is(err, ErrStaleExecution) {
		t.Fatalf("exec1.BindSession err=%v, want ErrStaleExecution", err)
	}
	if _, err := exec1.BeginOperation(Operation{ID: "op-1", Name: "fetch", Arguments: "{}"}); !errors.Is(err, ErrStaleExecution) {
		t.Fatalf("exec1.BeginOperation err=%v, want ErrStaleExecution", err)
	}
	if err := exec1.FinishOperation("op-1", "out", false, nil); !errors.Is(err, ErrStaleExecution) {
		t.Fatalf("exec1.FinishOperation err=%v, want ErrStaleExecution", err)
	}
	if err := exec1.SaveCheckpoint(json.RawMessage(`{"step":"stale"}`)); !errors.Is(err, ErrStaleExecution) {
		t.Fatalf("exec1.SaveCheckpoint err=%v, want ErrStaleExecution", err)
	}
	if err := exec1.RenewLease("w1"); !errors.Is(err, ErrStaleExecution) {
		t.Fatalf("exec1.RenewLease err=%v, want ErrStaleExecution", err)
	}
	if err := exec1.Finish(&WorkerResult{Output: "stale done", Verified: true, Verification: "ok"}, false); !errors.Is(err, ErrStaleExecution) {
		t.Fatalf("exec1.Finish err=%v, want ErrStaleExecution", err)
	}
	if err := q.finishAttempt(&QueueTask{ID: task.ID, Attempts: claim2.Attempts, ExecutionGeneration: 1}, &WorkerResult{Output: "forged attempt", Verified: true}, false); !errors.Is(err, ErrStaleExecution) {
		t.Fatalf("finishAttempt with matching attempt but stale generation err=%v, want ErrStaleExecution", err)
	}
	if err := q.CommitProactiveGeneration(task.ID, 1, []byte(`{"step":"stale"}`)); !errors.Is(err, ErrStaleExecution) {
		t.Fatalf("CommitProactiveGeneration(1) err=%v, want ErrStaleExecution", err)
	}
	if err := q.CompleteProactiveGeneration(task.ID, 1, "stale result", "ok", true); !errors.Is(err, ErrStaleExecution) {
		t.Fatalf("CompleteProactiveGeneration(1) err=%v, want ErrStaleExecution", err)
	}

	// Verify state and checkpoint were NOT mutated by stale calls.
	got, _ := q.Get(task.ID)
	if got.State != TaskInProgress || string(got.Checkpoint) != `{"step":1}` || got.SessionID != "" {
		t.Fatalf("stale calls mutated task: %+v", got)
	}

	// Worker 2's current generation succeeds.
	if err := exec2.RenewLease("w1"); err != nil {
		t.Fatalf("exec2.RenewLease failed: %v", err)
	}
	if err := q.CommitProactiveGeneration(task.ID, 3, []byte(`{"step":2}`)); err != nil {
		t.Fatalf("CommitProactiveGeneration(3) failed: %v", err)
	}
	if err := q.CompleteProactiveGeneration(task.ID, 3, "verified answer", "checked", true); err != nil {
		t.Fatalf("CompleteProactiveGeneration(3) failed: %v", err)
	}
	doneTask, _ := q.Get(task.ID)
	if doneTask.State != TaskDone || doneTask.Result != "verified answer" || !doneTask.Verified {
		t.Fatalf("unexpected completed task: %+v", doneTask)
	}
}

func TestLeaseExpiryReclaimBumpsGenerationAndRejectsStaleWorker(t *testing.T) {
	q := NewTaskQueue(8)
	q.SetRunPolicy(RunPolicy{
		MaxRetries:    2,
		RetryInitial:  time.Millisecond,
		RetryMax:      time.Second,
		MaxSlices:     8,
		MaxTotalTime:  time.Hour,
		LeaseDuration: 50 * time.Millisecond,
	})

	task, _, err := q.SubmitProactive("prop-lease", "research", "goal", 1)
	if err != nil {
		t.Fatal(err)
	}
	claim1, err := q.ClaimTask(task.ID, "w1")
	if err != nil || claim1 == nil || claim1.ExecutionGeneration != 1 {
		t.Fatalf("claim1=%+v err=%v", claim1, err)
	}
	exec1 := NewExecution(q, claim1)

	// Force lease expiry.
	q.mu.Lock()
	q.tasks[task.ID].LeaseExpiresAt = time.Now().Add(-time.Second)
	q.mu.Unlock()

	claim2, err := q.ClaimTask(task.ID, "w2")
	if err != nil || claim2 == nil || claim2.LeaseOwner != "w2" || claim2.ExecutionGeneration != 2 {
		t.Fatalf("reclaim expected w2 gen=2, got %+v err=%v", claim2, err)
	}

	// Worker 1 wakes up and tries to commit/finish/renew -> all rejected!
	if err := q.CommitProactiveGeneration(task.ID, 1, []byte(`{"bad":true}`)); !errors.Is(err, ErrStaleExecution) {
		t.Fatalf("stale CommitProactiveGeneration err=%v", err)
	}
	if err := q.CompleteProactiveGeneration(task.ID, 1, "bad", "ok", true); !errors.Is(err, ErrStaleExecution) {
		t.Fatalf("stale CompleteProactiveGeneration err=%v", err)
	}
	if err := exec1.SaveCheckpoint(json.RawMessage(`{"bad":true}`)); !errors.Is(err, ErrStaleExecution) {
		t.Fatalf("stale SaveCheckpoint err=%v", err)
	}
	if err := exec1.RenewLease("w1"); !errors.Is(err, ErrStaleExecution) {
		t.Fatalf("stale RenewLease err=%v", err)
	}
	if err := exec1.Finish(&WorkerResult{Output: "bad", Verified: true}, false); !errors.Is(err, ErrStaleExecution) {
		t.Fatalf("stale Finish err=%v", err)
	}
}

func TestRestartRecoveryBumpsGenerationAndPreservesCheckpoint(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.json")
	q := NewTaskQueue(4)
	if _, err := q.EnablePersistence(path); err != nil {
		t.Fatal(err)
	}

	task, _, err := q.SubmitProactive("prop-crash", "research", "goal", 1)
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := q.ClaimTask(task.ID, "w1")
	if err != nil || claimed.ExecutionGeneration != 1 {
		t.Fatalf("claimed=%+v err=%v", claimed, err)
	}
	exec1 := NewExecution(q, claimed)
	if err := exec1.SaveCheckpoint(json.RawMessage(`{"step":"before-crash"}`)); err != nil {
		t.Fatal(err)
	}

	// Restart 1: TaskInProgress recovers to TaskReady with bumped generation (1 -> 2),
	// and checkpoint from WAL is preserved.
	restarted1 := NewTaskQueue(4)
	if _, err := restarted1.EnablePersistence(path); err != nil {
		t.Fatal(err)
	}
	got1, ok := restarted1.Get(task.ID)
	if !ok || got1.State != TaskReady || got1.ExecutionGeneration != 2 || string(got1.Checkpoint) != `{"step":"before-crash"}` {
		t.Fatalf("restart1 task=%+v ok=%v", got1, ok)
	}

	// Restart 2 (before any new claim): checkpoint must STILL survive!
	restarted2 := NewTaskQueue(4)
	if _, err := restarted2.EnablePersistence(path); err != nil {
		t.Fatal(err)
	}
	got2, ok := restarted2.Get(task.ID)
	if !ok || got2.State != TaskReady || got2.ExecutionGeneration != 2 || string(got2.Checkpoint) != `{"step":"before-crash"}` {
		t.Fatalf("restart2 task=%+v ok=%v", got2, ok)
	}

	// Claim after restart and verify pre-crash generation 1 is rejected.
	claim2, err := restarted2.ClaimTask(task.ID, "w2")
	if err != nil || claim2 == nil || claim2.ExecutionGeneration != 2 {
		t.Fatalf("claim2=%+v err=%v", claim2, err)
	}
	if err := restarted2.CommitProactiveGeneration(task.ID, 1, []byte(`{"step":"stale"}`)); !errors.Is(err, ErrStaleExecution) {
		t.Fatalf("pre-crash generation accepted: %v", err)
	}
	if err := restarted2.CompleteProactiveGeneration(task.ID, 1, "stale", "ok", true); !errors.Is(err, ErrStaleExecution) {
		t.Fatalf("pre-crash completion accepted: %v", err)
	}
}

func TestCheckpointPersistsAcrossRestartAfterCommitProactiveGeneration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.json")
	q := NewTaskQueue(4)
	if _, err := q.EnablePersistence(path); err != nil {
		t.Fatal(err)
	}

	task, _, err := q.SubmitProactive("prop-wal", "research", "goal", 1)
	if err != nil {
		t.Fatal(err)
	}
	claim1, err := q.ClaimTask(task.ID, "w1")
	if err != nil {
		t.Fatal(err)
	}
	// First checkpoint written via Execution.SaveCheckpoint (WAL).
	if err := NewExecution(q, claim1).SaveCheckpoint(json.RawMessage(`{"phase":"v1"}`)); err != nil {
		t.Fatal(err)
	}
	// Suspend + Resume + Claim (gen=3).
	if err := q.SuspendProactive(task.ID, "pause", 1); err != nil {
		t.Fatal(err)
	}
	if err := q.ResumeProactive(task.ID, 2); err != nil {
		t.Fatal(err)
	}
	claim2, err := q.ClaimTask(task.ID, "w2")
	if err != nil || claim2.ExecutionGeneration != 3 {
		t.Fatalf("claim2=%+v err=%v", claim2, err)
	}
	// Second checkpoint written via CommitProactiveGeneration (must append to WAL too).
	if err := q.CommitProactiveGeneration(task.ID, 3, []byte(`{"phase":"v2-committed"}`)); err != nil {
		t.Fatal(err)
	}

	// Process restart must preserve v2-committed, never losing it or replaying v1.
	restarted := NewTaskQueue(4)
	if _, err := restarted.EnablePersistence(path); err != nil {
		t.Fatal(err)
	}
	got, ok := restarted.Get(task.ID)
	if !ok || string(got.Checkpoint) != `{"phase":"v2-committed"}` {
		t.Fatalf("expected v2-committed checkpoint after restart, got %q (ok=%v)", string(got.Checkpoint), ok)
	}

	// Also verify a suspend right after SaveCheckpoint preserves checkpoint across restart.
	claim3, err := restarted.ClaimTask(task.ID, "w3")
	if err != nil {
		t.Fatal(err)
	}
	if err := NewExecution(restarted, claim3).SaveCheckpoint(json.RawMessage(`{"phase":"v3-before-suspend"}`)); err != nil {
		t.Fatal(err)
	}
	if err := restarted.SuspendProactive(task.ID, "pause-again", 2); err != nil {
		t.Fatal(err)
	}
	restartedAgain := NewTaskQueue(4)
	if _, err := restartedAgain.EnablePersistence(path); err != nil {
		t.Fatal(err)
	}
	gotAgain, ok := restartedAgain.Get(task.ID)
	if !ok || gotAgain.State != TaskSuspended || string(gotAgain.Checkpoint) != `{"phase":"v3-before-suspend"}` {
		t.Fatalf("after suspend+restart: state=%s checkpoint=%q", gotAgain.State, string(gotAgain.Checkpoint))
	}
}

func TestUnblockBumpsProactiveGeneration(t *testing.T) {
	q := NewTaskQueue(4)
	task, _, err := q.SubmitProactive("prop-unblock", "research", "goal", 1)
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := q.ClaimTask(task.ID, "w1")
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Block(task.ID, "needs review"); err != nil {
		t.Fatal(err)
	}
	_, _, _, genBlocked, _ := q.ProactiveStatus(task.ID)
	if genBlocked <= claimed.ExecutionGeneration {
		t.Fatalf("expected generation bump on block, got %d <= %d", genBlocked, claimed.ExecutionGeneration)
	}
	if err := q.Unblock(task.ID); err != nil {
		t.Fatal(err)
	}
	state, _, _, genUnblocked, _ := q.ProactiveStatus(task.ID)
	if state != TaskReady || genUnblocked <= genBlocked {
		t.Fatalf("expected TaskReady and bumped generation on unblock, got state=%s gen=%d (was %d)", state, genUnblocked, genBlocked)
	}
}

func TestWorkerPoolSuspendCancelsRunningWorkerAndPreservesResumedHandle(t *testing.T) {
	q := NewTaskQueue(8)
	var runCount atomic.Int64
	worker1Started := make(chan struct{})
	worker1Canceled := make(chan struct{})
	releaseWorker1 := make(chan struct{})
	worker2Started := make(chan struct{})
	worker2Canceled := make(chan struct{})

	executor := &reliabilityExecutor{run: func(ctx context.Context, _ string, cfg LoopConfig) (*LoopResult, error) {
		n := runCount.Add(1)
		if n == 1 {
			close(worker1Started)
			<-ctx.Done()
			close(worker1Canceled)
			// Delay worker 1's exit until worker 2 has already started on the resumed generation.
			<-releaseWorker1
			// Attempt a late verified return to prove it cannot overwrite worker 2 or state.
			return &LoopResult{Response: "stale worker 1 result", Verified: true, Verification: "stale"}, nil
		}
		close(worker2Started)
		<-ctx.Done()
		close(worker2Canceled)
		return nil, ctx.Err()
	}}

	cfg := DefaultPoolConfig()
	cfg.MinWorkers = 2
	cfg.MaxWorkers = 2
	pool := NewWorkerPool(cfg, executor, q)

	task, _, err := q.SubmitProactive("prop-pool-suspend", "research", "goal", 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := pool.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = pool.Stop()
	}()

	select {
	case <-worker1Started:
	case <-time.After(3 * time.Second):
		t.Fatal("worker 1 did not start")
	}

	// Suspend via WorkerPool: durably suspends and cancels worker 1.
	if err := pool.SuspendProactive(task.ID, "user shifted focus", 1); err != nil {
		t.Fatalf("SuspendProactive failed: %v", err)
	}
	select {
	case <-worker1Canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("worker 1 context was not cancelled on suspend")
	}

	// Resume while worker 1 is STILL unwinding so worker 2 picks up the new generation.
	if err := q.ResumeProactive(task.ID, 2); err != nil {
		t.Fatalf("ResumeProactive failed: %v", err)
	}
	select {
	case <-worker2Started:
	case <-time.After(3 * time.Second):
		t.Fatal("worker 2 did not start after resume")
	}

	// Now let worker 1 finish and run its deferred cleanup.
	close(releaseWorker1)
	// Give worker 1 a moment to exit executeTask and run its defer.
	time.Sleep(100 * time.Millisecond)

	// Task must still be in progress on worker 2 (gen=3), untouched by worker 1.
	current, ok := q.Get(task.ID)
	if !ok || current.State != TaskInProgress || current.ExecutionGeneration != 3 {
		t.Fatalf("worker 1 corrupted resumed task: %+v", current)
	}

	// Suspending again MUST still cancel worker 2 (proving worker 1's defer did NOT
	// delete worker 2's entry from pool.taskCancels).
	if err := pool.SuspendProactive(task.ID, "second suspend", 3); err != nil {
		t.Fatalf("second SuspendProactive failed: %v", err)
	}
	select {
	case <-worker2Canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("worker 2 context was not cancelled (worker 1 deleted its cancel handle)")
	}

	final, _ := q.Get(task.ID)
	if final.State != TaskSuspended || final.PauseReason != "second suspend" || final.IntentSeq != 3 || final.ExecutionGeneration != 4 {
		t.Fatalf("unexpected final task state: %+v", final)
	}
}

func TestProactiveStatsAndToolsReporting(t *testing.T) {
	cfg := DefaultAutonomyConfig()
	kit := NewAutonomyKit(cfg, nil)
	q := kit.Queue()
	td := NewToolDefinitions(kit)

	t1, _, err := q.SubmitProactive("prop-stat-1", "research 1", "goal", 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.SuspendProactive(t1.ID, "waiting on grant", 2); err != nil {
		t.Fatal(err)
	}

	t2, _, err := q.SubmitProactive("prop-stat-2", "research 2", "goal", 1)
	if err != nil {
		t.Fatal(err)
	}
	q.mu.Lock()
	_ = q.updateLocked(t2.ID, func(gt *QueueTask) error {
		gt.State = TaskExpired
		return nil
	})
	q.mu.Unlock()

	suspended, expired := q.ProactiveStats()
	if suspended != 1 || expired != 1 {
		t.Fatalf("ProactiveStats=(%d,%d), want (1,1)", suspended, expired)
	}

	status := kit.Status()
	if status.QueueSuspended != 1 || status.QueueExpired != 1 {
		t.Fatalf("Status=(%d,%d), want (1,1)", status.QueueSuspended, status.QueueExpired)
	}

	rawStatus, err := td.HandleStatus(nil)
	if err != nil {
		t.Fatal(err)
	}
	var statusPayload map[string]any
	if err := json.Unmarshal([]byte(rawStatus), &statusPayload); err != nil {
		t.Fatal(err)
	}
	if statusPayload["queue_suspended"] != float64(1) || statusPayload["queue_expired"] != float64(1) {
		t.Fatalf("HandleStatus missing proactive counts: %s", rawStatus)
	}

	rawList, err := td.HandleQueueList(map[string]any{"state": string(TaskSuspended)})
	if err != nil {
		t.Fatal(err)
	}
	var listPayload struct {
		Suspended int              `json:"suspended"`
		Expired   int              `json:"expired"`
		Tasks     []map[string]any `json:"tasks"`
	}
	if err := json.Unmarshal([]byte(rawList), &listPayload); err != nil {
		t.Fatal(err)
	}
	if listPayload.Suspended != 1 || listPayload.Expired != 1 || len(listPayload.Tasks) != 1 {
		t.Fatalf("unexpected HandleQueueList payload: %s", rawList)
	}
	item := listPayload.Tasks[0]
	if item["pause_reason"] != "waiting on grant" || item["intent_seq"] != float64(2) || item["execution_generation"] != float64(2) {
		t.Fatalf("HandleQueueList missing proactive fields: %+v", item)
	}
}

func TestCompleteProactiveGenerationValidationAndSuspendedReconciliation(t *testing.T) {
	q := NewTaskQueue(4)
	task, _, err := q.SubmitProactive("prop-complete-val", "research", "goal", 1)
	if err != nil {
		t.Fatal(err)
	}

	// Cannot complete while TaskReady.
	if err := q.CompleteProactiveGeneration(task.ID, 1, "done", "ok", true); err == nil {
		t.Fatal("CompleteProactiveGeneration succeeded on TaskReady")
	}

	claim1, err := q.ClaimTask(task.ID, "w1")
	if err != nil {
		t.Fatal(err)
	}
	// Empty result rejected when verified=true.
	if err := q.CompleteProactiveGeneration(task.ID, claim1.ExecutionGeneration, "   ", "ok", true); err == nil {
		t.Fatal("CompleteProactiveGeneration accepted empty result")
	}

	// Unresolved operation blocks completion and resume until reconciled.
	exec1 := NewExecution(q, claim1)
	if _, err := exec1.BeginOperation(Operation{ID: "op-send", Name: "send", Arguments: "{}"}); err != nil {
		t.Fatal(err)
	}
	if err := q.CompleteProactiveGeneration(task.ID, claim1.ExecutionGeneration, "done", "ok", true); err == nil {
		t.Fatal("CompleteProactiveGeneration ignored unresolved operation")
	}
	if err := q.SuspendProactive(task.ID, "paused mid-op", 1); err != nil {
		t.Fatal(err)
	}
	if err := q.ResumeProactive(task.ID, 2); err == nil {
		t.Fatal("ResumeProactive ignored unresolved operation")
	}
	if err := q.ResolveOperation(task.ID, "op-send", "completed", "confirmed"); err != nil {
		t.Fatalf("ResolveOperation on suspended task failed: %v", err)
	}
	if err := q.ResumeProactive(task.ID, 2); err != nil {
		t.Fatalf("ResumeProactive after reconciliation failed: %v", err)
	}

	// Unverified completion blocks task instead of marking done.
	claim2, err := q.ClaimTask(task.ID, "w2")
	if err != nil {
		t.Fatal(err)
	}
	if err := q.CompleteProactiveGeneration(task.ID, claim2.ExecutionGeneration, "unverified", "missing check", false); err != nil {
		t.Fatal(err)
	}
	got, _ := q.Get(task.ID)
	if got.State != TaskBlocked || got.Verified {
		t.Fatalf("unverified completion expected TaskBlocked, got %+v", got)
	}
}
