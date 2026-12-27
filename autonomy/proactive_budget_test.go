package autonomy

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestProactiveBudgetConcurrentAdmissionLastSlot(t *testing.T) {
	q := NewTaskQueue(16)
	q.SetBackgroundBudget(BackgroundBudgetConfig{
		SharedTokenHardCap:       1000,
		ForegroundReservedTokens: 200,
		BackgroundTokenCap:       600,
		BackgroundMaxConcurrency: 4,
	})

	t1, _, err := q.SubmitProactive("prop-race-1", "task 1", "desc", 1)
	if err != nil {
		t.Fatalf("SubmitProactive 1: %v", err)
	}
	_, _, err = q.SubmitProactive("prop-race-2", "task 2", "desc", 1)
	if err != nil {
		t.Fatalf("SubmitProactive 2: %v", err)
	}
	c1 := q.Pull("worker-1")
	c2 := q.Pull("worker-2")
	if c1 == nil || c2 == nil {
		t.Fatalf("expected both tasks claimed, got %v %v", c1, c2)
	}

	// Consume 500 of 600 background cap, leaving exactly 100 tokens.
	now := time.Now()
	if err := q.AdmitProactiveCall(t1.ID, c1.ExecutionGeneration, 500, now); err != nil {
		t.Fatalf("seed admit: %v", err)
	}
	if err := q.FinishProactiveCall(t1.ID, c1.ExecutionGeneration, 500, 500, 10*time.Millisecond); err != nil {
		t.Fatalf("seed finish: %v", err)
	}

	const workers = 12
	var passed atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			target := c1
			if idx%2 == 1 {
				target = c2
			}
			if err := q.AdmitProactiveCall(target.ID, target.ExecutionGeneration, 100, now); err == nil {
				passed.Add(1)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if got := passed.Load(); got != 1 {
		t.Fatalf("expected exactly 1 caller to win last quota slot, got %d", got)
	}
}

func TestProactiveBudgetConcurrentMaxConcurrency(t *testing.T) {
	q := NewTaskQueue(16)
	q.SetBackgroundBudget(BackgroundBudgetConfig{
		BackgroundMaxConcurrency: 1,
	})
	for i := 0; i < 4; i++ {
		if _, _, err := q.SubmitProactive(fmt.Sprintf("prop-conc-%d", i), "task", "desc", 1); err != nil {
			t.Fatalf("SubmitProactive %d: %v", i, err)
		}
	}

	var claimed atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			if task := q.Pull(fmt.Sprintf("w-%d", idx)); task != nil {
				claimed.Add(1)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if got := claimed.Load(); got != 1 {
		t.Fatalf("expected BackgroundMaxConcurrency=1 to allow 1 claimed task, got %d", got)
	}
}

func TestProactiveBudgetSuspendResumePreservesTokensAndExpiresWallClock(t *testing.T) {
	q := NewTaskQueue(16)
	// Pull uses the wall clock. Anchor the synthetic offsets to its clock
	// so the task is valid at claim and expires only after the second pause.
	t0 := time.Now().UTC()
	task, _, err := q.SubmitProactiveWithOptions("prop-wall", "task", "desc", 1, ProactiveTaskOptions{
		ValidUntil:    t0.Add(10 * time.Minute),
		MaxTokens:     500,
		MaxActiveTime: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("SubmitProactiveWithOptions: %v", err)
	}
	claimed := q.Pull("w1")
	if claimed == nil {
		t.Fatal("expected Pull to claim task")
	}
	if err := q.AdmitProactiveCall(task.ID, claimed.ExecutionGeneration, 120, t0.Add(time.Minute)); err != nil {
		t.Fatalf("AdmitProactiveCall: %v", err)
	}

	// Pause while bounded call is in flight; active bounded call may still finish.
	if err := q.SuspendProactive(task.ID, "intent changed", 1); err != nil {
		t.Fatalf("SuspendProactive: %v", err)
	}
	// Unknown third-party billing (actualTokens == 0) conservatively deducts reserved 120.
	if err := q.FinishProactiveCall(task.ID, claimed.ExecutionGeneration, 120, 0, 250*time.Millisecond); err != nil {
		t.Fatalf("FinishProactiveCall during pause: %v", err)
	}

	// Resume within validity window: cumulative tokens and active time must NOT reset.
	if err := q.ResumeProactiveAt(task.ID, 2, t0.Add(5*time.Minute)); err != nil {
		t.Fatalf("ResumeProactiveAt within window: %v", err)
	}
	got, ok := q.Get(task.ID)
	if !ok {
		t.Fatal("expected task present")
	}
	if got.TokensUsed != 120 {
		t.Fatalf("TokensUsed after resume = %d, want 120", got.TokensUsed)
	}
	if got.ExecutedNanos != int64(250*time.Millisecond) {
		t.Fatalf("ExecutedNanos after resume = %d, want %d (paused time must not count)", got.ExecutedNanos, int64(250*time.Millisecond))
	}

	// Suspend again and let wall-clock ValidUntil elapse while paused.
	if err := q.SuspendProactive(task.ID, "paused again", 2); err != nil {
		t.Fatalf("SuspendProactive 2: %v", err)
	}
	err = q.ResumeProactiveAt(task.ID, 3, t0.Add(11*time.Minute))
	if !errors.Is(err, ErrTaskExpired) {
		t.Fatalf("ResumeProactiveAt after ValidUntil err = %v, want ErrTaskExpired", err)
	}
	expired, _ := q.Get(task.ID)
	if expired.State != TaskExpired {
		t.Fatalf("State after expired resume = %s, want %s", expired.State, TaskExpired)
	}
	if err := q.ResumeProactiveAt(task.ID, 4, t0.Add(12*time.Minute)); err == nil {
		t.Fatal("expected second resume on expired task to fail")
	}
}

func TestProactiveBudgetForegroundReserveRejectsBackground(t *testing.T) {
	q := NewTaskQueue(16)
	q.SetBackgroundBudget(BackgroundBudgetConfig{
		SharedTokenHardCap:       1000,
		ForegroundReservedTokens: 400, // configured, not hardcoded
	})

	task, _, err := q.SubmitProactive("prop-fg", "task", "desc", 1)
	if err != nil {
		t.Fatalf("SubmitProactive: %v", err)
	}
	claimed := q.Pull("w1")
	if claimed == nil {
		t.Fatal("expected Pull to claim task")
	}

	// Foreground consumes 600 tokens -> remaining 400 == ForegroundReservedTokens.
	q.RecordForegroundTokens(600)
	err = q.AdmitProactiveCall(task.ID, claimed.ExecutionGeneration, 10, time.Now())
	if !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded when foreground reserve reached, got %v", err)
	}
}
