package delegate

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	taskstore "github.com/yurika0211/luckyagent-orchestrator/task"
)

func TestCancelWaitsForExecutorReturn(t *testing.T) {
	cfg := DefaultDelegateConfig()
	cfg.MaxConcurrent = 1
	dm := NewDelegateManager(cfg)
	store, err := taskstore.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := dm.SetTaskStore(store); err != nil {
		t.Fatal(err)
	}
	started, requested, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	dm.SetAgentExecutor(func(ctx context.Context, _, _ string) (string, error) {
		close(started)
		<-ctx.Done()
		close(requested)
		<-release
		return "late result", nil
	})
	raw, err := dm.HandleDelegate(map[string]any{"description": "synthetic child"})
	if err != nil {
		t.Fatal(err)
	}
	var task StartResponse
	if err := json.Unmarshal([]byte(raw), &task); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("executor did not start")
	}
	raw, err = dm.HandleCancel(map[string]any{"task_id": task.TaskID})
	if err != nil {
		t.Fatal(err)
	}
	var response struct{ Status string }
	if err := json.Unmarshal([]byte(raw), &response); err != nil {
		t.Fatal(err)
	}
	select {
	case <-requested:
	case <-time.After(time.Second):
		t.Fatal("cancel not requested")
	}
	dm.mu.RLock()
	snapshot := cloneDelegateTask(dm.tasks[task.TaskID])
	dm.mu.RUnlock()
	if err := dm.CancelTask(task.TaskID, "again"); err != nil {
		t.Error(err)
	}
	if _, err := dm.HandleDelegate(map[string]any{"description": "second"}); err == nil {
		t.Error("quota freed before exit")
	}
	record, ok, err := store.Get(task.TaskID)
	if err != nil || !ok || record.Status != taskstore.StatusCancelling || !record.CompletedAt.IsZero() {
		t.Errorf("invalid durable stop request: status=%s err=%v", record.Status, err)
	}
	events, err := store.Events(task.TaskID)
	if err != nil {
		t.Error(err)
	}
	for _, event := range events {
		if event.Type == taskstore.EventCancelled {
			t.Error("terminal event before exit")
		}
	}
	close(release)
	if response.Status != "cancelling" || !snapshot.CompletedAt.IsZero() || snapshot.Status.String() != "cancelling" {
		t.Errorf("premature completion: response=%s status=%s completed=%v", response.Status, snapshot.Status, snapshot.CompletedAt)
	}
	final := awaitDelegate(t, dm, task.TaskID)
	if final.Status != StatusCancelled || final.CompletedAt.IsZero() || final.Result != "" {
		t.Errorf("final=%+v", final)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		record, ok, err = store.Get(task.TaskID)
		if err != nil || !ok {
			t.Fatalf("record missing: %v", err)
		}
		if record.Status == taskstore.StatusCancelled && !record.CompletedAt.IsZero() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("terminal record missing")
		}
		time.Sleep(time.Millisecond)
	}
	events, err = store.Events(task.TaskID)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, event := range events {
		if event.Type == taskstore.EventCancelled {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("cancel events: %d", n)
	}
}

func TestCancelDuringInitializationDoesNotLeavePendingRecord(t *testing.T) {
	dm := NewDelegateManager(DefaultDelegateConfig())
	store, err := taskstore.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := dm.SetTaskStore(store); err != nil {
		t.Fatal(err)
	}
	dm.SetSessionInitializer(func(task *DelegateTask) error {
		return dm.CancelTask(task.ID, "cancel during setup")
	})
	dm.SetAgentExecutor(func(context.Context, string, string) (string, error) { t.Error("cancelled child ran"); return "", nil })
	raw, err := dm.HandleDelegate(map[string]any{"description": "stop before scheduling"})
	if err != nil {
		t.Fatal(err)
	}
	var response StartResponse
	if err := json.Unmarshal([]byte(raw), &response); err != nil {
		t.Fatal(err)
	}
	rec, ok, err := store.Get(response.TaskID)
	if err != nil || !ok || rec.Status != taskstore.StatusCancelled || response.Status != "cancelled" {
		t.Fatalf("after initialization: status=%s durable=%s err=%v", response.Status, rec.Status, err)
	}
}
