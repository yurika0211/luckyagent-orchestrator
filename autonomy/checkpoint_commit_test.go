package autonomy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestCheckpointRetrySurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.json")
	must := func(e error) {
		if e != nil {
			t.Fatal(e)
		}
	}
	q := NewTaskQueue(2)
	_, err := q.EnablePersistence(path)
	must(err)
	tsk, err := q.AddWithError("demo", "example", PriorityNormal, nil)
	must(err)
	claimed, err := q.ClaimTask(tsk.ID, "worker")
	must(err)
	ex := NewExecution(q, claimed)
	must(os.Rename(path, path+".saved"))
	must(os.Mkdir(path, 0700))
	err = ex.SaveCheckpoint([]byte(`{"step":1}`))
	if err == nil {
		t.Fatal("expected failure")
	}
	must(os.Rename(path, path+".blocked"))
	must(os.Rename(path+".saved", path))
	must(ex.SaveCheckpoint([]byte(`{"step":2}`)))
	before, _ := q.Get(tsk.ID)
	rest := NewTaskQueue(2)
	_, err = rest.EnablePersistence(path)
	must(err)
	after, _ := rest.Get(tsk.ID)
	if string(after.Checkpoint) != string(before.Checkpoint) {
		t.Fatalf("confirmed %s replayed %s", before.Checkpoint, after.Checkpoint)
	}
}

func TestCheckpointCommitBoundaries(t *testing.T) {
	for _, n := range []int{0, 1, 31, 32, 33} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			q, path := persistedQueue(t)
			task := q.Add("one", "", PriorityNormal, nil)
			claimed, err := q.ClaimTask(task.ID, "worker")
			if err != nil {
				t.Fatal(err)
			}
			exec := NewExecution(q, claimed)
			var want string
			for i := 1; i <= n; i++ {
				want = fmt.Sprintf(`{"step":%d}`, i)
				if err := exec.SaveCheckpoint([]byte(want)); err != nil {
					t.Fatal(err)
				}
			}
			// Simulate a crash after journal sync but before the snapshot rename.
			q.mu.Lock()
			err = q.appendCheckpointEventLocked(claimed, []byte(`{"uncommitted":true}`))
			q.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			log := q.checkpointEventsPath()
			file, err := os.OpenFile(log, os.O_APPEND|os.O_WRONLY, 0600)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := file.WriteString(`{"partial"`); err != nil {
				t.Fatal(err)
			}
			if err := file.Close(); err != nil {
				t.Fatal(err)
			}
			r := NewTaskQueue(2)
			if _, err = r.EnablePersistence(path); err != nil {
				t.Fatal(err)
			}
			got, ok := r.Get(task.ID)
			if !ok || string(got.Checkpoint) != want {
				t.Fatalf("step %d: got %s want %s", n, got.Checkpoint, want)
			}
			next, err := r.ClaimTask(task.ID, "next")
			if err != nil {
				t.Fatal(err)
			}
			if err = NewExecution(r, next).SaveCheckpoint([]byte(`{"retry":true}`)); err != nil {
				t.Fatal(err)
			}
			again := NewTaskQueue(2)
			if _, err = again.EnablePersistence(path); err != nil {
				t.Fatal(err)
			}
			got, _ = again.Get(task.ID)
			if string(got.Checkpoint) != `{"retry":true}` {
				t.Fatal("retry lost")
			}
		})
	}
}

func TestCheckpointLegacyAndMissingPrefix(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		q, path := persistedQueue(t)
		task := q.Add("one", "", PriorityNormal, nil)
		claimed, err := q.ClaimTask(task.ID, "worker")
		if err != nil {
			t.Fatal(err)
		}
		if err = NewExecution(q, claimed).SaveCheckpoint([]byte(`{"step":3}`)); err != nil {
			t.Fatal(err)
		}
		snap, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		r := NewTaskQueue(2)
		if !legacy {
			if err = os.Truncate(q.checkpointEventsPath(), 1); err != nil {
				t.Fatal(err)
			}
			if _, err = r.EnablePersistence(path); err == nil {
				t.Fatal("missing committed bytes accepted")
			}
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(snap, after) {
				t.Fatal("corrupt snapshot overwritten")
			}
			continue
		}
		var state persistedTaskQueue
		if err = json.Unmarshal(snap, &state); err != nil {
			t.Fatal(err)
		}
		state.CheckpointBytes = nil
		raw, err := json.Marshal(state)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		if _, err = r.EnablePersistence(path); err != nil {
			t.Fatal(err)
		}
		got, _ := r.Get(task.ID)
		if string(got.Checkpoint) != `{"step":3}` {
			t.Fatal("legacy checkpoint lost")
		}
	}
}
