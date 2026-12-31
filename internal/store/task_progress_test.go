package store

import (
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

func TestMemoryTaskProgressEpochAndMax(t *testing.T) {
	st := NewMemory()
	if err := st.CreateTask(&model.Task{ID: "task-progress", Status: model.TaskStatusRunning}); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	epoch, err := st.BeginTaskProgressEpoch("task-progress", now)
	if err != nil {
		t.Fatal(err)
	}
	if epoch != 1 {
		t.Fatalf("epoch = %d, want 1", epoch)
	}
	if got, err := st.UpdateTaskProgressMax("task-progress", epoch, 70); err != nil || got != 70 {
		t.Fatalf("first max = %d, err=%v, want 70", got, err)
	}
	if got, err := st.UpdateTaskProgressMax("task-progress", epoch, 40); err != nil || got != 70 {
		t.Fatalf("lower max = %d, err=%v, want 70", got, err)
	}
	if _, err := st.UpdateTaskProgressMax("task-progress", epoch-1, 100); err == nil {
		t.Fatal("stale epoch update unexpectedly succeeded")
	}
	next, err := st.BeginTaskProgressEpoch("task-progress", now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if next != 2 {
		t.Fatalf("next epoch = %d, want 2", next)
	}
	if task, ok := st.GetTask("task-progress"); !ok || task.ProgressPct != 0 {
		t.Fatalf("new epoch progress = %#v, want 0", task)
	}
}

func TestMemoryFinalizeCompletedSetsProgress100(t *testing.T) {
	st := NewMemory()
	if err := st.CreateTask(&model.Task{ID: "task-complete", Status: model.TaskStatusRunning}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.BeginTaskProgressEpoch("task-complete", time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpdateTaskProgressMax("task-complete", 1, 75); err != nil {
		t.Fatal(err)
	}
	if err := st.FinalizeTaskResult("task-complete", model.TaskStatusCompleted, "", 0, 0, 0, time.Now()); err != nil {
		t.Fatal(err)
	}
	task, ok := st.GetTask("task-complete")
	if !ok || task.ProgressPct != 100 {
		t.Fatalf("completed progress = %#v, want 100", task)
	}
}
