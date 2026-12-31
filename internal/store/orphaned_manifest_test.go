package store

import (
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

// A sweep decides from a ListTasks snapshot. If a retry starts a new progress
// epoch before the failure lands, the stale decision must not fail the new
// run. A nil epoch keeps the legacy (producer-error) callers working.
func TestFailOrphanedManifestRequiresMatchingEpoch(t *testing.T) {
	st := NewMemory()
	task := &model.Task{
		ID: "task-orphan", Status: model.TaskStatusRunning, ManifestMode: true,
		ManifestState: model.ManifestStateListing, ManifestShards: 0, ProgressEpoch: 7,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}

	stale := int64(6)
	if failed, err := st.FailOrphanedManifest(task.ID, &stale, "Server restarted", time.Now()); err != nil || failed {
		t.Fatalf("stale epoch: failed=%t err=%v, want false", failed, err)
	}
	got, ok := st.GetTask(task.ID)
	if !ok || got.Status != model.TaskStatusRunning {
		t.Fatalf("stale epoch changed the task: %+v", got)
	}

	current := int64(7)
	if failed, err := st.FailOrphanedManifest(task.ID, &current, "Server restarted", time.Now()); err != nil || !failed {
		t.Fatalf("current epoch: failed=%t err=%v, want true", failed, err)
	}
	got, ok = st.GetTask(task.ID)
	if !ok || got.Status != model.TaskStatusFailed || got.ManifestState != model.ManifestStateFailed {
		t.Fatalf("current epoch did not fail the task: %+v", got)
	}
}

func TestFailOrphanedManifestNilEpochKeepsLegacyCallers(t *testing.T) {
	st := NewMemory()
	task := &model.Task{
		ID: "task-orphan-legacy", Status: model.TaskStatusRunning, ManifestMode: true,
		ManifestState: model.ManifestStateListing, ProgressEpoch: 11,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if failed, err := st.FailOrphanedManifest(task.ID, nil, "Server restarted", time.Now()); err != nil || !failed {
		t.Fatalf("nil epoch: failed=%t err=%v, want true", failed, err)
	}
}
