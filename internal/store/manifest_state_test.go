package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

// B-2: manifest_state is a producer-state field, not a task-status mirror.
// Canceling is non-terminal and must not overwrite a committed/listing
// manifest; only the terminal canceled status may do that.
func TestMemoryUpdateTaskStatusDefersManifestCanceled(t *testing.T) {
	st := NewMemory()
	now := time.Now().UTC()
	task := &model.Task{
		ID: "task-manifest-state", Owner: "alice", TaskType: model.TaskTypeSync,
		SourceFS: "source:", DestinationFS: "destination:", Status: model.TaskStatusRunning,
		ManifestMode: true, ManifestState: model.ManifestStateCommitted,
		CreatedAt: now, UpdatedAt: now,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateTaskStatus(task.ID, model.TaskStatusCanceling, "", now); err != nil {
		t.Fatal(err)
	}
	got, ok := st.GetTask(task.ID)
	if !ok || got.Status != model.TaskStatusCanceling || got.ManifestState != model.ManifestStateCommitted {
		t.Fatalf("canceling update changed manifest_state: %+v", got)
	}

	if err := st.UpdateTaskStatus(task.ID, model.TaskStatusDeleting, "", now); err != nil {
		t.Fatal(err)
	}
	got, ok = st.GetTask(task.ID)
	if !ok || got.Status != model.TaskStatusDeleting || got.ManifestState != model.ManifestStateCommitted {
		t.Fatalf("deleting update changed manifest_state: %+v", got)
	}

	if err := st.UpdateTaskStatus(task.ID, model.TaskStatusCanceled, "", now); err != nil {
		t.Fatal(err)
	}
	got, ok = st.GetTask(task.ID)
	if !ok || got.Status != model.TaskStatusCanceled || got.ManifestState != model.ManifestStateCanceled {
		t.Fatalf("canceled update = %+v, want terminal manifest_state=canceled", got)
	}
}

func TestPostgresUpdateTaskStatusDefersManifestCanceled(t *testing.T) {
	pg := openIntegrationPG(t)
	now := time.Now().UTC()
	task := &model.Task{
		ID: fmt.Sprintf("task-manifest-state-%d", now.UnixNano()), Owner: "alice",
		TaskType: model.TaskTypeSync, SourceFS: "source:", DestinationFS: "destination:",
		Status: model.TaskStatusRunning, ManifestMode: true,
		ManifestState: model.ManifestStateCommitted, CreatedAt: now, UpdatedAt: now,
	}
	if err := pg.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), "DELETE FROM tasks WHERE id=$1", task.ID)
	})

	if err := pg.UpdateTaskStatus(task.ID, model.TaskStatusCanceling, "", now); err != nil {
		t.Fatal(err)
	}
	got, _ := pg.GetTask(task.ID)
	if got == nil || got.Status != model.TaskStatusCanceling || got.ManifestState != model.ManifestStateCommitted {
		t.Fatalf("canceling update changed manifest_state: %+v", got)
	}
	if err := pg.UpdateTaskStatus(task.ID, model.TaskStatusDeleting, "", now); err != nil {
		t.Fatal(err)
	}
	got, _ = pg.GetTask(task.ID)
	if got == nil || got.Status != model.TaskStatusDeleting || got.ManifestState != model.ManifestStateCommitted {
		t.Fatalf("deleting update changed manifest_state: %+v", got)
	}
	if err := pg.UpdateTaskStatus(task.ID, model.TaskStatusCanceled, "", now); err != nil {
		t.Fatal(err)
	}
	got, _ = pg.GetTask(task.ID)
	if got == nil || got.Status != model.TaskStatusCanceled || got.ManifestState != model.ManifestStateCanceled {
		t.Fatalf("canceled update = %+v, want terminal manifest_state=canceled", got)
	}
}

func TestMemoryUpdateTaskForManifestImportRejectsStoppedTask(t *testing.T) {
	st := NewMemory()
	now := time.Now().UTC()
	task := &model.Task{
		ID: "task-import-stopped", Owner: "alice", TaskType: model.TaskTypeSync,
		SourceFS: "source:", DestinationFS: "destination:", Status: model.TaskStatusCanceling,
		ManifestMode: true, ManifestState: model.ManifestStateListing,
		CreatedAt: now, UpdatedAt: now,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	next := *task
	next.Status = model.TaskStatusImporting
	next.ManifestState = model.ManifestStateListing
	epoch, written, err := st.UpdateTaskForManifestImport(&next, false)
	if err != nil {
		t.Fatal(err)
	}
	if written || epoch != 0 {
		t.Fatalf("stopped task write accepted: epoch=%d written=%t", epoch, written)
	}
	stored, _ := st.GetTask(task.ID)
	if stored.Status != model.TaskStatusCanceling {
		t.Fatalf("status = %s, want canceling", stored.Status)
	}
}

func TestMemoryUpdateTaskForManifestImportAllowsCanceledTask(t *testing.T) {
	st := NewMemory()
	now := time.Now().UTC()
	task := &model.Task{
		ID: "task-import-canceled", Owner: "alice", TaskType: model.TaskTypeSync,
		SourceFS: "source:", DestinationFS: "destination:", Status: model.TaskStatusCanceled,
		ManifestMode: true, ManifestState: model.ManifestStateCanceled,
		CreatedAt: now, UpdatedAt: now,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	next := *task
	next.Status = model.TaskStatusImporting
	next.ManifestState = model.ManifestStateListing
	next.ManifestSource = "source listing"
	epoch, written, err := st.UpdateTaskForManifestImport(&next, false)
	if err != nil {
		t.Fatal(err)
	}
	if !written || epoch != 1 {
		t.Fatalf("epoch=%d written=%t, want epoch=1 written=true", epoch, written)
	}
	stored, _ := st.GetTask(task.ID)
	if stored.Status != model.TaskStatusImporting || stored.ManifestSource != "source listing" {
		t.Fatalf("stored task = %+v", stored)
	}
}

func TestMemoryUpdateTaskForManifestImportReplacesAndAdvancesEpoch(t *testing.T) {
	st := NewMemory()
	now := time.Now().UTC()
	task := &model.Task{
		ID: "task-import-replace", Owner: "alice", TaskType: model.TaskTypeSync,
		SourceFS: "source:", DestinationFS: "destination:", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestState: model.ManifestStateListing,
		CreatedAt: now, UpdatedAt: now,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	next := *task
	next.Status = model.TaskStatusImporting
	next.ManifestState = model.ManifestStateListing
	next.ManifestSource = "difference precheck"
	next.UpdatedAt = now.Add(time.Second)
	epoch, written, err := st.UpdateTaskForManifestImport(&next, true)
	if err != nil {
		t.Fatal(err)
	}
	if !written || epoch != 1 {
		t.Fatalf("epoch=%d written=%t, want epoch=1 written=true", epoch, written)
	}
	stored, _ := st.GetTask(task.ID)
	if stored.Status != model.TaskStatusImporting || stored.ProgressEpoch != 1 || stored.ManifestSource != "difference precheck" {
		t.Fatalf("stored task = %+v", stored)
	}
}

func TestPostgresUpdateTaskForManifestImportRejectsStoppedAndAdvancesEpoch(t *testing.T) {
	pg := openIntegrationPG(t)
	now := time.Now().UTC()
	task := &model.Task{
		ID: fmt.Sprintf("task-import-race-%d", now.UnixNano()), Owner: "alice",
		TaskType: model.TaskTypeSync, SourceFS: "source:", DestinationFS: "destination:",
		Status: model.TaskStatusImporting, ManifestMode: true,
		ManifestState: model.ManifestStateListing, CreatedAt: now, UpdatedAt: now,
	}
	if err := pg.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), "DELETE FROM tasks WHERE id=$1", task.ID)
	})
	next := *task
	next.ManifestSource = "difference precheck"
	next.UpdatedAt = now.Add(time.Second)
	epoch, written, err := pg.UpdateTaskForManifestImport(&next, true)
	if err != nil {
		t.Fatal(err)
	}
	if !written || epoch != 1 {
		t.Fatalf("epoch=%d written=%t, want epoch=1 written=true", epoch, written)
	}
	if err := pg.UpdateTaskStatus(task.ID, model.TaskStatusCanceling, "", now); err != nil {
		t.Fatal(err)
	}
	next.Status = model.TaskStatusImporting
	if _, written, err := pg.UpdateTaskForManifestImport(&next, false); err != nil {
		t.Fatal(err)
	} else if written {
		t.Fatal("stopped task write accepted")
	}
	stored, _ := pg.GetTask(task.ID)
	if stored.Status != model.TaskStatusCanceling {
		t.Fatalf("status = %s, want canceling", stored.Status)
	}
	if err := pg.UpdateTaskStatus(task.ID, model.TaskStatusCanceled, "", now); err != nil {
		t.Fatal(err)
	}
	next.Status = model.TaskStatusImporting
	if epoch, written, err := pg.UpdateTaskForManifestImport(&next, false); err != nil {
		t.Fatal(err)
	} else if !written || epoch != 2 {
		t.Fatalf("canceled task write: epoch=%d written=%t, want epoch=2 written=true", epoch, written)
	}
}
