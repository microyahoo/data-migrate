package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

// Keep upstream tuning/sharing fields aligned with manifest metadata in every
// task query. In-memory tests cannot catch SQL placeholder or scan mismatches.
func TestPostgresTaskManifestAndTuningRoundTrip(t *testing.T) {
	pg := openIntegrationPG(t)
	now := time.Now().UTC()
	task := &model.Task{
		ID: fmt.Sprintf("task-query-%d", now.UnixNano()), Owner: "query-test",
		Name: "manifest tuning", TaskType: model.TaskTypeSync,
		SourceFS: "source:", DestinationFS: "destination:", // Direction removed,
		Status: model.TaskStatusPending, FilterType: model.FilterFileList,
		ManifestMode: true, ListFirstCopy: true, ListFirstType: model.FilterDirList,
		ManifestVersion: "v1", ManifestState: model.ManifestStateListing,
		DiffPrecheck: true, DiffPrecheckTaskID: "diff-1",
		DiffPrecheckMissingPath: "/work/source-missing.txt", DiffPrecheckMissingLines: 5,
		MaxShardsPerWorker: 2, MultiThreadStreams: 16, ShareToken: "test-token", IsPublic: true,
		CreatedAt: now, UpdatedAt: now,
	}
	if err := pg.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), "DELETE FROM tasks WHERE id=$1", task.ID)
	})
	check := func(got *model.Task) {
		t.Helper()
		if got == nil || got.MultiThreadStreams != task.MultiThreadStreams ||
			got.ShareToken != task.ShareToken || got.MaxShardsPerWorker != task.MaxShardsPerWorker ||
			got.DiffPrecheckTaskID != task.DiffPrecheckTaskID || got.DiffPrecheckMissingLines != 5 ||
			got.DiffPrecheckMissingPath != task.DiffPrecheckMissingPath || !got.DiffPrecheck ||
			!got.ListFirstCopy || got.ListFirstType != model.FilterDirList || got.ManifestVersion != "v1" || !got.IsPublic {
			t.Fatalf("task metadata did not round-trip: %+v", got)
		}
	}
	got, _ := pg.GetTask(task.ID)
	check(got)
	task.MultiThreadStreams = 4
	task.MaxShardsPerWorker = 3
	task.ShareToken = "updated-token"
	if err := pg.UpdateTask(task); err != nil {
		t.Fatal(err)
	}
	got, _ = pg.GetTask(task.ID)
	check(got)
	for _, tasks := range [][]*model.Task{pg.ListTasks(), pg.ListTasksByOwner(task.Owner), pg.ListPendingTasks()} {
		found := false
		for _, got := range tasks {
			if got.ID == task.ID {
				check(got)
				found = true
			}
		}
		if !found {
			t.Fatal("task missing from list query")
		}
	}
	if err := pg.SetTaskPublic(task.ID, false); err != nil {
		t.Fatal(err)
	}
	for _, got := range pg.ListPublicTasks() {
		if got.ID == task.ID {
			t.Fatal("unpublished task remains in public task list")
		}
	}
}

func TestPostgresVisibilityUpdateRejectsMissingTasks(t *testing.T) {
	pg := openIntegrationPG(t)
	id := fmt.Sprintf("missing-visibility-%d", time.Now().UnixNano())
	if err := pg.SetTaskPublic(id, true); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("missing task visibility update error = %v", err)
	}
	if err := pg.SetDiffManifestTaskPublic(id, true); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("missing manifest visibility update error = %v", err)
	}
}

func TestPostgresUpdateTaskDoesNotRecountFilterPaths(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	now := time.Now().UTC()
	paths := []string{"path-a", "path-b", "path-c"}
	task := &model.Task{
		ID: fmt.Sprintf("task-path-trigger-%d", now.UnixNano()), Owner: "path-trigger-test",
		TaskType: model.TaskTypeSync, Status: model.TaskStatusPending,
		FilterType: model.FilterFileList, FilterPaths: paths, CreatedAt: now, UpdatedAt: now,
	}
	if err := pg.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pg.DeleteTask(task.ID) })
	checkPaths := func(t *testing.T, expectedPaths []string, expectedCount int) {
		t.Helper()
		storedPaths, err := pg.ListTaskFilterPaths(ctx, task.ID, 0, 100)
		if err != nil || !slices.Equal(storedPaths, expectedPaths) {
			t.Fatalf("paths=%v want=%v error=%v", storedPaths, expectedPaths, err)
		}
		var count int
		if err := pg.pool.QueryRow(ctx, `SELECT filter_paths_count FROM tasks WHERE id=$1`, task.ID).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != expectedCount {
			t.Fatalf("filter_paths_count=%d want=%d", count, expectedCount)
		}
	}
	checkPaths(t, paths, len(paths))
	task.FilterPaths = []string{"must-not-overwrite"}
	task.Status = model.TaskStatusRunning
	task.Priority = 7
	if err := pg.UpdateTask(task); err != nil {
		t.Fatal(err)
	}
	checkPaths(t, paths, len(paths))
	stored, found := pg.GetTask(task.ID)
	if !found || stored.Status != task.Status || stored.Priority != task.Priority {
		t.Fatalf("ordinary update did not persist: %+v", stored)
	}
	t.Run("ordinary update does not invoke count trigger", func(t *testing.T) {
		const sentinelCount = 12345
		if _, err := pg.pool.Exec(ctx, `UPDATE tasks SET filter_paths_count=$2 WHERE id=$1`, task.ID, sentinelCount); err != nil {
			t.Fatal(err)
		}
		task.Status = model.TaskStatusCompleted
		if err := pg.UpdateTask(task); err != nil {
			t.Fatal(err)
		}
		checkPaths(t, paths, sentinelCount)
	})
	if _, err := pg.pool.Exec(ctx, `UPDATE tasks SET filter_paths='["replacement-a","replacement-b"]' WHERE id=$1`, task.ID); err != nil {
		t.Fatal(err)
	}
	checkPaths(t, []string{"replacement-a", "replacement-b"}, 2)
}

// SetTaskDispatchSettings must touch only the two settings columns: a status
// or counter written between the caller's read and this update survives, and a
// nil field keeps the stored value.
func TestPostgresSetTaskDispatchSettingsLeavesRunState(t *testing.T) {
	pg := openIntegrationPG(t)
	now := time.Now().UTC()
	task := &model.Task{
		ID: fmt.Sprintf("task-dispatch-settings-%d", now.UnixNano()), Owner: "settings-test",
		Name: "dispatch settings", TaskType: model.TaskTypeSync,
		SourceFS: "source:", DestinationFS: "destination:",
		Status: model.TaskStatusRunning, Transfers: 4, MaxShardsPerWorker: 1,
		BytesDone: 10, FilesDone: 2,
		CreatedAt: now, UpdatedAt: now,
	}
	if err := pg.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), "DELETE FROM tasks WHERE id=$1", task.ID)
	})

	// The scheduler finalizes after the caller's snapshot was taken.
	if err := pg.UpdateTaskStatus(task.ID, model.TaskStatusCompleted, "done", now); err != nil {
		t.Fatal(err)
	}
	limit, transfers := 2, 16
	if err := pg.SetTaskDispatchSettings(task.ID, &limit, &transfers, now); err != nil {
		t.Fatal(err)
	}
	stored, ok := pg.GetTask(task.ID)
	if !ok {
		t.Fatal("task missing")
	}
	if stored.Status != model.TaskStatusCompleted || stored.LastError != "done" {
		t.Fatalf("run state clobbered: status=%s last_error=%q", stored.Status, stored.LastError)
	}
	if stored.BytesDone != 10 || stored.FilesDone != 2 {
		t.Fatalf("counters clobbered: bytes=%d files=%d", stored.BytesDone, stored.FilesDone)
	}
	if stored.MaxShardsPerWorker != 2 || stored.Transfers != 16 {
		t.Fatalf("settings = limit %d transfers %d, want 2/16", stored.MaxShardsPerWorker, stored.Transfers)
	}

	// A nil field keeps its stored value.
	onlyTransfers := 8
	if err := pg.SetTaskDispatchSettings(task.ID, nil, &onlyTransfers, now); err != nil {
		t.Fatal(err)
	}
	stored, _ = pg.GetTask(task.ID)
	if stored.MaxShardsPerWorker != 2 || stored.Transfers != 8 {
		t.Fatalf("nil field changed the row: limit %d transfers %d, want 2/8", stored.MaxShardsPerWorker, stored.Transfers)
	}
}

// CapacitySharding has to survive every read path: a missed hand-written
// column list would silently return the zero value from that endpoint.
func TestPostgresCapacityShardingRoundTrip(t *testing.T) {
	pg := openIntegrationPG(t)
	now := time.Now().UTC()
	task := &model.Task{
		ID: fmt.Sprintf("task-capacity-sharding-%d", now.UnixNano()), Owner: "capacity-test",
		Name: "capacity sharding", TaskType: model.TaskTypeSync,
		SourceFS: "source:", DestinationFS: "destination:",
		FilterType: model.FilterFileList, Status: model.TaskStatusPending,
		IsPublic: true, CapacitySharding: true,
		CreatedAt: now, UpdatedAt: now,
	}
	if err := pg.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), "DELETE FROM tasks WHERE id=$1", task.ID)
	})

	check := func(label string, got *model.Task) {
		t.Helper()
		if got == nil {
			t.Fatalf("%s: task missing", label)
		}
		if !got.CapacitySharding {
			t.Fatalf("%s: capacity_sharding = false, want true", label)
		}
	}
	find := func(label string, tasks []*model.Task) {
		t.Helper()
		for _, got := range tasks {
			if got.ID == task.ID {
				check(label, got)
				return
			}
		}
		t.Fatalf("%s: task missing", label)
	}

	stored, ok := pg.GetTask(task.ID)
	if !ok {
		t.Fatal("GetTask: task missing")
	}
	check("GetTask", stored)
	find("ListTasks", pg.ListTasks())
	find("ListTasksByOwner", pg.ListTasksByOwner(task.Owner))
	find("ListPublicTasks", pg.ListPublicTasks())
	find("ListPendingTasks", pg.ListPendingTasks())
	if summary, ok := pg.GetTaskSummary(task.ID); !ok {
		t.Fatal("GetTaskSummary: task missing")
	} else {
		check("GetTaskSummary", summary)
	}

	// The full-row UpdateTask has its own placeholder list; bind it both ways.
	task.CapacitySharding = true
	if err := pg.UpdateTask(task); err != nil {
		t.Fatal(err)
	}
	stored, _ = pg.GetTask(task.ID)
	if !stored.CapacitySharding {
		t.Fatal("UpdateTask did not persist capacity_sharding=true")
	}
	task.CapacitySharding = false
	if err := pg.UpdateTask(task); err != nil {
		t.Fatal(err)
	}
	stored, _ = pg.GetTask(task.ID)
	if stored.CapacitySharding {
		t.Fatal("UpdateTask did not persist capacity_sharding=false")
	}
}
