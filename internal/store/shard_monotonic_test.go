package store

import (
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

// Memory store: total_files is monotonic across every write path. Prefilled
// or sampled denominators must survive a lower progress sample (rclone's
// rolling denominator can start below the manifest count) and stale full-row
// rewrites (scheduler retry/stop paths hold shard copies read earlier).
// files_done stays absolute — requeue relies on zeroing it.
func TestMemoryTotalFilesMonotonic(t *testing.T) {
	st := NewMemory()
	if err := st.CreateTask(&model.Task{ID: "task-mono", Owner: "o", Status: model.TaskStatusRunning}); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if err := st.CreateShard(&model.Shard{
		ID: "s1", TaskID: "task-mono", Status: model.ShardStatusRunning,
		AttemptID: "att-mono", TotalFiles: 1000,
	}); err != nil {
		t.Fatal(err)
	}
	assertTotal := func(want int64, stage string) {
		t.Helper()
		got, ok := st.GetShard("s1")
		if !ok {
			t.Fatalf("%s: shard missing", stage)
		}
		if got.TotalFiles != want {
			t.Fatalf("%s: total_files = %d, want %d", stage, got.TotalFiles, want)
		}
	}

	// A lower sample must not drag the prefilled denominator down.
	if err := st.UpdateShardProgress("s1", 100, 50, 500, 0, 0, now); err != nil {
		t.Fatal(err)
	}
	assertTotal(1000, "after lower sample")

	// A higher sample raises it.
	if err := st.UpdateShardProgress("s1", 200, 60, 1200, 0, 0, now); err != nil {
		t.Fatal(err)
	}
	assertTotal(1200, "after higher sample")

	// A stale full-row copy (read before any sample landed, so TotalFiles=0)
	// must not regress the denominator. Memory.GetShard returns the shared
	// pointer, so the stale copy is built independently to mimic a caller
	// holding an older snapshot.
	stale := &model.Shard{
		ID: "s1", TaskID: "task-mono", Status: model.ShardStatusRunning,
		AttemptID: "att-mono", BytesDone: 200, FilesDone: 60,
	}
	if err := st.UpdateShard(stale); err != nil {
		t.Fatal(err)
	}
	assertTotal(1200, "after stale UpdateShard")

	// Attempt-scoped progress obeys the same rule.
	if err := st.UpdateAttemptProgress("att-mono", 300, 70, 800, 0, 0, now); err != nil {
		t.Fatal(err)
	}
	assertTotal(1200, "after lower attempt sample")
	if err := st.UpdateAttemptProgress("att-mono", 400, 80, 2000, 0, 0, now); err != nil {
		t.Fatal(err)
	}
	assertTotal(2000, "after higher attempt sample")
}

// A zero sample is what the Agent reports when rclone answers core/stats for a
// stats group that no longer exists — evicted by --max-stats-groups, or deleted
// while the job is still running. rclone returns HTTP 200 with every counter at
// zero, so the Agent cannot tell it apart from a job that has not started yet.
// Applying that sample would wipe the shard's accumulated bytes and files and
// collapse the whole task's progress to 0.
func TestMemoryProgressDoesNotRegressOnZeroSample(t *testing.T) {
	st := NewMemory()
	if err := st.CreateTask(&model.Task{ID: "task-zero", Owner: "o", Status: model.TaskStatusRunning}); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if err := st.CreateShard(&model.Shard{
		ID: "s-zero", TaskID: "task-zero", Status: model.ShardStatusRunning,
		AttemptID: "att-zero", TotalFiles: 1000,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateShardProgress("s-zero", 4096, 40, 1000, 8192, 10, now); err != nil {
		t.Fatal(err)
	}
	assertProgress := func(wantBytes, wantFiles int64, stage string) {
		t.Helper()
		got, ok := st.GetShard("s-zero")
		if !ok {
			t.Fatalf("%s: shard missing", stage)
		}
		if got.BytesDone != wantBytes || got.FilesDone != wantFiles {
			t.Fatalf("%s: bytes/files = %d/%d, want %d/%d",
				stage, got.BytesDone, got.FilesDone, wantBytes, wantFiles)
		}
	}

	// The group disappeared mid-transfer: the next samples are all zero.
	if err := st.UpdateAttemptProgress("att-zero", 0, 0, 0, 0, 0, now); err != nil {
		t.Fatal(err)
	}
	assertProgress(4096, 40, "after zero attempt sample")

	if err := st.UpdateShardProgress("s-zero", 0, 0, 1000, 8192, 0, now); err != nil {
		t.Fatal(err)
	}
	assertProgress(4096, 40, "after zero shard sample")

	// Progress still advances once real samples return.
	if err := st.UpdateAttemptProgress("att-zero", 8192, 80, 1000, 8192, 20, now); err != nil {
		t.Fatal(err)
	}
	assertProgress(8192, 80, "after real sample")
}

// A settled file_list manifest knows its exact file denominator from the
// manifest split. ReconcileTaskShardCounters must use manifest_lines instead
// of summing per-shard samples: shards created before the per-shard prefill
// carry rclone's rolling totalTransfers, which can undershoot the real line
// count and leave the task reporting more files done than total. dir_list
// manifests count directories in manifest_lines, so they keep the sampled
// sum.
func TestMemoryReconcilePrefersSettledManifestLines(t *testing.T) {
	newTask := func(t *testing.T, st *Memory, id string, filter model.FilterType, lines int) string {
		t.Helper()
		if err := st.CreateTask(&model.Task{
			ID: id, Owner: "o", Status: model.TaskStatusRunning,
			FilterType: filter, ManifestMode: true,
			ManifestState: model.ManifestStateCommitted,
			ManifestLines: lines, ManifestShards: 2, ShardsTotal: 2,
		}); err != nil {
			t.Fatal(err)
		}
		for _, s := range []*model.Shard{
			{ID: id + "-1", TaskID: id, Status: model.ShardStatusSucceeded, FilesDone: 264722, TotalFiles: 1787},
			{ID: id + "-2", TaskID: id, Status: model.ShardStatusRunning, FilesDone: 300134, TotalFiles: 6605},
		} {
			if err := st.CreateShard(s); err != nil {
				t.Fatal(err)
			}
		}
		return id
	}

	st := NewMemory()
	fileList := newTask(t, st, "task-filelist", model.FilterFileList, 1000000)
	if err := st.ReconcileTaskShardCounters(fileList); err != nil {
		t.Fatal(err)
	}
	got, ok := st.GetTask(fileList)
	if !ok {
		t.Fatal("task disappeared")
	}
	if got.TotalFiles != 1000000 {
		t.Fatalf("file_list total_files = %d, want 1000000 manifest lines", got.TotalFiles)
	}
	if got.ShardFilesDone != 564856 {
		t.Fatalf("shard_files_done = %d, want 564856", got.ShardFilesDone)
	}

	dirList := newTask(t, st, "task-dirlist", model.FilterDirList, 12)
	if err := st.ReconcileTaskShardCounters(dirList); err != nil {
		t.Fatal(err)
	}
	got, ok = st.GetTask(dirList)
	if !ok {
		t.Fatal("task disappeared")
	}
	if got.TotalFiles != 1787+6605 {
		t.Fatalf("dir_list total_files = %d, want the sampled sum 8392", got.TotalFiles)
	}

	// Insight tasks keep their own scan semantics even if a future path gives
	// one a file_list manifest, mirroring model.Task.ManifestFileTotal and the
	// PostgreSQL reconcile.
	if err := st.CreateTask(&model.Task{
		ID: "task-insight", Owner: "o", Status: model.TaskStatusRunning,
		TaskType: model.TaskTypeInsight, FilterType: model.FilterFileList,
		ManifestMode: true, ManifestState: model.ManifestStateCommitted,
		ManifestLines: 1000000, ManifestShards: 2, ShardsTotal: 2,
	}); err != nil {
		t.Fatal(err)
	}
	for _, s := range []*model.Shard{
		{ID: "task-insight-1", TaskID: "task-insight", Status: model.ShardStatusSucceeded, FilesDone: 100, TotalFiles: 100},
		{ID: "task-insight-2", TaskID: "task-insight", Status: model.ShardStatusRunning, FilesDone: 50, TotalFiles: 200},
	} {
		if err := st.CreateShard(s); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.ReconcileTaskShardCounters("task-insight"); err != nil {
		t.Fatal(err)
	}
	got, ok = st.GetTask("task-insight")
	if !ok {
		t.Fatal("task disappeared")
	}
	if got.TotalFiles != 300 {
		t.Fatalf("insight total_files = %d, want the sampled sum 300", got.TotalFiles)
	}
}

// A manifest that is still listing has no trustworthy manifest_lines yet;
// the reconciled task must keep the shard-sum semantics until it commits.
func TestMemoryReconcileListingManifestKeepsSampledSum(t *testing.T) {
	st := NewMemory()
	if err := st.CreateTask(&model.Task{
		ID: "task-listing", Owner: "o", Status: model.TaskStatusRunning,
		FilterType: model.FilterFileList, ManifestMode: true,
		ManifestState: model.ManifestStateListing,
		ManifestLines: 1000000, ManifestShards: 0,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(&model.Shard{
		ID: "task-listing-1", TaskID: "task-listing", Status: model.ShardStatusRunning,
		FilesDone: 10, TotalFiles: 100,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.ReconcileTaskShardCounters("task-listing"); err != nil {
		t.Fatal(err)
	}
	got, ok := st.GetTask("task-listing")
	if !ok {
		t.Fatal("task disappeared")
	}
	if got.TotalFiles != 100 {
		t.Fatalf("listing total_files = %d, want the sampled 100", got.TotalFiles)
	}
}
