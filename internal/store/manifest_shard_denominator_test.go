package store

import (
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

// rclone's core/stats totalTransfers is a derived value
// (transferQueue + transfers + transferring) and transiently overshoots the
// real file count. A file_list manifest shard knows its exact denominator
// (the manifest line count) up front, so a progress sample must not raise it.
// dir_list manifests count directories, not files, and keep sampling.
func TestManifestFileListShardTotalFilesIgnoresTransientOverCount(t *testing.T) {
	st := NewMemory()
	if err := st.CreateTask(&model.Task{
		ID: "task-denom", Status: model.TaskStatusRunning, ManifestMode: true,
		FilterType: model.FilterFileList, ManifestVersion: "v1",
	}); err != nil {
		t.Fatal(err)
	}
	manifestShard := &model.Shard{
		ID: "task-denom-shard-000198", TaskID: "task-denom",
		Status: model.ShardStatusRunning, ManifestPath: "/wd/part-000198.txt",
		TotalFiles: 50000, AttemptID: "attempt-manifest", UpdatedAt: time.Now(),
	}
	created, err := st.CreateManifestShard(manifestShard, "v1")
	if err != nil || !created {
		t.Fatalf("create manifest shard created=%t err=%v", created, err)
	}
	if err := st.UpdateAttemptProgress("attempt-manifest", 100, 100, 50001, 1000, 0, time.Now()); err != nil {
		t.Fatal(err)
	}
	got, ok := st.GetShard(manifestShard.ID)
	if !ok {
		t.Fatal("manifest shard not found")
	}
	if got.TotalFiles != 50000 {
		t.Fatalf("manifest shard total_files = %d, want the prefilled 50000", got.TotalFiles)
	}
	stale, ok := st.GetShard(manifestShard.ID)
	if !ok {
		t.Fatal("manifest shard not found")
	}
	stale.TotalFiles = 50001
	if err := st.UpdateShard(stale); err != nil {
		t.Fatal(err)
	}
	got, ok = st.GetShard(manifestShard.ID)
	if !ok {
		t.Fatal("manifest shard not found after full-row write")
	}
	if got.TotalFiles != 50000 {
		t.Fatalf("after stale full-row write total_files = %d, want the prefilled 50000", got.TotalFiles)
	}

	if err := st.CreateTask(&model.Task{
		ID: "task-denom-dir", Status: model.TaskStatusRunning, ManifestMode: true,
		FilterType: model.FilterDirList, ManifestVersion: "v1",
	}); err != nil {
		t.Fatal(err)
	}
	dirShard := &model.Shard{
		ID: "task-denom-dir-shard-000001", TaskID: "task-denom-dir",
		Status: model.ShardStatusRunning, ManifestPath: "/wd/dir-000001.txt",
		AttemptID: "attempt-dir", UpdatedAt: time.Now(),
	}
	if created, err := st.CreateManifestShard(dirShard, "v1"); err != nil || !created {
		t.Fatalf("create dir manifest shard created=%t err=%v", created, err)
	}
	if err := st.UpdateAttemptProgress("attempt-dir", 100, 100, 123, 1000, 0, time.Now()); err != nil {
		t.Fatal(err)
	}
	got, ok = st.GetShard(dirShard.ID)
	if !ok {
		t.Fatal("dir manifest shard not found")
	}
	if got.TotalFiles != 123 {
		t.Fatalf("dir manifest shard total_files = %d, want sampling to reach 123", got.TotalFiles)
	}

	if err := st.CreateTask(&model.Task{ID: "task-plain", Status: model.TaskStatusRunning}); err != nil {
		t.Fatal(err)
	}
	plainShard := &model.Shard{
		ID: "task-plain-shard-000001", TaskID: "task-plain",
		Status: model.ShardStatusRunning, AttemptID: "attempt-plain", UpdatedAt: time.Now(),
	}
	if err := st.CreateShard(plainShard); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateAttemptProgress("attempt-plain", 100, 100, 50001, 1000, 0, time.Now()); err != nil {
		t.Fatal(err)
	}
	got, ok = st.GetShard(plainShard.ID)
	if !ok {
		t.Fatal("plain shard not found")
	}
	if got.TotalFiles != 50001 {
		t.Fatalf("plain shard total_files = %d, want the sampled 50001", got.TotalFiles)
	}
}
