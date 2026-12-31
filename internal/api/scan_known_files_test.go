package api

import (
	"context"
	"testing"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// Root-level files take their paths from ListTopLevel's file half, so every
// entry is a confirmed regular file. Marking the shard lets the Agent replace
// the per-path IncludeRule list with --files-from-raw; otherwise an inline list
// of tens of thousands of paths makes rclone match every source entry against
// every rule.
func TestDoScanDirListMarksRootFileShardsKnownFiles(t *testing.T) {
	srv, task := newAutoDirListScan(t, "task-known-files", []string{"dir1/"}, []string{"root1.bin", "root2.bin"})
	if _, err := srv.doScanDirList(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	shards := srv.Store.ListShardsByTask(task.ID)
	if len(shards) != 2 {
		t.Fatalf("stored %d shards, want 2 (one dir, one root-file shard)", len(shards))
	}
	for _, shard := range shards {
		switch {
		case len(shard.Dirs) > 0:
			if shard.KnownFiles {
				t.Fatalf("dir shard %s marked KnownFiles: its entries are directories", shard.ID)
			}
		case len(shard.Paths) > 0:
			if !shard.KnownFiles {
				t.Fatalf("root-file shard %s not marked KnownFiles: paths=%v", shard.ID, shard.Paths)
			}
		default:
			t.Fatalf("shard %s carries neither dirs nor paths", shard.ID)
		}
	}
}

// User-supplied file lists are not stat-checked: entries may mix files and
// directories. A files-from-raw entry that names a directory does not recurse,
// so these shards must keep the IncludeRule representation (which emits both
// "/p" and "/p/**").
func TestDoScanFileListLeavesKnownFilesUnset(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-unconfirmed-paths", Owner: "o", Status: model.TaskStatusRunning,
		FilterType:  model.FilterFileList,
		FilterPaths: []string{"/a/f1", "/a/f2", "/b"},
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	if _, err := srv.doScanFileList(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	for _, shard := range st.ListShardsByTask(task.ID) {
		if shard.KnownFiles {
			t.Fatalf("file_list shard %s marked KnownFiles: entries are not confirmed files", shard.ID)
		}
	}
}

func newAutoDirListScan(t *testing.T, taskID string, dirs, files []string) (*Server, *model.Task) {
	t.Helper()
	st := store.NewMemory()
	if err := st.RegisterWorker(&model.Worker{
		ID: "worker-scan", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRemote(&model.Remote{
		ID: "remote-src", Name: "srcs3", Type: "s3", Params: map[string]string{},
	}); err != nil {
		t.Fatal(err)
	}
	task := &model.Task{
		ID: taskID, Owner: "alice", Status: model.TaskStatusRunning,
		FilterType: model.FilterDirList, SourceFS: "srcs3:bucket/",
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.workerOperationsFactory = func(*model.Worker) workerOperations {
		return &scanWorker{dirs: dirs, files: files}
	}
	return srv, task
}
