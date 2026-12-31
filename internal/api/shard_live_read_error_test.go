package api

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// liveShardReadFailure stands in for a transient database error on the
// shard-liveness read that the rescan paths guard on. It reports the failure
// instead of an empty answer, like the PG store must.
type liveShardReadFailure struct {
	store.Store
	err error
}

func (s liveShardReadFailure) TaskHasLiveShards(string) (bool, error) {
	return false, s.err
}

// A failed shard-liveness read must not be read as "no live shards". doScan
// would then delete a reverted manifest's retained shards, and with them the
// stop_job commands StopTask queued, leaving rclone running. The dispatcher
// has already claimed the task as running by the time doScan runs, so the
// error path must also terminalize it; a reverted task may have retained
// shards or none at all (the manifest build failed before producing one).
func TestDoScanRefusesWhenLiveShardReadFails(t *testing.T) {
	for _, tc := range []struct {
		name      string
		withShard bool
	}{
		{name: "retained shard", withShard: true},
		{name: "no shards", withShard: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			memory := store.NewMemory()
			id := fmt.Sprintf("task-live-read-error-%t", tc.withShard)
			task := &model.Task{
				ID: id, Status: model.TaskStatusRunning,
				ManifestState: model.ManifestStateReverted,
				SourceFS:      "srcs3:bucket/videos", DestinationFS: "srcs3:bucket/out",
			}
			if err := memory.CreateTask(task); err != nil {
				t.Fatal(err)
			}
			if tc.withShard {
				if err := memory.CreateShard(&model.Shard{
					ID: "live-" + id, TaskID: task.ID, Status: model.ShardStatusRunning,
					WorkerID: "worker-scan", AttemptID: "attempt-1",
				}); err != nil {
					t.Fatal(err)
				}
			}
			readErr := errors.New("database is unavailable")
			srv := NewServer(liveShardReadFailure{Store: memory, err: readErr}, scheduler.New(memory), nil, nil, nil)

			if _, err := srv.doScan(context.Background(), task); !errors.Is(err, readErr) {
				t.Fatalf("doScan error = %v, want the live-shard read failure", err)
			}
			stored, ok := memory.GetTask(task.ID)
			if !ok {
				t.Fatal("task not found")
			}
			if stored.Status != model.TaskStatusFailed {
				t.Fatalf("status = %s, want failed: a failed read must not strand the claimed task in running", stored.Status)
			}
			// last_error is visible through a share link, so it must not carry
			// the store error (pgx connection errors include host and user).
			if stored.LastError != "check previous run state failed; retry the scan" {
				t.Fatalf("last_error = %q, want the fixed retry message", stored.LastError)
			}
			if strings.Contains(stored.LastError, readErr.Error()) {
				t.Fatalf("last_error leaks the store error: %q", stored.LastError)
			}
			shards := memory.ListShardsByTask(task.ID)
			if tc.withShard {
				if len(shards) != 1 || shards[0].ID != "live-"+id {
					t.Fatalf("doScan deleted shards after a failed live-shard read: %+v", shards)
				}
			} else if len(shards) != 0 {
				t.Fatalf("unexpected shards: %+v", shards)
			}
		})
	}
}

// The rescan endpoint has the same guard above a shard reset. A failed read must
// surface as a server error, not admit the reset the guard exists to prevent.
func TestScanTaskReportsWhenLiveShardReadFails(t *testing.T) {
	memory := store.NewMemory()
	task := &model.Task{
		ID: "task-scan-live-read-error", Owner: "alice", Status: model.TaskStatusCompleted,
		ManifestMode: true, ManifestSource: manifestSourceScan,
		ManifestVersion: "v1", ManifestState: model.ManifestStateCommitted,
		TaskType: model.TaskTypeSync, FilterType: model.FilterFileList,
		ListFirstType: model.FilterDirList,
		SourceFS:      "srcs3:bucket/videos",
	}
	if err := memory.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := memory.CreateShard(&model.Shard{
		ID: "task-scan-live-read-error-shard-000001", TaskID: task.ID,
		Status: model.ShardStatusRunning,
	}); err != nil {
		t.Fatal(err)
	}
	readErr := errors.New("database is unavailable")
	srv := NewServer(liveShardReadFailure{Store: memory, err: readErr}, scheduler.New(memory), nil, nil, nil)
	ctx := auth.WithUser(context.Background(), &auth.User{Username: "alice"})

	if _, err := srv.humaScanTask(ctx, &scanTaskInput{ID: task.ID}); !errors.Is(err, readErr) {
		t.Fatalf("humaScanTask error = %v, want the live-shard read failure", err)
	}
	stored, ok := memory.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found")
	}
	if stored.Status != model.TaskStatusCompleted {
		t.Fatalf("status = %s, want the task untouched after a failed live-shard read", stored.Status)
	}
}

// A share-token reader is not trusted with the store's error text: pgx
// connection errors carry the host and user. The cause must survive for
// logging, but the response message must stay fixed.
func TestSharedTaskDetailHidesStoreReadError(t *testing.T) {
	memory := store.NewMemory()
	task := &model.Task{
		ID: "task-shared-live-read-error", Owner: "alice", ShareToken: "share-token",
		Status: model.TaskStatusCompleted, TaskType: model.TaskTypeSync,
		SourceFS: "srcs3:bucket/videos", DestinationFS: "srcs3:bucket/out",
	}
	if err := memory.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	readErr := errors.New(`failed to connect to host=db.internal user=dataflux: password authentication failed`)
	srv := NewServer(liveShardReadFailure{Store: memory, err: readErr}, scheduler.New(memory), nil, nil, nil)
	ctx := auth.WithUser(context.Background(), &auth.User{Username: "guest"})

	_, err := srv.humaGetTask(ctx, &getTaskInput{ID: task.ID, Share: task.ShareToken})
	var apiErr *apiError
	if !errors.As(err, &apiErr) {
		t.Fatalf("humaGetTask error = %v, want an apiError", err)
	}
	if strings.Contains(apiErr.Message, "db.internal") || strings.Contains(apiErr.Message, "password") {
		t.Fatalf("response message leaks the store error: %q", apiErr.Message)
	}
	if !errors.Is(err, readErr) {
		t.Fatalf("humaGetTask error = %v, want the store read failure preserved as the cause", err)
	}
}
