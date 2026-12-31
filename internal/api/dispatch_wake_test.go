package api

import (
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// TestHandleManifestShardWrittenWakesOnPromotion pins the wake that makes the
// first shard of a split manifest dispatch immediately.
//
// A manifest task stays "importing" while shards stream in, and the pending
// dispatcher skips its shards until the task is running. Promotion is what
// exposes them, so promoting without a wake leaves the whole task waiting on the
// 30s safety-net tick.
func TestHandleManifestShardWrittenWakesOnPromotion(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-wake", ManifestMode: true, ManifestVersion: "v1",
		FilterType: model.FilterFileList, Status: model.TaskStatusImporting,
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	sch := scheduler.New(st)
	srv := NewServer(st, sch, nil, nil, nil)
	sch.DrainWake()

	srv.HandleManifestShardWritten(&agentv1.ManifestShardWritten{
		TaskId:          task.ID,
		ManifestVersion: "v1",
		ShardIndex:      1,
		Shard:           &agentv1.ManifestShard{Path: "s3:bucket/part-1.txt", Lines: 10, Bytes: 100},
	})

	if !sch.WakeProbe() {
		t.Fatal("promoting a manifest task must wake the dispatcher")
	}
}

// TestHandleManifestShardWrittenDoesNotWakeWhenAlreadyRunning covers the other
// side: once the task is running the promotion is a no-op, and waking again
// would scan the queue for nothing.
func TestHandleManifestShardWrittenDoesNotWakeWhenAlreadyRunning(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-no-wake", ManifestMode: true, ManifestVersion: "v1",
		FilterType: model.FilterFileList, Status: model.TaskStatusRunning,
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	sch := scheduler.New(st)
	srv := NewServer(st, sch, nil, nil, nil)
	sch.DrainWake()

	srv.HandleManifestShardWritten(&agentv1.ManifestShardWritten{
		TaskId:          task.ID,
		ManifestVersion: "v1",
		ShardIndex:      2,
		Shard:           &agentv1.ManifestShard{Path: "s3:bucket/part-2.txt", Lines: 10, Bytes: 100},
	})

	if sch.WakeProbe() {
		t.Fatal("an already-running task must not request another dispatch")
	}
}

// TestHandleManifestShardWrittenWithoutScheduler guards the nil case that the
// bare-Server unit tests rely on.
func TestHandleManifestShardWrittenWithoutScheduler(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-nil-sched", ManifestMode: true, ManifestVersion: "v1",
		FilterType: model.FilterFileList, Status: model.TaskStatusImporting,
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := &Server{Store: st, Hub: NewEventHub(nil, "")}

	// Must not panic.
	srv.HandleManifestShardWritten(&agentv1.ManifestShardWritten{
		TaskId:          task.ID,
		ManifestVersion: "v1",
		ShardIndex:      1,
		Shard:           &agentv1.ManifestShard{Path: "s3:bucket/part.txt", Lines: 3, Bytes: 30},
	})
}
