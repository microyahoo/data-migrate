package scheduler

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

// A command payload the database can never store (SQLSTATE class 22) must fail
// the shard instead of being requeued on every dispatch tick: that retry loop
// is what kept a task "running" forever when a manifest line carried a NUL
// byte. Only the offending shard fails; the task finalizes through its normal
// aggregate.
func TestFailUnpersistableShardFailsShardAndTask(t *testing.T) {
	st := store.NewMemory()
	sch := New(st)
	task := &model.Task{ID: "task-unpersistable", Status: model.TaskStatusRunning, FilterType: model.FilterFileList}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	shard := &model.Shard{
		ID: "shard-unpersistable", TaskID: task.ID, Status: model.ShardStatusPending,
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := st.CreateShard(shard); err != nil {
		t.Fatal(err)
	}

	cause := fmt.Errorf("%w: persist command c1: ERROR: unsupported Unicode escape sequence (SQLSTATE 22P05)", store.ErrCommandPayloadRejected)
	sch.failUnpersistableShard(task, shard, cause)

	shards := st.ListShardsByTask(task.ID)
	if len(shards) != 1 {
		t.Fatalf("shards = %d, want 1", len(shards))
	}
	if shards[0].Status != model.ShardStatusFailed {
		t.Fatalf("shard status = %q, want failed", shards[0].Status)
	}
	if shards[0].FinishedAt == nil {
		t.Fatal("a failed shard must carry finished_at")
	}
	if !strings.Contains(shards[0].LastError, "分片无法派发") || !strings.Contains(shards[0].LastError, "22P05") {
		t.Fatalf("shard error = %q", shards[0].LastError)
	}
	stored, ok := st.GetTask(task.ID)
	if !ok {
		t.Fatal("task disappeared")
	}
	if stored.Status != model.TaskStatusFailed {
		t.Fatalf("task status = %q, want failed", stored.Status)
	}
	if !strings.Contains(stored.LastError, "分片无法派发") {
		t.Fatalf("task error = %q, want the shard failure", stored.LastError)
	}
}

// The failure is conditional: a shard another transition already moved (a
// concurrent cancel or revert) must not be resurrected as failed.
func TestFailUnpersistableShardLeavesNonPendingShardAlone(t *testing.T) {
	st := store.NewMemory()
	core, observed := observer.New(zapcore.DebugLevel)
	sch := New(st, WithLogger(zap.New(core)))
	task := &model.Task{ID: "task-canceled", Status: model.TaskStatusRunning, FilterType: model.FilterFileList}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	shard := &model.Shard{
		ID: "shard-canceled", TaskID: task.ID, Status: model.ShardStatusCanceled,
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := st.CreateShard(shard); err != nil {
		t.Fatal(err)
	}

	cause := fmt.Errorf("%w: persist command c1", store.ErrCommandPayloadRejected)
	sch.failUnpersistableShard(task, shard, cause)

	shards := st.ListShardsByTask(task.ID)
	if len(shards) != 1 || shards[0].Status != model.ShardStatusCanceled {
		t.Fatalf("a canceled shard must not be resurrected: %+v", shards)
	}
	if stored, ok := st.GetTask(task.ID); !ok || stored.Status != model.TaskStatusRunning {
		t.Fatalf("task status must stay untouched: %+v", stored)
	}
	// The debug line is the only record of why the failure error log is absent.
	entries := observed.FilterMessage("scheduler: unpersistable shard was already moved by another transition; leaving it alone").All()
	if len(entries) != 1 {
		t.Fatalf("expected one debug entry for the losing transition, got %d", len(entries))
	}
	fields := entries[0].ContextMap()
	if fields["shard_id"] != "shard-canceled" || fields["status"] != string(model.ShardStatusCanceled) {
		t.Fatalf("debug entry must carry the winning state: %v", fields)
	}
}
