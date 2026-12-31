package api

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func newRetryFailedShardsServer(t *testing.T) (*Server, *store.Memory) {
	t.Helper()
	st := store.NewMemory()
	return NewServer(st, scheduler.New(st), nil, nil, nil), st
}

// createRetryFailedShardsTask stores a task owner'ed by alice plus one shard of
// each state the handler must distinguish.
func createRetryFailedShardsTask(t *testing.T, st *store.Memory, status model.TaskStatus) *model.Task {
	t.Helper()
	now := time.Now()
	task := &model.Task{
		ID: "task-1", Name: "retry-me", Owner: "alice", Status: status,
		LastError: "boom", BytesDone: 100, FilesDone: 10,
		CreatedAt: now, UpdatedAt: now,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	for _, shard := range []*model.Shard{
		{ID: "failed-1", TaskID: task.ID, Status: model.ShardStatusFailed, LastError: "boom", BytesDone: 10, FilesDone: 1},
		{ID: "failed-2", TaskID: task.ID, Status: model.ShardStatusFailed, LastError: "boom", BytesDone: 10, FilesDone: 1},
		{ID: "interrupted", TaskID: task.ID, Status: model.ShardStatusInterrupted, LastError: "lost", BytesDone: 5, FilesDone: 1},
		{ID: "succeeded", TaskID: task.ID, Status: model.ShardStatusSucceeded, BytesDone: 20, FilesDone: 2},
		{ID: "running", TaskID: task.ID, Status: model.ShardStatusRunning, BytesDone: 3, FilesDone: 1},
	} {
		if err := st.CreateShard(shard); err != nil {
			t.Fatal(err)
		}
	}
	return task
}

func ownerContext(username string) context.Context {
	return auth.WithUser(context.Background(), &auth.User{Username: username})
}

func apiStatus(t *testing.T, err error) int {
	t.Helper()
	var failure *apiError
	if !errors.As(err, &failure) {
		t.Fatalf("err = %v, want *apiError", err)
	}
	return failure.status
}

// TestRetryFailedShardsHandler covers the bulk retry endpoint: the owner may
// call it, it resets every failed/interrupted shard (not just a page), and it
// leaves succeeded/running shards alone.
func TestRetryFailedShardsHandler(t *testing.T) {
	server, st := newRetryFailedShardsServer(t)
	task := createRetryFailedShardsTask(t, st, model.TaskStatusFailed)

	out, err := server.humaRetryFailedShards(ownerContext("alice"), &retryFailedShardsInput{ID: task.ID})
	if err != nil {
		t.Fatalf("owner retry: %v", err)
	}
	if out.Body.RetriedShards != 3 || out.Body.SkippedShards != 0 {
		t.Fatalf("retried_shards/skipped_shards = %d/%d, want 3/0", out.Body.RetriedShards, out.Body.SkippedShards)
	}
	for shardID, want := range map[string]model.ShardStatus{
		"failed-1": model.ShardStatusPending, "failed-2": model.ShardStatusPending,
		"interrupted": model.ShardStatusPending,
		"succeeded":   model.ShardStatusSucceeded, "running": model.ShardStatusRunning,
	} {
		shard, ok := st.GetShard(shardID)
		if !ok || shard.Status != want {
			t.Errorf("shard %s status = %v, want %s", shardID, shard, want)
		}
	}
	stored, _ := st.GetTask(task.ID)
	if stored.Status != model.TaskStatusRunning || stored.LastError != "" || stored.BytesDone != 0 || stored.FilesDone != 0 {
		t.Fatalf("task after retry = %+v", stored)
	}

	// Nothing left to retry: a no-op that reports zero and does not fail.
	out, err = server.humaRetryFailedShards(ownerContext("alice"), &retryFailedShardsInput{ID: task.ID})
	if err != nil || out.Body.RetriedShards != 0 {
		t.Fatalf("second retry = %+v, %v", out, err)
	}
}

func TestRetryFailedShardsRequiresOwnerOrAdmin(t *testing.T) {
	server, st := newRetryFailedShardsServer(t)
	task := createRetryFailedShardsTask(t, st, model.TaskStatusFailed)

	if _, err := server.humaRetryFailedShards(ownerContext("bob"), &retryFailedShardsInput{ID: task.ID}); apiStatus(t, err) != http.StatusNotFound {
		t.Fatalf("non-owner status = %d, want 404", apiStatus(t, err))
	}

	adminCtx := auth.WithUser(context.Background(), &auth.User{Username: "root", IsAdmin: true})
	if _, err := server.humaRetryFailedShards(adminCtx, &retryFailedShardsInput{ID: task.ID}); err != nil {
		t.Fatalf("admin retry: %v", err)
	}
}

func TestRetryFailedShardsRejections(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status model.TaskStatus
		state  model.ManifestState
	}{
		{name: "canceled", status: model.TaskStatusCanceled},
		{name: "canceling", status: model.TaskStatusCanceling},
		{name: "deleting", status: model.TaskStatusDeleting},
		{name: "reverted scan manifest", status: model.TaskStatusFailed, state: model.ManifestStateReverted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, st := newRetryFailedShardsServer(t)
			task := createRetryFailedShardsTask(t, st, tc.status)
			task.ManifestState = tc.state
			if err := st.UpdateTask(task); err != nil {
				t.Fatal(err)
			}
			if _, err := server.humaRetryFailedShards(ownerContext("alice"), &retryFailedShardsInput{ID: task.ID}); apiStatus(t, err) != http.StatusConflict {
				t.Fatalf("status = %d, want 409", apiStatus(t, err))
			}
			shard, _ := st.GetShard("failed-1")
			if shard.Status != model.ShardStatusFailed {
				t.Fatalf("rejected retry mutated shard: %+v", shard)
			}
		})
	}
}

// TestRetryFailedShardsNothingToRetryKeepsTerminalTask pins the no-op path: a
// task without failed/interrupted shards must stay in its terminal state.
func TestRetryFailedShardsNothingToRetryKeepsTerminalTask(t *testing.T) {
	server, st := newRetryFailedShardsServer(t)
	now := time.Now()
	task := &model.Task{ID: "task-1", Name: "done", Owner: "alice", Status: model.TaskStatusFailed, CreatedAt: now, UpdatedAt: now}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(&model.Shard{ID: "succeeded", TaskID: task.ID, Status: model.ShardStatusSucceeded}); err != nil {
		t.Fatal(err)
	}
	out, err := server.humaRetryFailedShards(ownerContext("alice"), &retryFailedShardsInput{ID: task.ID})
	if err != nil || out.Body.RetriedShards != 0 {
		t.Fatalf("retry = %+v, %v", out, err)
	}
	stored, _ := st.GetTask(task.ID)
	if stored.Status != model.TaskStatusFailed {
		t.Fatalf("no-op retry moved task to %s", stored.Status)
	}
}
