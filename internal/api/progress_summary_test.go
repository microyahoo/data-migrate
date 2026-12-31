package api

import (
	"context"
	"testing"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// shardReadSpy records which shard read path broadcastProgress uses. Loading
// full shard rows (paths/dirs) for every running task filled the business pool
// with multi-megabyte queries (round9: ~13MB per broadcast); the broadcast only
// needs status counters, so it must use the summary read.
type shardReadSpy struct {
	store.Store
	fullReads    int
	summaryReads int
}

func (s *shardReadSpy) ListShardsByTask(taskID string) []*model.Shard {
	s.fullReads++
	return s.Store.ListShardsByTask(taskID)
}

func (s *shardReadSpy) ListShardSummariesByTaskPage(taskID string, offset, limit int, statuses []string, pathQuery, worker string) ([]*model.Shard, int, error) {
	s.summaryReads++
	return s.Store.ListShardSummariesByTaskPage(taskID, offset, limit, statuses, pathQuery, worker)
}

func TestBroadcastProgressReadsShardSummaries(t *testing.T) {
	base := store.NewMemory()
	task := &model.Task{ID: "task-summary", Owner: "owner-1", Status: model.TaskStatusRunning}
	if err := base.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := base.CreateShard(&model.Shard{
		ID: "shard-summary", TaskID: task.ID, Status: model.ShardStatusRunning,
	}); err != nil {
		t.Fatal(err)
	}

	spy := &shardReadSpy{Store: base}
	srv := NewServer(spy, scheduler.New(spy), nil, nil, nil)
	ch := srv.Hub.Subscribe()
	defer srv.Hub.Unsubscribe(ch)

	srv.broadcastProgress(context.Background())

	if spy.summaryReads == 0 {
		t.Fatal("broadcastProgress did not read shard summaries")
	}
	if spy.fullReads != 0 {
		t.Fatalf("broadcastProgress read full shard rows %d time(s), want summaries only", spy.fullReads)
	}
}
