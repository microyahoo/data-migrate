package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fakeShardAttemptHistory struct{ items []store.ShardAttempt }

func (f fakeShardAttemptHistory) ListShardAttempts(context.Context, string) ([]store.ShardAttempt, error) {
	return f.items, nil
}

type fakeAgentLogQuerier struct {
	workerID string
	query    *agentv1.QueryRcloneLogs
	result   *agentv1.LogQueryResult
}

func (f *fakeAgentLogQuerier) QueryAttemptLogs(_ context.Context, workerID string, query *agentv1.QueryRcloneLogs) (*agentv1.LogQueryResult, error) {
	f.workerID = workerID
	f.query = query
	return f.result, nil
}

func TestShardLogsUseAttemptWorkerAndRedactResponse(t *testing.T) {
	st := store.NewMemory()
	now := time.Now().UTC()
	task := &model.Task{ID: "task-1", Owner: "alice"}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	shard := &model.Shard{ID: "shard-1", TaskID: task.ID, AttemptID: "attempt-current", WorkerID: "worker-current", Status: model.ShardStatusSucceeded, CreatedAt: now, UpdatedAt: now}
	if err := st.CreateShard(shard); err != nil {
		t.Fatal(err)
	}
	querier := &fakeAgentLogQuerier{result: &agentv1.LogQueryResult{AttemptId: "attempt-old", Items: []*agentv1.AttemptLogItem{{OccurredAt: timestamppb.New(now), Message: "https://alice:secret@example.test password=hunter2", Stage: "copying"}}}}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AttemptHistory = fakeShardAttemptHistory{items: []store.ShardAttempt{{AttemptID: "attempt-current", AttemptNumber: 2, WorkerID: "worker-current", Status: "running", CreatedAt: now, UpdatedAt: now}, {AttemptID: "attempt-old", AttemptNumber: 1, WorkerID: "worker-old", Status: "failed", CreatedAt: now, UpdatedAt: now}}}
	server.AgentLogQueries = querier
	req := httptest.NewRequest(http.MethodGet, "/api/shards/shard-1/logs?attempt_id=attempt-old&cursor=12", nil)
	req.SetPathValue("id", shard.ID)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()
	server.handleShardLogs(recorder, req)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	if querier.workerID != "worker-old" || querier.query.GetAttemptId() != "attempt-old" || querier.query.GetCursor() != "12" {
		t.Fatalf("query=%+v worker=%s", querier.query, querier.workerID)
	}
	body := recorder.Body.String()
	if strings.Contains(body, "secret") || strings.Contains(body, "hunter2") {
		t.Fatalf("log response leaked credentials: %s", body)
	}
	if !strings.Contains(body, "attempt-current") || !strings.Contains(body, "attempt-old") || !strings.Contains(body, "[REDACTED]") {
		t.Fatalf("response=%s", body)
	}
}
