package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestLiveShardSpeedCountsOnlyInFlightShards(t *testing.T) {
	shards := []*model.Shard{
		{Status: model.ShardStatusRunning, AvgSpeed: 100},
		{Status: model.ShardStatusDispatched, AvgSpeed: 50},
		{Status: model.ShardStatusSucceeded, AvgSpeed: 900},
		{Status: model.ShardStatusPending, AvgSpeed: 900},
	}
	if got := liveShardSpeed(shards); got != 150 {
		t.Fatalf("liveShardSpeed = %v, want 150", got)
	}
}

// The task detail must report the same live speed the SSE ticker publishes, so
// the first render does not depend on having received a task_progress event.
func TestTaskDetailReportsLiveSpeedWhileRunning(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-speed", Owner: "alice", Name: "speed", Status: model.TaskStatusRunning}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	for _, sh := range []*model.Shard{
		{ID: "s1", TaskID: task.ID, Status: model.ShardStatusRunning, AvgSpeed: 1000},
		{ID: "s2", TaskID: task.ID, Status: model.ShardStatusRunning, AvgSpeed: 500},
	} {
		if err := st.CreateShard(sh); err != nil {
			t.Fatal(err)
		}
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	req := httptest.NewRequest(http.MethodGet, "/api/tasks/"+task.ID, nil)
	req.SetPathValue("id", task.ID)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var body struct {
		AvgSpeed float64 `json:"avg_speed"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body.AvgSpeed != 1500 {
		t.Fatalf("avg_speed = %v, want 1500", body.AvgSpeed)
	}
}
