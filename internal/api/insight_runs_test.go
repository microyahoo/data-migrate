package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

// TestHandleListTasksIncludesInsightRuns pins the list enrichment that lets
// the UI offer the CSV download whenever a completed run exists — including
// while a newer run is in flight (status running must not hide the entry).
func TestHandleListTasksIncludesInsightRuns(t *testing.T) {
	st := store.NewMemory()
	insight := &model.Task{
		ID: "insight-1", Owner: "iam:user-1", TaskType: model.TaskTypeInsight,
		Status: model.TaskStatusRunning, // re-running right now
	}
	sync := &model.Task{
		ID: "sync-1", Owner: "iam:user-1", TaskType: model.TaskTypeSync,
		Status: model.TaskStatusCompleted,
	}
	for _, task := range []*model.Task{insight, sync} {
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
	}
	runA := time.Date(2026, 8, 20, 9, 0, 0, 0, time.UTC)
	runB := runA.Add(24 * time.Hour)
	for _, snapshot := range []*model.InsightSnapshot{
		{ID: "s1", TaskID: "insight-1", ShardID: "s1", PathPrefix: "alpha", RunAt: runA},
		{ID: "s2", TaskID: "insight-1", ShardID: "s2", PathPrefix: "beta", RunAt: runA},
		{ID: "s3", TaskID: "insight-1", ShardID: "s3", PathPrefix: "alpha", RunAt: runB},
	} {
		if err := st.CreateInsightSnapshot(snapshot); err != nil {
			t.Fatal(err)
		}
	}

	srv := &Server{Store: st, Hub: NewEventHub(nil, "")}
	req := httptest.NewRequest(http.MethodGet, "/api/tasks", nil)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{
		Provider: "iam", Subject: "user-1", Username: "alice", IsAdmin: true,
	}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var listed struct {
		Items []model.Task `json:"items"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listed); err != nil {
		t.Fatal(err)
	}
	byID := make(map[string]model.Task, len(listed.Items))
	for _, task := range listed.Items {
		byID[task.ID] = task
	}
	if got := byID["insight-1"].InsightRuns; got != 2 {
		t.Fatalf("insight_runs = %d, want 2 (two distinct completed run_at batches)", got)
	}
	if got := byID["sync-1"].InsightRuns; got != 0 {
		t.Fatalf("sync task insight_runs = %d, want 0", got)
	}
}
