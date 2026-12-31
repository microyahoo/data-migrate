package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// TestCreateTaskPersistsWorkerShardLimit checks the field survives the create
// path. The value stays within the non-admin ceiling so the test exercises
// persistence rather than the role check, which has its own case.
func TestCreateTaskPersistsWorkerShardLimit(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	request := httptest.NewRequest(http.MethodPost, "/api/tasks/sync", bytes.NewBufferString(`{
		"name":"limited sync",
		"source_fs":"source:",
		"destination_fs":"destination:",
		"max_shards_per_worker":2
	}`))
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()

	server.Routes().ServeHTTP(recorder, request)

	if recorder.Code != http.StatusCreated {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	var created model.Task
	if err := json.Unmarshal(recorder.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.MaxShardsPerWorker != 2 {
		t.Fatalf("max_shards_per_worker=%d, want 2", created.MaxShardsPerWorker)
	}
}

func TestUpdateTaskWorkerShardLimit(t *testing.T) {
	st := store.NewMemory()
	now := time.Now()
	task := &model.Task{
		ID: "task-limit", Owner: "alice", Name: "limited", Status: model.TaskStatusRunning,
		CreatedAt: now, UpdatedAt: now,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	request := httptest.NewRequest(http.MethodPatch, "/api/tasks/task-limit", bytes.NewBufferString(`{"max_shards_per_worker":2}`))
	request.SetPathValue("id", task.ID)
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()

	server.Routes().ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	stored, _ := st.GetTask(task.ID)
	if stored.MaxShardsPerWorker != 2 {
		t.Fatalf("max_shards_per_worker=%d, want 2", stored.MaxShardsPerWorker)
	}
}

func TestUpdateTaskRejectsInvalidWorkerShardLimit(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-limit", Owner: "alice", Status: model.TaskStatusRunning}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	request := httptest.NewRequest(http.MethodPatch, "/api/tasks/task-limit", bytes.NewBufferString(`{"max_shards_per_worker":-1}`))
	request.SetPathValue("id", task.ID)
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()

	server.Routes().ServeHTTP(recorder, request)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
}
