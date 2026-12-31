package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

type fakeAgentHistory struct {
	items  []store.TaskErrorEvent
	total  int
	params store.ListTaskErrorEventsParams
}

func (f *fakeAgentHistory) ListTaskErrorEvents(_ context.Context, params store.ListTaskErrorEventsParams) ([]store.TaskErrorEvent, int, error) {
	f.params = params
	return f.items, f.total, nil
}

func TestTaskErrorHistoryIsAuthorizedPaginatedAndRedacted(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-1", Owner: "iam:user-1"}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	history := &fakeAgentHistory{total: 21, items: []store.TaskErrorEvent{{
		EventID: "event-1", EventType: "job_failed", TaskID: task.ID, ShardID: "shard-1",
		AttemptID: "attempt-1", AttemptNumber: 2, CommandID: "command-1", WorkerID: "worker-1",
		Stage: "rclone_job", AttemptStatus: "JOB_STATE_FAILED", OccurredAt: time.Unix(100, 0).UTC(),
		ErrorDetail: json.RawMessage(`{
			"code":"ERROR_CODE_INTERNAL","stage":"rclone_job","user_message":"copy failed",
			"technical_message":"https://alice:secret@example.test password=hunter2",
			"retryable":false,"metadata":{"path":"/data","access_key_id":"key","future_secret":"hidden"},
			"unexpected":"must-not-leak"
		}`),
	}}}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentHistory = history
	req := httptest.NewRequest(http.MethodGet, "/api/tasks/task-1/errors?page=2&size=10", nil)
	req.SetPathValue("id", task.ID)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Provider: "iam", Subject: "user-1"}))
	recorder := httptest.NewRecorder()

	server.Routes().ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	if history.params.Offset != 10 || history.params.Limit != 10 || history.params.TaskID != task.ID {
		t.Fatalf("history params=%+v", history.params)
	}
	body := recorder.Body.String()
	for _, secret := range []string{"secret@example", "hunter2", `"key"`, "hidden", "must-not-leak"} {
		if strings.Contains(body, secret) {
			t.Fatalf("response leaked %q: %s", secret, body)
		}
	}
	for _, want := range []string{"[REDACTED]", "attempt-1", "worker-1", "copy failed", `"total":21`} {
		if !strings.Contains(body, want) {
			t.Fatalf("response missing %q: %s", want, body)
		}
	}
}

func TestTaskDetailIncludesCurrentStructuredErrorSummary(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-1", Owner: "alice", Status: model.TaskStatusFailed, LastError: "fallback"}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(&model.Shard{
		ID: "shard-1", TaskID: task.ID, WorkerID: "worker-1", AttemptID: "attempt-1",
		LastError: "failed", UpdatedAt: time.Unix(200, 0).UTC(),
		ErrorDetail: map[string]any{"stage": "copy", "user_message": "Destination is read-only.", "retryable": false},
	}); err != nil {
		t.Fatal(err)
	}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	req := httptest.NewRequest(http.MethodGet, "/api/tasks/task-1", nil)
	req.SetPathValue("id", task.ID)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()

	server.Routes().ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	var response struct {
		ErrorDetail    map[string]any `json:"error_detail"`
		ErrorWorkerID  string         `json:"error_worker_id"`
		ErrorAttemptID string         `json:"error_attempt_id"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if response.ErrorWorkerID != "worker-1" || response.ErrorAttemptID != "attempt-1" || response.ErrorDetail["stage"] != "copy" {
		t.Fatalf("task error summary=%+v", response)
	}
}

func TestTaskErrorHistoryDoesNotExposeAnotherUsersTask(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateTask(&model.Task{ID: "task-1", Owner: "bob"}); err != nil {
		t.Fatal(err)
	}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentHistory = &fakeAgentHistory{}
	req := httptest.NewRequest(http.MethodGet, "/api/tasks/task-1/errors", nil)
	req.SetPathValue("id", "task-1")
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()

	server.Routes().ServeHTTP(recorder, req)

	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
}
