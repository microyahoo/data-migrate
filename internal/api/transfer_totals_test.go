package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

// transferStore serves fixed task_runs totals over the Memory store, which has
// no run history of its own.
type transferStore struct {
	*store.Memory
	totals map[string]model.TaskTransferTotal
}

func (s *transferStore) SumTaskTransfers(_ context.Context, ids []string) (map[string]model.TaskTransferTotal, error) {
	out := map[string]model.TaskTransferTotal{}
	for _, id := range ids {
		if total, ok := s.totals[id]; ok {
			out[id] = total
		}
	}
	return out, nil
}

// TestTaskTransferTotalsAreServed checks that both the list and the detail
// responses carry the lifetime totals, and that a task with no finished run
// simply omits them.
func TestTaskTransferTotalsAreServed(t *testing.T) {
	st := store.NewMemory()
	for _, task := range []*model.Task{
		{ID: "moved-1", Owner: "iam:user-1", Name: "moved-1", Status: model.TaskStatusCompleted},
		{ID: "fresh-1", Owner: "iam:user-1", Name: "fresh-1", Status: model.TaskStatusPending},
	} {
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
	}
	srv := &Server{Store: &transferStore{
		Memory: st,
		totals: map[string]model.TaskTransferTotal{
			"moved-1": {Runs: 3, Bytes: 4096, Files: 7},
		},
	}, Hub: NewEventHub(nil, "")}
	user := &auth.User{Provider: "iam", Subject: "user-1", Username: "alice"}

	list := doAs(t, srv, user, "/api/tasks")
	var listed struct {
		Items []model.Task `json:"items"`
	}
	if err := json.Unmarshal(list, &listed); err != nil {
		t.Fatalf("decode list: %v (%s)", err, list)
	}
	byID := make(map[string]model.Task, len(listed.Items))
	for _, task := range listed.Items {
		byID[task.ID] = task
	}
	if got := byID["moved-1"]; got.TransferredBytes != 4096 || got.TransferredFiles != 7 || got.FinishedRuns != 3 {
		t.Fatalf("moved-1 list totals = %d bytes / %d files / %d runs", got.TransferredBytes, got.TransferredFiles, got.FinishedRuns)
	}
	if got := byID["fresh-1"]; got.TransferredBytes != 0 || got.FinishedRuns != 0 {
		t.Fatalf("fresh-1 list totals = %d bytes / %d runs, want none", got.TransferredBytes, got.FinishedRuns)
	}

	detail := doAs(t, srv, user, "/api/tasks/moved-1")
	var got model.Task
	if err := json.Unmarshal(detail, &got); err != nil {
		t.Fatalf("decode detail: %v (%s)", err, detail)
	}
	if got.TransferredBytes != 4096 || got.TransferredFiles != 7 || got.FinishedRuns != 3 {
		t.Fatalf("moved-1 detail totals = %d bytes / %d files / %d runs", got.TransferredBytes, got.TransferredFiles, got.FinishedRuns)
	}
}

func doAs(t *testing.T, s *Server, user *auth.User, path string) []byte {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rec := httptest.NewRecorder()
	s.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET %s status = %d, body = %s", path, rec.Code, rec.Body.String())
	}
	return rec.Body.Bytes()
}
