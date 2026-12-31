package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestInsightCancellationAcknowledgementAndLateResults(t *testing.T) {
	for _, failure := range []bool{false, true} {
		st := store.NewMemory()
		executor := &fakeAgentCommandExecutor{}
		if failure {
			executor.err = errors.New("offline")
		}
		s := &Server{Store: st, AgentCommands: executor}
		task := &model.DiffManifestTask{ID: "diff-1", Status: model.DiffManifestCanceling, SourceWorkerID: "a", DestinationWorkerID: "b", ProcessorWorkerID: "a"}
		if err := st.CreateDiffManifestTask(task); err != nil {
			t.Fatal(err)
		}
		s.finishInsightCancellation(context.Background(), task, nil)
		got, _ := st.GetDiffManifestTask(task.ID)
		if failure {
			if got.Status != model.DiffManifestCanceling || got.LastError == "" || got.CompletedAt != nil {
				t.Fatalf("failure state: %+v", got)
			}
		} else if got.Status != model.DiffManifestCanceled || got.CompletedAt == nil {
			t.Fatalf("cancel state: %+v", got)
		}
		if executor.calls != 2 {
			t.Fatalf("cancel calls = %d", executor.calls)
		}
		s.saveDiffManifestTask(&model.DiffManifestTask{ID: task.ID, Status: model.DiffManifestCompleted}, "late result")
		late, _ := st.GetDiffManifestTask(task.ID)
		if late.Status != got.Status || late.LastError != got.LastError {
			t.Fatal("late result overwrote cancellation")
		}
		err := s.executeDiffCommand(context.Background(), "a", "build_diff_inventory", &agentv1.Command{Action: &agentv1.Command_BuildDiffInventory{BuildDiffInventory: &agentv1.BuildDiffInventory{JobId: task.ID}}}, nil)
		if !errors.Is(err, context.Canceled) || executor.calls != 2 {
			t.Fatal("canceled job dispatched a new phase")
		}
	}
}

func TestManifestStateUpdatesOnlyBroadcastTerminalTasks(t *testing.T) {
	for _, status := range []model.DiffManifestStatus{
		model.DiffManifestListing, model.DiffManifestSorting, model.DiffManifestComparing,
		model.DiffManifestCompleted, model.DiffManifestFailed, model.DiffManifestCanceled,
	} {
		t.Run(string(status), func(t *testing.T) {
			st := store.NewMemory()
			initial := &model.DiffManifestTask{ID: "manifest", Owner: "iam:owner", Status: model.DiffManifestPending}
			if err := st.CreateDiffManifestTask(initial); err != nil {
				t.Fatal(err)
			}
			hub := NewEventHub(nil, "")
			events := hub.Subscribe()
			defer hub.Unsubscribe(events)
			server := &Server{Store: st, Hub: hub}
			updated := *initial
			updated.Status = status
			server.saveDiffManifestTask(&updated, "test")
			terminal := status == model.DiffManifestCompleted || status == model.DiffManifestFailed || status == model.DiffManifestCanceled
			select {
			case raw := <-events:
				var event struct {
					Type string `json:"type"`
				}
				if json.Unmarshal(raw, &event) != nil || !terminal || event.Type != "task_updated" {
					t.Fatalf("unexpected manifest event: %s", raw)
				}
			default:
				if terminal {
					t.Fatal("terminal task did not notify subscribers")
				}
			}
		})
	}
}

// The owner may cancel their own task and anyone else must not even learn that it
// exists. Admin keeps access. (The route itself additionally needs an IAM Execute
// grant; these tests call the handler directly, so that layer is not involved.)
func TestCancelInsightManifestIsOwnerOrAdminAndTerminalNoop(t *testing.T) {
	st := store.NewMemory()
	s := &Server{Store: st}
	if err := st.CreateDiffManifestTask(&model.DiffManifestTask{ID: "diff-1", Owner: "alice", Status: model.DiffManifestCompleted}); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		user *auth.User
		want int
	}{
		{user: &auth.User{Username: "alice"}, want: http.StatusOK},
		{user: &auth.User{Username: "bob"}, want: http.StatusNotFound},
		{user: &auth.User{Username: "admin", IsAdmin: true}, want: http.StatusOK},
	} {
		req := httptest.NewRequest(http.MethodPost, "/api/insight/manifests/diff-1/cancel", nil)
		req.SetPathValue("id", "diff-1")
		req = req.WithContext(auth.WithUser(req.Context(), test.user))
		rec := httptest.NewRecorder()
		s.handleCancelInsightManifest(rec, req)
		if rec.Code != test.want {
			t.Fatalf("user=%s status=%d want=%d", test.user.Username, rec.Code, test.want)
		}
	}
}

// Same rule for delete: owner or admin, and a stranger gets 404 rather than 403 so
// the task's existence is not leaked.
func TestDeleteInsightManifestIsOwnerOrAdmin(t *testing.T) {
	st := store.NewMemory()
	s := &Server{Store: st}
	for _, test := range []struct {
		user *auth.User
		want int
	}{
		{user: &auth.User{Username: "alice"}, want: http.StatusNoContent},
		{user: &auth.User{Username: "bob"}, want: http.StatusNotFound},
		{user: &auth.User{Username: "admin", IsAdmin: true}, want: http.StatusNoContent},
	} {
		// A successful delete removes the row, so each case needs its own task.
		if err := st.CreateDiffManifestTask(&model.DiffManifestTask{ID: "diff-1", Owner: "alice", Status: model.DiffManifestCompleted}); err != nil &&
			!strings.Contains(err.Error(), "already exists") {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodDelete, "/api/insight/manifests/diff-1", nil)
		req.SetPathValue("id", "diff-1")
		req = req.WithContext(auth.WithUser(req.Context(), test.user))
		rec := httptest.NewRecorder()
		s.handleDeleteInsightManifest(rec, req)
		if rec.Code != test.want {
			t.Fatalf("user=%s status=%d want=%d", test.user.Username, rec.Code, test.want)
		}
	}
}

func TestManifestViewReportsResultsNotCopyShards(t *testing.T) {
	start := time.Now().Add(-time.Minute)
	s := &Server{Store: store.NewMemory()}
	for _, lines := range []uint64{0, 34809998} {
		v := s.manifestView(&model.DiffManifestTask{Status: model.DiffManifestCompleted, SourceLines: 40000000, DifferenceLines: lines, StartedAt: &start})
		if v.FilesDone != int64(lines) || v.ShardFilesDone != int64(lines) || v.TotalFiles != int64(lines) || v.LastRunAt == nil {
			t.Fatalf("view=%+v", v.Task)
		}
	}
}
