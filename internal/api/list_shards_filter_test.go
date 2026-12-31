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

// TestActualStatusFilterBehavior tests what actually happens with the status filter
func TestActualStatusFilterBehavior(t *testing.T) {
	st := store.NewMemory()
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)

	task := &model.Task{
		ID:     "task-1",
		Name:   "test",
		Owner:  "testuser",
		Status: model.TaskStatusRunning,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatalf("create task: %v", err)
	}

	// Create shards with different statuses
	st.CreateShard(&model.Shard{ID: "shard-1", TaskID: "task-1", Status: model.ShardStatusAssigned})
	st.CreateShard(&model.Shard{ID: "shard-2", TaskID: "task-1", Status: model.ShardStatusDispatched})
	st.CreateShard(&model.Shard{ID: "shard-3", TaskID: "task-1", Status: model.ShardStatusRunning})

	// Test what the database query actually receives
	t.Run("direct store call with multiple statuses", func(t *testing.T) {
		shards, total, _ := st.ListShardsByTaskPage("task-1", 0, 10, []string{"assigned", "dispatched", "running"}, "", "")
		t.Logf("Direct store call: got %d shards (total: %d)", len(shards), total)
		for _, sh := range shards {
			t.Logf("  - %s: %s", sh.ID, sh.Status)
		}
		if len(shards) != 3 {
			t.Errorf("expected 3 shards, got %d", len(shards))
		}
	})

	t.Run("API call with repeated status params", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/tasks/task-1/shards?status=assigned&status=dispatched&status=running", nil)
		req.SetPathValue("id", "task-1")
		req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "testuser"}))
		w := httptest.NewRecorder()
		srv.Routes().ServeHTTP(w, req)

		if w.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
		}

		var resp shardListResponse
		json.NewDecoder(w.Body).Decode(&resp)
		t.Logf("API call: got %d shards (total: %d)", len(resp.Items), resp.Total)
		for _, item := range resp.Items {
			t.Logf("  - %s: %s", item.ID, item.Status)
		}
		if len(resp.Items) != 3 {
			t.Errorf("BUG CONFIRMED: expected 3 shards, got %d", len(resp.Items))
		}
	})
}
