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

func TestListShardsWithMultipleStatuses(t *testing.T) {
	st := store.NewMemory()
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)

	// Create a task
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
	if err := st.CreateShard(&model.Shard{ID: "shard-1", TaskID: "task-1", Status: model.ShardStatusAssigned}); err != nil {
		t.Fatalf("create shard-1: %v", err)
	}
	if err := st.CreateShard(&model.Shard{ID: "shard-2", TaskID: "task-1", Status: model.ShardStatusDispatched}); err != nil {
		t.Fatalf("create shard-2: %v", err)
	}
	if err := st.CreateShard(&model.Shard{ID: "shard-3", TaskID: "task-1", Status: model.ShardStatusRunning}); err != nil {
		t.Fatalf("create shard-3: %v", err)
	}
	if err := st.CreateShard(&model.Shard{ID: "shard-4", TaskID: "task-1", Status: model.ShardStatusSucceeded}); err != nil {
		t.Fatalf("create shard-4: %v", err)
	}
	if err := st.CreateShard(&model.Shard{ID: "shard-5", TaskID: "task-1", Status: model.ShardStatusPending}); err != nil {
		t.Fatalf("create shard-5: %v", err)
	}

	tests := []struct {
		name           string
		url            string
		expectCount    int
		expectStatuses []model.ShardStatus
	}{
		{
			name:           "single status",
			url:            "/api/tasks/task-1/shards?status=running",
			expectCount:    1,
			expectStatuses: []model.ShardStatus{model.ShardStatusRunning},
		},
		{
			name:           "multiple statuses (repeated query param)",
			url:            "/api/tasks/task-1/shards?status=assigned&status=dispatched&status=running",
			expectCount:    3,
			expectStatuses: []model.ShardStatus{model.ShardStatusAssigned, model.ShardStatusDispatched, model.ShardStatusRunning},
		},
		{
			name:           "frontend use case: running states",
			url:            "/api/tasks/task-1/shards?status=assigned&status=dispatched&status=running",
			expectCount:    3,
			expectStatuses: []model.ShardStatus{model.ShardStatusAssigned, model.ShardStatusDispatched, model.ShardStatusRunning},
		},
		{
			name:        "no status filter",
			url:         "/api/tasks/task-1/shards",
			expectCount: 5,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tt.url, nil)
			req.SetPathValue("id", "task-1")
			req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "testuser"}))
			w := httptest.NewRecorder()
			srv.Routes().ServeHTTP(w, req)

			if w.Code != http.StatusOK {
				t.Fatalf("expected status 200, got %d: %s", w.Code, w.Body.String())
			}

			var resp shardListResponse
			if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
				t.Fatalf("decode response: %v", err)
			}

			if len(resp.Items) != tt.expectCount {
				t.Errorf("expected %d items, got %d", tt.expectCount, len(resp.Items))
				t.Logf("Response items count: %d, total: %d", len(resp.Items), resp.Total)
				for i, item := range resp.Items {
					t.Logf("  Item[%d]: ID=%s, Status=%s", i, item.ID, item.Status)
				}
			}

			if tt.expectStatuses != nil {
				gotStatuses := make(map[model.ShardStatus]bool)
				for _, item := range resp.Items {
					gotStatuses[item.Status] = true
				}
				for _, expectStatus := range tt.expectStatuses {
					if !gotStatuses[expectStatus] {
						t.Errorf("expected status %s not found in results", expectStatus)
					}
				}
			}
		})
	}
}
