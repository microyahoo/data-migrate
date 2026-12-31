package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestTaskListTargetBranchContract(t *testing.T) {
	memory := store.NewMemory()
	now := time.Date(2026, 10, 15, 12, 0, 0, 0, time.UTC)
	for index := 0; index < 12; index++ {
		task := &model.Task{
			ID: fmt.Sprintf("task-%02d", index), Name: "matching", TaskType: model.TaskTypeSync,
			Owner: "alice", Status: model.TaskStatusCompleted, Priority: 1,
			SourceFS: "source:data", DestinationFS: "destination:data", FilterType: model.FilterFileList,
			CreatedAt: now.Add(time.Duration(index) * time.Second), UpdatedAt: now.AddDate(0, 0, 1),
		}
		if err := memory.CreateTask(task); err != nil {
			t.Fatal(err)
		}
	}
	if err := memory.CreateTask(&model.Task{ID: "canceled", Owner: "alice", TaskType: model.TaskTypeSync, Status: model.TaskStatusCanceled}); err != nil {
		t.Fatal(err)
	}
	for _, remote := range []*model.Remote{
		{ID: "source", Name: "source", Params: map[string]string{"dm_region": "east"}},
		{ID: "destination", Name: "destination", Params: map[string]string{"dm_region": "west"}},
	} {
		if err := memory.CreateRemote(remote); err != nil {
			t.Fatal(err)
		}
	}
	server := &Server{Store: summaryOnlyStore{memory}, Hub: NewEventHub(nil, "")}
	routes := server.Routes()
	for _, test := range []struct {
		query string
		total int
		items int
		page  int
		size  int
		first string
	}{
		{"?task_type=sync&page=2&size=5&status=completed", 12, 5, 2, 5, "task-06"},
		{"?task_type=sync&status=completed&priority=1&owner=alice&mine=1&scope=manifest&source_region=east&dest_region=west&time_field=created&time_from=2026-10-15&time_to=2026-10-15&q=task-11", 1, 1, 1, 10, "task-11"},
		{"?task_type=sync&dest_region=missing", 0, 0, 1, 10, ""},
		{"?task_type=sync&time_field=finished&time_from=2026-10-16&time_to=2026-10-16", 12, 10, 1, 10, "task-11"},
		{"?task_type=sync&time_field=created&time_from=2026-10-16&time_to=2026-10-15", 0, 0, 1, 10, ""},
		{"?task_type=sync&priority=bad&priority=1", 12, 10, 1, 10, "task-11"},
		{"?task_type=sync&priority=bad", 0, 0, 1, 10, ""},
		{"?task_type=sync&priority=01", 0, 0, 1, 10, ""},
		{"?task_type=sync&page=99&size=5", 13, 0, 99, 5, ""},
		{fmt.Sprintf("?task_type=sync&page=%d&size=100", int(^uint(0)>>1)/10+1), 13, 0, int(^uint(0)>>1)/10 + 1, 100, ""},
		{fmt.Sprintf("?task_type=sync&page=%d&size=100", int(^uint(0)>>1)), 13, 0, int(^uint(0) >> 1), 100, ""},
		{"?task_type=sync&page=0&size=1000", 13, 13, 1, 100, "task-11"},
		{"?task_type=sync&status=failed", 1, 1, 1, 10, "canceled"},
		{"?task_type=sync&time_field=created&time_from=invalid", 0, 0, 1, 10, ""},
		{"?task_type=sync&time_field=created&time_to=invalid", 13, 10, 1, 10, "task-11"},
		{"?task_type=sync&time_field=created&time_from=2026-10&time_to=2026-11", 12, 10, 1, 10, "task-11"},
		{"?task_type=sync&time_from=invalid", 13, 10, 1, 10, "task-11"},
	} {
		t.Run(test.query, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, "/api/tasks"+test.query, nil)
			request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
			response := httptest.NewRecorder()
			routes.ServeHTTP(response, request)
			var result listTasksResponse
			if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
				t.Fatal(err)
			}
			if response.Code != http.StatusOK || result.Total != test.total || len(result.Items) != test.items || result.Page != test.page || result.Size != test.size {
				t.Fatalf("status=%d response=%s", response.Code, response.Body.String())
			}
			if test.first != "" && result.Items[0].ID != test.first {
				t.Fatalf("first=%s want=%s", result.Items[0].ID, test.first)
			}
			if result.Items == nil || result.Facets.All != 13 || result.Facets.Status["failed"] != 1 || result.Facets.Status["completed"] != 12 || result.Facets.Source["east"] != 12 || result.Facets.Dest["west"] != 12 || result.Facets.Scope["manifest"] != 12 {
				t.Fatalf("facets must remain unfiltered: %+v", result.Facets)
			}
		})
	}
}

func TestTaskListStatusFilterMatchesFacets(t *testing.T) {
	for _, taskType := range []model.TaskType{model.TaskTypeSync, model.TaskTypeInsight} {
		t.Run(string(taskType), func(t *testing.T) {
			memory := store.NewMemory()
			for _, id := range []string{"queued", "active", "scan", "canceled"} {
				status := model.TaskStatusRunning
				if id == "canceled" {
					status = model.TaskStatusCanceled
				}
				if err := memory.CreateTask(&model.Task{ID: id, TaskType: taskType, Owner: "alice", Status: status}); err != nil {
					t.Fatal(err)
				}
			}
			for _, shard := range []*model.Shard{
				{ID: "queued", TaskID: "queued", Status: model.ShardStatusPending},
				{ID: "active", TaskID: "active", Status: model.ShardStatusRunning},
			} {
				if err := memory.CreateShard(shard); err != nil {
					t.Fatal(err)
				}
			}
			server := &Server{Store: summaryOnlyStore{memory}}
			ctx := auth.WithUser(t.Context(), &auth.User{Username: "alice", IsAdmin: true})
			for _, statuses := range [][]string{{"running"}, {"waiting"}, {"scanning"}, {"failed"}, {"running", "waiting"}} {
				response, err := server.humaListTasks(ctx, &ListTasksInput{TaskType: string(taskType), Status: statuses})
				if err != nil {
					t.Fatal(err)
				}
				expected := 0
				for _, status := range statuses {
					expected += response.Body.Facets.Status[status]
				}
				if response.Body.Total != expected {
					t.Fatalf("statuses=%v total=%d facets=%+v", statuses, response.Body.Total, response.Body.Facets.Status)
				}
				if len(statuses) == 1 && statuses[0] == "running" {
					for _, item := range response.Body.Items {
						if item.ID == "queued" || (taskType == model.TaskTypeInsight && item.ID == "scan") {
							t.Fatalf("running includes %s", item.ID)
						}
					}
				}
			}
		})
	}
}
