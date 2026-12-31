package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func priorityPtr(value int) *int { return &value }

// Landing and warmup are bulk background work, so an omitted priority must
// start below sync instead of competing with it (the shard dispatcher orders
// equal rounds by task priority, and the pending dispatcher orders by it too).
// An explicit value, including 0, is the caller's decision and must be stored
// unchanged.
func TestCreateTaskDefaultPriorityByType(t *testing.T) {
	cases := []struct {
		name     string
		path     string
		taskType model.TaskType
		priority *int
		nullJSON bool
		want     int
	}{
		{name: "sync omits priority", path: "/api/tasks/sync", taskType: model.TaskTypeSync, want: model.PriorityDefault},
		{name: "landing omits priority", path: "/api/tasks/landing", taskType: model.TaskTypeLanding, want: model.PriorityLow},
		{name: "warmup omits priority", path: "/api/tasks/warmup", taskType: model.TaskTypeWarmup, want: model.PriorityLow},
		{name: "insight omits priority", path: "/api/tasks/insight", taskType: model.TaskTypeInsight, want: model.PriorityDefault},
		{name: "landing keeps explicit normal priority", path: "/api/tasks/landing", taskType: model.TaskTypeLanding, priority: priorityPtr(0), want: model.PriorityDefault},
		{name: "warmup keeps explicit normal priority", path: "/api/tasks/warmup", taskType: model.TaskTypeWarmup, priority: priorityPtr(0), want: model.PriorityDefault},
		{name: "landing keeps explicit negative priority", path: "/api/tasks/landing", taskType: model.TaskTypeLanding, priority: priorityPtr(-5), want: -5},
		{name: "warmup keeps explicit high priority", path: "/api/tasks/warmup", taskType: model.TaskTypeWarmup, priority: priorityPtr(5), want: 5},
		// JSON null 等同于省略：只有真正缺省的值才套类型默认值，显式的 0 不走这条路。
		{name: "landing explicit null falls back to low", path: "/api/tasks/landing", taskType: model.TaskTypeLanding, nullJSON: true, want: model.PriorityLow},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := store.NewMemory()
			srcType, dstType := "local", "s3"
			switch tc.taskType {
			case model.TaskTypeWarmup:
				srcType, dstType = "s3", "local"
			case model.TaskTypeInsight:
				srcType = "local"
			}
			if err := st.CreateRemote(&model.Remote{ID: "source", Name: "source", Type: srcType}); err != nil {
				t.Fatal(err)
			}
			if dstType != "" {
				if err := st.CreateRemote(&model.Remote{ID: "destination", Name: "destination", Type: dstType}); err != nil {
					t.Fatal(err)
				}
			}
			server := NewServer(st, scheduler.New(st), nil, nil, nil)

			body := map[string]any{
				"name":      "priority-default",
				"source_fs": "source:dataset/sub",
			}
			if tc.taskType != model.TaskTypeInsight {
				body["destination_fs"] = "destination:dataset"
			}
			if tc.priority != nil {
				body["priority"] = *tc.priority
			}
			if tc.nullJSON {
				body["priority"] = nil
			}
			payload, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}

			request := httptest.NewRequest(http.MethodPost, tc.path, bytes.NewReader(payload))
			request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "admin", IsAdmin: true}))
			recorder := httptest.NewRecorder()
			server.Routes().ServeHTTP(recorder, request)

			if recorder.Code != http.StatusCreated {
				t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
			}
			var created model.Task
			if err := json.Unmarshal(recorder.Body.Bytes(), &created); err != nil {
				t.Fatal(err)
			}
			if created.TaskType != tc.taskType {
				t.Fatalf("task type = %q, want %q", created.TaskType, tc.taskType)
			}
			if created.Priority != tc.want {
				t.Fatalf("priority = %d, want %d (task %+v)", created.Priority, tc.want, created)
			}
			stored, ok := st.GetTask(created.ID)
			if !ok || stored.Priority != tc.want {
				t.Fatalf("stored priority = %+v, want %d", stored, tc.want)
			}
		})
	}
}
