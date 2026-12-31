package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestCreateTaskValidatesBandwidthBeforePersisting(t *testing.T) {
	for _, taskType := range []string{"sync", "landing", "warmup", "insight"} {
		t.Run(taskType, func(t *testing.T) {
			metadata := store.NewMemory()
			for _, remote := range []*model.Remote{
				{ID: "local", Name: "local", Type: "local"},
				{ID: "object", Name: "object", Type: "s3"},
			} {
				if err := metadata.CreateRemote(remote); err != nil {
					t.Fatal(err)
				}
			}
			server := &Server{Store: metadata}
			handler := server.Routes()
			for _, test := range []struct {
				name  string
				limit string
				valid bool
				omit  bool
			}{
				{name: "omitted", valid: true, omit: true},
				{name: "empty", valid: true},
				{name: "zero", limit: "0", valid: true},
				{name: "off", limit: "off", valid: true},
				{name: "rate", limit: "1M", valid: true},
				{name: "direction pair", limit: "1M:2M"},
				{name: "unlimited upload direction", limit: "off:1M"},
				{name: "unlimited download direction", limit: "1M:off"},
				{name: "unlimited direction pair", limit: "off:off"},
				{name: "zero direction", limit: "0:1M"},
				{name: "directional timetable", limit: "08:00,1M:2M"},
				{name: "mixed directional timetable", limit: "08:00,1M 18:00,off:1M"},
				{name: "directional weekday timetable", limit: "Mon-08:00,off;Tue-18:00,1M:off"},
				{name: "timetable", limit: "08:00,1M 18:00,off", valid: true},
				{name: "weekday timetable", limit: "Monday-08:00,1M;Fri-18:00,off", valid: true},
				{name: "invalid rate", limit: "abc"},
				{name: "spaced unit", limit: "1 MB"},
				{name: "whitespace", limit: " "},
				{name: "negative", limit: "-1M"},
				{name: "overflow", limit: "1e99B"},
				{name: "fractional byte", limit: "0.1B"},
				{name: "invalid pair", limit: "1M:2M:3M"},
				{name: "invalid hour", limit: "25:00,1M"},
				{name: "invalid weekday", limit: "Funday-08:00,1M"},
				{name: "missing time slot", limit: "08:00,1M off"},
			} {
				t.Run(test.name, func(t *testing.T) {
					// A root source is rejected earlier by the source-scope guard, and
					// this test is about bw_limit, so point at a dataset.
					source, destination := "local:/dataset", "object:bucket/dataset"
					if taskType == "warmup" {
						source, destination = destination, source
					}
					body := map[string]any{"name": "bandwidth-test", "source_fs": source}
					if taskType != "insight" {
						body["destination_fs"] = destination
					}
					if !test.omit {
						body["bw_limit"] = test.limit
					}
					encoded, err := json.Marshal(body)
					if err != nil {
						t.Fatal(err)
					}
					before := len(metadata.ListTasks())
					request := httptest.NewRequest(http.MethodPost, "/api/tasks/"+taskType, bytes.NewReader(encoded))
					request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "admin", IsAdmin: true}))
					response := httptest.NewRecorder()
					handler.ServeHTTP(response, request)
					if !test.valid {
						if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "invalid bw_limit") {
							t.Fatalf("status=%d body=%s, want bw_limit error with HTTP 400", response.Code, response.Body.String())
						}
						if len(metadata.ListTasks()) != before {
							t.Fatal("invalid bandwidth task was persisted")
						}
						return
					}
					if response.Code != http.StatusCreated {
						t.Fatalf("status=%d body=%s, want HTTP 201", response.Code, response.Body.String())
					}
					var created model.Task
					if err := json.Unmarshal(response.Body.Bytes(), &created); err != nil {
						t.Fatal(err)
					}
					stored, exists := metadata.GetTask(created.ID)
					if !exists || stored.BWLimit != test.limit || len(metadata.ListTasks()) != before+1 {
						t.Fatalf("valid bandwidth was not persisted: task=%+v", stored)
					}
				})
			}
		})
	}
}

func TestUpdateTaskCannotChangeBandwidth(t *testing.T) {
	metadata := store.NewMemory()
	task := &model.Task{ID: "bandwidth-task", Owner: "alice", TaskType: model.TaskTypeSync, Status: model.TaskStatusPending, BWLimit: "1M"}
	if err := metadata.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: metadata, Hub: NewEventHub(nil, "")}
	handler := server.Routes()
	request := httptest.NewRequest(http.MethodPatch, "/api/tasks/"+task.ID, strings.NewReader(`{"priority":1,"bw_limit":"abc"}`))
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	stored, exists := metadata.GetTask(task.ID)
	if !exists || stored.BWLimit != "1M" || stored.Priority != 0 {
		t.Fatalf("unsupported update changed stored task: task=%+v", stored)
	}
	request = httptest.NewRequest(http.MethodPatch, "/api/tasks/"+task.ID, strings.NewReader(`{"priority":1}`))
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	stored, exists = metadata.GetTask(task.ID)
	if !exists || stored.BWLimit != "1M" || stored.Priority != 1 {
		t.Fatalf("valid scheduling update changed bandwidth or failed: task=%+v", stored)
	}
}
