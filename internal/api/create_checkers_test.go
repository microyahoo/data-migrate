package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestCreateSyncTaskKeepsOmittedCheckersUnset(t *testing.T) {
	cases := []struct {
		name         string
		body         string
		wantCheckers int
		wantPublic   bool
	}{
		{"omitted checkers and visibility use defaults", `"transfers":64`, 0, false},
		{"explicit checkers is preserved", `"transfers":64,"checkers":20`, 20, false},
		{"explicit false keeps task private", `"transfers":64,"is_public":false`, 0, false},
		{"public sync task is created as public", `"transfers":64,"is_public":true`, 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := store.NewMemory()
			server := NewServer(st, scheduler.New(st), nil, nil, nil)
			events := server.Hub.Subscribe()
			defer server.Hub.Unsubscribe(events)
			body := []byte(`{"name":"t","source_fs":"source:","destination_fs":"destination:",` + tc.body + `}`)
			request := httptest.NewRequest(http.MethodPost, "/api/tasks/sync", bytes.NewReader(body))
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
			if created.Transfers != 64 || created.Checkers != tc.wantCheckers || created.IsPublic != tc.wantPublic {
				t.Fatalf("transfers=%d checkers=%d is_public=%t, want 64/%d/%t", created.Transfers, created.Checkers, created.IsPublic, tc.wantCheckers, tc.wantPublic)
			}
			stored := st.ListTasks()
			if len(stored) != 1 || stored[0].Checkers != tc.wantCheckers || stored[0].IsPublic != tc.wantPublic {
				t.Fatalf("stored tasks = %+v", stored)
			}
			if tc.wantPublic {
				select {
				case raw := <-events:
					var event Event
					if err := json.Unmarshal(raw, &event); err != nil {
						t.Fatal(err)
					}
					if event.Type != "task_updated" {
						t.Fatalf("public task create event = %q, want task_updated", event.Type)
					}
				default:
					t.Fatal("public task creation did not notify connected clients")
				}
			}
		})
	}
}

func TestCreateWarmupTaskRejectsPublicVisibility(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	_, err := server.buildAndCreateTask(context.Background(), &auth.User{Username: "admin", IsAdmin: true}, createTaskRequest{
		TaskType: "warmup",
		IsPublic: true,
	})
	var responseError *apiError
	if !errors.As(err, &responseError) || responseError.GetStatus() != http.StatusBadRequest {
		t.Fatalf("create public warmup task error = %v, want 400", err)
	}
}

func TestCreatePublicLandingTaskNotifiesClients(t *testing.T) {
	server, st := newLandingTargetTestServer(t)
	events := server.Hub.Subscribe()
	defer server.Hub.Unsubscribe(events)
	body := []byte(`{"name":"landing-public","source_fs":"src-s3:datasets/2026","destination_fs":"archive:cfs-archive","filter_type":"file_list","filter_paths":["a.bin"],"is_public":true}`)
	req := httptest.NewRequest(http.MethodPost, "/api/tasks/landing", bytes.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create landing task status=%d body=%s", rec.Code, rec.Body.String())
	}
	var created model.Task
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if !created.IsPublic {
		t.Fatal("created landing task is not public")
	}
	stored, ok := st.GetTask(created.ID)
	if !ok || !stored.IsPublic {
		t.Fatalf("stored landing task = %+v", stored)
	}
	select {
	case raw := <-events:
		var event Event
		if err := json.Unmarshal(raw, &event); err != nil {
			t.Fatal(err)
		}
		if event.Type != "task_updated" {
			t.Fatalf("public landing create event = %q, want task_updated", event.Type)
		}
	default:
		t.Fatal("public landing task creation did not notify connected clients")
	}
}
