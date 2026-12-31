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

// TestOpenAPIMarksSourcePathTypeDeprecated keeps the compatibility field
// discoverable as deprecated, so generated clients steer new callers away
// from it and its eventual removal is a deliberate spec change.
func TestOpenAPIMarksSourcePathTypeDeprecated(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	recorder := httptest.NewRecorder()
	server.Routes().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/openapi.json", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("spec status = %d", recorder.Code)
	}
	var doc struct {
		Components struct {
			Schemas map[string]struct {
				Properties map[string]struct {
					Deprecated bool `json:"deprecated"`
				} `json:"properties"`
			} `json:"schemas"`
		} `json:"components"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &doc); err != nil {
		t.Fatalf("decode spec: %v", err)
	}
	for _, schema := range []string{"CreateSyncTaskRequest", "CreateLandingTaskRequest", "CreateWarmupTaskRequest"} {
		property, ok := doc.Components.Schemas[schema].Properties["source_path_type"]
		if !ok {
			t.Fatalf("%s spec is missing the deprecated source_path_type property", schema)
		}
		if !property.Deprecated {
			t.Fatalf("%s source_path_type is not marked deprecated", schema)
		}
	}
}

// TestCreateTaskAcceptsDeprecatedSourcePathType covers importers that still
// send source_path_type. The hint was removed from the API because it was
// never persisted and the scan detects single-file sources itself, but
// rejecting it fails the whole request with a 422 before any other field is
// validated. It stays in the schema as a deprecated no-op until callers are
// updated.
func TestCreateTaskAcceptsDeprecatedSourcePathType(t *testing.T) {
	cases := []struct {
		name     string
		path     string
		remotes  []*model.Remote
		taskType model.TaskType
	}{
		{name: "sync", path: "/api/tasks/sync", taskType: model.TaskTypeSync},
		{
			name: "landing", path: "/api/tasks/landing", taskType: model.TaskTypeLanding,
			remotes: []*model.Remote{
				{ID: "source", Name: "source", Type: "local"},
				{ID: "destination", Name: "destination", Type: "s3"},
			},
		},
		{
			name: "warmup", path: "/api/tasks/warmup", taskType: model.TaskTypeWarmup,
			remotes: []*model.Remote{
				{ID: "source", Name: "source", Type: "s3"},
				{ID: "destination", Name: "destination", Type: "local"},
			},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			st := store.NewMemory()
			for _, remote := range testCase.remotes {
				if err := st.CreateRemote(remote); err != nil {
					t.Fatal(err)
				}
			}
			server := NewServer(st, scheduler.New(st), nil, nil, nil)
			body := `{
				"name": "deprecated-source-path-type",
				"source_fs": "source:dataset/sub",
				"destination_fs": "destination:dataset",
				"source_path_type": "file"
			}`
			request := httptest.NewRequest(http.MethodPost, testCase.path, bytes.NewBufferString(body))
			request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Provider: "iam", Subject: "alice", Username: "alice", IsAdmin: true}))
			recorder := httptest.NewRecorder()

			server.Routes().ServeHTTP(recorder, request)

			if recorder.Code != http.StatusCreated {
				t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
			}
			var created model.Task
			if err := json.Unmarshal(recorder.Body.Bytes(), &created); err != nil {
				t.Fatal(err)
			}
			if created.TaskType != testCase.taskType {
				t.Fatalf("task type = %q, want %q", created.TaskType, testCase.taskType)
			}
		})
	}
}
