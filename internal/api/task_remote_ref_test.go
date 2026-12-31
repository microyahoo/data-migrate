package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// A published task is readable by users who are NOT on its remotes' whitelists.
// The endpoints must still be described for them, otherwise the task reads as
// pointing at a dash. The summary is resolved against the whole remote table,
// deliberately bypassing the viewer filter, and carries no credentials.
func TestPublicTaskEndpointsVisibleToNonWhitelistedViewer(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRemote(&model.Remote{
		ID: "r-restricted", Name: "prod-s3", Type: "s3",
		Params:       map[string]string{"dm_region": "aliyun", "access_key_id": "AKIA-SECRET", "secret_access_key": "sk-secret"},
		AllowedUsers: []string{"someone-else"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTask(&model.Task{
		ID: "task-public", Name: "public-sync", Owner: "iam:owner",
		SourceFS: "prod-s3:data/", DestinationFS: "prod-s3:backup/",
		IsPublic: true, Status: model.TaskStatusCompleted,
	}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)

	// A logged-in user with no relationship to the remote or the task.
	req := httptest.NewRequest(http.MethodGet, "/api/tasks/task-public", nil)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "stranger"}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}

	var body struct {
		SourceRemote      *remoteRef `json:"source_remote"`
		DestinationRemote *remoteRef `json:"destination_remote"`
		ReadOnly          bool       `json:"read_only"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.SourceRemote == nil || body.DestinationRemote == nil {
		t.Fatalf("endpoints missing for a non-whitelisted reader: %s", rec.Body.String())
	}
	if body.SourceRemote.Name != "prod-s3" || body.SourceRemote.Type != "s3" || body.SourceRemote.Region != "aliyun" {
		t.Fatalf("source_remote = %#v", body.SourceRemote)
	}
	if !body.ReadOnly {
		t.Fatal("a public task the caller does not own must be read_only")
	}
	// The summary must stay non-sensitive: no credentials, no whitelist.
	for _, leaked := range []string{"AKIA-SECRET", "sk-secret", "someone-else", "allowed_users"} {
		if strings.Contains(rec.Body.String(), leaked) {
			t.Fatalf("response leaked %q: %s", leaked, rec.Body.String())
		}
	}
}

// Bare local paths have no remote and must not invent one.
func TestTaskEndpointWithoutRemoteIsOmitted(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateTask(&model.Task{
		ID: "task-local", Name: "local-copy", Owner: "iam:owner",
		SourceFS: "/data/a", DestinationFS: "/data/b",
		Status: model.TaskStatusCompleted,
	}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	req := httptest.NewRequest(http.MethodGet, "/api/tasks/task-local", nil)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "owner", Subject: "owner", Provider: "iam"}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var body struct {
		SourceRemote      *remoteRef `json:"source_remote"`
		DestinationRemote *remoteRef `json:"destination_remote"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.SourceRemote != nil || body.DestinationRemote != nil {
		t.Fatalf("bare local paths produced remote refs: %s", rec.Body.String())
	}
}
