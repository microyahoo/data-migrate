package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

// Every entry point that accepts a user-supplied path must enforce both remote
// access and the remote's mount points. Previously the fs-browsing endpoints
// and the manifest source upload only checked access, so a caller who could use
// a remote could still read anything on the worker host: with mount points
// limited to /mnt/allowed, "nas:/etc/passwd" and the two-part form
// "fs=nas:&remote=/etc" both reached rclone.

// mountedRemote is a local remote whose only allowed subtree is /mnt/allowed.
func mountedRemote(name string) *model.Remote {
	return &model.Remote{
		ID: "remote-" + name, Name: name, Type: "local",
		Params:      map[string]string{dmRegionParamKey: "region-a"},
		MountPoints: []string{"/mnt/allowed"},
	}
}

func newMountedServer(t *testing.T) (*Server, *store.Memory) {
	t.Helper()
	st := store.NewMemory()
	if err := st.CreateRemote(mountedRemote("nas")); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRegion(&model.Region{ID: "region-a", Code: "region-a", Name: "region-a"}); err != nil {
		t.Fatal(err)
	}
	return &Server{Store: st, fsStatCache: newFsStatCache()}, st
}

func testerContext() context.Context {
	return auth.WithUser(context.Background(), &auth.User{Username: "tester"})
}

func TestHumaFsStatRejectsPathsOutsideMountPoints(t *testing.T) {
	server, _ := newMountedServer(t)
	ctx := testerContext()

	for _, tc := range []struct {
		name     string
		in       fsStatInput
		wantCode int
	}{
		{"absolute path outside mounts", fsStatInput{FS: "nas:/etc/passwd", Region: "region-a"}, http.StatusBadRequest},
		{"two-part form outside mounts", fsStatInput{FS: "nas:", Remote: "/etc/passwd", Region: "region-a"}, http.StatusBadRequest},
		{"dot-dot escape", fsStatInput{FS: "nas:/mnt/allowed/../../etc/passwd", Region: "region-a"}, http.StatusBadRequest},
		{"sibling prefix", fsStatInput{FS: "nas:/mnt/allowed-secret/x", Region: "region-a"}, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := tc.in
			_, err := server.humaFsStat(ctx, &in)
			aerr, ok := err.(*apiError)
			if !ok {
				t.Fatalf("expected apiError %d, got %v", tc.wantCode, err)
			}
			if aerr.status != tc.wantCode {
				t.Fatalf("status = %d (%s), want %d", aerr.status, aerr.Message, tc.wantCode)
			}
			if !strings.Contains(aerr.Message, "挂载点") {
				t.Errorf("error should mention mount points, got %q", aerr.Message)
			}
		})
	}
}

// A path inside the mount points must still reach rclone: the fix must not
// break legitimate browsing.
func TestHumaFsStatAllowsPathsInsideMountPoints(t *testing.T) {
	server, st := newMountedServer(t)
	// fs="nas:" resolves to the remote root, which is "/" without params.root.
	queries := &fakeAgentStatQueries{replies: map[string]statReply{
		"/|/mnt/allowed/data": {body: statDir},
	}}
	server.AgentStatQueries = queries
	registerListWorker(t, st, "worker-a", "region-a", "http://worker-a:5572")
	server = enableTestRCOperations(server)

	out, err := server.humaFsStat(testerContext(), &fsStatInput{FS: "nas:", Remote: "/mnt/allowed/data", Region: "region-a"})
	if err != nil {
		t.Fatalf("stat inside mount points failed: %v", err)
	}
	if !out.Body.Exists || out.Body.IsDir == nil || !*out.Body.IsDir {
		t.Fatalf("body = %+v, want an existing directory", out.Body)
	}
	if len(queries.calls) != 1 {
		t.Fatalf("stat calls = %q, want exactly one", queries.calls)
	}
}

func TestFsBrowseHandlersRejectPathsOutsideMountPoints(t *testing.T) {
	for _, endpoint := range []string{"/api/fs/list-dirs", "/api/fs/list-files"} {
		t.Run(endpoint, func(t *testing.T) {
			server, st := newMountedServer(t)
			var hits atomic.Int32
			worker := newListWorkerServer(t, `{"list":[]}`, &hits, nil)
			defer worker.Close()
			registerListWorker(t, st, "worker-a", "region-a", worker.URL)
			server = enableTestRCOperations(server)

			for _, sub := range []string{"/etc", "/mnt/allowed/../etc"} {
				query := url.Values{"fs": {"nas:"}, "remote": {sub}, "region": {"region-a"}}
				rec := httptest.NewRecorder()
				req := httptest.NewRequest(http.MethodGet, endpoint+"?"+query.Encode(), nil)
				req = req.WithContext(testerContext())
				if strings.HasSuffix(endpoint, "list-dirs") {
					server.handleFsListDirs(rec, req)
				} else {
					server.handleFsListFiles(rec, req)
				}
				if rec.Code != http.StatusBadRequest {
					t.Fatalf("%s remote=%s: status = %d (%s), want 400",
						endpoint, sub, rec.Code, strings.TrimSpace(rec.Body.String()))
				}
			}
			// Nothing may have reached the worker for a rejected path.
			if hits.Load() != 0 {
				t.Fatalf("worker received %d list request(s) for rejected paths, want 0", hits.Load())
			}

			// The allowed subtree still works.
			query := url.Values{"fs": {"nas:"}, "remote": {"/mnt/allowed/data"}, "region": {"region-a"}}
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, endpoint+"?"+query.Encode(), nil)
			req = req.WithContext(testerContext())
			if strings.HasSuffix(endpoint, "list-dirs") {
				server.handleFsListDirs(rec, req)
			} else {
				server.handleFsListFiles(rec, req)
			}
			if rec.Code != http.StatusOK {
				t.Fatalf("%s inside mounts: status = %d (%s), want 200",
					endpoint, rec.Code, strings.TrimSpace(rec.Body.String()))
			}
			if hits.Load() != 1 {
				t.Fatalf("worker received %d list request(s), want 1", hits.Load())
			}
		})
	}
}

// The manifest source upload reads whatever path the caller names, so it must
// reject a path outside the remote's mount points before reaching the Worker.
func TestPathsFileRejectsManifestSourceOutsideMountPoints(t *testing.T) {
	server, st := newMountedServer(t)
	task := &model.Task{
		ID: "task-manifest-escape", Name: "manifest escape", TaskType: model.TaskTypeSync,
		SourceFS: "nas:/mnt/allowed/src", DestinationFS: "nas:/mnt/allowed/dst",
		Status: model.TaskStatusImporting, Owner: "tester", ManifestMode: true,
		FilterType: model.FilterFileList, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}

	body := strings.NewReader("list_type=file_list&source_fs=" + url.QueryEscape("nas:/etc/passwd"))
	req := httptest.NewRequest(http.MethodPost, "/api/tasks/"+task.ID+"/paths-file", body)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetPathValue("id", task.ID)
	req = req.WithContext(testerContext())
	rec := httptest.NewRecorder()
	server.handleUploadPathsFile(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d (%s), want 400", rec.Code, strings.TrimSpace(rec.Body.String()))
	}
	var payload struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(payload.Error, "挂载点") {
		t.Errorf("error should mention mount points, got %q", payload.Error)
	}
}

// validateRemoteFS is the single entry point both new and existing callers use;
// it must report 403 for access problems and 400 for path problems so clients
// can tell "not allowed to use this remote" from "path not allowed".
func TestValidateRemoteFSDistinguishesAccessFromPath(t *testing.T) {
	server, st := newMountedServer(t)
	// A remote restricted to another user.
	if err := st.CreateRemote(&model.Remote{
		ID: "remote-locked", Name: "locked", Type: "local",
		Params:       map[string]string{dmRegionParamKey: "region-a"},
		MountPoints:  []string{"/mnt/locked"},
		AllowedUsers: []string{"someone-else"},
	}); err != nil {
		t.Fatal(err)
	}
	user := &auth.User{Username: "tester"}

	if aerr := server.validateRemoteFS(user, "locked:/mnt/locked/x"); aerr == nil || aerr.status != http.StatusForbidden {
		t.Errorf("locked remote: err = %v, want 403", aerr)
	}
	if aerr := server.validateRemoteFS(user, "nas:/etc/passwd"); aerr == nil || aerr.status != http.StatusBadRequest {
		t.Errorf("outside mounts: err = %v, want 400", aerr)
	}
	if aerr := server.validateRemoteFS(user, "nas:/mnt/allowed/x"); aerr != nil {
		t.Errorf("allowed path: err = %v, want nil", aerr)
	}
	// Unknown remote names pass through, matching validateRemoteAccess.
	if aerr := server.validateRemoteFS(user, "not-a-remote:anything"); aerr != nil {
		t.Errorf("unknown remote: err = %v, want nil", aerr)
	}
}

// The three fs-browsing endpoints must resolve alias-form paths before probing.
// They previously disagreed: list-dirs/list-files rewrote the path while stat
// passed the display form straight to rclone, so a path that worked in the
// directory picker returned 502 from the validation probe.
func TestFsBrowseEndpointsResolveAliasPaths(t *testing.T) {
	newAliasServer := func(t *testing.T) (*Server, *store.Memory) {
		t.Helper()
		st := store.NewMemory()
		if err := st.CreateRemote(&model.Remote{
			ID: "remote-alias", Name: "aliased", Type: "local",
			Params: map[string]string{
				dmRegionParamKey:          "region-a",
				model.PathDisplayParamKey: "/tmp-alias/",
				model.PathActualParamKey:  "/tmp/",
				"root":                    "/tmp/",
			},
			MountPoints:  []string{"/tmp/"},
			AllowedUsers: []string{},
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.CreateRegion(&model.Region{ID: "region-a", Code: "region-a", Name: "region-a"}); err != nil {
			t.Fatal(err)
		}
		return &Server{Store: st, fsStatCache: newFsStatCache()}, st
	}

	t.Run("stat", func(t *testing.T) {
		server, st := newAliasServer(t)
		queries := &fakeAgentStatQueries{replies: map[string]statReply{
			// The alias form must be rewritten to the actual prefix before the call;
			// ResolveFs drops the trailing slash of root.
			"/tmp|/tmp/data": {body: statDir},
		}}
		server.AgentStatQueries = queries
		registerListWorker(t, st, "worker-a", "region-a", "http://worker-a:5572")
		server = enableTestRCOperations(server)

		out, err := server.humaFsStat(testerContext(), &fsStatInput{
			FS: "aliased:/tmp-alias/data", Region: "region-a",
		})
		if err != nil {
			t.Fatalf("stat on alias path failed: %v", err)
		}
		if !out.Body.Exists {
			t.Fatalf("body = %+v, want exists", out.Body)
		}
		if len(queries.calls) != 1 || queries.calls[0] != "/tmp|/tmp/data" {
			t.Fatalf("worker calls = %q, want one call with the actual path", queries.calls)
		}
	})

	for _, endpoint := range []string{"/api/fs/list-dirs", "/api/fs/list-files"} {
		t.Run(endpoint, func(t *testing.T) {
			server, st := newAliasServer(t)
			var hits atomic.Int32
			var received listRequest
			receivedCh := make(chan listRequest, 1)
			worker := newListWorkerServer(t, `{"list":[]}`, &hits, receivedCh)
			defer worker.Close()
			registerListWorker(t, st, "worker-a", "region-a", worker.URL)
			server = enableTestRCOperations(server)

			query := url.Values{"fs": {"aliased:"}, "remote": {"/tmp-alias/data"}, "region": {"region-a"}}
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, endpoint+"?"+query.Encode(), nil)
			req = req.WithContext(testerContext())
			if strings.HasSuffix(endpoint, "list-dirs") {
				server.handleFsListDirs(rec, req)
			} else {
				server.handleFsListFiles(rec, req)
			}
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d (%s), want 200", rec.Code, strings.TrimSpace(rec.Body.String()))
			}
			if hits.Load() != 1 {
				t.Fatalf("worker received %d request(s), want 1", hits.Load())
			}
			received = <-receivedCh
			if received.Remote != "/tmp/data" {
				t.Fatalf("worker sub path = %q, want the actual form /tmp/data", received.Remote)
			}
		})
	}
}
