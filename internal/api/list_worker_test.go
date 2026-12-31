package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/microyahoo/dataflux/internal/agent/rcloneclient"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

type listRequest struct {
	FS     string `json:"fs"`
	Remote string `json:"remote"`
}

func newListWorkerServer(t *testing.T, response string, requests *atomic.Int32, received chan<- listRequest) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.URL.Path != "/operations/list" {
			t.Errorf("request path = %q, want /operations/list", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		var req listRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode list request: %v", err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if received != nil {
			received <- req
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(response))
	}))
}

func registerListWorker(t *testing.T, st *store.Memory, id, region, rcAddr string) {
	t.Helper()
	if err := st.RegisterWorker(&model.Worker{
		ID:              id,
		RCAddr:          rcAddr,
		ConnectionState: "connected",
		SchedulingState: "enabled",
		Region:          region,
	}); err != nil {
		t.Fatal(err)
	}
}

func enableTestRCOperations(server *Server) *Server {
	server.workerOperationsFactory = func(worker *model.Worker) workerOperations {
		return rcloneclient.New(worker.RCAddr, worker.User, worker.Pass)
	}
	return server
}

func TestSchedulableClientForFSUsesRemoteRegionForEveryType(t *testing.T) {
	// "sftp" exercises the merged filesystem remote (Type=local with SFTP
	// enabled); its own sftp backend makes it network-reachable while remaining
	// locally mounted in its region.
	for _, remoteType := range []string{"local", "sftp", "s3"} {
		t.Run(remoteType, func(t *testing.T) {
			st := store.NewMemory()
			params := map[string]string{dmRegionParamKey: "region-b", "root": "/tmp/remote-b"}
			storedType := remoteType
			var mountPoints []string
			if remoteType == "sftp" {
				storedType = "local"
				params[model.SFTPEnabledParamKey] = "true"
				params["host"] = "h"
				params["user"] = "root"
				mountPoints = []string{"/tmp/remote-b"}
			}
			if err := st.CreateRemote(&model.Remote{
				ID:          "remote-b",
				Name:        "remote-b",
				Type:        storedType,
				Params:      params,
				MountPoints: mountPoints,
			}); err != nil {
				t.Fatal(err)
			}
			registerListWorker(t, st, "worker-a", "region-a", "http://worker-a:5572")
			registerListWorker(t, st, "worker-b", "region-b", "http://worker-b:5572")

			selection, err := enableTestRCOperations(&Server{Store: st}).schedulableClientForFS("remote-b:dataset/", "")
			if err != nil {
				t.Fatal(err)
			}
			if selection.Worker.ID != "worker-b" {
				t.Fatalf("selected worker = %s, want worker-b", selection.Worker.ID)
			}
			if selection.Region != "region-b" {
				t.Fatalf("list region = %q, want region-b", selection.Region)
			}
			// worker-b is in the remote's own region, so a merged filesystem
			// remote is served as its worker-local mount path (LocalPath).
			if remoteType == "sftp" && (selection.FS != "/tmp/remote-b/dataset/" || !selection.LocalPath) {
				t.Fatalf("SFTP list selection = fs %q localized=%v, want local mount path localized", selection.FS, selection.LocalPath)
			}
		})
	}
}

// TestSchedulableClientForFSCrossRegionSFTPUsesNetworkForm reproduces the scan
// bug: an SFTP-enabled filesystem remote in region-b has no worker in its own
// region, so the list falls back to a worker in region-a. That worker cannot
// see the mount point locally, so the list fs must be the remote's SFTP network
// form (remoteName:path), not the bare mount path — otherwise rclone lists a
// nonexistent local directory and returns 404.
func TestSchedulableClientForFSCrossRegionSFTPUsesNetworkForm(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRemote(&model.Remote{
		ID:          "remote-b",
		Name:        "remote-b",
		Type:        "local",
		MountPoints: []string{"/tmp/remote-b"},
		Params: map[string]string{
			dmRegionParamKey:          "region-b",
			"root":                    "/tmp/remote-b",
			model.SFTPEnabledParamKey: "true",
			"host":                    "h",
			"user":                    "root",
		},
	}); err != nil {
		t.Fatal(err)
	}
	// Only a cross-region worker is online; region-b has none.
	registerListWorker(t, st, "worker-a", "region-a", "http://worker-a:5572")

	selection, err := enableTestRCOperations(&Server{Store: st}).schedulableClientForFS("remote-b:dataset/", "")
	if err != nil {
		t.Fatal(err)
	}
	if selection.Worker.ID != "worker-a" {
		t.Fatalf("selected worker = %s, want cross-region fallback worker-a", selection.Worker.ID)
	}
	if selection.FS != "remote-b:/tmp/remote-b/dataset/" {
		t.Fatalf("list fs = %q, want SFTP network form remote-b:/tmp/remote-b/dataset/", selection.FS)
	}
	if selection.LocalPath {
		t.Fatalf("LocalPath = true, want false for a cross-region SFTP list")
	}
}

func TestSchedulableClientForFSFallsBackCrossRegionForS3(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRemote(&model.Remote{
		ID:     "remote-s3-b",
		Name:   "s3-b",
		Type:   "s3",
		Params: map[string]string{dmRegionParamKey: "region-b"},
	}); err != nil {
		t.Fatal(err)
	}
	// Only a cross-region worker is online. S3 is reachable over the network
	// from any worker, so the list must fall back to it instead of failing.
	registerListWorker(t, st, "worker-a", "region-a", "http://worker-a:5572")

	selection, err := (&Server{Store: st}).schedulableClientForFS("s3-b:dataset/", "")
	if err != nil {
		t.Fatal(err)
	}
	if selection.Worker.ID != "worker-a" {
		t.Fatalf("selected worker = %s, want cross-region fallback worker-a", selection.Worker.ID)
	}
}

func TestSchedulableClientForFSSkipsDisconnectedWorkers(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRemote(&model.Remote{
		ID:     "remote-s3-a",
		Name:   "s3-a",
		Type:   "s3",
		Params: map[string]string{dmRegionParamKey: "region-a"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.RegisterWorker(&model.Worker{
		ID: "worker-disconnected", Status: model.WorkerStatusOnline, Region: "region-a",
		ConnectionState: "disconnected", SchedulingState: "enabled", HealthState: "healthy",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.RegisterWorker(&model.Worker{
		ID: "worker-connected", Status: model.WorkerStatusOnline, Region: "region-a",
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}); err != nil {
		t.Fatal(err)
	}

	selection, err := (&Server{Store: st}).schedulableClientForFS("s3-a:dataset/", "")
	if err != nil {
		t.Fatal(err)
	}
	if selection.Worker.ID != "worker-connected" {
		t.Fatalf("selected worker = %s, want worker-connected (disconnected workers must be skipped)", selection.Worker.ID)
	}
}

func TestSchedulableClientForFSRequiresLocalRemoteRegion(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRemote(&model.Remote{
		ID:     "remote-local-c",
		Name:   "local-c",
		Type:   "local",
		Params: map[string]string{dmRegionParamKey: "region-c", "root": "/tmp/local-c"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.RegisterWorker(&model.Worker{
		ID:              "worker-a",
		RCAddr:          "http://worker-a:5572",
		ConnectionState: "connected",
		SchedulingState: "enabled",
		Region:          "region-a",
	}); err != nil {
		t.Fatal(err)
	}

	_, err := enableTestRCOperations(&Server{Store: st}).schedulableClientForFS("local-c:dataset/", "")
	if err == nil {
		t.Fatal("expected missing local-region worker error")
	}
	if !strings.Contains(err.Error(), `region "region-c"`) {
		t.Fatalf("error = %q, want region-c context", err.Error())
	}
}

func TestHandleFsListDirsDispatchesLocalMountPointToRegionWorker(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRemote(&model.Remote{
		ID:          "remote-local-b",
		Name:        "local-b",
		Type:        "local",
		Params:      map[string]string{dmRegionParamKey: "volcengine"},
		MountPoints: []string{"/mnt/datasets"},
	}); err != nil {
		t.Fatal(err)
	}

	var wrongRequests atomic.Int32
	wrongWorker := newListWorkerServer(t, `{"list":[]}`, &wrongRequests, nil)
	defer wrongWorker.Close()
	var matchingRequests atomic.Int32
	received := make(chan listRequest, 1)
	matchingWorker := newListWorkerServer(t, `{"list":[{"Name":"training","IsDir":true}]}`, &matchingRequests, received)
	defer matchingWorker.Close()
	registerListWorker(t, st, "worker-a", "aliyun", wrongWorker.URL)
	registerListWorker(t, st, "worker-b", "volcengine", matchingWorker.URL)

	srv := enableTestRCOperations(&Server{Store: st})
	query := url.Values{"fs": {"local-b:"}, "remote": {"/mnt/datasets"}, "region": {"volcengine"}}
	req := httptest.NewRequest(http.MethodGet, "/api/fs/list-dirs?"+query.Encode(), nil)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "tester"}))
	recorder := httptest.NewRecorder()
	srv.handleFsListDirs(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if wrongRequests.Load() != 0 {
		t.Fatalf("wrong-region worker received %d list request(s), want 0", wrongRequests.Load())
	}
	if matchingRequests.Load() != 1 {
		t.Fatalf("matching worker received %d list request(s), want 1", matchingRequests.Load())
	}
	gotRequest := <-received
	if gotRequest.FS != "/" || gotRequest.Remote != "/mnt/datasets" {
		t.Fatalf("list request = %#v, want fs=/ remote=/mnt/datasets", gotRequest)
	}
	var body struct {
		Dirs []string `json:"dirs"`
	}
	if err := json.NewDecoder(recorder.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if len(body.Dirs) != 1 || body.Dirs[0] != "training" {
		t.Fatalf("dirs = %#v, want [training]", body.Dirs)
	}
}

func TestHandleFsListDirsLocalizesSFTPOnRegionWorker(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRemote(&model.Remote{
		ID: "remote-sftp-a", Name: "sftp-a", Type: "local",
		Params: map[string]string{
			dmRegionParamKey:          "volcengine",
			"root":                    "/mnt/datasets",
			model.SFTPEnabledParamKey: "true",
			"host":                    "h",
			"user":                    "root",
		},
		MountPoints: []string{"/mnt/datasets"},
	}); err != nil {
		t.Fatal(err)
	}

	var requests atomic.Int32
	received := make(chan listRequest, 1)
	worker := newListWorkerServer(t, `{"list":[{"Name":"images","IsDir":true}]}`, &requests, received)
	defer worker.Close()
	registerListWorker(t, st, "worker-a", "volcengine", worker.URL)

	srv := enableTestRCOperations(&Server{Store: st})
	query := url.Values{"fs": {"sftp-a:"}, "remote": {"project-a"}, "region": {"volcengine"}}
	recorder := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/fs/list-dirs?"+query.Encode(), nil)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "tester"}))
	srv.handleFsListDirs(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if requests.Load() != 1 {
		t.Fatalf("list requests = %d, want 1", requests.Load())
	}
	if got := <-received; got.FS != "/mnt/datasets" || got.Remote != "project-a" {
		t.Fatalf("SFTP list request = %#v, want local fs=/mnt/datasets remote=project-a", got)
	}
}

func TestHandleFsListDirsReturnsNotFoundForMissingDirectory(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRemote(&model.Remote{
		ID:          "remote-local-a",
		Name:        "local-a",
		Type:        "local",
		Params:      map[string]string{dmRegionParamKey: "volcengine"},
		MountPoints: []string{"/missing/data"},
	}); err != nil {
		t.Fatal(err)
	}

	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"error in ListJSON: directory not found","status":404}`))
	}))
	defer worker.Close()
	registerListWorker(t, st, "worker-a", "volcengine", worker.URL)

	query := url.Values{"fs": {"local-a:"}, "remote": {"/missing/data"}, "region": {"volcengine"}}
	recorder := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/fs/list-dirs?"+query.Encode(), nil)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "tester"}))
	enableTestRCOperations(&Server{Store: st}).handleFsListDirs(recorder, req)

	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	var body struct {
		Code  string `json:"code"`
		Error string `json:"error"`
	}
	if err := json.NewDecoder(recorder.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body.Code != "directory_not_found" || body.Error != "directory not found" {
		t.Fatalf("body = %#v", body)
	}
}

func TestHandleFsListDirsValidatesSelectedRegion(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRemote(&model.Remote{
		ID:     "remote-s3",
		Name:   "s3-a",
		Type:   "s3",
		Params: map[string]string{dmRegionParamKey: "volcengine"},
	}); err != nil {
		t.Fatal(err)
	}
	srv := enableTestRCOperations(&Server{Store: st})

	for _, tc := range []struct {
		name  string
		query url.Values
		want  string
	}{
		{name: "missing", query: url.Values{"fs": {"s3-a:"}}, want: "region parameter is required"},
		{name: "unknown", query: url.Values{"fs": {"s3-a:"}, "region": {"unknown"}}, want: "does not exist"},
		{name: "mismatch", query: url.Values{"fs": {"s3-a:"}, "region": {"aliyun"}}, want: "does not match remote region"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/api/fs/list-dirs?"+tc.query.Encode(), nil)
			req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "tester"}))
			srv.handleFsListDirs(recorder, req)
			if recorder.Code != http.StatusBadRequest || !strings.Contains(recorder.Body.String(), tc.want) {
				t.Fatalf("status = %d, body = %s, want %q", recorder.Code, recorder.Body.String(), tc.want)
			}
		})
	}
}

func TestHandleFsListFilesReturnsDirsFilesAndFiltersBySearch(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRemote(&model.Remote{
		ID:          "remote-local-b",
		Name:        "local-b",
		Type:        "local",
		Params:      map[string]string{dmRegionParamKey: "volcengine"},
		MountPoints: []string{"/mnt/datasets"},
	}); err != nil {
		t.Fatal(err)
	}

	var requests atomic.Int32
	received := make(chan listRequest, 1)
	worker := newListWorkerServer(t, `{"list":[
		{"Name":"raw","IsDir":true},
		{"Name":"manifest-2024.txt","IsDir":false},
		{"Name":"manifest.txt","IsDir":false}
	]}`, &requests, received)
	defer worker.Close()
	registerListWorker(t, st, "worker-b", "volcengine", worker.URL)

	srv := enableTestRCOperations(&Server{Store: st})
	query := url.Values{
		"fs":     {"local-b:"},
		"remote": {"/mnt/datasets"},
		"region": {"volcengine"},
		"search": {"manifest"},
	}
	recorder := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/fs/list-files?"+query.Encode(), nil)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "tester"}))
	srv.handleFsListFiles(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if requests.Load() != 1 {
		t.Fatalf("list requests = %d, want 1", requests.Load())
	}
	if got := <-received; got.FS != "/" || got.Remote != "/mnt/datasets" {
		t.Fatalf("list request = %#v, want fs=/ remote=/mnt/datasets", got)
	}
	var body struct {
		Dirs      []string `json:"dirs"`
		Files     []string `json:"files"`
		Truncated bool     `json:"truncated"`
	}
	if err := json.NewDecoder(recorder.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if len(body.Dirs) != 0 {
		t.Fatalf("dirs = %#v, want []", body.Dirs)
	}
	if len(body.Files) != 2 || body.Files[0] != "manifest-2024.txt" || body.Files[1] != "manifest.txt" {
		t.Fatalf("files = %#v, want sorted manifest files", body.Files)
	}
	if body.Truncated {
		t.Fatalf("truncated = true, want false")
	}
}

func TestCreateInsightTaskRejectsUnavailablePinnedWorker(t *testing.T) {
	st := store.NewMemory()
	if err := st.RegisterWorker(&model.Worker{
		ID: "worker-offline", Status: model.WorkerStatusOffline,
		ConnectionState: "disconnected", SchedulingState: "enabled", HealthState: "healthy",
	}); err != nil {
		t.Fatal(err)
	}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	body := strings.NewReader(`{"name":"pinned insight","source_fs":"s3-source:bucket","pinned_workers":["worker-offline"]}`)
	request := httptest.NewRequest(http.MethodPost, "/api/tasks/insight", body)
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice", IsAdmin: true}))
	recorder := httptest.NewRecorder()

	server.Routes().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusConflict {
		t.Fatalf("status=%d body=%s, want 409", recorder.Code, recorder.Body.String())
	}
	if tasks := st.ListTasks(); len(tasks) != 0 {
		t.Fatalf("created %d task(s) despite unavailable pinned worker", len(tasks))
	}
}

func TestInsightTopLevelListDispatchesLocalSourceToRegionWorker(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRemote(&model.Remote{
		ID:          "remote-local-b",
		Name:        "local-b",
		Type:        "local",
		Params:      map[string]string{dmRegionParamKey: "region-b"},
		MountPoints: []string{"/mnt/datasets"},
	}); err != nil {
		t.Fatal(err)
	}

	var wrongRequests atomic.Int32
	wrongWorker := newListWorkerServer(t, `{"list":[]}`, &wrongRequests, nil)
	defer wrongWorker.Close()
	var matchingRequests atomic.Int32
	received := make(chan listRequest, 1)
	matchingWorker := newListWorkerServer(t, `{"list":[{"Name":"images","IsDir":true},{"Name":"README.txt","IsDir":false}]}`, &matchingRequests, received)
	defer matchingWorker.Close()
	registerListWorker(t, st, "worker-a", "region-a", wrongWorker.URL)
	registerListWorker(t, st, "worker-b", "region-b", matchingWorker.URL)

	task := &model.Task{
		ID:       "insight-region-list",
		TaskType: model.TaskTypeInsight,
		SourceFS: "local-b:/mnt/datasets/project-a",
		// Direction removed,
		DirsPerShard: 1,
		Status:       model.TaskStatusPending,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := enableTestRCOperations(&Server{Store: st, Scheduler: scheduler.New(st), Hub: NewEventHub(nil, "")})
	summary, err := srv.doScan(context.Background(), task)
	if err != nil {
		t.Fatal(err)
	}

	if wrongRequests.Load() != 0 {
		t.Fatalf("wrong-region worker received %d list request(s), want 0", wrongRequests.Load())
	}
	if matchingRequests.Load() != 1 {
		t.Fatalf("matching worker received %d list request(s), want 1", matchingRequests.Load())
	}
	gotRequest := <-received
	if gotRequest.FS != "/mnt/datasets/project-a" || gotRequest.Remote != "" {
		t.Fatalf("list request = %#v, want fs=/mnt/datasets/project-a remote empty", gotRequest)
	}
	if summary.New != 2 {
		t.Fatalf("summary.New = %d, want 2", summary.New)
	}
	shards := st.ListShardsByTask(task.ID)
	if len(shards) != 2 {
		t.Fatalf("created %d insight shards, want 2", len(shards))
	}
	var directoryShard, rootFileShard *model.Shard
	for _, shard := range shards {
		switch {
		case len(shard.Dirs) > 0:
			directoryShard = shard
		case len(shard.Paths) > 0:
			rootFileShard = shard
		}
	}
	if directoryShard == nil || directoryShard.PathPrefix != "images" || len(directoryShard.Dirs) != 1 || directoryShard.Dirs[0] != "images" {
		t.Fatalf("directory shard = %#v, want images directory", directoryShard)
	}
	if rootFileShard == nil || rootFileShard.PathPrefix != "" || len(rootFileShard.Paths) != 1 || rootFileShard.Paths[0] != "README.txt" {
		t.Fatalf("root-file shard = %#v, want exact README.txt path at source root", rootFileShard)
	}
}

func TestInsightTopLevelListHonorsPinnedWorker(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRemote(&model.Remote{
		ID: "remote-s3", Name: "s3-source", Type: "s3",
		Params: map[string]string{dmRegionParamKey: "region-a"},
	}); err != nil {
		t.Fatal(err)
	}

	var unpinnedRequests atomic.Int32
	unpinned := newListWorkerServer(t, `{"list":[{"Name":"wrong","IsDir":true}]}`, &unpinnedRequests, nil)
	defer unpinned.Close()
	var pinnedRequests atomic.Int32
	pinned := newListWorkerServer(t, `{"list":[{"Name":"right","IsDir":true}]}`, &pinnedRequests, nil)
	defer pinned.Close()
	registerListWorker(t, st, "worker-unpinned", "region-b", unpinned.URL)
	registerListWorker(t, st, "worker-pinned", "region-c", pinned.URL)

	task := &model.Task{
		ID: "insight-pinned-list", TaskType: model.TaskTypeInsight,
		SourceFS:      "s3-source:bucket", // Direction removed,
		PinnedWorkers: []string{"worker-pinned"}, Status: model.TaskStatusRunning,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := enableTestRCOperations(&Server{Store: st, Hub: NewEventHub(nil, "")})
	if _, err := srv.doScanDirList(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	if unpinnedRequests.Load() != 0 {
		t.Fatalf("unpinned worker received %d list request(s), want 0", unpinnedRequests.Load())
	}
	if pinnedRequests.Load() != 1 {
		t.Fatalf("pinned worker received %d list request(s), want 1", pinnedRequests.Load())
	}
	shards := st.ListShardsByTask(task.ID)
	if len(shards) != 1 || len(shards[0].Dirs) != 1 || shards[0].Dirs[0] != "right" {
		t.Fatalf("shards = %+v, want one shard for right", shards)
	}
}
func TestInsightExplicitDirectoriesAlwaysUseOneDirectoryPerShard(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID:       "insight-one-directory-per-shard",
		TaskType: model.TaskTypeInsight,
		SourceFS: "source:datasets",
		// Direction removed,
		FilterPaths:  []string{"alpha", "beta", "gamma"},
		DirsPerShard: 100,
		Status:       model.TaskStatusRunning,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := &Server{Store: st, Hub: NewEventHub(nil, "")}

	summary, err := srv.doScanDirList(context.Background(), task)
	if err != nil {
		t.Fatal(err)
	}
	if summary.New != 3 {
		t.Fatalf("summary.New = %d, want 3", summary.New)
	}
	shards := st.ListShardsByTask(task.ID)
	if len(shards) != 3 {
		t.Fatalf("created %d shards, want 3", len(shards))
	}
	seen := make(map[string]bool, len(shards))
	for _, shard := range shards {
		if len(shard.Dirs) != 1 || shard.PathPrefix != shard.Dirs[0] {
			t.Errorf("shard %s contains dirs=%v path_prefix=%q", shard.ID, shard.Dirs, shard.PathPrefix)
		}
		seen[shard.PathPrefix] = true
	}
	for _, path := range task.FilterPaths {
		if !seen[path] {
			t.Errorf("directory %q has no shard", path)
		}
	}
}

func TestInsightTopLevelListLocalizesSFTPSourceOnRegionWorker(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRemote(&model.Remote{
		ID: "remote-sftp-b", Name: "sftp-b", Type: "local",
		Params: map[string]string{
			dmRegionParamKey:          "region-b",
			"root":                    "/mnt/b",
			model.SFTPEnabledParamKey: "true",
			"host":                    "h",
			"user":                    "root",
		},
		MountPoints: []string{"/mnt/b"},
	}); err != nil {
		t.Fatal(err)
	}

	var wrongRequests, matchingRequests atomic.Int32
	wrongWorker := newListWorkerServer(t, `{"list":[]}`, &wrongRequests, nil)
	defer wrongWorker.Close()
	received := make(chan listRequest, 1)
	matchingWorker := newListWorkerServer(t, `{"list":[{"Name":"images","IsDir":true}]}`, &matchingRequests, received)
	defer matchingWorker.Close()
	registerListWorker(t, st, "worker-a", "region-a", wrongWorker.URL)
	registerListWorker(t, st, "worker-b", "region-b", matchingWorker.URL)

	task := &model.Task{
		ID: "insight-sftp-region-list", TaskType: model.TaskTypeInsight,
		SourceFS:     "sftp-b:bucket/project-a", // Direction removed,
		DirsPerShard: 1, Status: model.TaskStatusPending,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := enableTestRCOperations(&Server{Store: st, Scheduler: scheduler.New(st), Hub: NewEventHub(nil, "")})
	if _, err := srv.doScan(context.Background(), task); err != nil {
		t.Fatal(err)
	}

	if wrongRequests.Load() != 0 || matchingRequests.Load() != 1 {
		t.Fatalf("list requests: matching=%d wrong-region=%d", matchingRequests.Load(), wrongRequests.Load())
	}
	if got := <-received; got.FS != "/mnt/b/bucket/project-a" || got.Remote != "" {
		t.Fatalf("insight list request = %#v", got)
	}
}

func TestInsightScanPersistsTopLevelListFailure(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRemote(&model.Remote{
		ID:          "remote-local-a",
		Name:        "local-a",
		Type:        "local",
		Params:      map[string]string{dmRegionParamKey: "region-a"},
		MountPoints: []string{"/missing/data"},
	}); err != nil {
		t.Fatal(err)
	}

	registerListWorker(t, st, "worker-a", "region-a", "unused-after-agent-cutover")

	task := &model.Task{
		ID:       "insight-list-failure",
		TaskType: model.TaskTypeInsight,
		SourceFS: "local-a:/missing/data",
		// Direction removed,
		Status: model.TaskStatusPending,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}

	srv := &Server{
		Store:         st,
		Hub:           NewEventHub(nil, ""),
		AgentCommands: &fakeAgentCommandExecutor{err: errors.New("error in ListJSON: directory not found")},
	}
	if _, err := srv.doScan(context.Background(), task); err == nil {
		t.Fatal("expected insight scan to fail")
	}
	stored, ok := st.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found after failed scan")
	}
	if stored.Status != model.TaskStatusFailed {
		t.Fatalf("task status = %s, want failed", stored.Status)
	}
	if !strings.Contains(stored.LastError, "directory not found") {
		t.Fatalf("task last_error = %q, want directory failure", stored.LastError)
	}
}

// A truncated top-level listing now carries its sample (internal/agent keeps it
// as of the manifest-sharding change). The directory picker renders and searches
// that prefix, so it must show the first names instead of an empty directory,
// and truncated must be reported so the picker can explain the cut-off.
func TestHandleFsListDirsReturnsTruncatedSample(t *testing.T) {
	st := store.NewMemory()
	if err := st.RegisterWorker(&model.Worker{
		ID: "worker-browse", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
		Region: "volcengine",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRemote(&model.Remote{
		ID: "remote-browse", Name: "browse", Type: "local",
		Params:      map[string]string{dmRegionParamKey: "volcengine"},
		MountPoints: []string{"/mnt/browse"},
	}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.workerOperationsFactory = func(*model.Worker) workerOperations {
		return &scanWorker{dirs: []string{"alpha", "bravo"}, truncated: true}
	}

	query := url.Values{"fs": {"browse:"}, "region": {"volcengine"}, "remote": {"/mnt/browse"}}
	recorder := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/fs/list-dirs?"+query.Encode(), nil)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "tester"}))
	srv.handleFsListDirs(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	var body struct {
		Dirs      []string `json:"dirs"`
		Truncated bool     `json:"truncated"`
	}
	if err := json.NewDecoder(recorder.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if !body.Truncated {
		t.Fatal("truncated must be reported so the picker can explain the cut-off")
	}
	if len(body.Dirs) != 2 || body.Dirs[0] != "alpha" || body.Dirs[1] != "bravo" {
		t.Fatalf("dirs = %v, want the truncated sample [alpha bravo]", body.Dirs)
	}
}
