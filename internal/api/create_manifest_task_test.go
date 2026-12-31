package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestCreateManifestTaskStartsBehindImportBarrier(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	body := []byte(`{
		"name":"manifest task",
		"source_fs":"source:",
		"destination_fs":"destination:",
		"filter_type":"file_list",
		"manifest_mode":true
	}`)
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
	if !created.ManifestMode || created.Status != model.TaskStatusImporting {
		t.Fatalf("created task = %+v", created)
	}
	if pending := st.ListPendingTasks(); len(pending) != 0 {
		t.Fatalf("manifest task leaked into pending dispatcher: %+v", pending)
	}
}

func TestCreateLandingManifestTaskStartsBehindImportBarrier(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRemote(&model.Remote{ID: "src", Name: "source", Type: "local"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRemote(&model.Remote{ID: "dst", Name: "destination", Type: "s3"}); err != nil {
		t.Fatal(err)
	}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	body := []byte(`{
		"name":"landing manifest task",
		"source_fs":"source:",
		"destination_fs":"destination:",
		"filter_type":"file_list",
		"manifest_mode":true
	}`)
	request := httptest.NewRequest(http.MethodPost, "/api/tasks/landing", bytes.NewReader(body))
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice", IsAdmin: true}))
	recorder := httptest.NewRecorder()

	server.Routes().ServeHTTP(recorder, request)

	if recorder.Code != http.StatusCreated {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	var created model.Task
	if err := json.Unmarshal(recorder.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.TaskType != model.TaskTypeLanding || !created.ManifestMode || created.Status != model.TaskStatusImporting {
		t.Fatalf("created task = %+v", created)
	}
	if pending := st.ListPendingTasks(); len(pending) != 0 {
		t.Fatalf("manifest task leaked into pending dispatcher: %+v", pending)
	}
}

func TestCreateDirectionFixedTaskRejectsMismatchedRemoteTypes(t *testing.T) {
	cases := []struct {
		name     string
		taskType string
		srcType  string
		dstType  string
		wantBody string
	}{
		{name: "landing wrong destination", taskType: "landing", srcType: "local", dstType: "local", wantBody: "destination_fs to reference a s3 remote"},
		{name: "warmup wrong source", taskType: "warmup", srcType: "local", dstType: "local", wantBody: "source_fs to reference a s3 remote"},
		{name: "warmup wrong destination", taskType: "warmup", srcType: "s3", dstType: "s3", wantBody: "destination_fs to reference a local remote"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := store.NewMemory()
			if err := st.CreateRemote(&model.Remote{ID: "src", Name: "source", Type: tc.srcType}); err != nil {
				t.Fatal(err)
			}
			if err := st.CreateRemote(&model.Remote{ID: "dst", Name: "destination", Type: tc.dstType}); err != nil {
				t.Fatal(err)
			}
			server := NewServer(st, scheduler.New(st), nil, nil, nil)
			// The source-scope guard rejects a root source with filter all for
			// landing/warmup too, before the direction check this test pins.
			// A file_list selection keeps the scope guard out of the way.
			body := []byte(`{
				"name":"direction-fixed task",
				"source_fs":"source:",
				"destination_fs":"destination:",
				"filter_type":"file_list",
				"filter_paths":["dataset/a.bin"]
			}`)
			request := httptest.NewRequest(http.MethodPost, "/api/tasks/"+tc.taskType, bytes.NewReader(body))
			request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice", IsAdmin: true}))
			recorder := httptest.NewRecorder()
			server.Routes().ServeHTTP(recorder, request)
			if recorder.Code != http.StatusBadRequest {
				t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
			}
			if !strings.Contains(recorder.Body.String(), tc.wantBody) {
				t.Fatalf("body=%s, want contains %q", recorder.Body.String(), tc.wantBody)
			}
		})
	}
}

func TestCreateTaskRejectsInvalidManifestMode(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	request := httptest.NewRequest(http.MethodPost, "/api/tasks/sync", bytes.NewBufferString(`{
		"name":"invalid manifest task",
		"source_fs":"source:",
		"destination_fs":"destination:",
		"filter_type":"all",
		"manifest_mode":true
	}`))
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()

	server.Routes().ServeHTTP(recorder, request)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	if tasks := st.ListTasks(); len(tasks) != 0 {
		t.Fatalf("invalid manifest task was persisted: %+v", tasks)
	}
}

// A named local remote is mounted by every worker of its region, so the split
// output stays region-visible and the shards must remain free to be scheduled
// by region affinity like non-manifest tasks.
func TestRemoteManifestSplitDoesNotPinSharedLocalRemote(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = &fakeAgentCommandExecutor{result: &agentv1.ManifestSplitResult{
		ManifestVersion: "v1", TotalLines: 1,
		Shards:       []*agentv1.ManifestShard{{Path: "localbox:.dataflux/task-1/v1/part-000001.txt", Lines: 1}},
		CommitMarker: "localbox:.dataflux/task-1/v1/_COMMITTED.json",
	}}
	registerSplitWorker(t, st, "worker-1", "region-a", "/data/localbox")
	createSplitRemote(t, st)
	taskID := createManifestTaskForSplit(t, server)

	if _, err := postPathsFile(t, server, taskID, "localbox:input/list.txt"); err != nil {
		t.Fatal(err)
	}

	task, ok := st.GetTask(taskID)
	if !ok {
		t.Fatalf("task %s missing", taskID)
	}
	if len(task.PinnedWorkers) != 0 {
		t.Fatalf("shared local remote pinned shards to %v; shards must stay region-schedulable", task.PinnedWorkers)
	}
	// ManifestSource persists the original sourceFS so recovery can re-route.
	// With a same-region worker available, SFTP conversion is skipped at runtime.
	if task.ManifestSource != "localbox:input/list.txt" {
		t.Fatalf("manifest source = %q, want original local sourceFS", task.ManifestSource)
	}
}

// A local-only manifest with no same-region Worker and no SFTP mapping must
// fail admission with an actionable error instead of being read as a local
// path on another Worker.
func TestRemoteManifestAdmissionFailureFailsImportingTask(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	createLocalRemote(t, st, "localbox", "region-a", "/data/localbox")
	taskID := createManifestTaskForSplit(t, server)

	if _, err := postPathsFile(t, server, taskID, "localbox:input/list.txt"); err == nil || !strings.Contains(err.Error(), "400") {
		t.Fatalf("expected local manifest transport admission error, got %v", err)
	}
	stored, ok := st.GetTask(taskID)
	if !ok {
		t.Fatal("task not found")
	}
	if stored.Status != model.TaskStatusFailed ||
		!strings.Contains(stored.LastError, `no same-region worker available in "region-a"`) ||
		!strings.Contains(stored.LastError, "no SFTP mapping configured") {
		t.Fatalf("task = %+v", stored)
	}
}

func TestRemoteManifestSplitPinsBarePathSource(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = &fakeAgentCommandExecutor{result: &agentv1.ManifestSplitResult{
		ManifestVersion: "v1", TotalLines: 1,
		Shards:       []*agentv1.ManifestShard{{Path: "/.dataflux/task-1/v1/part-000001.txt", Lines: 1}},
		CommitMarker: "/.dataflux/task-1/v1/_COMMITTED.json",
	}}
	registerSplitWorker(t, st, "worker-1", "region-a")
	taskID := createManifestTaskForSplit(t, server)

	if _, err := postPathsFile(t, server, taskID, "/data/input/list.txt"); err != nil {
		t.Fatal(err)
	}

	task, ok := st.GetTask(taskID)
	if !ok {
		t.Fatalf("task %s missing", taskID)
	}
	if len(task.PinnedWorkers) != 1 || task.PinnedWorkers[0] != "worker-1" {
		t.Fatalf("bare-path source must pin the splitting worker, got %v", task.PinnedWorkers)
	}
}

// With a Worker in each region, a bare-path manifest for a region-a task must
// consistently pick the region-a Worker: the split Worker becomes the task's
// pin, so picking randomly would make the import fail half the time even
// though a usable Worker exists.
func TestRemoteManifestSplitPrefersPlanRegionForBarePath(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = &fakeAgentCommandExecutor{result: &agentv1.ManifestSplitResult{
		ManifestVersion: "v1", TotalLines: 1,
		Shards:       []*agentv1.ManifestShard{{Path: "/.dataflux/task-1/v1/part-000001.txt", Lines: 1}},
		CommitMarker: "/.dataflux/task-1/v1/_COMMITTED.json",
	}}
	createSplitRemote(t, st) // localbox is region-a
	registerSplitWorker(t, st, "worker-a", "region-a")
	registerSplitWorker(t, st, "worker-b", "region-b")

	for i := 0; i < 5; i++ {
		taskID := createManifestTaskForSplit(t, server)
		if _, err := postPathsFile(t, server, taskID, "/data/input/list.txt"); err != nil {
			t.Fatalf("iteration %d: %v", i, err)
		}
		task, ok := st.GetTask(taskID)
		if !ok {
			t.Fatalf("iteration %d: task %s missing", i, taskID)
		}
		if len(task.PinnedWorkers) != 1 || task.PinnedWorkers[0] != "worker-a" {
			t.Fatalf("iteration %d: pinned_workers = %v, want the plan region's worker-a", i, task.PinnedWorkers)
		}
	}
}

// A bare-path manifest carries no region: if none of the plan's regions has a
// Worker, the task would be pinned to an unusable splitter and every shard
// would wait, so the import must fail instead of persisting that pin.
func TestRemoteManifestSplitRejectsBarePathSplitterOutsidePlanRegion(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = &fakeAgentCommandExecutor{result: &agentv1.ManifestSplitResult{
		ManifestVersion: "v1", TotalLines: 1,
		Shards:       []*agentv1.ManifestShard{{Path: "/.dataflux/task-1/v1/part-000001.txt", Lines: 1}},
		CommitMarker: "/.dataflux/task-1/v1/_COMMITTED.json",
	}}
	// localbox is in region-a (a same-region sync needs a region-a Worker),
	// but the only Agent that can read the bare manifest path is in region-b.
	createSplitRemote(t, st)
	registerSplitWorker(t, st, "worker-b", "region-b")
	taskID := createManifestTaskForSplit(t, server)

	_, err := postPathsFile(t, server, taskID, "/data/input/list.txt")
	if err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("expected a 409 for an unusable bare-path split Worker, got %v", err)
	}

	task, ok := st.GetTask(taskID)
	if !ok {
		t.Fatalf("task %s missing", taskID)
	}
	if task.Status != model.TaskStatusFailed {
		t.Fatalf("task status = %s, want failed so it does not sit importing", task.Status)
	}
	if len(task.PinnedWorkers) != 0 {
		t.Fatalf("an unusable pin must not be persisted, got %v", task.PinnedWorkers)
	}
}

// A pin left by an earlier bare-path split is treated as the user's pinned
// set: re-submitting with a shared source keeps it and re-splits on the same
// worker instead of silently discarding it; a re-split (what a Server-restart
// recovery does) deterministically returns to the same worker.
func TestRemoteManifestSplitKeepsPinWhenSwitchingToSharedSource(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = &fakeAgentCommandExecutor{result: &agentv1.ManifestSplitResult{
		ManifestVersion: "v1", TotalLines: 1,
		Shards:       []*agentv1.ManifestShard{{Path: "localbox:.dataflux/task-1/v1/part-000001.txt", Lines: 1}},
		CommitMarker: "localbox:.dataflux/task-1/v1/_COMMITTED.json",
	}}
	registerSplitWorker(t, st, "worker-1", "region-a", "/data/localbox")
	createSplitRemote(t, st)
	taskID := createManifestTaskForSplit(t, server)

	if worker := splitWithWorker(t, server, taskID, "/data/input/list.txt"); worker != "worker-1" {
		t.Fatalf("bare-path split worker=%s, want worker-1", worker)
	}
	task, ok := st.GetTask(taskID)
	if !ok {
		t.Fatalf("task %s missing", taskID)
	}
	if len(task.PinnedWorkers) != 1 || task.PinnedWorkers[0] != "worker-1" {
		t.Fatalf("bare-path split must pin the splitting worker, got %v", task.PinnedWorkers)
	}

	if worker := splitWithWorker(t, server, taskID, "localbox:input/list.txt"); worker != "worker-1" {
		t.Fatalf("re-split with a stale pin must reuse the pinned worker, got %s", worker)
	}
	task, ok = st.GetTask(taskID)
	if !ok {
		t.Fatalf("task %s missing", taskID)
	}
	if len(task.PinnedWorkers) != 1 || task.PinnedWorkers[0] != "worker-1" {
		t.Fatalf("shared-source re-split must keep the existing pin, got %v", task.PinnedWorkers)
	}

	if worker := splitWithWorker(t, server, taskID, "/data/input/list.txt"); worker != "worker-1" {
		t.Fatalf("re-split must return to the pinned worker, got %s", worker)
	}
}

// A user-specified pin set constrains both the split and the shard scheduling:
// the split uses one worker from the set while the set itself stays untouched,
// so shards can only ever land inside it.
func TestRemoteManifestSplitSplitsInsidePinnedSet(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = &fakeAgentCommandExecutor{result: &agentv1.ManifestSplitResult{
		ManifestVersion: "v1", TotalLines: 1,
		Shards:       []*agentv1.ManifestShard{{Path: "localbox:.dataflux/task-1/v1/part-000001.txt", Lines: 1}},
		CommitMarker: "localbox:.dataflux/task-1/v1/_COMMITTED.json",
	}}
	registerSplitWorker(t, st, "worker-1", "region-a", "/data/localbox")
	registerSplitWorker(t, st, "worker-2", "region-a", "/data/localbox")
	createSplitRemote(t, st)
	taskID := createManifestTaskForSplit(t, server, "worker-1", "worker-2")

	worker := splitWithWorker(t, server, taskID, "localbox:input/list.txt")
	if worker != "worker-1" && worker != "worker-2" {
		t.Fatalf("split worker %s is outside the pinned set", worker)
	}

	task, ok := st.GetTask(taskID)
	if !ok {
		t.Fatalf("task %s missing", taskID)
	}
	if len(task.PinnedWorkers) != 2 || task.PinnedWorkers[0] != "worker-1" || task.PinnedWorkers[1] != "worker-2" {
		t.Fatalf("shared source must keep the user pin set, got %v", task.PinnedWorkers)
	}
}

// A bare path is owned by a single worker: pinning more than one cannot make
// the split files visible to all of them, so the request is rejected.
func TestRemoteManifestSplitRejectsBarePathWithMultiplePins(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = &fakeAgentCommandExecutor{result: &agentv1.ManifestSplitResult{
		ManifestVersion: "v1", TotalLines: 1,
		Shards:       []*agentv1.ManifestShard{{Path: "/.dataflux/task-1/v1/part-000001.txt", Lines: 1}},
		CommitMarker: "/.dataflux/task-1/v1/_COMMITTED.json",
	}}
	registerSplitWorker(t, st, "worker-1", "region-a")
	registerSplitWorker(t, st, "worker-2", "region-a")
	taskID := createManifestTaskForSplit(t, server, "worker-1", "worker-2")

	if _, err := postPathsFile(t, server, taskID, "/data/input/list.txt"); err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("expected 409 conflict for multi-pinned bare path, got %v", err)
	}
}

// A pinned Worker outside a pure local remote's region used to be admitted on
// the strength of a same-region SFTP mapping: the copy bridged over SFTP. That
// fallback is gone, so no feasible plan can run on the pin — creation rejects
// it instead of importing a manifest whose shards would wait forever.
func TestCreateRejectsPinnedWorkerOutsideLocalRemoteRegion(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	registerSplitWorker(t, st, "worker-1", "region-b", "/data/localbox")
	createSplitRemote(t, st)

	body, err := json.Marshal(map[string]any{
		"name":           "pinned outside region",
		"source_fs":      "localbox:input",
		"destination_fs": "destination:",
		"filter_type":    "file_list",
		"manifest_mode":  true,
		"pinned_workers": []string{"worker-1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/api/tasks/sync", bytes.NewReader(body))
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()
	server.Routes().ServeHTTP(recorder, request)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s, want 400", recorder.Code, recorder.Body.String())
	}
	if !strings.Contains(recorder.Body.String(), "传输方案要求的区域") {
		t.Fatalf("body=%s, want the pinned-region rejection", recorder.Body.String())
	}
	if tasks := st.ListTasks(); len(tasks) != 0 {
		t.Fatalf("rejected task was persisted: %+v", tasks)
	}
}

// A source that is itself a filesystem remote with SFTP enabled is reachable
// over its own rclone sftp backend, so a pinned worker that lacks its local
// mount must NOT be rejected (unlike a pure local remote, which 409s). Guards
// the validatePinnedLocalRemoteAccess merge carve-out.
func TestRemoteManifestSplitAllowsPinnedWorkerForSFTPEnabledRemote(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = &fakeAgentCommandExecutor{result: &agentv1.ManifestSplitResult{
		ManifestVersion: "v1", TotalLines: 1,
		Shards:       []*agentv1.ManifestShard{{Path: "localbox-sftp:.dataflux/task-1/v1/part-000001.txt", Lines: 1}},
		CommitMarker: "localbox-sftp:.dataflux/task-1/v1/_COMMITTED.json",
	}}
	// Worker in a different region, with NO mount for the remote.
	registerSplitWorker(t, st, "worker-1", "region-b")
	createSplitRemote(t, st)
	taskID := createManifestTaskWithEndpoints(t, server, "localbox-sftp:input", "destination:", "worker-1")

	if _, err := postPathsFile(t, server, taskID, "localbox-sftp:input/list.txt"); err != nil {
		t.Fatalf("expected pinned worker to be accepted for an SFTP-enabled filesystem remote, got %v", err)
	}
}

// Every pinned worker must mount the local remote's points, or shards
// scheduled to it could not read the data.
func TestRemoteManifestSplitRejectsPinnedWorkerWithoutMount(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = &fakeAgentCommandExecutor{result: &agentv1.ManifestSplitResult{
		ManifestVersion: "v1", TotalLines: 1,
		Shards:       []*agentv1.ManifestShard{{Path: "localbox:.dataflux/task-1/v1/part-000001.txt", Lines: 1}},
		CommitMarker: "localbox:.dataflux/task-1/v1/_COMMITTED.json",
	}}
	registerSplitWorker(t, st, "worker-1", "region-a")
	createSplitRemote(t, st)
	taskID := createManifestTaskForSplit(t, server, "worker-1")

	if _, err := postPathsFile(t, server, taskID, "localbox:input/list.txt"); err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("expected 409 conflict for pinned worker without the remote mount, got %v", err)
	}
}

// The mount snapshot is an async probe result. A worker that has never been
// probed (no LocalMountCheckedAt) has an unknown mount state — it may well be
// mounted — so the split waits (503) until the next successful refresh
// instead of hard-rejecting with 409.
func TestRemoteManifestSplitWaitsWhenMountCheckNotCollected(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = &fakeAgentCommandExecutor{result: &agentv1.ManifestSplitResult{
		ManifestVersion: "v1", TotalLines: 1,
		Shards:       []*agentv1.ManifestShard{{Path: "localbox:.dataflux/task-1/v1/part-000001.txt", Lines: 1}},
		CommitMarker: "localbox:.dataflux/task-1/v1/_COMMITTED.json",
	}}
	registerSplitWorkerWithMountState(t, st, "worker-1", "region-a", mountStateUnchecked)
	createSplitRemote(t, st)
	taskID := createManifestTaskForSplit(t, server, "worker-1")

	if _, err := postPathsFile(t, server, taskID, "localbox:input/list.txt"); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("expected 503 for a worker without any mount check yet, got %v", err)
	}
}

// A failed probe (LocalMountCheckError) also leaves the mount state unknown:
// the old snapshot may still reflect reality, so it is 503 rather than 409.
func TestRemoteManifestSplitWaitsWhenMountCheckFailed(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = &fakeAgentCommandExecutor{result: &agentv1.ManifestSplitResult{
		ManifestVersion: "v1", TotalLines: 1,
		Shards:       []*agentv1.ManifestShard{{Path: "localbox:.dataflux/task-1/v1/part-000001.txt", Lines: 1}},
		CommitMarker: "localbox:.dataflux/task-1/v1/_COMMITTED.json",
	}}
	registerSplitWorkerWithMountState(t, st, "worker-1", "region-a", mountStateFailed, "/data/localbox")
	createSplitRemote(t, st)
	taskID := createManifestTaskForSplit(t, server, "worker-1")

	if _, err := postPathsFile(t, server, taskID, "localbox:input/list.txt"); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("expected 503 for a worker whose last mount check failed, got %v", err)
	}
}

// The destination side gets the same check: a pinned worker that cannot reach
// the local remote on the other end would only fail after the split, when the
// shard has already been dispatched.
func TestRemoteManifestSplitRejectsPinnedWorkerWithoutDestinationMount(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = &fakeAgentCommandExecutor{result: &agentv1.ManifestSplitResult{
		ManifestVersion: "v1", TotalLines: 1,
		Shards:       []*agentv1.ManifestShard{{Path: "localbox:.dataflux/task-1/v1/part-000001.txt", Lines: 1}},
		CommitMarker: "localbox:.dataflux/task-1/v1/_COMMITTED.json",
	}}
	registerSplitWorker(t, st, "worker-1", "region-a", "/data/localbox")
	createSplitRemote(t, st)
	createLocalRemote(t, st, "dstbox", "region-a", "/data/dstbox")
	taskID := createManifestTaskWithEndpoints(t, server, "localbox:input", "dstbox:out", "worker-1")

	if _, err := postPathsFile(t, server, taskID, "localbox:input/list.txt"); err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("expected 409 conflict for pinned worker without the destination mount, got %v", err)
	}
}

// A mount snapshot taken before the remote's latest update is stale: the
// remote may have changed its mount points since, so the split waits (503)
// for a fresh probe instead of trusting the old snapshot.
func TestRemoteManifestSplitWaitsWhenMountSnapshotStale(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = &fakeAgentCommandExecutor{result: &agentv1.ManifestSplitResult{
		ManifestVersion: "v1", TotalLines: 1,
		Shards:       []*agentv1.ManifestShard{{Path: "localbox:.dataflux/task-1/v1/part-000001.txt", Lines: 1}},
		CommitMarker: "localbox:.dataflux/task-1/v1/_COMMITTED.json",
	}}
	registerSplitWorker(t, st, "worker-1", "region-a", "/data/localbox")
	if err := st.CreateRemote(&model.Remote{
		ID: "localbox", Name: "localbox", Type: "local",
		Params:      map[string]string{"dm_region": "region-a", "root": "/data/localbox"},
		MountPoints: []string{"/data/localbox"},
		UpdatedAt:   time.Now().Add(time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	taskID := createManifestTaskForSplit(t, server, "worker-1")

	if _, err := postPathsFile(t, server, taskID, "localbox:input/list.txt"); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("expected 503 for a stale mount snapshot, got %v", err)
	}
}

// A stale snapshot must not exclude a worker from automatic split-worker
// selection either: the scheduler keeps unknown-state workers schedulable,
// and the API picker follows the same rule instead of failing the split.
func TestRemoteManifestSplitKeepsWorkerWithStaleMountSnapshot(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = &fakeAgentCommandExecutor{result: &agentv1.ManifestSplitResult{
		ManifestVersion: "v1", TotalLines: 1,
		Shards:       []*agentv1.ManifestShard{{Path: "localbox:.dataflux/task-1/v1/part-000001.txt", Lines: 1}},
		CommitMarker: "localbox:.dataflux/task-1/v1/_COMMITTED.json",
	}}
	// The worker's successful snapshot lacks the remote's mount point, but
	// the remote was updated after the snapshot: unconfirmed, not missing.
	registerSplitWorker(t, st, "worker-1", "region-a")
	if err := st.CreateRemote(&model.Remote{
		ID: "localbox", Name: "localbox", Type: "local",
		Params:      map[string]string{"dm_region": "region-a", "root": "/data/localbox"},
		MountPoints: []string{"/data/localbox"},
		UpdatedAt:   time.Now().Add(time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	createSplitSFTPRemote(t, st)
	taskID := createManifestTaskForSplit(t, server)

	if _, err := postPathsFile(t, server, taskID, "localbox:input/list.txt"); err != nil {
		t.Fatalf("expected the stale snapshot to keep the worker schedulable, got %v", err)
	}
}

// A snapshot beyond MountSnapshotMaxAge is expired even if it was successful
// and the remote never changed: a pinned split must not trust it, and waits
// (503) for the next probe instead.
func TestRemoteManifestSplitWaitsWhenMountSnapshotExpired(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = &fakeAgentCommandExecutor{result: &agentv1.ManifestSplitResult{
		ManifestVersion: "v1", TotalLines: 1,
		Shards:       []*agentv1.ManifestShard{{Path: "localbox:.dataflux/task-1/v1/part-000001.txt", Lines: 1}},
		CommitMarker: "localbox:.dataflux/task-1/v1/_COMMITTED.json",
	}}
	// A successful snapshot far beyond the max age: the mounts it reports
	// may have been removed since, so the split waits for a fresh probe.
	expiredAt := time.Now().UTC().Add(-2 * model.MountSnapshotMaxAge)
	worker := &model.Worker{
		ID: "worker-1", Region: "region-a",
		Status: model.WorkerStatusOnline, ConnectionState: "connected",
		SchedulingState: "enabled", HealthState: "healthy",
		LocalMountPoints:    []string{"/data/localbox"},
		LocalMountCheckedAt: &expiredAt,
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRemote(&model.Remote{
		ID: "localbox", Name: "localbox", Type: "local",
		// root 让相对路径 "input/list.txt" 解析到挂载点内。没有 root 时
		// ResolveTaskPath 会把它解析成 /input/list.txt，落在挂载点外，
		// 挂载点校验会先于本用例关注的快照过期逻辑拒绝请求。
		Params:      map[string]string{"dm_region": "region-a", "root": "/data/localbox"},
		MountPoints: []string{"/data/localbox"},
	}); err != nil {
		t.Fatal(err)
	}
	taskID := createManifestTaskForSplit(t, server, "worker-1")

	if _, err := postPathsFile(t, server, taskID, "localbox:input/list.txt"); err == nil || !strings.Contains(err.Error(), "expired") {
		t.Fatalf("expected 503 for an expired mount snapshot, got %v", err)
	}
}

// Mount snapshot states for registerSplitWorkerWithMountState. The default
// (what registerSplitWorker uses) is a successful check, so a missing mount
// point counts as a confirmed conflict; the other two leave the state unknown
// and make the split wait for the next probe.
const (
	mountStateChecked   = "checked"
	mountStateUnchecked = "unchecked"
	mountStateFailed    = "failed"
)

func registerSplitWorker(t *testing.T, st *store.Memory, id, region string, mounts ...string) {
	t.Helper()
	registerSplitWorkerWithMountState(t, st, id, region, mountStateChecked, mounts...)
}

func registerSplitWorkerWithMountState(t *testing.T, st *store.Memory, id, region, mountState string, mounts ...string) {
	t.Helper()
	worker := &model.Worker{
		ID: id, Region: region,
		Status: model.WorkerStatusOnline, ConnectionState: "connected",
		SchedulingState: "enabled", HealthState: "healthy",
		LocalMountPoints: mounts,
	}
	if mountState != mountStateUnchecked {
		now := time.Now().UTC()
		worker.LocalMountCheckedAt = &now
	}
	if mountState == mountStateFailed {
		worker.LocalMountCheckError = "mount probe failed"
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
}

func createSplitRemote(t *testing.T, st *store.Memory) {
	t.Helper()
	createLocalRemote(t, st, "localbox", "region-a", "/data/localbox")
	createSplitSFTPRemote(t, st)
}

func createSplitSFTPRemote(t *testing.T, st *store.Memory) {
	t.Helper()
	if err := st.CreateRemote(&model.Remote{
		ID: "localbox-sftp", Name: "localbox-sftp", Type: "local",
		Params: map[string]string{
			"dm_region":               "region-a",
			"host":                    "127.0.0.1",
			"user":                    "root",
			"root":                    "/data/localbox",
			model.SFTPEnabledParamKey: "true",
		},
		MountPoints: []string{"/data/localbox"},
	}); err != nil {
		t.Fatal(err)
	}
}

func createLocalRemote(t *testing.T, st *store.Memory, name, region string, mounts ...string) {
	t.Helper()
	params := map[string]string{"dm_region": region}
	if len(mounts) == 1 {
		params["root"] = mounts[0]
	}
	remote := &model.Remote{
		ID: name, Name: name, Type: "local",
		Params:      params,
		MountPoints: mounts,
	}
	if err := st.CreateRemote(remote); err != nil {
		t.Fatal(err)
	}
}

func createManifestTaskForSplit(t *testing.T, server *Server, pins ...string) string {
	t.Helper()
	return createManifestTaskWithEndpoints(t, server, "localbox:input", "destination:", pins...)
}

func createManifestTaskWithEndpoints(t *testing.T, server *Server, sideA, sideB string, pins ...string) string {
	t.Helper()
	payload := map[string]any{
		"name":           "manifest split task",
		"source_fs":      sideA,
		"destination_fs": sideB,
		"filter_type":    "file_list",
		"manifest_mode":  true,
		"pinned_workers": pins,
	}
	if len(pins) == 0 {
		delete(payload, "pinned_workers")
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/api/tasks/sync", bytes.NewReader(body))
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()
	server.Routes().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusCreated {
		t.Fatalf("create status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	var created model.Task
	if err := json.Unmarshal(recorder.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	return created.ID
}

func TestLocalManifestUploadWritesOnlyToUploadTempDir(t *testing.T) {
	systemTmp := t.TempDir()
	t.Setenv("TMPDIR", systemTmp)
	uploadDir := filepath.Join(t.TempDir(), "uploads")

	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	installUploadSplitAgent(t, server, st, "region-a")
	server.UploadTempDir = uploadDir
	createSplitRemote(t, st)
	taskID := createManifestTaskForSplit(t, server)

	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	_ = writer.WriteField("list_type", "file_list")
	part, err := writer.CreateFormFile("file", "paths.txt")
	if err != nil {
		t.Fatal(err)
	}
	// Larger than the old 32 MiB ParseMultipartForm memory threshold, so any
	// regression back to multipart spooling would write into systemTmp.
	line := strings.Repeat("x", 1023) + "\n"
	for i := 0; i < 33*1024; i++ {
		if _, err := io.WriteString(part, line); err != nil {
			t.Fatal(err)
		}
	}
	writer.Close()

	request := httptest.NewRequest(http.MethodPost, "/api/tasks/"+taskID+"/paths-file", &buf)
	request.SetPathValue("id", taskID)
	request.Header.Set("Content-Type", writer.FormDataContentType())
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()
	server.handleUploadPathsFile(recorder, request)
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	if entries, _ := os.ReadDir(systemTmp); len(entries) != 0 {
		t.Fatalf("upload spilled into system temp dir: %v", entries)
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		task, _ := st.GetTask(taskID)
		// The first reconciled shard promotes the task to running before the
		// import goroutine exits; wait for the goroutine (and its deferred temp
		// cleanup) to be gone before checking the upload directory.
		if task.Status != model.TaskStatusImporting && !server.hasManifestImport(taskID) {
			if task.ManifestLines != 33*1024 {
				t.Fatalf("status=%s lines=%d err=%q", task.Status, task.ManifestLines, task.LastError)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("manifest import did not finish")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if len(st.ListShardsByTask(taskID)) == 0 {
		t.Fatal("no shards created")
	}
	// With no archive store configured the copy has no reader left: the import
	// has finished and neither download nor retry is available, so it must not
	// be kept.
	entries, err := os.ReadDir(uploadDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("upload temp dir = %v, want empty", entries)
	}
}

func TestPathsFileRejectsMissingFileAndSource(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.UploadTempDir = t.TempDir()
	createSplitRemote(t, st)
	taskID := createManifestTaskForSplit(t, server)

	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	_ = writer.WriteField("list_type", "file_list")
	writer.Close()
	request := httptest.NewRequest(http.MethodPost, "/api/tasks/"+taskID+"/paths-file", &buf)
	request.SetPathValue("id", taskID)
	request.Header.Set("Content-Type", writer.FormDataContentType())
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()
	server.handleUploadPathsFile(recorder, request)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
}

func postPathsFile(t *testing.T, server *Server, taskID, sourceFS string) (string, error) {
	t.Helper()
	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	_ = writer.WriteField("source_fs", sourceFS)
	_ = writer.WriteField("list_type", "file_list")
	writer.Close()
	request := httptest.NewRequest(http.MethodPost, "/api/tasks/"+taskID+"/paths-file", &buf)
	request.SetPathValue("id", taskID)
	request.Header.Set("Content-Type", writer.FormDataContentType())
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()
	server.handleUploadPathsFile(recorder, request)
	if recorder.Code != http.StatusAccepted {
		return "", fmt.Errorf("paths-file status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	return recorder.Body.String(), nil
}

// splitWithWorker submits the paths-file request and returns the worker the
// server selected for the split (the 202 body's worker_id field).
func splitWithWorker(t *testing.T, server *Server, taskID, sourceFS string) string {
	t.Helper()
	body, err := postPathsFile(t, server, taskID, sourceFS)
	if err != nil {
		t.Fatal(err)
	}
	var resp struct {
		WorkerID string `json:"worker_id"`
	}
	if err := json.Unmarshal([]byte(body), &resp); err != nil {
		t.Fatalf("parse 202 body %q: %v", body, err)
	}
	return resp.WorkerID
}

func TestCreateListFirstTaskUsesFileManifestBarrier(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	request := httptest.NewRequest(http.MethodPost, "/api/tasks/sync", bytes.NewBufferString(`{
		"name":"list first",
		"source_fs":"source:",
		"destination_fs":"destination:",
		"filter_type":"dir_list",
		"filter_paths":["datasets/"],
		"list_first_copy":true
	}`))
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
	if !created.ManifestMode || !created.ListFirstCopy || created.ListFirstType != model.FilterDirList || created.FilterType != model.FilterFileList || created.Status != model.TaskStatusImporting {
		t.Fatalf("created list-first task = %+v", created)
	}
}

func TestCreateListFirstTaskUsesWorkerDirectoryWithoutArtifactRemote(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	request := httptest.NewRequest(http.MethodPost, "/api/tasks/sync", bytes.NewBufferString(`{
			"name":"worker directory artifact", "source_fs":"source:", "destination_fs":"destination:",
			"list_first_copy":true
	}`))
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()
	server.Routes().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusCreated {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
}

// TestLocalManifestUploadThroughRoutes sends the browser's multipart request
// through the full mux. Calling handleUploadPathsFile directly bypasses Huma,
// which once rejected multipart/form-data with "unknown content type" because
// the documented request-body schema made it consume and parse the body.
func TestLocalManifestUploadThroughRoutes(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	installUploadSplitAgent(t, server, st, "region-a")
	server.UploadTempDir = filepath.Join(t.TempDir(), "uploads")
	createSplitRemote(t, st)
	taskID := createManifestTaskForSplit(t, server)

	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	_ = writer.WriteField("list_type", "file_list")
	part, err := writer.CreateFormFile("file", "test.txt")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.WriteString(part, "_versions/1.manifest\n")
	writer.Close()

	request := httptest.NewRequest(http.MethodPost, "/api/tasks/"+taskID+"/paths-file", &buf)
	request.Header.Set("Content-Type", writer.FormDataContentType())
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()
	server.Routes().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		task, _ := st.GetTask(taskID)
		if task.Status != model.TaskStatusImporting {
			if task.ManifestLines != 1 {
				t.Fatalf("manifest lines=%d, want 1", task.ManifestLines)
			}
			if task.ManifestProducerWorkerID != "upload-split-worker-region-a" {
				t.Fatalf("manifest producer = %q, want the Split Worker ID", task.ManifestProducerWorkerID)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("import did not finish")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A manifest uploaded to this server is split locally and never touches a
// worker, so nothing else marks the import finished. It must still be
// committed: without that the task ends up running with manifest_state empty
// and manifest_produced_shards zero, and the detail page shows a half-finished
// import ("等待首个分片…" / "生成未提交") for a task that already completed.
func TestLocalManifestUploadCommitsManifestState(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	installUploadSplitAgent(t, server, st, "region-a")
	server.UploadTempDir = t.TempDir()
	createSplitRemote(t, st)
	taskID := createManifestTaskForSplit(t, server)

	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	_ = writer.WriteField("list_type", "file_list")
	part, err := writer.CreateFormFile("file", "file_manifest.txt")
	if err != nil {
		t.Fatal(err)
	}
	// Paths must sit under the task's source root (localbox -> /data/localbox),
	// otherwise the importer skips every line and commits nothing.
	if _, err := part.Write([]byte("/data/localbox/input/one.txt\n/data/localbox/input/two.txt\n")); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/api/tasks/"+taskID+"/paths-file", &buf)
	request.SetPathValue("id", taskID)
	request.Header.Set("Content-Type", writer.FormDataContentType())
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()
	server.handleUploadPathsFile(recorder, request)
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}

	// The import goroutine runs asynchronously; wait for the commit to land.
	deadline := time.Now().Add(5 * time.Second)
	var got *model.Task
	for time.Now().Before(deadline) {
		task, ok := st.GetTask(taskID)
		if ok && task.Status != model.TaskStatusImporting {
			got = task
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got == nil {
		if task, ok := st.GetTask(taskID); ok {
			t.Fatalf("task stuck in %q (manifest_state=%q produced=%d)", task.Status, task.ManifestState, task.ManifestProducedShards)
		}
		t.Fatal("task disappeared")
	}

	if got.ManifestState != model.ManifestStateCommitted {
		t.Errorf("manifest_state = %q, want %q", got.ManifestState, model.ManifestStateCommitted)
	}
	if got.ManifestProducedShards != got.ManifestShards || got.ManifestShards == 0 {
		t.Errorf("produced = %d, manifest_shards = %d, want equal and non-zero", got.ManifestProducedShards, got.ManifestShards)
	}
	if got.ManifestCommitMarker == "" {
		t.Error("manifest_commit_marker is empty after a local upload")
	}
	if got.ManifestLines != 2 {
		t.Errorf("manifest_lines = %d, want 2", got.ManifestLines)
	}
}

// A manifest task is created in 'importing' because it cannot run until a
// manifest arrives, so its first upload finds the task in that state. The
// import starter must only close a previous execution when an import was
// actually running, which the caller learns from the in-flight registry - not
// from the task status. Keying on the status recorded a canceled execution,
// milliseconds long, before the first import of every manifest task.
func TestBeginManifestImportOnlyClosesAReplacedImport(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	createSplitRemote(t, st)
	taskID := createManifestTaskForSplit(t, server)

	created, ok := st.GetTask(taskID)
	if !ok {
		t.Fatal("task not created")
	}
	if created.Status != model.TaskStatusImporting {
		t.Fatalf("task starts in %q, want importing: this fixture assumes the creation-time state", created.Status)
	}
	if server.hasManifestImport(taskID) {
		t.Fatal("a freshly created task must not register an in-flight import")
	}

	// First upload: nothing was running, so no cancellation may be recorded and
	// the task must stay importing.
	if _, err := server.beginManifestImport(created, server.hasManifestImport(taskID)); err != nil {
		t.Fatal(err)
	}
	if task, _ := st.GetTask(taskID); task.Status != model.TaskStatusImporting {
		t.Fatalf("first upload moved the task to %q, want importing", task.Status)
	}

	// Replacing a running import: the caller passes true and the previous
	// execution is closed as canceled before the new one starts.
	if _, err := server.beginManifestImport(created, true); err != nil {
		t.Fatal(err)
	}
	if task, _ := st.GetTask(taskID); task.Status != model.TaskStatusCanceled {
		t.Fatalf("replacement left status %q, want canceled before re-entering importing", task.Status)
	}
}
