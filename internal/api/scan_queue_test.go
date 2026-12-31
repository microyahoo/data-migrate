package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestScanTaskDoesNotRequeuePendingOrRunningTask(t *testing.T) {
	for _, test := range []struct {
		name       string
		status     model.TaskStatus
		wantStatus int
		wantBody   string
	}{
		{name: "pending is already queued", status: model.TaskStatusPending, wantStatus: http.StatusOK, wantBody: `"status":"pending"`},
		{name: "importing cannot be scanned", status: model.TaskStatusImporting, wantStatus: http.StatusConflict, wantBody: "manifest is still importing"},
		{name: "running is rejected before its first shard exists", status: model.TaskStatusRunning, wantStatus: http.StatusConflict, wantBody: "already running"},
		{name: "canceling cannot be requeued", status: model.TaskStatusCanceling, wantStatus: http.StatusConflict, wantBody: "cancellation is still in progress"},
	} {
		t.Run(test.name, func(t *testing.T) {
			st := store.NewMemory()
			updatedAt := time.Unix(100, 0).UTC()
			task := &model.Task{ID: "task-1", Owner: "alice", Status: test.status, UpdatedAt: updatedAt}
			if err := st.CreateTask(task); err != nil {
				t.Fatal(err)
			}
			server := NewServer(st, scheduler.New(st), nil, nil, nil)
			request := httptest.NewRequest(http.MethodPost, "/api/tasks/task-1/scan", nil)
			request.SetPathValue("id", task.ID)
			request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
			recorder := httptest.NewRecorder()

			server.Routes().ServeHTTP(recorder, request)

			if recorder.Code != test.wantStatus || !strings.Contains(recorder.Body.String(), test.wantBody) {
				t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
			}
			persisted, _ := st.GetTask(task.ID)
			if persisted.Status != test.status || !persisted.UpdatedAt.Equal(updatedAt) {
				t.Fatalf("duplicate scan mutated task: %+v", persisted)
			}
		})
	}
}

func TestScanTaskQueuesTerminalTaskOnce(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-1", Owner: "alice", Status: model.TaskStatusCompleted}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	request := httptest.NewRequest(http.MethodPost, "/api/tasks/task-1/scan", nil)
	request.SetPathValue("id", task.ID)
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()

	server.Routes().ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	persisted, _ := st.GetTask(task.ID)
	if persisted.Status != model.TaskStatusPending {
		t.Fatalf("terminal task status=%s, want pending", persisted.Status)
	}
}

// 清单模式重扫必须保留原分片：终态分片重置回 pending，任务进入 running，
// 而不是回到 pending 后走 doScan 把分片删掉。
func TestScanTaskResetsManifestShardsInsteadOfRescanning(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID:           "task-1",
		Owner:        "alice",
		Status:       model.TaskStatusCompleted,
		ManifestMode: true,
		BytesDone:    123,
		FilesDone:    4,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	shards := []*model.Shard{
		{ID: "s-ok", TaskID: task.ID, Status: model.ShardStatusSucceeded, BytesDone: 50, FilesDone: 2, TotalFiles: 5},
		{ID: "s-fail", TaskID: task.ID, Status: model.ShardStatusFailed, BytesDone: 30, FilesDone: 1, LastError: "boom"},
		{ID: "s-cancel", TaskID: task.ID, Status: model.ShardStatusCanceled},
		{ID: "s-interrupt", TaskID: task.ID, Status: model.ShardStatusInterrupted},
	}
	for _, shard := range shards {
		if err := st.CreateShard(shard); err != nil {
			t.Fatal(err)
		}
	}

	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	request := httptest.NewRequest(http.MethodPost, "/api/tasks/task-1/scan", nil)
	request.SetPathValue("id", task.ID)
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()

	server.Routes().ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	if !strings.Contains(recorder.Body.String(), `"status":"running"`) {
		t.Fatalf("body=%s want running response", recorder.Body.String())
	}

	persisted, _ := st.GetTask(task.ID)
	if persisted.Status != model.TaskStatusRunning {
		t.Fatalf("task status=%s, want running", persisted.Status)
	}
	if persisted.BytesDone != 0 || persisted.FilesDone != 0 {
		t.Fatalf("task transfer totals not reset: bytes=%d files=%d", persisted.BytesDone, persisted.FilesDone)
	}

	got := st.ListShardsByTask(task.ID)
	if len(got) != len(shards) {
		t.Fatalf("shard count=%d, want %d (manifest shards must not be deleted)", len(got), len(shards))
	}
	byID := make(map[string]*model.Shard, len(got))
	for _, shard := range got {
		byID[shard.ID] = shard
	}
	for _, want := range []struct {
		id         string
		totalFiles int64
	}{
		// prev/current counters reset to 0 (accumulation is deprecated), but
		// TotalFiles is preserved so the UI denominator survives the rescan.
		{id: "s-ok", totalFiles: 5},
		{id: "s-fail", totalFiles: 0},
	} {
		shard := byID[want.id]
		if shard.Status != model.ShardStatusPending {
			t.Fatalf("shard %s status=%s, want pending", want.id, shard.Status)
		}
		if shard.BytesDonePrev != 0 || shard.FilesDonePrev != 0 {
			t.Fatalf("shard %s prev totals not reset: %d/%d", want.id, shard.BytesDonePrev, shard.FilesDonePrev)
		}
		if shard.BytesDone != 0 || shard.FilesDone != 0 {
			t.Fatalf("shard %s current totals not reset: bytes=%d files=%d", want.id, shard.BytesDone, shard.FilesDone)
		}
		if shard.TotalFiles != want.totalFiles {
			t.Fatalf("shard %s total_files=%d, want %d (denominator must survive rescan)", want.id, shard.TotalFiles, want.totalFiles)
		}
		if shard.LastError != "" {
			t.Fatalf("shard %s last_error not cleared: %q", want.id, shard.LastError)
		}
	}
	for _, id := range []string{"s-cancel", "s-interrupt"} {
		if byID[id].Status != model.ShardStatusPending {
			t.Fatalf("shard %s status=%s, want pending", id, byID[id].Status)
		}
	}
}

// 非清单模式仍保持原有语义：重扫把任务放回 pending，由 dispatcher 重新分片。
func TestScanTaskQueuesNonManifestTerminalTask(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-1", Owner: "alice", Status: model.TaskStatusFailed}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(&model.Shard{ID: "s1", TaskID: task.ID, Status: model.ShardStatusFailed}); err != nil {
		t.Fatal(err)
	}

	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	request := httptest.NewRequest(http.MethodPost, "/api/tasks/task-1/scan", nil)
	request.SetPathValue("id", task.ID)
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()

	server.Routes().ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	persisted, _ := st.GetTask(task.ID)
	if persisted.Status != model.TaskStatusPending {
		t.Fatalf("task status=%s, want pending", persisted.Status)
	}
	if len(st.ListShardsByTask(task.ID)) != 1 {
		t.Fatalf("non-manifest rescan should leave existing shards until doScan deletes them")
	}
}

// A list-first task whose source listing failed has no shards to reset. Its
// rescan must run the source listing again from the original selection instead
// of restarting a running task with zero shards and leaving it stuck in
// "scanning" forever.
func TestScanTaskRelistsFailedListFirstTaskWithoutShards(t *testing.T) {
	st := store.NewMemory()
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	registerSplitWorker(t, st, "worker-1", "region-a", "/data/localbox")
	createLocalRemote(t, st, "localbox", "region-a", "/data/localbox")
	commands := &scanAgentCommands{}
	task := &model.Task{
		ID: "task-lf-rescan", Owner: "alice", Name: "lf", TaskType: model.TaskTypeSync,
		Status:        model.TaskStatusFailed,
		SourceFS:      "localbox:/data/localbox/src",
		DestinationFS: "localbox:/data/localbox/dst",
		ListFirstCopy: true, ListFirstType: model.FilterDirList,
		FilterType: model.FilterFileList, ManifestMode: true,
		ManifestSource: "localbox:/data/localbox/list.txt",
		ManifestState:  model.ManifestStateFailed,
		CreatedAt:      time.Now(), UpdatedAt: time.Now(),
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	commands.manifest = oneShardManifest(task.ID)
	srv.AgentCommands = commands
	ctx := auth.WithUser(context.Background(), &auth.User{Username: "alice"})

	if _, err := srv.humaScanTask(ctx, &scanTaskInput{ID: task.ID}); err != nil {
		t.Fatalf("scan: %v", err)
	}
	waitFor(t, func() bool {
		build, _ := commands.lastBuild()
		return build != nil
	})
	waitScanManifest(t, srv, task.ID)

	build, _ := commands.lastBuild()
	if build == nil {
		t.Fatal("rescan did not re-run the source listing")
	}
	if build.GetSelectionPath() != "/data/localbox/list.txt" {
		t.Fatalf("selection path = %q, want the task's original selection manifest", build.GetSelectionPath())
	}
	if shards := st.ListShardsByTask(task.ID); len(shards) == 0 {
		t.Fatal("rescan produced no shards")
	}
	stored, _ := st.GetTask(task.ID)
	if stored.Status != model.TaskStatusRunning {
		t.Fatalf("status = %s, want running once the re-listed manifest commits", stored.Status)
	}
}

// A canceled task is a terminal status too: rescanning a canceled zero-shard
// list-first task must still re-list its source instead of being rejected as
// "being stopped".
func TestScanTaskRelistsCanceledListFirstTaskWithoutShards(t *testing.T) {
	st := store.NewMemory()
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	registerSplitWorker(t, st, "worker-1", "region-a", "/data/localbox")
	createLocalRemote(t, st, "localbox", "region-a", "/data/localbox")
	commands := &scanAgentCommands{}
	task := &model.Task{
		ID: "task-lf-canceled-rescan", Owner: "alice", Name: "lf", TaskType: model.TaskTypeSync,
		Status:        model.TaskStatusCanceled,
		SourceFS:      "localbox:/data/localbox/src",
		DestinationFS: "localbox:/data/localbox/dst",
		ListFirstCopy: true, ListFirstType: model.FilterDirList,
		FilterType: model.FilterFileList, ManifestMode: true,
		ManifestSource: "localbox:/data/localbox/list.txt",
		ManifestState:  model.ManifestStateCanceled,
		CreatedAt:      time.Now(), UpdatedAt: time.Now(),
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	commands.manifest = oneShardManifest(task.ID)
	srv.AgentCommands = commands
	ctx := auth.WithUser(context.Background(), &auth.User{Username: "alice"})

	if _, err := srv.humaScanTask(ctx, &scanTaskInput{ID: task.ID}); err != nil {
		t.Fatalf("rescan canceled task: %v", err)
	}
	waitFor(t, func() bool {
		build, _ := commands.lastBuild()
		return build != nil
	})
	waitScanManifest(t, srv, task.ID)
	if shards := st.ListShardsByTask(task.ID); len(shards) == 0 {
		t.Fatal("rescan of canceled task produced no shards")
	}
	stored, _ := st.GetTask(task.ID)
	if stored.Status != model.TaskStatusRunning {
		t.Fatalf("status = %s, want running after re-listing", stored.Status)
	}
}

// A whole-source list-first task stores "source listing" as its manifest
// source; rescanning it must pass an empty selection source so the Agent lists
// the entire source again.
func TestScanTaskRelistsFailedListFirstWholeSource(t *testing.T) {
	st := store.NewMemory()
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	registerSplitWorker(t, st, "worker-1", "region-a", "/data/localbox")
	createLocalRemote(t, st, "localbox", "region-a", "/data/localbox")
	commands := &scanAgentCommands{}
	task := &model.Task{
		ID: "task-lf-all-rescan", Owner: "alice", Name: "lf-all", TaskType: model.TaskTypeSync,
		Status:         model.TaskStatusFailed,
		SourceFS:       "localbox:/data/localbox/src",
		DestinationFS:  "localbox:/data/localbox/dst",
		ListFirstCopy:  true,
		ListFirstType:  model.FilterAll,
		FilterType:     model.FilterFileList,
		ManifestMode:   true,
		ManifestSource: listFirstSourceListing,
		ManifestState:  model.ManifestStateFailed,
		CreatedAt:      time.Now(), UpdatedAt: time.Now(),
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	commands.manifest = oneShardManifest(task.ID)
	srv.AgentCommands = commands
	ctx := auth.WithUser(context.Background(), &auth.User{Username: "alice"})

	if _, err := srv.humaScanTask(ctx, &scanTaskInput{ID: task.ID}); err != nil {
		t.Fatalf("scan: %v", err)
	}
	waitFor(t, func() bool {
		build, _ := commands.lastBuild()
		return build != nil
	})
	waitScanManifest(t, srv, task.ID)

	build, _ := commands.lastBuild()
	if build == nil {
		t.Fatal("rescan did not re-run the source listing")
	}
	if build.GetListType() != string(model.FilterAll) {
		t.Fatalf("list type = %q, want all", build.GetListType())
	}
	if build.GetSelectionPath() != "" || len(build.GetSelectionPaths()) != 0 {
		t.Fatalf("whole-source rescan must not pass a selection, got path=%q paths=%v",
			build.GetSelectionPath(), build.GetSelectionPaths())
	}
	stored, _ := st.GetTask(task.ID)
	if stored.Status != model.TaskStatusRunning {
		t.Fatalf("status = %s, want running once the re-listed manifest commits", stored.Status)
	}
}

// The rescan transition clears the previous attempt's manifest progress before
// the background listing takes over, so readers never see importing paired
// with stale lines/shards from the failed attempt.
func TestScanTaskClearsStaleManifestFieldsOnListFirstRescan(t *testing.T) {
	st := store.NewMemory()
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	task := &model.Task{
		ID: "task-lf-clear", Owner: "alice", Name: "lf-clear", TaskType: model.TaskTypeSync,
		Status:   model.TaskStatusFailed,
		SourceFS: "localbox:/data/localbox/src", DestinationFS: "localbox:/data/localbox/dst",
		ListFirstCopy: true, ListFirstType: model.FilterAll,
		FilterType: model.FilterFileList, ManifestMode: true,
		ManifestSource: listFirstSourceListing, ManifestState: model.ManifestStateFailed,
		ManifestVersion: "manifest-old", ManifestLines: 99, ManifestShards: 3,
		ManifestProducedShards: 3, ManifestProducerWorkerID: "old-worker",
		ManifestCommitMarker: "/old/_COMMITTED.json",
		CreatedAt:            time.Now(), UpdatedAt: time.Now(),
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	ctx := auth.WithUser(context.Background(), &auth.User{Username: "alice"})

	if _, err := srv.humaScanTask(ctx, &scanTaskInput{ID: task.ID}); err != nil {
		t.Fatalf("scan: %v", err)
	}
	waitFor(t, func() bool {
		stored, _ := st.GetTask(task.ID)
		return stored != nil && stored.Status == model.TaskStatusFailed && stored.LastError != ""
	})
	stored, _ := st.GetTask(task.ID)
	if stored.ManifestVersion != "" || stored.ManifestLines != 0 || stored.ManifestShards != 0 ||
		stored.ManifestProducedShards != 0 || stored.ManifestProducerWorkerID != "" || stored.ManifestCommitMarker != "" {
		t.Fatalf("stale manifest fields survived the rescan transition: %+v", stored)
	}
}

// A user-manifest task whose import failed has no shards to run. Rescanning
// it must fail loudly rather than restarting it into a zero-shard running
// state that the UI labels "scanning".
func TestScanTaskRejectsReusableManifestWithoutShards(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-manifest-empty", Owner: "alice",
		Status: model.TaskStatusFailed, ManifestMode: true,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	request := httptest.NewRequest(http.MethodPost, "/api/tasks/task-manifest-empty/scan", nil)
	request.SetPathValue("id", task.ID)
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()

	srv.Routes().ServeHTTP(recorder, request)

	if recorder.Code != http.StatusConflict {
		t.Fatalf("status=%d body=%s, want 409", recorder.Code, recorder.Body.String())
	}
	persisted, _ := st.GetTask(task.ID)
	if persisted.Status != model.TaskStatusFailed {
		t.Fatalf("task status=%s, want failed", persisted.Status)
	}
}

// blockSecondUpdateStore lets a test observe the task state published by the
// HTTP handler before the background listing goroutine writes its own update.
type blockSecondUpdateStore struct {
	store.Store
	updates atomic.Int32
	release chan struct{}
}

func (b *blockSecondUpdateStore) UpdateTask(task *model.Task) error {
	if b.updates.Add(1) == 2 {
		<-b.release
	}
	return b.Store.UpdateTask(task)
}

func (b *blockSecondUpdateStore) UpdateTaskIfManifestVersion(task *model.Task, expectedVersion string) (bool, error) {
	if b.updates.Add(1) == 2 {
		<-b.release
	}
	return b.Store.UpdateTaskIfManifestVersion(task, expectedVersion)
}

func (b *blockSecondUpdateStore) UpdateTaskForManifestImport(task *model.Task, replaced bool) (int64, bool, error) {
	if b.updates.Add(1) == 2 {
		<-b.release
	}
	return b.Store.UpdateTaskForManifestImport(task, replaced)
}

// The rescan handler must publish the listing state and register the in-process
// import before returning, so a crash after the response leaves the orphan
// sweep a clear importing+listing task to fail instead of a permanently
// "awaiting upload" task.
func TestScanTaskPublishesListingBeforeBackground(t *testing.T) {
	base := store.NewMemory()
	registerSplitWorker(t, base, "worker-1", "region-a", "/data/localbox")
	createLocalRemote(t, base, "localbox", "region-a", "/data/localbox")
	st := &blockSecondUpdateStore{Store: base, release: make(chan struct{})}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	commands := &scanAgentCommands{}
	task := &model.Task{
		ID: "task-lf-listing", Owner: "alice", Name: "lf-listing", TaskType: model.TaskTypeSync,
		Status:          model.TaskStatusFailed,
		SourceFS:        "localbox:/data/localbox/src",
		DestinationFS:   "localbox:/data/localbox/dst",
		ListFirstCopy:   true,
		ListFirstType:   model.FilterAll,
		FilterType:      model.FilterFileList,
		ManifestMode:    true,
		ManifestSource:  listFirstSourceListing,
		ManifestState:   model.ManifestStateFailed,
		ManifestVersion: "manifest-old", ManifestLines: 9, ManifestShards: 2,
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := base.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	commands.manifest = oneShardManifest(task.ID)
	srv.AgentCommands = commands
	ctx := auth.WithUser(context.Background(), &auth.User{Username: "alice"})

	if _, err := srv.humaScanTask(ctx, &scanTaskInput{ID: task.ID}); err != nil {
		t.Fatalf("scan: %v", err)
	}
	stored, _ := base.GetTask(task.ID)
	if stored.Status != model.TaskStatusImporting || stored.ManifestState != model.ManifestStateListing {
		t.Fatalf("after rescan handler: status=%s manifest_state=%q, want importing+listing", stored.Status, stored.ManifestState)
	}
	if !srv.hasManifestImport(task.ID) {
		t.Fatal("rescan handler must register the manifest import before returning")
	}
	srv.sweepOrphanedManifestImports(context.Background())
	stored, _ = base.GetTask(task.ID)
	if stored.Status == model.TaskStatusFailed {
		t.Fatalf("active rescan was failed by the orphan sweep: %s", stored.LastError)
	}

	close(st.release)
	waitFor(t, func() bool {
		build, _ := commands.lastBuild()
		return build != nil
	})
	waitScanManifest(t, srv, task.ID)
	stored, _ = base.GetTask(task.ID)
	if stored.Status != model.TaskStatusRunning {
		t.Fatalf("status = %s, want running once the re-listed manifest commits", stored.Status)
	}
}
