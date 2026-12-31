package api

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// blockListingStore delegates to the Memory store and then parks the first
// write that persists manifest_state=listing. That is exactly the window the
// orphan sweep runs in: the task already looks like a listing, but
// startDiffPrecheck has not selected its workers yet.
type blockListingStore struct {
	*store.Memory
	once             sync.Once
	listingPersisted chan struct{}
	release          chan struct{}
}

func (b *blockListingStore) UpdateTask(task *model.Task) error {
	if err := b.Memory.UpdateTask(task); err != nil {
		return err
	}
	if task.ManifestState == model.ManifestStateListing {
		b.once.Do(func() {
			close(b.listingPersisted)
			<-b.release
		})
	}
	return nil
}

func (b *blockListingStore) UpdateTaskIfManifestVersion(task *model.Task, expectedVersion string) (bool, error) {
	written, err := b.Memory.UpdateTaskIfManifestVersion(task, expectedVersion)
	if err != nil {
		return false, err
	}
	if written && task.ManifestState == model.ManifestStateListing {
		b.once.Do(func() {
			close(b.listingPersisted)
			<-b.release
		})
	}
	return written, nil
}

// A live diff-precheck must register its in-process producer before it
// persists the listing state; otherwise the 3s orphan sweep sees
// importing+listing with no producer and fails a task that is still running.
func TestDiffPrecheckRegistersBeforePersistingListing(t *testing.T) {
	memory := store.NewMemory()
	blocking := &blockListingStore{
		Memory:           memory,
		listingPersisted: make(chan struct{}),
		release:          make(chan struct{}),
	}
	srv := NewServer(blocking, scheduler.New(blocking), nil, nil, nil)
	task := &model.Task{
		ID: "task-dp-live", Owner: "alice", Status: model.TaskStatusImporting,
		ManifestMode: true, DiffPrecheck: true, ManifestSource: "difference precheck",
		ManifestVersion: "v1", TaskType: model.TaskTypeSync,
		SourceFS: "srcs3:bucket/src", DestinationFS: "dsts3:bucket/dst",
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := memory.CreateTask(task); err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.startDiffPrecheck(context.Background(), task)
	}()

	select {
	case <-blocking.listingPersisted:
	case <-time.After(2 * time.Second):
		t.Fatal("diff precheck never persisted the listing state")
	}

	srv.sweepOrphanedManifestImports(context.Background())

	stored, ok := memory.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found")
	}
	if stored.Status == model.TaskStatusFailed {
		t.Fatalf("live diff precheck was failed by the sweep: %q", stored.LastError)
	}

	// Let the producer exit: cancel its context (if registered) and release
	// the blocked write.
	if value, ok := srv.manifestImports.Load(task.ID); ok {
		if entry, ok := value.(*manifestImportEntry); ok {
			entry.cancel()
		}
	}
	close(blocking.release)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("startDiffPrecheck did not return")
	}
}

// blockFirstGetTaskStore parks the background diff-precheck goroutine at its
// first GetTask call, after the HTTP handler has returned and before the old
// implementation could publish the listing state.
type blockFirstGetTaskStore struct {
	store.Store
	once    sync.Once
	release chan struct{}
}

func (b *blockFirstGetTaskStore) GetTask(id string) (*model.Task, bool) {
	b.once.Do(func() { <-b.release })
	return b.Store.GetTask(id)
}

// Creating a whole-source diff-precheck task must publish importing+listing and
// register its in-process import before the create call returns, so a crash
// before the background goroutine starts leaves a recoverable orphan instead
// of an importing task the sweep skips as "awaiting upload".
func TestCreateDiffPrecheckPublishesListingBeforeBackground(t *testing.T) {
	base := store.NewMemory()
	registerSplitWorker(t, base, "worker-1", "region-a", "/data/localbox")
	createLocalRemote(t, base, "localbox", "region-a", "/data/localbox")
	st := &blockFirstGetTaskStore{Store: base, release: make(chan struct{})}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)

	task, aerr := srv.buildAndCreateTask(context.Background(), &auth.User{Username: "admin", IsAdmin: true}, createTaskRequest{
		Name:           "diff-precheck-reserved",
		TaskType:       string(model.TaskTypeSync),
		SourceFS:       "localbox:/data/localbox/src",
		DestinationFS:  "localbox:/data/localbox/dst",
		ConflictPolicy: string(model.ConflictSkip),
		FilterType:     string(model.FilterAll),
		DiffPrecheck:   true,
	})
	if aerr != nil {
		t.Fatalf("create diff precheck task: %v", aerr)
	}
	stored, ok := base.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found")
	}
	if stored.Status != model.TaskStatusImporting || stored.ManifestState != model.ManifestStateListing {
		t.Fatalf("after create: status=%s manifest_state=%q, want importing+listing", stored.Status, stored.ManifestState)
	}
	if stored.ManifestSource != manifestSourceDiffPrecheck {
		t.Fatalf("manifest_source = %q, want %q", stored.ManifestSource, manifestSourceDiffPrecheck)
	}
	if !srv.hasManifestImport(task.ID) {
		t.Fatal("create must register the diff precheck import before returning")
	}
	srv.sweepOrphanedManifestImports(context.Background())
	stored, _ = base.GetTask(task.ID)
	if stored.Status == model.TaskStatusFailed {
		t.Fatalf("active diff precheck was failed by the orphan sweep: %s", stored.LastError)
	}

	stopped := make(chan struct{})
	go func() {
		srv.cancelAndWaitManifestImport(task.ID)
		close(stopped)
	}()
	close(st.release)
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("diff precheck did not stop after cancellation")
	}
}

// A diff precheck with a user selection manifest must also be failed as an
// interrupted diff precheck after a restart, not restarted as an ordinary
// remote manifest split (which would skip the destination diff).
func TestSweepFailsDiffPrecheckOrphanWithSelectionSource(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-dp-selection-orphan", Owner: "alice",
		Status: model.TaskStatusImporting, ManifestMode: true, DiffPrecheck: true,
		ManifestSource: "localbox:/data/localbox/list.txt", ManifestState: model.ManifestStateListing,
		ManifestVersion: "manifest-1", CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)

	srv.sweepOrphanedManifestImports(context.Background())

	stored, _ := st.GetTask(task.ID)
	if stored.Status != model.TaskStatusFailed || !strings.Contains(stored.LastError, "diff precheck") {
		t.Fatalf("orphaned diff precheck = status %s last_error %q, want failed with diff precheck reason", stored.Status, stored.LastError)
	}
}

// Rescanning a failed zero-shard diff precheck must queue the precheck again
// instead of returning "re-import the manifest" (whole-source diff precheck has
// no manifest to re-import).
func TestScanTaskQueuesFailedZeroShardDiffPrecheck(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-dp-rescan", Owner: "alice", Name: "dp", TaskType: model.TaskTypeSync,
		Status: model.TaskStatusFailed, ManifestMode: true, DiffPrecheck: true,
		ManifestSource: manifestSourceDiffPrecheck, ManifestState: model.ManifestStateFailed,
		FilterType: model.FilterFileList, ListFirstType: model.FilterAll,
		SourceFS: "localbox:/data/localbox/src", DestinationFS: "localbox:/data/localbox/dst",
		ManifestVersion: "manifest-old", ManifestFileName: "old.txt", ManifestLines: 99,
		ManifestShards: 3, ManifestProducedShards: 3, ManifestCommitMarker: "/old/_COMMITTED.json",
		ManifestProducerWorkerID: "old-worker", DiffPrecheckTaskID: "diff-old",
		DiffPrecheckMissingPath: "old-missing.txt", DiffPrecheckMissingLines: 7,
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	ctx := auth.WithUser(context.Background(), &auth.User{Username: "alice"})

	if _, err := srv.humaScanTask(ctx, &scanTaskInput{ID: task.ID}); err != nil {
		t.Fatalf("scan: %v", err)
	}
	waitFor(t, func() bool {
		stored, _ := st.GetTask(task.ID)
		return stored != nil && stored.Status == model.TaskStatusFailed && stored.LastError != ""
	})
	stored, _ := st.GetTask(task.ID)
	if !strings.Contains(stored.LastError, "diff source Worker") {
		t.Fatalf("rescan error = %q, want the re-queued diff precheck to run and fail worker selection", stored.LastError)
	}
	if stored.ManifestVersion != "" || stored.ManifestFileName != "" || stored.ManifestLines != 0 ||
		stored.ManifestShards != 0 || stored.ManifestProducedShards != 0 || stored.ManifestCommitMarker != "" ||
		stored.ManifestProducerWorkerID != "" || stored.DiffPrecheckTaskID != "" ||
		stored.DiffPrecheckMissingPath != "" || stored.DiffPrecheckMissingLines != 0 {
		t.Fatalf("stale manifest/diff fields survived the diff precheck rescan: %+v", stored)
	}
}

func TestDiffPrecheckEmptyCompletionDoesNotOverwriteCancelingTask(t *testing.T) {
	st := store.NewMemory()
	now := time.Now().UTC()
	task := &model.Task{
		ID: "task-dp-empty-cancel", Owner: "alice", Name: "dp", TaskType: model.TaskTypeSync,
		Status: model.TaskStatusCanceling, ManifestMode: true, DiffPrecheck: true,
		ManifestSource: manifestSourceDiffPrecheck, ManifestState: model.ManifestStateListing,
		ManifestVersion: "manifest-1", CreatedAt: now, UpdatedAt: now,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	snapshot := *task
	snapshot.Status = model.TaskStatusImporting

	srv.completeEmptyDiffPrecheck(context.Background(), &snapshot, nil)

	stored, _ := st.GetTask(task.ID)
	if stored.Status != model.TaskStatusCanceling {
		t.Fatalf("empty diff completion overwrote canceling status with %s", stored.Status)
	}
}

type failManifestQueueStore struct {
	store.Store
}

func (b *failManifestQueueStore) UpdateTaskForManifestImport(*model.Task, bool) (int64, bool, error) {
	return 0, false, errors.New("injected queue failure")
}

func TestCreateTaskRemovesRowWhenManifestQueueFails(t *testing.T) {
	base := store.NewMemory()
	registerSplitWorker(t, base, "worker-1", "region-a", "/data/localbox")
	createLocalRemote(t, base, "localbox", "region-a", "/data/localbox")
	st := &failManifestQueueStore{Store: base}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)

	_, aerr := srv.buildAndCreateTask(context.Background(), &auth.User{Username: "admin", IsAdmin: true}, createTaskRequest{
		Name:          "failed-list-first-create",
		TaskType:      string(model.TaskTypeSync),
		SourceFS:      "localbox:/data/localbox/src",
		DestinationFS: "localbox:/data/localbox/dst",
		FilterType:    string(model.FilterAll),
		ListFirstCopy: true,
	})
	if aerr == nil {
		t.Fatal("create should fail when queueing the manifest producer fails")
	}
	if tasks := base.ListTasks(); len(tasks) != 0 {
		t.Fatalf("failed create left %d task(s): %+v", len(tasks), tasks)
	}
}

func TestScanTaskRestoresDiffPrecheckSelectionSource(t *testing.T) {
	st := store.NewMemory()
	now := time.Now().UTC()
	if err := st.CreateDiffManifestTask(&model.DiffManifestTask{
		ID: "diff-old", ParentTaskID: "task-dp-restore", Owner: "alice",
		ManifestFS: "localbox:/data/localbox/list.txt",
		Status:     model.DiffManifestCompleted, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	task := &model.Task{
		ID: "task-dp-restore", Owner: "alice", Name: "dp", TaskType: model.TaskTypeSync,
		Status: model.TaskStatusFailed, ManifestMode: true, DiffPrecheck: true,
		ManifestSource:  "localbox:/data/localbox/insight-tasks/diff-old/output.txt",
		ManifestState:   model.ManifestStateFailed,
		ManifestVersion: "manifest-old", DiffPrecheckTaskID: "diff-old",
		FilterType: model.FilterFileList, ListFirstType: model.FilterDirList,
		SourceFS: "localbox:/data/localbox/src", DestinationFS: "localbox:/data/localbox/dst",
		CreatedAt: now, UpdatedAt: now,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	ctx := auth.WithUser(context.Background(), &auth.User{Username: "alice"})

	if _, err := srv.humaScanTask(ctx, &scanTaskInput{ID: task.ID}); err != nil {
		t.Fatalf("scan: %v", err)
	}
	waitFor(t, func() bool {
		stored, _ := st.GetTask(task.ID)
		return stored != nil && stored.Status == model.TaskStatusFailed && stored.LastError != ""
	})
	stored, _ := st.GetTask(task.ID)
	if stored.ManifestSource != "localbox:/data/localbox/list.txt" {
		t.Fatalf("manifest source = %q, want restored selection manifest", stored.ManifestSource)
	}
	if stored.DiffPrecheckTaskID != "" {
		t.Fatalf("diff_precheck_task_id = %q, want cleared for the new attempt", stored.DiffPrecheckTaskID)
	}
}

type failCompleteTaskStore struct {
	*store.Memory
}

func (b *failCompleteTaskStore) UpdateTaskIfManifestVersion(*model.Task, string) (bool, error) {
	return false, errors.New("injected completion failure")
}

func TestCompleteEmptyDiffPrecheckSkipsStaleOwnerFailure(t *testing.T) {
	memory := store.NewMemory()
	now := time.Now().UTC()
	task := &model.Task{
		ID: "task-dp-empty-owned", Owner: "alice", Name: "dp", TaskType: model.TaskTypeSync,
		Status: model.TaskStatusImporting, ManifestMode: true, DiffPrecheck: true,
		ManifestSource: manifestSourceDiffPrecheck, ManifestState: model.ManifestStateListing,
		ManifestVersion: "manifest-1", CreatedAt: now, UpdatedAt: now,
	}
	if err := memory.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(&failCompleteTaskStore{Memory: memory}, scheduler.New(memory), nil, nil, nil)
	snapshot := *task
	srv.completeEmptyDiffPrecheck(context.Background(), &snapshot, &manifestImportEntry{})

	stored, _ := memory.GetTask(task.ID)
	if stored.Status != model.TaskStatusImporting {
		t.Fatalf("stale owner failure marked task %s (%q), want importing", stored.Status, stored.LastError)
	}
}
