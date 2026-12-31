package api

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// A live list-first producer must never be failed by the dispatcher's
// "Server restarted" recovery sweep. That sweep fires on every 3s tick, not
// only after a restart, so it must not treat an in-flight producer as orphaned.
func TestListFirstProducerIsNotFailedByDispatcherSweep(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	registerSplitWorker(t, st, "worker-1", "region-a", "/data/localbox")
	createLocalRemote(t, st, "localbox", "region-a", "/data/localbox")

	task := &model.Task{
		ID: "task-lf", Name: "lf", Owner: "alice",
		SourceFS: "localbox:/data/localbox/src", DestinationFS: "localbox:/data/localbox/dst",
		ListFirstCopy: true, ListFirstType: model.FilterDirList,
		FilterType: model.FilterFileList, ManifestMode: true,
		Status: model.TaskStatusImporting, CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}

	// The Agent answers only after the sweep has had a chance to observe the
	// task. Block until released so the race window is deterministic.
	release := make(chan struct{})
	server.AgentCommands = &blockingAgentCommands{release: release, result: &agentv1.ListManifestResult{
		TotalLines: 2, ShardCount: 1,
		Shards:       []*agentv1.ManifestShard{{Path: "/data/localbox/wd/part-000001.txt", Lines: 2}},
		CommitMarker: "/data/localbox/wd/_COMMITTED.json",
	}}

	done := make(chan struct{})
	go func() {
		defer close(done)
		server.startListFirstManifest(context.Background(), task, "localbox:/data/localbox/list.txt")
	}()

	// Run the same sweep the dispatcher runs every tick while the producer is live.
	waitFor(t, func() bool { _, ok := server.manifestImports.Load(task.ID); return ok })
	server.sweepOrphanedManifestImports(context.Background())
	close(release)
	<-done
	// One more sweep after the producer finished.
	server.sweepOrphanedManifestImports(context.Background())

	got, _ := st.GetTask(task.ID)
	if got.Status == model.TaskStatusFailed || strings.Contains(got.LastError, "Server restarted") {
		t.Fatalf("live producer was failed by the sweep: status=%s err=%q", got.Status, got.LastError)
	}
	if got.Status != model.TaskStatusRunning {
		t.Fatalf("status = %s, want running", got.Status)
	}
}

type blockingAgentCommands struct {
	fakeAgentCommandExecutor
	release chan struct{}
	result  any
	once    sync.Once
}

func (b *blockingAgentCommands) Execute(ctx context.Context, workerID, scope, commandType string, command *agentv1.Command) (store.AgentCommandOutcome, error) {
	<-b.release
	b.once.Do(func() { b.fakeAgentCommandExecutor.result = b.result })
	return b.fakeAgentCommandExecutor.Execute(ctx, workerID, scope, commandType, command)
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met")
		}
		time.Sleep(time.Millisecond)
	}
}

// A list-first task created with manifest_mode=true waits in importing for its
// remote manifest upload. Before that upload no producer exists, which is
// expected, not orphaned: the sweep must leave the task alone.
func TestListFirstTaskAwaitingManifestUploadSurvivesSweep(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	task := &model.Task{
		ID: "task-await", Name: "await", Owner: "alice",
		SourceFS: "localbox:/data/localbox/src", DestinationFS: "localbox:/data/localbox/dst",
		ListFirstCopy: true, ListFirstType: model.FilterDirList,
		FilterType: model.FilterFileList, ManifestMode: true,
		Status: model.TaskStatusImporting, CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	server.sweepOrphanedManifestImports(context.Background())
	got, _ := st.GetTask(task.ID)
	if got.Status != model.TaskStatusImporting {
		t.Fatalf("task awaiting upload was changed: status=%s err=%q", got.Status, got.LastError)
	}
}

// The dispatcher sweep reads ListTasks once and then acts on each row. A
// producer can promote and finish between that read and the fail call, so the
// row the sweep acts on is a stale snapshot. failManifestImport must re-check
// the live status instead of failing a task that has already left importing.
func TestFailManifestImportIgnoresTaskThatLeftImporting(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	task := &model.Task{
		ID: "task-promoted", Name: "p", Owner: "alice",
		ListFirstCopy: true, ManifestMode: true,
		Status: model.TaskStatusRunning, CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	server.failManifestImport(task.ID, errors.New("Server restarted while list-first manifest was generating"))
	got, _ := st.GetTask(task.ID)
	if got.Status != model.TaskStatusRunning {
		t.Fatalf("running task was failed by a stale import failure: status=%s err=%q", got.Status, got.LastError)
	}
}

// The genuine restart case must still fail: the producer recorded listing
// state, then the in-process registration vanished with the old process.
func TestListFirstProducerLostOnRestartIsFailed(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	task := &model.Task{
		ID: "task-orphan", Name: "o", Owner: "alice",
		ListFirstCopy: true, ManifestMode: true, ManifestState: model.ManifestStateListing,
		Status: model.TaskStatusImporting, CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	server.sweepOrphanedManifestImports(context.Background())
	got, _ := st.GetTask(task.ID)
	if got.Status != model.TaskStatusFailed || !strings.Contains(got.LastError, "Server restarted") {
		t.Fatalf("orphaned producer not failed: status=%s err=%q", got.Status, got.LastError)
	}
	if got.ManifestState != model.ManifestStateFailed {
		t.Fatalf("manifest_state = %s, want failed", got.ManifestState)
	}
}

// cancelAfterGetTaskStore simulates StopTask landing between the producer's
// GetTask read and its manifest-state write.
type cancelAfterGetTaskStore struct {
	*store.Memory
	armed bool
}

func (b *cancelAfterGetTaskStore) GetTask(id string) (*model.Task, bool) {
	task, ok := b.Memory.GetTask(id)
	if ok && b.armed {
		b.armed = false
		_ = b.Memory.UpdateTaskStatus(id, model.TaskStatusCanceling, "", time.Now())
	}
	return task, ok
}

// A StopTask that lands while the list-first producer is selecting its Worker
// must not be overwritten back to importing by the producer's stale UpdateTask.
func TestListFirstProducerDoesNotOverwriteCancelingTask(t *testing.T) {
	memory := store.NewMemory()
	registerSplitWorker(t, memory, "worker-1", "region-a", "/data/localbox")
	createLocalRemote(t, memory, "localbox", "region-a", "/data/localbox")
	wrapped := &cancelAfterGetTaskStore{Memory: memory, armed: true}
	srv := NewServer(wrapped, scheduler.New(wrapped), nil, nil, nil)
	srv.AgentCommands = &scanAgentCommands{}
	task := &model.Task{
		ID: "task-lf-cancel-race", Name: "lf-cancel", Owner: "alice",
		SourceFS: "localbox:/data/localbox/src", DestinationFS: "localbox:/data/localbox/dst",
		ListFirstCopy: true, ListFirstType: model.FilterAll,
		FilterType: model.FilterFileList, ManifestMode: true,
		ManifestSource: listFirstSourceListing, ManifestState: model.ManifestStateListing,
		Status: model.TaskStatusImporting, CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := memory.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv.startListFirstManifest(context.Background(), task, "")

	stored, _ := memory.GetTask(task.ID)
	if stored.Status != model.TaskStatusCanceling {
		t.Fatalf("producer overwrote canceling status with %s", stored.Status)
	}
}

func TestQueueListFirstManifestRejectsStoppingTask(t *testing.T) {
	st := store.NewMemory()
	now := time.Now().UTC()
	task := &model.Task{
		ID: "task-lf-queue-stopped", Name: "lf", Owner: "alice",
		SourceFS: "localbox:/data/localbox/src", DestinationFS: "localbox:/data/localbox/dst",
		ListFirstCopy: true, ListFirstType: model.FilterAll,
		FilterType: model.FilterFileList, ManifestMode: true,
		ManifestSource: listFirstSourceListing, ManifestState: model.ManifestStateListing,
		Status: model.TaskStatusCanceling, CreatedAt: now, UpdatedAt: now,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	snapshot := *task
	snapshot.Status = model.TaskStatusImporting
	if err := srv.queueListFirstManifest(context.Background(), &snapshot, "", false); !errors.Is(err, errTaskStopped) {
		t.Fatalf("queue error = %v, want errTaskStopped", err)
	}
	stored, _ := st.GetTask(task.ID)
	if stored.Status != model.TaskStatusCanceling {
		t.Fatalf("queue overwrote canceling status with %s", stored.Status)
	}
	if srv.hasManifestImport(task.ID) {
		t.Fatal("failed queue left a manifest import registered")
	}
}

func TestQueueListFirstManifestRejectsConcurrentImport(t *testing.T) {
	st := store.NewMemory()
	now := time.Now().UTC()
	task := &model.Task{
		ID: "task-lf-queue-busy", Name: "lf", Owner: "alice",
		SourceFS: "localbox:/data/localbox/src", DestinationFS: "localbox:/data/localbox/dst",
		ListFirstCopy: true, ListFirstType: model.FilterAll,
		FilterType: model.FilterFileList, ManifestMode: true,
		ManifestSource: listFirstSourceListing, ManifestState: model.ManifestStateListing,
		Status: model.TaskStatusFailed, CreatedAt: now, UpdatedAt: now,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.manifestImports.Store(task.ID, &manifestImportEntry{})
	if err := srv.queueListFirstManifest(context.Background(), task, "", false); !errors.Is(err, errManifestImportBusy) {
		t.Fatalf("queue error = %v, want errManifestImportBusy", err)
	}
}

func TestStartListFirstManifestReservedIgnoresStalePlaceholderFailure(t *testing.T) {
	st := store.NewMemory()
	now := time.Now().UTC()
	task := &model.Task{
		ID: "task-lf-stale-fail", Name: "lf", Owner: "alice", TaskType: model.TaskTypeSync,
		SourceFS: "localbox:/data/localbox/src", DestinationFS: "localbox:/data/localbox/dst",
		ListFirstCopy: true, ListFirstType: model.FilterAll,
		FilterType: model.FilterFileList, ManifestMode: true,
		ManifestSource: listFirstSourceListing, ManifestState: model.ManifestStateListing,
		Status: model.TaskStatusImporting, CreatedAt: now, UpdatedAt: now,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	stale := &manifestImportEntry{done: make(chan struct{})}
	srv.startListFirstManifestReserved(context.Background(), task, "", stale)

	stored, _ := st.GetTask(task.ID)
	if stored.Status != model.TaskStatusImporting {
		t.Fatalf("stale placeholder failure marked task %s (%q), want importing", stored.Status, stored.LastError)
	}
}

func TestFailOwnedManifestImportIgnoresReplacedEntry(t *testing.T) {
	st := store.NewMemory()
	now := time.Now().UTC()
	task := &model.Task{
		ID: "task-lf-owned-fail", Name: "lf", Owner: "alice", TaskType: model.TaskTypeSync,
		SourceFS: "localbox:/data/localbox/src", DestinationFS: "localbox:/data/localbox/dst",
		ListFirstCopy: true, ManifestMode: true,
		ManifestSource: listFirstSourceListing, ManifestState: model.ManifestStateListing,
		Status: model.TaskStatusImporting, CreatedAt: now, UpdatedAt: now,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	current := &manifestImportEntry{}
	srv.manifestImports.Store(task.ID, current)
	stale := &manifestImportEntry{}
	srv.failOwnedManifestImport(task.ID, stale, errors.New("stale producer failure"))

	stored, _ := st.GetTask(task.ID)
	if stored.Status != model.TaskStatusImporting {
		t.Fatalf("stale owned failure marked task %s (%q), want importing", stored.Status, stored.LastError)
	}
}
