package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// snapshotTasksStore returns a fixed ListTasks result while every other call
// goes to the backing store. It simulates the dispatcher acting on a snapshot
// taken before a concurrent commit landed.
type snapshotTasksStore struct {
	store.Store
	snapshot []*model.Task
}

func (s *snapshotTasksStore) ListTasks() []*model.Task { return s.snapshot }

func (s *snapshotTasksStore) ListTaskSummaries() []*model.Task { return s.snapshot }

func (s *snapshotTasksStore) ListTaskSummariesFiltered(filter store.TaskSummaryFilter) []*model.Task {
	return filterTaskSummariesForTest(s.snapshot, filter)
}

func filterTaskSummariesForTest(tasks []*model.Task, filter store.TaskSummaryFilter) []*model.Task {
	out := make([]*model.Task, 0, len(tasks))
	for _, task := range tasks {
		if filter.ManifestOnly && !task.ManifestMode {
			continue
		}
		if len(filter.Statuses) > 0 {
			matched := false
			for _, status := range filter.Statuses {
				if task.Status == status {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		out = append(out, task)
	}
	return out
}

// A split can commit between the sweep's task summary read and the restart.
// The restart path used to act on the stale row, delete the freshly committed
// shards and re-list the source; the extra work then kept the next snapshot
// stale, producing a restart loop that reset the shard count every split.
func TestSweepDoesNotRestartManifestCommittedAfterSnapshot(t *testing.T) {
	backing := store.NewMemory()
	registerSplitWorker(t, backing, "worker-1", "region-a", "/data/localbox")
	createLocalRemote(t, backing, "localbox", "region-a", "/data/localbox")
	now := time.Now()
	committed := &model.Task{
		ID: "task-commit-race", Name: "race", Owner: "alice",
		SourceFS: "localbox:/data/localbox/src", DestinationFS: "localbox:/data/localbox/dst",
		ManifestMode: true, ManifestSource: "localbox:/data/localbox/list.txt",
		FilterType: model.FilterFileList, ManifestVersion: "manifest_v1",
		ManifestState: model.ManifestStateCommitted, ManifestShards: 3,
		Status: model.TaskStatusRunning, CreatedAt: now.Add(-time.Minute), UpdatedAt: now,
	}
	if err := backing.CreateTask(committed); err != nil {
		t.Fatal(err)
	}
	// The dispatcher read this row just before commitRemoteSplit wrote it.
	snapshot := *committed
	snapshot.ManifestState = model.ManifestStateListing
	snapshot.ManifestShards = 0
	st := &snapshotTasksStore{Store: backing, snapshot: []*model.Task{&snapshot}}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	// The restarted split must not reach a real Agent; fail it immediately so
	// a regression cannot leave a goroutine behind.
	server.AgentCommands = &fakeAgentCommandExecutor{err: errors.New("split not expected in this test")}

	server.sweepOrphanedManifestImports(context.Background())

	// The restart path runs in a goroutine, so poll long enough for it to
	// fail the task if the stale snapshot were still trusted.
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		got, ok := backing.GetTask(committed.ID)
		if !ok {
			t.Fatal("task disappeared")
		}
		if got.Status != model.TaskStatusRunning ||
			got.ManifestState != model.ManifestStateCommitted ||
			got.ManifestVersion != committed.ManifestVersion ||
			got.ManifestShards != committed.ManifestShards {
			t.Fatalf("sweep restarted a manifest committed after its snapshot: status=%s state=%s version=%s shards=%d",
				got.Status, got.ManifestState, got.ManifestVersion, got.ManifestShards)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// interleavedCommitStore runs afterSnapshot once, immediately after the real
// store returned its task summary snapshot and before the sweep can act on
// it. That is the production interleaving, not a hand-built stale object: the
// store read the row, then the producer committed and deregistered, then the
// sweep evaluated the snapshot it was already holding.
type interleavedCommitStore struct {
	store.Store
	once          sync.Once
	fired         bool
	afterSnapshot func()
}

func (s *interleavedCommitStore) ListTaskSummaries() []*model.Task {
	tasks := s.Store.ListTaskSummaries()
	s.once.Do(func() {
		s.fired = true
		s.afterSnapshot()
	})
	return tasks
}

func (s *interleavedCommitStore) ListTaskSummariesFiltered(filter store.TaskSummaryFilter) []*model.Task {
	return filterTaskSummariesForTest(s.ListTaskSummaries(), filter)
}

// The sweep reads task summaries, then checks the in-process registry, then
// acts. A split that commits between the first two steps is a finished
// manifest, not an orphan. Restarting from the held snapshot deletes the
// committed shards and re-lists the source; that rework keeps the next
// snapshot stale, which is the restart loop seen on staging (commit -> new
// split 0.06-1.4s later).
func TestSweepDoesNotRestartManifestCommittedDuringListTaskSummaries(t *testing.T) {
	backing := store.NewMemory()
	registerSplitWorker(t, backing, "worker-1", "region-a", "/data/localbox")
	createLocalRemote(t, backing, "localbox", "region-a", "/data/localbox")
	now := time.Now()
	task := &model.Task{
		ID: "task-interleaved", Name: "race", Owner: "alice",
		SourceFS: "localbox:/data/localbox/src", DestinationFS: "localbox:/data/localbox/dst",
		ManifestMode: true, ManifestSource: "localbox:/data/localbox/list.txt",
		FilterType: model.FilterFileList, ManifestVersion: "manifest_v1",
		ManifestState: model.ManifestStateListing, ManifestShards: 0,
		Status: model.TaskStatusRunning, CreatedAt: now.Add(-time.Minute), UpdatedAt: now,
	}
	if err := backing.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	const shardID = "task-interleaved-shard-000001"
	if err := backing.CreateShard(&model.Shard{
		ID: shardID, TaskID: task.ID, Status: model.ShardStatusSucceeded,
		CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	var server *Server
	st := &interleavedCommitStore{Store: backing}
	st.afterSnapshot = func() {
		// commitRemoteSplit writes the manifest, then the producer goroutine
		// removes its registration on the way out.
		ok, err := backing.CommitTaskManifest(task.ID, task.ManifestVersion, 3174467, 1, "/data/localbox/_COMMITTED.json", time.Now())
		if err != nil || !ok {
			t.Fatalf("commit manifest: ok=%v err=%v", ok, err)
		}
		server.manifestImports.Delete(task.ID)
	}
	server = NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = &fakeAgentCommandExecutor{err: errors.New("split not expected in this test")}

	server.sweepOrphanedManifestImports(context.Background())
	if !st.fired {
		t.Fatal("interleaving was not exercised")
	}

	// The restart path runs in a goroutine; poll long enough to catch it if
	// the held snapshot were still trusted.
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		got, ok := backing.GetTask(task.ID)
		if !ok {
			t.Fatal("task disappeared")
		}
		if got.Status != model.TaskStatusRunning ||
			got.ManifestState != model.ManifestStateCommitted ||
			got.ManifestVersion != task.ManifestVersion ||
			got.ManifestShards != 1 {
			t.Fatalf("sweep restarted a manifest committed during ListTasks: status=%s state=%s version=%s shards=%d",
				got.Status, got.ManifestState, got.ManifestVersion, got.ManifestShards)
		}
		if _, exists := backing.GetShard(shardID); !exists {
			t.Fatal("sweep deleted a shard committed during ListTasks")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestOrphanManifestRestartTargetRequiresUncommittedUnclaimedListing(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	now := time.Now()
	task := &model.Task{
		ID: "task-orphan", Name: "orphan", Owner: "alice",
		ManifestMode: true, ManifestSource: "localbox:/data/list.txt",
		FilterType: model.FilterFileList, ManifestVersion: "manifest_v1",
		ManifestState: model.ManifestStateListing, ManifestShards: 0,
		Status: model.TaskStatusImporting, CreatedAt: now, UpdatedAt: now,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if got := server.orphanManifestRestartTarget(task); got == nil {
		t.Fatal("an unclaimed uncommitted listing must stay restartable")
	}

	// A registered producer owns the import and must not be restarted.
	server.manifestImports.Store(task.ID, &manifestImportEntry{})
	defer server.manifestImports.Delete(task.ID)
	if got := server.orphanManifestRestartTarget(task); got != nil {
		t.Fatal("live producer must not be restarted")
	}
}

// A genuine orphan is claimed in the database before the destructive restart,
// so a commit that landed after the sweep's snapshot cannot be deleted.
func TestSweepClaimsOrphanedManifestRestart(t *testing.T) {
	backing := store.NewMemory()
	registerSplitWorker(t, backing, "worker-1", "region-a", "/data/localbox")
	createLocalRemote(t, backing, "localbox", "region-a", "/data/localbox")
	now := time.Now()
	task := &model.Task{
		ID: "task-claim-orphan", Name: "orphan", Owner: "alice",
		SourceFS: "localbox:/data/localbox/src", DestinationFS: "localbox:/data/localbox/dst",
		ManifestMode: true, ManifestSource: "localbox:/data/localbox/list.txt",
		FilterType: model.FilterFileList, ManifestVersion: "manifest_v1",
		ManifestState: model.ManifestStateListing, ManifestShards: 0,
		Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now,
	}
	if err := backing.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	server := NewServer(backing, scheduler.New(backing), nil, nil, nil)
	server.AgentCommands = &fakeAgentCommandExecutor{err: errors.New("split not expected in this test")}

	server.sweepOrphanedManifestImports(context.Background())

	// The claim is a synchronous UPDATE; the split goroutine that follows may
	// still fail the task, but the version must already have advanced.
	got, ok := backing.GetTask(task.ID)
	if !ok {
		t.Fatal("task disappeared")
	}
	if got.ManifestVersion == task.ManifestVersion {
		t.Fatalf("orphan restart was not claimed: version still %s", got.ManifestVersion)
	}
}

// A new producer can re-register an import while a superseded split goroutine
// is still finishing. The superseded goroutine must not unregister the new
// owner, otherwise the orphan sweep would consider the live import orphaned.
func TestSupersededSplitKeepsReplacementRegistration(t *testing.T) {
	backing := store.NewMemory()
	registerSplitWorker(t, backing, "worker-1", "region-a", "/data/localbox")
	createLocalRemote(t, backing, "localbox", "region-a", "/data/localbox")
	now := time.Now()
	task := &model.Task{
		ID: "task-registry-owner", Name: "owner", Owner: "alice",
		SourceFS: "localbox:/data/localbox/src", DestinationFS: "localbox:/data/localbox/dst",
		ManifestMode: true, ManifestSource: "localbox:/data/localbox/list.txt",
		FilterType: model.FilterFileList, ManifestVersion: "manifest_v1",
		ManifestState: model.ManifestStateListing, ManifestShards: 0,
		Status: model.TaskStatusImporting, CreatedAt: now, UpdatedAt: now,
	}
	if err := backing.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	server := NewServer(backing, scheduler.New(backing), nil, nil, nil)
	release := make(chan struct{})
	commands := &blockingAgentCommands{release: release}
	commands.err = errors.New("split stopped after the replacement took over")
	server.AgentCommands = commands

	go server.handleRemoteManifestSplit(context.Background(), &manifestSplitResponse{server: server, taskID: task.ID},
		task, task.ManifestSource, task.FilterType, "", false, "")

	waitFor(t, func() bool { _, ok := server.manifestImports.Load(task.ID); return ok })
	value, _ := server.manifestImports.Load(task.ID)
	superseded := value.(*manifestImportEntry)
	replacement := &manifestImportEntry{done: make(chan struct{})}
	server.manifestImports.Store(task.ID, replacement)
	t.Cleanup(func() { server.manifestImports.Delete(task.ID) })

	close(release)
	select {
	case <-superseded.done:
	case <-time.After(2 * time.Second):
		t.Fatal("superseded split did not exit")
	}

	if current, ok := server.manifestImports.Load(task.ID); !ok || current != replacement {
		t.Fatal("superseded split unregistered the replacement import")
	}
}

// blockingDeleteShardsStore parks the restart inside handleManifestSplitOnWorker
// before it registers its own registry entry. That is the window between the
// sweep's atomic claim and the producer becoming visible to the next tick.
type blockingDeleteShardsStore struct {
	store.Store
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *blockingDeleteShardsStore) DeleteShardsIfManifestVersion(taskID, expectedVersion string) (bool, error) {
	s.once.Do(func() { close(s.entered) })
	<-s.release
	return s.Store.DeleteShardsIfManifestVersion(taskID, expectedVersion)
}

// The claim advances manifest_version synchronously, but the split goroutine
// registers only after worker selection and DeleteShardsByTask. Under load
// that can exceed one dispatcher tick; without the placeholder the next tick
// claims the same task again and starts a competing split.
func TestSweepRestartClaimHoldsOffSecondTick(t *testing.T) {
	backing := store.NewMemory()
	registerSplitWorker(t, backing, "worker-1", "region-a", "/data/localbox")
	createLocalRemote(t, backing, "localbox", "region-a", "/data/localbox")
	st := &blockingDeleteShardsStore{Store: backing, entered: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(st.release) }) }
	defer release()

	now := time.Now()
	task := &model.Task{
		ID: "task-claim-hold", Name: "orphan", Owner: "alice",
		SourceFS: "localbox:/data/localbox/src", DestinationFS: "localbox:/data/localbox/dst",
		ManifestMode: true, ManifestSource: "localbox:/data/localbox/list.txt",
		FilterType: model.FilterFileList, ManifestVersion: "manifest_v1",
		ManifestState: model.ManifestStateListing, ManifestShards: 0,
		Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now,
	}
	if err := backing.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = &fakeAgentCommandExecutor{err: errors.New("split not expected in this test")}

	server.sweepOrphanedManifestImports(context.Background())
	select {
	case <-st.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("restart never reached DeleteShardsByTask")
	}
	first, _ := backing.GetTask(task.ID)
	if first.ManifestVersion == task.ManifestVersion {
		t.Fatal("orphan restart was not claimed")
	}

	// The restart has not registered its own entry yet; a second tick must
	// treat the claim as in progress instead of minting a third version.
	server.sweepOrphanedManifestImports(context.Background())
	second, _ := backing.GetTask(task.ID)
	if second.ManifestVersion != first.ManifestVersion {
		t.Fatalf("second sweep claimed the task again: %s -> %s", first.ManifestVersion, second.ManifestVersion)
	}

	release()
	waitFor(t, func() bool {
		_, active := server.manifestImports.Load(task.ID)
		return !active
	})
}

// recordingAgentCommands records command types so a test can prove the restart
// never dispatched a split. Any dispatch is reported as an error.
type recordingAgentCommands struct {
	mu           sync.Mutex
	types        []string
	splitStarted chan struct{}
}

func (r *recordingAgentCommands) Execute(_ context.Context, _, _, commandType string, _ *agentv1.Command) (store.AgentCommandOutcome, error) {
	r.mu.Lock()
	r.types = append(r.types, commandType)
	started := r.splitStarted
	r.mu.Unlock()
	if commandType == "split_manifest" && started != nil {
		select {
		case started <- struct{}{}:
		default:
		}
	}
	return store.AgentCommandOutcome{}, errors.New("unexpected agent command")
}

func (r *recordingAgentCommands) has(commandType string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, got := range r.types {
		if got == commandType {
			return true
		}
	}
	return false
}

// blockingTaskUpdateStore parks a restart in the conditional task write that
// follows shard deletion. That is the last admission step before the split
// goroutine starts.
type blockingTaskUpdateStore struct {
	store.Store
	entered      chan struct{}
	release      chan struct{}
	finished     chan struct{}
	once         sync.Once
	finishedOnce sync.Once
}

func (s *blockingTaskUpdateStore) UpdateTaskIfManifestVersion(task *model.Task, expectedVersion string) (bool, error) {
	s.once.Do(func() { close(s.entered) })
	<-s.release
	written, err := s.Store.UpdateTaskIfManifestVersion(task, expectedVersion)
	s.finishedOnce.Do(func() { close(s.finished) })
	return written, err
}

// A replacing upload can register and write a new version while the restart is
// still in admission. The restart's conditional write must then lose, leaving
// the upload's state intact and dispatching no split.
func TestRestartDoesNotClobberUploadThatTookOver(t *testing.T) {
	backing := store.NewMemory()
	registerSplitWorker(t, backing, "worker-1", "region-a", "/data/localbox")
	createLocalRemote(t, backing, "localbox", "region-a", "/data/localbox")
	st := &blockingTaskUpdateStore{
		Store: backing, entered: make(chan struct{}),
		release: make(chan struct{}), finished: make(chan struct{}),
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(st.release) }) }
	defer release()

	now := time.Now()
	task := &model.Task{
		ID: "task-restart-upload", Name: "orphan", Owner: "alice",
		SourceFS: "localbox:/data/localbox/src", DestinationFS: "localbox:/data/localbox/dst",
		ManifestMode: true, ManifestSource: "localbox:/data/localbox/list.txt",
		FilterType: model.FilterFileList, ManifestVersion: "manifest_v1",
		ManifestState: model.ManifestStateListing, ManifestShards: 0,
		Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now,
	}
	if err := backing.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	commands := &recordingAgentCommands{}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = commands

	server.sweepOrphanedManifestImports(context.Background())
	select {
	case <-st.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("restart never reached its task write")
	}

	// The upload took over: new version, its own source, and its own registry
	// entry, all written while the restart sat on the stale claim.
	uploaded, _ := backing.GetTask(task.ID)
	uploaded.ManifestVersion = "manifest_upload"
	uploaded.ManifestSource = "localbox:/data/localbox/upload.txt"
	uploaded.ManifestState = model.ManifestStateListing
	uploaded.ManifestShards = 0
	uploaded.Status = model.TaskStatusImporting
	if err := backing.UpdateTask(uploaded); err != nil {
		t.Fatal(err)
	}
	replacement := &manifestImportEntry{done: make(chan struct{})}
	server.manifestImports.Store(task.ID, replacement)
	t.Cleanup(func() { server.manifestImports.Delete(task.ID) })

	release()
	select {
	case <-st.finished:
	case <-time.After(2 * time.Second):
		t.Fatal("restart did not finish its task write")
	}

	stored, _ := backing.GetTask(task.ID)
	if stored.ManifestVersion != "manifest_upload" || stored.ManifestSource != "localbox:/data/localbox/upload.txt" ||
		stored.Status != model.TaskStatusImporting || stored.ManifestShards != 0 {
		t.Fatalf("superseded restart rewrote the replacing upload: %+v", stored)
	}
	if commands.has("split_manifest") {
		t.Fatal("superseded restart dispatched a split")
	}
	if current, ok := server.manifestImports.Load(task.ID); !ok || current != replacement {
		t.Fatal("superseded restart unregistered the replacing upload")
	}
}

// Stop writes canceling before waiting for the import. A restart parked in
// admission must lose its conditional write, so Stop's state survives and no
// split starts after it.
func TestRestartDoesNotOverrideStop(t *testing.T) {
	backing := store.NewMemory()
	registerSplitWorker(t, backing, "worker-1", "region-a", "/data/localbox")
	createLocalRemote(t, backing, "localbox", "region-a", "/data/localbox")
	st := &blockingTaskUpdateStore{
		Store: backing, entered: make(chan struct{}),
		release: make(chan struct{}), finished: make(chan struct{}),
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(st.release) }) }
	defer release()

	now := time.Now()
	task := &model.Task{
		ID: "task-restart-stop", Name: "orphan", Owner: "alice",
		SourceFS: "localbox:/data/localbox/src", DestinationFS: "localbox:/data/localbox/dst",
		ManifestMode: true, ManifestSource: "localbox:/data/localbox/list.txt",
		FilterType: model.FilterFileList, ManifestVersion: "manifest_v1",
		ManifestState: model.ManifestStateListing, ManifestShards: 0,
		Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now,
	}
	if err := backing.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	commands := &recordingAgentCommands{}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = commands

	server.sweepOrphanedManifestImports(context.Background())
	select {
	case <-st.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("restart never reached its task write")
	}

	// humaStopTask order: persist canceling, then cancel and wait.
	if err := backing.UpdateTaskStatus(task.ID, model.TaskStatusCanceling, "", time.Now()); err != nil {
		t.Fatal(err)
	}
	stopDone := make(chan struct{})
	go func() {
		server.cancelAndWaitManifestImport(task.ID)
		close(stopDone)
	}()

	release()
	select {
	case <-st.finished:
	case <-time.After(2 * time.Second):
		t.Fatal("restart did not finish its task write")
	}
	select {
	case <-stopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop waited for a split that never started")
	}

	stored, _ := backing.GetTask(task.ID)
	if stored.Status != model.TaskStatusCanceling {
		t.Fatalf("restart overwrote Stop: status=%s", stored.Status)
	}
	if commands.has("split_manifest") {
		t.Fatal("stopped restart dispatched a split")
	}
}

// DELETE cancels and waits for the manifest import before it tombstones the
// task. A restart still parked in admission only holds a placeholder, so that
// wait alone does not stop it: removing the placeholder must make the
// restart's registration fail, otherwise it dispatches a split that nothing
// cancels after the wait.
func TestDeleteFencesRestartBeforeItRegisters(t *testing.T) {
	backing := store.NewMemory()
	registerSplitWorker(t, backing, "worker-1", "region-a", "/data/localbox")
	createLocalRemote(t, backing, "localbox", "region-a", "/data/localbox")
	st := &blockingDeleteShardsStore{Store: backing, entered: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(st.release) }) }
	defer release()

	now := time.Now()
	task := &model.Task{
		ID: "task-delete-restart", Name: "orphan", Owner: "alice",
		SourceFS: "localbox:/data/localbox/src", DestinationFS: "localbox:/data/localbox/dst",
		ManifestMode: true, ManifestSource: "localbox:/data/localbox/list.txt",
		FilterType: model.FilterFileList, ManifestVersion: "manifest_v1",
		ManifestState: model.ManifestStateListing, ManifestShards: 0,
		Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now,
	}
	if err := backing.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	commands := &recordingAgentCommands{}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = commands

	server.sweepOrphanedManifestImports(context.Background())
	select {
	case <-st.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("restart never reached its admission")
	}

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodDelete, "/api/tasks/"+task.ID, nil)
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	deleteDone := make(chan struct{})
	go func() {
		server.Routes().ServeHTTP(recorder, request)
		close(deleteDone)
	}()

	// Let the restart continue only once DELETE has removed its placeholder
	// and is waiting on it.
	waitFor(t, func() bool {
		_, registered := server.manifestImports.Load(task.ID)
		return !registered
	})
	release()
	select {
	case <-deleteDone:
	case <-time.After(5 * time.Second):
		t.Fatal("delete did not finish")
	}

	if commands.has("split_manifest") {
		t.Fatal("restart dispatched a split after delete")
	}
	if _, registered := server.manifestImports.Load(task.ID); registered {
		t.Fatal("restart registered a producer after delete")
	}
	if current, ok := backing.GetTask(task.ID); ok && current.Status != model.TaskStatusDeleting {
		t.Fatalf("delete left the task %s, want deleting or removed", current.Status)
	}
}

// failingCreateShardStore parks a local import inside CreateShard and then
// fails it, so the import takes its failure path while DELETE is waiting.
type failingCreateShardStore struct {
	store.Store
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *failingCreateShardStore) CreateShard(*model.Shard) error {
	s.once.Do(func() { close(s.entered) })
	<-s.release
	return errors.New("create shard failed")
}

func (s *failingCreateShardStore) CreateManifestShard(*model.Shard, string) (bool, error) {
	s.once.Do(func() { close(s.entered) })
	<-s.release
	return false, errors.New("create shard failed")
}

// A local import's failure path writes status=failed with a full UpdateTask.
// If DELETE tombstoned the task before waiting for the import, that write
// would replace deleting with failed and CleanupDeletingTasks would never
// remove the task.
func TestDeleteDuringLocalImportFailureKeepsTombstone(t *testing.T) {
	backing := store.NewMemory()
	task := &model.Task{
		ID: "task-delete-local-import", Owner: "alice", Status: model.TaskStatusImporting,
		ManifestMode: true, TaskType: model.TaskTypeSync, FilterType: model.FilterFileList,
	}
	if err := backing.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	st := &failingCreateShardStore{Store: backing, entered: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(st.release) }) }
	defer release()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	installUploadSplitAgent(t, server, st, "region-a")
	server.UploadTempDir = t.TempDir()
	withUser := func(r *http.Request) *http.Request {
		return r.WithContext(auth.WithUser(r.Context(), &auth.User{Username: "alice"}))
	}

	body := "--boundary\r\n" +
		"Content-Disposition: form-data; name=\"list_type\"\r\n\r\n" +
		"file_list\r\n" +
		"--boundary\r\n" +
		"Content-Disposition: form-data; name=\"file\"; filename=\"paths.txt\"\r\n" +
		"Content-Type: text/plain\r\n\r\n" +
		"line1\nline2\n\r\n--boundary--\r\n"
	upload := withUser(httptest.NewRequest(http.MethodPost, "/api/tasks/"+task.ID+"/paths-file", strings.NewReader(body)))
	upload.Header.Set("Content-Type", "multipart/form-data; boundary=boundary")
	uploaded := httptest.NewRecorder()
	server.Routes().ServeHTTP(uploaded, upload)
	if uploaded.Code != http.StatusAccepted {
		t.Fatalf("upload status=%d body=%s, want 202", uploaded.Code, uploaded.Body.String())
	}
	select {
	case <-st.entered:
	case <-time.After(2 * time.Second):
		cur, _ := backing.GetTask(task.ID)
		t.Fatalf("local import never reached CreateShard: status=%q last_error=%q", cur.Status, cur.LastError)
	}

	deleteDone := make(chan struct{})
	deleted := httptest.NewRecorder()
	go func() {
		server.Routes().ServeHTTP(deleted, withUser(httptest.NewRequest(http.MethodDelete, "/api/tasks/"+task.ID, nil)))
		close(deleteDone)
	}()
	// Fail the import only once DELETE has taken its registration and is
	// waiting for it to exit.
	waitFor(t, func() bool {
		_, registered := server.manifestImports.Load(task.ID)
		return !registered
	})
	release()
	select {
	case <-deleteDone:
	case <-time.After(5 * time.Second):
		t.Fatal("delete did not finish")
	}

	if current, ok := backing.GetTask(task.ID); ok && current.Status != model.TaskStatusDeleting {
		t.Fatalf("local import failure overwrote the delete: status=%s last_error=%q, want deleting or removed",
			current.Status, current.LastError)
	}
}

// The upload path cancels and waits for the previous import before it writes
// its own version. A restart parked in admission only holds a placeholder
// whose cancel is a no-op, so that wait does not stop it by itself: the restart
// must notice its placeholder is gone when it registers. Otherwise it installs
// a split that outlives the wait and can later fail the upload's import.
func TestUploadCancelAndWaitFencesRestartRegistration(t *testing.T) {
	backing := store.NewMemory()
	registerSplitWorker(t, backing, "worker-1", "region-a", "/data/localbox")
	createLocalRemote(t, backing, "localbox", "region-a", "/data/localbox")
	st := &blockingDeleteShardsStore{Store: backing, entered: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(st.release) }) }
	defer release()

	now := time.Now()
	task := &model.Task{
		ID: "task-upload-cancel-restart", Name: "orphan", Owner: "alice",
		SourceFS: "localbox:/data/localbox/src", DestinationFS: "localbox:/data/localbox/dst",
		ManifestMode: true, ManifestSource: "localbox:/data/localbox/list.txt",
		FilterType: model.FilterFileList, ManifestVersion: "manifest_v1",
		ManifestState: model.ManifestStateListing, ManifestShards: 0,
		Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now,
	}
	if err := backing.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	commands := &recordingAgentCommands{splitStarted: make(chan struct{}, 1)}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = commands

	server.sweepOrphanedManifestImports(context.Background())
	select {
	case <-st.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("restart never reached its admission")
	}

	// Upload step 1: cancel the previous import and wait for it to exit. It
	// removes the placeholder first, then blocks on the placeholder's done.
	uploadWaited := make(chan struct{})
	go func() {
		server.cancelAndWaitManifestImport(task.ID)
		close(uploadWaited)
	}()
	waitFor(t, func() bool {
		_, active := server.manifestImports.Load(task.ID)
		return !active
	})

	release()
	select {
	case <-uploadWaited:
	case <-time.After(2 * time.Second):
		t.Fatal("upload's cancelAndWait did not return")
	}

	// Upload step 2: only now writes its own version and registers.
	uploaded, _ := backing.GetTask(task.ID)
	uploaded.ManifestVersion = "manifest_upload"
	uploaded.ManifestSource = "localbox:/data/localbox/upload.txt"
	uploaded.ManifestState = model.ManifestStateListing
	uploaded.ManifestShards = 0
	uploaded.Status = model.TaskStatusImporting
	if err := backing.UpdateTask(uploaded); err != nil {
		t.Fatal(err)
	}
	replacement := &manifestImportEntry{done: make(chan struct{})}
	server.manifestImports.Store(task.ID, replacement)
	t.Cleanup(func() { server.manifestImports.Delete(task.ID) })

	select {
	case <-commands.splitStarted:
		t.Fatal("restart dispatched a split after the upload canceled and waited")
	case <-time.After(300 * time.Millisecond):
	}
	stored, _ := backing.GetTask(task.ID)
	if stored.Status != model.TaskStatusImporting || stored.ManifestVersion != "manifest_upload" {
		t.Fatalf("superseded restart failed the upload: status=%s version=%s", stored.Status, stored.ManifestVersion)
	}
	if current, ok := server.manifestImports.Load(task.ID); !ok || current != replacement {
		t.Fatal("superseded restart unregistered the upload")
	}
}

// A late failure from an old producer must not fail the version that replaced
// it; the store failure transition itself is status-only.
func TestFailManifestImportIfCurrentIgnoresSupersededVersion(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-fail-superseded", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestVersion: "manifest_v2",
		ManifestState: model.ManifestStateListing,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)

	server.failManifestImportIfCurrent(task.ID, "manifest_v1", errors.New("old split failed"))
	if stored, _ := st.GetTask(task.ID); stored.Status != model.TaskStatusImporting {
		t.Fatalf("superseded failure marked the task %s", stored.Status)
	}

	server.failManifestImportIfCurrent(task.ID, "manifest_v2", errors.New("current split failed"))
	if stored, _ := st.GetTask(task.ID); stored.Status != model.TaskStatusFailed {
		t.Fatalf("current failure left the task %s", stored.Status)
	}
}
