package api

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// recordingAttemptStore captures durable attempt commands so a test can prove
// a scan-manifest rollback actually asked the scheduler to stop the job.
type recordingAttemptStore struct {
	mu       sync.Mutex
	commands []store.CreateAttemptCommandParams
}

func (r *recordingAttemptStore) CreateAssignmentAndCommand(context.Context, store.CreateAssignmentAndCommandParams) error {
	return nil
}

func (r *recordingAttemptStore) CreateAttemptCommand(_ context.Context, p store.CreateAttemptCommandParams) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.commands = append(r.commands, p)
	return nil
}

func (r *recordingAttemptStore) stopCommands() []store.CreateAttemptCommandParams {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]store.CreateAttemptCommandParams(nil), r.commands...)
}

// A user-uploaded manifest owns its shard plan across runs, so re-running it
// means resetting those shards. A scan-produced manifest is rebuilt from a
// fresh listing every run, so the ordinary re-scan path must stay open.
func TestTaskManifestIsReusable(t *testing.T) {
	for _, tc := range []struct {
		name string
		task *model.Task
		want bool
	}{
		{name: "plain directory task", task: &model.Task{FilterType: model.FilterDirList}, want: false},
		{name: "user uploaded manifest", task: &model.Task{ManifestMode: true, ManifestSource: ""}, want: true},
		{name: "user remote manifest", task: &model.Task{ManifestMode: true, ManifestSource: "s3box:/lists/a.txt"}, want: true},
		{name: "list-first generated", task: &model.Task{ManifestMode: true, ListFirstCopy: true, ManifestSource: "source listing"}, want: true},
		{name: "scan generated", task: &model.Task{ManifestMode: true, ManifestSource: manifestSourceScan}, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := taskManifestIsReusable(tc.task); got != tc.want {
				t.Fatalf("taskManifestIsReusable = %t, want %t", got, tc.want)
			}
		})
	}
}

// A scan-produced manifest task must accept a fresh scan; a user-uploaded one
// still refuses, because re-scanning would discard shards that only exist
// inside the manifest.
func TestDoScanAcceptsScanManifestButRejectsUploaded(t *testing.T) {
	for _, tc := range []struct {
		name    string
		task    *model.Task
		wantErr bool
	}{
		{
			name: "scan generated is rescanable",
			task: &model.Task{
				ID: "task-scan-rescan", ManifestMode: true, ManifestSource: manifestSourceScan,
				Status: model.TaskStatusRunning, TaskType: model.TaskTypeSync,
				FilterType: model.FilterDirList, SourceFS: "srcs3:bucket/videos",
			},
			wantErr: false,
		},
		{
			name: "uploaded manifest is not",
			task: &model.Task{
				ID: "task-upload-rescan", ManifestMode: true, ManifestSource: "",
				Status: model.TaskStatusRunning, TaskType: model.TaskTypeSync,
				FilterType: model.FilterFileList, SourceFS: "srcs3:bucket/videos",
			},
			wantErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := store.NewMemory()
			if err := st.RegisterWorker(&model.Worker{
				ID: "worker-scan", Status: model.WorkerStatusOnline, Region: "volcengine",
				ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
			}); err != nil {
				t.Fatal(err)
			}
			if err := st.CreateRemote(&model.Remote{
				ID: "remote-src", Name: "srcs3", Type: "s3", Params: map[string]string{},
			}); err != nil {
				t.Fatal(err)
			}
			if err := st.CreateTask(tc.task); err != nil {
				t.Fatal(err)
			}
			srv := NewServer(st, scheduler.New(st), nil, nil, nil)
			srv.workerOperationsFactory = func(*model.Worker) workerOperations {
				return &scanWorker{dirs: []string{"d1"}}
			}
			// The listing succeeds and shards get created; the point is only
			// whether the reuse gate rejects up front.
			_, err := srv.doScan(context.Background(), tc.task)
			if tc.wantErr {
				if err == nil || !strings.Contains(err.Error(), "cannot be rescanned") {
					t.Fatalf("err = %v, want a cannot-be-rescanned error", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("scan-generated manifest must stay rescanable, got %v", err)
			}
			if shards := st.ListShardsByTask(tc.task.ID); len(shards) == 0 {
				t.Fatal("a rescan must produce shards")
			}
		})
	}
}

// Rescanning a scan-generated manifest must go back through doScan so the
// source is listed again. Resetting its old shards instead would keep the stale
// part files, and any file added to the source since the last run would never
// be listed or copied.
func TestScanTaskRelistsScanManifest(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-scan-relists", Owner: "alice", Status: model.TaskStatusCompleted,
		ManifestMode: true, ManifestSource: manifestSourceScan,
		ManifestVersion: "v1", ManifestState: model.ManifestStateCommitted,
		TaskType: model.TaskTypeSync, FilterType: model.FilterFileList,
		ListFirstType: model.FilterDirList,
		SourceFS:      "srcs3:bucket/videos",
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	// A shard from the previous run, so a reset (the wrong behaviour) is
	// observable as "still one shard, now pending" instead of "task is pending".
	if err := st.CreateShard(&model.Shard{
		ID: "task-scan-relists-shard-000001", TaskID: task.ID,
		Status: model.ShardStatusSucceeded, ManifestPath: "/worker/part-000001.txt",
	}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	ctx := auth.WithUser(context.Background(), &auth.User{Username: "alice"})

	out, err := srv.humaScanTask(ctx, &scanTaskInput{ID: task.ID})
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	stored, ok := st.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found")
	}
	if stored.Status != model.TaskStatusPending {
		t.Fatalf("status = %s, want pending so doScan re-lists (got a shard reset path instead)", stored.Status)
	}
	if out == nil {
		t.Fatal("scan returned no output")
	}
}

// failingRevertStore lets a task be persisted in manifest mode, fails only the
// write that would mark it reverted, and records whether any shard cleanup ran.
type failingRevertStore struct {
	store.Store
	writes  int
	deleted bool
}

func (s *failingRevertStore) UpdateTask(task *model.Task) error {
	if s.writes == 1 {
		s.writes++
		return errors.New("injected update failure")
	}
	s.writes++
	return s.Store.UpdateTask(task)
}

func (s *failingRevertStore) DeleteShardsByTask(taskID string) error {
	s.deleted = true
	return s.Store.DeleteShardsByTask(taskID)
}

// A revert that cannot persist the failed+reverted state must surface that
// failure. It must also leave the partial shards alone: they are the only way
// the queued stop commands can reach the Agent, and deleting them here would
// drop the commands as well.
func TestProduceScanManifestSurfacesFailedRevert(t *testing.T) {
	memory := store.NewMemory()
	// The first write (persisting the manifest state) succeeds; the revert's
	// write is the one that fails.
	faults := &failingRevertStore{Store: memory}
	worker := &model.Worker{
		ID: "worker-scan", Status: model.WorkerStatusOnline, Region: "volcengine",
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}
	if err := faults.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	if err := faults.CreateRemote(&model.Remote{
		ID: "remote-src", Name: "srcs3", Type: "s3", Params: map[string]string{},
	}); err != nil {
		t.Fatal(err)
	}
	task := &model.Task{
		ID: "task-revert", Owner: "alice", Status: model.TaskStatusRunning,
		TaskType: model.TaskTypeSync, FilterType: model.FilterDirList,
		SourceFS: "srcs3:bucket/videos", DestinationFS: "srcs3:bucket/out",
	}
	if err := faults.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	// Shards left behind by the failed build, as manifest_shard_written events
	// would have created them before the listing aborted.
	if err := memory.CreateShard(&model.Shard{ID: "revert-part-1", TaskID: task.ID, Status: model.ShardStatusPending, ManifestPath: "/worker/part-000001.txt"}); err != nil {
		t.Fatal(err)
	}

	// The task as produceScanManifest persists it before the build starts. This
	// is the store's first write and succeeds; the revert's write fails.
	task.ManifestMode = true
	task.ManifestSource = manifestSourceScan
	task.ManifestVersion = "v1"
	task.ManifestState = model.ManifestStateListing
	task.ListFirstType = model.FilterDirList
	task.FilterType = model.FilterFileList
	task.Status = model.TaskStatusImporting
	if err := faults.UpdateTask(task); err != nil {
		t.Fatal(err)
	}

	server := NewServer(faults, scheduler.New(faults), nil, nil, nil)
	listingErr := errors.New("rclone lsf: permission denied")
	server.AgentCommands = &scanAgentCommands{manifestErr: listingErr}

	err := server.runScanManifest(context.Background(), task, &listWorkerSelection{Worker: worker, FS: "srcs3:bucket/videos"})
	if err == nil {
		t.Fatal("a failed manifest build must surface an error")
	}
	if !errors.Is(err, listingErr) {
		t.Fatalf("scan error %q lost the original listing error", err)
	}
	if !strings.Contains(err.Error(), "persisting the reverted manifest state also failed") || !strings.Contains(err.Error(), "injected update failure") {
		t.Fatalf("scan error %q does not surface the revert failure", err)
	}
	if faults.deleted {
		t.Fatal("revert must not delete partial shards before their stop commands are delivered")
	}
	stored, ok := memory.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found")
	}
	if !stored.ManifestMode || stored.ManifestSource != manifestSourceScan {
		t.Fatalf("test setup did not leave the task persisted in manifest mode: mode=%t source=%q", stored.ManifestMode, stored.ManifestSource)
	}
	if shards := memory.ListShardsByTask(task.ID); len(shards) != 1 {
		t.Fatalf("%d partial shards survived the failed revert, want the retained part", len(shards))
	}
}

// Once the background build exits, nothing else watches its task. A revert
// that failed once must therefore be retried before the registry entry goes
// away; otherwise the task stays live on a partial plan.
func TestProduceScanManifestRetriesFailedRevert(t *testing.T) {
	memory := store.NewMemory()
	faults := &failingRevertStore{Store: memory}
	worker := &model.Worker{
		ID: "worker-scan", Status: model.WorkerStatusOnline, Region: "volcengine",
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}
	if err := faults.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	task := &model.Task{
		ID: "task-revert-retry", Owner: "alice", Status: model.TaskStatusRunning,
		TaskType: model.TaskTypeSync, FilterType: model.FilterDirList,
		SourceFS: "srcs3:bucket/videos", DestinationFS: "srcs3:bucket/out",
	}
	if err := faults.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	server := NewServer(faults, scheduler.New(faults), nil, nil, nil)
	server.AgentCommands = &scanAgentCommands{manifestErr: errors.New("rclone lsf: permission denied")}

	// Write 1 persists importing; write 2 (the first revert) fails; the retry
	// is write 3.
	if _, err := server.produceScanManifest(context.Background(), task, &listWorkerSelection{Worker: worker, FS: "srcs3:bucket/videos"}); err != nil {
		t.Fatal(err)
	}
	waitScanManifest(t, server, task.ID)

	stored, _ := memory.GetTask(task.ID)
	if stored.Status != model.TaskStatusFailed || stored.ManifestState != model.ManifestStateReverted || stored.ManifestMode {
		t.Fatalf("task = status %s state %q mode %t, want failed+reverted after the retry", stored.Status, stored.ManifestState, stored.ManifestMode)
	}
	if faults.deleted {
		t.Fatal("revert must not delete partial shards")
	}
}

// A concurrent cancel owns the task's outcome: reverting it back to running
// would revive a task the user already stopped, so the revert must do nothing.
func TestRevertScanManifestOnCanceledTaskLeavesItAlone(t *testing.T) {
	memory := store.NewMemory()
	task := &model.Task{
		ID: "task-revert-cancel", Status: model.TaskStatusCanceling,
		ManifestMode: true, ManifestSource: manifestSourceScan, ManifestShards: 3,
	}
	if err := memory.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := memory.CreateShard(&model.Shard{ID: "revert-keep-1", TaskID: task.ID}); err != nil {
		t.Fatal(err)
	}
	server := NewServer(memory, scheduler.New(memory), nil, nil, nil)
	if err := server.revertScanManifest(task, task.ManifestVersion, errors.New("listing failed")); err != nil {
		t.Fatalf("revert of a canceling task: %v", err)
	}
	stored, _ := memory.GetTask(task.ID)
	if stored == nil || stored.Status != model.TaskStatusCanceling || !stored.ManifestMode || stored.ManifestShards != 3 {
		t.Fatalf("revert rewrote a task owned by cancel: %+v", stored)
	}
	if shards := memory.ListShardsByTask(task.ID); len(shards) != 1 {
		t.Fatalf("revert dropped %d shards of a canceling task", 1-len(shards))
	}
}

// After a Server restart a scan-produced manifest has no producer and no way to
// know how far it got, so it must fail with a clear reason. It must not fall
// through to handleRemoteManifestSplit, which would treat the marker string
// "scan" as a remote manifest path and dispatch a command for a file that does
// not exist.
func TestSweepFailsOrphanedScanManifest(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-scan-orphan", Owner: "alice", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestSource: manifestSourceScan,
		ManifestState: model.ManifestStateListing, ManifestVersion: "v1",
		TaskType: model.TaskTypeSync, FilterType: model.FilterFileList,
		SourceFS: "srcs3:bucket/videos",
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	executor := &fakeAgentCommandExecutor{}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.AgentCommands = executor

	srv.sweepOrphanedManifestImports(context.Background())

	stored, ok := st.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found")
	}
	if stored.Status != model.TaskStatusFailed {
		t.Fatalf("status = %s, want failed", stored.Status)
	}
	if !strings.Contains(stored.LastError, "listed") {
		t.Fatalf("last_error = %q, want an explanation that the listing was interrupted", stored.LastError)
	}
	if executor.calls != 0 {
		t.Fatalf("sweep dispatched %d agent commands, want 0", executor.calls)
	}
}

// The first streamed manifest part promotes a scan task from importing to
// running so its shards can dispatch early. If the Server restarts while the
// source is still being listed, that task is left running + listing with
// manifest_shards=0 and no in-process producer. The orphan sweep must still
// fail it instead of leaving it running forever.
func TestSweepFailsPromotedOrphanedScanManifest(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-scan-promoted", Owner: "alice", Status: model.TaskStatusRunning,
		ManifestMode: true, ManifestSource: manifestSourceScan,
		ManifestState: model.ManifestStateListing, ManifestVersion: "v1",
		ManifestProducedShards: 252,
		TaskType:               model.TaskTypeSync, FilterType: model.FilterFileList,
		SourceFS: "srcs3:bucket/videos",
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	executor := &fakeAgentCommandExecutor{}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.AgentCommands = executor

	srv.sweepOrphanedManifestImports(context.Background())

	stored, ok := st.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found")
	}
	if stored.Status != model.TaskStatusFailed {
		t.Fatalf("status = %s, want failed", stored.Status)
	}
	if stored.ManifestState != model.ManifestStateFailed {
		t.Fatalf("manifest_state = %s, want failed", stored.ManifestState)
	}
	if !strings.Contains(stored.LastError, "listed") {
		t.Fatalf("last_error = %q, want an interrupted-listing explanation", stored.LastError)
	}
	if executor.calls != 0 {
		t.Fatalf("sweep dispatched %d agent commands, want 0", executor.calls)
	}
}

// A live producer registers in manifestImports before it runs. The sweep must
// not fail a promoted listing while that registration is present.
func TestSweepKeepsPromotedListingWithLiveProducer(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-scan-live", Owner: "alice", Status: model.TaskStatusRunning,
		ManifestMode: true, ManifestSource: manifestSourceScan,
		ManifestState: model.ManifestStateListing, ManifestVersion: "v1",
		ManifestProducedShards: 1,
		TaskType:               model.TaskTypeSync, FilterType: model.FilterFileList,
		SourceFS: "srcs3:bucket/videos",
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.manifestImports.Store(task.ID, &manifestImportEntry{})

	srv.sweepOrphanedManifestImports(context.Background())

	stored, ok := st.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found")
	}
	if stored.Status != model.TaskStatusRunning {
		t.Fatalf("live promoted listing was failed: status=%s err=%q", stored.Status, stored.LastError)
	}
}

// A mid-build listing failure must stop the jobs that were already dispatched,
// leave their shard rows in place so the durable stop_job commands are not
// deleted, and park the task in failed+reverted. The next scan waits for those
// rows to become terminal before deleting them.
func TestProduceScanManifestFailureStopsJobsAndRetainsShards(t *testing.T) {
	memory := store.NewMemory()
	if err := memory.RegisterWorker(&model.Worker{
		ID: "worker-scan", Status: model.WorkerStatusOnline, Region: "volcengine",
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}); err != nil {
		t.Fatal(err)
	}
	if err := memory.CreateRemote(&model.Remote{
		ID: "remote-src", Name: "srcs3", Type: "s3", Params: map[string]string{},
	}); err != nil {
		t.Fatal(err)
	}
	task := &model.Task{
		ID: "task-revert-stop", Owner: "alice", Status: model.TaskStatusRunning,
		TaskType: model.TaskTypeSync, FilterType: model.FilterDirList,
		SourceFS: "srcs3:bucket/videos", DestinationFS: "srcs3:bucket/out",
		FilesPerShard: 2,
	}
	if err := memory.CreateTask(task); err != nil {
		t.Fatal(err)
	}

	attempts := &recordingAttemptStore{}
	sch := scheduler.New(memory)
	sch.ConfigureAgentDispatch(attempts)
	sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "lease", Owner: "server", Epoch: 1})
	srv := NewServer(memory, sch, nil, nil, nil)

	listingErr := errors.New("rclone lsf: input/output error")
	srv.AgentCommands = &scanAgentCommands{
		listing:     scanWorker{truncated: true},
		manifestErr: listingErr,
		onManifest: func() {
			// Shards published by manifest_shard_written before the listing
			// aborted: one already running on the Agent, one still pending.
			if err := memory.CreateShard(&model.Shard{
				ID: "part-running", TaskID: task.ID, Status: model.ShardStatusRunning,
				WorkerID: "worker-scan", AttemptID: "attempt-1",
				AssignmentVersion: 1, SchedulerEpoch: 1, ManifestPath: "/worker/part-000001.txt",
			}); err != nil {
				t.Errorf("create running part: %v", err)
			}
			if err := memory.CreateShard(&model.Shard{
				ID: "part-pending", TaskID: task.ID, Status: model.ShardStatusPending,
				ManifestPath: "/worker/part-000002.txt",
			}); err != nil {
				t.Errorf("create pending part: %v", err)
			}
		},
	}

	// The scan returns once the build has started; the failure is handled in
	// the background.
	if _, err := srv.doScan(context.Background(), task); err != nil {
		t.Fatalf("doScan: %v", err)
	}
	waitScanManifest(t, srv, task.ID)

	stored, ok := memory.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found")
	}
	if stored.Status != model.TaskStatusFailed {
		t.Fatalf("status = %s, want failed", stored.Status)
	}
	if stored.ManifestState != model.ManifestStateReverted || stored.ManifestMode {
		t.Fatalf("manifest state = %q mode=%t, want reverted and non-manifest", stored.ManifestState, stored.ManifestMode)
	}
	if stored.FilterType != model.FilterDirList {
		t.Fatalf("FilterType = %s, want the original dir_list", stored.FilterType)
	}
	if !strings.Contains(stored.LastError, "input/output error") {
		t.Fatalf("LastError = %q, want the listing error", stored.LastError)
	}

	running, ok := memory.GetShard("part-running")
	if !ok || running.Status != model.ShardStatusRunning {
		t.Fatalf("running part = %+v, want retained as running", running)
	}
	pending, ok := memory.GetShard("part-pending")
	if !ok || pending.Status != model.ShardStatusCanceled {
		t.Fatalf("pending part = %+v, want canceled by StopTask", pending)
	}

	stops := attempts.stopCommands()
	if len(stops) != 1 || stops[0].CommandType != "stop_job" || stops[0].AttemptID != "attempt-1" {
		t.Fatalf("stop commands = %+v, want one stop_job for attempt-1", stops)
	}
	if active, err := memory.CountActiveShardsByWorker("worker-scan"); err != nil || active != 1 {
		t.Fatalf("active shards on worker = %d (%v), want the running part still reserved", active, err)
	}
}

// The revert itself must persist a terminal failed state and the reverted
// marker, and must not delete shards. A nil scheduler (tests, non-primary)
// must simply skip the stop request instead of panicking.
func TestRevertScanManifestKeepsShardsAndNeverWritesRunning(t *testing.T) {
	memory := store.NewMemory()
	task := &model.Task{
		ID: "task-revert-direct", Status: model.TaskStatusRunning,
		ManifestMode: true, ManifestSource: manifestSourceScan, ManifestVersion: "v1",
		FilterType: model.FilterFileList, ListFirstType: model.FilterDirList,
		ManifestShards: 3,
	}
	if err := memory.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := memory.CreateShard(&model.Shard{ID: "kept", TaskID: task.ID, Status: model.ShardStatusPending, ManifestPath: "/worker/part"}); err != nil {
		t.Fatal(err)
	}
	srv := &Server{Store: memory, Hub: NewEventHub(nil, "")}

	if err := srv.revertScanManifest(task, task.ManifestVersion, errors.New("listing failed")); err != nil {
		t.Fatalf("revert: %v", err)
	}
	stored, _ := memory.GetTask(task.ID)
	if stored.Status != model.TaskStatusFailed {
		t.Fatalf("status = %s, want failed (no running window)", stored.Status)
	}
	if stored.ManifestState != model.ManifestStateReverted || stored.ManifestMode || stored.ManifestVersion != "" {
		t.Fatalf("manifest after revert = %+v, want reverted and cleared", stored)
	}
	if stored.FilterType != model.FilterDirList {
		t.Fatalf("FilterType = %s, want restored dir_list", stored.FilterType)
	}
	if shards := memory.ListShardsByTask(task.ID); len(shards) != 1 {
		t.Fatalf("revert deleted %d retained shard(s)", 1-len(shards))
	}
}

// A rescan of a reverted manifest must not delete the retained shards while an
// Agent attempt is still running: those rows hold the capacity reservation and
// the durable stop command path.
func TestRescanWaitsForLiveShardsAfterRevert(t *testing.T) {
	memory := store.NewMemory()
	task := &model.Task{
		ID: "task-revert-live", Status: model.TaskStatusFailed,
		ManifestState: model.ManifestStateReverted,
		SourceFS:      "srcs3:bucket/videos", DestinationFS: "srcs3:bucket/out",
	}
	if err := memory.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := memory.CreateShard(&model.Shard{
		ID: "live", TaskID: task.ID, Status: model.ShardStatusRunning,
		WorkerID: "worker-scan", AttemptID: "attempt-1",
	}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(memory, scheduler.New(memory), nil, nil, nil)

	_, err := srv.doScan(context.Background(), task)
	if err == nil || !strings.Contains(err.Error(), "still stopping") {
		t.Fatalf("doScan error = %v, want a live-shard wait", err)
	}
	if shards := memory.ListShardsByTask(task.ID); len(shards) != 1 || shards[0].ID != "live" {
		t.Fatalf("doScan deleted a live retained shard: %+v", shards)
	}
}

// The cron path hands doScan a task whose LastError was already cleared
// (triggerScheduledTasks, ClaimPendingTask and doScanAsyncAndUnlock all write
// ""). The live-shard gate must still persist an actionable reason, and
// repeated triggers must not nest or change it.
func TestRescanRevertedLiveShardReportsStableReason(t *testing.T) {
	memory := store.NewMemory()
	const want = "scan manifest failed; the previous run is still stopping, retry the scan after it finishes"
	// LastError is empty here: that is what the cron path actually passes in.
	task := &model.Task{
		ID: "task-revert-last-error", Status: model.TaskStatusFailed,
		ManifestState: model.ManifestStateReverted,
		SourceFS:      "srcs3:bucket/videos", DestinationFS: "srcs3:bucket/out",
	}
	if err := memory.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := memory.CreateShard(&model.Shard{
		ID: "live", TaskID: task.ID, Status: model.ShardStatusRunning, WorkerID: "worker-scan",
	}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(memory, scheduler.New(memory), nil, nil, nil)

	if _, err := srv.doScan(context.Background(), task); err == nil || !strings.Contains(err.Error(), "still stopping") {
		t.Fatalf("first doScan error = %v, want a live-shard wait", err)
	}
	if stored, _ := memory.GetTask(task.ID); stored.LastError != want {
		t.Fatalf("last_error after first rescan = %q, want %q", stored.LastError, want)
	}

	// Simulate the next cron trigger: it clears the in-memory field before the
	// dispatcher calls doScan again.
	task.LastError = ""
	if _, err := srv.doScan(context.Background(), task); err == nil || !strings.Contains(err.Error(), "still stopping") {
		t.Fatalf("second doScan error = %v, want a live-shard wait", err)
	}
	if stored, _ := memory.GetTask(task.ID); stored.LastError != want {
		t.Fatalf("last_error after second rescan = %q, want %q (must not nest)", stored.LastError, want)
	}
}

// A rescan of a reverted manifest may proceed once every retained shard is
// terminal: it clears the marker, deletes the stale rows, and rebuilds the
// manifest from a fresh listing.
func TestRescanClearsRevertedManifestAfterShardsAreTerminal(t *testing.T) {
	memory := store.NewMemory()
	if err := memory.RegisterWorker(&model.Worker{
		ID: "worker-scan", Status: model.WorkerStatusOnline, Region: "volcengine",
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}); err != nil {
		t.Fatal(err)
	}
	if err := memory.CreateRemote(&model.Remote{
		ID: "remote-src", Name: "srcs3", Type: "s3", Params: map[string]string{},
	}); err != nil {
		t.Fatal(err)
	}
	task := &model.Task{
		ID: "task-rescan-reverted", Owner: "alice", Status: model.TaskStatusFailed,
		ManifestState: model.ManifestStateReverted, TaskType: model.TaskTypeSync,
		FilterType: model.FilterDirList, SourceFS: "srcs3:bucket/videos",
		DestinationFS: "srcs3:bucket/out", FilesPerShard: 2,
	}
	if err := memory.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	// A retained part from the failed build, already terminal so the rescan may
	// clean it up.
	if err := memory.CreateShard(&model.Shard{
		ID: "old-part", TaskID: task.ID, Status: model.ShardStatusCanceled,
		ManifestPath: "/worker/old-part.txt",
	}); err != nil {
		t.Fatal(err)
	}

	manifest := &agentv1.ListManifestResult{
		ManifestVersion: "v2", ManifestChecksum: "abc", TotalLines: 3,
		ShardCount: 2, CommitMarker: "/worker/sync-tasks/task-rescan-reverted/manifests/v2/_COMMITTED.json",
		Shards: []*agentv1.ManifestShard{
			{Path: "/worker/sync-tasks/task-rescan-reverted/manifests/v2/part-000001.txt", Lines: 2, Bytes: 40},
			{Path: "/worker/sync-tasks/task-rescan-reverted/manifests/v2/part-000002.txt", Lines: 1, Bytes: 20},
		},
	}
	srv := NewServer(memory, scheduler.New(memory), nil, nil, nil)
	srv.AgentCommands = &scanAgentCommands{listing: scanWorker{truncated: true}, manifest: manifest}

	if _, err := srv.doScan(context.Background(), task); err != nil {
		t.Fatalf("rescan of reverted manifest: %v", err)
	}
	waitScanManifest(t, srv, task.ID)
	if _, ok := memory.GetShard("old-part"); ok {
		t.Fatal("rescan kept the stale retained shard")
	}
	stored, _ := memory.GetTask(task.ID)
	if stored.ManifestState != model.ManifestStateCommitted || !stored.ManifestMode || stored.ManifestSource != manifestSourceScan {
		t.Fatalf("task after rescan = state=%q mode=%t source=%q, want committed scan manifest", stored.ManifestState, stored.ManifestMode, stored.ManifestSource)
	}
	if stored.ListFirstType != model.FilterDirList {
		t.Fatalf("ListFirstType = %s, want the original dir_list", stored.ListFirstType)
	}
	if shards := memory.ListShardsByTask(task.ID); len(shards) != 2 {
		t.Fatalf("stored %d shards, want 2 new manifest parts", len(shards))
	}
}

// A manifest build that reports zero shards is a failure: the task must end
// failed+reverted, not running with no plan.
func TestProduceScanManifestZeroShardsEndsFailedReverted(t *testing.T) {
	memory := store.NewMemory()
	if err := memory.RegisterWorker(&model.Worker{
		ID: "worker-scan", Status: model.WorkerStatusOnline, Region: "volcengine",
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}); err != nil {
		t.Fatal(err)
	}
	if err := memory.CreateRemote(&model.Remote{
		ID: "remote-src", Name: "srcs3", Type: "s3", Params: map[string]string{},
	}); err != nil {
		t.Fatal(err)
	}
	task := &model.Task{
		ID: "task-zero-shards", Owner: "alice", Status: model.TaskStatusRunning,
		TaskType: model.TaskTypeSync, FilterType: model.FilterDirList,
		SourceFS: "srcs3:bucket/videos", DestinationFS: "srcs3:bucket/out",
	}
	if err := memory.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(memory, scheduler.New(memory), nil, nil, nil)
	srv.AgentCommands = &scanAgentCommands{
		listing:  scanWorker{truncated: true},
		manifest: &agentv1.ListManifestResult{ShardCount: 0},
	}

	if _, err := srv.doScan(context.Background(), task); err != nil {
		t.Fatalf("doScan: %v", err)
	}
	waitScanManifest(t, srv, task.ID)
	stored, _ := memory.GetTask(task.ID)
	if stored.Status != model.TaskStatusFailed || stored.ManifestState != model.ManifestStateReverted {
		t.Fatalf("task = status %s state %q, want failed+reverted", stored.Status, stored.ManifestState)
	}
	if !strings.Contains(stored.LastError, "no manifest shards") {
		t.Fatalf("last_error = %q, want the no-shards reason", stored.LastError)
	}
}

// supersedeScanManifest replaces the running scan build's manifest with a
// newer import, as a user upload would. It runs while the build's command is
// in flight, so the producer still holds the old version.
func supersedeScanManifest(t *testing.T, st store.Store, taskID, source string) {
	t.Helper()
	current, ok := st.GetTask(taskID)
	if !ok {
		t.Fatalf("task %s not found", taskID)
	}
	current.ManifestVersion = "manifest_v2"
	current.ManifestSource = source
	current.ManifestState = model.ManifestStateListing
	current.ManifestShards = 0
	if err := st.UpdateTask(current); err != nil {
		t.Fatalf("supersede task: %v", err)
	}
}

// A scan build that loses to a newer import must not revert the successor:
// the listing error belongs to the superseded attempt, not to the task.
func TestScanManifestFailureDoesNotRevertSupersededImport(t *testing.T) {
	memory := store.NewMemory()
	task := &model.Task{
		ID: "task-scan-superseded", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestSource: manifestSourceScan,
		ManifestVersion: "manifest_v1", ManifestState: model.ManifestStateListing,
		TaskType: model.TaskTypeSync, FilterType: model.FilterFileList,
		SourceFS: "srcs3:bucket/videos",
	}
	if err := memory.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	commands := &scanAgentCommands{manifestErr: errors.New("listing connection lost")}
	commands.onManifest = func() {
		supersedeScanManifest(t, memory, task.ID, "srcs3:bucket/replacement.txt")
	}
	server := NewServer(memory, scheduler.New(memory), nil, nil, nil)
	server.AgentCommands = commands
	selection := &listWorkerSelection{Worker: &model.Worker{ID: "worker-1"}, FS: "srcs3:bucket/videos"}

	if err := server.runScanManifest(context.Background(), task, selection); err == nil {
		t.Fatal("runScanManifest returned nil, want the listing error")
	}
	stored, _ := memory.GetTask(task.ID)
	if stored.ManifestVersion != "manifest_v2" || stored.ManifestSource != "srcs3:bucket/replacement.txt" ||
		stored.ManifestState != model.ManifestStateListing || stored.Status != model.TaskStatusImporting {
		t.Fatalf("superseded scan build rewrote the successor: %+v", stored)
	}
}

// The same fence applies to the empty-source completion path: an old build
// that found no files must not complete a task a newer import now owns.
func TestEmptyScanManifestDoesNotCompleteSupersededImport(t *testing.T) {
	memory := store.NewMemory()
	task := &model.Task{
		ID: "task-scan-empty-superseded", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestSource: manifestSourceScan,
		ManifestVersion: "manifest_v1", ManifestState: model.ManifestStateListing,
		TaskType: model.TaskTypeSync, FilterType: model.FilterFileList,
		SourceFS: "srcs3:bucket/empty",
	}
	if err := memory.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	commands := &scanAgentCommands{manifestErr: errors.New(agentcontract.ListManifestEmptyMessage)}
	commands.onManifest = func() {
		supersedeScanManifest(t, memory, task.ID, "srcs3:bucket/replacement.txt")
	}
	server := NewServer(memory, scheduler.New(memory), nil, nil, nil)
	server.AgentCommands = commands
	selection := &listWorkerSelection{Worker: &model.Worker{ID: "worker-1"}, FS: "srcs3:bucket/empty"}

	if err := server.runScanManifest(context.Background(), task, selection); err != nil {
		t.Fatalf("runScanManifest: %v", err)
	}
	stored, _ := memory.GetTask(task.ID)
	if stored.ManifestVersion != "manifest_v2" || stored.ManifestSource != "srcs3:bucket/replacement.txt" ||
		stored.ManifestState != model.ManifestStateListing || stored.Status != model.TaskStatusImporting {
		t.Fatalf("superseded empty scan completed the successor: %+v", stored)
	}
}
