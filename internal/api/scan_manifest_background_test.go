package api

import (
	"context"
	"errors"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// waitScanManifest blocks until the background manifest build of taskID has
// fully exited (its registry entry is removed after every store write).
func waitScanManifest(t *testing.T, srv *Server, taskID string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for srv.hasManifestImport(taskID) {
		if time.Now().After(deadline) {
			t.Fatalf("scan manifest for task %s is still running", taskID)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func newTruncatedScanFixture(t *testing.T, taskID string, filesPerShard int) (*store.Memory, *model.Task) {
	t.Helper()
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
	task := &model.Task{
		ID: taskID, Owner: "alice", Status: model.TaskStatusRunning,
		TaskType: model.TaskTypeSync, FilterType: model.FilterDirList,
		SourceFS: "srcs3:bucket/videos", DestinationFS: "srcs3:bucket/out",
		FilesPerShard: filesPerShard,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	return st, task
}

func oneShardManifest(taskID string) *agentv1.ListManifestResult {
	dir := "/worker/sync-tasks/" + taskID + "/manifests/v1/"
	return &agentv1.ListManifestResult{
		ManifestVersion: "v1", ManifestChecksum: "abc", TotalLines: 2,
		ShardCount: 1, CommitMarker: dir + "_COMMITTED.json",
		Shards: []*agentv1.ManifestShard{{Path: dir + "part-000001.txt", Lines: 2, Bytes: 40}},
	}
}

// Listing a huge root takes hours, far past the scan budget, so the manifest
// build must not run inside the scan: the scan returns as soon as the task is
// importing, the build keeps going after the scan's context ends, and it runs
// under its own long budget.
func TestProduceScanManifestRunsInBackground(t *testing.T) {
	st, task := newTruncatedScanFixture(t, "task-bg", 0)
	release := make(chan struct{})
	commands := &scanAgentCommands{
		listing:  scanWorker{truncated: true},
		manifest: oneShardManifest(task.ID),
		onManifestCtx: func(context.Context) {
			<-release
		},
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.AgentCommands = commands

	scanCtx, cancelScan := context.WithTimeout(context.Background(), time.Minute)
	if _, err := srv.doScanDirList(scanCtx, task); err != nil {
		t.Fatal(err)
	}
	if stored, _ := st.GetTask(task.ID); stored.Status != model.TaskStatusImporting {
		t.Fatalf("status after the scan returned = %s, want importing while the build runs", stored.Status)
	}
	// The scan's budget ending must not stop the build.
	cancelScan()
	close(release)
	waitScanManifest(t, srv, task.ID)

	stored, _ := st.GetTask(task.ID)
	if stored.Status != model.TaskStatusRunning || stored.ManifestState != model.ManifestStateCommitted {
		t.Fatalf("task = status %s state %q, want running+committed", stored.Status, stored.ManifestState)
	}
	if shards := st.ListShardsByTask(task.ID); len(shards) != 1 {
		t.Fatalf("stored %d shards, want 1 manifest part", len(shards))
	}
	build, deadline := commands.lastBuild()
	if build.GetEntriesPerShard() != scanManifestEntriesPerShard {
		t.Fatalf("entries_per_shard = %d, want the scan default %d", build.GetEntriesPerShard(), scanManifestEntriesPerShard)
	}
	if remaining := time.Until(deadline); remaining < 23*time.Hour {
		t.Fatalf("build budget = %s, want the long manifest budget, not the scan's", remaining)
	}
}

// An explicit files_per_shard still decides the part size.
func TestProduceScanManifestHonorsFilesPerShard(t *testing.T) {
	st, task := newTruncatedScanFixture(t, "task-parts", 7)
	commands := &scanAgentCommands{listing: scanWorker{truncated: true}, manifest: oneShardManifest(task.ID)}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.AgentCommands = commands

	if _, err := srv.doScanDirList(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	waitScanManifest(t, srv, task.ID)
	if build, _ := commands.lastBuild(); build.GetEntriesPerShard() != 7 {
		t.Fatalf("entries_per_shard = %d, want the task's 7", build.GetEntriesPerShard())
	}
}

// A source with no files has nothing to copy: the scan completes, exactly like
// an empty directory scan, instead of failing and fencing the task.
func TestProduceScanManifestEmptySourceCompletes(t *testing.T) {
	st, task := newTruncatedScanFixture(t, "task-empty", 0)
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.AgentCommands = &scanAgentCommands{
		listing:     scanWorker{truncated: true},
		manifestErr: errors.New("Agent command build_list_manifest failed: " + agentcontract.ListManifestEmptyMessage),
	}

	if _, err := srv.doScanDirList(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	waitScanManifest(t, srv, task.ID)

	stored, _ := st.GetTask(task.ID)
	if stored.Status != model.TaskStatusCompleted || stored.LastError != "" {
		t.Fatalf("task = status %s last_error %q, want completed", stored.Status, stored.LastError)
	}
	if stored.ManifestMode || stored.ManifestState != model.ManifestStateNone {
		t.Fatalf("manifest = mode %t state %q, want the manifest switch undone", stored.ManifestMode, stored.ManifestState)
	}
	if stored.FilterType != model.FilterDirList || stored.ListFirstType != "" {
		t.Fatalf("filter = %s list_first=%q, want the original dir_list restored", stored.FilterType, stored.ListFirstType)
	}
}

// Cancel and delete stop the build through the registry. That owner decides
// the task's outcome, so the build must exit without reverting it.
func TestProduceScanManifestCancelLeavesTaskToCanceler(t *testing.T) {
	st, task := newTruncatedScanFixture(t, "task-cancel", 0)
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.AgentCommands = &scanAgentCommands{
		listing:       scanWorker{truncated: true},
		onManifestCtx: func(ctx context.Context) { <-ctx.Done() },
	}

	if _, err := srv.doScanDirList(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	stored, _ := st.GetTask(task.ID)
	stored.Status = model.TaskStatusCanceling
	if err := st.UpdateTask(stored); err != nil {
		t.Fatal(err)
	}
	srv.cancelAndWaitManifestImport(task.ID)
	waitScanManifest(t, srv, task.ID)

	after, _ := st.GetTask(task.ID)
	if after.Status != model.TaskStatusCanceling || after.ManifestState == model.ManifestStateReverted {
		t.Fatalf("task = status %s state %q, want it left to the canceler", after.Status, after.ManifestState)
	}
}
