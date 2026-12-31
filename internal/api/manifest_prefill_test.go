package api

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/rclonemodel"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// Remote manifest split: file_list shards know their exact file count (Lines
// is the number of file paths the shard carries), so the shard is created
// with the denominator prefilled. dir_list Lines counts directories — those
// shards must keep the sampling semantics (TotalFiles stays 0).
func TestHandleManifestShardWrittenPrefillsFileListOnly(t *testing.T) {
	for _, tc := range []struct {
		name       string
		filterType model.FilterType
		lines      uint64
		wantTotal  int64
	}{
		{name: "file_list prefills lines", filterType: model.FilterFileList, lines: 12345, wantTotal: 12345},
		{name: "dir_list keeps sampling semantics", filterType: model.FilterDirList, lines: 40, wantTotal: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := store.NewMemory()
			task := &model.Task{
				ID: "task-remote-" + string(tc.filterType), Status: model.TaskStatusImporting,
				ManifestMode: true, ManifestVersion: "v1", FilterType: tc.filterType,
			}
			if err := st.CreateTask(task); err != nil {
				t.Fatal(err)
			}
			srv := &Server{Store: st, Hub: NewEventHub(nil, "")}

			srv.HandleManifestShardWritten(&agentv1.ManifestShardWritten{
				TaskId:          task.ID,
				ManifestVersion: task.ManifestVersion,
				ShardIndex:      3,
				Shard:           &agentv1.ManifestShard{Path: "s3:bucket/tmp/shard-000003.txt", Lines: tc.lines},
			})

			shard, ok := st.GetShard("task-remote-" + string(tc.filterType) + "-shard-000003")
			if !ok {
				t.Fatal("shard not created")
			}
			if shard.TotalFiles != tc.wantTotal {
				t.Fatalf("shard.TotalFiles = %d, want %d", shard.TotalFiles, tc.wantTotal)
			}
		})
	}
}

// scanWorker returns fixed ListTopLevel output for doScanDirList.
type scanWorker struct {
	dirs      []string
	files     []string
	truncated bool
}

func (w *scanWorker) ListTopLevel(context.Context, string, string) (rclonemodel.TopLevelListing, error) {
	r := w.topLevelResult()
	return rclonemodel.TopLevelListing{Directories: r.Directories, Files: r.Files, Truncated: r.Truncated}, nil
}

// topLevelResult is the listing as the Agent reports it on the wire, so it can
// back either the workerOperations seam or an AgentCommands stand-in.
func (w scanWorker) topLevelResult() struct {
	Directories []string `json:"directories"`
	Files       []string `json:"files"`
	Truncated   bool     `json:"truncated"`
} {
	dirs, files := w.dirs, w.files
	if dirs == nil {
		dirs = []string{}
	}
	if files == nil {
		files = []string{}
	}
	return struct {
		Directories []string `json:"directories"`
		Files       []string `json:"files"`
		Truncated   bool     `json:"truncated"`
	}{dirs, files, w.truncated}
}
func (w *scanWorker) Stat(context.Context, string, string) (*rclonemodel.ListItem, error) {
	return nil, nil
}
func (w *scanWorker) StatLocal(context.Context, string) (*agentv1.StatPathResult, error) {
	return nil, fmt.Errorf("scanWorker does not serve stat_local")
}
func (w *scanWorker) ReadFile(context.Context, string, string, int64) ([]byte, int64, bool, error) {
	return nil, 0, false, nil
}
func (w *scanWorker) QueryLocalMounts(context.Context, []string) (*agentv1.LocalMountsResult, error) {
	return &agentv1.LocalMountsResult{}, nil
}

// Directory tasks are not ManifestMode and get no manifestComplete gating, so
// prefilling only some shards (root files) would create a partial task-level
// denominator that the frontend fallback chain could read as complete work
// once SSE is lost. Neither the directory shards nor the root-file shards may
// be prefilled — scan tasks keep sampling semantics end to end.
func TestDoScanDirListDoesNotPrefillDenominators(t *testing.T) {
	st := store.NewMemory()
	if err := st.RegisterWorker(&model.Worker{
		ID: "worker-scan", Status: model.WorkerStatusOnline,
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
		ID: "task-dirscan", Owner: "alice", Status: model.TaskStatusRunning,
		FilterType: model.FilterDirList, SourceFS: "srcs3:bucket/",
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.workerOperationsFactory = func(*model.Worker) workerOperations {
		return &scanWorker{dirs: []string{"dir1/", "dir2/", "dir3/"}, files: []string{"root1.bin", "root2.bin"}}
	}

	summary, err := srv.doScanDirList(context.Background(), task)
	if err != nil {
		t.Fatal(err)
	}
	if summary.New != 5 {
		t.Fatalf("summary.New = %d, want 5 (3 dirs + 2 root files)", summary.New)
	}
	shards := st.ListShardsByTask(task.ID)
	// 3 dir shards (DirsPerShard defaults to 1) + 1 root-file shard (both
	// root files fit the default FilesPerShard batch).
	if len(shards) != 4 {
		t.Fatalf("stored %d shards, want 4", len(shards))
	}
	for _, shard := range shards {
		if len(shard.Dirs) > 0 && shard.TotalFiles != 0 {
			t.Fatalf("dir shard %s prefilled TotalFiles = %d, want 0", shard.ID, shard.TotalFiles)
		}
		if len(shard.Paths) > 0 && shard.TotalFiles != 0 {
			t.Fatalf("root-file shard %s prefilled TotalFiles = %d, want 0 (partial task denominator)", shard.ID, shard.TotalFiles)
		}
	}
}

// Plain file_list scan tasks (explicit FilterPaths, no manifest import)
// shard the exact list, so len(batch) is the precise denominator — same
// prefill contract as the manifest-import paths. Without it the task would
// fall back to rclone's rolling file denominator (byte-first pct, early
// 100%, mid-run regressions).
func TestDoScanFileListPrefillsExactDenominator(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-fl-scan", Owner: "o", Status: model.TaskStatusRunning,
		FilterType:  model.FilterFileList,
		FilterPaths: []string{"/a/f1", "/a/f2", "/b/f3"},
		// Small batch so the run covers multiple shards.
		FilesPerShard: 2,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	summary, err := srv.doScanFileList(context.Background(), task)
	if err != nil {
		t.Fatal(err)
	}
	if summary.New != 3 {
		t.Fatalf("summary.New = %d, want 3", summary.New)
	}
	shards := st.ListShardsByTask(task.ID)
	// 3 files with batch size 2 → shards of 2 + 1.
	if len(shards) != 2 {
		t.Fatalf("stored %d shards, want 2", len(shards))
	}
	var total int64
	for _, shard := range shards {
		if shard.TotalFiles != int64(len(shard.Paths)) {
			t.Fatalf("shard %s: TotalFiles = %d, want %d (exact FilterPaths batch)", shard.ID, shard.TotalFiles, len(shard.Paths))
		}
		total += shard.TotalFiles
	}
	if total != 3 {
		t.Fatalf("prefilled total = %d, want 3", total)
	}
}

// A sync task whose source root exceeds the listing cap must produce a shard
// plan from a manifest, not a single whole-root shard: every generated shard
// carries a ManifestPath so it can be dispatched to any Worker in parallel.
func TestDoScanDirListTruncatedSyncProducesManifestShards(t *testing.T) {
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
		ID: "task-sync-truncated", Owner: "alice", Status: model.TaskStatusRunning,
		TaskType: model.TaskTypeSync, FilterType: model.FilterDirList,
		SourceFS: "srcs3:bucket/videos", DestinationFS: "srcs3:bucket/out",
		FilesPerShard: 2,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}

	manifestResult := &agentv1.ListManifestResult{
		ManifestVersion: "v1", ManifestChecksum: "abc", TotalLines: 3,
		ShardCount: 2, CommitMarker: "/worker/sync-tasks/task-sync-truncated/manifests/v1/_COMMITTED.json",
		Shards: []*agentv1.ManifestShard{
			{Path: "/worker/sync-tasks/task-sync-truncated/manifests/v1/part-000001.txt", Lines: 2, Bytes: 40},
			{Path: "/worker/sync-tasks/task-sync-truncated/manifests/v1/part-000002.txt", Lines: 1, Bytes: 20},
		},
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	// Configuring AgentCommands makes the scan reach the Worker through
	// agentWorker, which decodes the wire result of each command, not through
	// workerOperationsFactory. Answer both commands here: the listing reports
	// the truncation, and the manifest build returns the prepared split.
	srv.AgentCommands = &scanAgentCommands{listing: scanWorker{truncated: true}, manifest: manifestResult}

	if _, err := srv.doScanDirList(context.Background(), task); err != nil {
		t.Fatalf("truncated sync listing must degrade into a manifest, not fail: %v", err)
	}
	// The manifest is built in the background; wait for it to commit.
	waitScanManifest(t, srv, task.ID)
	shards := st.ListShardsByTask(task.ID)
	if len(shards) != 2 {
		t.Fatalf("stored %d shards, want 2", len(shards))
	}
	for _, shard := range shards {
		if shard.ManifestPath == "" {
			t.Fatalf("shard %s must carry a ManifestPath so any Worker can read it", shard.ID)
		}
	}
	stored, ok := st.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found")
	}
	if !stored.ManifestMode || stored.ManifestSource != manifestSourceScan {
		t.Fatalf("task must switch to a scan manifest: mode=%t source=%q", stored.ManifestMode, stored.ManifestSource)
	}
	if stored.FilterType != model.FilterFileList {
		t.Fatalf("FilterType = %s, want file_list so shards use --files-from-raw", stored.FilterType)
	}
	if stored.Status != model.TaskStatusRunning {
		t.Fatalf("Status = %s, want running once the listing committed", stored.Status)
	}
	if stored.ManifestShards != 2 {
		t.Fatalf("ManifestShards = %d, want 2", stored.ManifestShards)
	}
}

// Only sync has a full manifest path in its transfer command. landing
// (StartMove) has no staging field and insight (StartSize) has no manifest
// field at all, so both keep the single whole-root shard.
func TestDoScanDirListTruncatedNonSyncKeepsWholeRootShard(t *testing.T) {
	for _, taskType := range []model.TaskType{model.TaskTypeLanding, model.TaskTypeInsight} {
		t.Run(string(taskType), func(t *testing.T) {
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
				ID: "task-" + string(taskType) + "-truncated", Owner: "alice",
				Status: model.TaskStatusRunning, TaskType: taskType,
				FilterType: model.FilterDirList, SourceFS: "srcs3:bucket/videos",
			}
			if err := st.CreateTask(task); err != nil {
				t.Fatal(err)
			}
			srv := NewServer(st, scheduler.New(st), nil, nil, nil)
			srv.workerOperationsFactory = func(*model.Worker) workerOperations {
				return &scanWorker{truncated: true}
			}

			summary, err := srv.doScanDirList(context.Background(), task)
			if err != nil {
				t.Fatalf("truncated listing must degrade, not fail: %v", err)
			}
			if summary.New != 1 {
				t.Fatalf("summary.New = %d, want 1 whole-root shard", summary.New)
			}
			shards := st.ListShardsByTask(task.ID)
			if len(shards) != 1 {
				t.Fatalf("stored %d shards, want 1", len(shards))
			}
			if len(shards[0].Dirs) != 0 || len(shards[0].Paths) != 0 || shards[0].ManifestPath != "" {
				t.Fatalf("whole-root shard must carry no filter: dirs=%v paths=%d manifest=%q",
					shards[0].Dirs, len(shards[0].Paths), shards[0].ManifestPath)
			}
			if shards[0].PathPrefix != "" {
				t.Fatalf("whole-root shard PathPrefix = %q, want \"\" (the source root)", shards[0].PathPrefix)
			}
		})
	}
}

// A rescan sees FilterType already rewritten to file_list by the first run.
// Capturing ListFirstType from it unconditionally would overwrite the user's
// original dir_list selection with file_list, so the second build must only
// capture it when it is still unset — and must still produce shards.
func TestProduceScanManifestRescanKeepsOriginalFilterType(t *testing.T) {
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
		ID: "task-rescan", Owner: "alice", Status: model.TaskStatusRunning,
		TaskType: model.TaskTypeSync, FilterType: model.FilterDirList,
		SourceFS: "srcs3:bucket/videos", DestinationFS: "srcs3:bucket/out",
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	manifestResult := &agentv1.ListManifestResult{
		ManifestVersion: "v1", ManifestChecksum: "abc", TotalLines: 2,
		ShardCount: 1, CommitMarker: "/worker/sync-tasks/task-rescan/manifests/v1/_COMMITTED.json",
		Shards: []*agentv1.ManifestShard{
			{Path: "/worker/sync-tasks/task-rescan/manifests/v1/part-000001.txt", Lines: 2, Bytes: 40},
		},
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.AgentCommands = &scanAgentCommands{listing: scanWorker{truncated: true}, manifest: manifestResult}

	for run := 1; run <= 2; run++ {
		stored, ok := st.GetTask(task.ID)
		if !ok {
			t.Fatal("task not found")
		}
		if run == 2 {
			if err := st.DeleteShardsByTask(task.ID); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := srv.doScanDirList(context.Background(), stored); err != nil {
			t.Fatalf("run %d: %v", run, err)
		}
		waitScanManifest(t, srv, task.ID)
		reloaded, ok := st.GetTask(task.ID)
		if !ok {
			t.Fatal("task not found")
		}
		if reloaded.ListFirstType != model.FilterDirList {
			t.Fatalf("run %d: ListFirstType = %q, want the original dir_list kept", run, reloaded.ListFirstType)
		}
		if reloaded.FilterType != model.FilterFileList {
			t.Fatalf("run %d: FilterType = %s, want file_list", run, reloaded.FilterType)
		}
		if shards := st.ListShardsByTask(task.ID); len(shards) != 1 {
			t.Fatalf("run %d: stored %d shards, want 1", run, len(shards))
		}
	}
}

// scanAgentCommands stands in for the Agent command gateway: it answers the
// top-level listing with listing's sample and every other command with
// manifest. When manifestErr is set, every non-listing command fails with it.
// When manifest is nil, the remaining commands get an empty result.
type scanAgentCommands struct {
	listing     scanWorker
	manifest    *agentv1.ListManifestResult
	manifestErr error
	// onManifest runs while the manifest build is in flight, before its
	// result/error is returned. It lets a test create part shards exactly as
	// manifest_shard_written events would have before a mid-build failure.
	onManifest func()
	// onManifestCtx runs with the build's context, so a test can hold the build
	// open or observe its cancellation.
	onManifestCtx func(context.Context)

	mu            sync.Mutex
	build         *agentv1.BuildListManifest
	buildDeadline time.Time
}

// lastBuild returns the most recent BuildListManifest and its context deadline.
func (c *scanAgentCommands) lastBuild() (*agentv1.BuildListManifest, time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.build, c.buildDeadline
}

func (c *scanAgentCommands) Execute(ctx context.Context, _ string, _ string, commandType string, command *agentv1.Command) (store.AgentCommandOutcome, error) {
	var payload any
	if command.GetStartListTopLevel() != nil {
		payload = c.listing.topLevelResult()
	} else {
		if build := command.GetBuildListManifest(); build != nil {
			deadline, _ := ctx.Deadline()
			c.mu.Lock()
			c.build, c.buildDeadline = build, deadline
			c.mu.Unlock()
		}
		if c.onManifest != nil {
			c.onManifest()
		}
		if c.onManifestCtx != nil && command.GetBuildListManifest() != nil {
			c.onManifestCtx(ctx)
			if err := ctx.Err(); err != nil {
				return store.AgentCommandOutcome{}, err
			}
		}
		if c.manifestErr != nil {
			return store.AgentCommandOutcome{}, c.manifestErr
		}
		payload = c.manifest
	}
	if payload == nil {
		return store.AgentCommandOutcome{Status: agentcontract.CommandCompleted, Complete: true, ResultType: commandType, ResultData: []byte("null")}, nil
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return store.AgentCommandOutcome{}, err
	}
	return store.AgentCommandOutcome{Status: agentcontract.CommandCompleted, Complete: true, ResultType: commandType, ResultData: data}, nil
}
