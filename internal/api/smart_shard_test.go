package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/config"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func smartShardTestSettings() config.SmartShardSettings {
	return config.SmartShardSettings{
		Enabled:             true,
		MinFiles:            2,
		TargetBytesPerShard: 1000,
		MaxShards:           100,
		SampleSize:          2048,
		MeasureTimeout:      5_000_000_000,
	}
}

func newSmartShardTestServer(t *testing.T, task *model.Task, measure func(context.Context, *model.Worker, *agentv1.MeasureSourceSize) (*agentv1.MeasureSourceSizeResult, error)) *Server {
	t.Helper()
	st := store.NewMemory()
	if err := st.RegisterWorker(&model.Worker{
		ID: "worker-smart", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
		AgentCapabilities: []string{"measure_source_size_v2", "split_manifest_plan"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRemote(&model.Remote{ID: "remote-src", Name: "srcs3", Type: "s3", Params: map[string]string{}}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.SetSmartShardSettings(smartShardTestSettings())
	srv.smartShardMeasure = measure
	return srv
}

func hundredBytesPerFile(_ context.Context, _ *model.Worker, req *agentv1.MeasureSourceSize) (*agentv1.MeasureSourceSizeResult, error) {
	return &agentv1.MeasureSourceSizeResult{
		SourceFileCount:  uint64(len(req.GetSelectionPaths())),
		SourceTotalBytes: uint64(len(req.GetSelectionPaths()) * 100),
		ReadableEntries:  uint64(len(req.GetSelectionPaths())),
		SampledBytes:     uint64(len(req.GetSelectionPaths()) * 100),
		DirsKnown:        true,
	}, nil
}

func TestSmartShardGate(t *testing.T) {
	srv := &Server{}
	task := &model.Task{ID: "t", TaskType: model.TaskTypeSync, FilterType: model.FilterFileList}

	if proceed, outcome, _ := srv.smartShardGate(task, model.FilterFileList); proceed || outcome != "" {
		t.Fatalf("not opted in = %v/%q, want silent", proceed, outcome)
	}
	task.CapacitySharding = true
	if proceed, outcome, _ := srv.smartShardGate(task, model.FilterFileList); !proceed || outcome != "" {
		t.Fatalf("opted in = %v/%q, want proceed", proceed, outcome)
	}
	srv.SetSmartShardSettings(config.SmartShardSettings{
		Enabled: false, MinFiles: 2, TargetBytesPerShard: 1000, MaxShards: 100, SampleSize: 2048,
	})
	if proceed, outcome, _ := srv.smartShardGate(task, model.FilterFileList); proceed || outcome != "disabled" {
		t.Fatalf("global off = %v/%q, want disabled outcome", proceed, outcome)
	}
	srv.SetSmartShardSettings(smartShardTestSettings())
	task.FilesPerShard = 500000
	if proceed, outcome, _ := srv.smartShardGate(task, model.FilterFileList); proceed || outcome != "skipped_user_override" {
		t.Fatalf("explicit batch = %v/%q, want skipped_user_override", proceed, outcome)
	}
}

func TestPlanInlineShardsUsesMeasuredCapacity(t *testing.T) {
	task := &model.Task{
		ID: "task-inline-plan", Owner: "alice", TaskType: model.TaskTypeSync,
		FilterType: model.FilterFileList, SourceFS: "srcs3:bucket/",
		Status: model.TaskStatusRunning, CapacitySharding: true,
	}
	for i := 0; i < 100; i++ {
		task.FilterPaths = append(task.FilterPaths, fmt.Sprintf("f%03d.bin", i))
	}
	srv := newSmartShardTestServer(t, task, hundredBytesPerFile)

	// 100 files x 100 bytes, target 1000 -> 10 entries per shard.
	if got := srv.planInlineShards(context.Background(), task); got != 10 {
		t.Fatalf("files_per_shard = %d, want 10", got)
	}
}

func TestPlanInlineShardsLargeSimilarList(t *testing.T) {
	const files = 100_000
	const mean = int64(1) << 30 // every file 1 GiB, total ~97.7 TiB
	task := &model.Task{
		ID: "task-large-similar", Owner: "alice", TaskType: model.TaskTypeSync,
		FilterType: model.FilterFileList, SourceFS: "srcs3:bucket/",
		Status: model.TaskStatusRunning, CapacitySharding: true,
	}
	task.FilterPaths = make([]string, files)
	for i := range task.FilterPaths {
		task.FilterPaths[i] = fmt.Sprintf("data/%07d.bin", i)
	}
	srv := newSmartShardTestServer(t, task, func(_ context.Context, _ *model.Worker, req *agentv1.MeasureSourceSize) (*agentv1.MeasureSourceSizeResult, error) {
		return &agentv1.MeasureSourceSizeResult{
			ReadableEntries: uint64(len(req.GetSelectionPaths())),
			SampledBytes:    uint64(len(req.GetSelectionPaths())) * uint64(mean),
			DirsKnown:       true,
		}, nil
	})
	srv.SetSmartShardSettings(config.SmartShardSettings{
		Enabled: true, MinFiles: 2,
		TargetBytesPerShard: config.DefaultSmartShardTargetBytesPerShard,
		MaxShards:           config.DefaultSmartShardMaxShards,
		SampleSize:          config.DefaultSmartShardSampleSize,
		MeasureTimeout:      config.DefaultSmartShardMeasureTimeout,
	})
	// 400 GiB target / 1 GiB mean = 400 files per shard; 100k / 400 = 250.
	if got := srv.planInlineShards(context.Background(), task); got != 400 {
		t.Fatalf("files_per_shard = %d, want 400", got)
	}
}

func TestPlanInlineShardsStaysDefaultWhenNotOptedIn(t *testing.T) {
	task := &model.Task{
		ID: "task-inline-default", Owner: "alice", TaskType: model.TaskTypeSync,
		FilterType: model.FilterFileList, SourceFS: "srcs3:bucket/",
		Status: model.TaskStatusRunning,
	}
	task.FilterPaths = []string{"a", "b", "c"}
	called := false
	srv := newSmartShardTestServer(t, task, func(context.Context, *model.Worker, *agentv1.MeasureSourceSize) (*agentv1.MeasureSourceSizeResult, error) {
		called = true
		return nil, nil
	})
	if got := srv.planInlineShards(context.Background(), task); got != 0 {
		t.Fatalf("files_per_shard = %d, want 0", got)
	}
	if called {
		t.Fatal("measure command should not run for a task that did not opt in")
	}
}

func TestPlanUploadedManifestUsesMeasuredCapacity(t *testing.T) {
	task := &model.Task{
		ID: "task-upload-plan", Owner: "alice", TaskType: model.TaskTypeSync,
		FilterType: model.FilterFileList, SourceFS: "srcs3:bucket/",
		Status: model.TaskStatusRunning, CapacitySharding: true,
	}
	srv := newSmartShardTestServer(t, task, hundredBytesPerFile)

	var lines []string
	for i := 0; i < 100; i++ {
		lines = append(lines, fmt.Sprintf("f%03d.bin", i))
	}
	body := "\n# comment\n" + strings.Join(lines, "\n") + "\n/outside/ignored.bin\n"
	path := filepath.Join(t.TempDir(), "manifest.txt")
	if err := os.WriteFile(path, []byte(body), 0o640); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if got := srv.planUploadedManifest(context.Background(), task,
		file, srv.sourceFilterRoot(task.SourceFS), model.FilterFileList); got != 10 {
		t.Fatalf("files_per_shard = %d, want 10", got)
	}
}

// The archive upload can unlink the temp file before the import plans it, so
// planning must read the caller's open descriptor. A reopen by path would see
// ENOENT here and silently fall back to even sharding.
func TestPlanUploadedManifestReadsOpenDescriptor(t *testing.T) {
	task := &model.Task{
		ID: "task-upload-plan-unlinked", Owner: "alice", TaskType: model.TaskTypeSync,
		FilterType: model.FilterFileList, SourceFS: "srcs3:bucket/",
		Status: model.TaskStatusRunning, CapacitySharding: true,
	}
	srv := newSmartShardTestServer(t, task, hundredBytesPerFile)

	var lines []string
	for i := 0; i < 100; i++ {
		lines = append(lines, fmt.Sprintf("f%03d.bin", i))
	}
	body := "\n# comment\n" + strings.Join(lines, "\n") + "\n/outside/ignored.bin\n"
	path := filepath.Join(t.TempDir(), "manifest.txt")
	if err := os.WriteFile(path, []byte(body), 0o640); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if got := srv.planUploadedManifest(context.Background(), task,
		file, srv.sourceFilterRoot(task.SourceFS), model.FilterFileList); got != 10 {
		t.Fatalf("files_per_shard = %d, want 10", got)
	}
}

// These are the exact totals from the two real Lance manifests the planner was
// evaluated against. They are deliberately heavy-tailed (~5 CV): most bytes sit
// in a few hundred files that are individually larger than the 400 GiB target.
func TestPlanMatchesRealLanceManifests(t *testing.T) {
	settings := config.SmartShardSettings{
		Enabled:             true,
		MinFiles:            config.DefaultSmartShardMinFiles,
		TargetBytesPerShard: config.DefaultSmartShardTargetBytesPerShard,
		MaxShards:           config.DefaultSmartShardMaxShards,
		SampleSize:          config.DefaultSmartShardSampleSize,
		MeasureTimeout:      config.DefaultSmartShardMeasureTimeout,
	}
	for _, tc := range []struct {
		name       string
		files      int
		totalBytes int64
		wantPer    int
		wantShards int
	}{
		{"lance-file-size", 6791, 112007582520281, 27, 252},
		{"lance-file-size2", 5978, 115533297336750, 23, 260},
	} {
		t.Run(tc.name, func(t *testing.T) {
			per, shards := agentcontract.PlanFilesPerShard(tc.files, tc.totalBytes,
				settings.TargetBytesPerShard, settings.MaxShards)
			if per != tc.wantPer || shards != tc.wantShards {
				t.Fatalf("formula = %d files/%d shards, want %d/%d", per, shards, tc.wantPer, tc.wantShards)
			}

			task := &model.Task{
				ID: "task-" + tc.name, Owner: "alice", TaskType: model.TaskTypeSync,
				FilterType: model.FilterFileList, SourceFS: "srcs3:bucket/",
				Status: model.TaskStatusRunning, CapacitySharding: true,
			}
			task.FilterPaths = make([]string, tc.files)
			for i := range task.FilterPaths {
				task.FilterPaths[i] = fmt.Sprintf("data/%06d.lance", i)
			}
			// A reservoir of K entries has exactly this mean when the list's
			// total is tc.totalBytes; the fake measurer returns it directly.
			sampleBytes := tc.totalBytes * int64(settings.SampleSize) / int64(tc.files)
			srv := newSmartShardTestServer(t, task, func(_ context.Context, _ *model.Worker, req *agentv1.MeasureSourceSize) (*agentv1.MeasureSourceSizeResult, error) {
				return &agentv1.MeasureSourceSizeResult{
					ReadableEntries: uint64(len(req.GetSelectionPaths())),
					SampledBytes:    uint64(sampleBytes),
					DirsKnown:       true,
				}, nil
			})
			srv.SetSmartShardSettings(settings)
			if got := srv.planInlineShards(context.Background(), task); got != tc.wantPer {
				t.Fatalf("planInlineShards = %d, want %d", got, tc.wantPer)
			}
		})
	}
}

// An unopted task's SplitManifest must keep the user's files_per_shard. Every
// non-planning outcome returns zero, and a zero here would silently switch the
// Agent to its 500,000 default.
func TestSplitRequestKeepsUserEntriesPerShardWhenNotOptedIn(t *testing.T) {
	task := &model.Task{
		ID: "task-off-split", Owner: "alice", TaskType: model.TaskTypeSync,
		FilterType: model.FilterFileList, SourceFS: "srcs3:bucket/",
		FilesPerShard: 1000, Status: model.TaskStatusRunning,
	}
	srv := newSmartShardTestServer(t, task, hundredBytesPerFile)
	selection := &listWorkerSelection{Worker: &model.Worker{ID: "worker-smart"}, FS: "srcs3:bucket/"}

	request, planRequested := srv.buildManifestSplitRequest(context.Background(), task, selection,
		"srcs3:bucket", "list.txt", "", model.FilterFileList, "v1", task.FilesPerShard, "")
	if planRequested {
		t.Fatal("an unopted task must not request a plan")
	}
	if request.GetEntriesPerShard() != 1000 {
		t.Fatalf("entries_per_shard = %d, want the user's 1000", request.GetEntriesPerShard())
	}
	if request.GetSourceFs() != "" || request.GetTargetBytesPerShard() != 0 {
		t.Fatalf("unexpected plan fields: source_fs=%q target=%d",
			request.GetSourceFs(), request.GetTargetBytesPerShard())
	}
}

func TestCapacityShardingRequiresFileList(t *testing.T) {
	mem := store.NewMemory()
	srv := NewServer(mem, scheduler.New(mem), nil, nil, nil)
	owner := &auth.User{Username: "owner"}
	for _, filterType := range []string{"", "all", "dir_list"} {
		t.Run("reject-"+filterType, func(t *testing.T) {
			_, aerr := srv.buildAndCreateTask(context.Background(), owner, createTaskRequest{
				TaskType: "sync", Name: "bad capacity", SourceFS: "source:/src",
				DestinationFS: "destination:/dst", FilterType: filterType, CapacitySharding: true,
			})
			var apiErr *apiError
			if !errors.As(aerr, &apiErr) || apiErr.status != http.StatusBadRequest {
				t.Fatalf("error = %v, want 400", aerr)
			}
		})
	}
	if _, aerr := srv.buildAndCreateTask(context.Background(), owner, createTaskRequest{
		TaskType: "sync", Name: "good capacity", SourceFS: "source:/src",
		DestinationFS: "destination:/dst", FilterType: "file_list",
		FilterPaths: []string{"a.bin"}, CapacitySharding: true,
	}); aerr != nil {
		t.Fatalf("file_list task rejected: %v", aerr)
	}
}

func TestMeasureCandidatesFilterCapability(t *testing.T) {
	task := &model.Task{
		ID: "task-candidates", Owner: "alice", TaskType: model.TaskTypeSync,
		FilterType: model.FilterFileList, SourceFS: "srcs3:bucket/",
		Status: model.TaskStatusRunning, CapacitySharding: true,
	}
	srv := newSmartShardTestServer(t, task, hundredBytesPerFile)
	if err := srv.Store.RegisterWorker(&model.Worker{
		ID: "worker-old", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}); err != nil {
		t.Fatal(err)
	}
	candidates := srv.measureCandidates(task, 0)
	if len(candidates) != 1 || candidates[0].ID != "worker-smart" {
		t.Fatalf("candidates = %v, want only worker-smart", candidateIDs(candidates))
	}
}

func TestMeasureCandidatesPreferSourceRegion(t *testing.T) {
	mem := store.NewMemory()
	if err := mem.RegisterWorker(&model.Worker{
		ID: "worker-same-region", Status: model.WorkerStatusOnline, Region: "region-a",
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
		AgentCapabilities: []string{"measure_source_size_v2"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := mem.RegisterWorker(&model.Worker{
		ID: "worker-other-region", Status: model.WorkerStatusOnline, Region: "region-b",
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
		AgentCapabilities: []string{"measure_source_size_v2"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := mem.CreateRemote(&model.Remote{
		ID: "remote-a", Name: "srcs3", Type: "s3",
		Params: map[string]string{dmRegionParamKey: "region-a"},
	}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(mem, scheduler.New(mem), nil, nil, nil)
	task := &model.Task{ID: "task-region", TaskType: model.TaskTypeSync, SourceFS: "srcs3:bucket/"}

	candidates := srv.measureCandidates(task, 0)
	if len(candidates) != 1 || candidates[0].ID != "worker-same-region" {
		t.Fatalf("candidates = %v, want only the source-region Worker", candidateIDs(candidates))
	}
}

func TestMeasureCandidatesFallsBackToDestinationRegion(t *testing.T) {
	mem := store.NewMemory()
	for _, worker := range []*model.Worker{
		{ID: "worker-b", Status: model.WorkerStatusOnline, Region: "region-b",
			ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
			AgentCapabilities: []string{"measure_source_size_v2"}},
		{ID: "worker-c", Status: model.WorkerStatusOnline, Region: "region-c",
			ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
			AgentCapabilities: []string{"measure_source_size_v2"}},
	} {
		if err := mem.RegisterWorker(worker); err != nil {
			t.Fatal(err)
		}
	}
	if err := mem.CreateRemote(&model.Remote{ID: "src", Name: "srcs3", Type: "s3",
		Params: map[string]string{dmRegionParamKey: "region-a"}}); err != nil {
		t.Fatal(err)
	}
	if err := mem.CreateRemote(&model.Remote{ID: "dst", Name: "dsts3", Type: "s3",
		Params: map[string]string{dmRegionParamKey: "region-b"}}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(mem, scheduler.New(mem), nil, nil, nil)
	task := &model.Task{ID: "task-region-fallback", TaskType: model.TaskTypeSync,
		SourceFS: "srcs3:bucket/", DestinationFS: "dsts3:bucket/"}

	candidates := srv.measureCandidates(task, 0)
	if len(candidates) != 1 || candidates[0].ID != "worker-b" {
		t.Fatalf("candidates = %v, want only the destination-region Worker", candidateIDs(candidates))
	}
}

// When the source region has no Worker, a local source falls back to the
// destination region, not to an arbitrary unrelated region.
func TestMeasureCandidatesLocalSourceFallsBackToDestinationRegion(t *testing.T) {
	mem := store.NewMemory()
	for _, worker := range []*model.Worker{
		{ID: "worker-dest", Status: model.WorkerStatusOnline, Region: "region-b",
			ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
			AgentCapabilities: []string{"measure_source_size_v2"}},
		{ID: "worker-other", Status: model.WorkerStatusOnline, Region: "region-c",
			ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
			AgentCapabilities: []string{"measure_source_size_v2"}},
	} {
		if err := mem.RegisterWorker(worker); err != nil {
			t.Fatal(err)
		}
	}
	for _, remote := range []*model.Remote{
		{ID: "src", Name: "vepfs", Type: "local",
			Params: map[string]string{dmRegionParamKey: "region-a", "sftp_enabled": "true"}},
		{ID: "dst", Name: "dsts3", Type: "s3",
			Params: map[string]string{dmRegionParamKey: "region-b"}},
	} {
		if err := mem.CreateRemote(remote); err != nil {
			t.Fatal(err)
		}
	}
	srv := NewServer(mem, scheduler.New(mem), nil, nil, nil)
	task := &model.Task{ID: "task-local-dest", TaskType: model.TaskTypeSync,
		SourceFS: "vepfs:data/", DestinationFS: "dsts3:bucket/"}

	candidates := srv.measureCandidates(task, 0)
	if len(candidates) != 1 || candidates[0].ID != "worker-dest" {
		t.Fatalf("candidates = %v, want only the destination-region Worker", candidateIDs(candidates))
	}
}

// A local source is measured through the mount; with no destination region to
// fall back to, an unrelated region is excluded even though SFTP makes it
// technically reachable.
func TestMeasureCandidatesLocalSourceStaysInRegion(t *testing.T) {
	mem := store.NewMemory()
	for _, worker := range []*model.Worker{
		{ID: "worker-a", Status: model.WorkerStatusOnline, Region: "region-a",
			ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
			AgentCapabilities: []string{"measure_source_size_v2"}},
		{ID: "worker-b", Status: model.WorkerStatusOnline, Region: "region-b",
			ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
			AgentCapabilities: []string{"measure_source_size_v2"}},
	} {
		if err := mem.RegisterWorker(worker); err != nil {
			t.Fatal(err)
		}
	}
	if err := mem.CreateRemote(&model.Remote{ID: "src", Name: "vepfs", Type: "local",
		Params: map[string]string{dmRegionParamKey: "region-a", "sftp_enabled": "true"}}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(mem, scheduler.New(mem), nil, nil, nil)
	task := &model.Task{ID: "task-local-region", TaskType: model.TaskTypeSync, SourceFS: "vepfs:data/"}

	candidates := srv.measureCandidates(task, 0)
	if len(candidates) != 1 || candidates[0].ID != "worker-a" {
		t.Fatalf("candidates = %v, want only the source-region Worker", candidateIDs(candidates))
	}
}

// A local source without a dm_region keeps the previous behavior: any
// source-reachable Worker is acceptable, not just the destination region.
func TestMeasureCandidatesLocalSourceWithoutRegionIsUnrestricted(t *testing.T) {
	mem := store.NewMemory()
	for _, worker := range []*model.Worker{
		{ID: "worker-b", Status: model.WorkerStatusOnline, Region: "region-b",
			ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
			AgentCapabilities: []string{"measure_source_size_v2"}},
		{ID: "worker-c", Status: model.WorkerStatusOnline, Region: "region-c",
			ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
			AgentCapabilities: []string{"measure_source_size_v2"}},
	} {
		if err := mem.RegisterWorker(worker); err != nil {
			t.Fatal(err)
		}
	}
	for _, remote := range []*model.Remote{
		{ID: "src", Name: "vepfs", Type: "local",
			Params: map[string]string{"sftp_enabled": "true"}},
		{ID: "dst", Name: "dsts3", Type: "s3",
			Params: map[string]string{dmRegionParamKey: "region-b"}},
	} {
		if err := mem.CreateRemote(remote); err != nil {
			t.Fatal(err)
		}
	}
	srv := NewServer(mem, scheduler.New(mem), nil, nil, nil)
	task := &model.Task{ID: "task-no-source-region", TaskType: model.TaskTypeSync,
		SourceFS: "vepfs:data/", DestinationFS: "dsts3:bucket/"}

	if got := len(srv.measureCandidates(task, 0)); got != 2 {
		t.Fatalf("candidates = %d, want both regions when the source has no dm_region", got)
	}
}

// A network source is reachable from any region: a missing source-region
// Worker must not exclude other regions or make the planner wait.
func TestMeasureCandidatesNetworkSourceKeepsCrossRegionFallback(t *testing.T) {
	mem := store.NewMemory()
	if err := mem.RegisterWorker(&model.Worker{
		ID: "worker-b", Status: model.WorkerStatusOnline, Region: "region-b",
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
		AgentCapabilities: []string{"measure_source_size_v2"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := mem.CreateRemote(&model.Remote{ID: "src", Name: "srcs3", Type: "s3",
		Params: map[string]string{dmRegionParamKey: "region-a"}}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(mem, scheduler.New(mem), nil, nil, nil)
	srv.SetSmartShardSettings(config.SmartShardSettings{
		Enabled: true, MinFiles: 2, TargetBytesPerShard: 1000, MaxShards: 100,
		SampleSize: 2048, MeasureTimeout: time.Hour,
	})
	task := &model.Task{ID: "task-s3-cross", TaskType: model.TaskTypeSync, SourceFS: "srcs3:bucket/"}

	start := time.Now()
	candidates, err := srv.waitMeasureCandidates(context.Background(), task, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(candidates) != 1 || candidates[0].ID != "worker-b" {
		t.Fatalf("candidates = %v, want the cross-region Worker", candidateIDs(candidates))
	}
	if time.Since(start) > time.Second {
		t.Fatal("a network source must not wait for the source region")
	}
}

func TestWorkerEligibleForMeasureRegion(t *testing.T) {
	mem := store.NewMemory()
	if err := mem.CreateRemote(&model.Remote{ID: "src", Name: "vepfs", Type: "local",
		Params: map[string]string{dmRegionParamKey: "region-a", "sftp_enabled": "true"}}); err != nil {
		t.Fatal(err)
	}
	if err := mem.CreateRemote(&model.Remote{ID: "s3", Name: "srcs3", Type: "s3",
		Params: map[string]string{dmRegionParamKey: "region-a"}}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(mem, scheduler.New(mem), nil, nil, nil)

	localTask := &model.Task{SourceFS: "vepfs:data/"}
	if srv.workerEligibleForMeasureRegion(&model.Worker{Region: "region-b"}, localTask) {
		t.Fatal("a cross-region Worker must not plan a local source (C path)")
	}
	if !srv.workerEligibleForMeasureRegion(&model.Worker{Region: "region-a"}, localTask) {
		t.Fatal("a source-region Worker must be allowed to plan a local source")
	}
	s3Task := &model.Task{SourceFS: "srcs3:bucket/"}
	if !srv.workerEligibleForMeasureRegion(&model.Worker{Region: "region-b"}, s3Task) {
		t.Fatal("a network source must accept any region (C path)")
	}

	// The destination region is the allowed fallback for a local source.
	if err := mem.CreateRemote(&model.Remote{ID: "dst", Name: "dsts3", Type: "s3",
		Params: map[string]string{dmRegionParamKey: "region-b"}}); err != nil {
		t.Fatal(err)
	}
	withDest := &model.Task{SourceFS: "vepfs:data/", DestinationFS: "dsts3:bucket/"}
	if !srv.workerEligibleForMeasureRegion(&model.Worker{Region: "region-b"}, withDest) {
		t.Fatal("the destination region is an allowed fallback (C path)")
	}
	if srv.workerEligibleForMeasureRegion(&model.Worker{Region: "region-c"}, withDest) {
		t.Fatal("an unrelated region must not plan a local source (C path)")
	}
}

// A capable Worker exists in the source region but is offline: the planner
// waits, then uses it once it reconnects.
func TestWaitMeasureCandidatesWaitsForOfflineRegionWorker(t *testing.T) {
	previous := measureWorkerPollInterval
	measureWorkerPollInterval = 5 * time.Millisecond
	defer func() { measureWorkerPollInterval = previous }()

	mem := store.NewMemory()
	offline := &model.Worker{
		ID: "worker-src-region", Status: model.WorkerStatusOffline, Region: "region-a",
		ConnectionState: "disconnected", SchedulingState: "enabled",
		AgentCapabilities: []string{"measure_source_size_v2"},
	}
	if err := mem.RegisterWorker(offline); err != nil {
		t.Fatal(err)
	}
	if err := mem.CreateRemote(&model.Remote{ID: "src", Name: "vepfs", Type: "local",
		Params: map[string]string{dmRegionParamKey: "region-a", "sftp_enabled": "true"}}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(mem, scheduler.New(mem), nil, nil, nil)
	srv.SetSmartShardSettings(config.SmartShardSettings{
		Enabled: true, MinFiles: 2, TargetBytesPerShard: 1000, MaxShards: 100,
		SampleSize: 2048, MeasureTimeout: 2 * time.Second,
	})
	task := &model.Task{ID: "task-wait", TaskType: model.TaskTypeSync, SourceFS: "vepfs:data/"}

	go func() {
		time.Sleep(30 * time.Millisecond)
		online := *offline
		online.Status = model.WorkerStatusOnline
		online.ConnectionState = "connected"
		online.SchedulingState = "enabled"
		online.HealthState = "healthy"
		_ = mem.UpdateWorker(&online)
	}()
	candidates, err := srv.waitMeasureCandidates(context.Background(), task, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(candidates) != 1 || candidates[0].ID != "worker-src-region" {
		t.Fatalf("candidates = %v, want the reconnected source-region Worker", candidateIDs(candidates))
	}
}

// Waiting only helps when the Worker could actually be selected after it
// reconnects. Pinned-out, scheduling-disabled and mount-starved Workers are
// permanent obstacles for this task, so they must not count as "worth waiting".
func TestHasKnownCapableWorkerInRegionFiltersStaticObstacles(t *testing.T) {
	now := time.Now()
	base := func() (*store.Memory, *model.Remote) {
		mem := store.NewMemory()
		remote := &model.Remote{
			ID: "src", Name: "vepfs", Type: "local", MountPoints: []string{"/mnt/a"},
			Params:    map[string]string{dmRegionParamKey: "region-a"},
			UpdatedAt: now.Add(-time.Minute),
		}
		if err := mem.CreateRemote(remote); err != nil {
			t.Fatal(err)
		}
		return mem, remote
	}
	worker := func() *model.Worker {
		return &model.Worker{
			ID: "worker-a", Status: model.WorkerStatusOffline, Region: "region-a",
			ConnectionState: "disconnected", SchedulingState: "enabled",
			AgentCapabilities: []string{"measure_source_size_v2"},
			LocalMountPoints:  []string{"/mnt/a"}, LocalMountCheckedAt: &now,
		}
	}
	task := &model.Task{ID: "task-static", SourceFS: "vepfs:data/"}

	t.Run("offline is worth waiting", func(t *testing.T) {
		mem, _ := base()
		if err := mem.RegisterWorker(worker()); err != nil {
			t.Fatal(err)
		}
		srv := NewServer(mem, scheduler.New(mem), nil, nil, nil)
		if !srv.hasKnownCapableWorkerInRegion(task, "region-a") {
			t.Fatal("an offline capable Worker may reconnect and is worth waiting for")
		}
	})
	t.Run("scheduling disabled", func(t *testing.T) {
		mem, _ := base()
		w := worker()
		w.SchedulingState = "disabled"
		if err := mem.RegisterWorker(w); err != nil {
			t.Fatal(err)
		}
		srv := NewServer(mem, scheduler.New(mem), nil, nil, nil)
		if srv.hasKnownCapableWorkerInRegion(task, "region-a") {
			t.Fatal("a scheduling-disabled Worker can never be selected")
		}
	})
	t.Run("pinned elsewhere", func(t *testing.T) {
		mem, _ := base()
		if err := mem.RegisterWorker(worker()); err != nil {
			t.Fatal(err)
		}
		pinned := &model.Task{ID: "task-pinned", SourceFS: "vepfs:data/", PinnedWorkers: []string{"worker-b"}}
		srv := NewServer(mem, scheduler.New(mem), nil, nil, nil)
		if srv.hasKnownCapableWorkerInRegion(pinned, "region-a") {
			t.Fatal("a Worker excluded by the task's pins can never be selected")
		}
	})
	t.Run("mandatory source region excludes another region", func(t *testing.T) {
		mem := store.NewMemory()
		// Local without SFTP: only the source region can read the mount.
		remote := &model.Remote{
			ID: "src", Name: "vepfs", Type: "local", MountPoints: []string{"/mnt/a"},
			Params: map[string]string{dmRegionParamKey: "region-a"}, UpdatedAt: now.Add(-time.Minute),
		}
		if err := mem.CreateRemote(remote); err != nil {
			t.Fatal(err)
		}
		w := worker()
		w.Region = "region-b"
		if err := mem.RegisterWorker(w); err != nil {
			t.Fatal(err)
		}
		srv := NewServer(mem, scheduler.New(mem), nil, nil, nil)
		if srv.hasKnownCapableWorkerInRegion(task, "region-b") {
			t.Fatal("a mandatory-region source can never use a Worker in another region")
		}
	})
	t.Run("confirmed missing mount", func(t *testing.T) {
		mem, _ := base()
		w := worker()
		w.LocalMountPoints = []string{"/mnt/other"}
		if err := mem.RegisterWorker(w); err != nil {
			t.Fatal(err)
		}
		srv := NewServer(mem, scheduler.New(mem), nil, nil, nil)
		if srv.hasKnownCapableWorkerInRegion(task, "region-a") {
			t.Fatal("a Worker confirmed missing the source mount can never be selected")
		}
	})
}

// D resolves its stat Workers before a potentially long sampling phase and
// reuses them afterwards. If they drop while sampling, both attempts fail
// immediately; the planner must not add a second MeasureTimeout.
func TestPlanRemoteManifestDoesNotWaitTwice(t *testing.T) {
	const measureTimeout = time.Second
	mem := store.NewMemory()
	worker := &model.Worker{
		ID: "worker-a", Status: model.WorkerStatusOnline, Region: "region-a",
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
		// No split_manifest_plan: force D so the stat Worker is resolved here.
		AgentCapabilities: []string{"measure_source_size_v2"},
	}
	if err := mem.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	if err := mem.CreateRemote(&model.Remote{ID: "src", Name: "vepfs", Type: "local",
		Params: map[string]string{dmRegionParamKey: "region-a", "sftp_enabled": "true"}}); err != nil {
		t.Fatal(err)
	}
	task := &model.Task{
		ID: "task-single-wait", Owner: "alice", TaskType: model.TaskTypeSync,
		FilterType: model.FilterFileList, SourceFS: "vepfs:data/",
		Status: model.TaskStatusRunning, CapacitySharding: true,
	}
	if err := mem.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	sample := make([]string, 100)
	for i := range sample {
		sample[i] = fmt.Sprintf("f%03d.bin", i)
	}
	srv := NewServer(mem, scheduler.New(mem), nil, nil, nil)
	srv.SetSmartShardSettings(config.SmartShardSettings{
		Enabled: true, MinFiles: 2, TargetBytesPerShard: 1000, MaxShards: 100,
		SampleSize: 2048, MeasureTimeout: measureTimeout,
	})
	srv.smartShardMeasure = func(_ context.Context, w *model.Worker, req *agentv1.MeasureSourceSize) (*agentv1.MeasureSourceSizeResult, error) {
		if req.GetSampleOnly() {
			// The stat Worker drops while the manifest is being sampled.
			offline := *w
			offline.Status = model.WorkerStatusOffline
			offline.ConnectionState = "disconnected"
			if err := mem.UpdateWorker(&offline); err != nil {
				return nil, err
			}
			return &agentv1.MeasureSourceSizeResult{
				TotalEntries: 100, SampledPaths: sample, MaterializedPath: "/worker/selection.txt",
			}, nil
		}
		return nil, fmt.Errorf("worker offline")
	}
	splitWorker, _ := mem.GetWorker("worker-a")
	selection := &listWorkerSelection{Worker: splitWorker, FS: "vepfs:data/"}

	start := time.Now()
	perShard, _, requested := srv.planRemoteManifest(context.Background(), task, selection,
		"", "/training/data/list.txt", "", model.FilterFileList, "v1")
	elapsed := time.Since(start)
	if requested {
		t.Fatal("expected D, not the integrated C plan")
	}
	if perShard != 0 {
		t.Fatalf("per = %d, want 0 after the stat Worker dropped", perShard)
	}
	if elapsed >= measureTimeout {
		t.Fatalf("D waited %s; it must not add a second MeasureTimeout", elapsed)
	}
}

// The wait happens inside the manifest-import goroutine, so Stop/DELETE (and a
// replacing upload) must be able to cancel it immediately rather than waiting
// out MeasureTimeout.
func TestWaitMeasureCandidatesStopsOnContextCancel(t *testing.T) {
	previous := measureWorkerPollInterval
	measureWorkerPollInterval = 5 * time.Millisecond
	defer func() { measureWorkerPollInterval = previous }()

	mem := store.NewMemory()
	if err := mem.RegisterWorker(&model.Worker{
		ID: "worker-a", Status: model.WorkerStatusOffline, Region: "region-a",
		ConnectionState: "disconnected", SchedulingState: "enabled",
		AgentCapabilities: []string{"measure_source_size_v2"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := mem.CreateRemote(&model.Remote{ID: "src", Name: "vepfs", Type: "local",
		Params: map[string]string{dmRegionParamKey: "region-a", "sftp_enabled": "true"}}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(mem, scheduler.New(mem), nil, nil, nil)
	srv.SetSmartShardSettings(config.SmartShardSettings{
		Enabled: true, MinFiles: 2, TargetBytesPerShard: 1000, MaxShards: 100,
		SampleSize: 2048, MeasureTimeout: 30 * time.Second,
	})
	task := &model.Task{ID: "task-cancel-wait", TaskType: model.TaskTypeSync, SourceFS: "vepfs:data/"}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(30 * time.Millisecond)
		cancel()
	}()
	start := time.Now()
	_, err := srv.waitMeasureCandidates(ctx, task, 1)
	elapsed := time.Since(start)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if elapsed > time.Second {
		t.Fatalf("cancel took %s; the wait must select ctx.Done instead of sleeping out MeasureTimeout", elapsed)
	}
}

// When the source region has no capable Worker at all, waiting cannot help:
// fail fast instead of burning MeasureTimeout.
func TestWaitMeasureCandidatesFailsFastWithoutRegionWorker(t *testing.T) {
	mem := store.NewMemory()
	if err := mem.RegisterWorker(&model.Worker{
		ID: "worker-other", Status: model.WorkerStatusOnline, Region: "region-c",
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
		AgentCapabilities: []string{"measure_source_size_v2"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := mem.CreateRemote(&model.Remote{ID: "src", Name: "vepfs", Type: "local",
		Params: map[string]string{dmRegionParamKey: "region-a", "sftp_enabled": "true"}}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(mem, scheduler.New(mem), nil, nil, nil)
	srv.SetSmartShardSettings(config.SmartShardSettings{
		Enabled: true, MinFiles: 2, TargetBytesPerShard: 1000, MaxShards: 100,
		SampleSize: 2048, MeasureTimeout: time.Hour,
	})
	task := &model.Task{ID: "task-wait-timeout", TaskType: model.TaskTypeSync, SourceFS: "vepfs:data/"}

	start := time.Now()
	_, err := srv.waitMeasureCandidates(context.Background(), task, 1)
	if err == nil {
		t.Fatal("expected an error instead of using a Worker outside the source region")
	}
	if time.Since(start) > time.Second {
		t.Fatal("must fail fast when the source region has no capable Worker")
	}
}

func TestMeasureOnSourceWorkerRetriesDifferentWorker(t *testing.T) {
	task := &model.Task{
		ID: "task-retry", Owner: "alice", TaskType: model.TaskTypeSync,
		FilterType: model.FilterFileList, SourceFS: "srcs3:bucket/",
		Status: model.TaskStatusRunning, CapacitySharding: true,
	}
	var calls []string
	srv := newSmartShardTestServer(t, task, func(_ context.Context, worker *model.Worker, _ *agentv1.MeasureSourceSize) (*agentv1.MeasureSourceSizeResult, error) {
		calls = append(calls, worker.ID)
		if len(calls) == 1 {
			return nil, fmt.Errorf("transient failure")
		}
		return &agentv1.MeasureSourceSizeResult{ReadableEntries: 1, SampledBytes: 1}, nil
	})
	if err := srv.Store.RegisterWorker(&model.Worker{
		ID: "worker-smart-2", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
		AgentCapabilities: []string{"measure_source_size_v2"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.measureOnSourceWorker(context.Background(), task, []string{"a.bin"}, 1); err != nil {
		t.Fatal(err)
	}
	if len(calls) != 2 || calls[0] == calls[1] {
		t.Fatalf("workers tried = %v, want two distinct Workers", calls)
	}
}

func candidateIDs(workers []*model.Worker) []string {
	ids := make([]string, len(workers))
	for i, worker := range workers {
		ids[i] = worker.ID
	}
	return ids
}

func TestPlanRemoteManifestUsesIntegratedPlanWhenSourceIsReachable(t *testing.T) {
	task := &model.Task{
		ID: "task-remote-c", Owner: "alice", TaskType: model.TaskTypeSync,
		FilterType: model.FilterFileList, SourceFS: "srcs3:bucket/",
		Status: model.TaskStatusRunning, CapacitySharding: true,
	}
	srv := newSmartShardTestServer(t, task, func(context.Context, *model.Worker, *agentv1.MeasureSourceSize) (*agentv1.MeasureSourceSizeResult, error) {
		t.Fatal("C path must plan inside SplitManifest, not send a measure command")
		return nil, nil
	})
	worker, ok := srv.Store.GetWorker("worker-smart")
	if !ok {
		t.Fatal("worker missing")
	}
	selection := &listWorkerSelection{Worker: worker, FS: "srcs3:bucket/"}
	perShard, localPath, requested := srv.planRemoteManifest(
		context.Background(), task, selection, "srcs3:bucket", "list.txt", "", model.FilterFileList, "v1")
	if !requested || perShard != 0 || localPath != "" {
		t.Fatalf("C plan = per %d local %q requested %v, want 0/\"\"/true", perShard, localPath, requested)
	}
}

// A split Worker in another region must not take C for a local source; D
// must stat on a source-region Worker instead.
func TestPlanRemoteManifestCRequiresSourceRegion(t *testing.T) {
	mem := store.NewMemory()
	if err := mem.RegisterWorker(&model.Worker{
		ID: "split-worker-other-region", Status: model.WorkerStatusOnline, Region: "region-b",
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
		AgentCapabilities: []string{"measure_source_size_v2", "split_manifest_plan"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := mem.RegisterWorker(&model.Worker{
		ID: "stat-worker-source-region", Status: model.WorkerStatusOnline, Region: "region-a",
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
		AgentCapabilities: []string{"measure_source_size_v2"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := mem.CreateRemote(&model.Remote{ID: "src", Name: "vepfs", Type: "local",
		Params: map[string]string{dmRegionParamKey: "region-a", "sftp_enabled": "true"}}); err != nil {
		t.Fatal(err)
	}
	task := &model.Task{
		ID: "task-c-region", Owner: "alice", TaskType: model.TaskTypeSync,
		FilterType: model.FilterFileList, SourceFS: "vepfs:data/",
		Status: model.TaskStatusRunning, CapacitySharding: true,
	}
	if err := mem.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	sample := make([]string, 100)
	for i := range sample {
		sample[i] = fmt.Sprintf("f%03d.bin", i)
	}
	var statWorkers []string
	srv := NewServer(mem, scheduler.New(mem), nil, nil, nil)
	srv.SetSmartShardSettings(config.SmartShardSettings{
		Enabled: true, MinFiles: 2, TargetBytesPerShard: 1000, MaxShards: 100,
		SampleSize: 2048, MeasureTimeout: time.Second,
	})
	srv.smartShardMeasure = func(_ context.Context, worker *model.Worker, req *agentv1.MeasureSourceSize) (*agentv1.MeasureSourceSizeResult, error) {
		if req.GetSampleOnly() {
			return &agentv1.MeasureSourceSizeResult{
				TotalEntries: 100, SampledPaths: sample, MaterializedPath: "/worker/selection.txt",
			}, nil
		}
		statWorkers = append(statWorkers, worker.ID)
		return &agentv1.MeasureSourceSizeResult{
			ReadableEntries: uint64(len(req.GetSelectionPaths())),
			SampledBytes:    uint64(len(req.GetSelectionPaths()) * 100),
		}, nil
	}
	splitWorker, _ := mem.GetWorker("split-worker-other-region")
	selection := &listWorkerSelection{Worker: splitWorker, FS: "vepfs:data/"}

	perShard, _, requested := srv.planRemoteManifest(context.Background(), task, selection,
		"", "/training/data/list.txt", "/training/data/list.txt", model.FilterFileList, "v1")
	if requested {
		t.Fatal("a cross-region split Worker must not use C for a local source")
	}
	if perShard != 10 {
		t.Fatalf("D plan per = %d, want 10", perShard)
	}
	if len(statWorkers) != 1 || statWorkers[0] != "stat-worker-source-region" {
		t.Fatalf("stat workers = %v, want the source-region Worker", statWorkers)
	}
}

func TestPlanRemoteManifestFallsBackToTwoStep(t *testing.T) {
	task := &model.Task{
		ID: "task-remote-d", Owner: "alice", TaskType: model.TaskTypeSync,
		FilterType: model.FilterFileList, SourceFS: "srcs3:bucket/",
		Status: model.TaskStatusRunning, CapacitySharding: true,
	}
	sample := make([]string, 100)
	for i := range sample {
		sample[i] = fmt.Sprintf("f%03d.bin", i)
	}
	srv := newSmartShardTestServer(t, task, func(_ context.Context, _ *model.Worker, req *agentv1.MeasureSourceSize) (*agentv1.MeasureSourceSizeResult, error) {
		if req.GetSampleOnly() {
			return &agentv1.MeasureSourceSizeResult{
				TotalEntries:     100,
				SampledPaths:     sample,
				MaterializedPath: "/worker/sync-tasks/task-remote-d/manifests/v1/selection.txt",
			}, nil
		}
		return &agentv1.MeasureSourceSizeResult{
			ReadableEntries: uint64(len(req.GetSelectionPaths())),
			SampledBytes:    uint64(len(req.GetSelectionPaths()) * 100),
			DirsKnown:       true,
		}, nil
	})
	worker, ok := srv.Store.GetWorker("worker-smart")
	if !ok {
		t.Fatal("worker missing")
	}
	// The split Worker can read the manifest but cannot plan locally; D does
	// the two-step sample + stat.
	worker.AgentCapabilities = []string{"measure_source_size_v2"}
	selection := &listWorkerSelection{Worker: worker, FS: "srcs3:bucket/"}
	perShard, localPath, requested := srv.planRemoteManifest(
		context.Background(), task, selection, "srcs3:bucket", "list.txt", "", model.FilterFileList, "v1")
	if requested || perShard != 10 {
		t.Fatalf("D plan = per %d requested %v, want 10/false", perShard, requested)
	}
	if localPath == "" {
		t.Fatal("D plan must reuse the materialized manifest path")
	}

	// Through the request builder, the D plan replaces the fallback batch and
	// reuses the materialized path.
	request, planRequested := srv.buildManifestSplitRequest(context.Background(), task, selection,
		"srcs3:bucket", "list.txt", "", model.FilterFileList, "v1", 1000, "")
	if planRequested || request.GetEntriesPerShard() != 10 {
		t.Fatalf("request = per %d requested %v, want 10/false", request.GetEntriesPerShard(), planRequested)
	}
	if request.GetLocalManifestPath() != localPath {
		t.Fatalf("local manifest path = %q, want %q", request.GetLocalManifestPath(), localPath)
	}
}

// D's sample_only command downloads and reads the manifest. That phase must
// not inherit MeasureTimeout (which only bounds the backend stat), or a large
// cross-region manifest would always time out and silently fall back.
func TestPlanRemoteManifestSamplePhaseNotBoundedByMeasureTimeout(t *testing.T) {
	task := &model.Task{
		ID: "task-remote-slow-download", Owner: "alice", TaskType: model.TaskTypeSync,
		FilterType: model.FilterFileList, SourceFS: "srcs3:bucket/",
		Status: model.TaskStatusRunning, CapacitySharding: true,
	}
	sample := make([]string, 100)
	for i := range sample {
		sample[i] = fmt.Sprintf("f%03d.bin", i)
	}
	const measureTimeout = 50 * time.Millisecond
	srv := newSmartShardTestServer(t, task, func(ctx context.Context, _ *model.Worker, req *agentv1.MeasureSourceSize) (*agentv1.MeasureSourceSizeResult, error) {
		if req.GetSampleOnly() {
			// Simulate a download+read slower than MeasureTimeout. If the
			// command still carried that timeout, ctx would expire and the
			// plan would be abandoned.
			select {
			case <-time.After(4 * measureTimeout):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return &agentv1.MeasureSourceSizeResult{
				TotalEntries:     100,
				SampledPaths:     sample,
				MaterializedPath: "/worker/sync-tasks/task-remote-slow-download/manifests/v1/selection.txt",
			}, nil
		}
		return &agentv1.MeasureSourceSizeResult{
			ReadableEntries: uint64(len(req.GetSelectionPaths())),
			SampledBytes:    uint64(len(req.GetSelectionPaths()) * 100),
		}, nil
	})
	srv.SetSmartShardSettings(config.SmartShardSettings{
		Enabled: true, MinFiles: 2, TargetBytesPerShard: 1000, MaxShards: 100,
		SampleSize: 2048, MeasureTimeout: measureTimeout,
	})
	worker, ok := srv.Store.GetWorker("worker-smart")
	if !ok {
		t.Fatal("worker missing")
	}
	// Force D: the split Worker can read the manifest but cannot plan locally.
	worker.AgentCapabilities = []string{"measure_source_size_v2"}
	selection := &listWorkerSelection{Worker: worker, FS: "srcs3:bucket/"}

	perShard, localPath, requested := srv.planRemoteManifest(
		context.Background(), task, selection, "srcs3:bucket", "list.txt", "", model.FilterFileList, "v1")
	if requested || perShard != 10 {
		t.Fatalf("plan = per %d requested %v, want 10/false", perShard, requested)
	}
	if localPath == "" {
		t.Fatal("D plan must reuse the materialized manifest path")
	}
}

func TestScanUploadedManifestMatchesStreamFilter(t *testing.T) {
	path := filepath.Join(t.TempDir(), "manifest.txt")
	body := "\n# comment\nsub/a.bin\n/mnt/root/b.bin\n/other/outside.bin\n"
	if err := os.WriteFile(path, []byte(body), 0o640); err != nil {
		t.Fatal(err)
	}
	in, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	sample, total, err := scanUploadedManifest(context.Background(), in, "mnt/root", model.FilterFileList, 10, 1)
	if err != nil {
		t.Fatal(err)
	}
	// "sub/a.bin" is relative (kept), "/mnt/root/b.bin" is in root, the last
	// line is outside; blank and comment lines are excluded.
	if total != 2 || len(sample) != 2 {
		t.Fatalf("total/sample = %d/%d, want 2/2", total, len(sample))
	}
}
