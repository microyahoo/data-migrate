package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest/observer"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/logging/loggingtest"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// A local remote with SFTP enabled treats the region as a soft preference for
// ordinary callers. The manifest local fast path must not: the local path only
// exists in the manifest remote's own region's mount namespace.
func TestStrictRegionSelectionRefusesCrossRegionWorker(t *testing.T) {
	st := store.NewMemory()
	createResolveTestRemote(t, st, &model.Remote{
		ID: "selection", Name: "selection-local", Type: "local",
		Params: map[string]string{
			"root":                    "/mnt/cfs",
			model.SFTPEnabledParamKey: "true",
			"host":                    "h",
			"user":                    "root",
			"dm_region":               "selection-region",
		},
		MountPoints: []string{"/mnt/cfs"},
	})
	registerListWorker(t, st, "worker-other", "other-region", "")
	srv := &Server{Store: st}

	soft, err := srv.schedulableClientForFS("selection-local:/mnt/cfs/input.txt", "selection-region")
	require.NoError(t, err)
	require.Equal(t, "other-region", soft.Worker.Region, "soft selection keeps its cross-region fallback")

	_, err = srv.schedulableClientForFSStrictRegion("selection-local:/mnt/cfs/input.txt", "selection-region")
	require.Error(t, err, "strict selection must not fall back to another region")
}

func TestStrictRegionSelectionPicksSameRegionWorker(t *testing.T) {
	st := store.NewMemory()
	createResolveTestRemote(t, st, &model.Remote{
		ID: "selection", Name: "selection-local", Type: "local",
		Params: map[string]string{
			"root":                    "/mnt/cfs",
			model.SFTPEnabledParamKey: "true",
			"host":                    "h",
			"user":                    "root",
			"dm_region":               "selection-region",
		},
		MountPoints: []string{"/mnt/cfs"},
	})
	registerListWorker(t, st, "worker-other", "other-region", "")
	registerListWorker(t, st, "worker-same", "selection-region", "")
	srv := &Server{Store: st}

	sel, err := srv.schedulableClientForFSStrictRegion("selection-local:/mnt/cfs/input.txt", "selection-region")
	require.NoError(t, err)
	require.Equal(t, "worker-same", sel.Worker.ID)
	require.Equal(t, "selection-region", sel.Region)
}

func TestManifestLocalReadForWorkerRequiresSameRegion(t *testing.T) {
	st := store.NewMemory()
	createResolveTestRemote(t, st, &model.Remote{
		ID: "manifest", Name: "manifest-local", Type: "local",
		Params:      map[string]string{"root": "/mnt/cfs", "dm_region": "manifest-region"},
		MountPoints: []string{"/mnt/cfs"},
	})
	srv := &Server{Store: st}

	localPath, ok := srv.manifestLocalReadForWorker("manifest-local:/mnt/cfs/input.txt", &model.Worker{Region: "manifest-region"})
	require.True(t, ok)
	require.Equal(t, "/mnt/cfs/input.txt", localPath)

	_, ok = srv.manifestLocalReadForWorker("manifest-local:/mnt/cfs/input.txt", &model.Worker{Region: "other-region"})
	require.False(t, ok)

	_, ok = srv.manifestLocalReadForWorker("manifest-local:/mnt/cfs/input.txt", nil)
	require.False(t, ok)
}

// No Worker in the selection manifest's region: the selection has to travel
// over SFTP (the shape the non-local selection branch already returns) rather
// than handing an absolute local path to a Worker that cannot see it.
func TestListFirstManifestInputFallsBackToSFTPWhenRegionHasNoWorker(t *testing.T) {
	st := store.NewMemory()
	srv := &Server{Store: st}
	createResolveTestRemote(t, st, &model.Remote{
		ID: "source", Name: "source-sftp", Type: "local",
		Params: map[string]string{
			"root":                    "/data",
			model.SFTPEnabledParamKey: "true",
			"host":                    "h",
			"user":                    "root",
			"dm_region":               "source-region",
		},
		MountPoints: []string{"/data"},
	})
	createResolveTestRemote(t, st, &model.Remote{
		ID: "selection", Name: "selection-local", Type: "local",
		Params: map[string]string{
			"root":                    "/mnt/cfs",
			model.SFTPEnabledParamKey: "true",
			"host":                    "h",
			"user":                    "root",
			"dm_region":               "selection-region",
		},
		MountPoints: []string{"/mnt/cfs"},
	})
	require.NoError(t, st.RegisterWorker(&model.Worker{
		ID: "source-worker", Status: model.WorkerStatusOnline, Region: "source-region",
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}))

	selection, selectionFS, selectionPath, transport, err := srv.listFirstManifestInput(
		context.Background(), "source-sftp:training", "selection-local:/mnt/cfs/input.txt")
	require.NoError(t, err)
	require.Equal(t, "source-worker", selection.Worker.ID)
	require.Equal(t, "/data/training", selection.FS, "the source FS is resolved for the chosen same-region Worker")
	require.Equal(t, "selection-local:", selectionFS, "the selection is read over SFTP, not as a local path")
	require.Equal(t, "/mnt/cfs/input.txt", selectionPath)
	require.Equal(t, "selection-local:/mnt/cfs/input.txt", transport)
}

// A local selection remote without a region cannot be checked for locality:
// taking the local path on an arbitrary Worker is the same bug in another
// disguise. Fall through to the SFTP path, which reports the missing region.
func TestListFirstManifestInputRejectsLocalSelectionWithoutRegion(t *testing.T) {
	st := store.NewMemory()
	srv := &Server{Store: st}
	createResolveTestRemote(t, st, &model.Remote{
		ID: "source", Name: "source-sftp", Type: "local",
		Params: map[string]string{
			"root":                    "/data",
			model.SFTPEnabledParamKey: "true",
			"host":                    "h",
			"user":                    "root",
			"dm_region":               "source-region",
		},
		MountPoints: []string{"/data"},
	})
	createResolveTestRemote(t, st, &model.Remote{
		ID: "selection", Name: "selection-local", Type: "local",
		Params:      map[string]string{"root": "/mnt/cfs"},
		MountPoints: []string{"/mnt/cfs"},
	})
	require.NoError(t, st.RegisterWorker(&model.Worker{
		ID: "source-worker", Status: model.WorkerStatusOnline, Region: "source-region",
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}))

	_, _, _, _, err := srv.listFirstManifestInput(
		context.Background(), "source-sftp:training", "selection-local:/mnt/cfs/input.txt")
	require.Error(t, err)
	require.Contains(t, err.Error(), "has no region")
}

func TestStrictRegionSelectionRequiresRegion(t *testing.T) {
	st := store.NewMemory()
	createResolveTestRemote(t, st, &model.Remote{
		ID: "selection", Name: "selection-local", Type: "local",
		Params:      map[string]string{"root": "/mnt/cfs"},
		MountPoints: []string{"/mnt/cfs"},
	})
	registerListWorker(t, st, "worker-other", "other-region", "")
	srv := &Server{Store: st}

	_, err := srv.schedulableClientForFSStrictRegion("selection-local:/mnt/cfs/input.txt", "")
	require.Error(t, err)
	require.Contains(t, err.Error(), "requires a region")
}

const manifestSplitTestRemote = "manifest-remote"

func newManifestSplitTransportServer(t *testing.T, manifestRegion, workerRegion string) (*Server, *fakeAgentCommandExecutor, *model.Task, *store.Memory, *observer.ObservedLogs) {
	t.Helper()
	logger, observed := loggingtest.New(t)
	st := store.NewMemory()
	createResolveTestRemote(t, st, &model.Remote{
		ID:   manifestSplitTestRemote,
		Name: manifestSplitTestRemote,
		Type: "local",
		Params: map[string]string{
			"root":                    "/mnt/cfs",
			"host":                    "127.0.0.1",
			"user":                    "root",
			"dm_region":               manifestRegion,
			model.SFTPEnabledParamKey: "true",
		},
		MountPoints: []string{"/mnt/cfs"},
	})
	registerListWorker(t, st, "worker-a", workerRegion, "")
	now := time.Now()
	task := &model.Task{
		ID: "task-manifest-transport", Owner: "alice", TaskType: model.TaskTypeSync,
		SourceFS: "source:/data", DestinationFS: "destination:/data",
		Status: model.TaskStatusImporting, FilterType: model.FilterDirList,
		ManifestMode: true, ManifestState: model.ManifestStateListing, DirsPerShard: 1,
		CreatedAt: now, UpdatedAt: now,
	}
	require.NoError(t, st.CreateTask(task))
	executor := &fakeAgentCommandExecutor{result: &agentv1.ManifestSplitResult{
		TotalLines:   1,
		Shards:       []*agentv1.ManifestShard{{Path: "/work/part-000001.txt", Lines: 1}},
		CommitMarker: "/work/_COMMITTED.json",
	}}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil, WithLogger(logger))
	srv.AgentCommands = executor
	return srv, executor, task, st, observed
}

func waitManifestSplitRunning(t *testing.T, st *store.Memory, taskID string) {
	t.Helper()
	require.Eventually(t, func() bool {
		current, ok := st.GetTask(taskID)
		return ok && current.Status == model.TaskStatusRunning
	}, 2*time.Second, 10*time.Millisecond, "manifest split should promote the task to running")
}

func TestManifestSplitLogsLocalTransportForSameRegionWorker(t *testing.T) {
	srv, executor, task, st, observed := newManifestSplitTransportServer(t, "region-a", "region-a")
	rec := httptest.NewRecorder()
	srv.handleRemoteManifestSplit(context.Background(), rec, task, manifestSplitTestRemote+":/mnt/cfs/list.txt", model.FilterDirList, "", false, "")
	require.Equal(t, http.StatusAccepted, rec.Code, rec.Body.String())
	waitManifestSplitRunning(t, st, task.ID)

	entries := observed.FilterMessage("manifest split: using local path").All()
	require.Len(t, entries, 1)
	require.Equal(t, "local", entries[0].ContextMap()["transport"])

	executor.mu.Lock()
	command := executor.command
	executor.mu.Unlock()
	require.NotNil(t, command)
	split := command.GetSplitManifest()
	require.NotNil(t, split)
	require.Empty(t, split.GetFs())
	require.Equal(t, "/mnt/cfs/list.txt", split.GetManifestPath())
}

func TestManifestSplitUsesSFTPWhenManifestRegionHasNoSchedulableWorker(t *testing.T) {
	srv, executor, task, st, observed := newManifestSplitTransportServer(t, "region-b", "region-a")
	rec := httptest.NewRecorder()
	srv.handleRemoteManifestSplit(context.Background(), rec, task, manifestSplitTestRemote+":/mnt/cfs/list.txt", model.FilterDirList, "", false, "")
	require.Equal(t, http.StatusAccepted, rec.Code, rec.Body.String())
	waitManifestSplitRunning(t, st, task.ID)

	require.Empty(t, observed.FilterMessage("manifest split: using local path").All(),
		"a cross-region split must not claim the local path")
	entries := observed.FilterMessage("manifest split: no worker in the manifest region; using SFTP transport").All()
	require.Len(t, entries, 1)
	require.Equal(t, "sftp", entries[0].ContextMap()["transport"])
	converted := observed.FilterMessage("manifest transport: local source converted").All()
	require.Len(t, converted, 1)
	require.Equal(t, "sftp", converted[0].ContextMap()["transport"])

	executor.mu.Lock()
	command := executor.command
	executor.mu.Unlock()
	require.NotNil(t, command)
	split := command.GetSplitManifest()
	require.NotNil(t, split)
	require.Equal(t, manifestSplitTestRemote+":", split.GetFs())
	require.Equal(t, "/mnt/cfs/list.txt", split.GetManifestPath())
	require.Empty(t, split.GetLocalManifestPath())
}
