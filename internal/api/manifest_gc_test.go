package api

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

type fakeGCWorker struct {
	unavailableWorkerOperations

	mu      sync.Mutex
	entries []*agentv1.ManifestDirEntry
	deleted []string
	scan    func(root, after string) (*agentv1.ScanManifestDirsResult, error)

	insightEntries []*agentv1.InsightTaskDirEntry
	insightDeleted []string
	insightScan    func(root, after string) (*agentv1.ScanInsightTaskDirsResult, error)
}

func (f *fakeGCWorker) ScanInsightTaskDirs(_ context.Context, root, after string, _ uint32) (*agentv1.ScanInsightTaskDirsResult, error) {
	f.mu.Lock()
	scan := f.insightScan
	entries := f.insightEntries
	f.mu.Unlock()
	if scan != nil {
		return scan(root, after)
	}
	return &agentv1.ScanInsightTaskDirsResult{Entries: entries}, nil
}

func (f *fakeGCWorker) DeleteInsightTaskDir(_ context.Context, _, jobID string) (*agentv1.DeleteInsightTaskDirResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.insightDeleted = append(f.insightDeleted, jobID)
	return &agentv1.DeleteInsightTaskDirResult{Deleted: true}, nil
}

func (f *fakeGCWorker) ScanManifestDirs(_ context.Context, root, after string, _ uint32) (*agentv1.ScanManifestDirsResult, error) {
	f.mu.Lock()
	scan := f.scan
	entries := f.entries
	f.mu.Unlock()
	if scan != nil {
		return scan(root, after)
	}
	return &agentv1.ScanManifestDirsResult{Entries: entries}, nil
}

func (f *fakeGCWorker) DeleteManifestDir(_ context.Context, _, taskID, version string) (*agentv1.DeleteManifestDirResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, taskID+"/"+version)
	return &agentv1.DeleteManifestDirResult{Deleted: true}, nil
}

func newGCFixture(t *testing.T) (*Server, *store.Memory, *fakeGCWorker) {
	t.Helper()
	return newGCFixtureWithCapabilities(t, agentcontract.ManifestDirGCCapability, agentcontract.InsightDirGCCapability)
}

func newGCFixtureWithCapabilities(t *testing.T, capabilities ...string) (*Server, *store.Memory, *fakeGCWorker) {
	t.Helper()
	st := store.NewMemory()
	worker := &model.Worker{
		ID: "gc-worker", Region: "region-a",
		Status: model.WorkerStatusOnline, ConnectionState: "connected",
		SchedulingState: "enabled", HealthState: "healthy", LastSeen: time.Now().UTC(),
		AgentCapabilities: capabilities,
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	if err := st.SetRegionManifestDir("region-a", "/mnt/manifests"); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	agent := &fakeGCWorker{}
	srv.workerOperationsFactory = func(*model.Worker) workerOperations { return agent }
	return srv, st, agent
}

func TestReconcileManifestDirsDeletesOnlyUnreferencedVersions(t *testing.T) {
	srv, st, agent := newGCFixture(t)
	now := time.Now().UTC()
	for _, task := range []*model.Task{
		{ID: "task-keep", Status: model.TaskStatusCompleted, ManifestVersion: "manifest_2", CreatedAt: now, UpdatedAt: now},
	} {
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
	}
	agent.entries = []*agentv1.ManifestDirEntry{
		{TaskId: "task-keep", Version: "manifest_2", Path: "/mnt/manifests/sync-tasks/task-keep/manifests/v2"},
		{TaskId: "task-keep", Version: "manifest_1", Path: "/mnt/manifests/sync-tasks/task-keep/manifests/v1"},
		{TaskId: "task-gone", Version: "manifest_1", Path: "/mnt/manifests/sync-tasks/task-gone/manifests/v1"},
	}

	srv.reconcileManifestDirs(context.Background())

	got := map[string]bool{}
	for _, id := range agent.deleted {
		got[id] = true
	}
	if got["task-keep/manifest_2"] {
		t.Fatal("deleted the version the task still references")
	}
	if !got["task-keep/manifest_1"] || !got["task-gone/manifest_1"] {
		t.Fatalf("deleted = %v, want the stale version and the deleted task only", agent.deleted)
	}
}

type failingVersionStore struct {
	store.Store
}

func (failingVersionStore) LookupTaskVersions(context.Context, []string) (map[string]string, error) {
	return nil, errors.New("db is down")
}

func TestReconcileManifestDirsAbortsOnLookupError(t *testing.T) {
	srv, st, agent := newGCFixture(t)
	now := time.Now().UTC()
	if err := st.CreateTask(&model.Task{
		ID: "task-keep", Status: model.TaskStatusCompleted, ManifestVersion: "manifest_2",
		CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	srv.Store = failingVersionStore{Store: st}
	agent.entries = []*agentv1.ManifestDirEntry{
		{TaskId: "task-keep", Version: "manifest_1"},
		{TaskId: "task-gone", Version: "manifest_1"},
	}

	srv.reconcileManifestDirs(context.Background())

	if len(agent.deleted) != 0 {
		t.Fatalf("deleted %v while task lookup was failing", agent.deleted)
	}
}

// The Agent pages by task directory; a page whose task directories hold no
// manifest versions has no entries but a non-empty next_after, and the walk
// must continue. Non-version entries (e.g. size-probe) are never deleted.
func TestReconcileManifestDirsContinuesPastEmptyPagesAndSkipsProbes(t *testing.T) {
	srv, st, agent := newGCFixture(t)
	now := time.Now().UTC()
	if err := st.CreateTask(&model.Task{
		ID: "task-keep", Status: model.TaskStatusCompleted, ManifestVersion: "manifest_2",
		CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	var roots []string
	agent.scan = func(root, after string) (*agentv1.ScanManifestDirsResult, error) {
		roots = append(roots, root)
		switch after {
		case "":
			return &agentv1.ScanManifestDirsResult{NextAfter: "task-b"}, nil
		case "task-b":
			return &agentv1.ScanManifestDirsResult{
				Entries: []*agentv1.ManifestDirEntry{
					{TaskId: "task-gone", Version: "manifest_1"},
					{TaskId: "task-keep", Version: "size-probe"},
					{TaskId: "task-keep", Version: "manifest_2"},
				},
			}, nil
		default:
			t.Fatalf("unexpected after=%q", after)
			return nil, nil
		}
	}

	srv.reconcileManifestDirs(context.Background())

	if len(agent.deleted) != 1 || agent.deleted[0] != "task-gone/manifest_1" {
		t.Fatalf("deleted = %v, want only task-gone/manifest_1", agent.deleted)
	}
	if len(roots) == 0 || roots[0] != "/mnt/manifests" {
		t.Fatalf("scan roots = %v, want the configured region root", roots)
	}
}

// insight artifacts are judged against the job record: a running job keeps its
// directories no matter how stale they are, a terminal one starts a seven-day
// clock, and a deleted job record leaves no owner at all.
func TestReconcileInsightTaskDirsDeletesOnlyExpiredTerminalJobs(t *testing.T) {
	srv, st, agent := newGCFixture(t)
	now := time.Now().UTC()
	for _, task := range []*model.DiffManifestTask{
		{ID: "job-running", Status: model.DiffManifestListing, CreatedAt: now.Add(-30 * 24 * time.Hour), UpdatedAt: now},
		{ID: "job-stuck", Status: model.DiffManifestComparing, CreatedAt: now.Add(-30 * 24 * time.Hour), UpdatedAt: now.Add(-30 * 24 * time.Hour)},
		{ID: "job-expired", Status: model.DiffManifestCompleted, CreatedAt: now.Add(-30 * 24 * time.Hour), UpdatedAt: now.Add(-8 * 24 * time.Hour)},
		{ID: "job-fresh", Status: model.DiffManifestFailed, CreatedAt: now.Add(-2 * 24 * time.Hour), UpdatedAt: now.Add(-24 * time.Hour)},
	} {
		if err := st.CreateDiffManifestTask(task); err != nil {
			t.Fatal(err)
		}
	}
	agent.insightEntries = []*agentv1.InsightTaskDirEntry{
		{JobId: "job-running"}, {JobId: "job-stuck"}, {JobId: "job-expired"},
		{JobId: "job-fresh"}, {JobId: "job-gone"},
	}

	srv.reconcileManifestDirs(context.Background())

	got := map[string]bool{}
	for _, id := range agent.insightDeleted {
		got[id] = true
	}
	if len(agent.insightDeleted) != 2 || !got["job-expired"] || !got["job-gone"] {
		t.Fatalf("deleted = %v, want only job-expired and job-gone", agent.insightDeleted)
	}
}

func TestReconcileInsightTaskDirsAbortsOnLookupError(t *testing.T) {
	srv, st, agent := newGCFixture(t)
	now := time.Now().UTC()
	if err := st.CreateDiffManifestTask(&model.DiffManifestTask{
		ID: "job-gone", Status: model.DiffManifestCompleted, CreatedAt: now, UpdatedAt: now.Add(-8 * 24 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	srv.Store = failingDiffManifestStateStore{Store: st}
	agent.insightEntries = []*agentv1.InsightTaskDirEntry{{JobId: "job-gone"}, {JobId: "job-missing"}}

	srv.reconcileManifestDirs(context.Background())

	if len(agent.insightDeleted) != 0 {
		t.Fatalf("deleted %v while job lookup was failing", agent.insightDeleted)
	}
}

// The insight sweep is its own capability: a Worker that only reconciles
// manifest versions must not receive the new commands during a rolling upgrade.
func TestReconcileInsightTaskDirsSkipsWorkersWithoutCapability(t *testing.T) {
	srv, st, agent := newGCFixtureWithCapabilities(t, agentcontract.ManifestDirGCCapability)
	now := time.Now().UTC()
	if err := st.CreateDiffManifestTask(&model.DiffManifestTask{
		ID: "job-gone", Status: model.DiffManifestCompleted, CreatedAt: now, UpdatedAt: now.Add(-8 * 24 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	agent.insightEntries = []*agentv1.InsightTaskDirEntry{{JobId: "job-gone"}}

	srv.reconcileManifestDirs(context.Background())

	if len(agent.insightDeleted) != 0 {
		t.Fatalf("deleted %v on a Worker without %s", agent.insightDeleted, agentcontract.InsightDirGCCapability)
	}
}

// Paging is by job directory; a page can be empty (nothing new to reconcile)
// while more job IDs remain, and the walk must continue rather than stop.
func TestReconcileInsightTaskDirsContinuesPastEmptyPages(t *testing.T) {
	srv, st, agent := newGCFixture(t)
	now := time.Now().UTC()
	if err := st.CreateDiffManifestTask(&model.DiffManifestTask{
		ID: "job-expired", Status: model.DiffManifestCanceled, CreatedAt: now.Add(-30 * 24 * time.Hour), UpdatedAt: now.Add(-10 * 24 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	agent.insightScan = func(_ string, after string) (*agentv1.ScanInsightTaskDirsResult, error) {
		switch after {
		case "":
			return &agentv1.ScanInsightTaskDirsResult{NextAfter: "job-a"}, nil
		case "job-a":
			return &agentv1.ScanInsightTaskDirsResult{
				Entries: []*agentv1.InsightTaskDirEntry{{JobId: "job-expired"}},
			}, nil
		default:
			t.Fatalf("unexpected after=%q", after)
			return nil, nil
		}
	}

	srv.reconcileManifestDirs(context.Background())

	if len(agent.insightDeleted) != 1 || agent.insightDeleted[0] != "job-expired" {
		t.Fatalf("deleted = %v, want only job-expired", agent.insightDeleted)
	}
}

type failingDiffManifestStateStore struct {
	store.Store
}

func (failingDiffManifestStateStore) LookupDiffManifestTaskStates(context.Context, []string) (map[string]store.DiffManifestTaskState, error) {
	return nil, errors.New("db is down")
}
