package api

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
	"go.uber.org/zap"
)

var errManifestImport = errors.New("manifest import failed")

func TestReconcileManifestShardsRecoversLostEvents(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task", ManifestMode: true, ManifestVersion: "v1", Status: model.TaskStatusImporting}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	parts := []*agentv1.ManifestShard{{Path: "/work/part-000001.txt", Lines: 2}, {Path: "/work/part-000002.txt", Lines: 1}}
	for i := 0; i < 2; i++ {
		if err := srv.reconcileManifestShards(task.ID, "v1", parts); err != nil {
			t.Fatal(err)
		}
		if got := len(st.ListShardsByTask(task.ID)); got != 2 {
			t.Fatalf("shards=%d", got)
		}
	}
	if err := st.UpdateTaskStatus(task.ID, model.TaskStatusCanceled, "", task.UpdatedAt); err != nil {
		t.Fatal(err)
	}
	parts = append(parts, &agentv1.ManifestShard{Path: "/work/part-000003.txt", Lines: 1})
	if err := srv.reconcileManifestShards(task.ID, "v1", parts); err == nil {
		t.Fatal("late shard should be fenced")
	}
	if got := len(st.ListShardsByTask(task.ID)); got != 2 {
		t.Fatalf("canceled task gained shards: %d", got)
	}
}

func TestInternalSplitAdmissionFailureFailsParentTask(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task", Status: model.TaskStatusImporting}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	w := &manifestSplitResponse{server: srv, taskID: task.ID}
	w.WriteHeader(503)
	_, _ = w.Write([]byte(`{"error":"processor unavailable"}`))
	got, _ := st.GetTask(task.ID)
	if got.Status != model.TaskStatusFailed || got.LastError != "admit manifest split: processor unavailable" {
		t.Fatalf("task=%+v", got)
	}
}

func TestCandidateManifestMountDoesNotConstrainCopyWorkers(t *testing.T) {
	st := store.NewMemory()
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.AgentCommands = &fakeAgentCommandExecutor{result: &agentv1.ManifestSplitResult{
		TotalLines: 1, Shards: []*agentv1.ManifestShard{{Path: "/work/part-000001.txt", Lines: 1}}, CommitMarker: "/work/_COMMITTED.json",
	}}
	createSplitRemote(t, st)
	registerSplitWorker(t, st, "worker-b", "region-b")
	id := createManifestTaskWithEndpoints(t, srv, "source-s3:bucket", "target-s3:bucket", "worker-b")
	if _, err := postPathsFile(t, srv, id, "localbox:input/list.txt"); err != nil {
		t.Fatal(err)
	}
	if entry, ok := srv.manifestImports.Load(id); ok {
		<-entry.(*manifestImportEntry).done
	}
	task, _ := st.GetTask(id)
	if task.ManifestState != model.ManifestStateCommitted || task.ManifestProducerWorkerID != "worker-b" {
		t.Fatalf("task=%+v", task)
	}
}

func TestFailManifestImportMarksFailed(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-import", Status: model.TaskStatusImporting}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := &Server{Store: st, Hub: NewEventHub(nil, "")}

	srv.failManifestImport(task.ID, errManifestImport)

	stored, ok := st.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found")
	}
	if stored.Status != model.TaskStatusFailed {
		t.Fatalf("status = %s, want failed", stored.Status)
	}
	if stored.LastError != errManifestImport.Error() {
		t.Fatalf("last_error = %q, want %q", stored.LastError, errManifestImport.Error())
	}
}

func TestManifestShardEventsRespectVersionAndCancellationFence(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-import", ManifestMode: true, ManifestVersion: "v1", Status: model.TaskStatusImporting}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	write := func(index uint32, version string) {
		srv.HandleManifestShardWritten(&agentv1.ManifestShardWritten{
			TaskId: task.ID, ManifestVersion: version, ShardIndex: index,
			Shard:               &agentv1.ManifestShard{Path: "artifact:parts/part.txt", Lines: 2, Bytes: 10},
			TotalLinesProcessed: uint64(index * 2), ShardSha256: "abc",
		})
	}
	write(1, "v1")
	if got := len(st.ListShardsByTask(task.ID)); got != 1 {
		t.Fatalf("shards after accepted event = %d, want 1", got)
	}
	if current, _ := st.GetTask(task.ID); current.ManifestProducedShards != 1 || current.ManifestState != model.ManifestStateListing {
		t.Fatalf("manifest progress = %+v", current)
	}
	if err := st.UpdateTaskStatus(task.ID, model.TaskStatusCanceling, "", task.UpdatedAt); err != nil {
		t.Fatal(err)
	}
	write(2, "v1")
	write(3, "stale-version")
	if got := len(st.ListShardsByTask(task.ID)); got != 1 {
		t.Fatalf("late events created %d shards after cancellation, want 1", got)
	}
}

func TestFailManifestImportYieldsToCancel(t *testing.T) {
	for _, status := range []model.TaskStatus{
		model.TaskStatusCanceling, model.TaskStatusCanceled, model.TaskStatusDeleting,
	} {
		st := store.NewMemory()
		task := &model.Task{ID: "task-import", Status: status}
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		srv := &Server{Store: st, Hub: NewEventHub(nil, "")}

		srv.failManifestImport(task.ID, errManifestImport)

		stored, ok := st.GetTask(task.ID)
		if !ok {
			t.Fatal("task not found")
		}
		if stored.Status != status {
			t.Fatalf("status = %s, want %s (cancel/delete must win)", stored.Status, status)
		}
		if stored.LastError != "" {
			t.Fatalf("last_error = %q, want empty", stored.LastError)
		}
	}
}

func TestReportOrphanManifestTempsKeepsFiles(t *testing.T) {
	dir := t.TempDir()
	oldPath := filepath.Join(dir, "dataflux-manifest-old")
	recentPath := filepath.Join(dir, "dataflux-manifest-recent")
	otherPath := filepath.Join(dir, "other-temp")
	for _, name := range []string{oldPath, recentPath, otherPath} {
		if err := os.WriteFile(name, []byte("manifest"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now()
	oldTime := now.Add(-2 * time.Hour)
	if err := os.Chtimes(oldPath, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(recentPath, now.Add(-10*time.Minute), now.Add(-10*time.Minute)); err != nil {
		t.Fatal(err)
	}

	found, err := reportOrphanManifestTemps(zap.NewNop(), dir, now, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if found != 1 {
		t.Fatalf("found = %d, want 1", found)
	}
	for _, name := range []string{oldPath, recentPath, otherPath} {
		if _, err := os.Stat(name); err != nil {
			t.Fatalf("scan must not remove %s: %v", name, err)
		}
	}
}

func TestShutdownManifestImportsCancelsLocalImportAndMarksTaskFailed(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID:               "task-local-shutdown",
		Status:           model.TaskStatusImporting,
		ManifestMode:     true,
		ManifestFileName: "paths.txt",
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(&model.Shard{ID: "partial-local-shard", TaskID: task.ID, Status: model.ShardStatusPending}); err != nil {
		t.Fatal(err)
	}
	tmpPath := filepath.Join(t.TempDir(), "dataflux-manifest-upload")
	if err := os.WriteFile(tmpPath, []byte("a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	close(done)
	srv := &Server{Store: st, Hub: NewEventHub(nil, "")}
	srv.manifestImports.Store(task.ID, &manifestImportEntry{
		cancel:  cancel,
		done:    done,
		local:   true,
		tmpPath: tmpPath,
	})

	if got := srv.ShutdownManifestImports(context.Background()); got != 1 {
		t.Fatalf("shutdown imports = %d, want 1", got)
	}
	if _, err := os.Stat(tmpPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("local temp still exists, stat error=%v", err)
	}
	stored, ok := st.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found")
	}
	if stored.Status != model.TaskStatusFailed {
		t.Fatalf("status = %s, want failed", stored.Status)
	}
	if stored.LastError == "" {
		t.Fatal("shutdown interruption error was not recorded")
	}
	if shards := st.ListShardsByTask(task.ID); len(shards) != 0 {
		t.Fatalf("partial shards = %d, want 0", len(shards))
	}
	cancel()
}

func TestRecoverInterruptedLocalManifestImportsLeavesPendingUploadAlone(t *testing.T) {
	st := store.NewMemory()
	interrupted := &model.Task{
		ID:               "task-interrupted",
		Status:           model.TaskStatusImporting,
		ManifestMode:     true,
		ManifestFileName: "paths.txt",
	}
	waiting := &model.Task{ID: "task-waiting", Status: model.TaskStatusImporting, ManifestMode: true}
	for _, task := range []*model.Task{interrupted, waiting} {
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
	}
	srv := &Server{Store: st, Hub: NewEventHub(nil, "")}
	if got := srv.RecoverInterruptedLocalManifestImports(); got != 1 {
		t.Fatalf("recovered = %d, want 1", got)
	}
	interruptedStored, _ := st.GetTask(interrupted.ID)
	waitingStored, _ := st.GetTask(waiting.ID)
	if interruptedStored.Status != model.TaskStatusFailed {
		t.Fatalf("interrupted status = %s, want failed", interruptedStored.Status)
	}
	if waitingStored.Status != model.TaskStatusImporting {
		t.Fatalf("waiting status = %s, want importing", waitingStored.Status)
	}
}
