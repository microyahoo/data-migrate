package api

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// newSplitCommitFixture builds the minimum a split commit needs: a memory store,
// a scheduler whose wake channel is observable, and a task in the given status.
func newSplitCommitFixture(t *testing.T, status model.TaskStatus) (*Server, *scheduler.Scheduler, *store.Memory, string) {
	t.Helper()
	st := store.NewMemory()
	sch := scheduler.New(st)
	server := NewServer(st, sch, nil, nil, nil)

	task := &model.Task{
		ID: "task-split-commit", Name: "split-commit", Owner: "alice",
		SourceFS: "r:/src", DestinationFS: "r:/dst",
		FilterType: model.FilterFileList, ManifestMode: true,
		ManifestVersion: "manifest-test",
		Status:          status, CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	sch.DrainWake()
	return server, sch, st, task.ID
}

func splitResult() *agentv1.ManifestSplitResult {
	return &agentv1.ManifestSplitResult{
		TotalLines: 20,
		Shards: []*agentv1.ManifestShard{
			{Path: "s3:bucket/part-1.txt", Lines: 10, Bytes: 100},
			{Path: "s3:bucket/part-2.txt", Lines: 10, Bytes: 100},
		},
		CommitMarker: "s3:bucket/_COMMITTED.json",
	}
}

// TestCommitRemoteSplitAlreadyRunningRefreshesButDoesNotWake is the regression
// guard: the shards arrive through HandleManifestShardWritten, whose first call
// promotes the task, so by commit time the promotion is a no-op. The counters and
// the task_updated event must still be published, and no extra dispatch is asked
// for.
func TestCommitRemoteSplitAlreadyRunningRefreshesButDoesNotWake(t *testing.T) {
	server, sch, st, taskID := newSplitCommitFixture(t, model.TaskStatusRunning)
	ch := server.Hub.Subscribe()
	t.Cleanup(func() { server.Hub.Unsubscribe(ch) })

	committed, err := server.commitRemoteSplit(taskID, "manifest-test", splitResult())
	if err != nil {
		t.Fatalf("commitRemoteSplit: %v", err)
	}
	if !committed {
		t.Fatal("expected the commit to win")
	}

	stored, ok := st.GetTask(taskID)
	if !ok {
		t.Fatal("task disappeared")
	}
	if stored.ManifestLines != 20 {
		t.Fatalf("ManifestLines = %d, want 20 (the commit did not persist)", stored.ManifestLines)
	}
	if stored.ManifestShards != 2 {
		t.Fatalf("ManifestShards = %d, want 2", stored.ManifestShards)
	}
	if stored.ManifestCommitMarker != "s3:bucket/_COMMITTED.json" {
		t.Fatalf("commit marker = %q", stored.ManifestCommitMarker)
	}
	// The publish is what early-returning on !promoted drops, so observe it
	// directly: the commit itself already wrote the columns above.
	if !receivedEvent(t, ch, "task_updated", time.Second) {
		t.Fatal("the commit must publish task_updated even when promotion is a no-op, " +
			"otherwise the UI stays on the pre-commit counts")
	}
	if sch.WakeProbe() {
		t.Fatal("a task that was already running must not request another dispatch")
	}
}

// TestCommitRemoteSplitImportingPromotesAndWakes covers the other side: nothing
// promoted the task yet, so this commit exposes the shards and must wake.
func TestCommitRemoteSplitImportingPromotesAndWakes(t *testing.T) {
	server, sch, st, taskID := newSplitCommitFixture(t, model.TaskStatusImporting)

	committed, err := server.commitRemoteSplit(taskID, "manifest-test", splitResult())
	if err != nil {
		t.Fatalf("commitRemoteSplit: %v", err)
	}
	if !committed {
		t.Fatal("expected the commit to win")
	}

	stored, ok := st.GetTask(taskID)
	if !ok {
		t.Fatal("task disappeared")
	}
	if stored.Status != model.TaskStatusRunning {
		t.Fatalf("status = %s, want running", stored.Status)
	}
	if !sch.WakeProbe() {
		t.Fatal("promoting the task must wake the dispatcher; without it the " +
			"shards wait for the 30s safety-net tick")
	}
}

// TestCommitRemoteSplitCanceledDoesNotPromoteOrWake makes sure a task that lost
// the race to a cancel/delete is left alone.
func TestCommitRemoteSplitCanceledDoesNotPromoteOrWake(t *testing.T) {
	server, sch, st, taskID := newSplitCommitFixture(t, model.TaskStatusCanceled)

	committed, err := server.commitRemoteSplit(taskID, "manifest-test", splitResult())
	if err != nil {
		t.Fatalf("commitRemoteSplit: %v", err)
	}
	if committed {
		t.Fatal("a canceled task must not report a successful commit; " +
			"the caller would log a completion for work that never ran")
	}

	stored, ok := st.GetTask(taskID)
	if !ok {
		t.Fatal("task disappeared")
	}
	if stored.Status != model.TaskStatusCanceled {
		t.Fatalf("status = %s, want canceled", stored.Status)
	}
	if sch.WakeProbe() {
		t.Fatal("a canceled task must not request a dispatch")
	}
}

// receivedEvent drains ch until it sees eventType or the deadline passes.
//
// Reading the subscription synchronously avoids sharing a map with a background
// goroutine, which raced under -race, and leaves no reader behind.
func receivedEvent(t *testing.T, ch chan []byte, eventType string, wait time.Duration) bool {
	t.Helper()
	deadline := time.After(wait)
	for {
		select {
		case raw, ok := <-ch:
			if !ok {
				return false
			}
			var ev struct {
				Type string `json:"type"`
			}
			if err := json.Unmarshal(raw, &ev); err == nil && ev.Type == eventType {
				return true
			}
		case <-deadline:
			return false
		}
	}
}

// faultyCommitStore wraps a Store and makes the manifest commit fail, so the
// error path of commitRemoteSplit can be driven deterministically.
//
// Embedding the interface means only the methods under test need overriding; the
// rest fall through to the memory store.
type faultyCommitStore struct {
	store.Store
}

func (f faultyCommitStore) CommitTaskManifest(string, string, int, int, string, time.Time) (bool, error) {
	return false, errors.New("disk full")
}

// TestCommitRemoteSplitReportsFalseOnError pins the bool contract: an error means
// the commit did not complete, so the bool is false and a caller that reads only
// the bool cannot mistake a failure for success.
func TestCommitRemoteSplitReportsFalseOnError(t *testing.T) {
	mem := store.NewMemory()
	sch := scheduler.New(mem)
	server := NewServer(faultyCommitStore{mem}, sch, nil, nil, nil)
	sch.DrainWake()

	committed, err := server.commitRemoteSplit("task-commit-error", "manifest-test", splitResult())
	if err == nil {
		t.Fatal("expected the wrapped store to fail the commit")
	}
	if committed {
		t.Fatalf("committed = true alongside error %v; callers that read only the "+
			"bool would treat a failed commit as success", err)
	}
	if !strings.Contains(err.Error(), "persist manifest info") {
		t.Fatalf("error %q should name the failing step", err)
	}
	if sch.WakeProbe() {
		t.Fatal("a failed commit must not request a dispatch")
	}
}

// TestCommitRemoteSplitMissingTaskIsNotCommitted covers a task that is gone by
// the time the commit runs.
//
// The assertion stays on the store-independent contract. The two stores disagree
// on how they report a missing row — Memory returns an error, PG's conditional
// UPDATE returns (false, nil) — and both are handled the same by the caller, so
// pinning either shape here would only lock in a test double's habit.
func TestCommitRemoteSplitMissingTaskIsNotCommitted(t *testing.T) {
	server, sch, _, _ := newSplitCommitFixture(t, model.TaskStatusImporting)
	sch.DrainWake()

	committed, _ := server.commitRemoteSplit("task-that-does-not-exist", "manifest-test", splitResult())
	if committed {
		t.Fatal("a missing task must not report a successful commit")
	}
	if sch.WakeProbe() {
		t.Fatal("a missing task must not request a dispatch")
	}
}

// The commit publishes task_updated from inside the import goroutine, before
// its deferred manifestImports cleanup, so manifestProgressComplete still
// reports "in progress" at that instant. The event must nevertheless carry the
// freshly committed manifest line count instead of the pre-commit persisted
// total_files snapshot.
func TestCommitRemoteSplitPublishesManifestDenominatorDuringImport(t *testing.T) {
	server, _, st, taskID := newSplitCommitFixture(t, model.TaskStatusRunning)
	ch := server.Hub.Subscribe()
	t.Cleanup(func() { server.Hub.Unsubscribe(ch) })

	// The row still holds the pre-commit (or historical, undershooting) value.
	stale, ok := st.GetTask(taskID)
	if !ok {
		t.Fatal("task disappeared")
	}
	stale.TotalFiles = 12215
	if err := st.UpdateTask(stale); err != nil {
		t.Fatal(err)
	}

	// The real commit runs inside the goroutine that owns this entry; the
	// deferred CompareAndDelete has not run yet when task_updated is published.
	server.manifestImports.Store(taskID, &manifestImportEntry{})
	t.Cleanup(func() { server.manifestImports.Delete(taskID) })

	if _, err := server.commitRemoteSplit(taskID, "manifest-test", splitResult()); err != nil {
		t.Fatalf("commitRemoteSplit: %v", err)
	}

	for {
		select {
		case raw := <-ch:
			var env struct {
				Type    string `json:"type"`
				Payload struct {
					TotalFiles int64 `json:"total_files"`
				} `json:"payload"`
			}
			if err := json.Unmarshal(raw, &env); err != nil {
				t.Fatal(err)
			}
			if env.Type != "task_updated" {
				continue
			}
			if env.Payload.TotalFiles != 20 {
				t.Fatalf("task_updated total_files = %d, want the committed 20 manifest lines", env.Payload.TotalFiles)
			}
			return
		case <-time.After(time.Second):
			t.Fatal("no task_updated event published by the commit")
		}
	}
}
