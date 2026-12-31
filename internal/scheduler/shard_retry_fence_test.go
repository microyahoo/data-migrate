package scheduler

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

type recordingAttemptFencer struct {
	store.Store
	mu     sync.Mutex
	calls  []string
	err    error
	onCall func()
}

func (r *recordingAttemptFencer) InterruptAttemptForRetry(attemptID string, _, _ uint64) (bool, error) {
	r.mu.Lock()
	r.calls = append(r.calls, attemptID)
	hook, err := r.onCall, r.err
	r.mu.Unlock()
	if hook != nil {
		hook()
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (r *recordingAttemptFencer) recorded() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.calls...)
}

func TestRecoverUnknownShardsFencesAttemptBeforeRequeue(t *testing.T) {
	mem := store.NewMemory()
	if err := mem.CreateTask(&model.Task{ID: "task-fence", Status: model.TaskStatusRunning}); err != nil {
		t.Fatal(err)
	}
	if err := mem.CreateShard(&model.Shard{
		ID: "shard-fence", TaskID: "task-fence", Status: model.ShardStatusUnknown,
		AttemptID: "attempt-fence", AssignmentVersion: 1, SchedulerEpoch: 1, WorkerID: "worker-1",
	}); err != nil {
		t.Fatal(err)
	}
	fencer := &recordingAttemptFencer{Store: mem}
	sch := New(fencer)
	sch.recoverUnknownShards()

	if calls := fencer.recorded(); len(calls) != 1 || calls[0] != "attempt-fence" {
		t.Fatalf("fenced attempts = %v, want [attempt-fence]", calls)
	}
	shard, ok := mem.GetShard("shard-fence")
	if !ok || shard.Status != model.ShardStatusPending || shard.Retries != 1 {
		t.Fatalf("shard = %+v ok=%t, want pending with one retry", shard, ok)
	}
}

func TestRecoverUnknownShardsFencesStoppedTaskShard(t *testing.T) {
	mem := store.NewMemory()
	if err := mem.CreateTask(&model.Task{ID: "task-stop", Status: model.TaskStatusDeleting}); err != nil {
		t.Fatal(err)
	}
	if err := mem.CreateShard(&model.Shard{
		ID: "shard-stop", TaskID: "task-stop", Status: model.ShardStatusUnknown,
		AttemptID: "attempt-stop", AssignmentVersion: 1, SchedulerEpoch: 1, WorkerID: "worker-1",
		UpdatedAt: time.Now().Add(-10 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	fencer := &recordingAttemptFencer{Store: mem}
	sch := New(fencer)
	sch.recoverUnknownShards()

	if calls := fencer.recorded(); len(calls) != 1 || calls[0] != "attempt-stop" {
		t.Fatalf("fenced attempts = %v, want [attempt-stop]", calls)
	}
	shard, ok := mem.GetShard("shard-stop")
	if !ok || shard.Status != model.ShardStatusCanceled {
		t.Fatalf("shard = %+v ok=%t, want canceled after the grace period", shard, ok)
	}
}

// A Worker may have lost only its control stream while its rclone job keeps
// running. The shard must stay reclaimable for a grace period instead of being
// requeued (and the old job duplicated) after the 10s recovery tick.
func TestRecoverUnknownShardsWaitsForReclaimGrace(t *testing.T) {
	mem := store.NewMemory()
	if err := mem.CreateTask(&model.Task{ID: "task-grace", Status: model.TaskStatusRunning}); err != nil {
		t.Fatal(err)
	}
	if err := mem.CreateShard(&model.Shard{
		ID: "shard-grace", TaskID: "task-grace", Status: model.ShardStatusUnknown,
		AttemptID: "attempt-grace", AssignmentVersion: 1, SchedulerEpoch: 1, WorkerID: "worker-1",
		UpdatedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	fencer := &recordingAttemptFencer{Store: mem}
	sch := New(fencer)
	sch.recoverUnknownShards()

	if calls := fencer.recorded(); len(calls) != 0 {
		t.Fatalf("fenced attempts = %v, want none inside the reclaim grace", calls)
	}
	shard, ok := mem.GetShard("shard-grace")
	if !ok || shard.Status != model.ShardStatusUnknown || shard.Retries != 0 {
		t.Fatalf("shard = %+v ok=%t, want still unknown without a retry", shard, ok)
	}
}

// The fence locks the attempt row, so a reconnect snapshot may have reclaimed
// the shard while the fence waited. The post-fence re-read must then drop the
// retry and leave the reclaim in place.
func TestRecoverUnknownShardsAbortsRetryWhenReclaimWins(t *testing.T) {
	mem := store.NewMemory()
	if err := mem.CreateTask(&model.Task{ID: "task-reclaim", Status: model.TaskStatusRunning}); err != nil {
		t.Fatal(err)
	}
	if err := mem.CreateShard(&model.Shard{
		ID: "shard-reclaim", TaskID: "task-reclaim", Status: model.ShardStatusUnknown,
		AttemptID: "attempt-reclaim", AssignmentVersion: 1, SchedulerEpoch: 1, WorkerID: "worker-1",
		UpdatedAt: time.Now().Add(-10 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	fencer := &recordingAttemptFencer{Store: mem}
	fencer.onCall = func() {
		shard, ok := mem.GetShard("shard-reclaim")
		if !ok {
			t.Fatal("shard disappeared during the fence")
		}
		shard.Status = model.ShardStatusRunning
		if err := mem.UpdateShard(shard); err != nil {
			t.Fatal(err)
		}
	}
	sch := New(fencer)
	sch.recoverUnknownShards()

	shard, ok := mem.GetShard("shard-reclaim")
	if !ok || shard.Status != model.ShardStatusRunning || shard.Retries != 0 {
		t.Fatalf("shard = %+v ok=%t, want the reconnect reclaim preserved without a retry", shard, ok)
	}
}

// A stale shard copy must not requeue an attempt that has just completed. The
// Agent terminal event updates the attempt and its shard in one transaction,
// so the post-fence re-read sees the terminal shard even though the caller's
// copy still says unknown.
func TestFenceAttemptForShardRejectsStaleCopy(t *testing.T) {
	mem := store.NewMemory()
	if err := mem.CreateTask(&model.Task{ID: "task-stale", Status: model.TaskStatusRunning}); err != nil {
		t.Fatal(err)
	}
	if err := mem.CreateShard(&model.Shard{
		ID: "shard-stale", TaskID: "task-stale", Status: model.ShardStatusUnknown,
		AttemptID: "attempt-stale", AssignmentVersion: 1, SchedulerEpoch: 1, WorkerID: "worker-1",
	}); err != nil {
		t.Fatal(err)
	}
	stale, ok := mem.GetShard("shard-stale")
	if !ok {
		t.Fatal("shard missing")
	}
	live, ok := mem.GetShard("shard-stale")
	if !ok {
		t.Fatal("shard missing")
	}
	live.Status = model.ShardStatusSucceeded
	if err := mem.UpdateShard(live); err != nil {
		t.Fatal(err)
	}

	fencer := &recordingAttemptFencer{Store: mem}
	sch := New(fencer)
	if sch.fenceAttemptForShard(stale) {
		t.Fatal("stale unknown copy accepted after the shard completed")
	}
}

func TestRecoverUnknownShardsLeavesShardWhenFenceFails(t *testing.T) {
	mem := store.NewMemory()
	if err := mem.CreateTask(&model.Task{ID: "task-fail", Status: model.TaskStatusRunning}); err != nil {
		t.Fatal(err)
	}
	if err := mem.CreateShard(&model.Shard{
		ID: "shard-fail", TaskID: "task-fail", Status: model.ShardStatusUnknown,
		AttemptID: "attempt-fail", AssignmentVersion: 1, SchedulerEpoch: 1, WorkerID: "worker-1",
	}); err != nil {
		t.Fatal(err)
	}
	fencer := &recordingAttemptFencer{Store: mem, err: errors.New("store unavailable")}
	sch := New(fencer)
	sch.recoverUnknownShards()

	shard, ok := mem.GetShard("shard-fail")
	if !ok || shard.Status != model.ShardStatusUnknown || shard.Retries != 0 {
		t.Fatalf("shard = %+v ok=%t, want still unknown without a retry", shard, ok)
	}
}
