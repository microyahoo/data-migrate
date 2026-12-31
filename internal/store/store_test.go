package store

import (
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

func TestRegisterWorkerDoesNotOverwriteActiveShardReservations(t *testing.T) {
	st := NewMemory()
	if err := st.RegisterWorker(&model.Worker{ID: "worker-1", ActiveShards: 2}); err != nil {
		t.Fatal(err)
	}
	if err := st.RegisterWorker(&model.Worker{ID: "worker-1", Status: model.WorkerStatusOnline}); err != nil {
		t.Fatal(err)
	}
	worker, ok := st.GetWorker("worker-1")
	if !ok || worker.ActiveShards != 2 {
		t.Fatalf("worker=%+v ok=%t, want two active shards", worker, ok)
	}
}

func TestTaskSummariesOmitFilterPathsButPreserveCount(t *testing.T) {
	st := NewMemory()
	task := &model.Task{ID: "task-summary", Owner: "alice", FilterPaths: []string{"a", "b", "c"}}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	summary := st.ListTaskSummariesByOwner("alice")
	if len(summary) != 1 {
		t.Fatalf("got %d summaries, want 1", len(summary))
	}
	if len(summary[0].FilterPaths) != 0 || summary[0].FilterPathsCount != 3 {
		t.Fatalf("summary paths=%v count=%d, want no paths and count 3", summary[0].FilterPaths, summary[0].FilterPathsCount)
	}
}

func TestTaskShardSummariesUseActiveSpeedAndLatestError(t *testing.T) {
	st := NewMemory()
	now := time.Now()
	for _, shard := range []*model.Shard{
		{ID: "active", TaskID: "task-summary", Status: model.ShardStatusRunning, AvgSpeed: 12},
		{ID: "finished", TaskID: "task-summary", Status: model.ShardStatusSucceeded, AvgSpeed: 100},
		{ID: "old-error", TaskID: "task-summary", Status: model.ShardStatusFailed, LastError: "old", UpdatedAt: now.Add(-time.Minute)},
		{ID: "new-error", TaskID: "task-summary", Status: model.ShardStatusFailed, LastError: "new", UpdatedAt: now},
	} {
		if err := st.CreateShard(shard); err != nil {
			t.Fatal(err)
		}
	}
	if got := st.LiveShardSpeed("task-summary"); got != 12 {
		t.Fatalf("live speed = %v, want 12", got)
	}
	if got := st.LatestShardError("task-summary"); got == nil || got.ID != "new-error" {
		t.Fatalf("latest error = %+v, want new-error", got)
	}
}

func TestMarkDisconnectedWorkersUnhealthy(t *testing.T) {
	st := NewMemory()
	for _, w := range []*model.Worker{
		{ID: "disconnected-healthy", ConnectionState: "disconnected", HealthState: "healthy"},
		{ID: "connected-healthy", ConnectionState: "connected", HealthState: "healthy"},
		{ID: "disconnected-unhealthy", ConnectionState: "disconnected", HealthState: "unhealthy"},
	} {
		if err := st.RegisterWorker(w); err != nil {
			t.Fatal(err)
		}
	}

	marked, err := st.MarkDisconnectedWorkersUnhealthy("Agent disconnected")
	if err != nil {
		t.Fatal(err)
	}
	if marked != 1 {
		t.Fatalf("marked = %d, want 1", marked)
	}

	target, ok := st.GetWorker("disconnected-healthy")
	if !ok || target.HealthState != "unhealthy" || target.HealthReason != "Agent disconnected" {
		t.Fatalf("disconnected+healthy worker was not repaired: %+v", target)
	}
	connected, ok := st.GetWorker("connected-healthy")
	if !ok || connected.HealthState != "healthy" {
		t.Fatalf("connected+healthy worker must stay healthy: %+v", connected)
	}
	already, ok := st.GetWorker("disconnected-unhealthy")
	if !ok || already.HealthState != "unhealthy" || already.HealthReason != "" {
		t.Fatalf("disconnected+unhealthy worker must stay untouched: %+v", already)
	}
}

// Unknown shards must stay visible to recovery for terminal cancel states as
// well: a task stuck in canceling/deleting has no other path to a terminal
// shard, and a canceled task's leftovers still occupy capacity.
func TestListUnknownShardsIncludesCanceledAndDeletingTasks(t *testing.T) {
	st := NewMemory()
	cases := []struct {
		name   string
		status model.TaskStatus
		want   bool
	}{
		{"running", model.TaskStatusRunning, true},
		{"canceling", model.TaskStatusCanceling, true},
		{"canceled", model.TaskStatusCanceled, true},
		{"deleting", model.TaskStatusDeleting, true},
		{"completed", model.TaskStatusCompleted, false},
		{"failed", model.TaskStatusFailed, false},
	}
	for _, tc := range cases {
		taskID := "task-" + tc.name
		if err := st.CreateTask(&model.Task{ID: taskID, Status: tc.status}); err != nil {
			t.Fatal(err)
		}
		if err := st.CreateShard(&model.Shard{ID: "shard-" + tc.name, TaskID: taskID, Status: model.ShardStatusUnknown}); err != nil {
			t.Fatal(err)
		}
	}
	found := make(map[string]bool)
	for _, shard := range st.ListUnknownShards(0) {
		found[shard.TaskID] = true
	}
	for _, tc := range cases {
		if got := found["task-"+tc.name]; got != tc.want {
			t.Fatalf("task %s (status=%s) included=%t, want %t", tc.name, tc.status, got, tc.want)
		}
	}
}

func TestUpdateRemotesIsAtomicOnMemoryStore(t *testing.T) {
	st := NewMemory()
	a := &model.Remote{ID: "r-a", Name: "a", Type: "s3", Params: map[string]string{"dm_region": "r"}}
	b := &model.Remote{ID: "r-b", Name: "b", Type: "s3", Params: map[string]string{"dm_region": "r"}}
	if err := st.CreateRemote(a); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRemote(b); err != nil {
		t.Fatal(err)
	}
	// Second remote is syncing, so the whole batch (including the valid first
	// change) must be rejected without altering either record.
	b.Sync = &model.RemoteSync{ID: "sync-1", Status: model.RemoteSyncRunning, Deadline: time.Now().Add(time.Minute)}
	if err := st.UpdateRemote(b); err != nil {
		t.Fatal(err)
	}
	afterA := *a
	afterA.Name = "a-updated"
	afterA.Params = map[string]string{"dm_region": "r", "dm_landing_bucket": "bucket"}
	afterB := *b
	afterB.Name = "b-updated"
	if err := st.UpdateRemotes([]*model.Remote{&afterA, &afterB}); err == nil {
		t.Fatal("expected a syncing remote to fail the batch")
	}
	gotA, _ := st.GetRemote("r-a")
	if gotA.Name != "a" || gotA.Params["dm_landing_bucket"] != "" {
		t.Fatalf("partial update was persisted: %+v", gotA)
	}
	gotB, _ := st.GetRemote("r-b")
	if gotB.Name != "b" {
		t.Fatalf("syncing remote was changed: %+v", gotB)
	}
	// Missing remote also rejects the batch without touching r-a.
	if err := st.UpdateRemotes([]*model.Remote{&afterA, {ID: "missing", Name: "x", Type: "s3"}}); err == nil {
		t.Fatal("expected missing remote to fail the batch")
	}
	gotA, _ = st.GetRemote("r-a")
	if gotA.Name != "a" {
		t.Fatalf("partial update was persisted before missing remote failure: %+v", gotA)
	}
}
