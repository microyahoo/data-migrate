package scheduler

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

const (
	poolTestMountSrc = "/data/localbox"
	poolTestMountDst = "/data/dstbox"
)

// newPoolTestStore makes alice the only member of pool biz_a.
func newPoolTestStore(t *testing.T) *store.Memory {
	t.Helper()
	st := store.NewMemory()
	createMountedLocalRemote(t, st, "localbox", "region-a", poolTestMountSrc)
	createMountedLocalRemote(t, st, "dstbox", "region-a", poolTestMountDst)
	if err := st.CreatePool(&model.Pool{ID: "pool-a", Code: "biz_a", Name: "A"}); err != nil {
		t.Fatal(err)
	}
	if err := st.SetPoolMembers("pool-a", []string{"alice"}); err != nil {
		t.Fatal(err)
	}
	return st
}

func newPoolWorker(id string) *model.Worker {
	now := time.Now().UTC()
	return &model.Worker{
		ID: id, Region: "region-a", ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
		LocalMountPoints: []string{poolTestMountSrc, poolTestMountDst}, LocalMountCheckedAt: &now,
	}
}

func addPoolWorker(t *testing.T, st *store.Memory, w *model.Worker, pool string) {
	t.Helper()
	if err := st.RegisterWorker(w); err != nil {
		t.Fatal(err)
	}
	if pool != model.DefaultPool {
		if err := st.SetWorkerPool(w.ID, pool); err != nil {
			t.Fatal(err)
		}
	}
}
func newPoolTask(id, owner string) *model.Task {
	task := newLocalPairTask(id)
	task.Status = model.TaskStatusRunning
	task.OwnerUsername = owner
	return task
}

func TestPickDispatchCandidatePrefersHomePool(t *testing.T) {
	st := newPoolTestStore(t)
	addPoolWorker(t, st, newPoolWorker("worker-default"), model.DefaultPool)
	addPoolWorker(t, st, newPoolWorker("worker-a"), "biz_a")
	sch := New(st)
	task := newPoolTask("task-1", "alice")

	for i := 0; i < 5; i++ {
		candidate, err := sch.pickDispatchCandidate(task)
		if err != nil {
			t.Fatal(err)
		}
		if candidate.worker.ID != "worker-a" || candidate.pool != "biz_a" || candidate.overflowed {
			t.Fatalf("candidate = worker %s pool %q overflowed %v, want worker-a in biz_a", candidate.worker.ID, candidate.pool, candidate.overflowed)
		}
	}
}

func TestPickDispatchCandidateOverflowsToDefault(t *testing.T) {
	cases := []struct {
		name  string
		setup func(*model.Worker)
	}{
		{"full", func(w *model.Worker) { w.MaxShards = 1; w.ActiveShards = 1 }},
		{"offline", func(w *model.Worker) { w.ConnectionState = "disconnected" }},
		{"drained", func(w *model.Worker) { w.SchedulingState = "disabled" }},
		{"missing mount", func(w *model.Worker) { w.LocalMountPoints = []string{poolTestMountSrc} }},
		{"no workers", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := newPoolTestStore(t)
			addPoolWorker(t, st, newPoolWorker("worker-default"), model.DefaultPool)
			if tc.setup != nil {
				w := newPoolWorker("worker-a")
				tc.setup(w)
				addPoolWorker(t, st, w, "biz_a")
			}
			candidate, err := New(st).pickDispatchCandidate(newPoolTask("task-1", "alice"))
			if err != nil {
				t.Fatal(err)
			}
			if candidate.worker.ID != "worker-default" || candidate.pool != model.DefaultPool || !candidate.overflowed {
				t.Fatalf("candidate = worker %s pool %q overflowed %v, want overflow to worker-default", candidate.worker.ID, candidate.pool, candidate.overflowed)
			}
		})
	}
}
func TestPickDispatchCandidateErrorHidesDedicatedPool(t *testing.T) {
	st := newPoolTestStore(t)
	full := func(id string) *model.Worker {
		w := newPoolWorker(id)
		w.MaxShards, w.ActiveShards = 1, 1
		return w
	}
	addPoolWorker(t, st, full("worker-default"), model.DefaultPool)
	addPoolWorker(t, st, full("worker-a"), "biz_a")

	_, err := New(st).pickDispatchCandidate(newPoolTask("task-1", "alice"))
	if err == nil {
		t.Fatal("expected capacity error")
	}
	if msg := err.Error(); strings.Contains(msg, "worker-a") || strings.Contains(msg, "biz_a") {
		t.Fatalf("error leaks dedicated pool: %v", err)
	}
}

func TestPickDispatchCandidateTaskLimitDoesNotOverflow(t *testing.T) {
	st := newPoolTestStore(t)
	addPoolWorker(t, st, newPoolWorker("worker-default"), model.DefaultPool)
	addPoolWorker(t, st, newPoolWorker("worker-a"), "biz_a")
	task := newPoolTask("task-1", "alice")
	task.MaxShardsPerWorker = 1
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(&model.Shard{ID: "active", TaskID: task.ID, WorkerID: "worker-a", Status: model.ShardStatusRunning}); err != nil {
		t.Fatal(err)
	}

	candidate, err := New(st).pickDispatchCandidate(task)
	if !errors.Is(err, errTaskShardLimit) {
		t.Fatalf("candidate = %s err = %v, want task shard limit wait", candidate.worker.ID, err)
	}
}

func TestPickDispatchCandidateDefaultUsersNeverUseDedicatedPool(t *testing.T) {
	for _, owner := range []string{"bob", ""} {
		st := newPoolTestStore(t)
		addPoolWorker(t, st, newPoolWorker("worker-a"), "biz_a")
		if candidate, err := New(st).pickDispatchCandidate(newPoolTask("task-1", owner)); err == nil {
			t.Fatalf("owner %q dispatched to %s, want wait", owner, candidate.worker.ID)
		}

		addPoolWorker(t, st, newPoolWorker("worker-default"), model.DefaultPool)
		candidate, err := New(st).pickDispatchCandidate(newPoolTask("task-1", owner))
		if err != nil {
			t.Fatal(err)
		}
		if candidate.worker.ID != "worker-default" || candidate.overflowed {
			t.Fatalf("owner %q candidate = %s overflowed %v", owner, candidate.worker.ID, candidate.overflowed)
		}
	}
}

func TestPickDispatchCandidatePinnedBypassesPools(t *testing.T) {
	st := newPoolTestStore(t)
	addPoolWorker(t, st, newPoolWorker("worker-default"), model.DefaultPool)
	addPoolWorker(t, st, newPoolWorker("worker-a"), "biz_a")
	sch := New(st)

	bob := newPoolTask("task-bob", "bob")
	bob.PinnedWorkers = []string{"worker-a"}
	alice := newPoolTask("task-alice", "alice")
	alice.PinnedWorkers = []string{"worker-default"}
	for _, tc := range []struct {
		task *model.Task
		want string
	}{{bob, "worker-a"}, {alice, "worker-default"}} {
		candidate, err := sch.pickDispatchCandidate(tc.task)
		if err != nil {
			t.Fatal(err)
		}
		if candidate.worker.ID != tc.want || candidate.pool != "" || candidate.overflowed {
			t.Fatalf("%s candidate = worker %s pool %q overflowed %v, want %s", tc.task.ID, candidate.worker.ID, candidate.pool, candidate.overflowed, tc.want)
		}
	}
}
func TestHomePoolFromLegacyOwner(t *testing.T) {
	members := map[string]string{"alice": "biz_a"}
	cases := []struct {
		task *model.Task
		want string
	}{
		{&model.Task{OwnerUsername: "alice"}, "biz_a"},
		{&model.Task{Owner: " Alice "}, "biz_a"},
		{&model.Task{Owner: "iam:alice"}, model.DefaultPool},
		{&model.Task{Owner: "bob"}, model.DefaultPool},
		{&model.Task{OwnerUsername: "alice", PinnedWorkers: []string{"w"}}, ""},
	}
	for _, tc := range cases {
		if got := homePoolFrom(tc.task, members); got != tc.want {
			t.Fatalf("homePoolFrom(owner=%q username=%q pinned=%v) = %q, want %q",
				tc.task.Owner, tc.task.OwnerUsername, tc.task.PinnedWorkers, got, tc.want)
		}
	}
}

// One default-pool slot is free. bob's higher-priority task is listed first,
// but alice's overflow shard must take the slot.
func TestDrainPendingGivesOverflowShardsDefaultSlotsFirst(t *testing.T) {
	st := newPoolTestStore(t)
	w := newPoolWorker("worker-default")
	w.MaxShards = 1
	addPoolWorker(t, st, w, model.DefaultPool)
	now := time.Now()
	for _, tc := range []struct {
		id, owner string
		priority  int
	}{{"task-bob", "bob", 10}, {"task-alice", "alice", 0}} {
		task := newPoolTask(tc.id, tc.owner)
		task.Priority = tc.priority
		task.CreatedAt, task.UpdatedAt = now, now
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		if err := st.CreateShard(&model.Shard{
			ID: "shard-" + tc.id, TaskID: tc.id, Paths: []string{"a.txt"},
			Status: model.ShardStatusPending, CreatedAt: now, UpdatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if got := st.ListPendingShards(0); len(got) != 2 || got[0].TaskID != "task-bob" {
		t.Fatalf("precondition: pending order should list bob first, got %d shards", len(got))
	}

	uow := &recordingAssignmentStore{}
	sch := New(st)
	sch.ConfigureAgentDispatch(uow)
	sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 1})
	sch.FsRegionRewriter = func(src, dst, _, _, _ string, _ TransferMode) (string, string, error) { return src, dst, nil }
	sch.drainPending(context.Background())

	if uow.params.ShardID != "shard-task-alice" {
		t.Fatalf("dispatched shard = %q, want shard-task-alice", uow.params.ShardID)
	}
}

// cancelingAssignmentStore cancels the task as soon as its first shard is assigned.
type cancelingAssignmentStore struct {
	st     *store.Memory
	taskID string
	calls  int
}

func (c *cancelingAssignmentStore) CreateAssignmentAndCommand(context.Context, store.CreateAssignmentAndCommandParams) error {
	c.calls++
	task, _ := c.st.GetTask(c.taskID)
	task.Status = model.TaskStatusCanceling
	return c.st.UpdateTask(task)
}

func (c *cancelingAssignmentStore) CreateAttemptCommand(context.Context, store.CreateAttemptCommandParams) error {
	return nil
}

// drainPending reuses the task read by the pool sort, but only for the task's
// first shard: a cancel that lands mid-round must stop the remaining shards.
func TestDrainPendingSeesCancelAfterFirstShard(t *testing.T) {
	st := newPoolTestStore(t)
	w := newPoolWorker("worker-default")
	w.MaxShards = 4
	addPoolWorker(t, st, w, model.DefaultPool)
	now := time.Now()
	task := newPoolTask("task-alice", "alice")
	task.CreatedAt, task.UpdatedAt = now, now
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"shard-1", "shard-2"} {
		if err := st.CreateShard(&model.Shard{
			ID: id, TaskID: task.ID, Paths: []string{id + ".txt"},
			Status: model.ShardStatusPending, CreatedAt: now, UpdatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
	}

	uow := &cancelingAssignmentStore{st: st, taskID: task.ID}
	sch := New(st)
	sch.ConfigureAgentDispatch(uow)
	sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 1})
	sch.FsRegionRewriter = func(src, dst, _, _, _ string, _ TransferMode) (string, string, error) { return src, dst, nil }
	sch.drainPending(context.Background())

	if uow.calls != 1 {
		t.Fatalf("assignments = %d, want 1: the second shard must see the cancel", uow.calls)
	}
	canceled := 0
	for _, shard := range st.ListShardsByTask(task.ID) {
		if shard.Status == model.ShardStatusCanceled {
			canceled++
		}
	}
	if canceled != 1 {
		t.Fatalf("canceled shards = %d, want 1", canceled)
	}
}

func TestObserveSchedulingReportsPoolUnavailable(t *testing.T) {
	st := newPoolTestStore(t)
	addPoolWorker(t, st, newPoolWorker("worker-a"), "biz_a")
	sch := New(st)
	task := newPoolTask("task-1", "bob")

	if _, reason, err := sch.ObserveScheduling(task); err != nil || reason != "pool_unavailable" {
		t.Fatalf("ObserveScheduling = %q, %v; want pool_unavailable", reason, err)
	}

	workers := map[string]*model.Worker{}
	for _, w := range st.ListWorkers() {
		workers[w.ID] = w
	}
	remotes := map[string]*model.Remote{}
	for _, name := range []string{"localbox", "dstbox"} {
		rm, _ := st.GetRemoteByName(name)
		remotes[name] = rm
	}
	if _, reason, err := sch.ObserveSchedulingSnapshot(task, workers, remotes, nil); err != nil || reason != "pool_unavailable" {
		t.Fatalf("ObserveSchedulingSnapshot = %q, %v; want pool_unavailable", reason, err)
	}
}
