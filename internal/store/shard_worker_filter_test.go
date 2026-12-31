package store

import (
	"reflect"
	"testing"

	"github.com/microyahoo/dataflux/internal/model"
)

func TestListShardsByTaskPageFiltersByWorker(t *testing.T) {
	st := NewMemory()
	mk := func(id, worker string) *model.Shard {
		return &model.Shard{ID: id, TaskID: "task-1", WorkerID: worker, Status: model.ShardStatusSucceeded}
	}
	for _, s := range []*model.Shard{
		mk("shard-1", "worker-a"),
		mk("shard-2", "worker-b"),
		mk("shard-3", "worker-a"),
		mk("shard-4", ""), // unassigned
	} {
		if err := st.CreateShard(s); err != nil {
			t.Fatalf("CreateShard %s: %v", s.ID, err)
		}
	}

	// Filter to worker-a: only its two shards, total reflects the filtered set.
	got, total, _ := st.ListShardsByTaskPage("task-1", 0, 100, nil, "", "worker-a")
	if total != 2 {
		t.Fatalf("worker-a total = %d, want 2", total)
	}
	ids := []string{}
	for _, s := range got {
		ids = append(ids, s.ID)
		if s.WorkerID != "worker-a" {
			t.Fatalf("shard %s has worker %q, want worker-a", s.ID, s.WorkerID)
		}
	}
	if !reflect.DeepEqual(ids, []string{"shard-1", "shard-3"}) {
		t.Fatalf("worker-a shard ids = %v, want [shard-1 shard-3]", ids)
	}

	// Empty worker filter returns all shards (including the unassigned one).
	_, allTotal, _ := st.ListShardsByTaskPage("task-1", 0, 100, nil, "", "")
	if allTotal != 4 {
		t.Fatalf("unfiltered total = %d, want 4", allTotal)
	}
}

func TestListShardWorkersByTaskReturnsDistinctSorted(t *testing.T) {
	st := NewMemory()
	for _, s := range []*model.Shard{
		{ID: "s1", TaskID: "task-1", WorkerID: "worker-b"},
		{ID: "s2", TaskID: "task-1", WorkerID: "worker-a"},
		{ID: "s3", TaskID: "task-1", WorkerID: "worker-b"},
		{ID: "s4", TaskID: "task-1", WorkerID: ""},         // excluded
		{ID: "s5", TaskID: "task-2", WorkerID: "worker-z"}, // other task, excluded
	} {
		if err := st.CreateShard(s); err != nil {
			t.Fatalf("CreateShard %s: %v", s.ID, err)
		}
	}

	got := st.ListShardWorkersByTask("task-1")
	if !reflect.DeepEqual(got, []string{"worker-a", "worker-b"}) {
		t.Fatalf("workers = %v, want [worker-a worker-b]", got)
	}
}
