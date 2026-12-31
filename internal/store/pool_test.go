package store

import (
	"errors"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

func TestMemoryPoolDeleteAndAssignGuards(t *testing.T) {
	m := NewMemory()
	now := time.Now()
	if err := m.CreatePool(&model.Pool{ID: "p1", Code: "biz_a", Name: "A", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatalf("create pool: %v", err)
	}
	if err := m.RegisterWorker(&model.Worker{ID: "w1", LastSeen: now}); err != nil {
		t.Fatalf("register worker: %v", err)
	}

	if err := m.SetWorkerPool("w1", "missing"); !errors.Is(err, ErrPoolNotFound) {
		t.Fatalf("SetWorkerPool(missing) err=%v, want ErrPoolNotFound", err)
	}
	if err := m.SetPoolMembers("missing", []string{"alice"}); !errors.Is(err, ErrPoolNotFound) {
		t.Fatalf("SetPoolMembers(missing) err=%v, want ErrPoolNotFound", err)
	}
	if err := m.DeletePool("missing"); !errors.Is(err, ErrPoolNotFound) {
		t.Fatalf("DeletePool(missing) err=%v, want ErrPoolNotFound", err)
	}

	if err := m.SetWorkerPool("w1", "biz_a"); err != nil {
		t.Fatalf("assign worker: %v", err)
	}
	var inUse *PoolInUseError
	if err := m.DeletePool("p1"); !errors.As(err, &inUse) || inUse.WorkerID != "w1" {
		t.Fatalf("DeletePool with worker err=%v, want PoolInUseError{WorkerID: w1}", err)
	}
	if err := m.SetWorkerPool("w1", model.DefaultPool); err != nil {
		t.Fatalf("release worker: %v", err)
	}

	if err := m.SetPoolMembers("p1", []string{"bob", "alice"}); err != nil {
		t.Fatalf("set members: %v", err)
	}
	if err := m.DeletePool("p1"); !errors.As(err, &inUse) || inUse.Member != "alice" {
		t.Fatalf("DeletePool with members err=%v, want PoolInUseError{Member: alice}", err)
	}
	if err := m.SetPoolMembers("p1", nil); err != nil {
		t.Fatalf("clear members: %v", err)
	}

	if err := m.DeletePool("p1"); err != nil {
		t.Fatalf("delete empty pool: %v", err)
	}
	if err := m.SetWorkerPool("w1", "biz_a"); !errors.Is(err, ErrPoolNotFound) {
		t.Fatalf("SetWorkerPool after delete err=%v, want ErrPoolNotFound", err)
	}
	if err := m.SetWorkerPool("w1", model.DefaultPool); err != nil {
		t.Fatalf("default pool must always be assignable: %v", err)
	}
}
