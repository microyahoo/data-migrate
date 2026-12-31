package store

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

const (
	pgPoolTestID     = "pool-it-guards"
	pgPoolTestCode   = "it_guards"
	pgPoolTestWorker = "worker-pool-it-guards"
)

func cleanupPGPoolTest(t *testing.T, pg *PG) {
	t.Helper()
	ctx := context.Background()
	clean := func() {
		_, _ = pg.pool.Exec(ctx, `DELETE FROM worker_pool_members WHERE pool_id=$1`, pgPoolTestID)
		_, _ = pg.pool.Exec(ctx, `DELETE FROM workers WHERE id=$1`, pgPoolTestWorker)
		_, _ = pg.pool.Exec(ctx, `DELETE FROM worker_pools WHERE id=$1`, pgPoolTestID)
	}
	clean()
	t.Cleanup(clean)
}

func createPGTestPool(t *testing.T, pg *PG) {
	t.Helper()
	now := time.Now().UTC()
	if err := pg.CreatePool(&model.Pool{ID: pgPoolTestID, Code: pgPoolTestCode, Name: "IT", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatalf("create pool: %v", err)
	}
}

func TestPostgresPoolDeleteAndAssignGuards(t *testing.T) {
	pg := openIntegrationPG(t)
	cleanupPGPoolTest(t, pg)
	createPGTestPool(t, pg)
	if err := pg.RegisterWorker(&model.Worker{ID: pgPoolTestWorker, LastSeen: time.Now().UTC()}); err != nil {
		t.Fatalf("register worker: %v", err)
	}

	if err := pg.SetWorkerPool(pgPoolTestWorker, "it_missing"); !errors.Is(err, ErrPoolNotFound) {
		t.Fatalf("SetWorkerPool(missing) err=%v, want ErrPoolNotFound", err)
	}
	if err := pg.SetWorkerPool(pgPoolTestWorker, pgPoolTestCode); err != nil {
		t.Fatalf("assign worker: %v", err)
	}
	var inUse *PoolInUseError
	if err := pg.DeletePool(pgPoolTestID); !errors.As(err, &inUse) || inUse.WorkerID != pgPoolTestWorker {
		t.Fatalf("DeletePool with worker err=%v, want PoolInUseError{WorkerID}", err)
	}

	if err := pg.DeleteWorker(pgPoolTestWorker); err != nil {
		t.Fatalf("delete worker: %v", err)
	}
	if err := pg.RegisterWorker(&model.Worker{ID: pgPoolTestWorker, LastSeen: time.Now().UTC()}); err != nil {
		t.Fatalf("re-register worker: %v", err)
	}
	if w, ok := pg.GetWorker(pgPoolTestWorker); !ok || w.Pool != model.DefaultPool {
		t.Fatalf("restored worker pool=%q ok=%v, want default", w.Pool, ok)
	}

	if err := pg.SetPoolMembers(pgPoolTestID, []string{"it-pool-alice"}); err != nil {
		t.Fatalf("set members: %v", err)
	}
	if err := pg.DeletePool(pgPoolTestID); !errors.As(err, &inUse) || inUse.Member != "it-pool-alice" {
		t.Fatalf("DeletePool with member err=%v, want PoolInUseError{Member}", err)
	}
	if err := pg.SetPoolMembers(pgPoolTestID, nil); err != nil {
		t.Fatalf("clear members: %v", err)
	}

	if err := pg.DeletePool(pgPoolTestID); err != nil {
		t.Fatalf("delete empty pool: %v", err)
	}
	if err := pg.DeletePool(pgPoolTestID); !errors.Is(err, ErrPoolNotFound) {
		t.Fatalf("DeletePool twice err=%v, want ErrPoolNotFound", err)
	}
	if err := pg.SetWorkerPool(pgPoolTestWorker, pgPoolTestCode); !errors.Is(err, ErrPoolNotFound) {
		t.Fatalf("SetWorkerPool after delete err=%v, want ErrPoolNotFound", err)
	}
	if err := pg.SetPoolMembers(pgPoolTestID, []string{"it-pool-alice"}); !errors.Is(err, ErrPoolNotFound) {
		t.Fatalf("SetPoolMembers after delete err=%v, want ErrPoolNotFound", err)
	}
}

// Concurrent delete and assign must never leave a live worker pointing at a
// pool that no longer exists.
func TestPostgresPoolDeleteRacesAssign(t *testing.T) {
	pg := openIntegrationPG(t)
	cleanupPGPoolTest(t, pg)
	if err := pg.RegisterWorker(&model.Worker{ID: pgPoolTestWorker, LastSeen: time.Now().UTC()}); err != nil {
		t.Fatalf("register worker: %v", err)
	}
	for i := 0; i < 50; i++ {
		if err := pg.SetWorkerPool(pgPoolTestWorker, model.DefaultPool); err != nil {
			t.Fatalf("reset worker: %v", err)
		}
		_ = pg.DeletePool(pgPoolTestID)
		createPGTestPool(t, pg)

		var wg sync.WaitGroup
		var deleteErr, assignErr error
		wg.Add(2)
		go func() { defer wg.Done(); deleteErr = pg.DeletePool(pgPoolTestID) }()
		go func() { defer wg.Done(); assignErr = pg.SetWorkerPool(pgPoolTestWorker, pgPoolTestCode) }()
		wg.Wait()

		var inUse *PoolInUseError
		if deleteErr != nil && !errors.As(deleteErr, &inUse) {
			t.Fatalf("round %d: unexpected delete error: %v", i, deleteErr)
		}
		if assignErr != nil && !errors.Is(assignErr, ErrPoolNotFound) {
			t.Fatalf("round %d: unexpected assign error: %v", i, assignErr)
		}
		if (deleteErr == nil) == (assignErr == nil) {
			t.Fatalf("round %d: exactly one side must win, delete=%v assign=%v", i, deleteErr, assignErr)
		}
		w, ok := pg.GetWorker(pgPoolTestWorker)
		if !ok {
			t.Fatalf("round %d: worker vanished", i)
		}
		_, poolAlive := pg.GetPool(pgPoolTestID)
		if w.Pool == pgPoolTestCode && !poolAlive {
			t.Fatalf("round %d: worker points at deleted pool", i)
		}
	}
}
