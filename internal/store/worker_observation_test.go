package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

func TestWorkerObservationMemory(t *testing.T) {
	metadata := NewMemory()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if workers, err := metadata.ListWorkersContext(ctx); !errors.Is(err, context.Canceled) || workers != nil && len(workers) != 0 {
		t.Fatalf("cancelled read: workers=%v error=%v", workers, err)
	}
	workers, err := metadata.ListWorkersContext(context.Background())
	if err != nil || len(workers) != 0 {
		t.Fatalf("empty read: workers=%v error=%v", workers, err)
	}
	for _, workerID := range []string{"second", "first"} {
		if err := metadata.RegisterWorker(&model.Worker{ID: workerID}); err != nil {
			t.Fatal(err)
		}
	}
	workers, err = metadata.ListWorkersContext(context.Background())
	if err != nil || len(workers) != 2 || workers[0].ID != "first" {
		t.Fatalf("ordered read: workers=%v error=%v", workers, err)
	}
	workers[0].Region = "changed"
	actual, _ := metadata.GetWorker("first")
	if actual.Region != "" {
		t.Fatal("observation mutated the stored worker")
	}
}

func TestPostgresWorkerObservationErrorsAndDeletedWorkers(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	const workerID = "metrics-observation-worker"
	t.Cleanup(func() { _, _ = pg.pool.Exec(ctx, `DELETE FROM workers WHERE id=$1`, workerID) })
	if err := pg.RegisterWorker(&model.Worker{ID: workerID, LastSeen: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	workers, err := pg.ListWorkersContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, worker := range workers {
		found = found || worker.ID == workerID
	}
	if !found {
		t.Fatal("registered worker missing from observation")
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE workers SET deleted_at=NOW() WHERE id=$1`, workerID); err != nil {
		t.Fatal(err)
	}
	workers, err = pg.ListWorkersContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, worker := range workers {
		if worker.ID == workerID {
			t.Fatal("soft-deleted worker remains observable")
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := pg.ListWorkersContext(cancelled); err == nil {
		t.Fatal("cancelled PostgreSQL query appeared successful")
	}
	if err := pg.Ping(cancelled); err == nil {
		t.Fatal("cancelled PostgreSQL health check appeared successful")
	}
}
