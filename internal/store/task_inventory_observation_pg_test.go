package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestPostgresInventoryPoolIsolation(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	identity := uuid.NewString()
	lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{LeaseKey: identity, Owner: identity, TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM scheduler_leases WHERE lease_key=$1`, identity)
	})
	busy, err := pg.inventoryPool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Release()
	timed, stop := context.WithTimeout(ctx, 20*time.Millisecond)
	err = pg.ObserveTaskInventory(timed, lease, func(*BusinessObservationTx) error { t.Fatal("occupied pool was reused"); return nil })
	stop()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected isolated pool acquisition timeout: %v", err)
	}
	if pg.observationFailures.Load() != 0 {
		t.Fatal("inventory timeout invalidated business checkpoint continuity")
	}
	if err := pg.ObserveBusiness(ctx, lease, func(*BusinessObservationTx) error { return nil }); err != nil {
		t.Fatalf("inventory contention blocked business: %v", err)
	}
	busy.Release()
	timed, stop = context.WithTimeout(ctx, 20*time.Millisecond)
	err = pg.ObserveTaskInventory(timed, lease, func(observation *BusinessObservationTx) error {
		return observation.Exec(timed, `SELECT pg_sleep(10)`)
	})
	stop()
	if err == nil || pg.observationFailures.Load() != 0 {
		t.Fatalf("slow inventory query affected business continuity: %v", err)
	}
	projectionFirst, err := pg.projectionPool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer projectionFirst.Release()
	projectionSecond, err := pg.projectionPool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer projectionSecond.Release()
	err = pg.ObserveTaskInventory(ctx, lease, func(observation *BusinessObservationTx) error {
		for setting, expected := range map[string]string{"transaction_read_only": "on", "statement_timeout": "4s", "lock_timeout": "500ms", "max_parallel_workers_per_gather": "0"} {
			var value string
			if err := observation.tx.QueryRow(ctx, `SELECT current_setting($1)`, setting).Scan(&value); err != nil {
				return err
			}
			if value != expected {
				t.Errorf("%s=%s want %s", setting, value, expected)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("inventory depended on saturated projection pool: %v", err)
	}
	if pg.inventoryPool.Stat().MaxConns() != 1 {
		t.Fatal("inventory exceeds connection budget")
	}
}

func TestPostgresInventoryLeaseRecheck(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	identity := uuid.NewString()
	lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{LeaseKey: identity, Owner: identity, TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM scheduler_leases WHERE lease_key=$1`, identity)
	})
	err = pg.ObserveTaskInventory(ctx, lease, func(*BusinessObservationTx) error {
		_, err := pg.pool.Exec(ctx, `UPDATE scheduler_leases SET expires_at=clock_timestamp()+interval '1 minute' WHERE lease_key=$1`, identity)
		return err
	})
	if err != nil {
		t.Fatalf("normal lease renewal failed inventory: %v", err)
	}
	err = pg.ObserveTaskInventory(ctx, lease, func(observation *BusinessObservationTx) error {
		var present bool
		if err := observation.tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM scheduler_leases WHERE lease_key=$1)`, identity).Scan(&present); err != nil {
			return err
		}
		_, err := pg.pool.Exec(ctx, `UPDATE scheduler_leases SET owner='replacement',epoch=epoch+1 WHERE lease_key=$1`, identity)
		return err
	})
	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("stale transaction snapshot allowed publication: %v", err)
	}
	err = pg.ObserveTaskInventory(ctx, lease, func(*BusinessObservationTx) error { t.Fatal("invalid lease started query"); return nil })
	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("invalid initial lease allowed query: %v", err)
	}
}
