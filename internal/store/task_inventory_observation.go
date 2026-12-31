package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

func (p *PG) ObserveTaskInventory(ctx context.Context, lease SchedulerLease, consume func(*BusinessObservationTx) error) error {
	if p.inventoryPool == nil {
		return fmt.Errorf("task inventory requires a dedicated connection pool")
	}
	connection, err := p.inventoryPool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer connection.Release()
	checkLease := func() error {
		var valid bool
		if err := connection.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM scheduler_leases WHERE lease_key=$1 AND owner=$2 AND epoch=$3 AND expires_at>clock_timestamp())`, lease.LeaseKey, lease.Owner, int64(lease.Epoch)).Scan(&valid); err != nil {
			return err
		}
		if !valid {
			return ErrLeaseLost
		}
		return nil
	}
	if err := checkLease(); err != nil {
		return err
	}
	tx, err := connection.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout='4s'; SET LOCAL lock_timeout='500ms'; SET LOCAL max_parallel_workers_per_gather=0`); err != nil {
		return err
	}
	if err := consume(&BusinessObservationTx{tx: tx, Lease: lease}); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	return checkLease()
}
