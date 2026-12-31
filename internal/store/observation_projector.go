package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/microyahoo/dataflux/internal/logging"
)

var ErrObservationBehind = errors.New("business observation events are not fully projected")

// ObservationBehindError describes the pending observation backlog when
// RequireProjected refuses to expose a business snapshot. The values are safe
// to log: counts, ages and retry delays only, never entity IDs or payloads.
//
// OldestSeconds comes from observation_events.occurred_at, so a writer
// transaction that stays open longer than Grace can look overdue at its first
// sample. That false positive is removed by the eventual scan_id-watermark
// fix; this type only reports the backlog.
type ObservationBehindError struct {
	Pending, Task, Shard, Attempt, Remote, Quarantined, Waiting, Errored int64
	OldestSeconds, NextRetrySeconds                                      float64
	Grace                                                                time.Duration
}

func (e *ObservationBehindError) Error() string { return ErrObservationBehind.Error() }

// Is keeps errors.Is(err, ErrObservationBehind) working for callers that only
// care that the projection is behind.
func (e *ObservationBehindError) Is(target error) bool { return target == ErrObservationBehind }

// CollectionDeferred marks a fresh, unquarantined backlog as self-healing: the
// projector will catch up and the next collection can succeed. Grace is the
// caller's allowance derived from the projector poll interval. The
// observability layer logs a deferred backlog at warn under "collection
// deferred"; an old, quarantined or grace-less backlog stays an error.
func (e *ObservationBehindError) CollectionDeferred() bool {
	return e.Pending > 0 && e.Quarantined == 0 && e.Grace > 0 && e.OldestSeconds < e.Grace.Seconds()
}

// ErrorDetails returns the diagnostic fields the observability collector adds
// to its "collection deferred" or "collection failed" log line.
func (e *ObservationBehindError) ErrorDetails() map[string]any {
	return map[string]any{
		"observation_pending":                e.Pending,
		"observation_pending_task":           e.Task,
		"observation_pending_shard":          e.Shard,
		"observation_pending_attempt":        e.Attempt,
		"observation_pending_remote":         e.Remote,
		"observation_pending_quarantined":    e.Quarantined,
		"observation_pending_waiting":        e.Waiting,
		"observation_pending_failed":         e.Errored,
		"observation_oldest_age_seconds":     e.OldestSeconds,
		"observation_next_retry_seconds":     e.NextRetrySeconds,
		"observation_deferred_grace_seconds": e.Grace.Seconds(),
	}
}

var (
	_ logging.ErrorDetailer           = (*ObservationBehindError)(nil)
	_ logging.CollectionDeferredError = (*ObservationBehindError)(nil)
)

// ErrObservationProjectorBusy reports that another projector holds the
// transaction-scoped advisory lock. Callers retry on the next tick; tests retry
// briefly because a timed-out projection releases the lock asynchronously.
//
// Exported so production callers can tell it apart from a real failure: a busy
// projector is a normal outcome of normal contention, not a failed batch, and
// must not be counted as one (see observability.Projection).
var ErrObservationProjectorBusy = errors.New("observation projector is busy")

// IsObservationProjectorBusy reports whether err means the projector was busy
// rather than broken.
func IsObservationProjectorBusy(err error) bool {
	return errors.Is(err, ErrObservationProjectorBusy)
}

type ObservationPipelineStatus struct {
	Pending, Quarantined int64
	OldestSeconds        float64
	LastSuccess          *time.Time
	Processed            int
}

func (p *PG) ObservationPipelineStatus(ctx context.Context) (ObservationPipelineStatus, error) {
	var status ObservationPipelineStatus
	err := p.projectionPool.QueryRow(ctx, `SELECT count(*),count(*) FILTER(WHERE quarantined),COALESCE(GREATEST(0,EXTRACT(EPOCH FROM clock_timestamp()-min(occurred_at))),0)::float8,
      (SELECT last_success FROM observation_pipeline WHERE singleton) FROM observation_events WHERE processed_at IS NULL`).Scan(&status.Pending, &status.Quarantined, &status.OldestSeconds, &status.LastSuccess)
	return status, err
}

func (p *PG) ProjectObservations(ctx context.Context, lease SchedulerLease) (status ObservationPipelineStatus, err error) {
	p.projectionBatchLimit.CompareAndSwap(0, 1000)
	batchLimit := p.projectionBatchLimit.Load()
	started := time.Now()
	defer func() {
		if errors.Is(err, context.DeadlineExceeded) {
			p.projectionBatchLimit.CompareAndSwap(batchLimit, max(1, batchLimit/2))
		} else if err == nil && time.Since(started) < 500*time.Millisecond {
			p.projectionBatchLimit.CompareAndSwap(batchLimit, min(1000, batchLimit+max(1, batchLimit/4)))
		}
	}()
	limited, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	tx, err := p.projectionPool.Begin(limited)
	if err != nil {
		return ObservationPipelineStatus{}, fmt.Errorf("begin observation projection: %w", err)
	}
	defer tx.Rollback(context.Background())
	var locked bool
	if err := tx.QueryRow(limited, `SELECT pg_try_advisory_xact_lock(4782035135)`).Scan(&locked); err != nil {
		return ObservationPipelineStatus{}, err
	}
	if !locked {
		return ObservationPipelineStatus{}, ErrObservationProjectorBusy
	}
	processed := 0
	if err := tx.QueryRow(limited, `SELECT observation_project_batch($1)`, batchLimit).Scan(&processed); err != nil {
		return ObservationPipelineStatus{}, fmt.Errorf("apply observation batch: %w", err)
	}
	if _, err := tx.Exec(limited, `SELECT observation_reconcile_dispatch(clock_timestamp());
      UPDATE observation_remote_syncs SET ended_at=deadline,result='failed' WHERE sync_id IN (
        SELECT sync_id FROM observation_remote_syncs sync WHERE ended_at IS NULL AND deadline<=clock_timestamp()
        AND NOT EXISTS(SELECT 1 FROM observation_events event WHERE event.entity_kind='remote' AND event.processed_at IS NULL AND COALESCE(event.new_value,event.old_value)->>'id'=sync.remote_id)
        ORDER BY deadline,sync_id LIMIT 1000);
      UPDATE observation_pipeline SET last_success=clock_timestamp(),reconciled_at=clock_timestamp() WHERE singleton`); err != nil {
		return ObservationPipelineStatus{}, fmt.Errorf("reconcile observation projection: %w", err)
	}
	var valid bool
	if err := tx.QueryRow(limited, `SELECT expires_at>clock_timestamp() FROM scheduler_leases WHERE lease_key=$1 AND owner=$2 AND epoch=$3 FOR UPDATE`, lease.LeaseKey, lease.Owner, int64(lease.Epoch)).Scan(&valid); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ObservationPipelineStatus{}, ErrLeaseLost
		}
		return ObservationPipelineStatus{}, err
	}
	if !valid {
		return ObservationPipelineStatus{}, ErrLeaseLost
	}
	if err := tx.Commit(limited); err != nil {
		return ObservationPipelineStatus{}, err
	}
	status, err = p.ObservationPipelineStatus(limited)
	status.Processed = processed
	if err != nil {
		return status, fmt.Errorf("read committed observation pipeline status: %w", err)
	}
	return status, err
}

func (observation *BusinessObservationTx) RequireProjected(ctx context.Context, grace time.Duration) error {
	var behind ObservationBehindError
	if err := observation.tx.QueryRow(ctx, `
		SELECT count(*),
		       count(*) FILTER (WHERE entity_kind = 'task'),
		       count(*) FILTER (WHERE entity_kind = 'shard'),
		       count(*) FILTER (WHERE entity_kind = 'attempt'),
		       count(*) FILTER (WHERE entity_kind = 'remote'),
		       count(*) FILTER (WHERE quarantined),
		       count(*) FILTER (WHERE error LIKE 'waiting!_%' ESCAPE '!'),
		       count(*) FILTER (WHERE error <> '' AND error NOT LIKE 'waiting_%'),
		       COALESCE(GREATEST(0, EXTRACT(EPOCH FROM clock_timestamp() - min(occurred_at))), 0)::float8,
		       COALESCE(GREATEST(0, EXTRACT(EPOCH FROM min(retry_at) FILTER (WHERE retry_at > clock_timestamp()) - clock_timestamp())), 0)::float8
		FROM observation_events
		WHERE processed_at IS NULL`).Scan(
		&behind.Pending, &behind.Task, &behind.Shard, &behind.Attempt, &behind.Remote,
		&behind.Quarantined, &behind.Waiting, &behind.Errored,
		&behind.OldestSeconds, &behind.NextRetrySeconds,
	); err != nil {
		return err
	}
	if behind.Pending == 0 {
		return nil
	}
	behind.Grace = grace
	return &behind
}
