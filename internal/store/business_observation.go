package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/observability"
)

type BusinessObservation struct {
	ExecutionID           string
	TaskID                string
	TaskType              string
	Region                string
	SourceRegion          string
	DestinationRegion     string
	Owner                 string
	OwnerDisplayName      string
	StartedAt             *time.Time
	ObservedAt            time.Time
	EndedAt               *time.Time
	Result                string
	Phase                 string
	PhaseStartedAt        *time.Time
	DispatchWaitStartedAt *time.Time
	Checkpoint            observability.ExecutionCheckpoint
	Task                  *model.Task
}

type BusinessObservationTx struct {
	tx            pgx.Tx
	Now           time.Time
	Lease         SchedulerLease
	units         pgx.Batch
	InvalidatedAt *time.Time
}

func (observation *BusinessObservationTx) StageUnit(execution, unit, attempt, state string, bytes, files, checks int64) {
	observation.units.Queue(`INSERT INTO observation_unit_checkpoints(execution_id,unit_id,attempt_id,bytes_done,files_done,checks_done,state) VALUES($1,$2,$3,$4,$5,$6,$7)
      ON CONFLICT(execution_id,unit_id) DO UPDATE SET attempt_id=EXCLUDED.attempt_id,bytes_done=EXCLUDED.bytes_done,files_done=EXCLUDED.files_done,checks_done=EXCLUDED.checks_done,state=EXCLUDED.state`, execution, unit, attempt, bytes, files, checks, state)
}

func (observation *BusinessObservationTx) FlushUnits(ctx context.Context) error {
	if observation.units.Len() == 0 {
		return nil
	}
	results := observation.tx.SendBatch(ctx, &observation.units)
	err := results.Close()
	observation.units = pgx.Batch{}
	return err
}

func (p *PG) ObserveBusiness(ctx context.Context, lease SchedulerLease, consume func(*BusinessObservationTx) error) (err error) {
	defer func() {
		if err != nil {
			p.observationFailures.Add(1)
		}
	}()
	failures, persisted := p.observationFailures.Load(), p.observationPersistedFailures.Load()
	if failures > persisted {
		tag, resetErr := p.projectionPool.Exec(ctx, `UPDATE observation_pipeline SET invalidated_at=clock_timestamp() WHERE singleton
		 AND EXISTS(SELECT 1 FROM scheduler_leases WHERE lease_key=$1 AND owner=$2 AND epoch=$3 AND expires_at>clock_timestamp())`, lease.LeaseKey, lease.Owner, int64(lease.Epoch))
		if resetErr != nil {
			return resetErr
		}
		if tag.RowsAffected() == 0 {
			return ErrLeaseLost
		}
		p.observationPersistedFailures.CompareAndSwap(persisted, failures)
	}
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := p.observeBusinessOnce(ctx, lease, consume)
		var databaseError *pgconn.PgError
		if attempt >= 2 || !errors.As(err, &databaseError) || databaseError.Code != "40001" {
			return err
		}
		timer := time.NewTimer(time.Duration(attempt+1) * 10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (p *PG) observeBusinessOnce(ctx context.Context, lease SchedulerLease, consume func(*BusinessObservationTx) error) error {
	tx, err := p.projectionPool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var valid bool
	if err := tx.QueryRow(ctx, `SELECT expires_at>clock_timestamp() AND owner=$2 AND epoch=$3 FROM scheduler_leases WHERE lease_key=$1`, lease.LeaseKey, lease.Owner, int64(lease.Epoch)).Scan(&valid); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrLeaseLost
		}
		return err
	}
	if !valid {
		return ErrLeaseLost
	}
	observation := &BusinessObservationTx{tx: tx, Lease: lease}
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&observation.Now); err != nil {
		return err
	}
	if err := tx.QueryRow(ctx, `SELECT invalidated_at FROM observation_pipeline WHERE singleton`).Scan(&observation.InvalidatedAt); err != nil {
		return err
	}
	if err := consume(observation); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Take the lease lock on a separate short Read Committed transaction and
	// hold it until the main RepeatableRead transaction commits. The old
	// FOR UPDATE inside the RR transaction raised 40001 whenever the leader
	// renewed the same lease row after our snapshot, rolling back all
	// checkpoint/unit writes and retrying them. A separate lock transaction
	// waits for the renewal and validates the current row instead of
	// aborting; it also keeps the lease lock off the projection pool, which
	// has only two connections.
	lockPool := p.leasePool
	if lockPool == nil {
		lockPool = p.pool
	}
	lockTx, err := lockPool.Begin(ctx)
	if err != nil {
		return err
	}
	defer lockTx.Rollback(ctx)
	if err := lockTx.QueryRow(ctx, `SELECT expires_at>clock_timestamp() FROM scheduler_leases WHERE lease_key=$1 AND owner=$2 AND epoch=$3 FOR UPDATE`, lease.LeaseKey, lease.Owner, int64(lease.Epoch)).Scan(&valid); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrLeaseLost
		}
		return err
	}
	if !valid {
		return ErrLeaseLost
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	if err := lockTx.Commit(ctx); err != nil {
		// The batch is already durable: the lock transaction only had to stay
		// open across tx.Commit, which succeeded, and the row lock is released
		// when the transaction ends either way. Reporting an error here would
		// tell the caller the batch was not applied, making it replay effects
		// that are already in the database.
		p.log().Warn("observe business: releasing the lease lock after commit failed; the batch is already applied",
			logging.Err(err))
	}
	return nil
}

func (observation *BusinessObservationTx) Executions(ctx context.Context, consume func(BusinessObservation) error) error {
	cursor := "00000000-0000-0000-0000-000000000000"
	for {
		rows, err := observation.tx.Query(ctx, `SELECT execution.execution_id::text,execution.task_id,execution.task_type,execution.region,execution.source_region,execution.destination_region,
          execution.started_at,execution.observed_at,execution.ended_at,COALESCE(execution.result,''),execution.phase,execution.phase_started_at,execution.dispatch_wait_started_at,COALESCE(checkpoint.checkpoint,'{}'::jsonb),COALESCE(task.owner,''),COALESCE(task.owner_display_name,'')
          FROM observation_executions execution LEFT JOIN observation_execution_checkpoints checkpoint USING(execution_id)
          LEFT JOIN tasks task ON task.id=execution.task_id
          WHERE execution.execution_id>$1::uuid
            AND ((execution.ended_at IS NULL AND task.id IS NOT NULL) OR (execution.result='failed' AND execution.ended_at>$2))
          ORDER BY execution.execution_id LIMIT 1000`, cursor, observation.Now.Add(-24*time.Hour))
		if err != nil {
			return err
		}
		page := make([]BusinessObservation, 0, 1000)
		for rows.Next() {
			var value BusinessObservation
			var checkpoint []byte
			if err := rows.Scan(&value.ExecutionID, &value.TaskID, &value.TaskType, &value.Region, &value.SourceRegion, &value.DestinationRegion, &value.StartedAt, &value.ObservedAt, &value.EndedAt, &value.Result, &value.Phase, &value.PhaseStartedAt, &value.DispatchWaitStartedAt, &checkpoint, &value.Owner, &value.OwnerDisplayName); err != nil {
				rows.Close()
				return err
			}
			if err := json.Unmarshal(checkpoint, &value.Checkpoint); err != nil {
				rows.Close()
				return err
			}
			if value.EndedAt == nil && observation.InvalidatedAt != nil && observation.InvalidatedAt.After(value.Checkpoint.LastEvaluatedAt) {
				value.Checkpoint.LastEvaluatedAt = time.Time{}
			}
			page = append(page, value)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, value := range page {
			if value.EndedAt == nil {
				value.Task, err = scanTaskFieldsWithCount(observation.tx.QueryRow(ctx, `SELECT `+taskSummaryColumns+` FROM tasks WHERE id=$1`, value.TaskID).Scan, true)
				if err != nil {
					return err
				}
			}
			if err := consume(value); err != nil {
				return err
			}
			cursor = value.ExecutionID
		}
		if len(page) < 1000 {
			return nil
		}
	}
}

func (observation *BusinessObservationTx) Task(ctx context.Context, identity string) (*model.Task, error) {
	return scanTaskFieldsWithCount(observation.tx.QueryRow(ctx, `SELECT `+taskSummaryColumns+` FROM tasks WHERE id=$1`, identity).Scan, true)
}

func (observation *BusinessObservationTx) SaveCheckpoint(ctx context.Context, identity string, checkpoint observability.ExecutionCheckpoint) error {
	encoded, err := json.Marshal(checkpoint)
	if err != nil {
		return err
	}
	_, err = observation.tx.Exec(ctx, `INSERT INTO observation_execution_checkpoints(execution_id,checkpoint,evaluated_at,lease_epoch) VALUES($1,$2,$3,$4)
      ON CONFLICT(execution_id) DO UPDATE SET checkpoint=EXCLUDED.checkpoint,evaluated_at=EXCLUDED.evaluated_at,lease_epoch=EXCLUDED.lease_epoch`, identity, encoded, observation.Now, int64(observation.Lease.Epoch))
	return err
}

func (observation *BusinessObservationTx) Query(ctx context.Context, query string, args ...any) (pgx.Rows, error) {
	return observation.tx.Query(ctx, query, args...)
}

func (observation *BusinessObservationTx) OldestUnresolvedRCDAssignmentAge(ctx context.Context) (float64, error) {
	var age float64
	err := observation.tx.QueryRow(ctx, `
		SELECT GREATEST(0, EXTRACT(EPOCH FROM now()-(
			SELECT min(a.created_at) FROM independent_rcd_assignments h JOIN shard_attempts a USING (attempt_id)
			JOIN shards s ON s.id=h.shard_id AND s.attempt_id=h.attempt_id
			WHERE a.status='unknown' OR s.status='unknown' OR (h.job_id IS NULL AND a.status='cancel_requested')
		)))::float8`).Scan(&age)
	return age, err
}

func (observation *BusinessObservationTx) Exec(ctx context.Context, query string, args ...any) error {
	_, err := observation.tx.Exec(ctx, query, args...)
	return err
}

func (p *PG) RecordLiveProgress(ctx context.Context, attemptID, sampleID, workerID, connectionID, phase string, sampledAt time.Time, speed *float64, checks, bytesDone, filesDone int64) error {
	if attemptID == "" || sampleID == "" || workerID == "" || connectionID == "" || (speed != nil && !observability.ValidMetricNumber(*speed)) || checks < 0 || bytesDone < 0 || filesDone < 0 {
		return fmt.Errorf("invalid live progress sample")
	}
	if phase != "verifying" {
		phase = "transferring"
	}
	_, err := p.pool.Exec(ctx, `INSERT INTO observation_live_progress(attempt_id,sample_id,sampled_at,received_at,speed,checks_done,bytes_done,files_done,connection_id,phase)
      SELECT attempt.attempt_id,$2,$3,clock_timestamp(),$4,$5,$6,$7,worker.connection_id,$10 FROM shard_attempts attempt JOIN shards shard ON shard.id=attempt.shard_id JOIN workers worker ON worker.id=attempt.worker_id
      WHERE attempt.attempt_id=$1 AND shard.attempt_id=attempt.attempt_id AND attempt.status IN ('starting','running','cancel_requested','stopping') AND shard.status IN ('dispatched','running')
        AND worker.id=$8 AND worker.connection_id=$9 AND worker.connection_state='connected'
      ON CONFLICT(attempt_id) DO UPDATE SET sample_id=EXCLUDED.sample_id,sampled_at=EXCLUDED.sampled_at,received_at=EXCLUDED.received_at,speed=EXCLUDED.speed,checks_done=EXCLUDED.checks_done,bytes_done=EXCLUDED.bytes_done,files_done=EXCLUDED.files_done,connection_id=EXCLUDED.connection_id,phase=EXCLUDED.phase
      WHERE (observation_live_progress.connection_id<>EXCLUDED.connection_id OR observation_live_progress.sampled_at<EXCLUDED.sampled_at) AND observation_live_progress.sample_id<>EXCLUDED.sample_id`, attemptID, sampleID, sampledAt, speed, checks, bytesDone, filesDone, workerID, connectionID, phase)
	return err
}
