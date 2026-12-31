package agentstate

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/microyahoo/dataflux/internal/agentcontract"
)

func (s *Store) StateStoreID(ctx context.Context) (string, error) {
	var id string
	err := s.db.QueryRowContext(ctx, "SELECT value FROM agent_metadata WHERE key='state_store_id'").Scan(&id)
	return id, err
}

type CopyStep struct {
	Group           string
	Generation      string
	JobID           int64
	Finished        bool
	Failure         string
	Parked          bool
	Unsubmitted     bool
	GenerationBound bool
}

// The unsubmitted marker survives restart until the send boundary.
// Older ledgers without a marker remain ambiguous.
func (s *Store) ClaimCopyStep(ctx context.Context, command, group, generation string) (CopyStep, bool, error) {
	var step CopyStep
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return step, false, err
	}
	defer tx.Rollback()
	tag, err := tx.ExecContext(ctx, `INSERT INTO copy_steps(command_id,job_group,generation)
		SELECT ?,?,? WHERE NOT EXISTS (
			SELECT 1 FROM task_attempts a WHERE a.command_id=? AND EXISTS (
				SELECT 1 FROM stop_intents i WHERE i.attempt_id=a.attempt_id
				AND i.assignment_version=a.assignment_version AND i.scheduler_epoch=a.scheduler_epoch
			)
		) ON CONFLICT(job_group) DO NOTHING`, command, group, generation, command)
	if err != nil {
		return step, false, err
	}
	n, err := tag.RowsAffected()
	if err != nil {
		return step, false, err
	}
	if n == 1 {
		if _, err := tx.ExecContext(ctx, `INSERT INTO unsubmitted_copy_steps(job_group) VALUES(?)`, group); err != nil {
			return step, false, err
		}
	}
	err = tx.QueryRowContext(ctx, `SELECT job_group,generation,job_id,finished,failure,
		EXISTS(SELECT 1 FROM copy_step_rechecks q WHERE q.job_group=copy_steps.job_group),
		EXISTS(SELECT 1 FROM unsubmitted_copy_steps u WHERE u.job_group=copy_steps.job_group),
		EXISTS(SELECT 1 FROM generation_bound_copy_steps g WHERE g.job_group=copy_steps.job_group)
		FROM copy_steps WHERE job_group=? AND command_id=?`, group, command).
		Scan(&step.Group, &step.Generation, &step.JobID, &step.Finished, &step.Failure, &step.Parked, &step.Unsubmitted, &step.GenerationBound)
	if errors.Is(err, sql.ErrNoRows) && n == 0 {
		return step, false, ErrStopRequested
	}
	if err != nil {
		return step, false, err
	}
	return step, n == 1, tx.Commit()
}

func (s *Store) BeginCopyStepSubmission(ctx context.Context, group, generation, operation string) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `DELETE FROM unsubmitted_copy_steps WHERE job_group=?
		AND NOT EXISTS(SELECT 1 FROM copy_step_rechecks q WHERE q.job_group=unsubmitted_copy_steps.job_group)
		AND NOT EXISTS(SELECT 1 FROM manifest_cancel_intents WHERE job_id=?)
		AND EXISTS(
			SELECT 1 FROM copy_steps c JOIN command_receipts r USING(command_id)
			WHERE c.job_group=unsubmitted_copy_steps.job_group AND c.finished=0 AND c.job_id=0
			AND r.status IN ('received','executing')
			AND NOT EXISTS (
				SELECT 1 FROM task_attempts a WHERE a.command_id=c.command_id AND (
					a.state IN ('succeeded','failed','canceled','interrupted') OR EXISTS (
						SELECT 1 FROM stop_intents i WHERE i.attempt_id=a.attempt_id
						AND i.assignment_version=a.assignment_version AND i.scheduler_epoch=a.scheduler_epoch
					)
				)
			)
		)`, group, operation)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil || n != 1 {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE copy_steps SET generation=? WHERE job_group=?", generation, group); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO generation_bound_copy_steps(job_group) VALUES(?)", group); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

func (s *Store) FinishUnsubmittedCopyStep(ctx context.Context, group, failure string) (bool, error) {
	res, err := s.db.ExecContext(ctx, `UPDATE copy_steps SET finished=1,failure=? WHERE job_group=? AND job_id=0
		AND EXISTS(SELECT 1 FROM unsubmitted_copy_steps u WHERE u.job_group=copy_steps.job_group)`, failure, group)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

func (s *Store) CheckpointCopyStep(ctx context.Context, step CopyStep) error {
	// The background worker can finish a retired step before the original
	// command processes its start response. Preserve the terminal checkpoint.
	res, err := s.db.ExecContext(ctx, `UPDATE copy_steps SET
		generation=CASE WHEN finished=0 THEN ? ELSE generation END,
		job_id=CASE WHEN finished=0 THEN ? ELSE job_id END,
		failure=CASE WHEN finished=0 THEN ? ELSE failure END,
		finished=MAX(finished,?)
		WHERE job_group=? AND (job_id=0 OR (generation=? AND job_id=?))`,
		step.Generation, step.JobID, step.Failure, step.Finished, step.Group, step.Generation, step.JobID)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("copyfile step %s changed", step.Group)
	}
	return nil
}

var ErrStopIntentChanged = errors.New("stop intent changed during completion")

var ErrStopRequested = errors.New("stop requested before rclone submission")

type StopIntent struct {
	AttemptID                         string
	AssignmentVersion, SchedulerEpoch uint64
}

func (s *Store) PendingStop(ctx context.Context, id string) (string, []byte, error) {
	var command string
	var payload []byte
	err := s.db.QueryRowContext(ctx, pendingStopQuery, id).Scan(&command, &payload)
	return command, payload, err
}

func (s *Store) UnfinishedCopyStep(ctx context.Context, commandID string) (CopyStep, error) {
	var step CopyStep
	err := s.db.QueryRowContext(ctx, `SELECT job_group,generation,job_id,
		EXISTS(SELECT 1 FROM copy_step_rechecks q WHERE q.job_group=copy_steps.job_group),
		EXISTS(SELECT 1 FROM unsubmitted_copy_steps u WHERE u.job_group=copy_steps.job_group),
		EXISTS(SELECT 1 FROM generation_bound_copy_steps g WHERE g.job_group=copy_steps.job_group)
		FROM copy_steps WHERE command_id=? AND finished=0 ORDER BY 4,job_group LIMIT 1`, commandID).
		Scan(&step.Group, &step.Generation, &step.JobID, &step.Parked, &step.Unsubmitted, &step.GenerationBound)
	return step, err
}

// UnfinishedCopyCommands returns the persisted producer commands for writes that
// may still be active, including steps left by a previous Agent process.
func (s *Store) UnfinishedCopyCommands(ctx context.Context) ([]CommandReceipt, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT r.command_id,r.payload FROM command_receipts r
		JOIN (SELECT DISTINCT command_id FROM copy_steps WHERE finished=0) c USING(command_id)`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var commands []CommandReceipt
	for rows.Next() {
		var command CommandReceipt
		if err := rows.Scan(&command.CommandID, &command.Payload); err != nil {
			return nil, err
		}
		commands = append(commands, command)
	}
	return commands, rows.Err()
}

func (s *Store) ParkCommandCopies(ctx context.Context, commandID string) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO copy_step_rechecks(job_group)
		SELECT job_group FROM copy_steps WHERE command_id=? AND finished=0 ON CONFLICT DO NOTHING`, commandID)
	return err
}

func (s *Store) ParkCopyStep(ctx context.Context, group string) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO copy_step_rechecks(job_group)
		SELECT job_group FROM copy_steps WHERE job_group=? AND finished=0 ON CONFLICT DO NOTHING`, group)
	return err
}

func (s *Store) NextCopyRecheck(ctx context.Context, now time.Time) (CopyStep, error) {
	var step CopyStep
	err := s.db.QueryRowContext(ctx, `SELECT c.job_group,c.generation,c.job_id,c.finished,
		EXISTS(SELECT 1 FROM unsubmitted_copy_steps u WHERE u.job_group=c.job_group),
		EXISTS(SELECT 1 FROM generation_bound_copy_steps g WHERE g.job_group=c.job_group) FROM copy_step_rechecks q
		JOIN copy_steps c ON c.job_group=q.job_group WHERE q.next_check<=?
		ORDER BY q.next_check,q.job_group LIMIT 1`, now.UnixMilli()).Scan(&step.Group, &step.Generation, &step.JobID, &step.Finished, &step.Unsubmitted, &step.GenerationBound)
	return step, err
}

func (s *Store) ScheduleCopyRecheck(ctx context.Context, step CopyStep, next time.Time) error {
	if step.Finished {
		_, err := s.db.ExecContext(ctx, "DELETE FROM copy_step_rechecks WHERE job_group=?", step.Group)
		return err
	}
	_, err := s.db.ExecContext(ctx, "UPDATE copy_step_rechecks SET next_check=? WHERE job_group=?", next.UnixMilli(), step.Group)
	return err
}

type DeferredUnsubmitted struct {
	CommandID, Stage string
	From             agentcontract.AgentAttemptState
	Command, Detail  []byte
}

func (s *Store) DeferUnsubmitted(ctx context.Context, id string, from agentcontract.AgentAttemptState, stage string, detail []byte, event *DurableEvent) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `INSERT INTO deferred_unsubmitted(command_id,from_state,stage,detail)
		SELECT command_id, state, ?, ? FROM task_attempts WHERE command_id=? AND state=?
		ON CONFLICT(command_id) DO NOTHING`, stage, detail, id, from)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 0 && event != nil {
		if _, err := enqueueEvent(ctx, tx, *event); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) NextDeferredUnsubmitted(ctx context.Context) (DeferredUnsubmitted, error) {
	var pending DeferredUnsubmitted
	err := s.db.QueryRowContext(ctx, `SELECT d.command_id,d.from_state,d.stage,d.detail,c.payload
		FROM deferred_unsubmitted d JOIN command_receipts c USING(command_id)
		WHERE NOT EXISTS(SELECT 1 FROM copy_steps s WHERE s.command_id=d.command_id AND s.finished=0)
		ORDER BY d.rowid LIMIT 1`).Scan(&pending.CommandID, &pending.From, &pending.Stage, &pending.Detail, &pending.Command)
	return pending, err
}

func (s *Store) ClearDeferredUnsubmitted(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM deferred_unsubmitted WHERE command_id=?", id)
	return err
}

func (s *Store) ManifestCanceled(ctx context.Context, jobID string) (bool, error) {
	var canceled bool
	err := s.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM manifest_cancel_intents WHERE job_id=?)", jobID).Scan(&canceled)
	return canceled, err
}

const pendingStopQuery = `SELECT r.command_id,r.payload FROM stop_intents i JOIN command_receipts r ON r.command_id=i.command_id
 JOIN task_attempts a ON a.attempt_id=i.attempt_id AND a.assignment_version=i.assignment_version AND a.scheduler_epoch=i.scheduler_epoch
 WHERE i.attempt_id=? AND r.status IN ('received','executing') ORDER BY r.received_at,r.command_id LIMIT 1`
