package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/faultinject"
)

var _ AgentUnitOfWork = (*PG)(nil)

// durableEventGapSkipAfter is how long a buffered out-of-order event waits
// for its missing predecessors before the Server treats the hole as
// permanent and skips it. The Agent replays its whole unacknowledged outbox
// roughly every second, so a hole still open after this long means its
// events are rejected on every replay (or no longer exist Agent-side) and
// can never close; skipping is the only way to stop them from blocking every
// later sequence behind them. It is a var so tests can shorten it.
var durableEventGapSkipAfter = 15 * time.Second

// HasActiveStopCommand reports whether an attempt already has a stop command
// in flight. Task deletion is intentionally retryable, so repeated DELETE
// requests must not create a second stop side effect for the same attempt.
func (p *PG) HasActiveStopCommand(ctx context.Context, attemptID string) (bool, error) {
	if attemptID == "" {
		return false, nil
	}
	var exists bool
	err := p.pool.QueryRow(ctx, `
		SELECT EXISTS(
			SELECT 1 FROM agent_commands
			WHERE attempt_id = $1 AND command_type = 'stop_job'
			  AND status IN (`+agentcontract.NonTerminalCommandStatusSQL+`))`, attemptID).Scan(&exists)
	return exists, err
}

func (p *PG) CreateAssignmentAndCommand(ctx context.Context, params CreateAssignmentAndCommandParams) error {
	epoch, err := uint64ToInt64("scheduler epoch", params.SchedulerEpoch)
	if err != nil {
		return err
	}
	version, err := uint64ToInt64("assignment version", params.AssignmentVersion)
	if err != nil {
		return err
	}
	if params.AttemptNumber <= 0 || version <= 0 || epoch <= 0 || params.LeaseKey == "" ||
		params.LeaseOwner == "" || params.ShardID == "" || params.AttemptID == "" ||
		params.WorkerID == "" || params.CommandID == "" || params.CommandType == "" ||
		len(params.Payload) == 0 || len(params.PayloadHash) == 0 {
		return fmt.Errorf("create assignment and command: required field is empty")
	}
	if !json.Valid(params.Payload) {
		return fmt.Errorf("create assignment and command: payload is not valid JSON")
	}

	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin assignment transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// Manual retry and history cleanup lock the task before its Workers.
	var currentVersion int64
	var shardStatus, taskStatus, taskID string
	var taskWorkerShardLimit int
	taskErr := tx.QueryRow(ctx, `
		SELECT t.id, t.status, t.max_shards_per_worker
		FROM tasks t WHERE t.id = (SELECT task_id FROM shards WHERE id = $1)
		FOR UPDATE OF t`, params.ShardID).Scan(&taskID, &taskStatus, &taskWorkerShardLimit)
	if taskErr != nil && !errors.Is(taskErr, pgx.ErrNoRows) {
		return fmt.Errorf("lock task for shard %s: %w", params.ShardID, taskErr)
	}
	// Disconnect must see every committed assignment for this connection.
	// Wait for this Worker before taking the lease row shared by all Workers.
	if err := lockWorkerReconcile(ctx, tx, params.WorkerID); err != nil {
		return err
	}
	if err := requireLease(ctx, tx, params.LeaseKey, params.LeaseOwner, epoch); err != nil {
		return err
	}

	var existingWorker, existingAttempt, existingType string
	var existingVersion, existingEpoch int64
	var existingHash []byte
	err = tx.QueryRow(ctx, `
		SELECT worker_id, COALESCE(attempt_id, ''), COALESCE(assignment_version, 0),
		       scheduler_epoch, command_type, payload_hash
		FROM agent_commands WHERE command_id = $1`, params.CommandID).
		Scan(&existingWorker, &existingAttempt, &existingVersion, &existingEpoch, &existingType, &existingHash)
	if err == nil {
		if existingWorker == params.WorkerID && existingAttempt == params.AttemptID &&
			existingVersion == version && existingEpoch == epoch &&
			existingType == params.CommandType && bytes.Equal(existingHash, params.PayloadHash) {
			return nil
		}
		return fmt.Errorf("%w: %s", ErrCommandConflict, params.CommandID)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("look up command %s: %w", params.CommandID, err)
	}

	// A stale primary must see its lease error even if the shard has already
	// been deleted. A replay with a matching command is still idempotent.
	if taskErr != nil {
		return fmt.Errorf("lock task for shard %s: %w", params.ShardID, taskErr)
	}
	if err := tx.QueryRow(ctx, `
		SELECT assignment_version, status FROM shards
		WHERE id = $1 AND task_id = $2 FOR UPDATE`, params.ShardID, taskID).Scan(&currentVersion, &shardStatus); err != nil {
		return fmt.Errorf("lock shard %s: %w", params.ShardID, err)
	}
	if shardStatus != string(agentcontract.ShardPending) && shardStatus != "pending" {
		return fmt.Errorf("shard %s is no longer pending (status=%s)", params.ShardID, shardStatus)
	}
	if taskStatus == "canceling" || taskStatus == "canceled" || taskStatus == "deleting" {
		return fmt.Errorf("task for shard %s is no longer schedulable (status=%s)", params.ShardID, taskStatus)
	}
	if currentVersion == math.MaxInt64 || version != currentVersion+1 {
		return fmt.Errorf("%w: shard %s is at %d, requested %d", ErrStaleAssignment, params.ShardID, currentVersion, version)
	}
	var workerStatus string
	var schedulingDisabled bool
	var activeShards int
	var connectionState, schedulingState, healthState, executeID, nodeUID, ledger string
	var independent, localOwnership bool
	if err := tx.QueryRow(ctx, `
		SELECT status, scheduling_disabled, active_shards, connection_state, scheduling_state, health_state, agent_capabilities ? $2, rclone_instance_id, node_uid, state_store_id, agent_capabilities ? $3
		FROM workers WHERE id = $1 AND deleted_at IS NULL FOR UPDATE`, params.WorkerID, agentcontract.IndependentRCDCapability, agentcontract.LocalOwnershipCapability).
		Scan(&workerStatus, &schedulingDisabled, &activeShards, &connectionState, &schedulingState, &healthState, &independent, &executeID, &nodeUID, &ledger, &localOwnership); err != nil {
		return fmt.Errorf("lock worker %s: %w", params.WorkerID, err)
	}
	if params.RequireLocalOwnership && independent && !localOwnership {
		return fmt.Errorf("worker %s cannot preserve local file ownership", params.WorkerID)
	}
	if workerStatus != "online" || schedulingDisabled || connectionState != "connected" ||
		schedulingState != "enabled" || healthState != "healthy" {
		return fmt.Errorf("worker %s is not schedulable", params.WorkerID)
	}
	if params.WorkerShardLimit > 0 && activeShards >= params.WorkerShardLimit {
		return fmt.Errorf("worker %s is at capacity %d/%d", params.WorkerID, activeShards, params.WorkerShardLimit)
	}
	if taskWorkerShardLimit > 0 {
		var taskActiveShards int
		if err := tx.QueryRow(ctx, `
			SELECT COUNT(*) FROM shards
			WHERE task_id = $1 AND worker_id = $2
			  AND status IN (`+activeShardStatusIn+`)`, taskID, params.WorkerID).Scan(&taskActiveShards); err != nil {
			return fmt.Errorf("count task %s active shards on worker %s: %w", taskID, params.WorkerID, err)
		}
		if taskActiveShards >= taskWorkerShardLimit {
			return fmt.Errorf("task %s reached worker %s shard limit %d/%d", taskID, params.WorkerID, taskActiveShards, taskWorkerShardLimit)
		}
	}

	updateTag, err := tx.Exec(ctx, `
		UPDATE shards
		SET attempt_id = $2, assignment_version = $3, scheduler_epoch = $4,
		    worker_id = $5, status = 'assigned', agent_epoch = '', job_id = 0,
		    last_error = '', last_error_detail = NULL, finished_at = NULL,
		    bytes_done = 0, files_done = 0, avg_speed = 0, updated_at = NOW(), next_retry_at = NULL
		WHERE id = $1 AND status = 'pending' AND (next_retry_at IS NULL OR next_retry_at <= NOW())
		  AND NOT EXISTS(SELECT 1 FROM independent_rcd_assignments WHERE shard_id=$1)`, params.ShardID, params.AttemptID, version, epoch, params.WorkerID)
	if err != nil {
		return fmt.Errorf("assign shard %s: %w", params.ShardID, err)
	}
	if updateTag.RowsAffected() != 1 {
		return fmt.Errorf("shard %s changed before assignment", params.ShardID)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO shard_attempts (
			attempt_id, shard_id, attempt_number, worker_id, assignment_version,
			scheduler_epoch, status, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, 'assigned', $7, $7)`,
		params.AttemptID, params.ShardID, params.AttemptNumber, params.WorkerID,
		version, epoch, nonZeroTime(params.CreatedAt)); err != nil {
		return fmt.Errorf("create attempt %s: %w", params.AttemptID, err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO agent_commands (
			command_id, worker_id, command_scope, resource_type, resource_id,
			attempt_id, assignment_version, scheduler_epoch, command_type,
			payload, payload_hash, status, expires_at, created_at, updated_at
		) VALUES ($1, $2, 'attempt', 'shard', $3, $4, $5, $6, $7,
		          $8::jsonb, $9, 'pending', $10, $11, $11)`,
		params.CommandID, params.WorkerID, params.ShardID, params.AttemptID,
		version, epoch, params.CommandType, params.Payload, params.PayloadHash,
		params.Deadline, nonZeroTime(params.CreatedAt)); err != nil {
		return commandPersistError(fmt.Errorf("persist command %s: %w", params.CommandID, err))
	}
	var assignment struct {
		Execution *executionIdentity `json:"rclone_execution"`
	}
	if err := json.Unmarshal(params.Payload, &assignment); err != nil {
		return err
	}
	if independent != (assignment.Execution != nil) {
		return fmt.Errorf("worker %s execution mode changed during dispatch", params.WorkerID)
	}
	if independent {
		if ledger == "" || executeID == "" || nodeUID == "" || !assignment.Execution.matches(ledger, nodeUID, executeID, params.AttemptID) {
			return fmt.Errorf("worker %s rcd identity changed during dispatch", params.WorkerID)
		}
		if _, err := tx.Exec(ctx, `UPDATE agent_commands SET bound_node_uid=$2,bound_state_store_id=$3,bound_execute_id=$4 WHERE command_id=$1`, params.CommandID, nodeUID, ledger, executeID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO independent_rcd_assignments(shard_id,attempt_id,worker_id,command_id,node_uid,execute_id,state_store_id)
			VALUES ($1,$2,$3,$4,$5,$6,$7)`, params.ShardID, params.AttemptID, params.WorkerID, params.CommandID, nodeUID, executeID, ledger); err != nil {
			return fmt.Errorf("protect independent rcd assignment: %w", err)
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE workers SET active_shards = active_shards + 1 WHERE id = $1`, params.WorkerID); err != nil {
		return fmt.Errorf("reserve worker %s capacity: %w", params.WorkerID, err)
	}
	if err := p.faults.Hit(ctx, faultinject.ServerAssignmentBeforeCommit); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit assignment transaction: %w", err)
	}
	return nil
}

func (p *PG) CreateAttemptCommand(ctx context.Context, params CreateAttemptCommandParams) error {
	epoch, err := uint64ToInt64("scheduler epoch", params.SchedulerEpoch)
	if err != nil {
		return err
	}
	assignmentEpoch, err := uint64ToInt64("assignment scheduler epoch", params.AssignmentSchedulerEpoch)
	if err != nil {
		return err
	}
	version, err := uint64ToInt64("assignment version", params.AssignmentVersion)
	if err != nil {
		return err
	}
	if params.LeaseKey == "" || params.LeaseOwner == "" || epoch <= 0 || assignmentEpoch <= 0 || version <= 0 ||
		params.ShardID == "" || params.AttemptID == "" || params.WorkerID == "" || params.CommandID == "" ||
		params.CommandType == "" || len(params.Payload) == 0 || len(params.PayloadHash) == 0 || !json.Valid(params.Payload) {
		return fmt.Errorf("create attempt command: required field is empty or invalid")
	}
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin attempt command transaction: %w", err)
	}
	defer tx.Rollback(ctx)
	if err := requireLease(ctx, tx, params.LeaseKey, params.LeaseOwner, epoch); err != nil {
		return err
	}
	var shardAttempt, workerID, state, attemptShard string
	var persistedVersion, persistedEpoch int64
	var settled bool
	// Lock shard_attempts first, then shards: the order AcceptDurableEvent and
	// AcceptSnapshot use (they lock the attempt row, then update its shard).
	// Taking shards first deadlocks against them. Both rows must stay locked:
	// the status read here decides the transition below, and if only the shard
	// were locked a terminal event committing in between would be overwritten
	// with cancel_requested, because EvalPlanQual re-reads only locked rows.
	err = tx.QueryRow(ctx, `
		SELECT status, shard_id, rcd_outcome IS NOT NULL OR move_verification IS NOT NULL FROM shard_attempts WHERE attempt_id = $1 FOR UPDATE`,
		params.AttemptID).Scan(&state, &attemptShard, &settled)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: shard %s attempt %s does not exist", ErrStaleAssignment, params.ShardID, params.AttemptID)
	}
	if err != nil {
		return fmt.Errorf("lock attempt %s for shard %s: %w", params.AttemptID, params.ShardID, err)
	}
	if err := tx.QueryRow(ctx, `
		SELECT COALESCE(attempt_id, ''), COALESCE(worker_id, ''), assignment_version, scheduler_epoch
		FROM shards WHERE id = $1 FOR UPDATE`, params.ShardID).
		Scan(&shardAttempt, &workerID, &persistedVersion, &persistedEpoch); err != nil {
		return fmt.Errorf("lock shard %s: %w", params.ShardID, err)
	}
	if attemptShard != params.ShardID || shardAttempt != params.AttemptID || workerID != params.WorkerID ||
		persistedVersion != version || persistedEpoch != assignmentEpoch {
		return fmt.Errorf("%w: shard %s attempt fencing does not match", ErrStaleAssignment, params.ShardID)
	}
	// A protected stop is an outstanding business intent until the executor
	// verifies the job has stopped. Keep it deliverable across long disconnects.
	var protectedStop bool
	var nodeUID, ledger, executeID *string
	if params.CommandType == "stop_job" {
		if settled {
			return nil // The RC outcome is already terminal.
		}
		err := tx.QueryRow(ctx, `UPDATE independent_rcd_assignments SET stop_command_id=COALESCE(stop_command_id,$2) WHERE attempt_id=$1 RETURNING stop_command_id=$2,node_uid,state_store_id,COALESCE(observed_execute_id,execute_id)`, params.AttemptID, params.CommandID).Scan(&protectedStop, &nodeUID, &ledger, &executeID)
		if err == nil && !protectedStop {
			return nil
		}
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if protectedStop {
			params.Deadline = nil
		}
	}
	if state != string(agentcontract.ServerAttemptCancelRequested) {
		from := agentcontract.ServerAttemptState(state)
		if !agentcontract.CanTransitionServerAttempt(from, agentcontract.ServerAttemptCancelRequested) {
			return fmt.Errorf("%w: attempt %s %s -> cancel_requested", ErrInvalidTransition, params.AttemptID, state)
		}
		if _, err := tx.Exec(ctx, `UPDATE shard_attempts SET status = 'cancel_requested', updated_at = NOW() WHERE attempt_id = $1`, params.AttemptID); err != nil {
			return fmt.Errorf("mark attempt %s cancel requested: %w", params.AttemptID, err)
		}
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO agent_commands (
			command_id, worker_id, command_scope, resource_type, resource_id,
			attempt_id, assignment_version, scheduler_epoch, command_type,
			payload, payload_hash, status, expires_at, created_at, updated_at, bound_node_uid,bound_state_store_id,bound_execute_id
		) VALUES ($1, $2, 'attempt', 'shard', $3, $4, $5, $6, $7,
		          $8::jsonb, $9, 'pending', $10, $11, $11,$12,$13,$14)
		ON CONFLICT (command_id) DO NOTHING`, params.CommandID, params.WorkerID, params.ShardID,
		params.AttemptID, version, epoch, params.CommandType, params.Payload, params.PayloadHash,
		params.Deadline, nonZeroTime(params.CreatedAt), nodeUID, ledger, executeID); err != nil {
		return commandPersistError(fmt.Errorf("persist attempt command %s: %w", params.CommandID, err))
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit attempt command transaction: %w", err)
	}
	return nil
}

// sqlStateClassDataException is SQLSTATE class 22: the statement's input data
// is invalid. Every member of the class is deterministic — the same statement
// with the same parameters cannot succeed on a later attempt — which is the
// property a dispatcher needs, so the whole class qualifies, not only the code
// we have seen (22P05). Codes are five characters; the class is the leading
// two.
const sqlStateClassDataException = "22"

// isDataException reports whether a PostgreSQL error belongs to SQLSTATE class
// 22. The length check states the field's fixed size instead of treating it as
// an open-ended prefix.
func isDataException(pgErr *pgconn.PgError) bool {
	return len(pgErr.Code) == 5 && pgErr.Code[:2] == sqlStateClassDataException
}

// commandPayloadRejectedError carries ErrCommandPayloadRejected while keeping
// the database's own message as its text. The shard and task last_error are
// shown to users, and prefixing them with the sentinel's description would only
// repeat what the wrapped error already says. Is keeps errors.Is working and
// Unwrap keeps the *pgconn.PgError reachable.
type commandPayloadRejectedError struct{ cause error }

func (e commandPayloadRejectedError) Error() string { return e.cause.Error() }
func (e commandPayloadRejectedError) Unwrap() error { return e.cause }
func (commandPayloadRejectedError) Is(target error) bool {
	return target == ErrCommandPayloadRejected
}

// commandPersistError classifies an Agent command INSERT failure. A data
// exception means PostgreSQL will reject this payload on every attempt, so the
// error matches ErrCommandPayloadRejected and a dispatcher can fail the work
// instead of requeueing it. Everything else keeps its original error, which may
// be transient.
//
// Matching the whole class is only safe because of where this runs: it wraps
// the INSERT INTO agent_commands writes alone, and the only input there that can
// realistically raise a class-22 error is the payload itself (a NUL byte cannot
// be stored as JSONB). Do not hoist this into a general "any class 22 anywhere"
// rule — elsewhere in a transaction a class-22 error may describe a different,
// unrelated input.
func commandPersistError(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && isDataException(pgErr) {
		return commandPayloadRejectedError{cause: err}
	}
	return err
}

func (p *PG) AcceptDurableEvent(ctx context.Context, params AcceptDurableEventParams) (AcceptDurableEventResult, error) {
	var result AcceptDurableEventResult
	sequence, err := uint64ToInt64("durable sequence", params.DurableSequence)
	if err != nil {
		return result, err
	}
	version, err := uint64ToInt64("assignment version", params.AssignmentVersion)
	if err != nil {
		return result, err
	}
	epoch, err := uint64ToInt64("scheduler epoch", params.SchedulerEpoch)
	if err != nil {
		return result, err
	}
	if params.WorkerID == "" || params.AgentEpoch == "" || sequence <= 0 ||
		params.EventID == "" || params.EventType == "" || len(params.Payload) == 0 {
		return result, fmt.Errorf("accept durable event: required field is empty")
	}
	if !json.Valid(params.Payload) {
		return result, fmt.Errorf("accept durable event: payload is not valid JSON")
	}

	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return result, fmt.Errorf("begin event transaction: %w", err)
	}
	defer tx.Rollback(ctx)
	if err := lockWorkerReconcile(ctx, tx, params.WorkerID); err != nil {
		return result, err
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO worker_event_cursors (worker_id, agent_epoch)
		VALUES ($1, $2) ON CONFLICT DO NOTHING`, params.WorkerID, params.AgentEpoch); err != nil {
		return result, fmt.Errorf("initialize event cursor: %w", err)
	}
	var cursor int64
	if err := tx.QueryRow(ctx, `
		SELECT last_contiguous_durable_seq FROM worker_event_cursors
		WHERE worker_id = $1 AND agent_epoch = $2 FOR UPDATE`,
		params.WorkerID, params.AgentEpoch).Scan(&cursor); err != nil {
		return result, fmt.Errorf("lock event cursor: %w", err)
	}
	// Tombstone cleanup can remove the attempt/command rows while a durable
	// event is still in flight. Preserve the event and advance its cursor, but
	// clear stale foreign-key references so the audit row remains insertable.
	attemptID, commandID := params.AttemptID, params.CommandID
	if attemptID != "" {
		var exists bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM shard_attempts WHERE attempt_id = $1)", attemptID).Scan(&exists); err != nil {
			return result, fmt.Errorf("check event attempt %s: %w", attemptID, err)
		}
		if !exists {
			attemptID = ""
		}
	}
	if commandID != "" {
		var exists bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM agent_commands WHERE command_id = $1)", commandID).Scan(&exists); err != nil {
			return result, fmt.Errorf("check event command %s: %w", commandID, err)
		}
		if !exists {
			commandID = ""
		}
	}

	inserted := false
	err = tx.QueryRow(ctx, `
		INSERT INTO shard_events (
			event_id, worker_id, agent_epoch, durable_sequence, event_type,
			attempt_id, assignment_version, scheduler_epoch, command_id, payload, received_at
		) VALUES ($1, $2, $3, $4, $5, NULLIF($6, ''), NULLIF($7, 0),
		          NULLIF($8, 0), NULLIF($9, ''), $10::jsonb, $11)
		ON CONFLICT DO NOTHING RETURNING TRUE`,
		params.EventID, params.WorkerID, params.AgentEpoch, sequence, params.EventType,
		attemptID, version, epoch, commandID, params.Payload,
		nonZeroTime(params.ReceivedAt)).Scan(&inserted)
	if errors.Is(err, pgx.ErrNoRows) {
		var exact bool
		err = tx.QueryRow(ctx, `
			SELECT COUNT(*) = 1 AND BOOL_AND(
			       event_id = $1 AND worker_id = $2 AND agent_epoch = $3 AND
			       durable_sequence = $4 AND event_type = $5 AND
			       COALESCE(attempt_id, '') = $6 AND COALESCE(assignment_version, 0) = $7 AND
			       COALESCE(scheduler_epoch, 0) = $8 AND COALESCE(command_id, '') = $9 AND
			       payload = $10::jsonb)
			FROM shard_events
			WHERE event_id = $1 OR (worker_id = $2 AND agent_epoch = $3 AND durable_sequence = $4)`,
			params.EventID, params.WorkerID, params.AgentEpoch, sequence,
			params.EventType, attemptID, version, epoch, commandID, params.Payload).Scan(&exact)
		if err != nil || !exact {
			return result, fmt.Errorf("%w: event %s sequence %d", ErrEventConflict, params.EventID, sequence)
		}
		result.Duplicate = true
	} else if err != nil {
		return result, fmt.Errorf("persist event %s: %w", params.EventID, err)
	}

	// The contiguous scan runs for duplicates too: the Agent replays its whole
	// unacknowledged outbox every second, so an out-of-order event whose
	// predecessors never arrive is re-delivered as the SAME duplicate row over
	// and over. Skipping the scan for duplicates would leave that row's
	// received_at aging silently in the table while the cursor and backlog stay
	// wedged — the gap must be checkable on every replay round. A pure late
	// duplicate (sequence already at or below the cursor) selects nothing, so
	// the scan and the idempotent cursor UPDATE are harmless no-ops.
	rows, err := tx.Query(ctx, `
		SELECT durable_sequence, event_type, COALESCE(attempt_id, ''),
		       COALESCE(assignment_version, 0), COALESCE(scheduler_epoch, 0),
		       COALESCE(command_id, ''), payload, received_at
		FROM shard_events
		WHERE worker_id = $1 AND agent_epoch = $2 AND durable_sequence > $3
		ORDER BY durable_sequence`, params.WorkerID, params.AgentEpoch, cursor)
	if err != nil {
		return result, fmt.Errorf("load contiguous events: %w", err)
	}
	expected := cursor + 1
	now := time.Now().UTC()
	var contiguous []durableEventRow
	for rows.Next() {
		var event durableEventRow
		if err := rows.Scan(&event.sequence, &event.eventType, &event.attemptID,
			&event.assignmentVersion, &event.schedulerEpoch, &event.commandID, &event.payload, &event.receivedAt); err != nil {
			rows.Close()
			return result, fmt.Errorf("scan contiguous event: %w", err)
		}
		if event.sequence != expected {
			// A young gap is buffered: the missing event may still be in
			// flight or arrive on the next replay round, exactly like the
			// out-of-order delivery the protocol tolerates.
			if now.Sub(event.receivedAt) < durableEventGapSkipAfter {
				break
			}
			// The oldest buffered row after the hole has waited past the
			// skip threshold, yet the hole is still open even though the
			// Agent replays its whole unacknowledged outbox every second.
			// The hole's events are therefore permanently unavailable
			// (rejected on every replay, or gone Agent-side). Skip them so
			// they cannot wedge the cursor and grow the backlog forever;
			// record the range so the Server can log the operator warning.
			if !result.GapSkipped {
				result.GapFromSequence = uint64(expected)
				result.GapToSequence = uint64(event.sequence - 1)
			}
			result.GapSkipped = true
			expected = event.sequence
		}
		contiguous = append(contiguous, event)
		expected++
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return result, fmt.Errorf("iterate contiguous events: %w", err)
	}
	rows.Close()
	var writes workerWrites
	for _, event := range contiguous {
		stale, err := applyDurableEvent(ctx, tx, params.WorkerID, params.AgentEpoch, event, &writes)
		if err != nil {
			return result, err
		}
		if stale {
			result.StaleTransitions++
		}
		cursor = event.sequence
	}
	// The workers row last, after every attempt and shard lock in the batch:
	// the same attempt -> shard -> workers order as AcceptSnapshot and dispatch.
	changed, err := writes.apply(ctx, tx, params.WorkerID)
	if err != nil {
		return result, err
	}
	result.WorkerChanged = changed
	if _, err := tx.Exec(ctx, `
		UPDATE worker_event_cursors
		SET last_contiguous_durable_seq = $3, updated_at = NOW()
		WHERE worker_id = $1 AND agent_epoch = $2`, params.WorkerID, params.AgentEpoch, cursor); err != nil {
		return result, fmt.Errorf("advance event cursor: %w", err)
	}

	result.LastContiguousSequence = uint64(cursor)
	if params.AttemptID != "" {
		var state string
		if err := tx.QueryRow(ctx, `
			SELECT a.status, a.attempt_id, a.shard_id, s.task_id, a.worker_id, a.rcd_outcome IS NOT NULL OR a.move_verification IS NOT NULL
			FROM shard_attempts a JOIN shards s ON s.id = a.shard_id
			WHERE a.attempt_id = $1`, params.AttemptID).
			Scan(&state, &result.AttemptID, &result.ShardID, &result.TaskID, &result.WorkerID, &result.OutcomeAlreadySettled); err != nil {
			if !errors.Is(err, pgx.ErrNoRows) {
				return result, fmt.Errorf("read attempt result state: %w", err)
			}
			// A late replay can arrive after tombstone cleanup. The event was
			// already persisted and its cursor still needs to advance.
		}
		if state != "" {
			result.AttemptState = agentcontract.ServerAttemptState(state)
		}
	}
	if params.CommandID != "" {
		var state string
		if err := tx.QueryRow(ctx, "SELECT status FROM agent_commands WHERE command_id = $1", params.CommandID).Scan(&state); err != nil {
			if !errors.Is(err, pgx.ErrNoRows) {
				return result, fmt.Errorf("read command result state: %w", err)
			}
		}
		if state != "" {
			result.CommandState = agentcontract.CommandState(state)
		}
	}
	if err := p.faults.Hit(ctx, faultinject.ServerDurableEventBeforeCommit); err != nil {
		return result, err
	}
	if err := tx.Commit(ctx); err != nil {
		return result, fmt.Errorf("commit event transaction: %w", err)
	}
	if err := p.faults.Hit(ctx, faultinject.ServerDurableEventAfterCommitBeforeAck); err != nil {
		return result, err
	}
	return result, nil
}

type durableEventRow struct {
	sequence          int64
	eventType         string
	attemptID         string
	assignmentVersion int64
	schedulerEpoch    int64
	commandID         string
	payload           []byte
	receivedAt        time.Time
}

type configApplyResult struct {
	DesiredVersion   string `json:"desired_version"`
	EffectiveVersion string `json:"effective_version"`
	Applied          bool   `json:"applied"`
}

// workerWrites collects the workers-row changes a batch of durable events
// makes, so AcceptDurableEvent applies them after every attempt and shard lock.
// Writing the row per event held it while later events in the same batch
// locked their shards, the reverse of dispatch (shards, then workers).
type workerWrites struct {
	configResults []configApplyResult
	released      int
}

// apply writes the collected changes, config results in event order, and
// reports whether the workers row changed so the caller can publish the new
// snapshot after commit.
func (w *workerWrites) apply(ctx context.Context, tx pgx.Tx, workerID string) (bool, error) {
	changed := false
	for _, configResult := range w.configResults {
		// The WHERE clauses skip no-op rewrites so replays do not advance the
		// revision trigger without a visible change.
		if configResult.Applied {
			tag, err := tx.Exec(ctx, `
				UPDATE workers
				SET effective_config_version = $2,
				    pending_config_version = '',
				    scheduling_state = CASE
				      WHEN scheduling_reason = 'remote_config_pending'
				       AND connection_state = 'connected' AND health_state = 'healthy' THEN 'enabled'
				      ELSE scheduling_state END,
				    scheduling_reason = CASE
				      WHEN scheduling_reason = 'remote_config_pending'
				       AND connection_state = 'connected' AND health_state = 'healthy' THEN ''
				      ELSE scheduling_reason END
				WHERE id = $1 AND (
				    effective_config_version IS DISTINCT FROM $2
				    OR pending_config_version IS DISTINCT FROM ''
				    OR (scheduling_reason = 'remote_config_pending'
				        AND connection_state = 'connected' AND health_state = 'healthy'))`,
				workerID, configResult.EffectiveVersion)
			if err != nil {
				return false, fmt.Errorf("record effective config for worker %s: %w", workerID, err)
			}
			if tag.RowsAffected() > 0 {
				changed = true
			}
		} else {
			tag, err := tx.Exec(ctx, `
				UPDATE workers SET pending_config_version = $2
				WHERE id = $1 AND pending_config_version IS DISTINCT FROM $2`, workerID, configResult.DesiredVersion)
			if err != nil {
				return false, fmt.Errorf("record pending config for worker %s: %w", workerID, err)
			}
			if tag.RowsAffected() > 0 {
				changed = true
			}
		}
	}
	if w.released > 0 {
		tag, err := tx.Exec(ctx, `UPDATE workers SET active_shards = GREATEST(0, active_shards - $2) WHERE id = $1`,
			workerID, w.released)
		if err != nil {
			return false, fmt.Errorf("release worker %s capacity: %w", workerID, err)
		}
		if tag.RowsAffected() > 0 {
			changed = true
		}
	}
	return changed, nil
}

// applyDurableEvent applies one event. Changes to the workers row are staged in
// writes rather than made here; see workerWrites.
func applyDurableEvent(ctx context.Context, tx pgx.Tx, workerID, agentEpoch string, event durableEventRow, writes *workerWrites) (bool, error) {
	stale := false
	if event.eventType == "config_apply_result" {
		var configResult configApplyResult
		if err := json.Unmarshal(event.payload, &configResult); err != nil {
			return false, fmt.Errorf("decode config apply result: %w", err)
		}
		writes.configResults = append(writes.configResults, configResult)
	}
	if event.attemptID != "" {
		target, ok := attemptStateForEvent(event.eventType, event.payload)
		if ok {
			var current string
			var version, epoch int64
			attemptExists := true
			attemptStale := false
			var protected, settled, liveObservation bool
			if err := tx.QueryRow(ctx, `
				SELECT a.status,a.assignment_version,a.scheduler_epoch,h.attempt_id IS NOT NULL,a.rcd_outcome IS NOT NULL OR a.move_verification IS NOT NULL,
				       COALESCE(w.connection_state='connected' AND w.agent_epoch=$3
				         AND w.connection_id=($4::jsonb->>'connection_id') AND w.node_uid=h.node_uid
				         AND w.state_store_id=h.state_store_id AND w.rclone_instance_id=COALESCE($4::jsonb->'rclone_execution'->>'execute_id', h.observed_execute_id, h.execute_id)
				         AND ($5 <> 'job_unknown' OR $4::jsonb->'rclone_execution' IS NULL OR (
				           $4::jsonb->'rclone_execution'->>'group'=h.attempt_id
				           AND $4::jsonb->'rclone_execution'->>'node_uid'=h.node_uid
				           AND $4::jsonb->'rclone_execution'->>'state_store_id'=h.state_store_id
				           AND COALESCE($4::jsonb->'rclone_execution'->>'job_id','0')='0'
				         )),false)
				FROM shard_attempts a LEFT JOIN independent_rcd_assignments h ON h.attempt_id=a.attempt_id
				LEFT JOIN workers w ON w.id=h.worker_id
				WHERE a.attempt_id=$1 AND a.worker_id=$2 FOR UPDATE OF a`, event.attemptID, workerID, agentEpoch, event.payload, event.eventType).
				Scan(&current, &version, &epoch, &protected, &settled, &liveObservation); err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					// Tombstone cleanup may have removed the attempt while its
					// durable event was still in flight. Consume it as history.
					attemptExists = false
				} else {
					return false, fmt.Errorf("lock attempt %s: %w", event.attemptID, err)
				}
			}
			if protected && liveObservation && !settled && (target == agentcontract.ServerAttemptRunning || target == agentcontract.ServerAttemptStopping) && version == event.assignmentVersion && epoch == event.schedulerEpoch {
				_, applied, err := applyIndependentReport(ctx, tx, workerID, SnapshotAttempt{AttemptID: event.attemptID, State: target, Report: event.payload})
				if err != nil {
					return false, err
				}
				attemptStale = !applied
			}
			if settled || (protected && (!liveObservation || isTerminalServerAttempt(target))) {
				// The separate durable outcome includes the observed execution identity.
				// A transport cursor may skip an event and cannot settle an assignment.
				attemptStale = true
			} else if !attemptExists {
				attemptStale = true
			} else if version != event.assignmentVersion {
				// The command result below is independently fenced by command_id.
				// Do not let an old attempt identity prevent that command from
				// reaching its terminal state.
				attemptStale = true
			} else if epoch != event.schedulerEpoch {
				attemptStale = true
			} else {
				from := agentcontract.ServerAttemptState(current)
				if !agentcontract.CanTransitionServerAttempt(from, target) {
					if isTerminalServerAttempt(from) || isStaleAttemptTransition(from, target) {
						// A reconciliation snapshot can close an attempt before its older
						// durable events finish replaying. Terminal state is authoritative:
						// consume and ACK the late event without resurrecting the attempt or
						// blocking every later event behind its durable sequence. The same
						// rule applies to an explicitly allowlisted non-terminal rollback,
						// such as running -> starting after a newer snapshot.
						ok = false
						attemptStale = true
					} else if isDurableObservationTransition(from, target) {
						// A missing intermediate event must not make a later durable
						// observation poison the stream, for example assigned -> running.
						// Keep ok=true so the stronger observation is applied.
					} else {
						return false, fmt.Errorf("%w: attempt %s %s -> %s", ErrInvalidTransition, event.attemptID, from, target)
					}
				}
				if ok && !attemptStale {
					terminal := target == agentcontract.ServerAttemptSucceeded || target == agentcontract.ServerAttemptFailed ||
						target == agentcontract.ServerAttemptCanceled || target == agentcontract.ServerAttemptInterrupted
					if _, err := tx.Exec(ctx, `
					UPDATE shard_attempts
				SET status = $2, agent_epoch = $3,
				    stage = COALESCE(NULLIF($4::jsonb->>'stage', ''), stage),
				    error_detail = CASE WHEN $2 IN ('failed', 'unknown', 'interrupted')
				                        THEN COALESCE($4::jsonb->'error', $4::jsonb) ELSE error_detail END,
				    final_metrics = CASE WHEN $5 THEN COALESCE($4::jsonb->'progress', $4::jsonb) ELSE final_metrics END,
				    started_at = CASE WHEN $2 IN ('starting', 'running') THEN COALESCE(started_at, NOW()) ELSE started_at END,
				    finished_at = CASE WHEN $5 THEN COALESCE(finished_at, NOW()) ELSE finished_at END,
				    updated_at = NOW()
					WHERE attempt_id = $1`, event.attemptID, string(target), agentEpoch, event.payload, terminal); err != nil {
						return false, fmt.Errorf("advance attempt %s: %w", event.attemptID, err)
					}
					if _, err := tx.Exec(ctx, `
					UPDATE shards
				SET status = $4, agent_epoch = $6, updated_at = NOW(),
				    finished_at = CASE WHEN $4 IN ('succeeded', 'failed', 'canceled', 'interrupted')
				                       THEN COALESCE(finished_at, NOW()) ELSE finished_at END,
				    last_error = CASE WHEN $4 IN ('failed', 'unknown', 'interrupted')
				                      THEN COALESCE($5::jsonb->'error'->>'user_message', $5::jsonb->>'user_message', last_error)
				                      WHEN $4 IN ('succeeded', 'canceled') THEN '' ELSE last_error END,
				    last_error_detail = CASE WHEN $4 IN ('failed', 'unknown', 'interrupted')
				                             THEN COALESCE($5::jsonb->'error', $5::jsonb)
				                             WHEN $4 IN ('succeeded', 'canceled') THEN NULL ELSE last_error_detail END,
				    bytes_done = COALESCE(($5::jsonb->'progress'->>'completed_bytes')::bigint, bytes_done),
				    files_done = COALESCE(($5::jsonb->'progress'->>'completed_files')::bigint, files_done),
				    total_files = CASE WHEN (SELECT filter_type FROM tasks WHERE id=shards.task_id)='file_list'
				                        AND manifest_path<>'' AND total_files>0
				                       THEN total_files
				                       ELSE GREATEST(total_files, COALESCE(($5::jsonb->'progress'->>'total_files')::bigint, 0)) END,
				    total_bytes = COALESCE(($5::jsonb->'progress'->>'total_bytes')::bigint, total_bytes),
				    avg_speed = COALESCE(($5::jsonb->'progress'->>'bytes_per_second')::float8, avg_speed)
				WHERE shards.attempt_id = $1 AND shards.assignment_version = $2 AND shards.scheduler_epoch = $3`,
						event.attemptID, version, epoch, string(shardStateForAttempt(target)), event.payload, agentEpoch); err != nil {
						return false, fmt.Errorf("advance shard for attempt %s: %w", event.attemptID, err)
					}
					if terminal && !isTerminalServerAttempt(from) {
						writes.released++
					}
				}
			}
			if attemptStale {
				stale = true
			}
		}
	}

	if event.commandID != "" {
		target, ok := commandStateForEvent(event.eventType, event.payload)
		if ok {
			var current string
			commandExists := true
			commandStale := false
			if err := tx.QueryRow(ctx, "SELECT status FROM agent_commands WHERE command_id = $1 FOR UPDATE", event.commandID).Scan(&current); err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					commandExists = false
				} else {
					return false, fmt.Errorf("lock command %s: %w", event.commandID, err)
				}
			}
			if !commandExists {
				commandStale = true
			} else {
				from := agentcontract.CommandState(current)
				if !agentcontract.CanTransitionCommand(from, target) {
					if isTerminalCommand(from) || isStaleCommandTransition(from, target) {
						// A terminal receipt ACK or a reconciliation snapshot can close
						// the command before its older durable events finish replaying,
						// and duplicate result events must not resurrect it. Terminal
						// state is authoritative: consume the late event so it cannot
						// block every later event behind its durable sequence. An old
						// command_acked behind an executing observation is handled the same
						// way.
						ok = false
						commandStale = true
					} else {
						return false, fmt.Errorf("%w: command %s %s -> %s", ErrInvalidTransition, event.commandID, from, target)
					}
				}
				if ok && !commandStale {
					if _, err := tx.Exec(ctx, `
					UPDATE agent_commands SET status = $2,
					    last_error = CASE WHEN $2 = 'failed' THEN COALESCE($3::jsonb->'error', $3::jsonb) ELSE last_error END,
					    updated_at = NOW() WHERE command_id = $1`, event.commandID, string(target), event.payload); err != nil {
						return false, fmt.Errorf("advance command %s: %w", event.commandID, err)
					}
				}
			}
			if commandStale {
				stale = true
			}
		}
	}
	return stale, nil
}

func isTerminalCommand(state agentcontract.CommandState) bool {
	return state == agentcontract.CommandCompleted || state == agentcontract.CommandFailed ||
		state == agentcontract.CommandExpired
}

// FailUndeliverableCommand closes a command that can never be sent and, for an
// attempt-scoped command, terminalizes that attempt and its shard in the same
// transaction. That mirrors the job_failed durable-event path: the scheduler
// sees a terminal attempt, runs its normal retry/finalization, and the worker
// regains the capacity the stuck assignment was holding.
//
// The attempt update is fenced by the command's assignment_version and
// scheduler_epoch, so a command left over from an older assignment cannot
// clobber the attempt that replaced it.
func (p *PG) FailUndeliverableCommand(ctx context.Context, params FailUndeliverableCommandParams) (FailUndeliverableCommandResult, error) {
	return p.closeUndeliverableCommand(ctx, params, deliveryFailed)
}

type commandCloseReason uint8

const (
	deliveryFailed commandCloseReason = iota
	independentStartExpired
	shardStartExpired
)

func (p *PG) closeUndeliverableCommand(ctx context.Context, params FailUndeliverableCommandParams, reason commandCloseReason) (FailUndeliverableCommandResult, error) {
	expiredStart := reason != deliveryFailed
	ordinary := reason == shardStartExpired
	var result FailUndeliverableCommandResult
	if params.CommandID == "" || params.WorkerID == "" {
		return result, fmt.Errorf("fail undeliverable command: command ID and worker ID are required")
	}
	detail := params.ErrorDetail
	if len(detail) == 0 || !json.Valid(detail) {
		detail = json.RawMessage(`{}`)
	}
	updatedAt := nonZeroTime(params.UpdatedAt)
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return result, fmt.Errorf("begin fail command %s: %w", params.CommandID, err)
	}
	defer tx.Rollback(ctx)
	// Serialize retry with task cancellation before taking the Worker lock.
	// A hold's command_id is the original start, never its stop.
	var taskStopping bool
	if ordinary {
		err = tx.QueryRow(ctx, `SELECT t.status IN ('canceling','canceled','deleting')
            FROM agent_commands c JOIN shard_attempts a ON a.attempt_id=c.attempt_id
            JOIN shards s ON s.id=a.shard_id JOIN tasks t ON t.id=s.task_id
            WHERE c.command_id=$1 AND c.worker_id=$2 FOR SHARE OF t`, params.CommandID, params.WorkerID).Scan(&taskStopping)
	} else {
		err = tx.QueryRow(ctx, `SELECT t.status IN ('canceling','canceled','deleting')
		FROM independent_rcd_assignments h JOIN shards s ON s.id=h.shard_id JOIN tasks t ON t.id=s.task_id
		WHERE h.command_id=$1 AND h.worker_id=$2 FOR SHARE OF t`, params.CommandID, params.WorkerID).Scan(&taskStopping)
	}
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return result, err
	}
	if expiredStart && errors.Is(err, pgx.ErrNoRows) {
		return result, nil
	}
	if err := lockWorkerReconcile(ctx, tx, params.WorkerID); err != nil {
		return result, err
	}

	var attemptID string
	var assignmentVersion, schedulerEpoch int64
	var status string
	var expired bool
	commandFilter := ""
	if ordinary {
		commandFilter = " AND " + ordinaryShardStart
	}
	if err := tx.QueryRow(ctx, `
        SELECT COALESCE(attempt_id, ''), COALESCE(assignment_version, 0), scheduler_epoch, status, COALESCE(expires_at <= $3, false)
		FROM agent_commands WHERE command_id = $1 AND worker_id = $2`+commandFilter+` FOR UPDATE`,
		params.CommandID, params.WorkerID, updatedAt).
		Scan(&attemptID, &assignmentVersion, &schedulerEpoch, &status, &expired); err != nil {
		if expiredStart && errors.Is(err, pgx.ErrNoRows) {
			return result, nil
		}
		return result, fmt.Errorf("lock command %s for worker %s: %w", params.CommandID, params.WorkerID, err)
	}
	result.CommandState = agentcontract.CommandState(status)
	// Reconnect re-arms these rows. Parking them frees this session's delivery
	// page without changing a command that may already be executing.
	if !expiredStart && (status == "sent" || status == "acked" || status == "executing" || status == "unknown") {
		// The IN-list is a deliberate subset of the non-terminal set: pending was
		// never delivered, and sent is parked through the outer condition; only a
		// delivered-and-observed row (or an independent-rcd attempt) is parked here.
		tag, err := tx.Exec(ctx, `UPDATE agent_commands SET retry_count=3, last_error=$2::jsonb, updated_at=$3
			WHERE command_id=$1 AND (status IN ('acked','executing','unknown') OR EXISTS
			(SELECT 1 FROM independent_rcd_assignments WHERE attempt_id=agent_commands.attempt_id))`, params.CommandID, []byte(detail), updatedAt)
		if err != nil {
			return result, err
		}
		if tag.RowsAffected() == 1 {
			return result, tx.Commit(ctx)
		}
	}
	// Only a command the Agent never acknowledged can be undeliverable. An
	// acked/executing command already reached the Agent; it may be running, and
	// failing its attempt here would duplicate work or race the events that will
	// close it normally.
	switch result.CommandState {
	case agentcontract.CommandPending, agentcontract.CommandSent:
	default:
		return result, nil
	}
	commandState := agentcontract.CommandFailed
	if expiredStart {
		// A delivery is claimed (pending -> sent) before any network write.
		// A reconnect resets retry_count but never restores pending.
		if !expired || result.CommandState != agentcontract.CommandPending {
			return result, nil
		}
		commandState = agentcontract.CommandExpired
	}
	if _, err := tx.Exec(ctx, `
		UPDATE agent_commands SET status = $4, closed_by = 'server', last_error = $2::jsonb, updated_at = $3
		WHERE command_id = $1`, params.CommandID, []byte(detail), updatedAt, string(commandState)); err != nil {
		return result, fmt.Errorf("fail command %s: %w", params.CommandID, err)
	}
	result.CommandState = commandState
	if attemptID == "" {
		if err := tx.Commit(ctx); err != nil {
			return result, fmt.Errorf("commit fail command %s: %w", params.CommandID, err)
		}
		return result, nil
	}

	var attemptStatus string
	var attemptVersion, attemptEpoch int64
	var shardID, workerID, taskID string
	var attemptStarted bool
	if err := tx.QueryRow(ctx, `
		SELECT a.status, a.assignment_version, a.scheduler_epoch, a.shard_id, a.worker_id, s.task_id,
		       a.started_at IS NOT NULL
		FROM shard_attempts a JOIN shards s ON s.id = a.shard_id
		WHERE a.attempt_id = $1
		FOR UPDATE OF a`, attemptID).
		Scan(&attemptStatus, &attemptVersion, &attemptEpoch, &shardID, &workerID, &taskID, &attemptStarted); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// Tombstone cleanup may have removed the attempt; the command still
			// has to close so whoever is waiting for it sees a terminal outcome.
			if err := tx.Commit(ctx); err != nil {
				return result, fmt.Errorf("commit fail command %s: %w", params.CommandID, err)
			}
			return result, nil
		}
		return result, fmt.Errorf("lock attempt %s: %w", attemptID, err)
	}
	result.AttemptID, result.ShardID, result.TaskID, result.WorkerID = attemptID, shardID, taskID, workerID
	result.AttemptState = agentcontract.ServerAttemptState(attemptStatus)
	if isTerminalServerAttempt(result.AttemptState) {
		if err := tx.Commit(ctx); err != nil {
			return result, fmt.Errorf("commit fail command %s: %w", params.CommandID, err)
		}
		return result, nil
	}
	var protected bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM independent_rcd_assignments WHERE attempt_id=$1)`, attemptID).Scan(&protected); err != nil {
		return result, err
	}
	if reason == independentStartExpired && !protected {
		return FailUndeliverableCommandResult{}, nil
	}
	if ordinary {
		if protected || attemptStarted ||
			(result.AttemptState != agentcontract.ServerAttemptAssigned && result.AttemptState != agentcontract.ServerAttemptCancelRequested) ||
			workerID != params.WorkerID || attemptVersion != assignmentVersion || attemptEpoch != schedulerEpoch {
			return FailUndeliverableCommandResult{}, fmt.Errorf("inconsistent pending start for attempt %s", attemptID)
		}
		// A receipt can leave the attempt assigned, and snapshots can record
		// progress without a start time. Check both event links after locking
		// the command and attempt, before releasing capacity or retrying.
		// Only cancellation may ignore a stop that found no local attempt.
		// ATTEMPT_MISMATCH alone also covers local database read failures.
		var unsafeStart bool
		if err := tx.QueryRow(ctx, `SELECT
            EXISTS (SELECT 1 FROM observation_live_progress WHERE attempt_id=$1)
            OR EXISTS (SELECT 1 FROM shard_attempts WHERE attempt_id=$1
              AND (agent_epoch<>'' OR rclone_instance_id<>'' OR final_metrics IS NOT NULL))
            OR EXISTS (SELECT 1 FROM shard_events e WHERE e.attempt_id=$1
              AND NOT EXISTS (
                SELECT 1 FROM agent_commands stop
                WHERE $4 AND stop.command_id=e.command_id AND stop.command_type='stop_job'
                  AND stop.status='failed' AND stop.attempt_id=e.attempt_id AND stop.resource_id=$3
                  AND stop.worker_id=$5 AND e.worker_id=stop.worker_id
                  AND stop.assignment_version=$6 AND e.assignment_version=$6 AND e.scheduler_epoch=$7
                  AND e.event_type='command_result' AND e.payload->>'command_id'=stop.command_id
                  AND COALESCE(e.payload->'success','false'::jsonb)='false'::jsonb
                  AND e.payload->'error' @> '{"stage":"stop_job","code":"ERROR_CODE_ATTEMPT_MISMATCH","technical_message":"attempt not found"}'
              ))
            OR EXISTS (SELECT 1 FROM shard_events WHERE command_id=$2)
            OR EXISTS (SELECT 1 FROM agent_commands WHERE attempt_id=$1
              AND command_type IN ('start_copy','start_move','start_size')
              AND (command_id<>$2 OR resource_id IS DISTINCT FROM $3))`,
			attemptID, params.CommandID, shardID, result.AttemptState == agentcontract.ServerAttemptCancelRequested,
			workerID, attemptVersion, attemptEpoch).Scan(&unsafeStart); err != nil {
			return FailUndeliverableCommandResult{}, err
		}
		if unsafeStart {
			return FailUndeliverableCommandResult{}, fmt.Errorf("conflicting start evidence for attempt %s", attemptID)
		}
		// A retired assignment must not spend the new owner's slot.
		var currentID, currentWorker, shardState string
		var currentVersion, currentEpoch int64
		var hasProgress bool
		if err := tx.QueryRow(ctx, `SELECT COALESCE(attempt_id,''),worker_id,status,assignment_version,scheduler_epoch,
                   bytes_done<>0 OR files_done<>0 OR avg_speed<>0
            FROM shards WHERE id=$1 FOR UPDATE`, shardID).
			Scan(&currentID, &currentWorker, &shardState, &currentVersion, &currentEpoch, &hasProgress); err != nil {
			return FailUndeliverableCommandResult{}, err
		}
		if currentID == attemptID && hasProgress {
			return FailUndeliverableCommandResult{}, fmt.Errorf("conflicting start evidence for attempt %s: shard progress", attemptID)
		}
		if currentID == attemptID && (currentWorker != workerID || currentVersion != assignmentVersion ||
			currentEpoch != schedulerEpoch || shardState == "running" || shardState == "dispatched") {
			return FailUndeliverableCommandResult{}, fmt.Errorf("inconsistent shard for unclaimed attempt %s", attemptID)
		}
	}
	if protected && (status != string(agentcontract.CommandPending) || attemptStarted || attemptReachedAgent(result.AttemptState, attemptStarted)) {
		// A possibly delivered start needs evidence from the Agent.
		return FailUndeliverableCommandResult{}, nil
	}
	if attemptReachedAgent(result.AttemptState, attemptStarted) {
		// The Agent already has the start command and may be running it. Close
		// the command so delivery stops, but leave the attempt, shard and
		// capacity to the Agent's result events.
		if err := tx.Commit(ctx); err != nil {
			return result, fmt.Errorf("commit fail command %s: %w", params.CommandID, err)
		}
		return result, nil
	}
	if attemptVersion != assignmentVersion || attemptEpoch != schedulerEpoch {
		// The command belongs to an assignment that no longer owns the attempt.
		// Close the command but leave the newer assignment alone.
		if err := tx.Commit(ctx); err != nil {
			return result, fmt.Errorf("commit fail command %s: %w", params.CommandID, err)
		}
		return result, nil
	}
	target := agentcontract.ServerAttemptFailed
	shardTarget := agentcontract.ShardFailed
	var attemptDetail any = []byte(detail)
	lastError := params.UserMessage
	var lastErrorDetail any = []byte(detail)
	if result.AttemptState == agentcontract.ServerAttemptCancelRequested || ((protected || ordinary) && taskStopping) {
		// A stop command moved this attempt to cancel_requested, and started_at
		// proves the Agent never began it. The task is canceling, so canceled is
		// the truthful outcome; failing the shard would finalize the task as
		// failed instead.
		target = agentcontract.ServerAttemptCanceled
		shardTarget = agentcontract.ShardCanceled
		attemptDetail = nil
		lastError = ""
		lastErrorDetail = nil
	}
	tag, err := tx.Exec(ctx, `
		UPDATE shards
		SET status = $4,
		    finished_at = COALESCE(finished_at, $5),
		    last_error = $2,
		    last_error_detail = $3::jsonb,
		    updated_at = $5
		WHERE attempt_id = $1 AND assignment_version = $6 AND scheduler_epoch = $7 AND id = $8
		  AND status IN (`+activeShardStatusIn+`)`,
		attemptID, lastError, lastErrorDetail, string(shardTarget), updatedAt, assignmentVersion, schedulerEpoch, shardID)
	if err != nil {
		return result, fmt.Errorf("terminalize shard for attempt %s: %w", attemptID, err)
	}
	ownsSlot := tag.RowsAffected() == 1
	if !ownsSlot && !ordinary {
		// The shard moved on between the attempt lock and the shard update.
		// Treat it like a stale assignment rather than failing the new owner.
		if err := tx.Commit(ctx); err != nil {
			return result, fmt.Errorf("commit fail command %s: %w", params.CommandID, err)
		}
		return result, nil
	}
	if protected {
		var stopID *string
		err := tx.QueryRow(ctx, `SELECT stop_command_id FROM independent_rcd_assignments WHERE attempt_id=$1 AND command_id=$2 AND job_id IS NULL FOR UPDATE`, attemptID, params.CommandID).Scan(&stopID)
		if errors.Is(err, pgx.ErrNoRows) {
			return FailUndeliverableCommandResult{}, nil
		}
		if err != nil {
			return FailUndeliverableCommandResult{}, err
		}
		if stopID != nil {
			if _, err := tx.Exec(ctx, `UPDATE agent_commands SET status='completed',updated_at=$2 WHERE command_id=$1`, *stopID, updatedAt); err != nil {
				return result, err
			}
		}
		if _, err := tx.Exec(ctx, `DELETE FROM independent_rcd_assignments WHERE attempt_id=$1`, attemptID); err != nil {
			return result, err
		}
	}
	if ownsSlot && (protected || ordinary) && target == agentcontract.ServerAttemptFailed {
		if err := p.decideShardRetry(ctx, tx, taskID, shardID, attemptID); err != nil {
			return result, err
		}
		result.RetryDecided = true
	}
	if _, err := tx.Exec(ctx, `
		UPDATE shard_attempts
		SET status = $2, error_detail = $3::jsonb,
		    finished_at = COALESCE(finished_at, $4), updated_at = $4
		WHERE attempt_id = $1`, attemptID, string(target), attemptDetail, updatedAt); err != nil {
		return result, fmt.Errorf("terminalize attempt %s: %w", attemptID, err)
	}
	if ownsSlot {
		if _, err := tx.Exec(ctx, `
		UPDATE workers SET active_shards = GREATEST(0, active_shards - 1) WHERE id = $1`, workerID); err != nil {
			return result, fmt.Errorf("release worker %s capacity: %w", workerID, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return result, fmt.Errorf("commit fail command %s: %w", params.CommandID, err)
	}
	result.AttemptState = target
	result.AttemptTerminated = ownsSlot
	return result, nil
}

func (p *PG) AdvanceCommandFromReconciliation(ctx context.Context, params AdvanceCommandParams) error {
	if params.CommandID == "" || !agentcontract.CanTransitionCommand(params.From, params.To) {
		return fmt.Errorf("%w: command %s %s -> %s", ErrInvalidTransition, params.CommandID, params.From, params.To)
	}
	var reason []byte
	if params.Reason != "" {
		reason, _ = json.Marshal(map[string]string{"reason": params.Reason})
	}
	tag, err := p.pool.Exec(ctx, `
		UPDATE agent_commands SET status = $3,
		    last_error = COALESCE($4::jsonb, last_error), updated_at = $5
		WHERE command_id = $1 AND status = $2`, params.CommandID, string(params.From),
		string(params.To), reason, nonZeroTime(params.UpdatedAt))
	if err != nil {
		return fmt.Errorf("reconcile command %s: %w", params.CommandID, err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("%w: command %s is not %s", ErrInvalidTransition, params.CommandID, params.From)
	}
	return nil
}

func (p *PG) AcquireOrRenewLease(ctx context.Context, params AcquireOrRenewLeaseParams) (SchedulerLease, error) {
	var result SchedulerLease
	if params.LeaseKey == "" || params.Owner == "" || params.TTL <= 0 {
		return result, fmt.Errorf("acquire lease: lease key, owner and positive TTL are required")
	}
	expected, err := uint64ToInt64("expected scheduler epoch", params.ExpectedEpoch)
	if err != nil {
		return result, err
	}
	// Read Committed: the row lock taken by SELECT ... FOR UPDATE already
	// serializes lease mutations. Serializable turned a standby poll that
	// overlapped the primary's renewal into 40001 "could not serialize access
	// due to concurrent update", which the elector logged as an error, instead
	// of the expected ErrLeaseLost once the renewed row became visible.
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return result, fmt.Errorf("begin lease transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	var owner string
	var epoch int64
	var expiresAt time.Time
	var valid bool
	err = tx.QueryRow(ctx, `
		SELECT owner, epoch, expires_at, expires_at > NOW()
		FROM scheduler_leases WHERE lease_key = $1 FOR UPDATE`, params.LeaseKey).
		Scan(&owner, &epoch, &expiresAt, &valid)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		if expected != 0 {
			return result, fmt.Errorf("%w: lease does not exist", ErrStaleSchedulerEpoch)
		}
		err = tx.QueryRow(ctx, `
			INSERT INTO scheduler_leases (lease_key, owner, epoch, expires_at, updated_at)
			VALUES ($1, $2, nextval('scheduler_epoch_seq'),
			        NOW() + $3 * INTERVAL '1 microsecond', NOW())
			RETURNING epoch, expires_at`, params.LeaseKey, params.Owner, params.TTL.Microseconds()).
			Scan(&epoch, &expiresAt)
	case err != nil:
		return result, fmt.Errorf("lock lease %s: %w", params.LeaseKey, err)
	case owner == params.Owner && expected != 0 && epoch == expected,
		valid && owner == params.Owner && expected == 0:
		// In-tenure renewal (expected != 0) extends this process's own Lease
		// generation in place, even if the row just lapsed: while the row still
		// names us no other primary could have used the gap, and rolling the
		// epoch here would fence out leader services that are still running at
		// it.
		//
		// expected == 0 is a fresh campaign (startup, or this elector failed
		// closed). Reuse a self-owned generation only while the row is still
		// valid, which recovers an acquire whose response was lost. An expired
		// row must start a new generation so in-flight work from the failed
		// tenure is fenced out.
		err = tx.QueryRow(ctx, `
			UPDATE scheduler_leases
			SET expires_at = NOW() + $4 * INTERVAL '1 microsecond', updated_at = NOW()
			WHERE lease_key = $1 AND owner = $2 AND epoch = $3
				RETURNING expires_at`, params.LeaseKey, params.Owner, epoch, params.TTL.Microseconds()).Scan(&expiresAt)
	case valid && owner == params.Owner:
		return result, fmt.Errorf("%w: lease %s is at epoch %d", ErrStaleSchedulerEpoch, params.LeaseKey, epoch)
	case valid:
		return result, fmt.Errorf("%w: lease %s is held by %s", ErrLeaseLost, params.LeaseKey, owner)
	default:
		err = tx.QueryRow(ctx, `
			UPDATE scheduler_leases
			SET owner = $2, epoch = nextval('scheduler_epoch_seq'),
			    expires_at = NOW() + $3 * INTERVAL '1 microsecond', updated_at = NOW()
			WHERE lease_key = $1 AND expires_at <= NOW()
			RETURNING epoch, expires_at`, params.LeaseKey, params.Owner, params.TTL.Microseconds()).
			Scan(&epoch, &expiresAt)
	}
	if err != nil {
		return result, fmt.Errorf("write lease %s: %w", params.LeaseKey, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return result, fmt.Errorf("commit lease transaction: %w", err)
	}
	result = SchedulerLease{LeaseKey: params.LeaseKey, Owner: params.Owner, Epoch: uint64(epoch), ExpiresAt: expiresAt}
	if err := p.faults.Hit(ctx, faultinject.ServerLeaseAfterAcquire); err != nil {
		return SchedulerLease{}, err
	}
	return result, nil
}

// ReleaseLease expires a Lease only when its fencing identity still matches.
// A stale primary can therefore never release a newer primary's Lease.
func (p *PG) ReleaseLease(ctx context.Context, params ReleaseLeaseParams) (bool, error) {
	epoch, err := uint64ToInt64("release scheduler epoch", params.Epoch)
	if err != nil {
		return false, err
	}
	if params.LeaseKey == "" || params.Owner == "" || epoch <= 0 {
		return false, fmt.Errorf("release lease: key, owner and positive epoch are required")
	}
	tag, err := p.pool.Exec(ctx, `
		UPDATE scheduler_leases SET expires_at = NOW(), updated_at = NOW()
		WHERE lease_key = $1 AND owner = $2 AND epoch = $3 AND expires_at > NOW()`,
		params.LeaseKey, params.Owner, epoch)
	if err != nil {
		return false, fmt.Errorf("release lease %s: %w", params.LeaseKey, err)
	}
	return tag.RowsAffected() == 1, nil
}

func (p *PG) UpdateConnectionCAS(ctx context.Context, params UpdateConnectionParams) (bool, error) {
	if params.WorkerID == "" || params.AgentEpoch == "" {
		return false, fmt.Errorf("update connection: worker and agent epoch are required")
	}
	state := "disconnected"
	if params.Connected {
		if params.ConnectionID == "" {
			return false, fmt.Errorf("update connection: connected state requires a connection id")
		}
		state = "connected"
	}
	capabilities, err := json.Marshal(params.Capabilities)
	if err != nil {
		return false, fmt.Errorf("encode Agent capabilities: %w", err)
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	if err := lockWorkerReconcile(ctx, tx, params.WorkerID); err != nil {
		return false, err
	}
	updatedAt := nonZeroTime(params.UpdatedAt)
	// The Worker row update also serializes with resolve-lost-manifest-cancel.
	tag, err := tx.Exec(ctx, `
		UPDATE workers
		SET connection_id = $3, agent_epoch = $4, connection_state = $5, last_seen = $6,
		    node_uid = CASE WHEN $5 = 'connected' THEN $7 ELSE node_uid END,
		    agent_version = CASE WHEN $5 = 'connected' THEN $8 ELSE agent_version END,
		    available_agent_version = CASE WHEN $5 = 'connected' THEN $16 ELSE available_agent_version END,
		    rclone_version = CASE WHEN $5 = 'connected' THEN $9 ELSE rclone_version END,
		    rclone_instance_id = CASE WHEN $5 = 'connected' THEN $10 ELSE rclone_instance_id END,
		    state_store_id = CASE WHEN $5 = 'connected' THEN $15 ELSE state_store_id END,
		    agent_protocol_version = CASE WHEN $5 = 'connected' THEN $11 ELSE agent_protocol_version END,
		    agent_capabilities = CASE WHEN $5 = 'connected' THEN $12::jsonb ELSE agent_capabilities END,
 health_state=CASE WHEN $5='connected' AND $13<>'' THEN $13 ELSE health_state END,
 health_reason=CASE WHEN $5='connected' AND $13<>'' THEN $14 ELSE health_reason END
		WHERE id = $1 AND ($2 = '' OR connection_id = $2)`, params.WorkerID, params.ExpectedConnectionID,
		params.ConnectionID, params.AgentEpoch, state, updatedAt,
		params.NodeUID, params.AgentVersion, params.RcloneVersion, params.RcloneInstanceID,
		params.ProtocolVersion, capabilities, params.HealthState, params.HealthReason, params.StateStoreID, params.AvailableAgentVersion)
	if err != nil {
		return false, fmt.Errorf("compare-and-set worker connection: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return false, nil
	}
	if params.Connected {
		// Keep assignments protected but expose unavailable executions for
		// verification even if the old session never disconnected. Only the
		// pre-unknown statuses are rewritten on purpose: a shard already
		// unknown keeps its original failure reason and ledger.
		_, err = tx.Exec(ctx, `
			WITH locked AS (
				SELECT s.id FROM independent_rcd_assignments h
				JOIN shards s ON s.id=h.shard_id AND s.attempt_id=h.attempt_id
				WHERE h.worker_id=$1 AND (h.state_store_id<>$2 OR h.node_uid<>$3
					OR COALESCE(h.observed_execute_id,h.execute_id)<>$4)
				  AND s.status IN ('assigned','dispatched','running')
				ORDER BY s.id FOR UPDATE OF s
			)
			UPDATE shards SET status='unknown', last_error='Original Agent execution is unavailable', updated_at=$5
			FROM locked WHERE shards.id=locked.id`, params.WorkerID, params.StateStoreID, params.NodeUID, params.RcloneInstanceID, updatedAt)
		if err != nil {
			return false, fmt.Errorf("mark assignments from previous Agent identities unknown: %w", err)
		}
	}
	return true, tx.Commit(ctx)
}

// Applied both before paging and when claiming a delivery. A different mode,
// node, daemon generation or fresh SQLite database cannot replay this job.
// An enabled Worker may receive a combined upgrade only after the start
// deadline, when the Agent can report its receipt but cannot launch the helper.
const matchesCommandOwner = `(agent_commands.bound_state_store_id IS NULL OR EXISTS (
	SELECT 1 FROM workers w WHERE w.id=agent_commands.worker_id AND w.connection_id=$4
	AND w.connection_state='connected' AND w.node_uid=agent_commands.bound_node_uid
	AND w.state_store_id=agent_commands.bound_state_store_id
	AND (agent_commands.bound_execute_id IS NULL OR w.rclone_instance_id=agent_commands.bound_execute_id)
	AND (agent_commands.command_type <> 'cancel_manifest_operation' OR w.agent_capabilities ? 'manifest_cancel_wait_v1')
	AND (agent_commands.command_type <> 'upgrade_agent' OR (w.agent_capabilities ? 'agent_upgrade_v1'
		AND (NOT (agent_commands.payload->'upgrade_agent' @> '{"include_rclone":true}') OR
			(w.agent_capabilities ? 'rclone_upgrade_v1' AND ((agent_commands.status<>'pending' AND agent_commands.expires_at<=now()) OR
				(w.scheduling_disabled AND w.scheduling_reason='operator_disabled'))))))
))`

const retryUntilConfirmed = `command_type='upgrade_agent'`

// A stop ACK proves the Agent committed its stop intent in SQLite. Guard
// both selection and claim, including a start selected before the stop.
const stopRecordedBeforeStart = `NOT EXISTS (
 SELECT 1 FROM independent_rcd_assignments h JOIN agent_commands stop ON stop.command_id=h.stop_command_id
 WHERE h.command_id=agent_commands.command_id AND stop.status NOT IN ('acked','executing','completed')
)`

func (p *PG) ListCommandsForDelivery(ctx context.Context, params ListCommandsForDeliveryParams) ([]AgentCommand, error) {
	if params.WorkerID == "" {
		return nil, fmt.Errorf("list commands for delivery: worker ID is required")
	}
	now := nonZeroTime(params.Now)
	limit := params.Limit
	if limit <= 0 || limit > 100 {
		limit = 100
	}
	if err := p.expireWorkerCommands(ctx, params.WorkerID, now); err != nil {
		return nil, err
	}
	rows, err := p.pool.Query(ctx, `
		SELECT command_id, worker_id, command_scope, COALESCE(attempt_id, ''),
		       COALESCE(assignment_version, 0), scheduler_epoch, command_type,
		       payload, payload_hash, retry_count, expires_at, bound_state_store_id IS NOT NULL
		FROM agent_commands
		WHERE worker_id = $1 AND status IN (`+agentcontract.NonTerminalCommandStatusSQL+`)
		  AND (retry_count < 3 OR `+retryUntilConfirmed+`) AND (next_retry_at IS NULL OR next_retry_at <= $2)
		  AND (status != 'pending' OR expires_at IS NULL OR expires_at > $2)
		AND `+matchesCommandOwner+` AND `+stopRecordedBeforeStart+`
		ORDER BY CASE WHEN command_type='cancel_manifest_operation' AND bound_state_store_id IS NOT NULL THEN 0 ELSE 1 END,
		         created_at, command_id LIMIT $3`, params.WorkerID, now, limit, params.ConnectionID)
	if err != nil {
		return nil, fmt.Errorf("list Agent commands: %w", err)
	}
	defer rows.Close()
	var commands []AgentCommand
	for rows.Next() {
		var command AgentCommand
		var assignment, epoch int64
		var deadline *time.Time
		if err := rows.Scan(
			&command.CommandID, &command.WorkerID, &command.CommandScope, &command.AttemptID,
			&assignment, &epoch, &command.CommandType, &command.Payload,
			&command.PayloadHash, &command.RetryCount, &deadline, &command.BoundToStateStore,
		); err != nil {
			return nil, fmt.Errorf("scan Agent command: %w", err)
		}
		command.AssignmentVersion = uint64(assignment)
		command.SchedulerEpoch = uint64(epoch)
		command.Deadline = deadline
		commands = append(commands, command)
	}
	return commands, rows.Err()
}

// expireWorkerCommands moves the Worker's timed-out commands to expired or
// unknown. The updates touch many command rows in scan order, while the
// reconcile transactions lock the same rows one event at a time, so they take
// the Worker reconcile lock first and run serialized with them.
func (p *PG) expireWorkerCommands(ctx context.Context, workerID string, now time.Time) error {
	// Delivery polls every Worker several times a second; taking the reconcile
	// lock on each poll stalls that Worker's event loop behind it.
	var due bool
	if err := p.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM agent_commands
		WHERE worker_id = $1 AND status IN ('pending', 'sent')
          AND NOT (status='pending' AND `+schedulerExpiresStart+`)
		  AND expires_at IS NOT NULL AND expires_at <= $2)`, workerID, now).Scan(&due); err != nil {
		return fmt.Errorf("check expired Agent commands: %w", err)
	}
	if !due {
		return nil
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin expire Agent commands: %w", err)
	}
	defer tx.Rollback(ctx)
	if err := lockWorkerReconcile(ctx, tx, workerID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE agent_commands SET status = 'expired', updated_at = $2
		WHERE worker_id = $1 AND status = 'pending' AND NOT `+schedulerExpiresStart+`
		  AND expires_at IS NOT NULL AND expires_at <= $2`, workerID, now); err != nil {
		return fmt.Errorf("expire Agent commands: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE agent_commands SET status = 'unknown', updated_at = $2
		WHERE worker_id = $1 AND status = 'sent'
		  AND expires_at IS NOT NULL AND expires_at <= $2`, workerID, now); err != nil {
		return fmt.Errorf("mark timed-out sent Agent commands unknown: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit expire Agent commands: %w", err)
	}
	return nil
}

func (p *PG) RecordCommandDelivery(ctx context.Context, params RecordCommandDeliveryParams) (bool, error) {
	if params.CommandID == "" || params.NextRetryAt.IsZero() {
		return false, fmt.Errorf("record command delivery: command ID and next retry are required")
	}
	tag, err := p.pool.Exec(ctx, `
		UPDATE agent_commands
		SET status = CASE WHEN status IN ('acked', 'executing') THEN status ELSE 'sent' END,
		    retry_count = CASE WHEN `+retryUntilConfirmed+` THEN LEAST(retry_count+1,6) ELSE retry_count+1 END,
		    next_retry_at = $2, updated_at = $3
		WHERE command_id = $1 AND status IN (`+agentcontract.NonTerminalCommandStatusSQL+`)
	  AND CASE WHEN `+retryUntilConfirmed+` THEN next_retry_at IS NULL OR next_retry_at <= $3 ELSE retry_count < 3 END
		  AND (status != 'pending' OR expires_at IS NULL OR expires_at > $3)
		  AND `+matchesCommandOwner+` AND `+stopRecordedBeforeStart,
		params.CommandID, params.NextRetryAt, nonZeroTime(params.UpdatedAt), params.ConnectionID)
	if err != nil {
		return false, fmt.Errorf("record command delivery: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

func (p *PG) ResetWorkerCommandDelivery(ctx context.Context, params ResetWorkerCommandDeliveryParams) error {
	if params.WorkerID == "" {
		return fmt.Errorf("reset command delivery: worker ID is required")
	}
	updatedAt := nonZeroTime(params.UpdatedAt)
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin reset command delivery: %w", err)
	}
	defer tx.Rollback(ctx)
	// Same reason as expireWorkerCommands: a multi-row update on the Worker's
	// commands must queue behind the reconcile transactions, not interleave.
	if err := lockWorkerReconcile(ctx, tx, params.WorkerID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE agent_commands
		SET retry_count = 0, next_retry_at = $2, updated_at = $2
		WHERE worker_id = $1 AND status IN (`+agentcontract.NonTerminalCommandStatusSQL+`)
		  AND (status != 'pending' OR expires_at IS NULL OR expires_at > $2)`, params.WorkerID, updatedAt); err != nil {
		return fmt.Errorf("reset command delivery: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit reset command delivery: %w", err)
	}
	return nil
}

func (p *PG) AcceptSnapshot(ctx context.Context, params AcceptSnapshotParams) (AcceptSnapshotResult, error) {
	var result AcceptSnapshotResult
	if params.SnapshotID == "" || params.WorkerID == "" || params.AgentEpoch == "" || !json.Valid(params.Payload) {
		return result, fmt.Errorf("accept snapshot: identity fields and valid payload are required")
	}
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return result, fmt.Errorf("begin snapshot transaction: %w", err)
	}
	defer tx.Rollback(ctx)
	// Take task locks in a stable order before the Worker lock, matching
	// dispatch and manual retry. Replayed outcomes no longer have a hold.
	var failed []string
	for _, a := range params.Attempts {
		if a.State == agentcontract.ServerAttemptFailed && len(a.Report) > 0 {
			failed = append(failed, a.AttemptID)
		}
	}
	if len(failed) != 0 {
		if _, err := tx.Exec(ctx, `SELECT id FROM tasks WHERE id IN (
			SELECT s.task_id FROM independent_rcd_assignments h JOIN shards s ON s.id=h.shard_id
			WHERE h.worker_id=$1 AND h.attempt_id=ANY($2)
		) ORDER BY id FOR SHARE`, params.WorkerID, failed); err != nil {
			return result, fmt.Errorf("lock tasks for snapshot retries: %w", err)
		}
	}
	if err := lockWorkerReconcile(ctx, tx, params.WorkerID); err != nil {
		return result, err
	}
	// Outcome-only messages replay immutable observations until acknowledged.
	// The persisted outcome deduplicates replays while the attempt exists.
	// Settled-outcome acknowledgments cover replays after task cleanup.
	if !params.OutcomesOnly {
		tag, err := tx.Exec(ctx, `INSERT INTO agent_snapshots(snapshot_id, worker_id, agent_epoch, rclone_instance_id, payload, received_at)
			VALUES ($1, $2, $3, $4, $5::jsonb, $6) ON CONFLICT(snapshot_id) DO NOTHING`, params.SnapshotID, params.WorkerID,
			params.AgentEpoch, params.RcloneInstanceID, params.Payload, nonZeroTime(params.ReceivedAt))
		if err != nil {
			return result, fmt.Errorf("persist Agent snapshot: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return result, nil
		}
	}
	// Lock attempts in a fixed order. lockWorkerReconcile already serializes
	// this Worker's snapshots and events; the order still matters against any
	// other writer of these rows, and the Agent's updated_at order moves with
	// every progress sample.
	attempts := append([]SnapshotAttempt(nil), params.Attempts...)
	sort.Slice(attempts, func(i, j int) bool { return attempts[i].AttemptID < attempts[j].AttemptID })
	released := 0
	for _, snapshot := range attempts {
		version, err := uint64ToInt64("snapshot assignment version", snapshot.AssignmentVersion)
		if err != nil {
			return result, err
		}
		epoch, err := uint64ToInt64("snapshot scheduler epoch", snapshot.SchedulerEpoch)
		if err != nil {
			return result, err
		}
		var current, shardID, taskID string
		var protected, liveUnknown bool
		var previous json.RawMessage
		var persistedVersion, persistedEpoch int64
		// Lock only shard_attempts here. A bare FOR UPDATE also locks the joined
		// shard row, including for attempts that are then ignored. The shard is
		// updated below, after the attempt, which is the attempt -> shard order
		// every writer of these two tables uses (see CreateAttemptCommand).
		err = tx.QueryRow(ctx, `
			SELECT a.status, a.assignment_version, a.scheduler_epoch, a.shard_id, s.task_id, h.attempt_id IS NOT NULL, a.rcd_outcome,
			       COALESCE(w.connection_state='connected' AND w.connection_id=$3 AND $3<>'' AND w.agent_epoch=$4
			         AND w.node_uid=h.node_uid AND w.state_store_id=h.state_store_id
			         AND w.rclone_instance_id=$5::jsonb->'rclone_execution'->>'execute_id'
			         AND h.node_uid=$5::jsonb->'rclone_execution'->>'node_uid'
			         AND h.state_store_id=$5::jsonb->'rclone_execution'->>'state_store_id'
			         AND h.attempt_id=$5::jsonb->'rclone_execution'->>'group'
			         AND COALESCE($5::jsonb->'rclone_execution'->>'job_id','0')='0'
			         AND COALESCE($5::jsonb->>'outcome_id','')='',false)
			FROM shard_attempts a JOIN shards s ON s.id = a.shard_id
			LEFT JOIN independent_rcd_assignments h ON h.attempt_id=a.attempt_id
			LEFT JOIN workers w ON w.id=h.worker_id
			WHERE a.attempt_id = $1 AND a.worker_id = $2 FOR UPDATE OF a`,
			snapshot.AttemptID, params.WorkerID, params.ConnectionID, params.AgentEpoch, nullableJSON(snapshot.Report)).
			Scan(&current, &persistedVersion, &persistedEpoch, &shardID, &taskID, &protected, &previous, &liveUnknown)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && !protected && len(previous) == 0 && len(snapshot.Report) > 0) {
			if params.OutcomesOnly {
				outcome, err := acknowledgeSettledOutcome(ctx, tx, params.WorkerID, snapshot, version, epoch)
				if err != nil {
					return result, err
				}
				if outcome != "" {
					result.ConfirmedOutcomes = append(result.ConfirmedOutcomes, outcome)
					continue
				}
			}
			result.Ignored++
			continue
		}
		if err != nil {
			return result, fmt.Errorf("lock snapshot attempt %s: %w", snapshot.AttemptID, err)
		}
		from := agentcontract.ServerAttemptState(current)
		// A reconnect snapshot can refresh an unknown observation made offline.
		// Keep the original execution identity and the capacity reservation.
		refreshUnknown := protected && !params.OutcomesOnly && snapshot.State == agentcontract.ServerAttemptUnknown && liveUnknown && len(previous) == 0
		if (protected || len(snapshot.Report) > 0) && !refreshUnknown {
			if persistedVersion != version || persistedEpoch != epoch {
				result.Ignored++
				continue
			}
			if len(previous) > 0 {
				var prior, incoming outcomeIdentity
				if err := json.Unmarshal(previous, &prior); err != nil {
					return result, err
				}
				if len(snapshot.Report) > 0 && json.Unmarshal(snapshot.Report, &incoming) == nil && prior.OutcomeID == incoming.OutcomeID && prior.OutcomeID != "" && prior.Execution == incoming.Execution && prior.NotSubmitted == incoming.NotSubmitted && prior.State == incoming.State && prior.ResultID == incoming.ResultID && bytes.Equal(prior.SizeOutput, incoming.SizeOutput) {
					result.ConfirmedOutcomes = append(result.ConfirmedOutcomes, prior.OutcomeID)
				} else {
					result.Ignored++
				}
				continue
			}
			if !protected || !isTerminalServerAttempt(snapshot.State) || len(snapshot.Report) == 0 || !agentcontract.CanReconcileServerAttempt(from, snapshot.State) {
				result.Ignored++
				continue
			}
			confirmed, applied, err := applyIndependentReport(ctx, tx, params.WorkerID, snapshot)
			if err != nil {
				return result, err
			}
			if confirmed != "" {
				result.ConfirmedOutcomes = append(result.ConfirmedOutcomes, confirmed)
			}
			if !applied {
				result.Ignored++
				continue
			}
		}
		if persistedVersion != version || persistedEpoch != epoch || isTerminalServerAttempt(from) ||
			!agentcontract.CanReconcileServerAttempt(from, snapshot.State) {
			result.Ignored++
			continue
		}
		terminal := isTerminalServerAttempt(snapshot.State)
		if _, err := tx.Exec(ctx, `
			UPDATE shard_attempts
			SET status = $2, agent_epoch = $3,
			    rclone_instance_id = CASE WHEN $9 THEN rclone_instance_id ELSE COALESCE(rcd_outcome->'rclone_execution'->>'execute_id', $4) END,
			    stage = CASE WHEN $9 THEN COALESCE(NULLIF($5::jsonb->>'stage',''), stage) ELSE stage END,
			    error_detail = COALESCE($5::jsonb, error_detail),
			    final_metrics = COALESCE($6::jsonb, final_metrics),
			    started_at = CASE WHEN $2 IN ('starting', 'running') THEN COALESCE(started_at, $7) ELSE started_at END,
			    finished_at = CASE WHEN $8 THEN COALESCE(finished_at, $7) ELSE finished_at END,
			    updated_at = $7
			WHERE attempt_id = $1`, snapshot.AttemptID, string(snapshot.State), params.AgentEpoch,
			params.RcloneInstanceID, nullableJSON(snapshot.LastError), nullableJSON(snapshot.Progress),
			nonZeroTime(params.ReceivedAt), terminal, refreshUnknown); err != nil {
			return result, fmt.Errorf("reconcile snapshot attempt %s: %w", snapshot.AttemptID, err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE shards SET status = $2, agent_epoch = $7, updated_at = $3,
			    finished_at = CASE WHEN $4 THEN COALESCE(finished_at, $3) ELSE finished_at END,
			    last_error = CASE WHEN $2 IN ('failed', 'unknown', 'interrupted')
			                      THEN COALESCE($5::jsonb->>'user_message', last_error)
			                      WHEN $2 IN ('succeeded', 'canceled') THEN '' ELSE last_error END,
			    last_error_detail = CASE WHEN $2 IN ('failed', 'unknown', 'interrupted')
			                             THEN $5::jsonb WHEN $2 IN ('succeeded', 'canceled') THEN NULL
			                             ELSE last_error_detail END,
			    bytes_done = COALESCE(($6::jsonb->>'completed_bytes')::bigint, bytes_done),
			    files_done = COALESCE(($6::jsonb->>'completed_files')::bigint, files_done),
			    total_files = CASE WHEN (SELECT filter_type FROM tasks WHERE id=shards.task_id)='file_list'
			                        AND manifest_path<>'' AND total_files>0
			                       THEN total_files
			                       ELSE GREATEST(total_files, COALESCE(($6::jsonb->>'total_files')::bigint, 0)) END,
			    total_bytes = COALESCE(($6::jsonb->>'total_bytes')::bigint, total_bytes),
			    avg_speed = COALESCE(($6::jsonb->>'bytes_per_second')::float8, avg_speed)
			WHERE shards.attempt_id = $1`,
			snapshot.AttemptID, string(shardStateForAttempt(snapshot.State)),
			nonZeroTime(params.ReceivedAt), terminal, nullableJSON(snapshot.LastError), nullableJSON(snapshot.Progress), params.AgentEpoch); err != nil {
			return result, fmt.Errorf("reconcile snapshot shard for %s: %w", snapshot.AttemptID, err)
		}
		retryDecided := protected && snapshot.State == agentcontract.ServerAttemptFailed
		if retryDecided {
			if err := p.decideShardRetry(ctx, tx, taskID, shardID, snapshot.AttemptID); err != nil {
				return result, fmt.Errorf("decide retry for attempt %s: %w", snapshot.AttemptID, err)
			}
		}
		if terminal && !isTerminalServerAttempt(from) {
			released++
		}
		result.Advanced++
		result.Attempts = append(result.Attempts, AcceptDurableEventResult{
			AttemptID: snapshot.AttemptID, ShardID: shardID, TaskID: taskID,
			WorkerID: params.WorkerID, AttemptState: snapshot.State, RetryDecided: retryDecided,
		})
	}
	// Touch the workers row only after every attempt and shard lock. Writing it
	// earlier (the config versions, or a per-attempt capacity release inside the
	// loop) held the workers row while later attempts were locked, which
	// inverts the attempt -> shard -> workers order of a durable event for one
	// of those attempts.
	configTag, err := tx.Exec(ctx, `
		UPDATE workers SET effective_config_version = $2, pending_config_version = $3
		WHERE id = $1 AND NOT $4 AND (effective_config_version IS DISTINCT FROM $2 OR pending_config_version IS DISTINCT FROM $3)`,
		params.WorkerID, params.EffectiveConfigVersion, params.PendingConfigVersion, params.OutcomesOnly)
	if err != nil {
		return result, fmt.Errorf("record snapshot config state: %w", err)
	}
	if configTag.RowsAffected() > 0 {
		result.WorkerChanged = true
	}
	if released > 0 {
		tag, err := tx.Exec(ctx, `UPDATE workers SET active_shards = GREATEST(0, active_shards - $2) WHERE id = $1`,
			params.WorkerID, released)
		if err != nil {
			return result, fmt.Errorf("release worker %s capacity: %w", params.WorkerID, err)
		}
		if tag.RowsAffected() > 0 {
			result.WorkerChanged = true
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return result, fmt.Errorf("commit Agent snapshot: %w", err)
	}
	return result, nil
}

// workerReconcileLockClass namespaces the advisory locks taken by
// lockWorkerReconcile, so they cannot collide with any other advisory lock key.
const workerReconcileLockClass = 0x64666c77 // "dflw"

// lockWorkerReconcile serializes AcceptSnapshot and AcceptDurableEvent for one
// Worker. Take it before locking the Worker, command, attempt or shard rows.
//
// Both lock several attempts in one transaction, and their orders cannot be
// made to agree: a snapshot sorts by attempt_id, while durable events must be
// applied in sequence order, which can visit the same attempts the other way
// round. Event transactions already serialize on worker_event_cursors, but a
// snapshot does not touch it, and on a reconnect the old stream's transaction
// keeps running while the new stream applies its snapshot. Without this lock
// the two deadlock (40P01) on the attempt rows.
func lockWorkerReconcile(ctx context.Context, tx pgx.Tx, workerID string) error {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, hashtext($2))`,
		int32(workerReconcileLockClass), workerID); err != nil {
		return fmt.Errorf("lock worker %s reconcile: %w", workerID, err)
	}
	return nil
}

func nullableJSON(value json.RawMessage) any {
	if len(value) == 0 {
		return nil
	}
	return value
}

func isTerminalServerAttempt(state agentcontract.ServerAttemptState) bool {
	return state == agentcontract.ServerAttemptSucceeded || state == agentcontract.ServerAttemptFailed ||
		state == agentcontract.ServerAttemptCanceled || state == agentcontract.ServerAttemptInterrupted
}

// attemptReachedAgent reports whether the attempt state proves the Agent has
// the start command. starting/running/stopping/unknown are only written by
// Agent events and snapshots, never inferred by the Server.
//
// cancel_requested is ambiguous: CreateAttemptCommand can move an assigned
// attempt to cancel_requested for a command that was never delivered, but it
// can also move a running attempt. started_at is written when the Agent reaches
// starting/running, so it distinguishes the two.
func attemptReachedAgent(state agentcontract.ServerAttemptState, started bool) bool {
	switch state {
	case agentcontract.ServerAttemptStarting, agentcontract.ServerAttemptRunning,
		agentcontract.ServerAttemptStopping, agentcontract.ServerAttemptUnknown:
		return true
	case agentcontract.ServerAttemptCancelRequested:
		return started
	default:
		return false
	}
}

// isStaleAttemptTransition is intentionally an allowlist. A generic graph
// reachability test is unsafe: stopping -> running is a legitimate
// cancellation-failed path and must not be swallowed as an old event.
func isStaleAttemptTransition(from, to agentcontract.ServerAttemptState) bool {
	switch from {
	case agentcontract.ServerAttemptStarting:
		return to == agentcontract.ServerAttemptAssigned
	case agentcontract.ServerAttemptRunning:
		return to == agentcontract.ServerAttemptAssigned ||
			to == agentcontract.ServerAttemptStarting ||
			to == agentcontract.ServerAttemptStopping
	case agentcontract.ServerAttemptCancelRequested:
		return to == agentcontract.ServerAttemptAssigned || to == agentcontract.ServerAttemptStarting
	case agentcontract.ServerAttemptStopping:
		return to == agentcontract.ServerAttemptAssigned ||
			to == agentcontract.ServerAttemptStarting ||
			to == agentcontract.ServerAttemptCancelRequested
	default:
		return false
	}
}

// A durable event can be the first surviving observation after an earlier
// event was permanently lost. This is a forward observation, not a stale
// rollback, so accept the stronger state and keep the cursor moving.
func isDurableObservationTransition(from, to agentcontract.ServerAttemptState) bool {
	return from == agentcontract.ServerAttemptAssigned && to == agentcontract.ServerAttemptRunning
}

func isStaleCommandTransition(from, to agentcontract.CommandState) bool {
	return from == agentcontract.CommandExecuting && to == agentcontract.CommandAcked
}

func requireLease(ctx context.Context, tx pgx.Tx, leaseKey, owner string, epoch int64) error {
	var currentOwner string
	var currentEpoch int64
	var valid bool
	err := tx.QueryRow(ctx, `
		SELECT owner, epoch, expires_at > NOW()
		FROM scheduler_leases WHERE lease_key = $1 FOR UPDATE`, leaseKey).
		Scan(&currentOwner, &currentEpoch, &valid)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: %s", ErrLeaseLost, leaseKey)
	}
	if err != nil {
		return fmt.Errorf("check lease %s: %w", leaseKey, err)
	}
	if !valid || currentOwner != owner {
		return fmt.Errorf("%w: %s", ErrLeaseLost, leaseKey)
	}
	if currentEpoch != epoch {
		return fmt.Errorf("%w: lease %s is at epoch %d", ErrStaleSchedulerEpoch, leaseKey, currentEpoch)
	}
	return nil
}

func attemptStateForEvent(eventType string, payload []byte) (agentcontract.ServerAttemptState, bool) {
	switch eventType {
	case "job_received":
		return agentcontract.ServerAttemptAssigned, true
	case "job_starting":
		return agentcontract.ServerAttemptStarting, true
	case "job_started", "job_running":
		return agentcontract.ServerAttemptRunning, true
	case "job_stopping":
		return agentcontract.ServerAttemptStopping, true
	case "job_unknown":
		return agentcontract.ServerAttemptUnknown, true
	case "job_succeeded":
		return agentcontract.ServerAttemptSucceeded, true
	case "job_failed":
		return agentcontract.ServerAttemptFailed, true
	case "job_canceled":
		return agentcontract.ServerAttemptCanceled, true
	case "job_interrupted":
		return agentcontract.ServerAttemptInterrupted, true
	case "cancel_failed":
		var event struct {
			State string `json:"state"`
		}
		if json.Unmarshal(payload, &event) == nil && event.State == "JOB_STATE_RUNNING" {
			return agentcontract.ServerAttemptRunning, true
		}
		return agentcontract.ServerAttemptUnknown, true
	default:
		return "", false
	}
}

func commandStateForEvent(eventType string, payload []byte) (agentcontract.CommandState, bool) {
	switch eventType {
	case "command_acked":
		return agentcontract.CommandAcked, true
	case "command_executing":
		return agentcontract.CommandExecuting, true
	case "command_completed":
		return agentcontract.CommandCompleted, true
	case "command_failed":
		return agentcontract.CommandFailed, true
	case "command_result":
		var result struct {
			Success bool `json:"success"`
		}
		if json.Unmarshal(payload, &result) == nil && result.Success {
			return agentcontract.CommandCompleted, true
		}
		return agentcontract.CommandFailed, true
	default:
		return "", false
	}
}

func shardStateForAttempt(state agentcontract.ServerAttemptState) agentcontract.ShardState {
	switch state {
	case agentcontract.ServerAttemptAssigned, agentcontract.ServerAttemptStarting:
		return agentcontract.ShardAssigned
	case agentcontract.ServerAttemptRunning, agentcontract.ServerAttemptCancelRequested, agentcontract.ServerAttemptStopping:
		return agentcontract.ShardRunning
	case agentcontract.ServerAttemptUnknown:
		return agentcontract.ShardUnknown
	case agentcontract.ServerAttemptSucceeded:
		return agentcontract.ShardSucceeded
	case agentcontract.ServerAttemptFailed:
		return agentcontract.ShardFailed
	case agentcontract.ServerAttemptCanceled:
		return agentcontract.ShardCanceled
	case agentcontract.ServerAttemptInterrupted:
		return agentcontract.ShardInterrupted
	default:
		return agentcontract.ShardUnknown
	}
}

func uint64ToInt64(name string, value uint64) (int64, error) {
	if value > math.MaxInt64 {
		return 0, fmt.Errorf("%s exceeds PostgreSQL BIGINT", name)
	}
	return int64(value), nil
}

func nonZeroTime(value time.Time) time.Time {
	if value.IsZero() {
		return time.Now().UTC()
	}
	return value
}
