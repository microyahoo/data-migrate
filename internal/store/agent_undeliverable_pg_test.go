package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/microyahoo/dataflux/internal/agentcontract"
)

// undeliverableFixture names one seeded worker/task/shard/attempt/command.
//
// Every id is unique per call and rows are removed with DELETE, never
// TRUNCATE. The observation projector emits no event on TRUNCATE and assigns a
// new instance on every insert, so re-inserting a task id leaves an event in
// waiting_task_instance forever and every later drainObservations in the
// package times out. See snapshot_lock_pg_integration_test.go.
type undeliverableFixture struct {
	workerID  string
	taskID    string
	shardID   string
	attemptID string
	commandID string
}

// A command the Server can never send must not leave its attempt and shard in
// "assigned": that keeps the Worker slot occupied and the task never reaches a
// terminal state. The command failure, attempt/shard failure and capacity
// release belong in one transaction.
func TestPostgresFailUndeliverableCommandFailsAttemptAndShard(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedUndeliverableAttempt(t, pg, "assigned", "assigned", 1, 7)
	params := undeliverableParams(f)
	result, err := pg.FailUndeliverableCommand(ctx, params)
	if err != nil {
		t.Fatalf("fail undeliverable command: %v", err)
	}
	if result.CommandState != agentcontract.CommandFailed || !result.AttemptTerminated {
		t.Fatalf("result = %+v, want failed command and attempt", result)
	}
	if result.AttemptID != f.attemptID || result.ShardID != f.shardID ||
		result.TaskID != f.taskID || result.WorkerID != f.workerID ||
		result.AttemptState != agentcontract.ServerAttemptFailed {
		t.Fatalf("result identity = %+v", result)
	}

	var commandState, commandError, attemptState, shardState, shardError string
	var activeShards int
	if err := pg.pool.QueryRow(ctx, `
		SELECT c.status, COALESCE(c.last_error::text, ''), a.status, s.status, s.last_error,
		       (SELECT active_shards FROM workers WHERE id = $2)
		FROM agent_commands c
		JOIN shard_attempts a ON a.attempt_id = c.attempt_id
		JOIN shards s ON s.id = a.shard_id
		WHERE c.command_id = $1`, f.commandID, f.workerID).
		Scan(&commandState, &commandError, &attemptState, &shardState, &shardError, &activeShards); err != nil {
		t.Fatal(err)
	}
	if commandState != "failed" || attemptState != "failed" || shardState != "failed" {
		t.Fatalf("states command=%s attempt=%s shard=%s, want all failed", commandState, attemptState, shardState)
	}
	if !strings.Contains(commandError, "too large") || shardError != "too large" {
		t.Fatalf("error command=%q shard=%q, want the failure reason", commandError, shardError)
	}
	if activeShards != 0 {
		t.Fatalf("worker active_shards = %d, want 0 after the failed attempt released capacity", activeShards)
	}

	// A replay (two dispatch rounds can observe the same row) must not fail the
	// attempt again or release capacity twice.
	replay, err := pg.FailUndeliverableCommand(ctx, params)
	if err != nil {
		t.Fatalf("replay fail undeliverable command: %v", err)
	}
	if replay.CommandState != agentcontract.CommandFailed || replay.AttemptTerminated {
		t.Fatalf("replay result = %+v, want an idempotent no-op", replay)
	}
	if err := pg.pool.QueryRow(ctx, `
		SELECT active_shards FROM workers WHERE id = $1`, f.workerID).Scan(&activeShards); err != nil {
		t.Fatal(err)
	}
	if activeShards != 0 {
		t.Fatalf("worker active_shards after replay = %d, want 0", activeShards)
	}
}

// A command the Agent already acknowledged is not undeliverable: the Agent may
// be executing it, and failing the attempt here would race its result events.
func TestPostgresFailUndeliverableLeavesAcknowledgedCommandAlone(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedUndeliverableAttempt(t, pg, "running", "running", 1, 7)
	if _, err := pg.pool.Exec(ctx, `
		UPDATE agent_commands SET status = 'acked' WHERE command_id = $1`, f.commandID); err != nil {
		t.Fatalf("mark command acknowledged: %v", err)
	}

	result, err := pg.FailUndeliverableCommand(ctx, undeliverableParams(f))
	if err != nil {
		t.Fatalf("fail undeliverable command: %v", err)
	}
	if result.CommandState != agentcontract.CommandAcked || result.AttemptTerminated {
		t.Fatalf("result = %+v, want the acknowledged command left untouched", result)
	}
	var commandState, attemptState, shardState string
	var activeShards int
	if err := pg.pool.QueryRow(ctx, `
		SELECT c.status, a.status, s.status,
		       (SELECT active_shards FROM workers WHERE id = $2)
		FROM agent_commands c
		JOIN shard_attempts a ON a.attempt_id = c.attempt_id
		JOIN shards s ON s.id = a.shard_id
		WHERE c.command_id = $1`, f.commandID, f.workerID).
		Scan(&commandState, &attemptState, &shardState, &activeShards); err != nil {
		t.Fatal(err)
	}
	if commandState != "acked" || attemptState != "running" || shardState != "running" || activeShards != 1 {
		t.Fatalf("states command=%s attempt=%s shard=%s active=%d, want no change",
			commandState, attemptState, shardState, activeShards)
	}
}

// A sent command whose attempt is already starting/running/stopping proves the
// Agent received it (the ACK may simply be lost). Close the command so delivery
// stops, but leave the running attempt, shard and capacity alone.
func TestPostgresFailUndeliverableLeavesRunningAttemptAlone(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedUndeliverableAttempt(t, pg, "running", "running", 1, 7)

	result, err := pg.FailUndeliverableCommand(ctx, undeliverableParams(f))
	if err != nil {
		t.Fatalf("fail undeliverable command: %v", err)
	}
	if result.CommandState != agentcontract.CommandFailed || result.AttemptTerminated ||
		result.AttemptState != agentcontract.ServerAttemptRunning {
		t.Fatalf("result = %+v, want only the command closed", result)
	}
	var commandState, attemptState, shardState string
	var activeShards int
	if err := pg.pool.QueryRow(ctx, `
		SELECT c.status, a.status, s.status,
		       (SELECT active_shards FROM workers WHERE id = $2)
		FROM agent_commands c
		JOIN shard_attempts a ON a.attempt_id = c.attempt_id
		JOIN shards s ON s.id = a.shard_id
		WHERE c.command_id = $1`, f.commandID, f.workerID).
		Scan(&commandState, &attemptState, &shardState, &activeShards); err != nil {
		t.Fatal(err)
	}
	if commandState != "failed" || attemptState != "running" || shardState != "running" || activeShards != 1 {
		t.Fatalf("states command=%s attempt=%s shard=%s active=%d, want a running attempt untouched",
			commandState, attemptState, shardState, activeShards)
	}
}

// A command left over from an older assignment must close without failing the
// attempt that replaced it.
func TestPostgresFailUndeliverableCommandFencing(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedUndeliverableAttempt(t, pg, "assigned", "assigned", 2, 7)

	result, err := pg.FailUndeliverableCommand(ctx, undeliverableParams(f))
	if err != nil {
		t.Fatalf("fail undeliverable command: %v", err)
	}
	if result.CommandState != agentcontract.CommandFailed || result.AttemptTerminated {
		t.Fatalf("result = %+v, want only the command closed", result)
	}
	var commandState, attemptState, shardState string
	var attemptVersion int64
	var activeShards int
	if err := pg.pool.QueryRow(ctx, `
		SELECT c.status, a.status, a.assignment_version, s.status,
		       (SELECT active_shards FROM workers WHERE id = $2)
		FROM agent_commands c
		JOIN shard_attempts a ON a.attempt_id = c.attempt_id
		JOIN shards s ON s.id = a.shard_id
		WHERE c.command_id = $1`, f.commandID, f.workerID).
		Scan(&commandState, &attemptState, &attemptVersion, &shardState, &activeShards); err != nil {
		t.Fatal(err)
	}
	if commandState != "failed" || attemptState != "assigned" || attemptVersion != 2 ||
		shardState != "assigned" || activeShards != 1 {
		t.Fatalf("states command=%s attempt=%s version=%d shard=%s active=%d, want the newer assignment untouched",
			commandState, attemptState, attemptVersion, shardState, activeShards)
	}
}

// Commands outside an attempt (Execute's worker/config scope) still need to
// close so their waiter sees a terminal outcome.
func TestPostgresFailUndeliverableCommandWithoutAttempt(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedUndeliverableCommand(t, pg)

	result, err := pg.FailUndeliverableCommand(ctx, FailUndeliverableCommandParams{
		CommandID: f.commandID, WorkerID: f.workerID,
		UserMessage: "too large", UpdatedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("fail undeliverable command: %v", err)
	}
	if result.CommandState != agentcontract.CommandFailed || result.AttemptTerminated {
		t.Fatalf("result = %+v, want the command closed without an attempt", result)
	}
	var status string
	if err := pg.pool.QueryRow(ctx, `
		SELECT status FROM agent_commands WHERE command_id = $1`, f.commandID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "failed" {
		t.Fatalf("command status = %q, want failed", status)
	}
}

// An unknown attempt was reported by the Agent (job_unknown, cancel_failed or
// a snapshot), so the Agent has the command. Only close the command.
func TestPostgresFailUndeliverableLeavesUnknownAttemptAlone(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedUndeliverableAttempt(t, pg, "unknown", "unknown", 1, 7)

	result, err := pg.FailUndeliverableCommand(ctx, undeliverableParams(f))
	if err != nil {
		t.Fatalf("fail undeliverable command: %v", err)
	}
	if result.CommandState != agentcontract.CommandFailed || result.AttemptTerminated ||
		result.AttemptState != agentcontract.ServerAttemptUnknown {
		t.Fatalf("result = %+v, want only the command closed", result)
	}
	var commandState, attemptState, shardState string
	var activeShards int
	if err := pg.pool.QueryRow(ctx, `
		SELECT c.status, a.status, s.status,
		       (SELECT active_shards FROM workers WHERE id = $2)
		FROM agent_commands c
		JOIN shard_attempts a ON a.attempt_id = c.attempt_id
		JOIN shards s ON s.id = a.shard_id
		WHERE c.command_id = $1`, f.commandID, f.workerID).
		Scan(&commandState, &attemptState, &shardState, &activeShards); err != nil {
		t.Fatal(err)
	}
	if commandState != "failed" || attemptState != "unknown" || shardState != "unknown" || activeShards != 1 {
		t.Fatalf("states command=%s attempt=%s shard=%s active=%d, want an unknown attempt untouched",
			commandState, attemptState, shardState, activeShards)
	}
}

// cancel_requested without started_at comes from an assigned attempt: a stop
// was queued before the start command ever reached the Agent. The truthful
// terminal state is canceled, which also lets a canceling task finalize as
// canceled instead of failed.
func TestPostgresFailUndeliverableCancelsUnstartedCancelRequested(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedUndeliverableAttempt(t, pg, "cancel_requested", "assigned", 1, 7)

	result, err := pg.FailUndeliverableCommand(ctx, undeliverableParams(f))
	if err != nil {
		t.Fatalf("fail undeliverable command: %v", err)
	}
	if result.CommandState != agentcontract.CommandFailed || !result.AttemptTerminated ||
		result.AttemptState != agentcontract.ServerAttemptCanceled {
		t.Fatalf("result = %+v, want a canceled attempt", result)
	}
	var commandState, attemptState, shardState, shardError string
	var activeShards int
	if err := pg.pool.QueryRow(ctx, `
		SELECT c.status, a.status, s.status, s.last_error,
		       (SELECT active_shards FROM workers WHERE id = $2)
		FROM agent_commands c
		JOIN shard_attempts a ON a.attempt_id = c.attempt_id
		JOIN shards s ON s.id = a.shard_id
		WHERE c.command_id = $1`, f.commandID, f.workerID).
		Scan(&commandState, &attemptState, &shardState, &shardError, &activeShards); err != nil {
		t.Fatal(err)
	}
	if commandState != "failed" || attemptState != "canceled" || shardState != "canceled" ||
		shardError != "" || activeShards != 0 {
		t.Fatalf("states command=%s attempt=%s shard=%s error=%q active=%d, want a canceled attempt",
			commandState, attemptState, shardState, shardError, activeShards)
	}
}

// cancel_requested with started_at means the Agent already reached
// starting/running; the stop command owns the outcome.
func TestPostgresFailUndeliverableLeavesStartedCancelRequestedAlone(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedUndeliverableAttempt(t, pg, "cancel_requested", "running", 1, 7)
	if _, err := pg.pool.Exec(ctx, `
		UPDATE shard_attempts SET started_at = NOW() WHERE attempt_id = $1`, f.attemptID); err != nil {
		t.Fatalf("mark attempt started: %v", err)
	}

	result, err := pg.FailUndeliverableCommand(ctx, undeliverableParams(f))
	if err != nil {
		t.Fatalf("fail undeliverable command: %v", err)
	}
	if result.CommandState != agentcontract.CommandFailed || result.AttemptTerminated ||
		result.AttemptState != agentcontract.ServerAttemptCancelRequested {
		t.Fatalf("result = %+v, want only the command closed", result)
	}
	var attemptState, shardState string
	var activeShards int
	if err := pg.pool.QueryRow(ctx, `
		SELECT a.status, s.status,
		       (SELECT active_shards FROM workers WHERE id = $2)
		FROM shard_attempts a JOIN shards s ON s.id = a.shard_id
		WHERE a.attempt_id = $1`, f.attemptID, f.workerID).
		Scan(&attemptState, &shardState, &activeShards); err != nil {
		t.Fatal(err)
	}
	if attemptState != "cancel_requested" || shardState != "running" || activeShards != 1 {
		t.Fatalf("states attempt=%s shard=%s active=%d, want the started attempt untouched",
			attemptState, shardState, activeShards)
	}
}

func seedUndeliverableAttempt(t *testing.T, pg *PG, attemptStatus, shardStatus string, version, epoch int64) undeliverableFixture {
	t.Helper()
	suffix := uuid.NewString()
	f := undeliverableFixture{
		workerID:  "worker-undeliverable-" + suffix,
		taskID:    "task-undeliverable-" + suffix,
		shardID:   "shard-undeliverable-" + suffix,
		attemptID: "attempt-undeliverable-" + suffix,
		commandID: "command-undeliverable-" + suffix,
	}
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO workers (id, rc_addr, last_seen, connection_state, scheduling_state, health_state, active_shards)
		VALUES ($1, '', NOW(), 'connected', 'enabled', 'healthy', 1)`, f.workerID); err != nil {
		t.Fatalf("seed undeliverable worker: %v", err)
	}
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO tasks (id, name, source_fs, destination_fs, status, created_at, updated_at)
		VALUES ($1, $1, 'a:', 'b:', 'running', NOW(), NOW())`, f.taskID); err != nil {
		t.Fatalf("seed undeliverable task: %v", err)
	}
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO shards (id, task_id, status, worker_id, attempt_id, assignment_version, scheduler_epoch, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, NOW())`,
		f.shardID, f.taskID, shardStatus, f.workerID, f.attemptID, version, epoch); err != nil {
		t.Fatalf("seed undeliverable shard: %v", err)
	}
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO shard_attempts (attempt_id, shard_id, attempt_number, worker_id, assignment_version,
		                            scheduler_epoch, status, updated_at)
		VALUES ($1, $2, 1, $3, $4, $5, $6, NOW())`,
		f.attemptID, f.shardID, f.workerID, version, epoch, attemptStatus); err != nil {
		t.Fatalf("seed undeliverable attempt: %v", err)
	}
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO agent_commands (command_id, worker_id, command_scope, resource_type, attempt_id,
		                            assignment_version, scheduler_epoch, command_type, payload, payload_hash, status, updated_at)
		VALUES ($1, $2, 'attempt', 'attempt', $3, 1, 7, 'start_copy', '{}', decode('01','hex'), 'sent', NOW())`,
		f.commandID, f.workerID, f.attemptID); err != nil {
		t.Fatalf("seed undeliverable command: %v", err)
	}
	t.Cleanup(func() { cleanupUndeliverable(pg, f) })
	return f
}

func seedUndeliverableCommand(t *testing.T, pg *PG) undeliverableFixture {
	t.Helper()
	suffix := uuid.NewString()
	f := undeliverableFixture{
		workerID:  "worker-undeliverable-" + suffix,
		commandID: "command-undeliverable-" + suffix,
	}
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO workers (id, rc_addr, last_seen, connection_state, scheduling_state, health_state, active_shards)
		VALUES ($1, '', NOW(), 'connected', 'enabled', 'healthy', 0)`, f.workerID); err != nil {
		t.Fatalf("seed non-attempt worker: %v", err)
	}
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO agent_commands (command_id, worker_id, command_scope, resource_type,
		                            scheduler_epoch, command_type, payload, payload_hash, status, updated_at)
		VALUES ($1, $2, 'worker', 'worker', 1, 'ping', '{}', decode('01','hex'), 'sent', NOW())`,
		f.commandID, f.workerID); err != nil {
		t.Fatalf("seed non-attempt command: %v", err)
	}
	t.Cleanup(func() { cleanupUndeliverable(pg, f) })
	return f
}

// cleanupUndeliverable removes the fixture rows without TRUNCATE and forces any
// pending observation events for them to be retried, so a later drain can
// finish instead of waiting on a deleted task instance.
func cleanupUndeliverable(pg *PG, f undeliverableFixture) {
	ctx := context.Background()
	if f.taskID != "" {
		_ = pg.DeleteShardsByTask(f.taskID)
		_ = pg.DeleteTask(f.taskID)
	}
	_, _ = pg.pool.Exec(ctx, `DELETE FROM agent_commands WHERE command_id = $1`, f.commandID)
	_, _ = pg.pool.Exec(ctx, `DELETE FROM workers WHERE id = $1`, f.workerID)
	_, _ = pg.pool.Exec(ctx, `
		UPDATE observation_events SET retry_at = '-infinity'
		WHERE COALESCE(new_value, old_value)->>'id' IN ($1, $2)
		   OR COALESCE(new_value, old_value)->>'task_id' = $1`, f.taskID, f.workerID)
}

func undeliverableParams(f undeliverableFixture) FailUndeliverableCommandParams {
	return FailUndeliverableCommandParams{
		CommandID:   f.commandID,
		WorkerID:    f.workerID,
		ErrorDetail: json.RawMessage(`{"user_message":"too large","technical_message":"command payload exceeds the envelope limit"}`),
		UserMessage: "too large",
		UpdatedAt:   time.Now().UTC(),
	}
}
