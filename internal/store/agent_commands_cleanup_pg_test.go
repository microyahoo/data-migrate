package store

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/microyahoo/dataflux/internal/model"
)

// TestPostgresCleanupTerminalAgentCommandsHonoursRetentionAndReferences pins the
// terminal agent_commands retention in the observation cleanup: old terminal
// rows without dependents are deleted, while recent rows, non-terminal rows,
// and rows still referenced by events, results or assignments stay.
func TestPostgresCleanupTerminalAgentCommandsHonoursRetentionAndReferences(t *testing.T) {
	pg, lease, identity := observationEventFixture(t)
	ctx := context.Background()
	workerID := "worker-agent-commands-" + uuid.NewString()
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO workers (id, rc_addr, last_seen, connection_state, scheduling_state, health_state)
		VALUES ($1, '', NOW(), 'connected', 'enabled', 'healthy')`, workerID); err != nil {
		t.Fatal(err)
	}
	if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, Status: model.TaskStatusRunning, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM worker_upgrade_batch_items WHERE worker_id=$1`, workerID)
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM independent_rcd_assignments WHERE worker_id=$1`, workerID)
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM result_sessions WHERE worker_id=$1`, workerID)
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM shard_events WHERE worker_id=$1`, workerID)
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM agent_commands WHERE worker_id=$1`, workerID)
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM shard_attempts WHERE worker_id=$1`, workerID)
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM shards WHERE task_id=$1`, identity)
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM tasks WHERE id=$1`, identity)
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM workers WHERE id=$1`, workerID)
	})

	suffix := uuid.NewString()
	insertCommand := func(name, status string, age time.Duration) string {
		t.Helper()
		id := "command-" + name + "-" + suffix
		if _, err := pg.pool.Exec(ctx, `
			INSERT INTO agent_commands (command_id, worker_id, command_scope, resource_type,
			                            scheduler_epoch, command_type, payload, payload_hash, status, created_at, updated_at)
			VALUES ($1, $2, 'worker', 'worker', 1, 'query_local_mounts', '{}', decode('01','hex'), $3, NOW()-$4::interval, NOW()-$4::interval)`,
			id, workerID, status, age); err != nil {
			t.Fatalf("insert command %s: %v", name, err)
		}
		return id
	}
	oldTerminal := insertCommand("old-completed", "completed", 15*24*time.Hour)
	oldExpired := insertCommand("old-expired", "expired", 15*24*time.Hour)
	recentTerminal := insertCommand("recent", "completed", 24*time.Hour)
	oldPending := insertCommand("old-pending", "pending", 15*24*time.Hour)
	withEvent := insertCommand("with-event", "completed", 15*24*time.Hour)
	oldEvent := insertCommand("old-event", "failed", 15*24*time.Hour)
	withResult := insertCommand("with-result", "completed", 15*24*time.Hour)
	withAssignment := insertCommand("with-assignment", "completed", 15*24*time.Hour)
	asStopCommand := insertCommand("as-stop", "completed", 15*24*time.Hour)
	assignmentCommand := insertCommand("assignment-command", "completed", 15*24*time.Hour)
	upgradeCommand := "command-upgrade-" + suffix
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO agent_commands (command_id, worker_id, command_scope, resource_type,
		                            scheduler_epoch, command_type, payload, payload_hash, status, created_at, updated_at)
		VALUES ($1, $2, 'worker', 'worker', 1, 'upgrade_agent', '{}', decode('01','hex'), 'completed',
		        NOW()-interval '15 days', NOW()-interval '15 days')`,
		upgradeCommand, workerID); err != nil {
		t.Fatal(err)
	}
	upgradeBatchID := uuid.NewString()
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO worker_upgrade_batch_items (batch_id, position, max_concurrent, worker_id, target_version,
		                                        node_uid, state_store_id, decision, command_id)
		VALUES ($1, 1, 1, $2, 'next-version', 'node', 'store', 'submitted', $3)`,
		upgradeBatchID, workerID, upgradeCommand); err != nil {
		t.Fatal(err)
	}

	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO shard_events (event_id, worker_id, agent_epoch, durable_sequence, event_type, command_id, payload, received_at)
		VALUES ($1, $2, 'epoch', 1, 'shard_progress', $3, '{}', NOW())`,
		"event-recent-"+suffix, workerID, withEvent); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO shard_events (event_id, worker_id, agent_epoch, durable_sequence, event_type, command_id, payload, received_at)
		VALUES ($1, $2, 'epoch', 2, 'shard_progress', $3, '{}', NOW()-interval '15 days')`,
		"event-old-"+suffix, workerID, oldEvent); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO result_sessions (result_id, worker_id, command_id, storage_uri, status, expires_at)
		VALUES ($1, $2, $3, '', 'complete', NOW()+interval '1 hour')`,
		"result-"+suffix, workerID, withResult); err != nil {
		t.Fatal(err)
	}

	insertShard := func(name string) (string, string) {
		t.Helper()
		shardID := "shard-" + name + "-" + suffix
		attemptID := "attempt-" + name + "-" + suffix
		if _, err := pg.pool.Exec(ctx, `
			INSERT INTO shards (id, task_id, status, worker_id, updated_at)
			VALUES ($1, $2, 'succeeded', $3, NOW())`, shardID, identity, workerID); err != nil {
			t.Fatalf("insert shard %s: %v", name, err)
		}
		if _, err := pg.pool.Exec(ctx, `
			INSERT INTO shard_attempts (attempt_id, shard_id, attempt_number, worker_id, assignment_version, scheduler_epoch, status)
			VALUES ($1, $2, 1, $3, 1, 1, 'succeeded')`, attemptID, shardID, workerID); err != nil {
			t.Fatalf("insert attempt %s: %v", name, err)
		}
		return shardID, attemptID
	}
	shardA, attemptA := insertShard("a")
	shardB, attemptB := insertShard("b")
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO independent_rcd_assignments (shard_id, attempt_id, worker_id, command_id, state_store_id, node_uid, execute_id)
		VALUES ($1, $2, $3, $4, 'store', 'node', 'execute')`, shardA, attemptA, workerID, withAssignment); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO independent_rcd_assignments (shard_id, attempt_id, worker_id, command_id, stop_command_id, state_store_id, node_uid, execute_id)
		VALUES ($1, $2, $3, $4, $5, 'store', 'node', 'execute')`, shardB, attemptB, workerID, assignmentCommand, asStopCommand); err != nil {
		t.Fatal(err)
	}

	if _, err := pg.CleanupObservations(ctx, lease); err != nil {
		t.Fatalf("cleanup: %v", err)
	}

	countCommand := func(id string) int {
		t.Helper()
		var n int
		if err := pg.pool.QueryRow(ctx, `SELECT count(*) FROM agent_commands WHERE command_id=$1`, id).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	for _, deleted := range []struct{ name, id string }{
		{"old completed", oldTerminal},
		{"old expired", oldExpired},
		{"old command whose only event also expired", oldEvent},
	} {
		if countCommand(deleted.id) != 0 {
			t.Errorf("%s command should be deleted", deleted.name)
		}
	}
	for _, kept := range []struct{ name, id string }{
		{"recent", recentTerminal},
		{"old pending", oldPending},
		{"with recent event", withEvent},
		{"with result session", withResult},
		{"with assignment command", withAssignment},
		{"with assignment stop command", asStopCommand},
		{"old upgrade_agent", upgradeCommand},
	} {
		if countCommand(kept.id) != 1 {
			t.Errorf("%s command should be kept", kept.name)
		}
	}
	var upgradeBatchItems int
	if err := pg.pool.QueryRow(ctx, `SELECT count(*) FROM worker_upgrade_batch_items WHERE batch_id=$1`, upgradeBatchID).Scan(&upgradeBatchItems); err != nil {
		t.Fatal(err)
	}
	if upgradeBatchItems != 1 {
		t.Fatalf("worker upgrade batch item was cascaded away: %d", upgradeBatchItems)
	}
}
