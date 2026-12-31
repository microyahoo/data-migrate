package store

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
)

// TestPostgresCleanupShardEventsHonoursRetentionAndCommands pins the shard_events
// retention added to the observation cleanup: rows older than the event window
// are deleted, recent rows and rows whose command is still non-terminal are kept.
func TestPostgresCleanupShardEventsHonoursRetentionAndCommands(t *testing.T) {
	pg, lease, _ := observationEventFixture(t)
	ctx := context.Background()
	workerID := "worker-shard-events-" + uuid.NewString()
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO workers (id, rc_addr, last_seen, connection_state, scheduling_state, health_state)
		VALUES ($1, '', NOW(), 'connected', 'enabled', 'healthy')`, workerID); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM shard_events WHERE worker_id=$1`, workerID)
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM agent_commands WHERE worker_id=$1`, workerID)
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM workers WHERE id=$1`, workerID)
	})

	// A pending command whose events must survive despite their age.
	pendingCommand := "command-pending-" + uuid.NewString()
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO agent_commands (command_id, worker_id, command_scope, resource_type,
		                            scheduler_epoch, command_type, payload, payload_hash, status, updated_at)
		VALUES ($1, $2, 'worker', 'worker', 1, 'list', '{}', decode('01','hex'), 'pending', NOW())`,
		pendingCommand, workerID); err != nil {
		t.Fatal(err)
	}

	insertEvent := func(eventID string, seq int64, commandID *string, age time.Duration) {
		t.Helper()
		if _, err := pg.pool.Exec(ctx, `
			INSERT INTO shard_events (event_id, worker_id, agent_epoch, durable_sequence, event_type, command_id, payload, received_at)
			VALUES ($1, $2, 'epoch', $3, 'shard_progress', $4, '{}', clock_timestamp()-$5::interval)`,
			eventID, workerID, seq, commandID, age); err != nil {
			t.Fatalf("insert event %s: %v", eventID, err)
		}
	}
	oldPlain := "event-old-plain"
	recent := "event-recent"
	oldPending := "event-old-pending"
	insertEvent(oldPlain, 1, nil, 15*24*time.Hour)               // older than 14d, no command -> deleted
	insertEvent(recent, 2, nil, time.Hour)                       // fresh -> kept
	insertEvent(oldPending, 3, &pendingCommand, 15*24*time.Hour) // old but command pending -> kept

	if _, err := pg.CleanupObservations(ctx, lease); err != nil {
		t.Fatalf("cleanup: %v", err)
	}

	count := func(eventID string) int {
		t.Helper()
		var n int
		if err := pg.pool.QueryRow(ctx, `SELECT count(*) FROM shard_events WHERE event_id=$1`, eventID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if count(oldPlain) != 0 {
		t.Fatalf("%s (old, command-less) should be deleted", oldPlain)
	}
	if count(recent) != 1 {
		t.Fatalf("%s (fresh) should be kept", recent)
	}
	if count(oldPending) != 1 {
		t.Fatalf("%s (old, command pending) should be kept", oldPending)
	}
}
