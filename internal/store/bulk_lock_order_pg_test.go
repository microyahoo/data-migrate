package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/microyahoo/dataflux/internal/model"
)

// assertWaitsForAdvisoryLock holds an advisory lock in another transaction and
// checks run blocks on it, then completes once it is released.
func assertWaitsForAdvisoryLock(t *testing.T, pg *PG, lockSQL string, lockArgs []any, run func() error) {
	t.Helper()
	ctx := context.Background()
	blocker, err := pg.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Rollback(ctx)
	if _, err := blocker.Exec(ctx, lockSQL, lockArgs...); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- run() }()
	select {
	case err := <-done:
		t.Fatalf("did not wait for the advisory lock (err=%v)", err)
	case <-time.After(300 * time.Millisecond):
	}
	if err := blocker.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("after the lock was released: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("still blocked after the advisory lock was released")
	}
}

// Multi-row writes on a Worker's shards and commands lock rows in scan or id
// order, while AcceptDurableEvent and AcceptSnapshot lock the same rows in
// event or attempt order. Every such write must queue on the Worker reconcile
// lock first, or the two deadlock (40P01).
func TestPostgresWorkerBulkWritesWaitForReconcileLock(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedLockFixture(t, pg, 2, 2)
	lockSQL := `SELECT pg_advisory_xact_lock($1, hashtext($2))`
	lockArgs := []any{int32(workerReconcileLockClass), f.worker}

	for _, tc := range []struct {
		name  string
		setup func(t *testing.T)
		run   func() error
	}{
		{name: "mark active shards unknown", run: func() error {
			_, err := pg.MarkActiveShardsUnknown(f.worker, "disconnected", time.Now().UTC())
			return err
		}},
		{name: "reset command delivery", run: func() error {
			return pg.ResetWorkerCommandDelivery(ctx, ResetWorkerCommandDeliveryParams{WorkerID: f.worker, UpdatedAt: time.Now().UTC()})
		}},
		// Only expiring a due command takes the lock; see the test below.
		{name: "list commands for delivery", setup: func(t *testing.T) {
			if _, err := pg.pool.Exec(ctx, `
				INSERT INTO agent_commands(
					command_id, worker_id, command_scope, resource_type, resource_id,
					scheduler_epoch, command_type, payload, payload_hash, status, expires_at
				) VALUES ($1, $2, 'worker', 'worker', $2, 1, 'ping', '{}', '\x01', 'pending', NOW() - INTERVAL '1 minute')`,
				"command-due-"+f.suffix, f.worker); err != nil {
				t.Fatal(err)
			}
		}, run: func() error {
			_, err := pg.ListCommandsForDelivery(ctx, ListCommandsForDeliveryParams{WorkerID: f.worker, Now: time.Now().UTC(), Limit: 32})
			return err
		}},
		{name: "retry task shard", setup: func(t *testing.T) {
			if _, err := pg.pool.Exec(ctx, `UPDATE shards SET status='failed' WHERE id=$1`, f.shards[0]); err != nil {
				t.Fatal(err)
			}
		}, run: func() error {
			_, err := pg.RetryTaskShards(ctx, f.task, f.shards[0], time.Now().UTC())
			return err
		}},
		// Last: it removes the fixture's shards.
		{name: "delete task shards", run: func() error {
			return pg.DeleteShardsByTask(f.task)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.setup != nil {
				tc.setup(t)
			}
			assertWaitsForAdvisoryLock(t, pg, lockSQL, lockArgs, tc.run)
		})
	}
	var status string
	if err := pg.pool.QueryRow(ctx, `SELECT status FROM agent_commands WHERE command_id=$1`, "command-due-"+f.suffix).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "expired" {
		t.Fatalf("due pending command status = %q, want expired", status)
	}
}

// Delivery polls every session tick, so it must not queue behind a reconcile
// that holds the Worker lock unless a command is actually due to expire.
func TestPostgresListCommandsForDeliverySkipsLockWhenNothingDue(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedLockFixture(t, pg, 1, 1)
	blocker, err := pg.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Rollback(ctx)
	if _, err := blocker.Exec(ctx, `SELECT pg_advisory_xact_lock($1, hashtext($2))`,
		int32(workerReconcileLockClass), f.worker); err != nil {
		t.Fatal(err)
	}
	listCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if _, err := pg.ListCommandsForDelivery(listCtx, ListCommandsForDeliveryParams{
		WorkerID: f.worker, Now: time.Now().UTC(), Limit: 32,
	}); err != nil {
		t.Fatalf("list commands while the reconcile lock is held: %v", err)
	}
}

// Orphan cleanup used to delete only shard rows, which failed with a foreign
// key violation (23503) as soon as an orphan still had attempts.
func TestPostgresDeleteOrphanShardsRemovesExecutionHistory(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedLockFixture(t, pg, 2, 0)
	commandID := "command-orphan-" + f.suffix
	eventID := "event-orphan-" + f.suffix
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO agent_commands(
			command_id, worker_id, command_scope, resource_type, resource_id,
			attempt_id, assignment_version, scheduler_epoch, command_type,
			payload, payload_hash, status
		) VALUES ($1, $2, 'attempt', 'attempt', $3, $3, 1, 1, 'start_copy', '{}', '\x01', 'completed')`,
		commandID, f.worker, f.attempts[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO shard_events(
			event_id, worker_id, agent_epoch, durable_sequence, event_type,
			attempt_id, assignment_version, scheduler_epoch, command_id, payload
		) VALUES ($1, $2, 'epoch-orphan', 1, 'job_succeeded', $3, 1, 1, $4, '{}')`,
		eventID, f.worker, f.attempts[0], commandID); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `DELETE FROM tasks WHERE id=$1`, f.task); err != nil {
		t.Fatal(err)
	}

	deleted, err := pg.DeleteOrphanShards()
	if err != nil {
		t.Fatalf("DeleteOrphanShards: %v", err)
	}
	if deleted < len(f.shards) {
		t.Fatalf("deleted = %d, want at least %d", deleted, len(f.shards))
	}
	var shards, attempts, commands, events int
	if err := pg.pool.QueryRow(ctx, `SELECT
		(SELECT COUNT(*) FROM shards WHERE task_id = $1),
		(SELECT COUNT(*) FROM shard_attempts WHERE attempt_id = ANY($2)),
		(SELECT COUNT(*) FROM agent_commands WHERE command_id = $3),
		(SELECT COUNT(*) FROM shard_events WHERE event_id = $4)`,
		f.task, f.attempts, commandID, eventID).Scan(&shards, &attempts, &commands, &events); err != nil {
		t.Fatal(err)
	}
	if shards != 0 || attempts != 0 || commands != 0 || events != 0 {
		t.Fatalf("cleanup left shards=%d attempts=%d commands=%d events=%d", shards, attempts, commands, events)
	}
}

// username is unique across pools, so concurrent replacements must run one at
// a time: interleaved inserts deadlock or report a false ErrPoolMemberTaken.
func TestPostgresSetPoolMembersSerializes(t *testing.T) {
	pg := openIntegrationPG(t)
	suffix := uuid.NewString()
	now := time.Now().UTC()
	pool := &model.Pool{ID: "pool-lock-" + suffix, Code: "pool-lock-" + suffix, Name: "lock " + suffix, CreatedAt: now, UpdatedAt: now}
	if err := pg.CreatePool(pool); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = pg.SetPoolMembers(pool.ID, nil)
		_ = pg.DeletePool(pool.ID)
	})
	members := []string{"user-b-" + suffix, "user-a-" + suffix}

	assertWaitsForAdvisoryLock(t, pg, `SELECT pg_advisory_xact_lock($1, 0)`, []any{int32(poolMembershipLockClass)}, func() error {
		return pg.SetPoolMembers(pool.ID, members)
	})
	got, ok := pg.GetPool(pool.ID)
	if !ok || len(got.Members) != 2 || got.Members[0] != members[1] || got.Members[1] != members[0] {
		t.Fatalf("pool = %+v, want members %v", got, members)
	}
}

// isDeadlock reports a PostgreSQL deadlock (40P01).
func isDeadlock(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "40P01"
}

// Every bulk write on a Worker's rows queues on the same reconcile lock as the
// event and snapshot paths, so they must all finish no matter the interleaving.
// Before the ordering fixes this combination deadlocked (40P01) under load.
func TestPostgresWorkerWritesDoNotDeadlock(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedLockFixture(t, pg, 2, 2)

	const rounds = 6
	ops := []struct {
		name string
		run  func(round int) error
	}{
		{name: "durable event", run: func(round int) error {
			_, err := pg.AcceptDurableEvent(ctx, AcceptDurableEventParams{
				WorkerID: f.worker, AgentEpoch: "epoch-stress", DurableSequence: uint64(round + 1),
				EventID: fmt.Sprintf("event-stress-%s-%d", f.suffix, round), EventType: "job_running",
				AttemptID: f.attempts[round%len(f.attempts)], AssignmentVersion: 1, SchedulerEpoch: 1,
				Payload: json.RawMessage(`{"stage":"copying"}`), ReceivedAt: time.Now().UTC(),
			})
			return err
		}},
		{name: "snapshot", run: func(int) error {
			_, err := pg.AcceptSnapshot(ctx, f.snapshot(1))
			return err
		}},
		{name: "mark shards unknown", run: func(int) error {
			_, err := pg.MarkActiveShardsUnknown(f.worker, "disconnected", time.Now().UTC())
			return err
		}},
		{name: "reset command delivery", run: func(int) error {
			return pg.ResetWorkerCommandDelivery(ctx, ResetWorkerCommandDeliveryParams{WorkerID: f.worker, UpdatedAt: time.Now().UTC()})
		}},
		{name: "list commands for delivery", run: func(int) error {
			_, err := pg.ListCommandsForDelivery(ctx, ListCommandsForDeliveryParams{WorkerID: f.worker, Now: time.Now().UTC(), Limit: 32})
			return err
		}},
		{name: "retry task shard", run: func(int) error {
			_, err := pg.RetryTaskShards(ctx, f.task, f.shards[0], time.Now().UTC())
			if errors.Is(err, ErrTaskRetryConflict) {
				// The shard is only retryable once another op has failed it.
				return nil
			}
			return err
		}},
	}

	var wg sync.WaitGroup
	errs := make(chan error, len(ops)*rounds)
	for _, op := range ops {
		for round := 0; round < rounds; round++ {
			wg.Add(1)
			go func(op struct {
				name string
				run  func(int) error
			}, round int) {
				defer wg.Done()
				if err := op.run(round); err != nil {
					errs <- fmt.Errorf("%s round %d: %w", op.name, round, err)
				}
			}(op, round)
		}
	}
	wg.Wait()
	close(errs)
	// Racing ops can legitimately reject each other's state changes (a stale
	// sequence, a shard already marked unknown); only a deadlock is a bug here.
	for err := range errs {
		if isDeadlock(err) {
			t.Errorf("deadlock: %v", err)
		} else {
			t.Logf("non-deadlock error: %v", err)
		}
	}
}

// Two replacements that move the same usernames between pools used to deadlock
// on each other's uncommitted unique-index entries, or report a false
// ErrPoolMemberTaken. The global membership lock makes one wait for the other.
func TestPostgresSetPoolMembersConcurrentSwap(t *testing.T) {
	pg := openIntegrationPG(t)
	suffix := uuid.NewString()
	now := time.Now().UTC()
	pools := [2]string{"pool-swap-a-" + suffix, "pool-swap-b-" + suffix}
	for _, id := range pools {
		if err := pg.CreatePool(&model.Pool{ID: id, Code: id, Name: id, CreatedAt: now, UpdatedAt: now}); err != nil {
			t.Fatal(err)
		}
		id := id
		t.Cleanup(func() {
			_ = pg.SetPoolMembers(id, nil)
			_ = pg.DeletePool(id)
		})
	}
	users := []string{"user-swap-1-" + suffix, "user-swap-2-" + suffix}
	if err := pg.SetPoolMembers(pools[0], users); err != nil {
		t.Fatal(err)
	}

	const rounds = 8
	var wg sync.WaitGroup
	errs := make(chan error, rounds*2)
	for round := 0; round < rounds; round++ {
		for i, id := range pools {
			wg.Add(1)
			go func(id string, mine bool) {
				defer wg.Done()
				members := users
				if !mine {
					members = nil
				}
				// ErrPoolMemberTaken is legitimate when the other pool still
				// holds the users; only a deadlock or other error is a bug.
				if err := pg.SetPoolMembers(id, members); err != nil && !errors.Is(err, ErrPoolMemberTaken) {
					errs <- err
				}
			}(id, round%2 == i)
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent SetPoolMembers: %v", err)
	}

	var members int
	if err := pg.pool.QueryRow(context.Background(),
		`SELECT COUNT(*) FROM worker_pool_members WHERE username = ANY($1)`, users).Scan(&members); err != nil {
		t.Fatal(err)
	}
	if members != len(users) && members != 0 {
		t.Fatalf("membership rows = %d, want %d or 0: a swap lost a user", members, len(users))
	}
}

// Orphan cleanup must not touch shards whose task row still exists, even when
// an orphan task id sorts next to it.
func TestPostgresDeleteOrphanShardsKeepsLiveTasks(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	live := seedLockFixture(t, pg, 1, 0)
	orphan := seedLockFixture(t, pg, 1, 0)
	if _, err := pg.pool.Exec(ctx, `DELETE FROM tasks WHERE id=$1`, orphan.task); err != nil {
		t.Fatal(err)
	}

	if _, err := pg.DeleteOrphanShards(); err != nil {
		t.Fatalf("DeleteOrphanShards: %v", err)
	}
	var liveShards, orphanShards int
	if err := pg.pool.QueryRow(ctx, `SELECT
		(SELECT COUNT(*) FROM shards WHERE task_id=$1),
		(SELECT COUNT(*) FROM shards WHERE task_id=$2)`, live.task, orphan.task).Scan(&liveShards, &orphanShards); err != nil {
		t.Fatal(err)
	}
	if liveShards != len(live.shards) || orphanShards != 0 {
		t.Fatalf("live shards = %d, orphan shards = %d", liveShards, orphanShards)
	}
}

// DeleteShardsByTask must also work when the task row is already gone and the
// shards were never assigned, so there is no worker to queue behind.
func TestPostgresDeleteShardsByTaskWithoutTaskOrWorker(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	suffix := uuid.NewString()
	taskID := "task-noworker-" + suffix
	shardID := "shard-noworker-" + suffix
	if _, err := pg.pool.Exec(ctx, `INSERT INTO shards (id, task_id, status, created_at, updated_at)
		VALUES ($1, $2, 'pending', NOW(), NOW())`, shardID, taskID); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pg.DeleteShardsByTask(taskID) })

	if err := pg.DeleteShardsByTask(taskID); err != nil {
		t.Fatalf("DeleteShardsByTask: %v", err)
	}
	var left int
	if err := pg.pool.QueryRow(ctx, `SELECT COUNT(*) FROM shards WHERE id=$1`, shardID).Scan(&left); err != nil {
		t.Fatal(err)
	}
	if left != 0 {
		t.Fatalf("shard row survived the delete")
	}
}

// A single-shard retry only concerns that shard's worker. A lock held on
// another worker of the same task must not block it.
func TestPostgresRetryTaskShardLocksOnlyItsWorker(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedLockFixture(t, pg, 1, 1)
	other := "worker-other-" + f.suffix
	if _, err := pg.pool.Exec(ctx, `INSERT INTO workers (id, rc_addr, last_seen, connection_state, scheduling_state, health_state)
		VALUES ($1, '', NOW(), 'connected', 'enabled', 'healthy')`, other); err != nil {
		t.Fatal(err)
	}
	otherShard := "shard-other-" + f.suffix
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(ctx, `DELETE FROM shards WHERE id=$1`, otherShard)
		_, _ = pg.pool.Exec(ctx, `DELETE FROM workers WHERE id=$1`, other)
	})
	if _, err := pg.pool.Exec(ctx, `INSERT INTO shards (id, task_id, status, worker_id, created_at, updated_at)
		VALUES ($1, $2, 'running', $3, NOW(), NOW())`, otherShard, f.task, other); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE shards SET status='failed' WHERE id=$1`, f.shards[0]); err != nil {
		t.Fatal(err)
	}

	blocker, err := pg.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Rollback(ctx)
	if _, err := blocker.Exec(ctx, `SELECT pg_advisory_xact_lock($1, hashtext($2))`, int32(workerReconcileLockClass), other); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := pg.RetryTaskShards(ctx, f.task, f.shards[0], time.Now().UTC())
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("RetryTaskShards: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("single-shard retry waited on another worker's reconcile lock")
	}
}

// Listing commands for delivery is what expires them: a pending command past
// its deadline becomes expired and is dropped, while a sent one becomes unknown
// and is redelivered so the Agent can report what happened to it.
func TestPostgresListCommandsForDeliveryExpiresCommands(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedLockFixture(t, pg, 1, 1)
	now := time.Now().UTC()
	past := now.Add(-time.Minute)
	insert := func(label, status string, expires time.Time) string {
		t.Helper()
		id := "command-" + label + "-" + f.suffix
		if _, err := pg.pool.Exec(ctx, `
			INSERT INTO agent_commands(
				command_id, worker_id, command_scope, resource_type, resource_id,
				attempt_id, assignment_version, scheduler_epoch, command_type,
				payload, payload_hash, status, expires_at
			) VALUES ($1, $2, 'attempt', 'attempt', $3, $3, 1, 1, 'start_copy', '{}', '\x01', $4, $5)`,
			id, f.worker, f.attempts[0], status, expires); err != nil {
			t.Fatal(err)
		}
		return id
	}
	pending := insert("pending", "pending", past)
	sent := insert("sent", "sent", past)
	fresh := insert("fresh", "pending", now.Add(time.Hour))

	commands, err := pg.ListCommandsForDelivery(ctx, ListCommandsForDeliveryParams{WorkerID: f.worker, Now: now, Limit: 32})
	if err != nil {
		t.Fatalf("ListCommandsForDelivery: %v", err)
	}
	delivered := map[string]bool{}
	for _, command := range commands {
		delivered[command.CommandID] = true
	}
	if len(commands) != 2 || !delivered[fresh] || !delivered[sent] {
		t.Fatalf("delivered = %+v, want %s and %s", commands, fresh, sent)
	}
	var pendingStatus, sentStatus string
	if err := pg.pool.QueryRow(ctx, `SELECT
		(SELECT status FROM agent_commands WHERE command_id=$1),
		(SELECT status FROM agent_commands WHERE command_id=$2)`, pending, sent).Scan(&pendingStatus, &sentStatus); err != nil {
		t.Fatal(err)
	}
	if pendingStatus != "expired" || sentStatus != "unknown" {
		t.Fatalf("pending = %s, sent = %s; want expired and unknown", pendingStatus, sentStatus)
	}
}

// A reconnect resets delivery bookkeeping for every non-terminal command, but
// must not revive one that already expired.
func TestPostgresResetWorkerCommandDelivery(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedLockFixture(t, pg, 1, 1)
	// timestamptz keeps microseconds, so truncate before comparing.
	now := time.Now().UTC().Truncate(time.Microsecond)
	commandID := "command-reset-" + f.suffix
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO agent_commands(
			command_id, worker_id, command_scope, resource_type, resource_id,
			attempt_id, assignment_version, scheduler_epoch, command_type,
			payload, payload_hash, status, retry_count, next_retry_at, expires_at
		) VALUES ($1, $2, 'attempt', 'attempt', $3, $3, 1, 1, 'start_copy', '{}', '\x01', 'sent', 2, $4, $5)`,
		commandID, f.worker, f.attempts[0], now.Add(time.Hour), now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	expiredID := "command-reset-expired-" + f.suffix
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO agent_commands(
			command_id, worker_id, command_scope, resource_type, resource_id,
			attempt_id, assignment_version, scheduler_epoch, command_type,
			payload, payload_hash, status, retry_count, expires_at
		) VALUES ($1, $2, 'attempt', 'attempt', $3, $3, 1, 1, 'start_copy', '{}', '\x01', 'pending', 2, $4)`,
		expiredID, f.worker, f.attempts[0], now.Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}

	if err := pg.ResetWorkerCommandDelivery(ctx, ResetWorkerCommandDeliveryParams{WorkerID: f.worker, UpdatedAt: now}); err != nil {
		t.Fatalf("ResetWorkerCommandDelivery: %v", err)
	}
	var retries int
	var nextRetry time.Time
	if err := pg.pool.QueryRow(ctx, `SELECT retry_count, next_retry_at FROM agent_commands WHERE command_id=$1`, commandID).Scan(&retries, &nextRetry); err != nil {
		t.Fatal(err)
	}
	if retries != 0 || !nextRetry.Equal(now) {
		t.Fatalf("retry_count = %d, next_retry_at = %s; want 0 and %s", retries, nextRetry, now)
	}
	var expiredRetries int
	if err := pg.pool.QueryRow(ctx, `SELECT retry_count FROM agent_commands WHERE command_id=$1`, expiredID).Scan(&expiredRetries); err != nil {
		t.Fatal(err)
	}
	if expiredRetries != 2 {
		t.Fatalf("expired command retry_count = %d, want it left at 2", expiredRetries)
	}
}
