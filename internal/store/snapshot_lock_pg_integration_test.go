package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

// lockFixture names the rows one test seeds: a running task on one Worker,
// with each shard assigned to its own running attempt.
//
// Every id is unique per call and the rows are removed with DELETE, never
// TRUNCATE. The observation projector emits no event on TRUNCATE and gives
// every insert a new instance, so re-inserting a task id leaves its event in
// waiting_task_instance forever, and every later drainObservations in the
// package then times out.
type lockFixture struct {
	suffix, worker, task string
	shards, attempts     []string
}

func seedLockFixture(t *testing.T, pg *PG, shardCount, activeShards int) lockFixture {
	t.Helper()
	ctx := context.Background()
	suffix := uuid.NewString()
	f := lockFixture{suffix: suffix, worker: "worker-lock-" + suffix, task: "task-lock-" + suffix}
	for i := 0; i < shardCount; i++ {
		f.shards = append(f.shards, fmt.Sprintf("shard-lock-%s-%d", suffix, i))
		f.attempts = append(f.attempts, fmt.Sprintf("attempt-lock-%s-%d", suffix, i))
	}
	tx, err := pg.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := tx.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO workers (id, rc_addr, last_seen, connection_state, scheduling_state, health_state, active_shards)
		VALUES ($1, '', NOW(), 'connected', 'enabled', 'healthy', $2)`, f.worker, activeShards)
	exec(`INSERT INTO tasks (id, name, source_fs, destination_fs, status, created_at, updated_at)
		VALUES ($1, $1, 'a:', 'b:', 'running', NOW(), NOW())`, f.task)
	for i := range f.shards {
		exec(`INSERT INTO shards (id, task_id, status, worker_id, attempt_id, assignment_version, scheduler_epoch, created_at, updated_at)
			VALUES ($1, $2, 'running', $3, $4, 1, 1, NOW(), NOW())`, f.shards[i], f.task, f.worker, f.attempts[i])
		exec(`INSERT INTO shard_attempts (attempt_id, shard_id, attempt_number, worker_id,
			assignment_version, scheduler_epoch, status, agent_epoch, updated_at)
			VALUES ($1, $2, 1, $3, 1, 1, 'running', 'epoch-1', NOW())`, f.attempts[i], f.shards[i], f.worker)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = pg.DeleteShardsByTask(f.task)
		_ = pg.DeleteTask(f.task)
	})
	return f
}

func (f lockFixture) snapshot(version uint64) AcceptSnapshotParams {
	return AcceptSnapshotParams{
		SnapshotID: fmt.Sprintf("snapshot-lock-%s-%d", f.suffix, time.Now().UnixNano()), WorkerID: f.worker,
		AgentEpoch: "epoch-1", RcloneInstanceID: "rclone-1", Payload: json.RawMessage(`{"attempts":[]}`),
		Attempts: []SnapshotAttempt{{
			AttemptID: f.attempts[0], AssignmentVersion: version, SchedulerEpoch: 1, State: "running",
		}},
		ReceivedAt: time.Now().UTC(),
	}
}

// A reconnect snapshot's lock query joined shard_attempts and shards without an
// OF clause, so PostgreSQL also locked the shard row of every reported attempt,
// including the ones it then ignored. A production Agent logged 33 "ERROR:
// deadlock detected (SQLSTATE 40P01)" from apply Agent Snapshot while it was
// reconnecting in a loop.
//
// The shard row here is fully assigned to the attempt, as in production, and
// the snapshot reports a stale assignment version, so the attempt is ignored
// and the shard is never updated. A snapshot that still locked the joined
// shard row would wait on the blocker.
func TestPostgresSnapshotDoesNotLockShardsOfIgnoredAttempts(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedLockFixture(t, pg, 1, 1)

	blocker, err := pg.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Rollback(ctx)
	if _, err := blocker.Exec(ctx, `SELECT 1 FROM shards WHERE id = $1 FOR UPDATE`, f.shards[0]); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	var result AcceptSnapshotResult
	go func() {
		var err error
		result, err = pg.AcceptSnapshot(ctx, f.snapshot(2))
		done <- err
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("AcceptSnapshot: %v", err)
		}
		if result.Ignored != 1 || result.Advanced != 0 {
			t.Fatalf("result = %+v, want the stale attempt ignored", result)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("AcceptSnapshot waited on the shard row of an attempt it ignores")
	}
}

// A snapshot sorts its attempts by attempt_id, but durable events are applied
// in sequence order, so the two cannot agree on a row-lock order. On a
// reconnect the old stream's event transaction and the new stream's snapshot
// run at once, so both take one per-Worker lock before touching any row. Hold
// that lock and check each entry point waits for it, then completes.
func TestPostgresSnapshotAndEventsSerializePerWorker(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedLockFixture(t, pg, 1, 1)

	for _, tc := range []struct {
		name string
		run  func() error
	}{
		{name: "snapshot", run: func() error {
			_, err := pg.AcceptSnapshot(ctx, f.snapshot(1))
			return err
		}},
		{name: "durable event", run: func() error {
			_, err := pg.AcceptDurableEvent(ctx, AcceptDurableEventParams{
				WorkerID: f.worker, AgentEpoch: "epoch-1", DurableSequence: 1,
				EventID: "event-lock-" + f.suffix, EventType: "job_running",
				AttemptID: f.attempts[0], AssignmentVersion: 1, SchedulerEpoch: 1,
				Payload: json.RawMessage(`{"stage":"copying"}`), ReceivedAt: time.Now().UTC(),
			})
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blocker, err := pg.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer blocker.Rollback(ctx)
			if _, err := blocker.Exec(ctx, `SELECT pg_advisory_xact_lock($1, hashtext($2))`,
				int32(workerReconcileLockClass), f.worker); err != nil {
				t.Fatal(err)
			}

			done := make(chan error, 1)
			go func() { done <- tc.run() }()
			select {
			case err := <-done:
				t.Fatalf("%s did not wait for the Worker reconcile lock (err=%v)", tc.name, err)
			case <-time.After(300 * time.Millisecond):
			}
			if err := blocker.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("%s after the lock was released: %v", tc.name, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("%s still blocked after the Worker reconcile lock was released", tc.name)
			}
		})
	}
}

// One AcceptDurableEvent can apply a batch of buffered events. It used to
// release capacity on the workers row after each terminal event, so it held
// that row while later events in the batch locked their shards: the reverse of
// dispatch, which locks a shard and then the worker. The workers row must now
// be written once, after every shard in the batch is locked.
//
// Two terminal events arrive out of order so they apply in one batch. With the
// workers row held elsewhere, the event transaction must already hold the
// second shard by the time it waits.
func TestPostgresDurableEventBatchLocksWorkerLast(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedLockFixture(t, pg, 2, 2)
	succeeded := func(sequence uint64, attemptID string) AcceptDurableEventParams {
		return AcceptDurableEventParams{
			WorkerID: f.worker, AgentEpoch: "epoch-batch", DurableSequence: sequence,
			EventID: fmt.Sprintf("event-batch-%s-%d", f.suffix, sequence), EventType: "job_succeeded",
			AttemptID: attemptID, AssignmentVersion: 1, SchedulerEpoch: 1,
			Payload:    json.RawMessage(`{"progress":{"completed_bytes":100,"completed_files":1}}`),
			ReceivedAt: time.Now().UTC(),
		}
	}
	// Sequence 2 first: it is buffered behind the missing 1 and applies nothing.
	if _, err := pg.AcceptDurableEvent(ctx, succeeded(2, f.attempts[1])); err != nil {
		t.Fatal(err)
	}

	// NO KEY UPDATE conflicts with the active_shards UPDATE but not with the
	// KEY SHARE locks the event path's foreign keys take on workers.
	blocker, err := pg.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Rollback(ctx)
	if _, err := blocker.Exec(ctx, `SELECT 1 FROM workers WHERE id = $1 FOR NO KEY UPDATE`, f.worker); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	var result AcceptDurableEventResult
	go func() {
		var err error
		result, err = pg.AcceptDurableEvent(ctx, succeeded(1, f.attempts[0]))
		done <- err
	}()

	shardBLocked := func() bool {
		probe, err := pg.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer probe.Rollback(ctx)
		_, err = probe.Exec(ctx, `SELECT 1 FROM shards WHERE id = $1 FOR UPDATE NOWAIT`, f.shards[1])
		var pgErr *pgconn.PgError
		return errors.As(err, &pgErr) && pgErr.Code == "55P03"
	}
	deadline := time.Now().Add(5 * time.Second)
	for !shardBLocked() {
		select {
		case err := <-done:
			t.Fatalf("AcceptDurableEvent finished while the workers row was held (err=%v)", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("event batch waited on the workers row before locking its second shard")
		}
		time.Sleep(20 * time.Millisecond)
	}

	if err := blocker.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("AcceptDurableEvent: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("AcceptDurableEvent still blocked after the workers row was released")
	}
	if result.LastContiguousSequence != 2 || !result.WorkerChanged {
		t.Fatalf("result = %+v, want both events applied and the worker changed", result)
	}
	var active int
	if err := pg.pool.QueryRow(ctx, `SELECT active_shards FROM workers WHERE id = $1`, f.worker).Scan(&active); err != nil {
		t.Fatal(err)
	}
	if active != 0 {
		t.Fatalf("active_shards = %d, want 0 after both attempts finished", active)
	}
}
