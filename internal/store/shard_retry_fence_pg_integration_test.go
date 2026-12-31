package store

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

// A Worker that disconnects keeps its rclone job running, so a reconnect
// snapshot must still be able to reclaim an unknown shard for a non-terminal
// attempt. This is the path a shard-status guard in AcceptSnapshot would break.
func TestPostgresSnapshotReclaimsUnknownShardFromRunningAttempt(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedLockFixture(t, pg, 1, 1)
	if _, err := pg.pool.Exec(ctx, `UPDATE shards SET status='unknown' WHERE id=$1`, f.shards[0]); err != nil {
		t.Fatal(err)
	}
	accepted, err := pg.AcceptSnapshot(ctx, f.snapshot(1))
	if err != nil {
		t.Fatal(err)
	}
	if accepted.Advanced != 1 {
		t.Fatalf("snapshot result = %+v, want the running attempt to reclaim the shard", accepted)
	}
	var status string
	if err := pg.pool.QueryRow(ctx, `SELECT status FROM shards WHERE id = $1`, f.shards[0]).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "running" {
		t.Fatalf("shard status = %s, want running after reconnect reclaim", status)
	}
}

// The fence must take the same attempt row lock AcceptSnapshot and
// applyDurableEvent take, otherwise a snapshot can read the old status and
// rewrite the shard after the fence decides the attempt is unreclaimable.
func TestPostgresRetryFenceWaitsForAttemptRowLock(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedLockFixture(t, pg, 1, 1)

	blocker, err := pg.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Rollback(ctx)
	if _, err := blocker.Exec(ctx, `SELECT 1 FROM shard_attempts WHERE attempt_id = $1 FOR UPDATE`, f.attempts[0]); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := pg.InterruptAttemptForRetry(f.attempts[0], 1, 1)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("fence did not wait for the attempt row lock (err=%v)", err)
	case <-time.After(300 * time.Millisecond):
	}
	if err := blocker.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("fence after the lock was released: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("fence still blocked after the attempt row lock was released")
	}
}

// A transfer that finishes while its shard was unknown closes the attempt and
// the shard in one event transaction. A later fence must be a no-op and must
// not let a stale unknown shard copy be requeued.
func TestPostgresRetryFenceSeesCompletedAttemptAsStale(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedLockFixture(t, pg, 1, 1)
	if _, err := pg.pool.Exec(ctx, `UPDATE shards SET status='unknown' WHERE id=$1`, f.shards[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.AcceptDurableEvent(ctx, AcceptDurableEventParams{
		WorkerID: f.worker, AgentEpoch: "epoch-1", DurableSequence: 1,
		EventID: "event-complete-" + f.suffix, EventType: "job_succeeded",
		AttemptID: f.attempts[0], AssignmentVersion: 1, SchedulerEpoch: 1,
		Payload:    json.RawMessage(`{"progress":{"completed_bytes":10,"completed_files":1}}`),
		ReceivedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	closed, err := pg.InterruptAttemptForRetry(f.attempts[0], 1, 1)
	if err != nil || closed {
		t.Fatalf("fence closed=%t err=%v, want a terminal no-op", closed, err)
	}
	shard, ok := pg.GetShard(f.shards[0])
	if !ok || string(shard.Status) != "succeeded" {
		t.Fatalf("shard = %+v ok=%t, want succeeded", shard, ok)
	}
}

// failOrRetryShard closes the old attempt before requeueing the shard. The
// terminal attempt makes AcceptSnapshot/applyDurableEvent ignore the old
// attempt's late updates, so a reconnect cannot move the pending shard back to
// an in-flight state or double-count the retry.
func TestPostgresRetryFenceIgnoresLateAttemptUpdates(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	f := seedLockFixture(t, pg, 1, 1)

	// A fence with the wrong assignment version must be rejected and leave the
	// attempt untouched.
	if closed, err := pg.InterruptAttemptForRetry(f.attempts[0], 99, 1); err == nil {
		t.Fatalf("mismatched fence closed=%t err=nil, want a fencing error", closed)
	}
	var state string
	if err := pg.pool.QueryRow(ctx, `SELECT status FROM shard_attempts WHERE attempt_id = $1`, f.attempts[0]).Scan(&state); err != nil {
		t.Fatal(err)
	}
	if state != "running" {
		t.Fatalf("attempt status = %s after a mismatched fence, want running", state)
	}

	// The scheduler fences the attempt, then requeues the shard. failOrRetryShard
	// keeps attempt_id/version/epoch on the shard, so a late update still
	// matches the row unless the attempt is terminal.
	closed, err := pg.InterruptAttemptForRetry(f.attempts[0], 1, 1)
	if err != nil || !closed {
		t.Fatalf("fence closed=%t err=%v, want the running attempt closed", closed, err)
	}
	if closed, err := pg.InterruptAttemptForRetry(f.attempts[0], 1, 1); err != nil || closed {
		t.Fatalf("second fence closed=%t err=%v, want a terminal no-op", closed, err)
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE shards SET status='pending', retries=1 WHERE id=$1`, f.shards[0]); err != nil {
		t.Fatal(err)
	}

	accepted, err := pg.AcceptSnapshot(ctx, f.snapshot(1))
	if err != nil {
		t.Fatal(err)
	}
	if accepted.Ignored != 1 || accepted.Advanced != 0 {
		t.Fatalf("snapshot result = %+v, want the terminal attempt ignored", accepted)
	}

	if _, err := pg.AcceptDurableEvent(ctx, AcceptDurableEventParams{
		WorkerID: f.worker, AgentEpoch: "epoch-1", DurableSequence: 1,
		EventID: "event-fence-" + f.suffix, EventType: "job_running",
		AttemptID: f.attempts[0], AssignmentVersion: 1, SchedulerEpoch: 1,
		Payload:    json.RawMessage(`{"stage":"copying"}`),
		ReceivedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	var status string
	var retries int
	var attemptID string
	if err := pg.pool.QueryRow(ctx, `SELECT status, retries, COALESCE(attempt_id, '') FROM shards WHERE id = $1`, f.shards[0]).
		Scan(&status, &retries, &attemptID); err != nil {
		t.Fatal(err)
	}
	if status != "pending" || retries != 1 {
		t.Fatalf("shard status=%s retries=%d, want pending/1", status, retries)
	}
	if attemptID != f.attempts[0] {
		t.Fatalf("shard attempt_id = %q, want %q (the fence must not rely on clearing it)", attemptID, f.attempts[0])
	}
}
