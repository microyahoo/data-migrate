package store

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
)

func seedPendingShardStart(t *testing.T, pg *PG, kind string, deadline time.Time) undeliverableFixture {
	t.Helper()
	f := seedUndeliverableAttempt(t, pg, "assigned", "assigned", 1, 7)
	_, err := pg.pool.Exec(context.Background(), `UPDATE agent_commands SET status='pending', resource_type='shard',
        resource_id=$2, command_type=$3, expires_at=$4 WHERE command_id=$1`, f.commandID, f.shardID, kind, deadline)
	require.NoError(t, err)
	return f
}

// Listing must not consume the pending start before the scheduler can close
// its attempt, even when a delivery poll wins the race with the expiry sweep.
func TestPostgresExpiredStartSurvivesDeliveryPoll(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	now := time.Now().UTC()
	f := seedPendingShardStart(t, pg, "start_copy", now.Add(-time.Second))
	list, err := pg.ListCommandsForDelivery(ctx, ListCommandsForDeliveryParams{WorkerID: f.workerID, Now: now})
	require.NoError(t, err)
	require.Empty(t, list)
	var state string
	require.NoError(t, pg.pool.QueryRow(ctx, "SELECT status FROM agent_commands WHERE command_id=$1", f.commandID).Scan(&state))
	require.Equal(t, "pending", state)
}

func TestPostgresExpireUnsentShardStarts(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	now := time.Now().UTC()
	for _, tc := range []struct {
		name, kind, setup, attempt, shard string
		retries, slots                    int
	}{
		{"retry offline copy", "start_copy", "offline", "failed", "pending", 1, 1},
		{"move exhausted", "start_move", "", "failed", "failed", 0, 1},
		{"cancel size", "start_size", "cancel", "canceled", "canceled", 0, 1},
		{"terminal shard", "start_copy", "failed", "failed", "failed", 0, 2},
		{"new assignment", "start_move", "replacement", "failed", "assigned", 0, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pg.maxShardRetries = tc.retries
			f := seedPendingShardStart(t, pg, tc.kind, now.Add(-time.Second))
			exec := func(q string, args ...any) {
				t.Helper()
				_, err := pg.pool.Exec(ctx, q, args...)
				require.NoError(t, err)
			}
			exec("UPDATE workers SET active_shards=2 WHERE id=$1", f.workerID)
			switch tc.setup {
			case "offline":
				ok, err := pg.DisconnectWorkerSession(ctx, DisconnectWorkerParams{WorkerID: f.workerID, UpdatedAt: now})
				require.NoError(t, err)
				require.True(t, ok)
			case "cancel":
				exec("UPDATE tasks SET status='canceling' WHERE id=$1", f.taskID)
			case "failed":
				exec("UPDATE shards SET status='failed' WHERE id=$1", f.shardID)
			case "replacement":
				exec("UPDATE shards SET attempt_id='replacement',assignment_version=2,bytes_done=42 WHERE id=$1", f.shardID)
			}
			updates, _, err := pg.ExpireUnsentShardStarts(ctx, now, StartExpiryCursor{})
			require.NoError(t, err)
			if tc.slots == 1 {
				require.Len(t, updates, 1)
				require.Equal(t, f.attemptID, updates[0].AttemptID)
				require.Equal(t, tc.attempt == "failed", updates[0].RetryDecided)
			} else {
				require.Empty(t, updates)
			}
			next, _, err := pg.ExpireUnsentShardStarts(ctx, now, StartExpiryCursor{})
			require.NoError(t, err)
			require.Empty(t, next)
			var cmd, closed, attempt, shard string
			var finished, delayed bool
			var slots, retries int
			require.NoError(t, pg.pool.QueryRow(ctx, `SELECT c.status,c.closed_by,a.status,a.finished_at IS NOT NULL,
 s.status,s.retries,s.next_retry_at IS NOT NULL,w.active_shards FROM agent_commands c
 JOIN shard_attempts a USING(attempt_id) JOIN shards s ON s.id=a.shard_id
 JOIN workers w ON w.id=a.worker_id WHERE c.command_id=$1`, f.commandID).Scan(&cmd, &closed, &attempt, &finished, &shard, &retries, &delayed, &slots))
			require.Equal(t, "expired", cmd)
			require.Equal(t, "server", closed)
			require.True(t, finished)
			require.Equal(t, tc.attempt, attempt)
			require.Equal(t, tc.shard, shard)
			require.Equal(t, tc.retries, retries)
			require.Equal(t, tc.retries > 0, delayed)
			require.Equal(t, tc.slots, slots)
		})
	}
}

func TestPostgresExpiredStartClaimRace(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	now := time.Now().UTC()
	f := seedPendingShardStart(t, pg, "start_copy", now)
	// Hold the worker lock so expiry cannot close the command while a poll
	// that started before the deadline claims it.
	tx, err := pg.pool.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx)
	require.NoError(t, lockWorkerReconcile(ctx, tx, f.workerID))
	done := make(chan error, 1)
	go func() {
		_, err := pg.closeUndeliverableCommand(ctx, expiredStartParams(f.commandID, f.workerID, now.Add(time.Second)), shardStartExpired)
		done <- err
	}()
	claimed, err := pg.RecordCommandDelivery(ctx, RecordCommandDeliveryParams{CommandID: f.commandID, UpdatedAt: now.Add(-time.Second), NextRetryAt: now})
	require.NoError(t, err)
	require.True(t, claimed)
	require.NoError(t, tx.Commit(ctx))
	require.NoError(t, <-done)
	var state, attempt string
	require.NoError(t, pg.pool.QueryRow(ctx, "SELECT c.status,a.status FROM agent_commands c JOIN shard_attempts a USING(attempt_id) WHERE c.command_id=$1", f.commandID).Scan(&state, &attempt))
	require.Equal(t, "sent", state)
	require.Equal(t, "assigned", attempt)
}

func TestPostgresExpiredStartRejectsStartedAttempt(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	now := time.Now().UTC()
	f := seedPendingShardStart(t, pg, "start_copy", now.Add(-time.Second))
	_, err := pg.pool.Exec(ctx, "UPDATE shard_attempts SET started_at=NOW() WHERE attempt_id=$1", f.attemptID)
	require.NoError(t, err)
	next := seedPendingShardStart(t, pg, "start_move", now)
	updates, _, err := pg.ExpireUnsentShardStarts(ctx, now, StartExpiryCursor{})
	require.ErrorContains(t, err, f.commandID)
	require.Len(t, updates, 1)
	require.Equal(t, next.attemptID, updates[0].AttemptID)
	var state string
	require.NoError(t, pg.pool.QueryRow(ctx, "SELECT status FROM agent_commands WHERE command_id=$1", f.commandID).Scan(&state))
	require.Equal(t, "pending", state)
}

func TestPostgresExpiredStartRejectsDeliveryEvidence(t *testing.T) {
	pg := openIntegrationPG(t)
	pg.maxShardRetries = 3
	for _, evidence := range []string{"attempt receipt", "command receipt", "snapshot", "received without progress", "instance only"} {
		t.Run(evidence, func(t *testing.T) {
			ctx := t.Context()
			now := time.Now().UTC()
			f := seedPendingShardStart(t, pg, "start_move", now.Add(-time.Second))
			switch evidence {
			case "received without progress":
				result, err := pg.AcceptSnapshot(ctx, AcceptSnapshotParams{
					SnapshotID: f.commandID, WorkerID: f.workerID, AgentEpoch: "epoch", Payload: []byte("{}"),
					Attempts: []SnapshotAttempt{{AttemptID: f.attemptID, AssignmentVersion: 1, SchedulerEpoch: 7,
						State: agentcontract.ServerAttemptAssigned}},
				})
				require.NoError(t, err)
				require.Equal(t, 1, result.Advanced)
			case "instance only":
				_, err := pg.pool.Exec(ctx, "UPDATE shard_attempts SET rclone_instance_id='instance' WHERE attempt_id=$1", f.attemptID)
				require.NoError(t, err)
			case "snapshot":
				_, err := pg.pool.Exec(ctx, `UPDATE shard_attempts SET final_metrics='{"bytes_done":42}' WHERE attempt_id=$1`, f.attemptID)
				require.NoError(t, err)
			default:
				var attempt, command any
				if evidence == "attempt receipt" {
					attempt = f.attemptID
				} else {
					command = f.commandID
				}
				_, err := pg.pool.Exec(ctx, `INSERT INTO shard_events
					(event_id,worker_id,agent_epoch,durable_sequence,event_type,attempt_id,command_id,payload)
					VALUES ($1,$2,'epoch',1,'job_received',$3,$4,'{}')`, f.commandID, f.workerID, attempt, command)
				require.NoError(t, err)
				t.Cleanup(func() {
					_, err := pg.pool.Exec(context.Background(), "DELETE FROM shard_events WHERE event_id=$1", f.commandID)
					require.NoError(t, err)
				})
			}
			updates, _, err := pg.ExpireUnsentShardStarts(ctx, now, StartExpiryCursor{})
			require.ErrorContains(t, err, "conflicting start evidence")
			require.Empty(t, updates)
			var unchanged bool
			require.NoError(t, pg.pool.QueryRow(ctx, `SELECT c.status='pending' AND a.status='assigned'
				AND a.finished_at IS NULL AND s.status='assigned' AND s.retries=0 AND w.active_shards=1
				FROM agent_commands c JOIN shard_attempts a USING(attempt_id)
				JOIN shards s ON s.id=a.shard_id JOIN workers w ON w.id=a.worker_id
				WHERE c.command_id=$1`, f.commandID).Scan(&unchanged))
			require.True(t, unchanged)
		})
	}
}

func TestPostgresExpiredStartPreservesCurrentProgress(t *testing.T) {
	pg := openIntegrationPG(t)
	pg.maxShardRetries = 3
	for _, tc := range []struct {
		name, state  string
		bytes, files int64
		speed        float64
	}{
		{"bytes", "assigned", 42, 0, 0},
		{"files", "unknown", 0, 1, 0},
		{"speed", "assigned", 0, 0, 12.5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			now := time.Now().UTC()
			f := seedPendingShardStart(t, pg, "start_move", now.Add(-time.Second))
			_, err := pg.pool.Exec(ctx, "UPDATE shards SET status=$2 WHERE id=$1", f.shardID, tc.state)
			require.NoError(t, err)
			require.NoError(t, pg.UpdateAttemptProgress(f.attemptID, tc.bytes, tc.files, 0, 0, tc.speed, now))
			updates, _, err := pg.ExpireUnsentShardStarts(ctx, now, StartExpiryCursor{})
			require.ErrorContains(t, err, "conflicting start evidence")
			require.Empty(t, updates)
			var unchanged bool
			require.NoError(t, pg.pool.QueryRow(ctx, `SELECT c.status='pending' AND a.status='assigned'
				AND a.finished_at IS NULL AND w.active_shards=1 AND s.status=$2 AND s.retries=0
				AND s.bytes_done=$3 AND s.files_done=$4 AND s.avg_speed=$5
				FROM agent_commands c JOIN shard_attempts a USING(attempt_id)
				JOIN shards s ON s.id=a.shard_id JOIN workers w ON w.id=a.worker_id
				WHERE c.command_id=$1`, f.commandID, tc.state, tc.bytes, tc.files, tc.speed).Scan(&unchanged))
			require.True(t, unchanged)
		})
	}
}

func TestPostgresExpiredStartAfterStopResult(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: "expiry-stop", Owner: "test-server", TTL: time.Minute,
	})
	require.NoError(t, err)
	for _, tc := range []struct {
		name, message string
		received      bool
		cancel        bool
	}{
		{"missing attempt", "attempt not found", false, true},
		{"local read failure", "database is locked", false, false},
		{"start also received", "attempt not found", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now().UTC()
			f := seedPendingShardStart(t, pg, "start_move", now.Add(-time.Second))
			_, err := pg.pool.Exec(ctx, "UPDATE tasks SET status='canceling' WHERE id=$1", f.taskID)
			require.NoError(t, err)
			stop := "stop-" + f.commandID
			deadline := now.Add(time.Minute)
			require.NoError(t, pg.CreateAttemptCommand(ctx, CreateAttemptCommandParams{
				LeaseKey: "expiry-stop", LeaseOwner: "test-server", SchedulerEpoch: lease.Epoch,
				AssignmentSchedulerEpoch: 7, AssignmentVersion: 1, WorkerID: f.workerID,
				ShardID: f.shardID, AttemptID: f.attemptID, CommandID: stop, CommandType: "stop_job",
				Payload: []byte("{}"), PayloadHash: []byte("stop"), CreatedAt: now, Deadline: &deadline,
			}))
			t.Cleanup(func() {
				_, err := pg.pool.Exec(ctx, "DELETE FROM shard_events WHERE attempt_id=$1", f.attemptID)
				require.NoError(t, err)
				_, err = pg.pool.Exec(ctx, "DELETE FROM agent_commands WHERE command_id=$1", stop)
				require.NoError(t, err)
			})
			sent, err := pg.RecordCommandDelivery(ctx, RecordCommandDeliveryParams{
				CommandID: stop, UpdatedAt: now, NextRetryAt: deadline,
			})
			require.NoError(t, err)
			require.True(t, sent)
			payload, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(&agentv1.CommandResult{
				CommandId: stop, Error: &agentv1.ErrorDetail{Code: agentv1.ErrorCode_ERROR_CODE_ATTEMPT_MISMATCH,
					Stage: "stop_job", TechnicalMessage: tc.message},
			})
			require.NoError(t, err)
			_, err = pg.AcceptDurableEvent(ctx, AcceptDurableEventParams{
				EventID: stop, EventType: "command_result", CommandID: stop, WorkerID: f.workerID,
				AgentEpoch: "agent", DurableSequence: 1, AttemptID: f.attemptID,
				AssignmentVersion: 1, SchedulerEpoch: 7, Payload: payload, ReceivedAt: now,
			})
			require.NoError(t, err)
			if tc.received {
				_, err = pg.AcceptDurableEvent(ctx, AcceptDurableEventParams{
					EventID: f.commandID, EventType: "job_received", WorkerID: f.workerID,
					AgentEpoch: "agent", DurableSequence: 2, AttemptID: f.attemptID,
					AssignmentVersion: 1, SchedulerEpoch: 7, Payload: []byte("{}"), ReceivedAt: now,
				})
				require.NoError(t, err)
			}
			updates, _, err := pg.ExpireUnsentShardStarts(ctx, now, StartExpiryCursor{})
			if tc.cancel {
				require.NoError(t, err)
				require.Len(t, updates, 1)
				require.Equal(t, agentcontract.ServerAttemptCanceled, updates[0].AttemptState)
				again, _, err := pg.ExpireUnsentShardStarts(ctx, now, StartExpiryCursor{})
				require.NoError(t, err)
				require.Empty(t, again)
			} else {
				require.ErrorContains(t, err, "conflicting start evidence")
				require.Empty(t, updates)
			}
			var state string
			require.NoError(t, pg.pool.QueryRow(ctx, `SELECT concat_ws('/',c.status,a.status,s.status,w.active_shards,s.retries)
				FROM agent_commands c JOIN shard_attempts a USING(attempt_id)
				JOIN shards s ON s.id=a.shard_id JOIN workers w ON w.id=a.worker_id
				WHERE c.command_id=$1`, f.commandID).Scan(&state))
			if tc.cancel {
				require.Equal(t, "expired/canceled/canceled/0/0", state)
			} else {
				require.Equal(t, "pending/cancel_requested/assigned/1/0", state)
			}
		})
	}
}

func TestPostgresExpiredStartCursorSkipsConflictsAndWraps(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Microsecond)
	bad := seedPendingShardStart(t, pg, "start_copy", now.Add(-time.Minute))
	// Repeated starts on one attempt are contradictory evidence. Even a
	// full page of such rows must not strand a later, valid command.
	_, err := pg.pool.Exec(ctx, `INSERT INTO agent_commands
        (command_id,worker_id,command_scope,resource_type,resource_id,attempt_id,
         assignment_version,scheduler_epoch,command_type,payload,payload_hash,status,expires_at)
        SELECT command_id || '-' || n,worker_id,command_scope,resource_type,resource_id,attempt_id,
            assignment_version,scheduler_epoch,command_type,payload,payload_hash,status,expires_at
        FROM agent_commands CROSS JOIN generate_series(1,99) n WHERE command_id=$1`, bad.commandID)
	require.NoError(t, err)
	good := seedPendingShardStart(t, pg, "start_copy", now)
	updates, cursor, err := pg.ExpireUnsentShardStarts(ctx, now, StartExpiryCursor{})
	require.ErrorContains(t, err, "conflicting start evidence")
	require.Empty(t, updates)
	require.NotEmpty(t, cursor.CommandID)
	updates, cursor, err = pg.ExpireUnsentShardStarts(ctx, now, cursor)
	require.NoError(t, err)
	require.Zero(t, cursor)
	require.Len(t, updates, 1)
	require.Equal(t, good.attemptID, updates[0].AttemptID)
}

func TestPostgresExpiredStartRetriesTimeoutUnderBacklog(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Microsecond)
	blocked := seedPendingShardStart(t, pg, "start_copy", now.Add(-time.Second))
	last := seedPendingShardStart(t, pg, "start_move", now)
	// A full page becomes eligible between ticks. It must not extend the
	// current pass indefinitely and prevent retries of earlier commands.
	later := now.Add(10 * time.Second)
	for i := 0; i < 100; i++ {
		seedPendingShardStart(t, pg, "start_copy", later)
	}

	tx, err := pg.pool.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx)
	require.NoError(t, lockWorkerReconcile(ctx, tx, blocked.workerID))
	sweep, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	updates, cursor, err := pg.ExpireUnsentShardStarts(sweep, now, StartExpiryCursor{})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, updates)
	require.Equal(t, blocked.commandID, cursor.CommandID)
	require.NoError(t, tx.Commit(ctx))

	updates, cursor, err = pg.ExpireUnsentShardStarts(ctx, later, cursor)
	require.NoError(t, err)
	require.Len(t, updates, 1)
	require.Equal(t, last.attemptID, updates[0].AttemptID)
	require.Zero(t, cursor)

	updates, cursor, err = pg.ExpireUnsentShardStarts(ctx, later.Add(10*time.Second), cursor)
	require.NoError(t, err)
	require.Len(t, updates, 100)
	require.Equal(t, blocked.attemptID, updates[0].AttemptID)
	var slots int
	require.NoError(t, pg.pool.QueryRow(ctx, "SELECT active_shards FROM workers WHERE id=$1", blocked.workerID).Scan(&slots))
	require.Zero(t, slots)

	updates, cursor, err = pg.ExpireUnsentShardStarts(ctx, later.Add(20*time.Second), cursor)
	require.NoError(t, err)
	require.Len(t, updates, 1)
	require.Zero(t, cursor)
}
