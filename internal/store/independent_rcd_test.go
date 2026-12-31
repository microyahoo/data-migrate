package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/faultinject"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/stretchr/testify/require"
)

type pauseAssignmentCommit struct {
	entered chan struct{}
	resume  chan struct{}
}

func TestPostgresIndependentRCDQueuesOfflineManifestCancellation(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	f := seedUndeliverableAttempt(t, pg, "running", "running", 1, 7)
	lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{LeaseKey: f.workerID, Owner: "test", TTL: time.Minute})
	require.NoError(t, err)
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET connection_state='disconnected',node_uid='node',state_store_id='ledger' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	deadline := time.Now().Add(time.Minute)
	cancelID := f.commandID + "-cancel"
	buildID := f.commandID + "-build"
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM agent_commands WHERE command_id IN ($1,$2)`, cancelID, buildID)
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM scheduler_leases WHERE lease_key=$1`, lease.LeaseKey)
	})
	params := CreateAgentCommandParams{LeaseKey: lease.LeaseKey, LeaseOwner: lease.Owner, SchedulerEpoch: lease.Epoch,
		WorkerID: f.workerID, CommandID: buildID, CommandScope: "worker", CommandType: "build_diff_inventory",
		Payload: json.RawMessage(`{"build_diff_inventory":{"job_id":"job"}}`), PayloadHash: []byte("build"), Deadline: &deadline}
	_, err = pg.CreateAgentCommand(ctx, params)
	require.ErrorContains(t, err, "is not connected")
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET connection_state='connected',connection_id='first' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	_, err = pg.CreateAgentCommand(ctx, params)
	require.NoError(t, err)
	now := time.Now()
	claimed, err := pg.RecordCommandDelivery(ctx, RecordCommandDeliveryParams{
		CommandID: buildID, ConnectionID: "first", UpdatedAt: now, NextRetryAt: now.Add(time.Second),
	})
	require.NoError(t, err)
	require.True(t, claimed)
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET connection_state='disconnected',connection_id='',state_store_id='replacement' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	params.CommandID, params.CommandType = cancelID, "cancel_manifest_operation"
	params.Payload = json.RawMessage(`{"cancel_manifest_operation":{"job_id":"job"}}`)
	_, err = pg.CreateAgentCommand(ctx, params)
	require.NoError(t, err)
	params.CommandID = cancelID + "-retry"
	same, err := pg.CreateAgentCommand(ctx, params)
	require.NoError(t, err)
	require.Equal(t, []string{cancelID}, same)
	var expiresAt *time.Time
	require.NoError(t, pg.pool.QueryRow(ctx, `SELECT expires_at FROM agent_commands WHERE command_id=$1`, cancelID).Scan(&expiresAt))
	require.Nil(t, expiresAt)
	claim := RecordCommandDeliveryParams{CommandID: cancelID, ConnectionID: "second", UpdatedAt: now, NextRetryAt: now.Add(time.Second)}
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET connection_state='connected',connection_id='second',state_store_id='other' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	claimed, err = pg.RecordCommandDelivery(ctx, claim)
	require.NoError(t, err)
	require.False(t, claimed)
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET state_store_id='ledger', agent_capabilities='["manifest_cancel_wait_v1"]' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	page, err := pg.ListCommandsForDelivery(ctx, ListCommandsForDeliveryParams{WorkerID: f.workerID, ConnectionID: "second", Limit: 1})
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, cancelID, page[0].CommandID)
	claimed, err = pg.RecordCommandDelivery(ctx, claim)
	require.NoError(t, err)
	require.True(t, claimed)
	_, err = pg.pool.Exec(ctx, `UPDATE agent_commands SET retry_count=3 WHERE command_id=$1`, cancelID)
	require.NoError(t, err)
	same, err = pg.CreateAgentCommand(ctx, params)
	require.NoError(t, err)
	require.Equal(t, []string{cancelID}, same)
	var retries int
	require.NoError(t, pg.pool.QueryRow(ctx, `SELECT retry_count FROM agent_commands WHERE command_id=$1`, cancelID).Scan(&retries))
	require.Zero(t, retries)

	// A later producer can itself run on a replacement ledger. Its command
	// still needs an independent cancellation even if the old one was sent.
	secondBuildID, secondCancelID := buildID+"-other", cancelID+"-both"
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM agent_commands WHERE command_id IN ($1,$2,$3)`, secondBuildID, secondCancelID, secondCancelID+":1")
	})
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET node_uid='replacement',state_store_id='replacement' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	params.CommandID, params.CommandType = secondBuildID, "build_diff_manifest"
	params.Payload = json.RawMessage(`{"build_diff_manifest":{"job_id":"job"}}`)
	_, err = pg.CreateAgentCommand(ctx, params)
	require.NoError(t, err)
	params.CommandID, params.CommandType = secondCancelID, "cancel_manifest_operation"
	params.Payload = json.RawMessage(`{"cancel_manifest_operation":{"job_id":"job"}}`)
	both, err := pg.CreateAgentCommand(ctx, params)
	require.NoError(t, err)
	require.Equal(t, []string{cancelID, secondCancelID + ":1"}, both)
	for index, expected := range []string{"ledger", "replacement"} {
		var ledger string
		require.NoError(t, pg.pool.QueryRow(ctx, `SELECT bound_state_store_id FROM agent_commands WHERE command_id=$1`, both[index]).Scan(&ledger))
		require.Equal(t, expected, ledger)
	}
	_, err = pg.pool.Exec(ctx, `UPDATE agent_commands SET status='completed' WHERE command_id=$1`, cancelID)
	require.NoError(t, err)
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET connection_state='disconnected',connection_id='' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	outcome, err := pg.GetAgentCommandOutcome(ctx, cancelID)
	require.NoError(t, err)
	require.True(t, outcome.Complete)
	require.Equal(t, agentcontract.CommandCompleted, outcome.Status)
	params.CommandID += "-retry"
	same, err = pg.CreateAgentCommand(ctx, params)
	require.NoError(t, err)
	require.Equal(t, both, same)

	// A successful cancellation only covers producers committed before it.
	_, err = pg.pool.Exec(ctx, `UPDATE agent_commands SET created_at=NOW()+interval '1 second' WHERE command_id=$1`, buildID)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM agent_commands WHERE command_id=$1`, params.CommandID)
	})
	same, err = pg.CreateAgentCommand(ctx, params)
	require.NoError(t, err)
	require.Equal(t, []string{params.CommandID, both[1]}, same)
}

func TestPostgresIndependentRCDSkipsUnsentManifestProducersOnPreviousLedger(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	f := seedUndeliverableAttempt(t, pg, "running", "running", 1, 7)
	lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{LeaseKey: f.workerID, Owner: "test", TTL: time.Minute})
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM agent_commands WHERE worker_id=$1 AND command_id<>$2`, f.workerID, f.commandID)
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM scheduler_leases WHERE lease_key=$1`, lease.LeaseKey)
	})
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET connection_state='connected',connection_id='first',node_uid='node',state_store_id='ledger' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	now := time.Now()
	pendingID, expiredID := f.commandID+"-pending", f.commandID+"-expired"
	deadline := now.Add(time.Minute)
	params := CreateAgentCommandParams{LeaseKey: lease.LeaseKey, LeaseOwner: lease.Owner, SchedulerEpoch: lease.Epoch,
		WorkerID: f.workerID, CommandID: pendingID, CommandScope: "worker", CommandType: "split_manifest",
		Payload: json.RawMessage(`{"split_manifest":{"task_id":"job","manifest_version":1}}`), PayloadHash: []byte("build"), Deadline: &deadline}
	_, err = pg.CreateAgentCommand(ctx, params)
	require.NoError(t, err)
	past := now.Add(-time.Second)
	params.CommandID, params.Deadline = expiredID, &past
	_, err = pg.CreateAgentCommand(ctx, params)
	require.NoError(t, err)
	require.NoError(t, pg.expireWorkerCommands(ctx, f.workerID, now))

	_, err = pg.pool.Exec(ctx, `UPDATE workers SET connection_state='disconnected',connection_id='',state_store_id='replacement' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	cancelID := f.commandID + "-cancel"
	params.CommandType = "cancel_manifest_operation"
	params.Payload, params.Deadline = json.RawMessage(`{"cancel_manifest_operation":{"job_id":"job/1"}}`), nil
	for _, commandID := range []string{cancelID, cancelID + "-retry"} {
		params.CommandID = commandID
		ids, err := pg.CreateAgentCommand(ctx, params)
		require.NoError(t, err)
		require.Empty(t, ids)
	}
	for _, id := range []string{pendingID, expiredID} {
		outcome, err := pg.GetAgentCommandOutcome(ctx, id)
		require.NoError(t, err)
		require.True(t, outcome.Complete)
		require.Equal(t, agentcontract.CommandExpired, outcome.Status)
	}

	// The original ledger can no longer receive the closed command even if
	// it reconnects before the original delivery deadline.
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET connection_state='connected',connection_id='second',state_store_id='ledger' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	claimed, err := pg.RecordCommandDelivery(ctx, RecordCommandDeliveryParams{
		CommandID: pendingID, ConnectionID: "second", UpdatedAt: now, NextRetryAt: now.Add(time.Second),
	})
	require.NoError(t, err)
	require.False(t, claimed)
}

func (p pauseAssignmentCommit) Hit(ctx context.Context, point faultinject.Point) error {
	if point != faultinject.ServerAssignmentBeforeCommit {
		return nil
	}
	close(p.entered)
	select {
	case <-p.resume:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestPostgresIndependentRCDHoldsAndReplaysSize(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	_, err := pg.pool.Exec(ctx, `
 TRUNCATE agent_commands,shard_attempts,scheduler_leases,shards,workers,tasks CASCADE;
 INSERT INTO workers(id,rc_addr,last_seen,connection_id,agent_epoch,connection_state,scheduling_state,health_state,node_uid,rclone_instance_id,state_store_id,agent_capabilities,effective_config_version)
 VALUES('w','',NOW(),'conn','boot','connected','enabled','healthy','node','rcd','ledger','["independent_rcd_v1"]','config-1');
 INSERT INTO tasks(id,name,source_fs,destination_fs,status,created_at,updated_at) VALUES('t','size','a:','b:','running',NOW(),NOW());
 INSERT INTO shards(id,task_id,status,updated_at) VALUES('s','t','pending',NOW())`)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{LeaseKey: "lease", Owner: "leader", TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	p := CreateAssignmentAndCommandParams{LeaseKey: "lease", LeaseOwner: "leader", SchedulerEpoch: lease.Epoch, ShardID: "s", AttemptID: "a", AttemptNumber: 1, AssignmentVersion: 1, WorkerID: "w", CommandID: "cmd", CommandType: "start_size", PayloadHash: []byte("sha"), Payload: json.RawMessage(`{"rclone_execution":{"state_store_id":"ledger","node_uid":"node","execute_id":"rcd","group":"a"}}`)}
	before, _ := pg.GetWorker("w")
	requiresOwnership := p
	requiresOwnership.RequireLocalOwnership = true
	require.ErrorContains(t, pg.CreateAssignmentAndCommand(ctx, requiresOwnership), "cannot preserve local file ownership")
	disconnect := DisconnectWorkerParams{WorkerID: "w", ConnectionID: "old", AgentEpoch: "boot", UpdatedAt: time.Now()}
	if ok, err := pg.DisconnectWorkerSession(ctx, disconnect); err != nil || ok {
		t.Fatalf("stale disconnect: %v %v", ok, err)
	}
	cutoff := time.Now().Add(-time.Minute)
	disconnect.ConnectionID = "conn"
	disconnect.StaleBefore = &cutoff
	if ok, err := pg.DisconnectWorkerSession(ctx, disconnect); err != nil || ok {
		t.Fatalf("fresh heartbeat: %v %v", ok, err)
	}
	disconnect.StaleBefore = nil
	// Hold the actual assignment just before commit. The concurrent disconnect
	// must block before scanning shards or it will miss this assignment.
	testCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	pause := pauseAssignmentCommit{make(chan struct{}), make(chan struct{})}
	pg.faults = pause
	assigned := make(chan error, 1)
	go func() { assigned <- pg.CreateAssignmentAndCommand(testCtx, p) }()
	select {
	case <-pause.entered:
	case err := <-assigned:
		t.Fatalf("assignment failed before gate: %v", err)
	case <-testCtx.Done():
		t.Fatal(testCtx.Err())
	}
	disconnected := make(chan error, 1)
	go func() {
		ok, err := pg.DisconnectWorkerSession(testCtx, disconnect)
		if err == nil && !ok {
			err = errors.New("current session failed to disconnect")
		}
		disconnected <- err
	}()
	require.Eventually(t, func() bool {
		var waiting bool
		err := pg.pool.QueryRow(testCtx, `SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype='advisory'
			AND classid=$1 AND objid=hashtext($2)::oid AND NOT granted)`, workerReconcileLockClass, p.WorkerID).Scan(&waiting)
		return err == nil && waiting
	}, 3*time.Second, 10*time.Millisecond)
	close(pause.resume)
	require.NoError(t, <-assigned)
	require.NoError(t, <-disconnected)
	if changed, err := pg.SetWorkerActiveShardsIfCurrent("w", before.Revision, 0); err != nil || changed {
		t.Fatalf("stale count overrode reservation: changed=%v err=%v", changed, err)
	}
	if shard, _ := pg.GetShard("s"); shard.Status != "unknown" {
		t.Fatal(shard)
	}
	if len(pg.ListUnknownShards(100)) != 0 {
		t.Fatal("protected shard eligible for retry")
	}
	if _, err := pg.InterruptAttemptForRetry("a", 1, lease.Epoch); err == nil {
		t.Fatal("held attempt eligible for retry")
	}
	if err := pg.DeleteWorker("w"); err == nil {
		t.Fatal("deleted unresolved worker")
	}
	snapshot := AcceptSnapshotParams{WorkerID: "w", AgentEpoch: "boot-2", RcloneInstanceID: "replacement", Payload: json.RawMessage("{}"), OutcomesOnly: true,
		Attempts: []SnapshotAttempt{{AttemptID: "a", AssignmentVersion: 1, SchedulerEpoch: lease.Epoch, State: agentcontract.ServerAttemptSucceeded, Progress: json.RawMessage(`{"total_files":"0","total_bytes":"0"}`)}}}
	observe := func(id, generation, ledger string, confirm bool) {
		t.Helper()
		snapshot.SnapshotID = id
		report, err := json.Marshal(outcomeIdentity{OutcomeID: "observation", ResultID: "size-result", Execution: executionIdentity{StateStoreID: ledger, NodeUID: "node", ExecuteID: generation, Group: "a", JobID: 1}, SizeOutput: []byte(`{"count":0,"bytes":0}`)})
		if err != nil {
			t.Fatal(err)
		}
		snapshot.Attempts[0].Report = report
		result, err := pg.AcceptSnapshot(ctx, snapshot)
		if err != nil || (len(result.ConfirmedOutcomes) == 1) != confirm {
			t.Fatalf("snapshot %s result=%+v err=%v", id, result, err)
		}
	}
	observe("wrong", "different", "ledger", false)
	observe("finish", "rcd", "ledger", true)
	observe("replay", "rcd", "ledger", true)
	var generation string
	require.NoError(t, pg.pool.QueryRow(ctx, "SELECT rclone_instance_id FROM shard_attempts WHERE attempt_id='a'").Scan(&generation))
	require.Equal(t, "rcd", generation)
	var stored int
	require.NoError(t, pg.pool.QueryRow(ctx, "SELECT count(*) FROM agent_snapshots WHERE snapshot_id IN ('wrong','finish','replay')").Scan(&stored))
	require.Zero(t, stored)
	outcome, err := pg.GetAgentCommandOutcome(ctx, "cmd")
	if err != nil || !outcome.Complete || outcome.ResultID != "size-result" || string(outcome.ResultData) != `{"count":0,"bytes":0}` {
		t.Fatalf("outcome=%+v err=%v", outcome, err)
	}
	w, _ := pg.GetWorker("w")
	if w.ActiveShards != 0 || w.EffectiveConfigVersion != "config-1" {
		t.Fatalf("worker=%+v", w)
	}
	require.NoError(t, pg.DeleteShardsByTask("t"))
	observe("pruned", "rcd", "ledger", true)
	observe("pruned-wrong-ledger", "rcd", "replacement-ledger", false)
	// A valid late report from the same ledger only clears its outbox.
	observe("pruned-replay", "rcd", "ledger", true)
	worker, _ := pg.GetWorker("w")
	require.Zero(t, worker.ActiveShards)
}

func TestPostgresIndependentRCDFailedMoveCanBeRetried(t *testing.T) {
	pg := openIntegrationPG(t)
	pg.maxShardRetries = 0
	ctx := t.Context()
	f := seedUndeliverableAttempt(t, pg, "running", "running", 1, 7)
	_, err := pg.pool.Exec(ctx, `UPDATE workers SET node_uid='node',state_store_id='ledger' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	_, err = pg.pool.Exec(ctx, `UPDATE agent_commands SET command_type='start_move' WHERE command_id=$1`, f.commandID)
	require.NoError(t, err)
	_, err = pg.pool.Exec(ctx, `INSERT INTO independent_rcd_assignments
		(shard_id,attempt_id,worker_id,command_id,state_store_id,node_uid,execute_id,job_id)
		VALUES($1,$2,$3,$4,'ledger','node','rcd',9)`, f.shardID, f.attemptID, f.workerID, f.commandID)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), "DELETE FROM independent_rcd_assignments WHERE attempt_id=$1", f.attemptID)
	})
	report, err := json.Marshal(outcomeIdentity{State: "JOB_STATE_FAILED", OutcomeID: "move-outcome", Execution: executionIdentity{
		StateStoreID: "ledger", NodeUID: "node", ExecuteID: "rcd", JobID: 9, Group: f.attemptID,
	}})
	require.NoError(t, err)
	snapshot := AcceptSnapshotParams{WorkerID: f.workerID, AgentEpoch: "boot", SnapshotID: "move-snapshot", RcloneInstanceID: "rcd",
		OutcomesOnly: true, Payload: json.RawMessage("{}"), Attempts: []SnapshotAttempt{{AttemptID: f.attemptID, AssignmentVersion: 1,
			SchedulerEpoch: 7, State: agentcontract.ServerAttemptFailed, Report: report}}}
	accepted, err := pg.AcceptSnapshot(ctx, snapshot)
	require.NoError(t, err)
	require.Equal(t, []string{"move-outcome"}, accepted.ConfirmedOutcomes)
	shard, ok := pg.GetShard(f.shardID)
	require.True(t, ok)
	require.Equal(t, model.ShardStatusFailed, shard.Status)
	require.False(t, shard.RCDAssignmentHeld)
	worker, _ := pg.GetWorker(f.workerID)
	require.Zero(t, worker.ActiveShards)
	retried, err := pg.RetryTaskShards(ctx, f.taskID, f.shardID, time.Now())
	require.NoError(t, err)
	require.Equal(t, model.ShardStatusPending, retried.Shard.Status)
	accepted, err = pg.AcceptSnapshot(ctx, snapshot)
	require.NoError(t, err)
	require.Equal(t, []string{"move-outcome"}, accepted.ConfirmedOutcomes)
	require.Empty(t, accepted.Attempts)

	require.NoError(t, pg.DeleteShardsByTask(f.taskID))
	accepted, err = pg.AcceptSnapshot(ctx, snapshot)
	require.NoError(t, err)
	require.Equal(t, []string{"move-outcome"}, accepted.ConfirmedOutcomes)
	require.Empty(t, accepted.Attempts)
}

func TestPostgresIndependentRCDResolveLostResult(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	f := seedUndeliverableAttempt(t, pg, "running", "running", 1, 7)
	_, err := pg.pool.Exec(ctx, `UPDATE workers SET connection_id='conn',agent_epoch='boot',node_uid='node',
		state_store_id='ledger',rclone_instance_id='rcd' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	stopID := f.commandID + "-stop"
	_, err = pg.pool.Exec(ctx, `INSERT INTO agent_commands(command_id,worker_id,command_scope,resource_type,attempt_id,
		assignment_version,scheduler_epoch,command_type,payload,payload_hash,status)
		VALUES($1,$2,'attempt','shard',$3,1,7,'stop_job','{}',decode('01','hex'),'pending')`, stopID, f.workerID, f.attemptID)
	require.NoError(t, err)
	_, err = pg.pool.Exec(ctx, `INSERT INTO independent_rcd_assignments
		(shard_id,attempt_id,worker_id,command_id,stop_command_id,state_store_id,node_uid,execute_id,job_id)
		VALUES($1,$2,$3,$4,$5,'ledger','node','rcd',9)`, f.shardID, f.attemptID, f.workerID, f.commandID, stopID)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), "DELETE FROM independent_rcd_assignments WHERE attempt_id=$1", f.attemptID)
		_, _ = pg.pool.Exec(context.Background(), "DELETE FROM agent_commands WHERE command_id=$1", stopID)
	})
	// A valid identity and operator evidence must not release a healthy job.
	healthy, ok := pg.GetShard(f.shardID)
	require.True(t, ok)
	require.True(t, healthy.RCDAssignmentHeld)
	require.False(t, healthy.RCDResolutionEligible)
	_, err = pg.ResolveRCDAssignment(ctx, ResolveRCDAssignmentParams{TaskID: f.taskID, ShardID: f.shardID, AttemptID: f.attemptID,
		AssignmentVersion: 1, SchedulerEpoch: 7, Operator: "iam:operator", Evidence: "Checked destination",
		Disposition: model.ShardStatusFailed, ExecutionFence: "Operator believes process exited"})
	require.ErrorIs(t, err, ErrRCDAssignmentResolutionConflict)
	// An unconfirmed submission reports an unknown assignment without an outcome.
	_, err = pg.AcceptDurableEvent(ctx, AcceptDurableEventParams{WorkerID: f.workerID, AgentEpoch: "boot", EventID: f.attemptID + "-lost",
		DurableSequence: 1, AttemptID: f.attemptID, EventType: "job_unknown", AssignmentVersion: 1, SchedulerEpoch: 7,
		Payload: json.RawMessage(`{"connection_id":"conn","stage":"result_lost"}`)})
	require.NoError(t, err)
	shard, _ := pg.GetShard(f.shardID)
	require.Equal(t, model.ShardStatusUnknown, shard.Status)
	require.True(t, shard.RCDAssignmentHeld)
	page, total, err := pg.ListShardSummariesByTaskPage(f.taskID, 0, 1, []string{"unknown"}, "", "")
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, page, 1)
	require.True(t, page[0].RCDAssignmentHeld)
	require.True(t, page[0].RCDResolutionEligible)
	w, _ := pg.GetWorker(f.workerID)
	require.EqualValues(t, 1, w.ActiveShards)
	require.Empty(t, pg.ListUnknownShardsAfter(time.Time{}, "", 10))
	input := ResolveRCDAssignmentParams{TaskID: f.taskID, ShardID: f.shardID, AttemptID: f.attemptID, AssignmentVersion: 1,
		SchedulerEpoch: 7, Operator: "iam:operator", Evidence: "Checked destination", Disposition: model.ShardStatusFailed}
	_, err = pg.ResolveRCDAssignment(ctx, input)
	require.ErrorIs(t, err, ErrInvalidRCDAssignmentResolution)
	input.ExecutionFence = "Original rcd process exited and its Agent cannot replay the command"
	update, err := pg.ResolveRCDAssignment(ctx, input)
	require.NoError(t, err)
	require.True(t, update.RetryDecided)
	update, err = pg.ResolveRCDAssignment(ctx, input)
	require.NoError(t, err)
	require.True(t, update.Duplicate)
	shard, _ = pg.GetShard(f.shardID)
	require.Equal(t, model.ShardStatusPending, shard.Status)
	require.False(t, shard.RCDAssignmentHeld)
	require.Equal(t, 1, shard.Retries)
	require.NotNil(t, shard.NextRetryAt)
	require.WithinDuration(t, time.Now().Add(30*time.Second), *shard.NextRetryAt, 5*time.Second)
	w, _ = pg.GetWorker(f.workerID)
	require.Zero(t, w.ActiveShards)
	for id, want := range map[string]string{f.commandID: "failed", stopID: "completed"} {
		var status string
		require.NoError(t, pg.pool.QueryRow(ctx, "SELECT status FROM agent_commands WHERE command_id=$1", id).Scan(&status))
		require.Equal(t, want, status)
	}
	event, err := pg.AcceptDurableEvent(ctx, AcceptDurableEventParams{WorkerID: f.workerID, AgentEpoch: "boot", EventID: f.attemptID + "-event",
		DurableSequence: 2, AttemptID: f.attemptID, EventType: "job_failed", AssignmentVersion: 1, SchedulerEpoch: 7, Payload: json.RawMessage("{}")})
	require.NoError(t, err)
	require.True(t, event.OutcomeAlreadySettled)
	// An offline Agent may first replay the terminal report after the task's
	// history has been removed. Only the original execution can get an ACK.
	require.NoError(t, pg.DeleteShardsByTask(f.taskID))
	snapshot := AcceptSnapshotParams{SnapshotID: f.attemptID + "-late", WorkerID: f.workerID, AgentEpoch: "boot", OutcomesOnly: true,
		Payload: json.RawMessage("{}"), Attempts: []SnapshotAttempt{{AttemptID: f.attemptID, AssignmentVersion: 1,
			SchedulerEpoch: 7, State: agentcontract.ServerAttemptSucceeded}}}
	report := outcomeIdentity{State: "JOB_STATE_SUCCEEDED", OutcomeID: "late-outcome", Execution: executionIdentity{
		StateStoreID: "other-ledger", NodeUID: "node", ExecuteID: "rcd", JobID: 9, Group: f.attemptID}}
	for _, want := range []bool{false, true, true} {
		snapshot.Attempts[0].Report, err = json.Marshal(report)
		require.NoError(t, err)
		result, err := pg.AcceptSnapshot(ctx, snapshot)
		require.NoError(t, err)
		require.Equal(t, want, len(result.ConfirmedOutcomes) == 1)
		require.Empty(t, result.Attempts)
		report.Execution.StateStoreID = "ledger"
	}

}

func TestPostgresIndependentRCDReplacementIdentityMakesAssignmentResolvable(t *testing.T) {
	for _, tc := range []struct{ name, ledger, node string }{
		{"new ledger", "replacement", "node"},
		{"legacy Agent", "", "node"},
		{"new node", "original", "replacement-node"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pg := openIntegrationPG(t)
			ctx := t.Context()
			f := seedUndeliverableAttempt(t, pg, "running", "running", 1, 7)
			_, err := pg.pool.Exec(ctx, "UPDATE workers SET connection_id='old',agent_epoch='old',node_uid='node',state_store_id='original' WHERE id=$1", f.workerID)
			require.NoError(t, err)
			_, err = pg.pool.Exec(ctx, `INSERT INTO independent_rcd_assignments
				(shard_id,attempt_id,worker_id,command_id,state_store_id,node_uid,execute_id,job_id)
				VALUES($1,$2,$3,$4,'original','node','rcd',9)`, f.shardID, f.attemptID, f.workerID, f.commandID)
			require.NoError(t, err)
			t.Cleanup(func() {
				_, _ = pg.pool.Exec(context.Background(), "DELETE FROM independent_rcd_assignments WHERE attempt_id=$1", f.attemptID)
			})

			reconnect := UpdateConnectionParams{WorkerID: f.workerID, ExpectedConnectionID: "old", ConnectionID: "same-ledger",
				AgentEpoch: "reconnected", NodeUID: "node", StateStoreID: "original", RcloneInstanceID: "rcd", Connected: true}
			accepted, err := pg.UpdateConnectionCAS(ctx, reconnect)
			require.NoError(t, err)
			require.True(t, accepted)
			reconnect.StateStoreID = tc.ledger
			reconnect.NodeUID = tc.node
			reconnect.ConnectionID = "replacement"
			accepted, err = pg.UpdateConnectionCAS(ctx, reconnect)
			require.NoError(t, err)
			require.False(t, accepted)
			shard, ok := pg.GetShard(f.shardID)
			require.True(t, ok)
			require.Equal(t, model.ShardStatusRunning, shard.Status)

			// The new connection claims the worker before the old stream disconnects.
			reconnect.ExpectedConnectionID = ""
			accepted, err = pg.UpdateConnectionCAS(ctx, reconnect)
			require.NoError(t, err)
			require.True(t, accepted)
			shard, ok = pg.GetShard(f.shardID)
			require.True(t, ok)
			require.Equal(t, model.ShardStatusUnknown, shard.Status)
			require.Equal(t, f.attemptID, shard.AttemptID)
			require.True(t, shard.RCDAssignmentHeld)
			require.True(t, shard.RCDResolutionEligible)
			worker, ok := pg.GetWorker(f.workerID)
			require.True(t, ok)
			require.EqualValues(t, 1, worker.ActiveShards)
			for _, candidate := range pg.ListUnknownShardsAfter(time.Time{}, "", 100) {
				require.NotEqual(t, f.shardID, candidate.ID)
			}

			_, err = pg.ResolveRCDAssignment(ctx, ResolveRCDAssignmentParams{TaskID: f.taskID, ShardID: f.shardID, AttemptID: f.attemptID,
				AssignmentVersion: 1, SchedulerEpoch: 7, Operator: "iam:operator", Evidence: "Checked destination",
				Disposition: model.ShardStatusFailed, ExecutionFence: "Original daemon exited and cannot accept work", StateStoreLost: true})
			require.NoError(t, err)
			shard, ok = pg.GetShard(f.shardID)
			require.True(t, ok)
			require.Equal(t, model.ShardStatusPending, shard.Status)
			require.Equal(t, 1, shard.Retries)
			require.False(t, shard.RCDAssignmentHeld)
			worker, ok = pg.GetWorker(f.workerID)
			require.True(t, ok)
			require.Zero(t, worker.ActiveShards)
		})
	}
}

func TestPostgresIndependentRCDAcknowledgesSettledOutcomes(t *testing.T) {
	pg := openIntegrationPG(t)
	pg.maxShardRetries = 0
	ctx := t.Context()
	f := seedUndeliverableAttempt(t, pg, "starting", "unknown", 1, 7)
	_, err := pg.pool.Exec(ctx, `UPDATE workers SET node_uid='node',state_store_id='ledger' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), "DELETE FROM independent_rcd_assignments WHERE attempt_id=$1", f.attemptID)
	})
	_, err = pg.pool.Exec(ctx, `INSERT INTO independent_rcd_assignments
		(shard_id,attempt_id,worker_id,command_id,state_store_id,node_uid,execute_id)
		VALUES($1,$2,$3,$4,'ledger','node','rcd')`, f.shardID, f.attemptID, f.workerID, f.commandID)
	require.NoError(t, err)
	_, err = pg.pool.Exec(ctx, `UPDATE shard_attempts SET created_at=NOW()-INTERVAL '15 minutes' WHERE attempt_id=$1`, f.attemptID)
	require.NoError(t, err)
	unresolvedAge := func() float64 {
		t.Helper()
		tx, err := pg.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
		require.NoError(t, err)
		defer tx.Rollback(ctx)
		observation := BusinessObservationTx{tx: tx}
		unresolved, err := observation.OldestUnresolvedRCDAssignmentAge(ctx)
		require.NoError(t, err)
		return unresolved
	}
	unresolved := unresolvedAge()
	require.GreaterOrEqual(t, unresolved, 900.0)
	_, err = pg.pool.Exec(ctx, `UPDATE independent_rcd_assignments SET job_id=9 WHERE attempt_id=$1`, f.attemptID)
	require.NoError(t, err)
	unresolved = unresolvedAge()
	require.GreaterOrEqual(t, unresolved, 900.0)
	report, err := json.Marshal(outcomeIdentity{OutcomeID: f.attemptID + "-outcome", State: "JOB_STATE_SUCCEEDED", Execution: executionIdentity{
		StateStoreID: "ledger", NodeUID: "node", ExecuteID: "rcd", JobID: 9, Group: f.attemptID}})
	require.NoError(t, err)
	snapshot := AcceptSnapshotParams{SnapshotID: f.attemptID + "-expired", WorkerID: f.workerID, AgentEpoch: "boot", OutcomesOnly: true,
		Payload: json.RawMessage("{}"), Attempts: []SnapshotAttempt{{AttemptID: f.attemptID, AssignmentVersion: 2,
			SchedulerEpoch: 7, State: agentcontract.ServerAttemptSucceeded, Report: report}}}
	replay := func(wantAck bool) {
		t.Helper()
		result, err := pg.AcceptSnapshot(ctx, snapshot)
		require.NoError(t, err)
		require.Equal(t, wantAck, len(result.ConfirmedOutcomes) == 1)
		require.Empty(t, result.Attempts)
	}
	replay(false) // A mismatched assignment cannot acknowledge an active hold.
	_, err = pg.ResolveRCDAssignment(ctx, ResolveRCDAssignmentParams{TaskID: f.taskID, ShardID: f.shardID, AttemptID: f.attemptID,
		AssignmentVersion: 1, SchedulerEpoch: 7, Operator: "iam:operator", Evidence: "Checked destination",
		Disposition: model.ShardStatusFailed, ExecutionFence: "Original daemon exited and late execution is fenced"})
	require.NoError(t, err)
	require.Zero(t, unresolvedAge())
	replay(false) // An existing attempt still requires its original assignment identity.
	snapshot.Attempts[0].AssignmentVersion = 1
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET state_store_id='replacement' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	replay(false)
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET state_store_id='ledger' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	replay(true)
	shard, ok := pg.GetShard(f.shardID)
	require.True(t, ok)
	require.Equal(t, model.ShardStatusFailed, shard.Status)
	worker, ok := pg.GetWorker(f.workerID)
	require.True(t, ok)
	require.Zero(t, worker.ActiveShards)
	require.NoError(t, pg.DeleteShardsByTask(f.taskID))
	replay(true)
}

func TestPostgresIndependentRCDRecoversRolledBackManifestStop(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	f := seedUndeliverableAttempt(t, pg, "starting", "assigned", 1, 7)
	_, err := pg.pool.Exec(ctx, `INSERT INTO independent_rcd_assignments
		(shard_id,attempt_id,worker_id,command_id,state_store_id,node_uid,execute_id)
		VALUES($1,$2,$3,$4,'ledger','node','rcd')`, f.shardID, f.attemptID, f.workerID, f.commandID)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM independent_rcd_assignments WHERE attempt_id=$1`, f.attemptID)
	})
	_, err = pg.pool.Exec(ctx, `UPDATE tasks SET status='failed' WHERE id=$1`, f.taskID)
	require.NoError(t, err)
	find := func() bool {
		shards, err := pg.ListIndependentShardStops(ctx, "", 100)
		require.NoError(t, err)
		for _, shard := range shards {
			if shard.AttemptID == f.attemptID {
				return true
			}
		}
		return false
	}
	require.False(t, find())
	_, err = pg.pool.Exec(ctx, `UPDATE tasks SET manifest_state='reverted' WHERE id=$1`, f.taskID)
	require.NoError(t, err)
	require.True(t, find())
	_, err = pg.pool.Exec(ctx, "UPDATE shards SET status='unknown' WHERE id=$1", f.shardID)
	require.NoError(t, err)
	resolved, err := pg.ResolveRCDAssignment(ctx, ResolveRCDAssignmentParams{TaskID: f.taskID, ShardID: f.shardID, AttemptID: f.attemptID,
		AssignmentVersion: 1, SchedulerEpoch: 7, Operator: "operator", Evidence: "Target verified",
		Disposition: model.ShardStatusCanceled, ExecutionFence: "Original rcd exited; its Agent cannot resubmit"})
	require.NoError(t, err)
	require.Equal(t, agentcontract.ServerAttemptCanceled, resolved.AttemptState)
	require.False(t, find())
}

func TestPostgresIndependentRCDRefreshesUnknownFromCurrentSession(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	f := seedUndeliverableAttempt(t, pg, "running", "running", 1, 7)
	_, err := pg.pool.Exec(ctx, `UPDATE workers SET node_uid='node',state_store_id='ledger',agent_epoch='boot',connection_id='live',rclone_instance_id='new' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	_, err = pg.pool.Exec(ctx, `UPDATE shard_attempts SET rclone_instance_id='old' WHERE attempt_id=$1`, f.attemptID)
	require.NoError(t, err)
	_, err = pg.pool.Exec(ctx, `INSERT INTO independent_rcd_assignments
		(shard_id,attempt_id,worker_id,command_id,state_store_id,node_uid,execute_id,job_id)
		VALUES($1,$2,$3,$4,'ledger','node','old',42)`, f.shardID, f.attemptID, f.workerID, f.commandID)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM independent_rcd_assignments WHERE attempt_id=$1`, f.attemptID)
	})
	execution := fmt.Sprintf(`{"node_uid":"node","state_store_id":"ledger","execute_id":"new","group":%q}`, f.attemptID)
	event := AcceptDurableEventParams{WorkerID: f.workerID, AgentEpoch: "boot", EventID: f.attemptID + "-unknown", EventType: "job_unknown",
		DurableSequence: 1, AttemptID: f.attemptID, AssignmentVersion: 1, SchedulerEpoch: 7,
		Payload: json.RawMessage(`{"connection_id":"stale","stage":"result_lost","rclone_execution":` + execution + `}`)}
	accepted, err := pg.AcceptDurableEvent(ctx, event)
	require.NoError(t, err)
	require.Equal(t, 1, accepted.StaleTransitions)
	snapshot := AcceptSnapshotParams{SnapshotID: f.attemptID + "-stale", WorkerID: f.workerID, AgentEpoch: "boot", ConnectionID: "stale", RcloneInstanceID: "new",
		Payload: json.RawMessage(`{}`), Attempts: []SnapshotAttempt{{AttemptID: f.attemptID, AssignmentVersion: 1, SchedulerEpoch: 7,
			State: agentcontract.ServerAttemptUnknown, Report: json.RawMessage(`{"rclone_execution":` + execution + `}`),
			LastError: json.RawMessage(`{"stage":"result_lost"}`)}}}
	observation, err := pg.AcceptSnapshot(ctx, snapshot)
	require.NoError(t, err)
	require.Zero(t, observation.Advanced)
	snapshot.ConnectionID, snapshot.SnapshotID = "live", f.attemptID+"-live"
	observation, err = pg.AcceptSnapshot(ctx, snapshot)
	require.NoError(t, err)
	require.Equal(t, 1, observation.Advanced)
	shard, ok := pg.GetShard(f.shardID)
	require.True(t, ok)
	require.Equal(t, model.ShardStatusUnknown, shard.Status, "the reconnect snapshot alone repairs the old running state")
	require.True(t, shard.RCDAssignmentHeld)
	event.EventID += "-live"
	event.DurableSequence++
	event.Payload = json.RawMessage(`{"connection_id":"live","stage":"result_lost","rclone_execution":` + execution + `}`)
	accepted, err = pg.AcceptDurableEvent(ctx, event)
	require.NoError(t, err)
	require.Zero(t, accepted.StaleTransitions)
	var generation, status string
	var job int64
	require.NoError(t, pg.pool.QueryRow(ctx, `SELECT a.rclone_instance_id,s.status,h.job_id FROM shard_attempts a
		JOIN shards s ON s.attempt_id=a.attempt_id JOIN independent_rcd_assignments h ON h.attempt_id=a.attempt_id
		WHERE a.attempt_id=$1`, f.attemptID).Scan(&generation, &status, &job))
	require.Equal(t, "old", generation)
	require.Equal(t, "unknown", status)
	require.EqualValues(t, 42, job)
	worker, _ := pg.GetWorker(f.workerID)
	require.Equal(t, 1, worker.ActiveShards)
}

func TestPostgresIndependentRCDOversizedStartsFreeDeliveryPage(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	f := seedUndeliverableAttempt(t, pg, "assigned", "assigned", 1, 7)
	_, err := pg.pool.Exec(ctx, `UPDATE workers SET connection_id='conn',node_uid='node',state_store_id='ledger',
		rclone_instance_id='rcd',active_shards=32 WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), "DELETE FROM independent_rcd_assignments WHERE worker_id=$1", f.workerID)
		_, _ = pg.pool.Exec(context.Background(), "DELETE FROM agent_commands WHERE worker_id=$1 AND command_id<>$2", f.workerID, f.commandID)
		_, _ = pg.pool.Exec(context.Background(), "DELETE FROM shard_attempts WHERE worker_id=$1 AND attempt_id<>$2", f.workerID, f.attemptID)
		_, _ = pg.pool.Exec(context.Background(), "DELETE FROM shards WHERE worker_id=$1 AND id<>$2", f.workerID, f.shardID)
	})
	_, err = pg.pool.Exec(ctx, `INSERT INTO shards(id,task_id,status,worker_id,attempt_id,assignment_version,scheduler_epoch,updated_at)
		SELECT $1||i,$2,'assigned',$3,$4||i,1,7,NOW() FROM generate_series(1,31) i`, f.shardID, f.taskID, f.workerID, f.attemptID)
	require.NoError(t, err)
	_, err = pg.pool.Exec(ctx, `INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status,updated_at)
		SELECT s.attempt_id,s.id,1,s.worker_id,1,7,'assigned',NOW() FROM shards s WHERE s.worker_id=$1 AND s.id<>$2`, f.workerID, f.shardID)
	require.NoError(t, err)
	_, err = pg.pool.Exec(ctx, `INSERT INTO agent_commands(command_id,worker_id,command_scope,resource_type,attempt_id,assignment_version,
		scheduler_epoch,command_type,payload,payload_hash,status,updated_at)
		SELECT a.attempt_id,$1,'attempt','shard',a.attempt_id,1,7,'start_copy','{}',decode('01','hex'),'sent',NOW()
		FROM shard_attempts a WHERE a.worker_id=$1 AND a.attempt_id<>$2`, f.workerID, f.attemptID)
	require.NoError(t, err)
	_, err = pg.pool.Exec(ctx, `INSERT INTO independent_rcd_assignments(shard_id,attempt_id,worker_id,command_id,state_store_id,node_uid,execute_id)
		SELECT s.id,c.attempt_id,c.worker_id,c.command_id,'ledger','node','rcd' FROM agent_commands c JOIN shards s ON s.attempt_id=c.attempt_id WHERE c.worker_id=$1`, f.workerID)
	require.NoError(t, err)
	_, err = pg.pool.Exec(ctx, `UPDATE agent_commands SET bound_node_uid='node',bound_state_store_id='ledger',bound_execute_id='rcd' WHERE worker_id=$1`, f.workerID)
	require.NoError(t, err)
	later := f.commandID + "-later"
	_, err = pg.pool.Exec(ctx, `INSERT INTO agent_commands(command_id,worker_id,command_scope,resource_type,
		scheduler_epoch,command_type,payload,payload_hash,status,created_at,updated_at)
		VALUES($1,$2,'worker','worker',7,'ping','{}',decode('01','hex'),'pending',NOW()+interval '1 second',NOW())`, later, f.workerID)
	require.NoError(t, err)
	query := ListCommandsForDeliveryParams{WorkerID: f.workerID, ConnectionID: "conn", Limit: 32}
	page, err := pg.ListCommandsForDelivery(ctx, query)
	require.NoError(t, err)
	require.Len(t, page, 32)
	for _, command := range page {
		require.NotEqual(t, later, command.CommandID)
		update, err := pg.FailUndeliverableCommand(ctx, FailUndeliverableCommandParams{WorkerID: f.workerID, CommandID: command.CommandID})
		require.NoError(t, err)
		require.False(t, update.AttemptTerminated)
	}
	page, err = pg.ListCommandsForDelivery(ctx, query)
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, later, page[0].CommandID)
	w, _ := pg.GetWorker(f.workerID)
	require.Equal(t, 32, w.ActiveShards)
	require.NoError(t, pg.ResetWorkerCommandDelivery(ctx, ResetWorkerCommandDeliveryParams{WorkerID: f.workerID}))
	page, err = pg.ListCommandsForDelivery(ctx, query)
	require.NoError(t, err)
	require.Len(t, page, 32)
	require.Equal(t, 0, page[0].RetryCount)
}

func TestPostgresIndependentRCDFailedReplayAfterRetry(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	f := seedUndeliverableAttempt(t, pg, "running", "running", 1, 7)
	_, err := pg.pool.Exec(ctx, `UPDATE agent_commands SET command_type='start_move',payload='{"start_move":{"dry_run":true}}' WHERE command_id=$1`, f.commandID)
	require.NoError(t, err)
	_, err = pg.pool.Exec(ctx, `INSERT INTO independent_rcd_assignments
		(shard_id,attempt_id,worker_id,command_id,state_store_id,node_uid,execute_id,job_id)
		VALUES($1,$2,$3,$4,'ledger','node','rcd',9)`, f.shardID, f.attemptID, f.workerID, f.commandID)
	require.NoError(t, err)
	// Commit a success before the failure in the same outcome batch.
	lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{LeaseKey: f.taskID, Owner: "primary", TTL: time.Minute})
	require.NoError(t, err)
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET agent_capabilities='["independent_rcd_v1"]',node_uid='node',
		rclone_instance_id='rcd',state_store_id='ledger' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	successID := "a-" + f.attemptID
	require.NoError(t, pg.CreateShard(&model.Shard{ID: successID, TaskID: f.taskID, Status: model.ShardStatusPending, CreatedAt: time.Now(), UpdatedAt: time.Now()}))
	execID := executionIdentity{StateStoreID: "ledger", NodeUID: "node", ExecuteID: "rcd", Group: successID}
	payload, err := json.Marshal(map[string]executionIdentity{"rclone_execution": execID})
	require.NoError(t, err)
	require.NoError(t, pg.CreateAssignmentAndCommand(ctx, CreateAssignmentAndCommandParams{
		LeaseKey: lease.LeaseKey, LeaseOwner: lease.Owner, SchedulerEpoch: lease.Epoch, WorkerID: f.workerID, ShardID: successID,
		AssignmentVersion: 1, AttemptID: successID, AttemptNumber: 1, CommandID: successID, CommandType: "start_copy", Payload: payload, PayloadHash: []byte("hash"),
	}))
	execID.JobID = 10
	successReport, err := json.Marshal(outcomeIdentity{OutcomeID: "success", Execution: execID})
	require.NoError(t, err)
	report, err := json.Marshal(outcomeIdentity{OutcomeID: "outcome", Execution: executionIdentity{StateStoreID: "ledger", NodeUID: "node", ExecuteID: "rcd", JobID: 9, Group: f.attemptID}})
	require.NoError(t, err)
	batch := AcceptSnapshotParams{WorkerID: f.workerID, AgentEpoch: "boot", SnapshotID: f.attemptID, RcloneInstanceID: "rcd", OutcomesOnly: true, Payload: json.RawMessage("{}"), Attempts: []SnapshotAttempt{
		{AttemptID: successID, AssignmentVersion: 1, SchedulerEpoch: lease.Epoch, State: agentcontract.ServerAttemptSucceeded, Report: successReport},
		{AttemptID: f.attemptID, AssignmentVersion: 1, SchedulerEpoch: 7, State: agentcontract.ServerAttemptFailed, Report: report, Progress: json.RawMessage(`{"completed_bytes":"5","total_bytes":"10"}`)},
	}}
	snapshot, err := pg.AcceptSnapshot(ctx, batch)
	require.NoError(t, err)
	require.Equal(t, []string{"success", "outcome"}, snapshot.ConfirmedOutcomes)
	require.Len(t, snapshot.Attempts, 2)
	require.True(t, snapshot.Attempts[1].RetryDecided)
	// Lose both the ACK and scheduler callback, then open a new primary.
	next, err := NewPG(ctx, os.Getenv("DATAFLUX_TEST_PG_DSN"), WithPGMaxShardRetries(1))
	require.NoError(t, err)
	defer next.Close()
	shard, ok := next.GetShard(f.shardID)
	require.True(t, ok)
	require.Equal(t, model.ShardStatusPending, shard.Status)
	require.Equal(t, 1, shard.Retries)
	require.NotNil(t, shard.NextRetryAt)
	retryAt := *shard.NextRetryAt
	require.WithinDuration(t, time.Now().Add(30*time.Second), retryAt, 5*time.Second)
	summaries, _, _ := next.ListShardSummariesByTaskPage(f.taskID, 0, 10, []string{"pending"}, "", "")
	require.Len(t, summaries, 1)
	require.NotNil(t, summaries[0].NextRetryAt)
	require.True(t, summaries[0].NextRetryAt.Equal(retryAt))
	for _, limit := range []int{0, 10} {
		for _, pending := range next.ListPendingShards(limit) {
			require.NotEqual(t, f.shardID, pending.ID)
		}
	}
	require.Zero(t, shard.BytesDone)
	require.EqualValues(t, 10, shard.TotalBytes)
	require.Nil(t, shard.FinishedAt)
	w, ok := next.GetWorker(f.workerID)
	require.True(t, ok)
	require.Zero(t, w.ActiveShards)
	batch.SnapshotID += "-replay"
	replay, err := next.AcceptSnapshot(ctx, batch)
	require.NoError(t, err)
	require.Equal(t, snapshot.ConfirmedOutcomes, replay.ConfirmedOutcomes)
	require.Empty(t, replay.Attempts)
	event, err := next.AcceptDurableEvent(ctx, AcceptDurableEventParams{WorkerID: f.workerID, AgentEpoch: "boot", DurableSequence: 1, EventID: f.attemptID, EventType: "job_failed", AttemptID: f.attemptID, AssignmentVersion: 1, SchedulerEpoch: 7, Payload: json.RawMessage("{}")})
	require.NoError(t, err)
	require.True(t, event.OutcomeAlreadySettled)
	require.EqualValues(t, 1, event.LastContiguousSequence)
	shard, ok = next.GetShard(f.shardID)
	require.True(t, ok)
	require.Equal(t, "pending", string(shard.Status))
	require.Equal(t, 1, shard.Retries)
	require.NotNil(t, shard.NextRetryAt)
	require.True(t, shard.NextRetryAt.Equal(retryAt))
	task, ok := next.GetTask(f.taskID)
	require.True(t, ok)
	require.Equal(t, model.TaskStatusRunning, task.Status)
	// Actually dispatch the retry under a new lease epoch without invoking
	// either of the original primary's callbacks.
	released, err := pg.ReleaseLease(ctx, ReleaseLeaseParams{LeaseKey: lease.LeaseKey, Owner: lease.Owner, Epoch: lease.Epoch})
	require.NoError(t, err)
	require.True(t, released)
	takeover, err := next.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{LeaseKey: lease.LeaseKey, Owner: "standby", TTL: time.Minute})
	require.NoError(t, err)
	require.Greater(t, takeover.Epoch, lease.Epoch)
	execID.Group = f.attemptID + "-retry"
	execID.JobID = 0
	payload, err = json.Marshal(map[string]executionIdentity{"rclone_execution": execID})
	require.NoError(t, err)
	assignment := CreateAssignmentAndCommandParams{LeaseKey: takeover.LeaseKey, LeaseOwner: takeover.Owner,
		SchedulerEpoch: takeover.Epoch, WorkerID: f.workerID, ShardID: f.shardID, AssignmentVersion: 2, AttemptID: execID.Group,
		AttemptNumber: 2, CommandID: execID.Group, CommandType: "start_copy", Payload: payload, PayloadHash: []byte("hash")}
	require.ErrorContains(t, next.CreateAssignmentAndCommand(ctx, assignment), "changed before assignment")
	_, err = next.pool.Exec(ctx, `UPDATE shards SET next_retry_at=NOW()-interval '1 second' WHERE id=$1`, f.shardID)
	require.NoError(t, err)
	require.NotEmpty(t, next.ListPendingShards(10))
	require.NoError(t, next.CreateAssignmentAndCommand(ctx, assignment))
	shard, ok = next.GetShard(f.shardID)
	require.True(t, ok)
	require.Nil(t, shard.NextRetryAt)
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM independent_rcd_assignments WHERE attempt_id=$1`, execID.Group)
	})
	execID.JobID = 11
	report, err = json.Marshal(outcomeIdentity{OutcomeID: "exhausted", Execution: execID})
	require.NoError(t, err)
	batch.SnapshotID += "-exhausted"
	batch.Attempts = []SnapshotAttempt{{AttemptID: execID.Group, AssignmentVersion: 2, SchedulerEpoch: takeover.Epoch, State: agentcontract.ServerAttemptFailed, Report: report}}
	exhausted, err := next.AcceptSnapshot(ctx, batch)
	require.NoError(t, err)
	require.Equal(t, []string{"exhausted"}, exhausted.ConfirmedOutcomes)
	require.Len(t, exhausted.Attempts, 1)
	require.True(t, exhausted.Attempts[0].RetryDecided)
	shard, ok = next.GetShard(f.shardID)
	require.True(t, ok)
	require.Equal(t, model.ShardStatusFailed, shard.Status)
	require.Equal(t, 1, shard.Retries)

}

func TestPostgresIndependentRCDExpiresOnlyUnsentStarts(t *testing.T) {
	pg := openIntegrationPG(t)
	for _, tc := range []struct {
		name        string
		claim, stop bool
		maxRetries  int
		want        string
	}{
		{"offline before first delivery", false, false, 1, "pending"},
		{"retries disabled", false, false, 0, "failed"},
		{"offline cancel", false, true, 1, "canceled"},
		{"claimed before deadline", true, false, 1, "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			pg.maxShardRetries = tc.maxRetries
			f := seedUndeliverableAttempt(t, pg, "assigned", "assigned", 1, 7)
			deadline := time.Now().UTC().Add(time.Minute)
			_, err := pg.pool.Exec(ctx, `UPDATE workers SET node_uid='node',state_store_id='ledger',rclone_instance_id='old',connection_id='conn',agent_epoch='boot' WHERE id=$1`, f.workerID)
			require.NoError(t, err)
			_, err = pg.pool.Exec(ctx, `UPDATE agent_commands SET status='pending',command_type='start_move',expires_at=$2,bound_node_uid='node',bound_state_store_id='ledger',bound_execute_id='old' WHERE command_id=$1`, f.commandID, deadline)
			require.NoError(t, err)
			_, err = pg.pool.Exec(ctx, `INSERT INTO independent_rcd_assignments(shard_id,attempt_id,worker_id,command_id,state_store_id,node_uid,execute_id)
				VALUES($1,$2,$3,$4,'ledger','node','old')`, f.shardID, f.attemptID, f.workerID, f.commandID)
			require.NoError(t, err)
			t.Cleanup(func() {
				_, _ = pg.pool.Exec(context.Background(), `DELETE FROM independent_rcd_assignments WHERE attempt_id=$1`, f.attemptID)
			})
			delivery := RecordCommandDeliveryParams{CommandID: f.commandID, ConnectionID: "conn", UpdatedAt: deadline.Add(-time.Second), NextRetryAt: deadline}
			if tc.claim {
				ok, err := pg.RecordCommandDelivery(ctx, delivery)
				require.NoError(t, err)
				require.True(t, ok)
				require.NoError(t, pg.ResetWorkerCommandDelivery(ctx, ResetWorkerCommandDeliveryParams{WorkerID: f.workerID, UpdatedAt: deadline}))
			}
			if tc.stop {
				lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{LeaseKey: f.taskID, Owner: "primary", TTL: time.Minute})
				require.NoError(t, err)
				require.NoError(t, pg.CreateAttemptCommand(ctx, CreateAttemptCommandParams{
					LeaseKey: lease.LeaseKey, LeaseOwner: lease.Owner, SchedulerEpoch: lease.Epoch, AssignmentSchedulerEpoch: 7, AssignmentVersion: 1,
					WorkerID: f.workerID, ShardID: f.shardID, AttemptID: f.attemptID, CommandID: "stop-" + f.commandID, CommandType: "stop_job", Payload: json.RawMessage("{}"), PayloadHash: []byte("hash"),
				}))
			}
			delivery.UpdatedAt = deadline.Add(time.Second)
			if !tc.claim {
				list, err := pg.ListCommandsForDelivery(ctx, ListCommandsForDeliveryParams{WorkerID: f.workerID, ConnectionID: "conn", Now: delivery.UpdatedAt})
				require.NoError(t, err)
				for _, c := range list {
					require.NotEqual(t, f.commandID, c.CommandID)
				}
				ok, err := pg.RecordCommandDelivery(ctx, delivery)
				require.NoError(t, err)
				require.False(t, ok)
			}
			// A replacement rcd cannot claim the old generation's pending start
			// even before its deadline. Its subsequent disconnect must not pin it.
			ok, err := pg.UpdateConnectionCAS(ctx, UpdateConnectionParams{WorkerID: f.workerID, ExpectedConnectionID: "conn", ConnectionID: "rotated",
				AgentEpoch: "boot", Connected: true, NodeUID: "node", StateStoreID: "ledger", RcloneInstanceID: "new", Capabilities: []string{agentcontract.IndependentRCDCapability}})
			require.NoError(t, err)
			require.True(t, ok)
			staleDisconnect, err := pg.DisconnectWorkerSession(ctx, DisconnectWorkerParams{WorkerID: f.workerID, ConnectionID: "conn", AgentEpoch: "boot"})
			require.NoError(t, err)
			require.False(t, staleDisconnect)
			reconnected, found := pg.GetShard(f.shardID)
			require.True(t, found)
			require.Equal(t, model.ShardStatusUnknown, reconnected.Status)
			require.True(t, reconnected.RCDAssignmentHeld)
			require.True(t, reconnected.RCDResolutionEligible)
			worker, found := pg.GetWorker(f.workerID)
			require.True(t, found)
			require.Equal(t, 1, worker.ActiveShards)
			if !tc.claim {
				early := delivery
				early.ConnectionID = "rotated"
				early.UpdatedAt = deadline.Add(-time.Second)
				claimed, err := pg.RecordCommandDelivery(ctx, early)
				require.NoError(t, err)
				require.False(t, claimed)
			}
			ok, err = pg.DisconnectWorkerSession(ctx, DisconnectWorkerParams{WorkerID: f.workerID, ConnectionID: "rotated", AgentEpoch: "boot", UpdatedAt: deadline})
			require.NoError(t, err)
			require.True(t, ok)
			// No connected session drives the expiry sweep.
			count, err := pg.ExpireUnsentIndependentStarts(ctx, delivery.UpdatedAt)
			require.NoError(t, err)
			if tc.claim {
				require.Zero(t, count)
			} else {
				require.Equal(t, 1, count)
			}
			count, err = pg.ExpireUnsentIndependentStarts(ctx, delivery.UpdatedAt)
			require.NoError(t, err)
			require.Zero(t, count)
			sh, ok := pg.GetShard(f.shardID)
			require.True(t, ok)
			require.Equal(t, tc.want, string(sh.Status))
			w, ok := pg.GetWorker(f.workerID)
			require.True(t, ok)
			var held bool
			err = pg.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM independent_rcd_assignments WHERE attempt_id=$1)`, f.attemptID).Scan(&held)
			require.NoError(t, err)
			require.Equal(t, tc.claim, held)
			if tc.claim {
				require.Equal(t, 1, w.ActiveShards)
				// A candidate selected before this delivery must also recheck
				// the command under lock, even though retry_count was reset.
				result, err := pg.closeUndeliverableCommand(ctx, FailUndeliverableCommandParams{CommandID: f.commandID, WorkerID: f.workerID, UpdatedAt: delivery.UpdatedAt}, independentStartExpired)
				require.NoError(t, err)
				require.False(t, result.AttemptTerminated)
			} else {
				require.Zero(t, w.ActiveShards)
				cmd, err := pg.GetAgentCommandOutcome(ctx, f.commandID)
				require.NoError(t, err)
				require.Equal(t, agentcontract.CommandExpired, cmd.Status)
			}
			if tc.want == "pending" {
				require.Equal(t, 1, sh.Retries)
			} else {
				require.Zero(t, sh.Retries)
			}
			if tc.stop {
				var stop string
				require.NoError(t, pg.pool.QueryRow(ctx, `SELECT status FROM agent_commands WHERE command_id=$1`, "stop-"+f.commandID).Scan(&stop))
				require.Equal(t, "completed", stop)
			}
		})
	}
}
