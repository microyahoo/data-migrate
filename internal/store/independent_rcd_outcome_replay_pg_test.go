package store

import (
	"encoding/json"
	"testing"

	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

func outcomeAttemptSnapshot(item *agentv1.AttemptSnapshot) SnapshotAttempt {
	report, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(item)
	if err != nil {
		panic(err)
	}
	var progress json.RawMessage
	if item.GetProgress() != nil {
		encoded, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(item.GetProgress())
		if err != nil {
			panic(err)
		}
		progress = encoded
	}
	var state agentcontract.ServerAttemptState
	switch item.GetState() {
	case agentv1.JobState_JOB_STATE_SUCCEEDED:
		state = agentcontract.ServerAttemptSucceeded
	case agentv1.JobState_JOB_STATE_FAILED:
		state = agentcontract.ServerAttemptFailed
	case agentv1.JobState_JOB_STATE_CANCELED:
		state = agentcontract.ServerAttemptCanceled
	case agentv1.JobState_JOB_STATE_INTERRUPTED:
		state = agentcontract.ServerAttemptInterrupted
	default:
		panic("unexpected state")
	}
	return SnapshotAttempt{AttemptID: item.GetAttemptId(), AssignmentVersion: item.GetAssignmentVersion(),
		SchedulerEpoch: item.GetSchedulerEpoch(), State: state, Progress: progress, Report: report}
}

func outcomeParams(f undeliverableFixture, generation string, items ...*agentv1.AttemptSnapshot) AcceptSnapshotParams {
	attempts := make([]SnapshotAttempt, 0, len(items))
	for _, item := range items {
		attempts = append(attempts, outcomeAttemptSnapshot(item))
	}
	return AcceptSnapshotParams{SnapshotID: f.attemptID + "-outcome", WorkerID: f.workerID, AgentEpoch: "boot",
		ConnectionID: "conn", RcloneInstanceID: generation, OutcomesOnly: true, Payload: json.RawMessage("{}"), Attempts: attempts}
}

func TestPostgresIndependentRCDOutcomeAfterStopAcknowledged(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	f := seedUndeliverableAttempt(t, pg, "stopping", "running", 1, 7)
	_, err := pg.pool.Exec(ctx, `UPDATE workers SET connection_id='conn',agent_epoch='boot',node_uid='node',
		state_store_id='ledger',rclone_instance_id='gen-1',agent_capabilities='["independent_rcd_v1"]' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	_, err = pg.pool.Exec(ctx, `UPDATE agent_commands SET command_type='start_size' WHERE command_id=$1`, f.commandID)
	require.NoError(t, err)
	_, err = pg.pool.Exec(ctx, `INSERT INTO independent_rcd_assignments
		(shard_id,attempt_id,worker_id,command_id,state_store_id,node_uid,execute_id,job_id,observed_execute_id)
		VALUES($1,$2,$3,$4,'ledger','node','gen-1',9,'gen-1')`, f.shardID, f.attemptID, f.workerID, f.commandID)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(t.Context(), `DELETE FROM independent_rcd_assignments WHERE attempt_id=$1`, f.attemptID)
	})
	output := []byte(`{"count":2,"bytes":100}`)
	item := &agentv1.AttemptSnapshot{
		AttemptId: f.attemptID, AssignmentVersion: 1, SchedulerEpoch: 7,
		State:     agentv1.JobState_JOB_STATE_SUCCEEDED,
		Progress:  &agentv1.Progress{CompletedBytes: 100, TotalBytes: 100, CompletedFiles: 2, TotalFiles: 2},
		OutcomeId: "outcome-1", ResultId: "size-result", SizeOutput: output,
		RcloneExecution: &agentv1.RcloneExecution{NodeUid: "node", StateStoreId: "ledger", ExecuteId: "gen-1", Group: f.attemptID, JobId: 9},
	}
	accepted, err := pg.AcceptSnapshot(ctx, outcomeParams(f, "gen-1", item))
	require.NoError(t, err)
	require.Equal(t, []string{"outcome-1"}, accepted.ConfirmedOutcomes)
	shard, ok := pg.GetShard(f.shardID)
	require.True(t, ok)
	require.Equal(t, "succeeded", string(shard.Status))
}

// A settled outcome is acknowledged after its assignment row is gone and the
// attempt row is terminal, regardless of which generation the attempt row
// recorded (paths that close an assignment leave rclone_instance_id empty).
func TestPostgresIndependentRCDSettledOutcomeAcknowledged(t *testing.T) {
	for _, tc := range []struct{ name, stored string }{
		{"empty attempt generation", ""},
		{"assigned generation", "gen-1"},
		{"unrelated generation", "gen-9"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pg := openIntegrationPG(t)
			ctx := t.Context()
			f := seedUndeliverableAttempt(t, pg, "canceled", "canceled", 1, 7)
			_, err := pg.pool.Exec(ctx, `UPDATE workers SET connection_id='conn',agent_epoch='boot',node_uid='node',
				state_store_id='ledger',rclone_instance_id='gen-3',agent_capabilities='["independent_rcd_v1"]' WHERE id=$1`, f.workerID)
			require.NoError(t, err)
			_, err = pg.pool.Exec(ctx, `UPDATE shard_attempts SET rclone_instance_id=$2 WHERE attempt_id=$1`, f.attemptID, tc.stored)
			require.NoError(t, err)
			before, ok := pg.GetWorker(f.workerID)
			require.True(t, ok)
			item := &agentv1.AttemptSnapshot{
				AttemptId: f.attemptID, AssignmentVersion: 1, SchedulerEpoch: 7,
				State:           agentv1.JobState_JOB_STATE_CANCELED,
				OutcomeId:       "outcome-3",
				RcloneExecution: &agentv1.RcloneExecution{NodeUid: "node", StateStoreId: "ledger", ExecuteId: "gen-2", AssignedExecuteId: "gen-1", Group: f.attemptID, JobId: 9},
			}
			accepted, err := pg.AcceptSnapshot(ctx, outcomeParams(f, "gen-3", item))
			require.NoError(t, err)
			require.Equal(t, []string{"outcome-3"}, accepted.ConfirmedOutcomes)
			shard, ok := pg.GetShard(f.shardID)
			require.True(t, ok)
			require.Equal(t, "canceled", string(shard.Status))
			var attemptStatus string
			require.NoError(t, pg.pool.QueryRow(ctx, `SELECT status FROM shard_attempts WHERE attempt_id=$1`, f.attemptID).Scan(&attemptStatus))
			require.Equal(t, "canceled", attemptStatus)
			after, ok := pg.GetWorker(f.workerID)
			require.True(t, ok)
			require.Equal(t, before.ActiveShards, after.ActiveShards)
		})
	}
}
