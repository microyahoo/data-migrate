package store

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/model"
)

func TestPostgresRcloneUpgradeFailsShardsForManualRetry(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	for _, tc := range []struct {
		name, attempt, shard, task string
		job                        any
		want                       model.ShardStatus
	}{
		{"running", "running", "running", "running", 9, model.ShardStatusFailed},
		{"claimed", "assigned", "assigned", "running", nil, model.ShardStatusFailed},
		{"canceling", "cancel_requested", "running", "canceling", 9, model.ShardStatusCanceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := seedUndeliverableAttempt(t, pg, tc.attempt, tc.shard, 1, 7)
			_, err := pg.pool.Exec(ctx, `UPDATE tasks SET status=$2 WHERE id=$1`, f.taskID, tc.task)
			require.NoError(t, err)
			_, err = pg.pool.Exec(ctx, `INSERT INTO independent_rcd_assignments
				(shard_id,attempt_id,worker_id,command_id,state_store_id,node_uid,execute_id,job_id)
				VALUES($1,$2,$3,$4,'ledger','node','old',$5)`, f.shardID, f.attemptID, f.workerID, f.commandID, tc.job)
			require.NoError(t, err)
			t.Cleanup(func() {
				_, _ = pg.pool.Exec(ctx, "DELETE FROM independent_rcd_assignments WHERE attempt_id=$1", f.attemptID)
			})
			connection := UpdateConnectionParams{WorkerID: f.workerID, ConnectionID: "new-connection",
				AgentEpoch: "new-agent", NodeUID: "node", StateStoreID: "ledger", RcloneInstanceID: "old", Connected: true}
			ok, err := pg.UpdateConnectionCAS(ctx, connection)
			require.NoError(t, err)
			require.True(t, ok)
			report := RcloneUpgradeReconcileParams{WorkerID: f.workerID, ConnectionID: connection.ConnectionID,
				NodeUID: connection.NodeUID, StateStoreID: connection.StateStoreID, CurrentGeneration: "old",
				StoppedGenerations: []string{"old"}}
			updates, err := pg.FinishRcloneUpgrade(ctx, report)
			require.NoError(t, err)
			require.Empty(t, updates)

			connection.RcloneInstanceID = "new"
			ok, err = pg.UpdateConnectionCAS(ctx, connection)
			require.NoError(t, err)
			require.True(t, ok)
			report.CurrentGeneration = "new"
			updates, err = pg.FinishRcloneUpgrade(ctx, report)
			require.NoError(t, err)
			require.Len(t, updates, 1)
			require.Equal(t, f.attemptID, updates[0].AttemptID)
			require.EqualValues(t, tc.want, updates[0].AttemptState)
			require.True(t, updates[0].RetryDecided)

			shard, ok := pg.GetShard(f.shardID)
			require.True(t, ok)
			require.Equal(t, tc.want, shard.Status)
			require.False(t, shard.RCDAssignmentHeld)
			require.Zero(t, shard.Retries)
			command, err := pg.GetAgentCommandOutcome(ctx, f.commandID)
			require.NoError(t, err)
			require.EqualValues(t, agentcontract.CommandFailed, command.Status)

			updates, err = pg.FinishRcloneUpgrade(ctx, report)
			require.NoError(t, err)
			require.Empty(t, updates)
			worker, ok := pg.GetWorker(f.workerID)
			require.True(t, ok)
			require.Zero(t, worker.ActiveShards)
		})
	}
}
