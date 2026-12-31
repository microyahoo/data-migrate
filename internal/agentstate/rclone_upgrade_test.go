package agentstate

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRcloneUpgradeClosesOnlyStoppedGeneration(t *testing.T) {
	ctx := t.Context()
	state, err := Open(filepath.Join(t.TempDir(), "agent.db"))
	require.NoError(t, err)
	defer state.Close()
	_, err = state.db.ExecContext(ctx, `
		INSERT INTO command_receipts(command_id,payload,payload_hash,status,received_at,updated_at)
		VALUES('old',X'',X'01','received','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z'),('new',X'',X'02','received','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z'),
			('stop',X'',X'03','received','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z');
		INSERT INTO task_attempts(attempt_id,command_id,worker_id,assignment_version,scheduler_epoch,rclone_instance_id,state,updated_at)
		VALUES('a','old','worker',1,1,'old','unknown','2026-01-01T00:00:00Z'),('b','new','worker',1,1,'new','running','2026-01-01T00:00:00Z');
		INSERT INTO copy_steps(command_id,job_group,generation) VALUES('old','copy','old');
		INSERT INTO stop_intents VALUES('stop','a',1,1);
	`)
	require.NoError(t, err)
	require.NoError(t, state.RecordRcloneUpgrade(ctx, "old"))
	require.NoError(t, state.ReconcileRcloneUpgrade(ctx, "old"))
	// An ordinary restart after an aborted upgrade must not fail old work.
	require.NoError(t, state.ReconcileRcloneUpgrade(ctx, "ordinary-restart"))
	stopped, err := state.StoppedRcloneGenerations(ctx, "ordinary-restart")
	require.NoError(t, err)
	require.Empty(t, stopped)
	attempts, err := state.ListRecoverableAttempts(ctx)
	require.NoError(t, err)
	require.Len(t, attempts, 2)

	require.NoError(t, state.RecordRcloneUpgrade(ctx, "old"))
	require.NoError(t, state.RecordRcloneUpgrade(ctx, "new"))
	require.NoError(t, state.ReconcileRcloneUpgrade(ctx, "new"))
	attempts, err = state.ListRecoverableAttempts(ctx)
	require.NoError(t, err)
	require.Len(t, attempts, 1)
	require.Equal(t, "b", attempts[0].AttemptID)
	for _, id := range []string{"old", "stop"} {
		finished, err := state.CommandFinished(ctx, id)
		require.NoError(t, err)
		require.True(t, finished)
	}
	var finished bool
	require.NoError(t, state.db.QueryRowContext(ctx, "SELECT finished FROM copy_steps WHERE job_group='copy'").Scan(&finished))
	require.True(t, finished)
	stopped, err = state.StoppedRcloneGenerations(ctx, "new")
	require.NoError(t, err)
	require.Equal(t, []string{"old"}, stopped)
	require.NoError(t, state.AcknowledgeRcloneUpgrade(ctx, stopped))
	stopped, err = state.StoppedRcloneGenerations(ctx, "new")
	require.NoError(t, err)
	require.Empty(t, stopped)
}
