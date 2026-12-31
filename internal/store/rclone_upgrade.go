package store

import (
	"context"
	"errors"

	"github.com/microyahoo/dataflux/internal/agentcontract"
)

type RcloneUpgradeReconcileParams struct {
	WorkerID, ConnectionID, NodeUID, StateStoreID, CurrentGeneration string
	StoppedGenerations                                               []string
	PendingOutcomeAttempts                                           []string
}

// FinishRcloneUpgrade releases assignments owned by daemons stopped by the
// installer. The hold is the source of truth, including starts that were
// claimed by the Server but never recorded in the Agent's SQLite ledger.
func (p *PG) FinishRcloneUpgrade(ctx context.Context, v RcloneUpgradeReconcileParams) ([]AcceptDurableEventResult, error) {
	if v.WorkerID == "" || v.ConnectionID == "" || v.NodeUID == "" || v.StateStoreID == "" || v.CurrentGeneration == "" {
		return nil, errors.New("rclone upgrade reconciliation requires a connected installation identity")
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	const stopped = `h.worker_id=$1 AND h.node_uid=$2 AND h.state_store_id=$3
		AND COALESCE(h.observed_execute_id,h.execute_id)=ANY($4)
		AND COALESCE(h.observed_execute_id,h.execute_id)<>$5
		AND NOT (h.attempt_id=ANY(COALESCE($6::text[],ARRAY[]::text[])))`
	// Leave these holds for the normal outcome replay, which verifies the
	// execution identity before applying the Agent's durable result.
	args := []any{v.WorkerID, v.NodeUID, v.StateStoreID, v.StoppedGenerations, v.CurrentGeneration, v.PendingOutcomeAttempts}
	// Use the same lock order as dispatch and manual retry.
	if _, err := tx.Exec(ctx, `SELECT id FROM tasks WHERE id IN (
		SELECT s.task_id FROM independent_rcd_assignments h JOIN shards s ON s.id=h.shard_id
		WHERE `+stopped+`) ORDER BY id FOR SHARE`, args...); err != nil {
		return nil, err
	}
	if err := lockWorkerReconcile(ctx, tx, v.WorkerID); err != nil {
		return nil, err
	}
	var worker string
	if err := tx.QueryRow(ctx, `SELECT id FROM workers WHERE id=$1 AND connection_state='connected'
		AND node_uid=$2 AND state_store_id=$3 AND rclone_instance_id=$4 AND connection_id=$5`,
		v.WorkerID, v.NodeUID, v.StateStoreID, v.CurrentGeneration, v.ConnectionID).Scan(&worker); err != nil {
		return nil, err
	}
	const detail = `{"code":"ERROR_CODE_RCLONE_UNAVAILABLE","reason":"rclone_upgrade","user_message":"rclone 升级中断了传输，请在升级完成后手动重试"}`
	rows, err := tx.Query(ctx, `
		WITH locked AS (
			SELECT a.attempt_id FROM shard_attempts a JOIN independent_rcd_assignments h ON h.attempt_id=a.attempt_id
			WHERE `+stopped+` ORDER BY a.attempt_id FOR UPDATE OF a
		), stopped AS (
			DELETE FROM independent_rcd_assignments h USING locked l, shards s, tasks t
			WHERE h.attempt_id=l.attempt_id AND s.id=h.shard_id AND s.attempt_id=h.attempt_id AND t.id=s.task_id
			RETURNING h.attempt_id,h.shard_id,h.command_id,h.stop_command_id,s.task_id,
				CASE WHEN t.status IN ('canceling','canceled','deleting') OR t.manifest_state='reverted'
					THEN 'canceled' ELSE 'failed' END AS status
		), attempts AS (
			UPDATE shard_attempts a SET status=x.status,stage='rclone_upgrade',finished_at=now(),updated_at=now(),
				error_detail=CASE WHEN x.status='failed' THEN $7::jsonb END
			FROM stopped x WHERE a.attempt_id=x.attempt_id
		), commands AS (
			UPDATE agent_commands c SET status=CASE WHEN c.command_id=x.command_id THEN 'failed' ELSE 'completed' END,
				closed_by='server',updated_at=now(),
				last_error=CASE WHEN c.command_id=x.command_id THEN $7::jsonb END
			FROM stopped x WHERE c.command_id IN (x.command_id,x.stop_command_id)
				AND c.status NOT IN ('completed','failed','expired')
		)
		UPDATE shards s SET status=x.status,finished_at=now(),updated_at=now(),next_retry_at=NULL,
			last_error=CASE WHEN x.status='failed' THEN $7::jsonb->>'user_message' ELSE '' END,
			last_error_detail=CASE WHEN x.status='failed' THEN $7::jsonb END
		FROM stopped x WHERE s.id=x.shard_id AND s.attempt_id=x.attempt_id
		RETURNING x.attempt_id,x.shard_id,x.task_id,x.status`, append(args, detail)...)
	if err != nil {
		return nil, err
	}
	var updates []AcceptDurableEventResult
	for rows.Next() {
		update := AcceptDurableEventResult{WorkerID: worker, RetryDecided: true}
		var state string
		if err := rows.Scan(&update.AttemptID, &update.ShardID, &update.TaskID, &state); err != nil {
			rows.Close()
			return nil, err
		}
		update.AttemptState = agentcontract.ServerAttemptState(state)
		updates = append(updates, update)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(updates) > 0 {
		if _, err := tx.Exec(ctx, `UPDATE workers SET active_shards=GREATEST(0,active_shards-$2) WHERE id=$1`, worker, len(updates)); err != nil {
			return nil, err
		}
	}
	return updates, tx.Commit(ctx)
}
