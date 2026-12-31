package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// WorkerUpgrade is the most recent request for this worker, including after
// disconnect or failover. A deadline without an outcome is reported as unknown.
type WorkerUpgrade struct {
	AwaitingReceipt bool   `json:"awaiting_receipt,omitempty" doc:"An expired, delivered request still awaits a receipt from the current Worker installation."`
	IncludeRclone   bool   `json:"include_rclone,omitempty" doc:"Whether the upgrade also replaces rclone."`
	BatchID         string `json:"batch_id,omitempty" doc:"Batch containing this upgrade, if any."`
	CommandID       string `json:"command_id" doc:"Durable upgrade command ID. Empty while waiting for a batch slot or when already at the target."`
	TargetVersion   string `json:"target_version" doc:"Pinned release identifier."`
	Status          string `json:"status" doc:"waiting, queued, running, succeeded, rolled_back, failed, interrupted, expired, unknown, or current."`
	Detail          string `json:"detail,omitempty" doc:"Agent diagnostic for a failed request."`
}

const upgradeStatusSQL = `CASE WHEN status='completed' THEN 'succeeded'
	     WHEN status='failed' THEN COALESCE(last_error->'metadata'->>'upgrade_status','failed')
	     WHEN status='expired' OR (status='pending' AND expires_at <= now()) THEN 'expired'
	     WHEN expires_at <= now() THEN 'unknown'
	     WHEN status='pending' THEN 'queued'
	     ELSE 'running' END`

const upgradeIncludesRcloneSQL = `COALESCE((payload->'upgrade_agent'->>'include_rclone')::boolean,false)`

// An expired, delivered request can only be settled by the installation that
// received it. Until expiry an outstanding upgrade blocks replacement installs too.
const sameUpgradeInstallationSQL = `(c.bound_node_uid=w.node_uid AND c.bound_state_store_id=w.state_store_id)`

var blockingUpgradeSQL = activeUpgradeSQL + ` AND (c.expires_at IS NULL OR c.expires_at>now() OR ` + sameUpgradeInstallationSQL + `)`

const workerUpgradeIDsSQL = `SELECT c.command_id FROM agent_commands c
	WHERE c.worker_id=w.id AND c.command_type='upgrade_agent'`
const latestUpgradeOrderSQL = ` ORDER BY c.created_at DESC,c.command_id DESC LIMIT 1`

func (p *PG) LatestWorkerUpgrade(ctx context.Context, id string) (*WorkerUpgrade, error) {
	return p.WorkerUpgrade(ctx, id, "")
}

// WorkerUpgrade reads the requested command. Without an ID, a waiting batch
// reservation takes precedence, followed by an outstanding upgrade applicable to
// this installation, then its Worker's most recent history.
func (p *PG) WorkerUpgrade(ctx context.Context, workerID, commandID string) (*WorkerUpgrade, error) {
	var result WorkerUpgrade
	err := p.pool.QueryRow(ctx, `SELECT batch_id,command_id,target,status,detail,include_rclone,awaiting_receipt FROM (
		SELECT 0 AS priority,batch_id::text,'' AS command_id,target_version AS target,'waiting' AS status,'' AS detail,false AS include_rclone,false AS awaiting_receipt
		FROM worker_upgrade_batch_items WHERE worker_id=$1 AND decision='waiting' AND $2::text=''
		UNION ALL
		SELECT 1,COALESCE(i.batch_id::text,''),h.command_id,h.target,h.status,h.detail,h.include_rclone,
			h.status='unknown' AND COALESCE(h.bound_node_uid=w.node_uid AND h.bound_state_store_id=w.state_store_id,false)
		FROM workers w CROSS JOIN LATERAL (
			SELECT c.command_id,c.payload->'upgrade_agent'->>'target_version' AS target, `+upgradeStatusSQL+` AS status,
				COALESCE(last_error->>'technical_message',last_error->>'user_message','') AS detail, `+upgradeIncludesRcloneSQL+` AS include_rclone,
				bound_node_uid,bound_state_store_id FROM agent_commands c
			WHERE c.worker_id=w.id AND c.command_type='upgrade_agent' AND c.command_id=COALESCE(NULLIF($2::text,''),
				(`+workerUpgradeIDsSQL+` AND `+blockingUpgradeSQL+latestUpgradeOrderSQL+`),
				(`+workerUpgradeIDsSQL+latestUpgradeOrderSQL+`))
		) h
		LEFT JOIN worker_upgrade_batch_items i ON i.command_id=h.command_id WHERE w.id=$1
	) u ORDER BY priority LIMIT 1`, workerID, commandID).Scan(&result.BatchID, &result.CommandID, &result.TargetVersion, &result.Status, &result.Detail, &result.IncludeRclone, &result.AwaitingReceipt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// Caller holds the worker row lock. Check the target and installation again
// here so a reconnect cannot move the request between validation and enqueue.
func queueWorkerUpgrade(ctx context.Context, tx pgx.Tx, params CreateAgentCommandParams, epoch int64, node, ledger string) ([]string, error) {
	var valid, current bool
	err := tx.QueryRow(ctx, `SELECT connection_state='connected' AND agent_capabilities ? 'agent_upgrade_v1'
		AND node_uid<>'' AND state_store_id<>'' AND agent_version<>''
		AND (NOT ($2::jsonb->'upgrade_agent' @> '{"include_rclone":true}') OR
			(agent_capabilities ? 'rclone_upgrade_v1' AND scheduling_disabled AND scheduling_reason='operator_disabled'))
		AND node_uid=$2::jsonb->'upgrade_agent'->>'node_uid'
		AND state_store_id=$2::jsonb->'upgrade_agent'->>'state_store_id'
		AND available_agent_version=$2::jsonb->'upgrade_agent'->>'target_version',
		agent_version=available_agent_version AND NOT ($2::jsonb->'upgrade_agent' @> '{"include_rclone":true}')
		FROM workers WHERE id=$1`, params.WorkerID, params.Payload).Scan(&valid, &current)
	if err != nil {
		return nil, err
	}
	if !valid {
		return nil, ErrUpgradeConflict
	}
	var commandID string
	var reusable bool
	err = tx.QueryRow(ctx, `SELECT c.command_id, COALESCE(`+sameUpgradeInstallationSQL+`
			AND c.payload->'upgrade_agent'=$2::jsonb->'upgrade_agent',false) AS reusable
		FROM agent_commands c JOIN workers w ON w.id=c.worker_id
		WHERE c.worker_id=$1 AND c.command_type='upgrade_agent' AND `+blockingUpgradeSQL+`
		ORDER BY reusable ASC,c.created_at DESC,c.command_id DESC LIMIT 1`,
		params.WorkerID, params.Payload).Scan(&commandID, &reusable)
	if err == nil {
		if !reusable {
			return nil, ErrUpgradeConflict
		}
		return []string{commandID}, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	// On reconnect the candidate can already report its new version while the
	// helper is still checking readiness. Always reuse an active request first.
	if current {
		return nil, nil
	}
	if err := insertAgentCommand(ctx, tx, params, epoch, node, ledger); err != nil {
		return nil, err
	}
	return []string{params.CommandID}, nil
}

var ErrUpgradeConflict = errors.New("Worker installation, active upgrade or advertised release changed")
