package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/microyahoo/dataflux/internal/agentcontract"
)

type WorkerUpgradeTarget struct {
	WorkerID      string `json:"worker_id" minLength:"1" maxLength:"256" doc:"Worker ID selected by the administrator."`
	TargetVersion string `json:"target_version" minLength:"1" maxLength:"128" doc:"Exact release advertised for this Worker."`
}

type WorkerUpgradeBatchItem struct {
	WorkerUpgradeTarget
	SlotReleased bool   `json:"slot_released,omitempty" doc:"The batch released this slot while the original command outcome was unknown."`
	CommandID    string `json:"command_id,omitempty" doc:"Durable Agent command ID after admission."`
	Status       string `json:"status" doc:"Batch decision or Agent command outcome, including waiting, withdrawn, skipped, current, queued, running, unknown, succeeded, rolled_back, interrupted, failed or expired."`
	Detail       string `json:"detail,omitempty" doc:"Agent diagnostic when the request fails."`
}

type WorkerUpgradeBatch struct {
	ID            string                   `json:"batch_id" doc:"Stable identifier for this selection."`
	MaxConcurrent int                      `json:"max_concurrent" doc:"Maximum simultaneous unresolved requests in this batch."`
	Items         []WorkerUpgradeBatchItem `json:"items" doc:"Original targets in selection order, with their current outcomes."`
}

type WaitingWorkerUpgrade struct {
	WorkerUpgradeTarget
	BatchID, NodeUID, StateStoreID string
}

type batchReader interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func readWorkerUpgradeBatch(ctx context.Context, db batchReader, id string) (*WorkerUpgradeBatch, error) {
	rows, err := db.Query(ctx, `SELECT i.max_concurrent,i.worker_id,i.target_version,COALESCE(i.command_id,''),i.decision='released',
		CASE WHEN i.command_id IS NULL THEN i.decision ELSE `+upgradeStatusSQL+` END,
		COALESCE(c.last_error->>'technical_message',c.last_error->>'user_message','')
		FROM worker_upgrade_batch_items i LEFT JOIN agent_commands c USING(command_id)
		WHERE i.batch_id=$1 ORDER BY i.position`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	b := &WorkerUpgradeBatch{ID: id}
	for rows.Next() {
		var item WorkerUpgradeBatchItem
		if err := rows.Scan(&b.MaxConcurrent, &item.WorkerID, &item.TargetVersion, &item.CommandID, &item.SlotReleased, &item.Status, &item.Detail); err != nil {
			return nil, err
		}
		b.Items = append(b.Items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(b.Items) == 0 {
		return nil, nil
	}
	return b, nil
}

func (p *PG) WorkerUpgradeBatch(ctx context.Context, id string) (*WorkerUpgradeBatch, error) {
	return readWorkerUpgradeBatch(ctx, p.pool, id)
}

// Persist the complete selection and pin each installation before any delivery.
// Replaying a request ID after a lost HTTP response returns the original batch.
func (p *PG) CreateWorkerUpgradeBatch(ctx context.Context, id string, limit int, targets []WorkerUpgradeTarget) (*WorkerUpgradeBatch, error) {
	if len(targets) == 0 || len(targets) > 100 || limit < 1 || limit > 10 {
		return nil, ErrUpgradeConflict
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, id); err != nil {
		return nil, err
	}
	existing, err := readWorkerUpgradeBatch(ctx, tx, id)
	if err != nil {
		return nil, err
	}
	if existing != nil {
		if existing.MaxConcurrent == limit && slices.EqualFunc(existing.Items, targets, func(item WorkerUpgradeBatchItem, t WorkerUpgradeTarget) bool { return item.WorkerUpgradeTarget == t }) {
			return existing, nil
		}
		return nil, fmt.Errorf("%w: batch %s already has a different selection or concurrency limit", ErrUpgradeConflict, id)
	}
	ids := make([]string, len(targets))
	versions := make([]string, len(targets))
	for i, t := range targets {
		ids[i] = t.WorkerID
		versions[i] = t.TargetVersion
	}
	// Serialize overlapping selections and single-worker requests in worker ID order.
	rows, err := tx.Query(ctx, `SELECT id FROM workers WHERE deleted_at IS NULL AND id=ANY($1) ORDER BY id FOR UPDATE`, ids)
	if err != nil {
		return nil, err
	}
	workers, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	rows, err = tx.Query(ctx, `WITH selected AS MATERIALIZED (
		SELECT t.id,t.pos,t.version,w.node_uid,w.state_store_id, CASE
			WHEN w.id IS NULL THEN 'Worker missing or deleted'
			WHEN w.connection_state<>'connected' THEN 'offline'
			WHEN NOT (w.agent_capabilities ? 'agent_upgrade_v1') THEN 'remote upgrade unsupported'
			WHEN w.node_uid='' OR w.state_store_id='' OR w.agent_version='' THEN 'installation identity or Agent version missing'
			WHEN w.available_agent_version<>t.version THEN 'advertised release changed'
			WHEN EXISTS (SELECT FROM agent_commands c WHERE c.worker_id=w.id AND c.command_type='upgrade_agent'
				AND `+blockingUpgradeSQL+`)
				THEN 'upgrade already in progress'
			END AS reason
		FROM unnest($3::text[], $4::text[]) WITH ORDINALITY t(id,version,pos)
		LEFT JOIN workers w ON w.id=t.id AND w.id=ANY($5)
	), inserted AS (
		INSERT INTO worker_upgrade_batch_items(batch_id,position,max_concurrent,worker_id,target_version,node_uid,state_store_id)
		SELECT $1,pos,$2,id,version,node_uid,state_store_id FROM selected WHERE reason IS NULL
		ON CONFLICT DO NOTHING RETURNING worker_id
	)
	SELECT s.id,COALESCE(s.reason,'already waiting in another batch') FROM selected s
	LEFT JOIN inserted ON worker_id=s.id WHERE worker_id IS NULL ORDER BY s.pos`, id, limit, ids, versions, workers)
	if err != nil {
		return nil, err
	}
	conflicts, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (string, error) {
		var worker, reason string
		err := row.Scan(&worker, &reason)
		return fmt.Sprintf("%s (%s)", worker, reason), err
	})
	if err != nil {
		return nil, err
	}
	if len(conflicts) > 0 {
		return nil, fmt.Errorf("%w: %s", ErrUpgradeConflict, strings.Join(conflicts, ", "))
	}
	b, err := readWorkerUpgradeBatch(ctx, tx, id)
	if err != nil {
		return nil, err
	}
	return b, tx.Commit(ctx)
}

// A sent request without a terminal receipt can still be replacing the Agent.
// A pending request past its deadline can no longer be claimed.
var activeUpgradeSQL = `c.status IN (` + agentcontract.NonTerminalCommandStatusSQL + `) AND
	(c.status<>'pending' OR c.expires_at IS NULL OR c.expires_at>now())`

// Disconnection retains the installation identity. Only an expired delivered
// request and positive evidence of another node or ledger can free its slot.
// Deliberately a strict subset of the non-terminal set: pending never reached
// the Agent, so it cannot be replaced by a different installation.
const replacedUpgradeSQL = `c.expires_at<=now() AND c.status IN ('sent','acked','executing','unknown')
	AND ((w.node_uid<>'' AND w.node_uid<>active.node_uid) OR (w.state_store_id<>'' AND w.state_store_id<>active.state_store_id))`

var occupiedUpgradeSlotsSQL = `SELECT count(*) FROM worker_upgrade_batch_items active
	JOIN agent_commands c ON c.command_id=active.command_id
	LEFT JOIN workers w ON w.id=active.worker_id
	WHERE active.batch_id=i.batch_id AND active.decision='submitted' AND ` + activeUpgradeSQL

func (p *PG) WaitingWorkerUpgrades(ctx context.Context) ([]WaitingWorkerUpgrade, error) {
	rows, err := p.pool.Query(ctx, `SELECT i.batch_id::text,t.worker_id,t.target_version,t.node_uid,t.state_store_id
		FROM (SELECT DISTINCT batch_id,max_concurrent FROM worker_upgrade_batch_items WHERE decision='waiting') i
		CROSS JOIN LATERAL (SELECT * FROM worker_upgrade_batch_items WHERE batch_id=i.batch_id AND decision='waiting'
			ORDER BY position LIMIT greatest(0,i.max_concurrent-(`+occupiedUpgradeSlotsSQL+` AND (`+replacedUpgradeSQL+`) IS NOT TRUE))) t
		ORDER BY t.position,i.batch_id LIMIT 16`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (WaitingWorkerUpgrade, error) {
		var t WaitingWorkerUpgrade
		err := row.Scan(&t.BatchID, &t.WorkerID, &t.TargetVersion, &t.NodeUID, &t.StateStoreID)
		return t, err
	})
}

// CreateAgentCommand must hold requireLease's FOR UPDATE lock on the same
// scheduler_leases row for every worker. Item locks alone cannot serialize
// capacity checks across two different targets in one batch.
func admitBatchUpgrade(ctx context.Context, tx pgx.Tx, params CreateAgentCommandParams, epoch int64, node, ledger string) error {
	id := params.UpgradeBatchID
	// Persist the release before reusing its slot. A later return of the old
	// ledger can still settle its command, but cannot reclaim that slot.
	_, err := tx.Exec(ctx, `UPDATE worker_upgrade_batch_items active SET decision='released'
		FROM agent_commands c, workers w WHERE active.batch_id=$1 AND active.decision='submitted'
		AND active.command_id=c.command_id AND active.worker_id=w.id AND `+replacedUpgradeSQL, id)
	if err != nil {
		return err
	}
	var room bool
	err = tx.QueryRow(ctx, `SELECT i.max_concurrent > (`+occupiedUpgradeSlotsSQL+`) FROM worker_upgrade_batch_items i
		WHERE batch_id=$1 AND worker_id=$2 AND decision='waiting' FOR UPDATE OF i`, id, params.WorkerID).Scan(&room)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil || !room {
		return err
	}
	decision := "skipped"
	var commandID *string
	if node != "" && ledger != "" {
		ids, err := queueWorkerUpgrade(ctx, tx, params, epoch, node, ledger)
		switch {
		case errors.Is(err, ErrUpgradeConflict):
		case err != nil:
			return err
		case len(ids) == 0:
			decision = "current"
		default:
			decision = "submitted"
			commandID = &ids[0]
		}
	}
	_, err = tx.Exec(ctx, `UPDATE worker_upgrade_batch_items SET command_id=$3,decision=$4 WHERE batch_id=$1 AND worker_id=$2`, id, params.WorkerID, commandID, decision)
	return err
}

// The row lock used by admission makes withdrawal safe even when the primary
// is simultaneously creating a command. Submitted requests keep their receipts.
func (p *PG) WithdrawWaitingWorkerUpgrades(ctx context.Context, id string) (*WorkerUpgradeBatch, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `UPDATE worker_upgrade_batch_items SET decision='withdrawn' WHERE batch_id=$1 AND decision='waiting'`, id); err != nil {
		return nil, err
	}
	b, err := readWorkerUpgradeBatch(ctx, tx, id)
	if err != nil {
		return nil, err
	}
	return b, tx.Commit(ctx)
}

// Release only the requested batch slot. The command and its late receipt
// remain attached to the original installation.
func (p *PG) ReleaseWorkerUpgradeSlot(ctx context.Context, id, command string) (*WorkerUpgradeBatch, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, `UPDATE worker_upgrade_batch_items i SET decision='released'
		FROM agent_commands c WHERE i.batch_id=$1 AND i.command_id=$2 AND c.command_id=i.command_id
		AND (i.decision='released' OR (i.decision='submitted' AND c.expires_at<=now()
			AND c.status IN ('sent','acked','executing','unknown')))`, id, command)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() == 0 {
		return nil, fmt.Errorf("%w: no overdue delivered upgrade matches this batch and command", ErrUpgradeConflict)
	}
	b, err := readWorkerUpgradeBatch(ctx, tx, id)
	if err != nil {
		return nil, err
	}
	return b, tx.Commit(ctx)
}
