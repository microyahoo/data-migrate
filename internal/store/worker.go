package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/microyahoo/dataflux/internal/model"
)

const workerColumns = `id, rc_addr, usr, pass, status, active_shards, last_seen,
	scheduling_disabled, max_shards, region, pool, ip_address, node_uid, agent_epoch, connection_id,
	connection_state, scheduling_state, health_state, scheduling_reason, health_reason,
	rclone_instance_id, state_store_id, metrics_sampled_at, agent_version, rclone_version,
	agent_protocol_version, agent_capabilities, local_mount_points, local_mount_checked_at,
	local_mount_check_error, effective_config_version, pending_config_version, revision, available_agent_version`

func (p *PG) RegisterWorker(w *model.Worker) error {
	_, err := p.pool.Exec(context.Background(), `
		INSERT INTO workers (id, rc_addr, usr, pass, active_shards, last_seen, max_shards, region, ip_address, scheduling_state, health_state, scheduling_reason, health_reason, effective_config_version, pending_config_version)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)
		ON CONFLICT (id) DO UPDATE SET
		  rc_addr=EXCLUDED.rc_addr, usr=EXCLUDED.usr, pass=EXCLUDED.pass,
		  last_seen=EXCLUDED.last_seen,
		  max_shards=EXCLUDED.max_shards,
		  region=EXCLUDED.region,
		  ip_address=EXCLUDED.ip_address,
		  scheduling_state=CASE WHEN $16 AND workers.scheduling_reason='operator_disabled' AND workers.deleted_at IS NULL
		    THEN workers.scheduling_state ELSE EXCLUDED.scheduling_state END,
		  health_state=EXCLUDED.health_state,
		  scheduling_reason=CASE WHEN $16 AND workers.scheduling_reason='operator_disabled' AND workers.deleted_at IS NULL
		    THEN workers.scheduling_reason ELSE EXCLUDED.scheduling_reason END,
		  health_reason=EXCLUDED.health_reason,
		  effective_config_version=EXCLUDED.effective_config_version,
		  pending_config_version=EXCLUDED.pending_config_version,
		  deleted_at=NULL`,
		w.ID, w.RCAddr, w.User, w.Pass, w.ActiveShards, w.LastSeen, w.MaxShards, w.Region,
		w.IPAddress,
		w.SchedulingState, w.HealthState, w.SchedulingReason, w.HealthReason,
		w.EffectiveConfigVersion, w.PendingConfigVersion, w.ConnectionID != "",
	)
	return err
}

func (p *PG) GetWorker(id string) (*model.Worker, bool) {
	return p.GetWorkerContext(context.Background(), id)
}

func (storage *PG) GetWorkerContext(ctx context.Context, id string) (*model.Worker, bool) {
	row := storage.pool.QueryRow(ctx, `SELECT `+workerColumns+` FROM workers WHERE id=$1 AND deleted_at IS NULL`, id)
	w, err := scanWorker(row)
	if err != nil {
		return nil, false
	}
	return w, true
}

func (p *PG) ListWorkers() []*model.Worker {
	rows, err := p.pool.Query(context.Background(), `SELECT `+workerColumns+` FROM workers WHERE deleted_at IS NULL ORDER BY id ASC`)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []*model.Worker
	for rows.Next() {
		if w, err := scanWorker(rows); err == nil {
			out = append(out, w)
		}
	}
	return out
}

// UpdateWorker overwrites the worker row, EXCEPT active_shards: the
// in-flight counter is owned by Adjust/SetWorkerActiveShards (atomic
// deltas). Writing a snapshot's counter here would let a stale read
// (e.g. a heartbeat) clobber concurrent reservations.
func (p *PG) UpdateWorker(w *model.Worker) error { return p.updateWorker(w, "") }
func (p *PG) UpdateWorkerHeartbeat(w *model.Worker, connectionID string) error {
	return p.updateWorker(w, connectionID)
}
func (p *PG) updateWorker(w *model.Worker, connectionID string) error {
	_, err := p.pool.Exec(context.Background(), `
		UPDATE workers SET
		  rc_addr=$2, usr=$3, pass=$4, last_seen=$5,
		  max_shards=$6, region=$7,
		  scheduling_state=CASE WHEN scheduling_reason='operator_disabled' THEN scheduling_state ELSE $8 END,
		  health_state=$9,
		  scheduling_reason=CASE WHEN scheduling_reason='operator_disabled' THEN scheduling_reason ELSE $10 END,
		  health_reason=$11, metrics_sampled_at=$12,
		  local_mount_points=$13, local_mount_checked_at=$14,
		  local_mount_check_error=$15,
		  effective_config_version=$16, pending_config_version=$17,
		  available_agent_version=CASE WHEN $18<>'' THEN $20 ELSE available_agent_version END
		WHERE id=$1 AND ($18='' OR (connection_id=$18 AND agent_epoch=$19 AND connection_state='connected'))`,
		w.ID, w.RCAddr, w.User, w.Pass, w.LastSeen, w.MaxShards, w.Region,
		w.SchedulingState, w.HealthState, w.SchedulingReason, w.HealthReason, w.MetricsSampledAt,
		marshalStringSlice(w.LocalMountPoints), w.LocalMountCheckedAt, w.LocalMountCheckError,
		w.EffectiveConfigVersion, w.PendingConfigVersion, connectionID, w.AgentEpoch, w.AvailableAgentVersion,
	)
	return err
}

// UpdateWorkerScheduling applies the operator's patch atomically with any pool change.
// Only an explicit scheduling switch may clear an operator disable.
func (p *PG) UpdateWorkerScheduling(ctx context.Context, w *model.Worker, disabled *bool, pool string) error {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if pool != "" {
		if err := setWorkerPool(ctx, tx, w.ID, pool); err != nil {
			return err
		}
	}
	_, err = tx.Exec(ctx, `UPDATE workers SET max_shards=$2, region=$3,
		scheduling_state=CASE WHEN $4::boolean IS NULL THEN scheduling_state ELSE $5 END,
		scheduling_reason=CASE WHEN $4::boolean IS NULL THEN scheduling_reason ELSE $6 END
		WHERE id=$1 AND deleted_at IS NULL`, w.ID, w.MaxShards, w.Region, disabled, w.SchedulingState, w.SchedulingReason)
	if err != nil {
		return err
	}
	if disabled != nil && !*disabled {
		// The UPDATE holds the same Worker lock as upgrade enqueue. A separate
		// statement sees any command committed while waiting for that lock.
		var active bool
		err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM agent_commands c JOIN workers w ON w.id=c.worker_id
			WHERE c.worker_id=$1 AND c.command_type='upgrade_agent' AND c.payload->'upgrade_agent' @> '{"include_rclone":true}'
			  AND c.bound_node_uid=w.node_uid AND c.bound_state_store_id=w.state_store_id
			  AND `+activeUpgradeSQL+`)`, w.ID).Scan(&active)
		if err != nil {
			return err
		}
		if active {
			return ErrRcloneUpgradeInProgress
		}
	}
	return tx.Commit(ctx)
}

var ErrRcloneUpgradeInProgress = errors.New("wait for the Agent and rclone upgrade result before enabling Worker scheduling")

// MarkWorkerDisconnected conditionally marks a Worker row disconnected
// (connection_state and status) only when it is still connected. It is used by
// the liveness sweep to repair rows left connected by a crash where no local
// control session exists. Health and scheduling fields are left untouched:
// health is owned by the Agent/Server health path, and scheduling gates
// (operator-disabled, remote-config) survive the repair.
func (p *PG) MarkWorkerDisconnected(workerID string, updatedAt time.Time) (bool, error) {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE workers
		SET connection_state='disconnected',
		    last_seen=$2
		WHERE id=$1 AND connection_state='connected' AND deleted_at IS NULL`,
		workerID, nonZeroTime(updatedAt))
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// MarkDisconnectedWorkersUnhealthy repairs persisted rows that are
// disconnected but still marked healthy.
func (p *PG) MarkDisconnectedWorkersUnhealthy(reason string) (int, error) {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE workers
		SET health_state='unhealthy', health_reason=$1
		WHERE connection_state='disconnected' AND health_state='healthy'`,
		reason)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

type workerScanner interface {
	Scan(dest ...any) error
}

func marshalStringSlice(values []string) []byte {
	data, _ := json.Marshal(values)
	return data
}

func scanWorker(row workerScanner) (*model.Worker, error) {
	w := &model.Worker{}
	var status string
	var protocolVersion int32
	var capabilities []byte
	var localMountPoints []byte
	if err := row.Scan(
		&w.ID, &w.RCAddr, &w.User, &w.Pass, &status, &w.ActiveShards, &w.LastSeen,
		&w.SchedulingDisabled, &w.MaxShards, &w.Region, &w.Pool, &w.IPAddress, &w.NodeUID, &w.AgentEpoch,
		&w.ConnectionID, &w.ConnectionState, &w.SchedulingState, &w.HealthState,
		&w.SchedulingReason, &w.HealthReason, &w.RcloneInstanceID, &w.StateStoreID, &w.MetricsSampledAt,
		&w.AgentVersion, &w.RcloneVersion, &protocolVersion, &capabilities,
		&localMountPoints, &w.LocalMountCheckedAt, &w.LocalMountCheckError,
		&w.EffectiveConfigVersion, &w.PendingConfigVersion, &w.Revision, &w.AvailableAgentVersion,
	); err != nil {
		return nil, err
	}
	w.Status = model.WorkerStatus(status)
	if protocolVersion > 0 {
		w.AgentProtocolVersion = uint32(protocolVersion)
	}
	_ = json.Unmarshal(capabilities, &w.AgentCapabilities)
	_ = json.Unmarshal(localMountPoints, &w.LocalMountPoints)
	return w, nil
}

// AdjustWorkerActiveShards atomically shifts the worker's in-flight
// shard counter by delta (negative to release), clamped at zero via
// GREATEST. Applied inside the database so concurrent dispatch/release
// operations never overwrite each other with stale snapshots.
func (p *PG) AdjustWorkerActiveShards(workerID string, delta int) error {
	_, err := p.pool.Exec(context.Background(),
		`UPDATE workers SET active_shards = GREATEST(0, active_shards + $2) WHERE id=$1`,
		workerID, delta)
	return err
}

// SetWorkerActiveShards force-writes the worker's in-flight counter;
// used by the scheduler's periodic re-derivation from the shard table.
func (p *PG) SetWorkerActiveShards(workerID string, count int) error {
	_, err := p.pool.Exec(context.Background(),
		`UPDATE workers SET active_shards=$2 WHERE id=$1`,
		workerID, count)
	return err
}

// Keep a background recount from undoing a concurrent reservation or release.
func (p *PG) SetWorkerActiveShardsIfCurrent(workerID string, revision int64, count int) (bool, error) {
	tag, err := p.pool.Exec(context.Background(),
		"UPDATE workers SET active_shards=$2 WHERE id=$1 AND revision=$3", workerID, count, revision)
	return tag.RowsAffected() == 1, err
}

// DeleteWorker hides an offline Worker registration without discarding the
// command and attempt history that references it. RegisterWorker restores the
// same registration if its Agent reconnects. The pool is reset because pool
// deletion only checks live workers, so a restored row could otherwise point
// at a pool that no longer exists and never be scheduled.
func (p *PG) DeleteWorker(id string) error {
	ctx := context.Background()
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var locked string
	err = tx.QueryRow(ctx, "SELECT id FROM workers WHERE id=$1 FOR UPDATE", id).Scan(&locked)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE workers SET deleted_at=NOW(),pool='default' WHERE id=$1 AND NOT EXISTS(SELECT 1 FROM independent_rcd_assignments WHERE worker_id=$1)`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("worker %s owns unresolved rcd assignments", id)
	}
	return tx.Commit(ctx)
}

type DisconnectWorkerParams struct {
	WorkerID, ConnectionID, AgentEpoch string
	UpdatedAt                          time.Time
	StaleBefore                        *time.Time
	MarkUnhealthy                      bool
}

// DisconnectWorkerSession commits shard cleanup only if the exact connection
// is still current and (for a liveness sweep) the heartbeat is still stale.
func (p *PG) DisconnectWorkerSession(ctx context.Context, d DisconnectWorkerParams) (bool, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	if err := lockWorkerReconcile(ctx, tx, d.WorkerID); err != nil {
		return false, err
	}
	const predicate = `id=$1 AND connection_id=$2 AND agent_epoch=$3 AND connection_state='connected'
 AND deleted_at IS NULL AND ($4::timestamptz IS NULL OR last_seen <= $4)`
	var eligible bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM workers WHERE "+predicate+")", d.WorkerID, d.ConnectionID, d.AgentEpoch, d.StaleBefore).Scan(&eligible); err != nil || !eligible {
		return false, err
	}
	if _, err := markActiveShardsUnknown(ctx, tx, d.WorkerID, "工作节点已断开", d.UpdatedAt); err != nil {
		return false, err
	}
	// The Worker row update also serializes with resolve-lost-manifest-cancel.
	tag, err := tx.Exec(ctx, `UPDATE workers SET connection_state='disconnected',connection_id='',last_seen=$5,
 health_state=CASE WHEN $6 THEN 'unhealthy' ELSE health_state END,
 health_reason=CASE WHEN $6 THEN 'Agent disconnected' ELSE health_reason END WHERE `+predicate, d.WorkerID, d.ConnectionID, d.AgentEpoch, d.StaleBefore, d.UpdatedAt, d.MarkUnhealthy)
	if err != nil || tag.RowsAffected() != 1 {
		return false, err
	}
	return true, tx.Commit(ctx)
}

func (m *Memory) DisconnectWorkerSession(_ context.Context, d DisconnectWorkerParams) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	w := m.workers[d.WorkerID]
	if w == nil || w.ConnectionState != "connected" || w.ConnectionID != d.ConnectionID || w.AgentEpoch != d.AgentEpoch || (d.StaleBefore != nil && w.LastSeen.After(*d.StaleBefore)) {
		return false, nil
	}
	m.markActiveShardsUnknown(w.ID, "工作节点已断开", d.UpdatedAt)
	w.ConnectionID = ""
	w.ConnectionState = "disconnected"
	w.Status = model.WorkerStatusForConnection(w.ConnectionState)
	w.LastSeen = d.UpdatedAt
	if d.MarkUnhealthy {
		w.HealthReason = "Agent disconnected"
		w.HealthState = "unhealthy"
	}
	w.Revision++
	return true, nil
}
