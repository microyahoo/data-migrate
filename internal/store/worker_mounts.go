package store

import (
	"context"
	"slices"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

// WorkerLocalMountUpdate carries the identity observed before the RPC. Checking
// it inside the update prevents a late response from updating a different
// region/session. StartedAt also rejects a probe superseded while in flight.
type WorkerLocalMountUpdate struct {
	WorkerID     string
	Region       string
	AgentEpoch   string
	ConnectionID string
	StartedAt    time.Time
	CheckedAt    time.Time
	MountPoints  []string
	Error        string
}

func (m *Memory) UpdateWorkerLocalMounts(update WorkerLocalMountUpdate) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	w, ok := m.workers[update.WorkerID]
	if !ok || w.ConnectionState != "connected" || w.Region != update.Region ||
		w.AgentEpoch != update.AgentEpoch || w.ConnectionID != update.ConnectionID ||
		(w.LocalMountCheckedAt != nil && w.LocalMountCheckedAt.After(update.StartedAt)) {
		return false, nil
	}
	// A failed probe marks the previous snapshot unconfirmed without removing
	// the last successfully discovered mounts.
	if update.Error == "" {
		w.LocalMountPoints = slices.Clone(update.MountPoints)
	}
	w.LocalMountCheckError = update.Error
	checkedAt := update.CheckedAt
	w.LocalMountCheckedAt = &checkedAt
	w.Revision++
	return true, nil
}

func (p *PG) UpdateWorkerLocalMounts(update WorkerLocalMountUpdate) (bool, error) {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE workers SET
			local_mount_points=CASE WHEN $8='' THEN $7::jsonb ELSE local_mount_points END,
			local_mount_checked_at=$6, local_mount_check_error=$8
		WHERE id=$1 AND deleted_at IS NULL AND connection_state='connected'
			AND region=$2 AND agent_epoch=$3 AND connection_id=$4
			AND (local_mount_checked_at IS NULL OR local_mount_checked_at <= $5)`,
		update.WorkerID, update.Region, update.AgentEpoch, update.ConnectionID,
		update.StartedAt, update.CheckedAt, marshalStringSlice(update.MountPoints), update.Error)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// Memory Store callers own snapshots, just as PostgreSQL callers own scanned
// rows. Neither returning nor storing pointers may expose the protected object.
func cloneWorker(w *model.Worker) *model.Worker {
	if w == nil {
		return nil
	}
	copy := *w
	copy.AgentCapabilities = slices.Clone(w.AgentCapabilities)
	copy.LocalMountPoints = slices.Clone(w.LocalMountPoints)
	if w.MetricsSampledAt != nil {
		t := *w.MetricsSampledAt
		copy.MetricsSampledAt = &t
	}
	if w.LocalMountCheckedAt != nil {
		t := *w.LocalMountCheckedAt
		copy.LocalMountCheckedAt = &t
	}
	return &copy
}
