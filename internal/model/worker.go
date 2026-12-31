package model

import (
	"strings"
	"time"
)

// WorkerStatus reports whether a Worker is available for dispatch.
type WorkerStatus string

const (
	WorkerStatusOnline  WorkerStatus = "online"
	WorkerStatusOffline WorkerStatus = "offline"
)

// ContainsLocalMount reports whether mountPoints covers the candidate path.
// Both sides tolerate trailing-slash spelling differences; a candidate that
// trims down to nothing is treated as the root mount "/".
func ContainsLocalMount(mountPoints []string, candidate string) bool {
	candidate = strings.TrimSpace(candidate)
	if candidate == "" {
		return false
	}
	candidate = strings.TrimRight(candidate, "/")
	if candidate == "" {
		candidate = "/"
	}
	for _, mountPoint := range mountPoints {
		mountPoint = strings.TrimRight(strings.TrimSpace(mountPoint), "/")
		if mountPoint == "" {
			mountPoint = "/"
		}
		if mountPoint == candidate {
			return true
		}
	}
	return false
}

// ConfirmedMissingMount reports whether the worker's mount snapshot comes
// from a successful probe and does not cover the mount point. Snapshots that
// were never taken or whose last check failed leave the mount state unknown:
// callers must treat them as unconfirmed instead of a permanent conflict.
func (w *Worker) ConfirmedMissingMount(mountPoint string) bool {
	if w == nil || w.LocalMountCheckedAt == nil || strings.TrimSpace(w.LocalMountCheckError) != "" {
		return false
	}
	return !ContainsLocalMount(w.LocalMountPoints, mountPoint)
}

// MountSnapshotMaxAge bounds how long a successful mount snapshot stays
// trustworthy. Snapshots normally stay far younger than this because the
// Agent heartbeat path re-probes snapshots older than its retry interval;
// the age bound is a backstop for workers whose heartbeats or probes stop.
// Once exceeded, the snapshot counts as unknown and never proves a missing
// mount point.
const MountSnapshotMaxAge = time.Hour

// ConfirmedMissingMountForRemote reports whether the worker's mount snapshot
// proves it lacks a mount point of the remote. The snapshot only decides
// "missing" when it is trustworthy for that remote: a successful probe taken
// after the remote's latest update and within MountSnapshotMaxAge. A stale
// (predating the remote's update) or expired snapshot counts as unknown,
// never as missing.
func ConfirmedMissingMountForRemote(w *Worker, remote *Remote) bool {
	if w == nil || remote == nil {
		return false
	}
	if w.LocalMountCheckedAt == nil || strings.TrimSpace(w.LocalMountCheckError) != "" {
		return false
	}
	if remote.UpdatedAt.After(*w.LocalMountCheckedAt) || time.Since(*w.LocalMountCheckedAt) > MountSnapshotMaxAge {
		return false
	}
	for _, mountPoint := range remote.MountPoints {
		mountPoint = strings.TrimSpace(mountPoint)
		if mountPoint == "" {
			continue
		}
		if !ContainsLocalMount(w.LocalMountPoints, mountPoint) {
			return true
		}
	}
	return false
}

// WorkerStatusForConnection derives the legacy status value from the
// authoritative connection_state. The persisted status column is now a
// generated/derived compatibility view, so every writer and the in-memory
// store must derive status from connection_state instead of maintaining a
// second source of truth.
func WorkerStatusForConnection(connectionState string) WorkerStatus {
	if connectionState == "connected" {
		return WorkerStatusOnline
	}
	return WorkerStatusOffline
}

// Worker is a dynamically connected Agent that owns an rclone rcd instance.
type Worker struct {
	ID     string `json:"id"`
	RCAddr string `json:"rc_addr"` // e.g. "https://worker1:5572"
	User   string `json:"user,omitempty"`
	Pass   string `json:"-"`
	// Status is a legacy compatibility column derived from ConnectionState.
	// ConnectionState is the authoritative liveness signal; prefer it for new
	// code. Status remains in the API/JSON for pre-Agent callers.
	Status       WorkerStatus `json:"status"`
	ActiveShards int          `json:"active_shards"`
	LastSeen     time.Time    `json:"last_seen"`
	// SchedulingDisabled is a legacy compatibility boolean derived from
	// SchedulingState. Prefer SchedulingState for new code; the bool remains
	// in the API/JSON for callers that predate the richer scheduling fields.
	SchedulingDisabled bool `json:"scheduling_disabled"`
	// MaxShards is the maximum number of concurrent shards this worker
	// can be assigned. If 0, falls back to the global scheduler limit.
	MaxShards int `json:"max_shards"`
	// Region is the cloud/IDC region where this worker is deployed.
	Region string `json:"region,omitempty"`
	// Pool is the operator-assigned worker pool code. Agent registration never
	// writes it; only the admin API does.
	Pool string `json:"pool,omitempty"`
	// IPAddress is the pod/container IP observed from the Agent's gRPC
	// connection. It is informational only and refreshed on reconnect.
	IPAddress             string     `json:"ip_address,omitempty"`
	NodeUID               string     `json:"node_uid,omitempty"`
	AgentEpoch            string     `json:"agent_epoch,omitempty"`
	ConnectionID          string     `json:"connection_id,omitempty"`
	ConnectionState       string     `json:"connection_state,omitempty"`
	SchedulingState       string     `json:"scheduling_state,omitempty"`
	HealthState           string     `json:"health_state,omitempty"`
	SchedulingReason      string     `json:"scheduling_reason,omitempty"`
	HealthReason          string     `json:"health_reason,omitempty"`
	StateStoreID          string     `json:"-"` // Local ledger bound to independent rcd assignments.
	RcloneInstanceID      string     `json:"rclone_instance_id,omitempty"`
	MetricsSampledAt      *time.Time `json:"metrics_sampled_at,omitempty"`
	AvailableAgentVersion string     `json:"available_agent_version,omitempty"`
	AgentVersion          string     `json:"agent_version,omitempty"`
	RcloneVersion         string     `json:"rclone_version,omitempty"`
	AgentProtocolVersion  uint32     `json:"agent_protocol_version,omitempty"`
	AgentCapabilities     []string   `json:"agent_capabilities,omitempty"`
	// LocalMountPoints is the last successful Agent-reported mount-point check,
	// not static deployment configuration. Prefer LocalMountCheckedAt and
	// LocalMountCheckError to decide whether this snapshot is still trustworthy.
	LocalMountPoints       []string   `json:"local_mount_points,omitempty"`
	LocalMountCheckedAt    *time.Time `json:"local_mount_checked_at,omitempty"`
	LocalMountCheckError   string     `json:"local_mount_check_error,omitempty"`
	EffectiveConfigVersion string     `json:"effective_config_version,omitempty"`
	PendingConfigVersion   string     `json:"pending_config_version,omitempty"`
	// Revision increases on every persisted change so event consumers can
	// drop snapshots older than the one they already hold.
	Revision int64 `json:"revision"`
}
