package model

import (
	"slices"
	"strings"
	"time"
)

// DefaultMaxShardRetries is the automatic retry budget when none is configured.
const DefaultMaxShardRetries = 3

// ShardRetryDelay returns the backoff for a 1-based automatic retry, capped at one hour.
func ShardRetryDelay(retry int) time.Duration {
	// The eighth retry reaches the cap. Clamp before shifting to avoid overflow.
	shift := max(1, min(retry, 8)) - 1
	return min(30*time.Second<<shift, time.Hour)
}

// ShardStatus is the lifecycle state of a Shard sub-task.
type ShardStatus string

const (
	ShardStatusPending     ShardStatus = "pending"
	ShardStatusAssigned    ShardStatus = "assigned"
	ShardStatusDispatched  ShardStatus = "dispatched"
	ShardStatusRunning     ShardStatus = "running"
	ShardStatusUnknown     ShardStatus = "unknown"
	ShardStatusSucceeded   ShardStatus = "succeeded"
	ShardStatusFailed      ShardStatus = "failed"
	ShardStatusCanceled    ShardStatus = "canceled"
	ShardStatusInterrupted ShardStatus = "interrupted"
)

// liveShardStatuses is the single source for "may still be in flight".
var liveShardStatuses = [...]ShardStatus{
	ShardStatusPending, ShardStatusAssigned, ShardStatusDispatched,
	ShardStatusRunning, ShardStatusUnknown,
}

// activeShardStatuses is the single source for "may still own Agent-side
// work". Worker/agent transitions that set status='unknown' intentionally use
// a three-status subset (assigned/dispatched/running): a shard already unknown
// is not rewritten.
var activeShardStatuses = [...]ShardStatus{
	ShardStatusAssigned, ShardStatusDispatched, ShardStatusRunning, ShardStatusUnknown,
}

// LiveShardStatuses lists every non-terminal status: the shards a rescan must
// wait for before deleting the previous run's rows.
func LiveShardStatuses() []ShardStatus {
	return slices.Clone(liveShardStatuses[:])
}

// ActiveShardStatuses lists the statuses that may still own Agent-side work.
// Pending shards are excluded: they can be canceled without contacting a
// Worker. This is the set stop and manifest-replacement guards must consult.
func ActiveShardStatuses() []ShardStatus {
	return slices.Clone(activeShardStatuses[:])
}

// IsLive reports whether the shard may still be in flight.
func (s ShardStatus) IsLive() bool {
	return slices.Contains(liveShardStatuses[:], s)
}

// IsActive reports whether the shard may still own Agent-side work.
func (s ShardStatus) IsActive() bool {
	return slices.Contains(activeShardStatuses[:], s)
}

// ShardStatusStrings converts a status list for callers that filter shards by
// a runtime-provided set, such as the paginated shard list.
func ShardStatusStrings(statuses []ShardStatus) []string {
	out := make([]string, len(statuses))
	for i, status := range statuses {
		out[i] = string(status)
	}
	return out
}

// ShardStatusSQLList renders a status list as a SQL IN-list fragment, such as
// 'assigned','dispatched'. The statuses are compile-time constants, so quoting
// them is safe. Queries use the rendered form instead of a bound text[] so
// partial indexes whose predicate lists the same statuses still match the
// query under a generic plan.
func ShardStatusSQLList(statuses []ShardStatus) string {
	parts := make([]string, len(statuses))
	for i, status := range statuses {
		parts[i] = "'" + string(status) + "'"
	}
	return strings.Join(parts, ",")
}

// Shard is a partition of a Task's directory tree (by path prefix),
// used for parallel execution, retry and progress tracking.
type Shard struct {
	ID         string `json:"id" doc:"Shard identifier, unique within the system; use it with the shard progress, logs and retry endpoints."`
	TaskID     string `json:"task_id" doc:"Task this shard belongs to."`
	PathPrefix string `json:"path_prefix" doc:"Sub path this shard covers, relative to the task's source root. For list-mode shards it is a human-readable label such as \"files[0-49999]\"."`
	// Paths holds the exact paths this shard is responsible for copying, as
	// determined at scan time. Inline paths normally become one rclone
	// IncludeRule each; when KnownFiles is set the Agent may instead write them
	// to a --files-from-raw list and skip per-entry rule matching.
	Paths []string `json:"paths,omitempty" doc:"Exact paths this shard copies. Omitted in the shard list (which returns summaries) and for dir_list or manifest shards."`
	// Dirs holds explicit directory prefixes for dir_list mode. When set,
	// rclone receives IncludeRule entries ("dir/**") for each entry instead of
	// a files-from list. --no-traverse is only set for files-from, so the
	// normal diff still runs for these shards.
	Dirs              []string       `json:"dirs,omitempty" doc:"Directory prefixes for a dir_list shard; rclone receives one include rule per entry instead of a file list. Omitted otherwise."`
	Status            ShardStatus    `json:"status" enum:"pending,assigned,dispatched,running,unknown,succeeded,failed,canceled,interrupted" doc:"Shard lifecycle state. pending: not yet dispatched. assigned/dispatched/running: owned by a Worker and in flight. unknown: the Worker stopped reporting. succeeded, failed, canceled, interrupted: terminal."`
	WorkerID          string         `json:"worker_id,omitempty" doc:"Worker the shard is currently assigned to. Empty while pending."`
	JobID             int64          `json:"job_id,omitempty" doc:"rclone job id on the Worker for the current attempt. Diagnostic."`
	AttemptID         string         `json:"attempt_id,omitempty" doc:"Identifier of the current execution attempt; pass it to the shard logs endpoint to read that attempt's output."`
	AssignmentVersion uint64         `json:"assignment_version,omitempty" doc:"Monotonic assignment counter used to fence stale Worker events. Diagnostic."`
	SchedulerEpoch    uint64         `json:"scheduler_epoch,omitempty" doc:"Scheduler leader epoch that assigned this shard. Diagnostic."`
	AgentEpoch        string         `json:"agent_epoch,omitempty" doc:"Agent session epoch that accepted the assignment. Diagnostic."`
	RCDAssignmentHeld bool           `json:"rcd_assignment_held,omitempty" doc:"The independent rcd assignment still reserves Worker capacity. An unknown shard with this flag requires recovery of the original execution or operator verification."`
	Retries           int            `json:"retries" doc:"Number of automatic retries scheduled for this shard. Each retry reuses the shard and resets its progress counters."`
	NextRetryAt       *time.Time     `json:"next_retry_at,omitempty" doc:"Earliest dispatch time for a pending automatic retry."`
	LastError         string         `json:"last_error,omitempty" doc:"Failure reason for the most recent attempt. Empty when the last attempt did not fail."`
	ErrorDetail       map[string]any `json:"error_detail,omitempty" doc:"Structured failure detail when the Worker reported one (rclone category, status code, sample paths). May be absent even for a failed shard."`

	RCDResolutionEligible bool `json:"rcd_resolution_eligible,omitempty" doc:"The current unknown assignment permits audited resolution by an administrator after verifying the original execution."`

	// BytesDone, FilesDone and AvgSpeed capture the final rclone
	// core/stats snapshot taken right before the Shard's job was marked
	// finished, so completed Shards retain their transfer totals for
	// task-level reporting even after the job's stats group has expired.
	BytesDone int64   `json:"bytes_done,omitempty" doc:"Bytes transferred by this shard so far, or its final total once finished."`
	FilesDone int64   `json:"files_done,omitempty" doc:"Files transferred by this shard so far, or its final total once finished."`
	AvgSpeed  float64 `json:"avg_speed,omitempty" doc:"Average throughput for this shard in bytes per second, as reported by rclone at completion."` // bytes/sec, as reported by rclone at completion
	// TotalFiles records the number of files rclone is expected to transfer
	// for this shard. Manifest shards are prefilled with the exact manifest
	// line count at creation (file_list only; dir_list lines count
	// directories); for other shards it is a best-effort live sample
	// (core/stats totalTransfers) that may stay 0 for shards that finished
	// before the first progress event arrived. Progress and full-row writes
	// only ever raise it (GREATEST/max), so the denominator survives
	// requeues and stale shard copies instead of blanking the UI's file
	// count or regressing to an early sample.
	TotalFiles int64 `json:"total_files,omitempty" doc:"Files this shard is expected to transfer. Exact for manifest shards, best-effort otherwise, and 0 when the shard finished before any progress sample arrived."`
	// TotalBytes records the byte total rclone expects to transfer for this
	// shard (core/stats totalBytes). Same best-effort semantics as TotalFiles:
	// it may stay 0 for shards that finished before the first progress event
	// arrived, and a requeue keeps the previously observed value while the
	// next attempt's absolute progress write replaces it.
	TotalBytes int64 `json:"total_bytes,omitempty" doc:"Bytes this shard is expected to transfer. Best-effort with the same caveats as total_files."`
	// BytesDonePrev / FilesDonePrev are deprecated and always 0. They once
	// accumulated transfer totals across failed attempts, but a retry re-runs
	// the same shard over the same file set (rclone re-scans and reports the
	// same absolute totals), so accumulating over-counted by the retry number.
	// Retries now reset counters to 0 instead. The fields (and their JSON tags)
	// are retained for schema/API compatibility; aggregation still reads them
	// as prev + done, which collapses to done.
	BytesDonePrev int64 `json:"bytes_done_prev,omitempty" doc:"DEPRECATED and always 0. Kept only for schema compatibility; add it to bytes_done when aggregating older clients."`
	FilesDonePrev int64 `json:"files_done_prev,omitempty" doc:"DEPRECATED and always 0. Kept only for schema compatibility."`
	// ManifestPath is the worker_dir path where the shard's file list is stored
	// (e.g. "/mnt/shared/dataflux/sync-tasks/task_xxx/manifests/v1/part-000001.txt"). Non-empty only
	// for manifest-mode shards; empty means Paths/Dirs carry the list inline.
	ManifestPath string `json:"manifest_path,omitempty" doc:"Worker-side path of the file list for a manifest shard. Empty when the list is carried inline in paths/dirs."`
	// KnownFiles records that every entry in Paths is a confirmed regular
	// file, not a path that might name a directory. The Agent may then replace
	// the per-path IncludeRule list with a --files-from-raw file, whose cost is
	// linear in the listed paths instead of entries-times-rules. It is set by
	// the scan for root-level files (ListTopLevel's file half) and left false
	// for user-supplied file lists, whose entries are not stat-checked.
	KnownFiles bool       `json:"known_files,omitempty" doc:"True when every path in paths is a confirmed regular file, allowing the Worker to use --files-from-raw instead of one include rule per path."`
	CreatedAt  time.Time  `json:"created_at" doc:"When the shard was created."`
	UpdatedAt  time.Time  `json:"updated_at" doc:"Last time any shard field changed."`
	FinishedAt *time.Time `json:"finished_at,omitempty" doc:"When the shard reached a terminal state. Absent while it is still pending or running."`
}
