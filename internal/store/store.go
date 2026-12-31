// Package store provides an in-memory metadata store for the control
// plane (Task/Shard/Worker/AuditLog). It is intended as a drop-in
// placeholder for a production backend (PostgreSQL for
// tasks/shards/audit, ClickHouse/Elasticsearch for the per-file
// baseline snapshot index at scale); the Store interface keeps that
// swap contained to a single package.
package store

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/util"
)

var ErrTaskNotFound = errors.New("task not found")

// DiffManifestTaskState is the part of a diff/export job the insight artifact
// sweep needs: whether it can still write (status) and when it last changed
// (UpdatedAt starts the retention clock once terminal).
type DiffManifestTaskState struct {
	Status    model.DiffManifestStatus
	UpdatedAt time.Time
}

// Store is the persistence contract used by the API and scheduler
// layers, kept storage-agnostic so a production implementation can
// swap in PostgreSQL/ClickHouse without touching callers.
type Store interface {
	CreateTask(t *model.Task) error
	GetTask(id string) (*model.Task, bool)
	GetTaskSummary(id string) (*model.Task, bool)
	// LookupTaskVersions returns task ID -> current manifest_version for the
	// IDs that exist. Missing IDs are absent from the map. Unlike GetTask it
	// returns query errors, so callers that delete data can abort instead of
	// mistaking a database failure for a deleted task.
	LookupTaskVersions(ctx context.Context, ids []string) (map[string]string, error)
	ListTaskFilterPaths(ctx context.Context, id string, offset, limit int) ([]string, error)
	QueryTasks(ctx context.Context, query TaskQuery) ([]*model.Task, TaskPageCounts, error)
	SummarizeTasks(ctx context.Context, query TaskQuery) (TaskSummary, error)
	QueryInsightTasks(ctx context.Context, query TaskQuery) (InsightTaskPage, error)
	// ListTaskOwners returns the distinct task creators (owner key plus the
	// latest known display name), sorted by owner key. It backs the admin
	// owner directory behind the remote allowed-user picker: unlike the
	// session store, it survives restarts and covers users who created a task
	// even when they are not logged in right now.
	ListTaskOwners(ctx context.Context) ([]TaskFacet, error)
	ListTasks() []*model.Task
	ListTaskSummaries() []*model.Task
	// ListTaskSummariesFiltered applies status/manifest predicates before
	// reading rows. Background sweeps use it to avoid loading every task.
	ListTaskSummariesFiltered(TaskSummaryFilter) []*model.Task
	// ListTasksByOwner returns tasks whose Owner equals the given
	// username. Used to enforce per-user visibility for non-admins.
	// Tasks with an empty Owner (legacy) are never returned here.
	ListTasksByOwner(owner string) []*model.Task
	ListTaskSummariesByOwner(owner string) []*model.Task
	ListPublicTasks() []*model.Task
	ListPublicTaskSummaries() []*model.Task
	SetTaskPublic(id string, isPublic bool) error
	// ClaimTaskFeishuNotification records state as the task's last notified
	// Feishu transition, but only if the task still asks for notifications, is
	// still in the expected status and has not already been notified of state.
	// claimed=false means another replica won or the snapshot went stale, so the
	// caller must not send.
	ClaimTaskFeishuNotification(id string, status model.TaskStatus, state string) (claimed bool, err error)
	UpdateTask(t *model.Task) error
	// UpdateTaskIfManifestVersion writes the full Task only while it still
	// carries expectedVersion and is still importing or running. written=false
	// means a newer manifest producer or a stop/delete owns the task now, so
	// the caller must not proceed with its own admission.
	UpdateTaskIfManifestVersion(t *model.Task, expectedVersion string) (written bool, err error)
	// UpdateTaskForManifestImport atomically closes a replaced import execution
	// (when replaced is true), advances progress_epoch and writes the full Task.
	// It refuses to write while the task is canceling or deleting, so a
	// concurrent Stop/Delete cannot be overwritten by a manifest upload; a
	// canceled task is still rewritable so a user can rescan or re-upload it.
	UpdateTaskForManifestImport(t *model.Task, replaced bool) (epoch int64, written bool, err error)
	RetryTaskShards(ctx context.Context, taskID, shardID string, updatedAt time.Time) (TaskShardRetry, error)
	// RetryTaskFailedShards resets every failed or interrupted shard of a task
	// back to pending in one transaction. Unlike RetryTaskShards with an empty
	// shard ID (a manifest re-run, which resets every shard), it leaves
	// succeeded, pending and running shards alone, and it works for ordinary
	// sync tasks. A task with nothing to retry is a no-op that returns the
	// current task and a zero count.
	RetryTaskFailedShards(ctx context.Context, taskID string, updatedAt time.Time) (TaskShardRetry, error)
	// SetTaskDispatchSettings updates only the dispatch-time settings the PATCH
	// endpoint owns (max_shards_per_worker, transfers), leaving status,
	// counters, last_error and manifest fields untouched. A nil field keeps the
	// stored value. Used instead of UpdateTask so a task the scheduler
	// finalized between the handler's read and write is not resurrected.
	SetTaskDispatchSettings(id string, maxShardsPerWorker, transfers *int, updatedAt time.Time) error
	// UpdateTaskStatus writes only a task's status/last_error/updated_at,
	// leaving every other column untouched. Used by the scheduler to promote
	// or finalize a task without clobbering fields written concurrently by
	// other paths (manifest import counts, progress totals, etc.).
	UpdateTaskStatus(id string, status model.TaskStatus, lastError string, updatedAt time.Time) error
	// UpdateTaskShareToken writes only a task's share_token/updated_at. A fresh
	// token revokes any prior share link; an empty token disables sharing.
	UpdateTaskShareToken(id, token string, updatedAt time.Time) error
	// SetTaskManifestDownload writes only the local-manifest download columns,
	// leaving status, progress and manifest import counts untouched.
	SetTaskManifestDownload(id string, status model.ManifestDownloadStatus, objectKey, tempPath, errText string, updatedAt *time.Time) error
	// SetTaskManifestDownloadIfCurrent writes the download columns only while the
	// task is still uploading the same attempt (its download timestamp is not
	// newer than updatedBefore). It returns false when a clear, newer upload or
	// delete superseded the attempt.
	SetTaskManifestDownloadIfCurrent(id string, status model.ManifestDownloadStatus, objectKey, tempPath, errText string, updatedBefore, updatedAt time.Time) (bool, error)
	// SetDiffManifestAttrsDownload writes only the data-insight attribute
	// archive columns, so a concurrent full-row update cannot clobber them.
	SetDiffManifestAttrsDownload(id string, status model.ManifestDownloadStatus, objectKey, errText string, updatedAt *time.Time) error
	SetDiffManifestIssuesDownload(id string, status model.ManifestDownloadStatus, errText string) error
	FailUploadingInsightIssuesArchives(reason string) (int64, error)
	// FailUploadingInsightAttrsArchives marks every in-flight attribute archive
	// as failed. Only a new primary calls it.
	FailUploadingInsightAttrsArchives(message string, now time.Time) (int, error)
	// FailUploadingManifestDownloads marks every in-flight archive upload as
	// failed. It runs when a new primary takes over and owns the interrupted
	// uploads that never reached a terminal state.
	FailUploadingManifestDownloads(reason string, updatedAt time.Time) (int, error)
	// FinalizeTaskResult writes only the run-result columns a finalize owns —
	// status, last_error, bytes_done, files_done, avg_speed, updated_at —
	// leaving everything else (notably manifest_lines/manifest_shards, filled
	// in asynchronously by the manifest import) untouched. maybeFinalizeTask
	// uses this instead of a full UpdateTask so a finalize reading a task
	// snapshot before the import persisted its counts cannot zero them back.
	FinalizeTaskResult(id string, status model.TaskStatus, lastError string, bytesDone, filesDone int64, avgSpeed float64, updatedAt time.Time) error
	// SetTaskManifestInfo writes only the manifest line/shard counts (and
	// updated_at) for a task, leaving status/progress columns alone. The
	// import goroutine calls it once streaming finishes so a concurrent
	// finalize (see FinalizeTaskResult) and this writer never clobber each
	// other's columns.
	SetTaskManifestInfo(id string, lines, shards int, updatedAt time.Time) error
	// SetTaskManifestProgress records streaming producer progress. The final
	// manifest_shards value is intentionally untouched until CommitTaskManifest.
	SetTaskManifestProgress(id string, lines, produced int, state model.ManifestState, updatedAt time.Time) error
	// CommitTaskManifest atomically records an immutable commit marker and final
	// totals. It only succeeds while the task remains schedulable and still
	// carries expectedVersion: a producer whose manifest version was superseded
	// (a restart claim or a new upload) must not commit over the newer one.
	CommitTaskManifest(id, expectedVersion string, lines, shards int, marker string, updatedAt time.Time) (committed bool, err error)
	// ClaimOrphanedManifestRestart atomically takes ownership of restarting an
	// orphaned remote manifest import. It advances manifest_version to
	// newVersion only while the task is still an uncommitted listing at
	// expectedVersion, so a commit or a newer import that landed after the
	// caller's snapshot wins instead of having its shards deleted. The new
	// version also fences the superseded producer's CommitTaskManifest.
	ClaimOrphanedManifestRestart(id, expectedVersion, newVersion string, updatedAt time.Time) (claimed bool, err error)
	// PromoteImportingToRunning flips a task importing→running (recording
	// lastRunAt) in one conditional write, returning promoted=false when the
	// task is no longer importing. This is the manifest commit point: a
	// concurrent cancellation wins instead of being reverted to running.
	PromoteImportingToRunning(id string, lastRunAt, updatedAt time.Time) (promoted bool, err error)
	// FailImportingTask flips a task importing→failed in one conditional write,
	// returning failed=false when the task is no longer importing. A manifest
	// import failure is only meaningful while the import barrier holds; once the
	// task was promoted, canceled or deleted, that newer state wins.
	FailImportingTask(id, lastError string, updatedAt time.Time) (failed bool, err error)
	// BeginTaskProgressEpoch starts a new user-visible execution run and resets
	// its canonical progress to zero. Old progress writers are fenced by the
	// returned epoch.
	BeginTaskProgressEpoch(id string, updatedAt time.Time) (epoch int64, err error)
	// ClaimPendingTask flips a task pending→running only when it is still
	// pending, returning claimed=false otherwise. The pending-task dispatcher
	// ticks every few seconds and has no other guard against picking the same
	// task up twice, so the pickup itself must be the conditional write. It
	// deliberately does not touch progress_epoch: the run's epoch is opened
	// later by StartTaskRun, and a notification fired from this flip would
	// carry the previous run's epoch.
	ClaimPendingTask(id string, updatedAt time.Time) (claimed bool, err error)
	// StartTaskRun starts a scan-driven run in a single statement: it opens a
	// fresh progress epoch, resets the per-run counters, stamps last_run_at and
	// sets the status to running. doScan used to do this in two writes (epoch,
	// then a full task update), which left a window where progress_epoch had
	// advanced while status and last_run_at were still from the previous run.
	// Starting the run atomically removes that window and one redundant write.
	StartTaskRun(id string, updatedAt time.Time) (epoch int64, err error)
	// UpdateTaskProgressMax advances canonical progress only when the supplied
	// epoch is still current. It returns the effective persisted percentage.
	UpdateTaskProgressMax(id string, epoch int64, candidate int) (effective int, err error)
	// AdjustTaskShardCounters atomically shifts a task's denormalized shard
	// counters by the given deltas (any of which may be negative), each clamped
	// at 0. It is the ONLY incremental writer of shards_total/done/running/failed
	// and shard_bytes_done/shard_files_done; CreateTask/UpdateTask never touch
	// them, so a stale full-row write cannot clobber a concurrent transition.
	AdjustTaskShardCounters(taskID string, dTotal, dDone, dRunning, dFailed int, dBytes, dFiles int64) error
	// ReconcileTaskShardCounters recomputes a task's shard counters from the
	// authoritative shards table in one aggregate query and force-writes them.
	// Used by the scheduler's periodic backstop to correct any drift from lost
	// events (e.g. StopTask, control-plane restart mid-transition).
	ReconcileTaskShardCounters(taskID string) error
	DeleteTask(id string) error
	ListPendingTasks() []*model.Task
	// ListScheduledTasks returns every task carrying a cron expression. The
	// cron loop runs every minute, so this stays a narrow query instead of
	// loading the whole task table (and its potentially large filter_paths
	// payload) just to find the small scheduled subset.
	ListScheduledTasks() []*model.Task
	// ListTaskRuns returns one page of a task's executions, newest first, plus
	// the total across all pages, read from the durable observation_executions
	// history. The same source feeds the business metrics, so a recurring
	// task's past outcomes survive even though tasks.bytes_done and the shard
	// rows are reset at the start of every run.
	ListTaskRuns(ctx context.Context, taskID string, offset, limit int) ([]*model.TaskRun, int, error)
	// GetTaskMonitorIdentity reads task identity and visibility without aggregating shards.
	GetTaskMonitorIdentity(context.Context, string) (*model.Task, bool)
	MonitorRun(ctx context.Context, task *model.Task, execution string, includeFinalBytes bool) (*MonitorRun, error)
	MonitorPastRuns(context.Context, *model.Task, int) ([]MonitorRun, error)
	MonitorEventBounds(context.Context, *model.Task, string) (*time.Time, *time.Time, error)
	MonitorEvents(context.Context, *model.Task, string, time.Time, time.Time, int) ([]MonitorEvent, error)
	// SumTaskTransfers totals the task_runs history per task. Tasks with no
	// finished run are absent from the map.
	SumTaskTransfers(ctx context.Context, taskIDs []string) (map[string]model.TaskTransferTotal, error)
	// BackfillOwnerDisplayName sets owner_display_name for tasks owned by
	// the given owner that currently have an empty display name.
	BackfillOwnerDisplayName(owner, displayName string) (int, error)
	// BackfillOwnerDisplayNames batch-updates owner_display_name for
	// multiple owners in a single call.
	BackfillOwnerDisplayNames(ownerToName map[string]string) (int, error)

	CreateShard(s *model.Shard) error
	// CreateManifestShard writes a streaming manifest shard only if its parent
	// task is still importing/running and its manifest version matches. This is
	// the cancellation fence for late Agent progress events.
	CreateManifestShard(s *model.Shard, manifestVersion string) (created bool, err error)
	GetShard(id string) (*model.Shard, bool)
	// LoadShard is GetShard for callers that must distinguish a failed read
	// from a missing row: found is false only when the shard does not exist,
	// and a read failure is returned as an error.
	LoadShard(id string) (*model.Shard, bool, error)
	ListShardsByTask(taskID string) []*model.Shard
	LiveShardSpeed(taskID string) float64
	LatestShardError(taskID string) *model.Shard
	// ListShardsByTaskPage returns a page of shards for the task (ordered by
	// id ASC for stable UI pagination) plus the total shard count.
	// statuses, when non-empty, filters shards to any of those statuses.
	// pathQuery, when non-empty, filters to shards whose path_prefix contains
	// it (case-insensitive substring). worker, when non-empty, filters to
	// shards assigned to that worker id. limit <= 0 means "no limit".
	ListShardsByTaskPage(taskID string, offset, limit int, statuses []string, pathQuery, worker string) (shards []*model.Shard, total int, err error)
	// ListShardSummariesByTaskPage is ListShardsByTaskPage with paths/dirs
	// replaced by empty slices, so a multi-million-path manifest is not decoded
	// just to read the shard rows' status and counters. A read failure is
	// returned as an error: callers act on the result (StopTask stops active
	// shards, finalize publishes insight history), and an empty page must not
	// be mistaken for "no shards".
	ListShardSummariesByTaskPage(taskID string, offset, limit int, statuses []string, pathQuery, worker string) (shards []*model.Shard, total int, err error)
	// ListShardWorkersByTask returns the distinct, sorted worker ids that have
	// at least one shard for the task (used to populate the Worker column
	// filter). The empty worker id (unassigned shards) is excluded.
	ListShardWorkersByTask(taskID string) []string
	// TaskHasLiveShards reports whether the task still has any shard in
	// model.LiveShardStatuses (used by the UI to keep polling).
	// A read failure is returned as an error, not reported as "no live
	// shards": the rescan paths gate on this answer and delete the task's
	// shards when it is false, which would drop the queued stop_job commands
	// of shards that are still in flight.
	TaskHasLiveShards(taskID string) (bool, error)
	// ShardFinalizeSnapshot returns the terminal-shard aggregate finalize needs
	// (all-terminal flag, transferred bytes/files, failed/interrupted counts,
	// whether any shard was canceled, and the first informative failure reason)
	// in one pass. It must read only small columns and never the shards'
	// paths/dirs payloads, so finalizing a task with a multi-million-path
	// manifest stays cheap regardless of shard count. A read failure is
	// returned as an error: finalize must not act on an empty aggregate, which
	// would look all-terminal and let CleanupDeletingTasks drop the shards of a
	// task that still has live work.
	ShardFinalizeSnapshot(taskID string) (ShardFinalizeResult, error)
	// CancelPendingShardsOfStoppedTasks makes orphaned pending shards terminal
	// when their task can no longer run them: canceling/canceled/deleting, or
	// failed after a scan-manifest rollback (manifest_state='reverted').
	// Dispatcher and recovery queries only select running tasks, so without
	// this sweep these rows stay live forever and every rescan is rejected.
	// Unknown shards are deliberately excluded: the Agent-side job may still be
	// running and the queued stop command must survive until it reports.
	// Returns the affected task ids.
	CancelPendingShardsOfStoppedTasks(updatedAt time.Time) ([]string, error)
	// ShardDenominatorsExact reports whether the task has at least one shard
	// and every shard carries an explicit TotalFiles denominator. The Task
	// API uses it to decide whether the aggregated task-level total_files is
	// fit to expose. Implementations must read only the counter column —
	// never the shards' paths/dirs payloads — so a settled multi-million-path
	// manifest can be re-checked on every GET/List without re-decoding
	// JSON blobs.
	ShardDenominatorsExact(taskID string) bool
	// ListActiveShardsByTask returns only the shards in
	// model.ActiveShardStatuses. The result is bounded by the per-worker dispatch limit × worker
	// count, not the task's total shard count. Its one caller is the manifest
	// re-upload guard, which rejects an upload while any shard is still active.
	// A read failure is returned as an error, not swallowed as an empty list:
	// an empty result means "no active shards", so a swallowed failure would
	// let the upload replace a task whose shards are still running.
	ListActiveShardsByTask(taskID string) ([]*model.Shard, error)
	UpdateShard(s *model.Shard) error
	// ClaimShardForDispatch atomically flips a shard from pending to dispatched
	// and assigns the worker, in a single conditional write (WHERE status =
	// 'pending'). It returns claimed=true only when this caller won the row, so
	// two control-plane replicas (or two dispatcher ticks) can never dispatch the
	// same shard. claimed=false means another claimer already took it — the
	// caller must not proceed with the handoff or touch worker/task counters.
	ClaimShardForDispatch(shardID, workerID string, updatedAt time.Time) (claimed bool, err error)
	// DeleteShardsByTask removes every Shard belonging to a Task. Used
	// when a Task is deleted so no shard rows are left behind.
	DeleteShardsByTask(taskID string) error
	// DeleteShardsIfManifestVersion removes a Task's shards only while the
	// task still carries expectedVersion and is still importing or running.
	// deleted=false means a newer producer or a stop/delete owns the task, so
	// its shards must be left alone.
	DeleteShardsIfManifestVersion(taskID, expectedVersion string) (deleted bool, err error)
	// DeleteOrphanShards removes shard rows whose owning Task no longer
	// exists (left behind by versions predating cascading deletes).
	// Returns the number of rows removed.
	DeleteOrphanShards() (int, error)
	// UpdateShardProgress writes live transfer totals for an in-flight shard.
	// No-op when the shard is no longer dispatched/running (e.g. StopTask).
	UpdateShardProgress(id string, bytesDone, filesDone, totalFiles, totalBytes int64, speed float64, updatedAt time.Time) error
	// FailPendingShardsByTask flips every still-pending shard of a task to
	// failed in a single statement, stamping reason/updatedAt/finished_at. It
	// returns the number of rows affected. StopTask uses this so the pending
	// majority of a huge manifest (which never touched a worker) is aborted in
	// one DB round-trip instead of one UpdateShard per shard — bounding the
	// server load of stopping a task with hundreds of thousands of shards.
	// Only pending shards are matched: dispatched/running shards still need a
	// per-shard job/stop on their worker and are handled separately.
	FailPendingShardsByTask(taskID, reason string, updatedAt time.Time) (int, error)
	// CancelPendingShardsByTask flips every still-pending shard of a task to
	// canceled with an empty LastError in a single statement, returning the row
	// count. StopTask uses it so the pending bulk of a huge manifest is made
	// terminal in one round-trip instead of one UpdateShard per shard. Only
	// pending shards are matched: assigned/dispatched/running/unknown shards
	// still need a per-shard Agent stop.
	CancelPendingShardsByTask(taskID string, updatedAt time.Time) (int, error)
	// ListPendingShards returns pending shards interleaved by task, with task
	// priority breaking ties within each round. limit caps the result
	// (limit<=0 means no cap), allowing the
	// dispatcher to scale reads with free Agent capacity rather than backlog.
	ListPendingShards(limit int) []*model.Shard
	// ListUnknownShards returns shards in "unknown" state (worker disconnected)
	// ordered by age, for retry/recovery processing. Tasks in running,
	// canceling, canceled and deleting are included so recovery can retry live
	// work and make the leftovers of a canceled/deleted task terminal.
	ListUnknownShards(limit int) []*model.Shard
	ListUnknownShardsAfter(time.Time, string, int) []*model.Shard
	// CountActiveShardsByWorker returns the number of shards currently
	// in dispatched/running state assigned to the given worker. Used by
	// the scheduler to implement least-connections worker selection.
	CountActiveShardsByWorker(workerID string) (int, error)
	// ListActiveShardCountsByWorker returns one task's active shard count keyed
	// by Worker ID. The scheduler uses this snapshot for candidate admission;
	// the assignment transaction repeats the exact check before committing.
	ListActiveShardCountsByWorker(taskID string) (map[string]int, error)
	// MarkActiveShardsUnknown marks all active shards for a worker as "unknown"
	// when the worker disconnects. Returns the number of shards marked.
	MarkActiveShardsUnknown(workerID, reason string, updatedAt time.Time) (int, error)
	// UpdateShardErrorIfPending conditionally updates LastError only if the
	// shard is still pending. Returns true if updated. Used by the scheduler
	// to surface scheduling errors without racing with Agent status updates.
	UpdateShardErrorIfPending(shardID, errorMsg string, updatedAt time.Time) (bool, error)
	// FailShardIfPending terminalizes one still-pending shard with a failure
	// reason. It is the single-shard counterpart of FailPendingShardsByTask and
	// never resurrects a shard another transition already moved.
	FailShardIfPending(shardID, errorMsg string, updatedAt time.Time) (bool, error)

	RegisterWorker(w *model.Worker) error
	GetWorker(id string) (*model.Worker, bool)
	ListWorkers() []*model.Worker
	UpdateWorker(w *model.Worker) error
	UpdateWorkerScheduling(context.Context, *model.Worker, *bool, string) error
	UpdateWorkerHeartbeat(w *model.Worker, connectionID string) error
	// UpdateWorkerLocalMounts applies only mount fields if the queried region
	// and Agent session still match and no newer probe has been persisted.
	UpdateWorkerLocalMounts(update WorkerLocalMountUpdate) (bool, error)
	// MarkWorkerDisconnected conditionally marks a Worker row disconnected
	// only when it is still connected. It is used by the liveness sweep to
	// repair rows left connected by a crash where no local control session
	// exists. Health state is deliberately untouched: it is a separate
	// dimension owned by the Agent/Server health reporting path. Returns true
	// when a row was updated, false when it was already disconnected or
	// reconnected.
	MarkWorkerDisconnected(workerID string, updatedAt time.Time) (bool, error)
	DisconnectWorkerSession(context.Context, DisconnectWorkerParams) (bool, error)
	// MarkDisconnectedWorkersUnhealthy repairs persisted rows where the Agent
	// is disconnected but health_state is still healthy. Such rows predate the
	// disconnect-time health write; they must be unhealthy and unschedulable.
	// Returns the number of workers corrected.
	MarkDisconnectedWorkersUnhealthy(reason string) (int, error)
	// AdjustWorkerActiveShards atomically shifts the worker's in-flight
	// shard counter by delta (negative to release), clamped at 0. The
	// delta is applied inside the store, so a watcher releasing a slot
	// hours after Dispatch can never overwrite the live counter with a
	// stale snapshot. Together with SetWorkerActiveShards this is the
	// ONLY writer of ActiveShards — UpdateWorker deliberately leaves
	// the counter untouched.
	AdjustWorkerActiveShards(workerID string, delta int) error
	// SetWorkerActiveShards force-writes the counter; used by the
	// scheduler's periodic re-derivation from the shard table.
	SetWorkerActiveShards(workerID string, count int) error
	SetWorkerActiveShardsIfCurrent(workerID string, revision int64, count int) (bool, error)
	// DeleteWorker removes a Worker registration by ID.
	DeleteWorker(id string) error

	AppendAudit(a *model.AuditLog) error

	CreateRemote(r *model.Remote) error
	GetRemote(id string) (*model.Remote, bool)
	GetRemoteByName(name string) (*model.Remote, bool)
	ListRemotes() []*model.Remote
	ListRemotesPage(offset, limit int) ([]*model.Remote, int)
	UpdateRemote(r *model.Remote) error
	// UpdateRemotes applies a batch of remote updates atomically: either every
	// remote is saved or none is. It backs the region default landing target
	// binding, which may move a source region off one remote onto another in
	// one logical step.
	UpdateRemotes(rs []*model.Remote) error
	UpdateRemoteSync(id string, status *model.RemoteSync) (bool, error)
	DeleteRemote(id string) error

	CreateRegion(r *model.Region) error
	GetRegion(id string) (*model.Region, bool)
	GetRegionByCode(code string) (*model.Region, bool)
	ListRegions() []*model.Region
	UpdateRegion(r *model.Region) error
	DeleteRegion(id string) error
	// GetRegionManifestDir returns a region's configured shared manifest
	// directory ("" when unset). Built-in regions have config rows too, so this
	// is keyed by code rather than by a custom_regions row. Query errors are
	// returned; callers must not treat them as unconfigured.
	GetRegionManifestDir(code string) (string, error)
	SetRegionManifestDir(code, dir string) error
	ListRegionManifestDirs() (map[string]string, error)

	CreatePool(p *model.Pool) error
	GetPool(id string) (*model.Pool, bool)
	GetPoolByCode(code string) (*model.Pool, bool)
	ListPools() []*model.Pool
	ListPoolsPage(ctx context.Context, offset, limit int) ([]*model.Pool, int, error)
	ListPoolWorkerIDs(ctx context.Context, code string) ([]string, error)
	// ListPoolWorkerIDsByCodes returns the worker IDs of several pools in one
	// query, keyed by pool code. Paged pool listings use it so a page costs one
	// worker query instead of one per pool.
	ListPoolWorkerIDsByCodes(ctx context.Context, codes []string) (map[string][]string, error)
	UpdatePool(p *model.Pool) error
	DeletePool(id string) error
	// SetPoolMembers replaces the member usernames of one pool. It returns
	// ErrPoolMemberTaken when a username already belongs to another pool.
	SetPoolMembers(poolID string, usernames []string) error
	// ListPoolMemberships maps member usernames to their pool code.
	ListPoolMemberships() (map[string]string, error)
	// SetWorkerPool is the only writer of Worker.Pool.
	SetWorkerPool(workerID, pool string) error

	CreateInsightSnapshot(s *model.InsightSnapshot) error
	CreateInsightSnapshots(snapshots []*model.InsightSnapshot) error
	ListInsightSnapshotsByTask(taskID string) []*model.InsightSnapshot
	// ListInsightRunsByTask returns distinct completed run batches (newest
	// first) with snapshot counts and aggregated bytes/files for the history
	// picker and trend chart.
	ListInsightRunsByTask(taskID string) ([]InsightRun, error)
	// ListInsightSnapshotsByRun returns a stable page of snapshots for one
	// completed run batch plus the total snapshot count for that run.
	ListInsightSnapshotsByRun(taskID string, runAt time.Time, offset, limit int) ([]*model.InsightSnapshot, int, error)
	ListLatestInsightSnapshotsByTask(taskID string) ([]*model.InsightSnapshot, error)
	// CountInsightRuns returns, per task, the number of distinct finished
	// insight runs that have persisted snapshots — i.e. how many downloadable
	// CSV reports exist. The task list handler uses it to decide whether the
	// download entry is available even while a newer run is in flight.
	CountInsightRuns() (map[string]int, error)
	DeleteInsightSnapshotsByTask(taskID string) error

	CreateDiffManifestTask(task *model.DiffManifestTask) error
	GetDiffManifestTask(id string) (*model.DiffManifestTask, bool)
	// ListAgentCommandsForWorker backs the insight resume sweep: it needs to
	// know, for one Worker, which commands are still in flight (do not race
	// them) and which finished without being applied (take them over).
	ListAgentCommandsForWorker(ctx context.Context, params ListAgentCommandsForWorkerParams) ([]AgentCommand, error)
	// ClaimDiffManifestAttrsDispatch advances the task's dispatch version only if
	// it still matches expectedVersion, so exactly one re-dispatcher wins.
	ClaimDiffManifestAttrsDispatch(ctx context.Context, id string, expectedVersion uint64, now time.Time) (bool, error)
	// The three writes below are fenced on attrs_dispatch_version and touch only
	// the columns the attrs phase owns. A whole-row save after a lease handover
	// would roll back the archive key, the download status, or a newer status.
	CompleteDiffManifestAttrs(ctx context.Context, id string, expectedVersion uint64, completion AttrsCompletion) (bool, error)
	FailDiffManifestAttrs(ctx context.Context, id string, expectedVersion uint64, message string, now time.Time) (bool, error)
	BumpDiffManifestAttrsAttempts(ctx context.Context, id string, expectedVersion uint64, attempts int, now time.Time) (bool, error)
	// RecordDiffManifestInventory stores a listing result that finished while no
	// Server was waiting for it, so the attrs phase can run without re-walking.
	RecordDiffManifestInventory(ctx context.Context, id string, expectedVersion uint64, localPath string, lines, rawBytes uint64, now time.Time) (bool, error)
	// SetDiffManifestAttrsProgress records live counters from the attribute pass.
	// Monotonic; deliberately not fenced on the dispatch version (see the impl).
	SetDiffManifestAttrsProgress(ctx context.Context, id string, rows, pathsRows, hashBytes uint64, now time.Time) error
	// NormalizeDiffManifestAttrsRows writes the final row counters of a completed
	// export. Unlike the live progress update it ASSIGNS: progress counts every
	// TSV row, the final value counts files, so a completed task must be able to
	// move the counter down. No-op unless the task is completed.
	NormalizeDiffManifestAttrsRows(ctx context.Context, id string, rows uint64) error
	// SetDiffManifestSelectionPaths persists an inline (pasted) candidate list.
	// Kept out of the row columns so list queries never load it.
	SetDiffManifestSelectionPaths(ctx context.Context, id string, paths []string) error
	GetDiffManifestSelectionPaths(ctx context.Context, id string) ([]string, error)
	ListDiffManifestTasks() []*model.DiffManifestTask
	// LookupDiffManifestTaskStates returns the status and UpdatedAt of every
	// existing job in ids. Missing IDs are absent from the map; query errors are
	// returned so the artifact sweep never mistakes an outage for deleted jobs.
	LookupDiffManifestTaskStates(ctx context.Context, ids []string) (map[string]DiffManifestTaskState, error)
	// ListNonTerminalDiffManifestTasks returns only the tasks a runner may still
	// be driving. The resume sweep uses it so a deployment with years of finished
	// tasks does not get a full-table scan every five minutes.
	ListNonTerminalDiffManifestTasks(ctx context.Context) ([]*model.DiffManifestTask, error)
	SetDiffManifestTaskPublic(id string, isPublic bool) error
	UpdateDiffManifestTask(task *model.DiffManifestTask) error
	DeleteDiffManifestTask(id string) error
}

// ShardFinalizeResult is the terminal-shard aggregate the scheduler needs to
// finalize a task: whether every shard is terminal, the transferred totals,
// the failure mix, and the first informative failure (by shard id) so the
// task-level message matches the per-shard detail without listing every row.
type ShardFinalizeResult struct {
	// ShardCount is the total number of shards; zero means the task never
	// produced shards (e.g. a stop before scanning).
	ShardCount int
	// AllTerminal is true when no shard is pending/assigned/dispatched/
	// running/unknown. An empty task (no shards) is all-terminal.
	AllTerminal bool
	// BytesDone/FilesDone sum bytes_done_prev+bytes_done and
	// files_done_prev+files_done across terminal shards.
	BytesDone, FilesDone int64
	// FailedShards/InterruptedShards count failed and interrupted terminal
	// shards; InterruptedShards is a subset of FailedShards.
	FailedShards, InterruptedShards int
	// AnyCanceled is true when at least one shard is canceled.
	AnyCanceled bool
	// FirstFailure* come from the lowest-id failed/interrupted shard that
	// carries a usable reason. FirstFailureFound is false when no such shard
	// reported a message, letting the caller fall back to the generic text.
	FirstFailureFound   bool
	FirstFailureLastErr string
	FirstFailureUserMsg string
	FirstFailureTechMsg string
}

// InsightRun is a completed insight execution batch together with its
// aggregated directory snapshot totals.
type InsightRun struct {
	RunAt         time.Time `json:"run_at" doc:"Start time identifying the run; pass it back as the run selector."`
	SnapshotCount int       `json:"snapshot_count" doc:"How many per-directory snapshots the run produced."`
	BytesDone     int64     `json:"bytes_done" doc:"Total bytes observed in the run."`
	FilesDone     int64     `json:"files_done" doc:"Total files observed in the run."`
}

// Memory is an in-process, mutex-guarded Store implementation. It is
// suitable for a single control-plane instance / development use;
// state is lost on restart.
type Memory struct {
	mu                sync.RWMutex
	tasks             map[string]*model.Task
	shards            map[string]*model.Shard
	workers           map[string]*model.Worker
	audits            []*model.AuditLog
	remotes           map[string]*model.Remote
	regions           map[string]*model.Region
	regionManifestDir map[string]string
	pools             map[string]*model.Pool
	poolMembers       map[string]string
	snapshots         []model.InsightSnapshot
	diffManifestTasks map[string]*model.DiffManifestTask
}

// NewMemory creates an empty in-memory Store.
func NewMemory() *Memory {
	return &Memory{
		tasks:             make(map[string]*model.Task),
		shards:            make(map[string]*model.Shard),
		workers:           make(map[string]*model.Worker),
		remotes:           make(map[string]*model.Remote),
		regions:           make(map[string]*model.Region),
		regionManifestDir: make(map[string]string),
		pools:             make(map[string]*model.Pool),
		poolMembers:       make(map[string]string),
		diffManifestTasks: make(map[string]*model.DiffManifestTask),
	}
}

// Memory Store callers own Task and Shard snapshots, matching PostgreSQL rows;
// see cloneWorker.
func cloneTask(t *model.Task) *model.Task {
	if t == nil {
		return nil
	}
	copy := *t
	copy.FilterPaths = slices.Clone(t.FilterPaths)
	copy.PinnedWorkers = slices.Clone(t.PinnedWorkers)
	copy.MinAgeDate = cloneTime(t.MinAgeDate)
	copy.NextRunAt = cloneTime(t.NextRunAt)
	copy.LastRunAt = cloneTime(t.LastRunAt)
	copy.ScheduledStartAt = cloneTime(t.ScheduledStartAt)
	return &copy
}

func cloneShard(s *model.Shard) *model.Shard {
	if s == nil {
		return nil
	}
	copy := *s
	copy.Paths = slices.Clone(s.Paths)
	copy.Dirs = slices.Clone(s.Dirs)
	copy.ErrorDetail = maps.Clone(s.ErrorDetail)
	copy.NextRetryAt = cloneTime(s.NextRetryAt)
	copy.FinishedAt = cloneTime(s.FinishedAt)
	return &copy
}

func cloneTime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	copy := *t
	return &copy
}

// CreateTask stores a new Task, erroring if the ID is already used.
func (m *Memory) CreateTask(t *model.Task) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.tasks[t.ID]; exists {
		return fmt.Errorf("task %s already exists", t.ID)
	}
	m.tasks[t.ID] = cloneTask(t)
	return nil
}

// GetTask returns the Task with the given ID, if present.
func (m *Memory) GetTask(id string) (*model.Task, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.tasks[id]
	return cloneTask(t), ok
}

// LookupTaskVersions mirrors the PostgreSQL batch lookup: missing IDs are
// absent and read errors are surfaced.
func (m *Memory) LookupTaskVersions(_ context.Context, ids []string) (map[string]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]string, len(ids))
	for _, id := range ids {
		if t, ok := m.tasks[id]; ok {
			out[id] = t.ManifestVersion
		}
	}
	return out, nil
}

// ListTasks returns all known Tasks in unspecified order.
func (m *Memory) ListTasks() []*model.Task {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*model.Task, 0, len(m.tasks))
	for _, t := range m.tasks {
		out = append(out, cloneTask(t))
	}
	return out
}

func (m *Memory) ListTaskSummaries() []*model.Task {
	return m.listTaskSummaries("", false)
}

// ListTasksByOwner returns Tasks whose Owner field matches owner. Rows
// with an empty Owner are excluded – those are considered legacy and
// only surface via ListTasks (admin view).
func (m *Memory) ListTasksByOwner(owner string) []*model.Task {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*model.Task, 0)
	for _, t := range m.tasks {
		if t.Owner != "" && t.Owner == owner {
			out = append(out, cloneTask(t))
		}
	}
	return out
}

func (m *Memory) ListTaskSummariesByOwner(owner string) []*model.Task {
	if owner == "" {
		return []*model.Task{}
	}
	return m.listTaskSummaries(owner, false)
}

func (m *Memory) ListPublicTasks() []*model.Task {
	m.mu.RLock()
	defer m.mu.RUnlock()
	tasks := make([]*model.Task, 0)
	for _, task := range m.tasks {
		if task.IsPublic {
			tasks = append(tasks, cloneTask(task))
		}
	}
	return tasks
}

func (m *Memory) ListPublicTaskSummaries() []*model.Task {
	return m.listTaskSummaries("", true)
}

func (m *Memory) listTaskSummaries(owner string, publicOnly bool) []*model.Task {
	m.mu.RLock()
	defer m.mu.RUnlock()
	counts := m.liveTaskShardCounts()
	tasks := make([]*model.Task, 0)
	for _, task := range m.tasks {
		if (owner != "" && task.Owner != owner) || (publicOnly && !task.IsPublic) {
			continue
		}
		tasks = append(tasks, taskWithLiveShardCounts(task, counts[task.ID]))
	}
	return summarizeTasks(tasks)
}

func summarizeTasks(tasks []*model.Task) []*model.Task {
	summaries := make([]*model.Task, 0, len(tasks))
	for _, task := range tasks {
		copy := *task
		copy.FilterPathsCount = len(copy.FilterPaths)
		copy.FilterPaths = nil
		summaries = append(summaries, &copy)
	}
	return summaries
}

func (m *Memory) SetTaskPublic(id string, isPublic bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	task, exists := m.tasks[id]
	if !exists {
		return ErrTaskNotFound
	}
	clone := *task
	clone.IsPublic = isPublic
	m.tasks[id] = &clone
	return nil
}

func (m *Memory) ClaimTaskFeishuNotification(id string, status model.TaskStatus, state string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	task, exists := m.tasks[id]
	if !exists {
		return false, ErrTaskNotFound
	}
	if !task.FeishuNotify || task.Status != status || task.FeishuNotifiedState == state {
		return false, nil
	}
	clone := *task
	clone.FeishuNotifiedState = state
	m.tasks[id] = &clone
	return true, nil
}

func (m *Memory) ListPendingTasks() []*model.Task {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*model.Task, 0)
	for _, t := range m.tasks {
		if t.Status == model.TaskStatusPending {
			out = append(out, cloneTask(t))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Priority == out[j].Priority {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].Priority > out[j].Priority
	})
	return out
}

// ListScheduledTasks returns only tasks with a cron expression, mirroring the
// PG implementation's narrow query.
func (m *Memory) ListScheduledTasks() []*model.Task {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*model.Task, 0)
	for _, t := range m.tasks {
		if t.Schedule == "" {
			continue
		}
		out = append(out, cloneTask(t))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.Before(out[j].CreatedAt)
	})
	return out
}

// ListTaskRuns mirrors the PG implementation. The Memory store keeps no
// execution history, so this reports none rather than inventing runs; callers
// treat an empty page as "no recorded history", which is also what a task that
// has never finished looks like.
func (m *Memory) ListTaskRuns(_ context.Context, taskID string, offset, limit int) ([]*model.TaskRun, int, error) {
	return []*model.TaskRun{}, 0, nil
}

// SumTaskTransfers reports no totals: the Memory store has no task_runs.
func (m *Memory) SumTaskTransfers(context.Context, []string) (map[string]model.TaskTransferTotal, error) {
	return map[string]model.TaskTransferTotal{}, nil
}

// UpdateTask overwrites the stored Task with the same ID.
func (m *Memory) UpdateTask(t *model.Task) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.updateTaskLocked(t)
}

func (m *Memory) updateTaskLocked(t *model.Task) error {
	current, exists := m.tasks[t.ID]
	if !exists {
		return fmt.Errorf("task %s not found", t.ID)
	}
	clone := cloneTask(t)
	clone.IsPublic = current.IsPublic
	clone.FeishuNotify = current.FeishuNotify
	clone.OwnerEmail = current.OwnerEmail
	clone.OwnerUsername = current.OwnerUsername
	clone.FeishuNotifiedState = current.FeishuNotifiedState
	clone.ManifestDownloadStatus = current.ManifestDownloadStatus
	clone.ManifestObjectKey = current.ManifestObjectKey
	clone.ManifestUploadTempPath = current.ManifestUploadTempPath
	clone.ManifestDownloadError = current.ManifestDownloadError
	clone.ManifestDownloadUpdatedAt = current.ManifestDownloadUpdatedAt
	m.tasks[t.ID] = clone
	return nil
}

func (m *Memory) UpdateTaskIfManifestVersion(t *model.Task, expectedVersion string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	current, exists := m.tasks[t.ID]
	if !exists {
		return false, fmt.Errorf("task %s not found", t.ID)
	}
	if current.ManifestVersion != expectedVersion ||
		(current.Status != model.TaskStatusImporting && current.Status != model.TaskStatusRunning) {
		return false, nil
	}
	if err := m.updateTaskLocked(t); err != nil {
		return false, err
	}
	return true, nil
}

func (m *Memory) UpdateTaskForManifestImport(t *model.Task, replaced bool) (int64, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	current, exists := m.tasks[t.ID]
	if !exists {
		return 0, false, fmt.Errorf("task %s not found", t.ID)
	}
	switch current.Status {
	case model.TaskStatusCanceling, model.TaskStatusDeleting:
		return 0, false, nil
	}
	if replaced {
		current.Status = model.TaskStatusCanceled
		if current.ManifestMode {
			current.ManifestState = model.ManifestStateCanceled
		}
		current.LastError = "manifest import replaced by a new upload"
		current.UpdatedAt = time.Now()
	}
	current.ProgressEpoch++
	current.ProgressPct = 0
	current.UpdatedAt = t.UpdatedAt
	epoch := current.ProgressEpoch
	updated := cloneTask(t)
	updated.ProgressEpoch = epoch
	updated.ProgressPct = 0
	if err := m.updateTaskLocked(updated); err != nil {
		return 0, false, err
	}
	return epoch, true, nil
}

func (m *Memory) SetTaskDispatchSettings(id string, maxShardsPerWorker, transfers *int, updatedAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, exists := m.tasks[id]
	if !exists {
		return fmt.Errorf("task %s not found", id)
	}
	if maxShardsPerWorker != nil {
		t.MaxShardsPerWorker = *maxShardsPerWorker
	}
	if transfers != nil {
		t.Transfers = *transfers
	}
	t.UpdatedAt = updatedAt
	return nil
}

// UpdateTaskStatus writes only status/last_error/updated_at on the stored
// Task, leaving all other fields intact. See the Store interface for why.
func (m *Memory) UpdateTaskStatus(id string, status model.TaskStatus, lastError string, updatedAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, exists := m.tasks[id]
	if !exists {
		return fmt.Errorf("task %s not found", id)
	}
	t.Status = status
	if t.ManifestMode {
		switch status {
		case model.TaskStatusCanceled:
			t.ManifestState = model.ManifestStateCanceled
		case model.TaskStatusFailed:
			t.ManifestState = model.ManifestStateFailed
		}
	}
	t.LastError = lastError
	t.UpdatedAt = updatedAt
	return nil
}

// UpdateTaskShareToken writes only share_token/updated_at on the stored Task.
func (m *Memory) UpdateTaskShareToken(id, token string, updatedAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, exists := m.tasks[id]
	if !exists {
		return fmt.Errorf("task %s not found", id)
	}
	t.ShareToken = token
	t.UpdatedAt = updatedAt
	return nil
}

// SetTaskManifestDownload writes only the local-manifest download columns.
func (m *Memory) SetTaskManifestDownload(id string, status model.ManifestDownloadStatus, objectKey, tempPath, errText string, updatedAt *time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, exists := m.tasks[id]
	if !exists {
		return ErrTaskNotFound
	}
	t.ManifestDownloadStatus = status
	t.ManifestObjectKey = objectKey
	t.ManifestUploadTempPath = tempPath
	t.ManifestDownloadError = errText
	if updatedAt != nil {
		t.ManifestDownloadUpdatedAt = *updatedAt
	} else {
		t.ManifestDownloadUpdatedAt = time.Time{}
	}
	return nil
}

// SetTaskManifestDownloadIfCurrent writes the download columns only while the
// stored task is still the uploading attempt that started at or before
// updatedBefore.
func (m *Memory) SetTaskManifestDownloadIfCurrent(id string, status model.ManifestDownloadStatus, objectKey, tempPath, errText string, updatedBefore, updatedAt time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, exists := m.tasks[id]
	if !exists {
		return false, ErrTaskNotFound
	}
	if t.ManifestDownloadStatus != model.ManifestDownloadUploading {
		return false, nil
	}
	if t.ManifestDownloadUpdatedAt.After(updatedBefore) {
		return false, nil
	}
	t.ManifestDownloadStatus = status
	t.ManifestObjectKey = objectKey
	t.ManifestUploadTempPath = tempPath
	t.ManifestDownloadError = errText
	t.ManifestDownloadUpdatedAt = updatedAt
	return true, nil
}

// FailUploadingManifestDownloads marks every in-flight archive upload failed.
func (m *Memory) FailUploadingManifestDownloads(reason string, updatedAt time.Time) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	changed := 0
	for _, t := range m.tasks {
		if t.ManifestDownloadStatus != model.ManifestDownloadUploading {
			continue
		}
		t.ManifestDownloadStatus = model.ManifestDownloadFailed
		t.ManifestDownloadError = reason
		t.ManifestUploadTempPath = ""
		t.ManifestDownloadUpdatedAt = updatedAt
		changed++
	}
	return changed, nil
}

// FinalizeTaskResult writes only the run-result columns; see the interface.
func (m *Memory) FinalizeTaskResult(id string, status model.TaskStatus, lastError string, bytesDone, filesDone int64, avgSpeed float64, updatedAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, exists := m.tasks[id]
	if !exists {
		return fmt.Errorf("task %s not found", id)
	}
	t.Status = status
	t.LastError = lastError
	t.BytesDone = bytesDone
	t.FilesDone = filesDone
	t.AvgSpeed = avgSpeed
	if status == model.TaskStatusCompleted {
		t.ProgressPct = 100
	}
	t.UpdatedAt = updatedAt
	return nil
}

// SetTaskManifestInfo writes only manifest_lines/manifest_shards/updated_at.
func (m *Memory) SetTaskManifestInfo(id string, lines, shards int, updatedAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, exists := m.tasks[id]
	if !exists {
		return fmt.Errorf("task %s not found", id)
	}
	t.ManifestLines = lines
	t.ManifestShards = shards
	t.UpdatedAt = updatedAt
	return nil
}

func (m *Memory) SetTaskManifestProgress(id string, lines, produced int, state model.ManifestState, updatedAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, exists := m.tasks[id]
	if !exists {
		return fmt.Errorf("task %s not found", id)
	}
	// Progress may only advance a live import. A late shard event must not
	// overwrite a failed task's reverted marker back to "listing".
	if t.Status != model.TaskStatusImporting && t.Status != model.TaskStatusRunning {
		return nil
	}
	t.ManifestLines = lines
	t.ManifestProducedShards = produced
	t.ManifestState = state
	t.UpdatedAt = updatedAt
	return nil
}

func (m *Memory) CommitTaskManifest(id, expectedVersion string, lines, shards int, marker string, updatedAt time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, exists := m.tasks[id]
	if !exists {
		return false, fmt.Errorf("task %s not found", id)
	}
	if t.Status == model.TaskStatusCanceling || t.Status == model.TaskStatusCanceled || t.Status == model.TaskStatusDeleting {
		return false, nil
	}
	// A producer whose version was replaced by a restart claim or a newer
	// upload must not overwrite the current manifest.
	if t.ManifestVersion != expectedVersion {
		return false, nil
	}
	t.ManifestLines = lines
	t.ManifestProducedShards = shards
	t.ManifestShards = shards
	t.ManifestCommitMarker = marker
	t.ManifestState = model.ManifestStateCommitted
	t.UpdatedAt = updatedAt
	return true, nil
}

func (m *Memory) ClaimOrphanedManifestRestart(id, expectedVersion, newVersion string, updatedAt time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, exists := m.tasks[id]
	if !exists {
		return false, fmt.Errorf("task %s not found", id)
	}
	if !t.ManifestMode || t.ManifestVersion != expectedVersion ||
		(t.Status != model.TaskStatusImporting && t.Status != model.TaskStatusRunning) ||
		t.ManifestState != model.ManifestStateListing || t.ManifestShards != 0 {
		return false, nil
	}
	t.ManifestVersion = newVersion
	t.UpdatedAt = updatedAt
	return true, nil
}

// PromoteImportingToRunning flips importing→running only when still importing.
func (m *Memory) PromoteImportingToRunning(id string, lastRunAt, updatedAt time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, exists := m.tasks[id]
	if !exists {
		return false, fmt.Errorf("task %s not found", id)
	}
	if t.Status != model.TaskStatusImporting {
		return false, nil
	}
	t.Status = model.TaskStatusRunning
	t.LastRunAt = &lastRunAt
	t.UpdatedAt = updatedAt
	return true, nil
}

// ClaimPendingTask flips pending→running only when still pending.
func (m *Memory) ClaimPendingTask(id string, updatedAt time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, exists := m.tasks[id]
	if !exists {
		return false, fmt.Errorf("task %s not found", id)
	}
	if t.Status != model.TaskStatusPending {
		return false, nil
	}
	t.Status = model.TaskStatusRunning
	t.LastError = ""
	t.UpdatedAt = updatedAt
	return true, nil
}

// FailImportingTask flips importing→failed only when still importing.
func (m *Memory) FailImportingTask(id, lastError string, updatedAt time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, exists := m.tasks[id]
	if !exists {
		return false, fmt.Errorf("task %s not found", id)
	}
	if t.Status != model.TaskStatusImporting {
		return false, nil
	}
	t.Status = model.TaskStatusFailed
	if t.ManifestMode {
		t.ManifestState = model.ManifestStateFailed
	}
	t.LastError = lastError
	t.UpdatedAt = updatedAt
	return true, nil
}

// FailOrphanedManifest fails a promoted manifest listing whose in-process
// producer was lost (a Server restart or primary handover). The first
// streamed shard promotes the task to running before the manifest commits, so
// FailImportingTask deliberately ignores it; only the orphaned shape (still
// listing, no shards committed) is matched here. A task that left importing
// for a real run, a cancel or a delete is still newer than this failure and
// wins.
func (m *Memory) FailOrphanedManifest(id string, expectedEpoch *int64, lastError string, updatedAt time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, exists := m.tasks[id]
	if !exists {
		return false, fmt.Errorf("task %s not found", id)
	}
	if (t.Status != model.TaskStatusImporting && t.Status != model.TaskStatusRunning) ||
		!t.ManifestMode || t.ManifestState != model.ManifestStateListing || t.ManifestShards != 0 {
		return false, nil
	}
	if expectedEpoch != nil && t.ProgressEpoch != *expectedEpoch {
		return false, nil
	}
	t.Status = model.TaskStatusFailed
	t.ManifestState = model.ManifestStateFailed
	t.LastError = lastError
	t.UpdatedAt = updatedAt
	return true, nil
}

// BeginTaskProgressEpoch starts a new execution run and resets its canonical
// user-visible progress. The returned epoch fences delayed old-run writers.
func (m *Memory) BeginTaskProgressEpoch(id string, updatedAt time.Time) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, exists := m.tasks[id]
	if !exists {
		return 0, fmt.Errorf("task %s not found", id)
	}
	t.ProgressEpoch++
	t.ProgressPct = 0
	t.UpdatedAt = updatedAt
	return t.ProgressEpoch, nil
}

// StartTaskRun is the Memory counterpart of the atomic run start: one lock
// acquisition updates the epoch, counters, last_run_at and status together so a
// reader never observes the new epoch beside the previous run's totals.
func (m *Memory) StartTaskRun(id string, updatedAt time.Time) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, exists := m.tasks[id]
	if !exists {
		return 0, fmt.Errorf("task %s not found", id)
	}
	t.ProgressEpoch++
	t.ProgressPct = 0
	t.BytesDone = 0
	t.FilesDone = 0
	t.AvgSpeed = 0
	t.LastRunAt = &updatedAt
	t.Status = model.TaskStatusRunning
	t.LastError = ""
	t.UpdatedAt = updatedAt
	return t.ProgressEpoch, nil
}

// UpdateTaskProgressMax advances progress only when epoch is current.
func (m *Memory) UpdateTaskProgressMax(id string, epoch int64, candidate int) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, exists := m.tasks[id]
	if !exists {
		return 0, fmt.Errorf("task %s not found", id)
	}
	if t.ProgressEpoch != epoch {
		return 0, fmt.Errorf("task %s progress epoch is stale", id)
	}
	if candidate < 0 {
		candidate = 0
	}
	if candidate > 100 {
		candidate = 100
	}
	if candidate > t.ProgressPct {
		t.ProgressPct = candidate
	}
	return t.ProgressPct, nil
}

// AdjustTaskShardCounters atomically shifts a task's shard counters by the
// given deltas, each clamped at 0. See the Store interface for the contract.
func (m *Memory) AdjustTaskShardCounters(taskID string, dTotal, dDone, dRunning, dFailed int, dBytes, dFiles int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, exists := m.tasks[taskID]
	if !exists {
		return fmt.Errorf("task %s not found", taskID)
	}
	t.ShardsTotal = clampInt(t.ShardsTotal + dTotal)
	t.ShardsDone = clampInt(t.ShardsDone + dDone)
	t.ShardsRunning = clampInt(t.ShardsRunning + dRunning)
	t.ShardsFailed = clampInt(t.ShardsFailed + dFailed)
	t.ShardBytesDone = clampInt64(t.ShardBytesDone + dBytes)
	t.ShardFilesDone = clampInt64(t.ShardFilesDone + dFiles)
	return nil
}

// ReconcileTaskShardCounters recomputes a task's shard counters from the
// in-memory shard set and force-writes them.
func (m *Memory) ReconcileTaskShardCounters(taskID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.reconcileTaskShardCountersLocked(taskID)
}

func (m *Memory) reconcileTaskShardCountersLocked(taskID string) error {
	t, exists := m.tasks[taskID]
	if !exists {
		return fmt.Errorf("task %s not found", taskID)
	}
	var total, done, running, failed int
	var bytesDone, filesDone, totalFiles int64
	for _, s := range m.shards {
		if s.TaskID != taskID {
			continue
		}
		total++
		switch s.Status {
		case model.ShardStatusSucceeded:
			done++
		case model.ShardStatusFailed:
			failed++
		case model.ShardStatusDispatched, model.ShardStatusRunning:
			running++
		}
		// Accumulate bytes/files across all non-idle shards so the
		// denormalized counters match the live SSE progress aggregation,
		// which also includes running and pending shards. A requeued shard
		// parks in pending with its counters zeroed while TotalFiles keeps
		// the previously observed denominator, so counting it keeps the
		// task-level total flat while it waits for a worker; a never-started
		// pending shard contributes zero. The prev terms honor rows written
		// before prev was deprecated — always 0 going forward, collapsing
		// to the current attempt's counters.
		switch s.Status {
		case model.ShardStatusSucceeded, model.ShardStatusFailed,
			model.ShardStatusDispatched, model.ShardStatusRunning,
			model.ShardStatusAssigned, model.ShardStatusUnknown,
			model.ShardStatusInterrupted, model.ShardStatusCanceled,
			model.ShardStatusPending:
			bytesDone += s.BytesDonePrev + s.BytesDone
			filesDone += s.FilesDonePrev + s.FilesDone
			totalFiles += s.FilesDonePrev + s.TotalFiles
		}
	}
	// A settled file_list manifest knows its exact file denominator from the
	// split itself. Prefer it over the shard-sum: shards created before the
	// per-shard prefill carry rclone's rolling totalTransfers, which can
	// undershoot the real line count and leave the task reporting more files
	// done than total. dir_list manifests count directories in ManifestLines
	// and keep the sampled sum, as do manifests that have not committed yet.
	if lines, ok := t.ManifestFileTotal(); ok {
		totalFiles = lines
	}
	t.ShardsTotal = total
	t.ShardsDone = done
	t.ShardsRunning = running
	t.ShardsFailed = failed
	t.ShardBytesDone = bytesDone
	t.ShardFilesDone = filesDone
	t.TotalFiles = totalFiles
	return nil
}

func clampInt(v int) int {
	if v < 0 {
		return 0
	}
	return v
}

func clampInt64(v int64) int64 {
	if v < 0 {
		return 0
	}
	return v
}

// DeleteTask removes the Task with the given ID.
func (m *Memory) DeleteTask(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.tasks[id]; !exists {
		return fmt.Errorf("task %s not found", id)
	}
	delete(m.tasks, id)
	return nil
}

func (m *Memory) BackfillOwnerDisplayName(owner, displayName string) (int, error) {
	if owner == "" || displayName == "" {
		return 0, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, t := range m.tasks {
		if t.Owner == owner && t.OwnerDisplayName == "" {
			t.OwnerDisplayName = displayName
			n++
		}
	}
	return n, nil
}

func (m *Memory) BackfillOwnerDisplayNames(ownerToName map[string]string) (int, error) {
	if len(ownerToName) == 0 {
		return 0, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, t := range m.tasks {
		if t.OwnerDisplayName == "" {
			if name, ok := ownerToName[t.Owner]; ok && name != "" {
				t.OwnerDisplayName = name
				n++
			}
		}
	}
	return n, nil
}

// CreateShard stores a new Shard.
func (m *Memory) CreateShard(s *model.Shard) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.shards[s.ID]; exists {
		return fmt.Errorf("shard %s already exists", s.ID)
	}
	m.shards[s.ID] = cloneShard(s)
	return nil
}

func (m *Memory) CreateManifestShard(s *model.Shard, manifestVersion string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, exists := m.tasks[s.TaskID]
	if !exists {
		return false, fmt.Errorf("task %s not found", s.TaskID)
	}
	if t.ManifestVersion != manifestVersion || (t.Status != model.TaskStatusImporting && t.Status != model.TaskStatusRunning) {
		return false, nil
	}
	if _, exists := m.shards[s.ID]; exists {
		return false, nil
	}
	m.shards[s.ID] = cloneShard(s)
	return true, nil
}

// GetShard returns the Shard with the given ID, if present.
func (m *Memory) GetShard(id string) (*model.Shard, bool) {
	s, ok, _ := m.LoadShard(id)
	return s, ok
}

// LoadShard returns the Shard with the given ID. The in-memory store cannot
// fail a read, so the error is always nil.
func (m *Memory) LoadShard(id string) (*model.Shard, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s, ok := m.shards[id]
	return cloneShard(s), ok, nil
}

// ListShardsByTask returns all Shards belonging to a Task.
func (m *Memory) ListShardsByTask(taskID string) []*model.Shard {
	shards, _, _ := m.ListShardsByTaskPage(taskID, 0, 0, nil, "", "")
	return shards
}

func (m *Memory) LiveShardSpeed(taskID string) float64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var speed float64
	for _, shard := range m.shards {
		if shard.TaskID != taskID {
			continue
		}
		if shard.Status.IsActive() {
			speed += shard.AvgSpeed
		}
	}
	return speed
}

func (m *Memory) LatestShardError(taskID string) *model.Shard {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var latest *model.Shard
	for _, shard := range m.shards {
		if shard.TaskID != taskID || (shard.LastError == "" && len(shard.ErrorDetail) == 0) {
			continue
		}
		if latest == nil || shard.UpdatedAt.After(latest.UpdatedAt) ||
			(shard.UpdatedAt.Equal(latest.UpdatedAt) && shard.ID > latest.ID) {
			latest = shard
		}
	}
	return cloneShard(latest)
}

// ListShardsByTaskPage returns a page of shards for the task.
func (m *Memory) ListShardsByTaskPage(taskID string, offset, limit int, statuses []string, pathQuery, worker string) ([]*model.Shard, int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	pq := strings.ToLower(pathQuery)
	out := make([]*model.Shard, 0)
	for _, s := range m.shards {
		if s.TaskID != taskID {
			continue
		}
		if len(statuses) > 0 && !containsShardStatus(statuses, string(s.Status)) {
			continue
		}
		if worker != "" && s.WorkerID != worker {
			continue
		}
		if pq != "" && !strings.Contains(strings.ToLower(s.PathPrefix), pq) {
			continue
		}
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	total := len(out)
	if offset < 0 {
		offset = 0
	}
	if offset >= total {
		return []*model.Shard{}, total, nil
	}
	out = out[offset:]
	if limit > 0 && limit < len(out) {
		out = out[:limit]
	}
	for i, shard := range out {
		out[i] = cloneShard(shard)
	}
	return out, total, nil
}

func (m *Memory) ListShardSummariesByTaskPage(taskID string, offset, limit int, statuses []string, pathQuery, worker string) ([]*model.Shard, int, error) {
	shards, total, err := m.ListShardsByTaskPage(taskID, offset, limit, statuses, pathQuery, worker)
	if err != nil {
		return nil, 0, err
	}
	summaries := make([]*model.Shard, 0, len(shards))
	for _, shard := range shards {
		copy := *shard
		copy.Paths, copy.Dirs = nil, nil
		summaries = append(summaries, &copy)
	}
	return summaries, total, nil
}

func containsShardStatus(statuses []string, target string) bool {
	for _, status := range statuses {
		if status == target {
			return true
		}
	}
	return false
}

// ListShardWorkersByTask returns the distinct, sorted worker ids assigned to
// the task's shards (empty worker id excluded).
func (m *Memory) ListShardWorkersByTask(taskID string) []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	seen := make(map[string]struct{})
	for _, s := range m.shards {
		if s.TaskID != taskID || s.WorkerID == "" {
			continue
		}
		seen[s.WorkerID] = struct{}{}
	}
	out := make([]string, 0, len(seen))
	for w := range seen {
		out = append(out, w)
	}
	sort.Strings(out)
	return out
}

// TaskHasLiveShards reports whether any shard is still in-flight.
func (m *Memory) TaskHasLiveShards(taskID string) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, s := range m.shards {
		if s.TaskID == taskID && s.Status.IsLive() {
			return true, nil
		}
	}
	return false, nil
}

// ShardFinalizeSnapshot mirrors the PG aggregate: it walks the task's shards
// once, sums terminal transfer totals, counts failures, and latches the lowest
// idle informative failure so the task-level reason matches shardFailureReason.
func (m *Memory) ShardFinalizeSnapshot(taskID string) (ShardFinalizeResult, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := ShardFinalizeResult{AllTerminal: true}
	firstID := ""
	for _, s := range m.shards {
		if s.TaskID != taskID {
			continue
		}
		result.ShardCount++
		switch s.Status {
		case model.ShardStatusSucceeded, model.ShardStatusFailed, model.ShardStatusCanceled, model.ShardStatusInterrupted:
		default:
			result.AllTerminal = false
			continue
		}
		result.BytesDone += s.BytesDonePrev + s.BytesDone
		result.FilesDone += s.FilesDonePrev + s.FilesDone
		if s.Status == model.ShardStatusCanceled {
			result.AnyCanceled = true
		}
		if s.Status != model.ShardStatusFailed && s.Status != model.ShardStatusInterrupted {
			continue
		}
		result.FailedShards++
		if s.Status == model.ShardStatusInterrupted {
			result.InterruptedShards++
		}
		user, _ := s.ErrorDetail["user_message"].(string)
		technical, _ := s.ErrorDetail["technical_message"].(string)
		informative := strings.TrimSpace(s.LastError) != "" || strings.TrimSpace(user) != "" || strings.TrimSpace(technical) != ""
		if informative && (!result.FirstFailureFound || s.ID < firstID) {
			result.FirstFailureFound = true
			result.FirstFailureLastErr = s.LastError
			result.FirstFailureUserMsg = user
			result.FirstFailureTechMsg = technical
			firstID = s.ID
		}
	}
	return result, nil
}

// CancelPendingShardsOfStoppedTasks mirrors the PostgreSQL sweep. Unknown
// shards are left alone: the Agent may still be running the job.
func (m *Memory) CancelPendingShardsOfStoppedTasks(updatedAt time.Time) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	affected := make(map[string]struct{})
	for _, s := range m.shards {
		if s.Status != model.ShardStatusPending {
			continue
		}
		task, ok := m.tasks[s.TaskID]
		if !ok || !taskShardsStopped(task) {
			continue
		}
		finishedAt := updatedAt
		s.Status = model.ShardStatusCanceled
		s.NextRetryAt = nil
		s.LastError = ""
		s.ErrorDetail = nil
		s.UpdatedAt = updatedAt
		s.FinishedAt = &finishedAt
		affected[s.TaskID] = struct{}{}
	}
	taskIDs := make([]string, 0, len(affected))
	for taskID := range affected {
		taskIDs = append(taskIDs, taskID)
	}
	sort.Strings(taskIDs)
	return taskIDs, nil
}

// taskShardsStopped reports whether a task can no longer run pending or
// unknown shards. A failed task counts only when it carries the scan-manifest
// rollback marker: an ordinary failed task should have no live shards, and
// silently canceling them would hide that invariant.
func taskShardsStopped(task *model.Task) bool {
	if task == nil {
		return true
	}
	switch task.Status {
	case model.TaskStatusCanceling, model.TaskStatusCanceled, model.TaskStatusDeleting:
		return true
	case model.TaskStatusFailed:
		return task.ManifestState == model.ManifestStateReverted
	}
	return false
}

// ShardDenominatorsExact reports whether every shard of the task carries an
// explicit TotalFiles (and at least one shard exists), reading only the
// counter field — the in-memory mirror of the PG column-scoped query.
func (m *Memory) ShardDenominatorsExact(taskID string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	found := false
	for _, s := range m.shards {
		if s.TaskID != taskID {
			continue
		}
		if s.TotalFiles <= 0 {
			return false
		}
		found = true
	}
	return found
}

// ListActiveShardsByTask returns the assigned/dispatched/running/unknown
// shards of a task.
func (m *Memory) ListActiveShardsByTask(taskID string) ([]*model.Shard, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*model.Shard, 0)
	for _, s := range m.shards {
		if s.TaskID == taskID && s.Status.IsActive() {
			out = append(out, cloneShard(s))
		}
	}
	return out, nil
}

// UpdateShard overwrites the stored Shard with the same ID. TotalFiles is
// monotonic: callers holding stale shard copies (scheduler retry/stop paths)
// must not drag the denominator back below a prefilled or later-sampled
// value, mirroring the PG GREATEST guard. A file_list manifest shard keeps
// its manifest-line prefill; only dir_list manifests and inline shards can
// raise it.
func (m *Memory) UpdateShard(s *model.Shard) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	existing, exists := m.shards[s.ID]
	if !exists {
		return fmt.Errorf("shard %s not found", s.ID)
	}
	if m.manifestTotalIsAuthoritative(existing) {
		s.TotalFiles = existing.TotalFiles
	} else if s.TotalFiles < existing.TotalFiles {
		s.TotalFiles = existing.TotalFiles
	}
	m.shards[s.ID] = cloneShard(s)
	return nil
}

// ClaimShardForDispatch atomically flips a shard pending→dispatched under lock,
// returning claimed=false if another caller already moved it off pending.
func (m *Memory) ClaimShardForDispatch(shardID, workerID string, updatedAt time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, exists := m.shards[shardID]
	if !exists {
		return false, fmt.Errorf("shard %s not found", shardID)
	}
	if s.Status != model.ShardStatusPending || (s.NextRetryAt != nil && s.NextRetryAt.After(updatedAt)) {
		return false, nil
	}
	s.Status = model.ShardStatusDispatched
	s.NextRetryAt = nil
	s.WorkerID = workerID
	s.LastError = ""
	s.UpdatedAt = updatedAt
	return true, nil
}

// DeleteShardsByTask removes every Shard belonging to the given Task.
func (m *Memory) DeleteShardsByTask(taskID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, s := range m.shards {
		if s.TaskID == taskID {
			delete(m.shards, id)
		}
	}
	return nil
}

func (m *Memory) DeleteShardsIfManifestVersion(taskID, expectedVersion string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, exists := m.tasks[taskID]
	if !exists || t.ManifestVersion != expectedVersion ||
		(t.Status != model.TaskStatusImporting && t.Status != model.TaskStatusRunning) {
		return false, nil
	}
	for id, s := range m.shards {
		if s.TaskID == taskID {
			delete(m.shards, id)
		}
	}
	return true, nil
}

// DeleteOrphanShards removes shard rows whose owning Task no longer exists.
func (m *Memory) DeleteOrphanShards() (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	removed := 0
	for id, s := range m.shards {
		if _, ok := m.tasks[s.TaskID]; !ok {
			delete(m.shards, id)
			removed++
		}
	}
	return removed, nil
}

// manifestTotalIsAuthoritative reports whether a shard's total_files is the
// manifest line count rather than a live rclone sample. A file_list manifest
// shard knows its exact file count up front; a dir_list manifest counts
// directories (not files) and keeps the sampling semantics. The caller holds
// m.mu.
func (m *Memory) manifestTotalIsAuthoritative(shard *model.Shard) bool {
	if shard == nil || shard.ManifestPath == "" || shard.TotalFiles <= 0 {
		return false
	}
	task, ok := m.tasks[shard.TaskID]
	return ok && task.FilterType == model.FilterFileList
}

// UpdateShardProgress writes live transfer totals for an in-flight shard.
func (m *Memory) UpdateShardProgress(id string, bytesDone, filesDone, totalFiles, totalBytes int64, speed float64, updatedAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, exists := m.shards[id]
	if !exists {
		return fmt.Errorf("shard %s not found", id)
	}
	if !s.Status.IsActive() {
		return nil
	}
	// Every counter is monotonic (mirrors the PG GREATEST guard): a sample must
	// not regress a prefilled or earlier denominator, and a zero sample means
	// the stats group is gone rather than that the transfer went backwards.
	// A file_list manifest shard's total_files is its manifest line count and
	// stays fixed; dir_list and inline shards keep sampling it.
	if bytesDone > s.BytesDone {
		s.BytesDone = bytesDone
	}
	if filesDone > s.FilesDone {
		s.FilesDone = filesDone
	}
	if totalFiles > s.TotalFiles && !m.manifestTotalIsAuthoritative(s) {
		s.TotalFiles = totalFiles
	}
	if totalBytes > s.TotalBytes {
		s.TotalBytes = totalBytes
	}
	s.AvgSpeed = speed
	s.UpdatedAt = updatedAt
	return nil
}

// UpdateAttemptProgress applies a transient progress sample without changing
// the attempt state. It mirrors the PostgreSQL join by resolving the owning
// shard from its current attempt ID.
func (m *Memory) UpdateAttemptProgress(attemptID string, bytesDone, filesDone, totalFiles, totalBytes int64, speed float64, updatedAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, shard := range m.shards {
		if shard.AttemptID != attemptID {
			continue
		}
		if !shard.Status.IsActive() {
			return nil
		}
		// Every counter is monotonic (mirrors the PG GREATEST guard): a zero
		// sample means the stats group is gone, not that the transfer went
		// backwards. A file_list manifest shard's total_files is its manifest
		// line count and stays fixed; dir_list and inline shards keep sampling.
		if bytesDone > shard.BytesDone {
			shard.BytesDone = bytesDone
		}
		if filesDone > shard.FilesDone {
			shard.FilesDone = filesDone
		}
		if totalFiles > shard.TotalFiles && !m.manifestTotalIsAuthoritative(shard) {
			shard.TotalFiles = totalFiles
		}
		if totalBytes > shard.TotalBytes {
			shard.TotalBytes = totalBytes
		}
		shard.AvgSpeed = speed
		shard.UpdatedAt = updatedAt
		return nil
	}
	return fmt.Errorf("attempt %s shard not found", attemptID)
}

// FailPendingShardsByTask fails every still-pending shard of a task. See the
// Store interface for why StopTask bulk-fails the pending majority.
func (m *Memory) FailPendingShardsByTask(taskID, reason string, updatedAt time.Time) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, s := range m.shards {
		if s.TaskID != taskID || s.Status != model.ShardStatusPending {
			continue
		}
		s.Status = model.ShardStatusFailed
		s.NextRetryAt = nil
		s.LastError = reason
		s.UpdatedAt = updatedAt
		finished := updatedAt
		s.FinishedAt = &finished
		n++
	}
	return n, nil
}

// CancelPendingShardsByTask flips pending shards to canceled in one pass,
// mirroring the PG single-statement update.
func (m *Memory) CancelPendingShardsByTask(taskID string, updatedAt time.Time) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, s := range m.shards {
		if s.TaskID != taskID || s.Status != model.ShardStatusPending {
			continue
		}
		s.Status = model.ShardStatusCanceled
		s.LastError = ""
		s.NextRetryAt = nil
		s.UpdatedAt = updatedAt
		finished := updatedAt
		s.FinishedAt = &finished
		n++
	}
	return n, nil
}

// MarkActiveShardsUnknown marks all active shards for a worker as "unknown"
// when the worker disconnects.
func (m *Memory) MarkActiveShardsUnknown(workerID, reason string, updatedAt time.Time) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.markActiveShardsUnknown(workerID, reason, updatedAt), nil
}

func (m *Memory) markActiveShardsUnknown(workerID, reason string, updatedAt time.Time) int {
	n := 0
	for _, s := range m.shards {
		if s.WorkerID != workerID {
			continue
		}
		if s.Status == model.ShardStatusAssigned || s.Status == model.ShardStatusDispatched || s.Status == model.ShardStatusRunning {
			s.Status = model.ShardStatusUnknown
			s.LastError = reason
			s.UpdatedAt = updatedAt
			n++
		}
	}
	return n
}

// UpdateShardErrorIfPending conditionally updates LastError only if pending.
func (m *Memory) UpdateShardErrorIfPending(shardID, errorMsg string, updatedAt time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, exists := m.shards[shardID]
	if !exists || s.Status != model.ShardStatusPending {
		return false, nil
	}
	s.LastError = errorMsg
	s.UpdatedAt = updatedAt
	return true, nil
}

// FailShardIfPending mirrors the PostgreSQL conditional failure.
func (m *Memory) FailShardIfPending(shardID, errorMsg string, updatedAt time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, exists := m.shards[shardID]
	if !exists || s.Status != model.ShardStatusPending {
		return false, nil
	}
	s.Status = model.ShardStatusFailed
	s.LastError = errorMsg
	s.UpdatedAt = updatedAt
	finished := updatedAt
	s.FinishedAt = &finished
	return true, nil
}

// ListPendingShards returns one pending shard per task per round. Priority and
// age order tasks within a round, preventing a large task from hiding all
// other tasks behind the scheduler's bounded fetch.
func (m *Memory) ListPendingShards(limit int) []*model.Shard {
	m.mu.RLock()
	defer m.mu.RUnlock()
	groups := make(map[string][]*model.Shard)
	now := time.Now()
	for _, s := range m.shards {
		task, taskExists := m.tasks[s.TaskID]
		if s.Status == model.ShardStatusPending && taskExists && task.Status == model.TaskStatusRunning &&
			(s.NextRetryAt == nil || !s.NextRetryAt.After(now)) {
			groups[s.TaskID] = append(groups[s.TaskID], s)
		}
	}
	taskIDs := make([]string, 0, len(groups))
	for taskID, shards := range groups {
		taskIDs = append(taskIDs, taskID)
		sort.Slice(shards, func(i, j int) bool {
			if shards[i].UpdatedAt.Equal(shards[j].UpdatedAt) {
				return shards[i].ID < shards[j].ID
			}
			return shards[i].UpdatedAt.Before(shards[j].UpdatedAt)
		})
	}
	sort.Slice(taskIDs, func(i, j int) bool {
		ti, tj := m.tasks[taskIDs[i]], m.tasks[taskIDs[j]]
		if ti.Priority != tj.Priority {
			return ti.Priority > tj.Priority
		}
		if !ti.CreatedAt.Equal(tj.CreatedAt) {
			return ti.CreatedAt.Before(tj.CreatedAt)
		}
		return taskIDs[i] < taskIDs[j]
	})
	out := make([]*model.Shard, 0)
	for rank := 0; ; rank++ {
		added := false
		for _, taskID := range taskIDs {
			if rank >= len(groups[taskID]) {
				continue
			}
			out = append(out, cloneShard(groups[taskID][rank]))
			added = true
			if limit > 0 && len(out) == limit {
				return out
			}
		}
		if !added {
			break
		}
	}
	return out
}

// ListUnknownShards returns shards in "unknown" state ordered by age.
func (m *Memory) ListUnknownShards(limit int) []*model.Shard {
	return m.ListUnknownShardsAfter(time.Time{}, "", limit)
}
func (m *Memory) ListUnknownShardsAfter(after time.Time, id string, limit int) []*model.Shard {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []*model.Shard
	for _, s := range m.shards {
		task, taskExists := m.tasks[s.TaskID]
		if !taskExists || s.Status != model.ShardStatusUnknown || s.UpdatedAt.Before(after) || (s.UpdatedAt.Equal(after) && s.ID <= id) {
			continue
		}
		switch task.Status {
		case model.TaskStatusRunning, model.TaskStatusCanceling, model.TaskStatusCanceled, model.TaskStatusDeleting:
			out = append(out, s)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].UpdatedAt.Equal(out[j].UpdatedAt) {
			return out[i].ID < out[j].ID
		}
		return out[i].UpdatedAt.Before(out[j].UpdatedAt)
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	for i, shard := range out {
		out[i] = cloneShard(shard)
	}
	return out
}

// CountActiveShardsByWorker counts dispatched/running shards for a worker.
func (m *Memory) CountActiveShardsByWorker(workerID string) (int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	count := 0
	for _, s := range m.shards {
		if s.WorkerID == workerID && s.Status.IsActive() {
			count++
		}
	}
	return count, nil
}

func (m *Memory) ListActiveShardCountsByWorker(taskID string) (map[string]int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	counts := make(map[string]int)
	for _, s := range m.shards {
		if s.TaskID == taskID && s.WorkerID != "" && s.Status.IsActive() {
			counts[s.WorkerID]++
		}
	}
	return counts, nil
}

// RegisterWorker adds or replaces a Worker registration.
func (m *Memory) RegisterWorker(w *model.Worker) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	w = cloneWorker(w)
	w.Revision = 1
	w.Pool = model.DefaultPool
	if existing, ok := m.workers[w.ID]; ok {
		if w.ConnectionID != "" && existing.SchedulingReason == "operator_disabled" {
			w.SchedulingState, w.SchedulingReason = existing.SchedulingState, existing.SchedulingReason
		}
		w.ActiveShards = existing.ActiveShards
		w.Revision = existing.Revision + 1
		w.Pool = existing.Pool
	}
	w.Status = model.WorkerStatusForConnection(w.ConnectionState)
	w.SchedulingDisabled = w.SchedulingState != "enabled"
	m.workers[w.ID] = w
	return nil
}

// GetWorker returns the Worker with the given ID, if present.
func (m *Memory) GetWorker(id string) (*model.Worker, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	w, ok := m.workers[id]
	return cloneWorker(w), ok
}

// ListWorkers returns all registered Workers.
func (m *Memory) ListWorkers() []*model.Worker {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*model.Worker, 0, len(m.workers))
	for _, w := range m.workers {
		out = append(out, cloneWorker(w))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// UpdateWorker overwrites the stored Worker with the same ID, except
// ActiveShards — the counter is owned by Adjust/SetWorkerActiveShards
// (atomic deltas) and a snapshot-based overwrite here would clobber
// concurrent reservations.
func (m *Memory) UpdateWorker(w *model.Worker) error { return m.updateWorker(w, "") }
func (m *Memory) UpdateWorkerHeartbeat(w *model.Worker, connectionID string) error {
	return m.updateWorker(w, connectionID)
}
func (m *Memory) updateWorker(w *model.Worker, connectionID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	w = cloneWorker(w)
	existing, exists := m.workers[w.ID]
	if !exists {
		return fmt.Errorf("worker %s not found", w.ID)
	}
	if connectionID != "" && (existing.ConnectionID != connectionID || existing.ConnectionState != "connected" || existing.AgentEpoch != w.AgentEpoch) {
		return nil
	}
	if connectionID == "" {
		w.AvailableAgentVersion = existing.AvailableAgentVersion
	}
	if existing.SchedulingReason == "operator_disabled" {
		w.SchedulingState, w.SchedulingReason = existing.SchedulingState, existing.SchedulingReason
	}
	w.ActiveShards = existing.ActiveShards
	w.Revision = existing.Revision + 1
	w.Pool = existing.Pool
	w.Status = model.WorkerStatusForConnection(w.ConnectionState)
	w.SchedulingDisabled = w.SchedulingState != "enabled"
	m.workers[w.ID] = w
	return nil
}

func (m *Memory) UpdateWorkerScheduling(_ context.Context, w *model.Worker, disabled *bool, pool string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	current := m.workers[w.ID]
	if current == nil {
		return fmt.Errorf("worker %s not found", w.ID)
	}
	if pool != "" {
		if err := m.setWorkerPool(w.ID, pool); err != nil {
			return err
		}
	}
	current.MaxShards, current.Region = w.MaxShards, w.Region
	if disabled != nil {
		current.SchedulingDisabled = *disabled
		current.SchedulingState, current.SchedulingReason = w.SchedulingState, w.SchedulingReason
	}
	current.Revision++
	return nil
}

// MarkWorkerDisconnected conditionally marks a Worker row disconnected only
// when it is still connected. Health and scheduling fields are left untouched
// so they keep their independent semantics across the repair.
func (m *Memory) MarkWorkerDisconnected(workerID string, updatedAt time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	w, ok := m.workers[workerID]
	if !ok || w.ConnectionState != "connected" {
		return false, nil
	}
	w.ConnectionState = "disconnected"
	w.Status = model.WorkerStatusForConnection(w.ConnectionState)
	w.LastSeen = updatedAt
	w.Revision++
	return true, nil
}

// MarkDisconnectedWorkersUnhealthy repairs disconnected workers whose health
// state is still healthy.
func (m *Memory) MarkDisconnectedWorkersUnhealthy(reason string) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, w := range m.workers {
		if w.ConnectionState == "disconnected" && w.HealthState == "healthy" {
			w.HealthState = "unhealthy"
			w.HealthReason = reason
			w.Revision++
			n++
		}
	}
	return n, nil
}

// AdjustWorkerActiveShards atomically shifts the worker's in-flight
// shard counter by delta, clamped at zero.
func (m *Memory) AdjustWorkerActiveShards(workerID string, delta int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	w, exists := m.workers[workerID]
	if !exists {
		return fmt.Errorf("worker %s not found", workerID)
	}
	w.ActiveShards += delta
	if w.ActiveShards < 0 {
		w.ActiveShards = 0
	}
	w.Revision++
	return nil
}

// SetWorkerActiveShards force-writes the worker's in-flight counter.
func (m *Memory) SetWorkerActiveShards(workerID string, count int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	w, exists := m.workers[workerID]
	if !exists {
		return fmt.Errorf("worker %s not found", workerID)
	}
	w.ActiveShards = count
	w.Revision++
	return nil
}

func (m *Memory) SetWorkerActiveShardsIfCurrent(workerID string, revision int64, count int) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	w := m.workers[workerID]
	if w == nil || w.Revision != revision {
		return false, nil
	}
	w.ActiveShards = count
	w.Revision++
	return true, nil
}

// DeleteWorker removes the Worker with the given ID.
func (m *Memory) DeleteWorker(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.workers, id)
	return nil
}

// AppendAudit records an AuditLog entry.
func (m *Memory) AppendAudit(a *model.AuditLog) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.audits = append(m.audits, a)
	return nil
}

func (m *Memory) CreateRemote(r *model.Remote) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.remotes[r.ID]; exists {
		return fmt.Errorf("remote %s already exists", r.ID)
	}
	for _, existing := range m.remotes {
		if existing.Name == r.Name {
			return fmt.Errorf("remote name %q already in use", r.Name)
		}
	}
	m.remotes[r.ID] = util.MustDeepCopy(r)
	return nil
}

func (m *Memory) GetRemote(id string) (*model.Remote, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	r, ok := m.remotes[id]
	return util.MustDeepCopy(r), ok
}

func (m *Memory) GetRemoteByName(name string) (*model.Remote, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, r := range m.remotes {
		if r.Name == name {
			return util.MustDeepCopy(r), true
		}
	}
	return nil, false
}

func (m *Memory) ListRemotes() []*model.Remote {
	remotes, _ := m.ListRemotesPage(0, 0)
	return remotes
}

func (m *Memory) ListRemotesPage(offset, limit int) ([]*model.Remote, int) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*model.Remote, 0, len(m.remotes))
	for _, r := range m.remotes {
		out = append(out, util.MustDeepCopy(r))
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].ID < out[j].ID
		}
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	total := len(out)
	if offset < 0 {
		offset = 0
	}
	if offset >= total {
		return []*model.Remote{}, total
	}
	out = out[offset:]
	if limit > 0 && limit < len(out) {
		out = out[:limit]
	}
	return out, total
}

func (m *Memory) UpdateRemote(r *model.Remote) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.remotes[r.ID]; !exists {
		return fmt.Errorf("remote %s not found", r.ID)
	}
	if m.remotes[r.ID].Sync.Running(time.Now()) {
		return ErrRemoteSyncRunning
	}
	m.remotes[r.ID] = util.MustDeepCopy(r)
	return nil
}

// UpdateRemotes validates the whole batch before applying anything, so a
// failure (missing remote or a remote syncing) leaves every record untouched.
func (m *Memory) UpdateRemotes(rs []*model.Remote) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	for _, r := range rs {
		current, exists := m.remotes[r.ID]
		if !exists {
			return fmt.Errorf("remote %s not found", r.ID)
		}
		if current.Sync.Running(now) {
			return ErrRemoteSyncRunning
		}
	}
	for _, r := range rs {
		m.remotes[r.ID] = util.MustDeepCopy(r)
	}
	return nil
}

func (m *Memory) DeleteRemote(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.remotes[id]; !exists {
		return fmt.Errorf("remote %s not found", id)
	}
	if m.remotes[id].Sync.Running(time.Now()) {
		return ErrRemoteSyncRunning
	}
	delete(m.remotes, id)
	return nil
}

func (m *Memory) CreateRegion(r *model.Region) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.regions[r.ID]; exists {
		return fmt.Errorf("region %s already exists", r.ID)
	}
	for _, existing := range m.regions {
		if existing.Code == r.Code {
			return fmt.Errorf("region code %q already in use", r.Code)
		}
	}
	m.regions[r.ID] = r
	return nil
}

func (m *Memory) GetRegion(id string) (*model.Region, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	r, ok := m.regions[id]
	return r, ok
}

func (m *Memory) GetRegionByCode(code string) (*model.Region, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, r := range m.regions {
		if r.Code == code {
			return r, true
		}
	}
	return nil, false
}

func (m *Memory) ListRegions() []*model.Region {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*model.Region, 0, len(m.regions))
	for _, r := range m.regions {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name == out[j].Name {
			return out[i].Code < out[j].Code
		}
		return out[i].Name < out[j].Name
	})
	return out
}

func (m *Memory) UpdateRegion(r *model.Region) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.regions[r.ID]; !exists {
		return fmt.Errorf("region %s not found", r.ID)
	}
	m.regions[r.ID] = r
	return nil
}

func (m *Memory) DeleteRegion(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.regions[id]; !exists {
		return fmt.Errorf("region %s not found", id)
	}
	delete(m.regions, id)
	return nil
}

func (m *Memory) clonePoolLocked(pl *model.Pool) *model.Pool {
	copy := *pl
	copy.Members = []string{}
	for username, poolID := range m.poolMembers {
		if poolID == pl.ID {
			copy.Members = append(copy.Members, username)
		}
	}
	sort.Strings(copy.Members)
	return &copy
}

func (m *Memory) CreatePool(pl *model.Pool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.pools[pl.ID]; exists {
		return fmt.Errorf("pool %s already exists", pl.ID)
	}
	for _, existing := range m.pools {
		if existing.Code == pl.Code {
			return fmt.Errorf("pool code %q already in use", pl.Code)
		}
	}
	copy := *pl
	copy.Members = nil
	m.pools[pl.ID] = &copy
	return nil
}

func (m *Memory) GetPool(id string) (*model.Pool, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	pl, ok := m.pools[id]
	if !ok {
		return nil, false
	}
	return m.clonePoolLocked(pl), true
}

func (m *Memory) GetPoolByCode(code string) (*model.Pool, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, pl := range m.pools {
		if pl.Code == code {
			return m.clonePoolLocked(pl), true
		}
	}
	return nil, false
}

func (m *Memory) ListPools() []*model.Pool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*model.Pool, 0, len(m.pools))
	for _, pl := range m.pools {
		out = append(out, m.clonePoolLocked(pl))
	}
	sortedPools(out)
	return out
}

func (m *Memory) UpdatePool(pl *model.Pool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	existing, exists := m.pools[pl.ID]
	if !exists {
		return fmt.Errorf("pool %s not found", pl.ID)
	}
	existing.Name = pl.Name
	existing.UpdatedAt = pl.UpdatedAt
	return nil
}

func (m *Memory) DeletePool(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	pl, exists := m.pools[id]
	if !exists {
		return ErrPoolNotFound
	}
	inUse := &PoolInUseError{}
	for workerID, w := range m.workers {
		if w.Pool == pl.Code && (inUse.WorkerID == "" || workerID < inUse.WorkerID) {
			inUse.WorkerID = workerID
		}
	}
	if inUse.WorkerID != "" {
		return inUse
	}
	for username, poolID := range m.poolMembers {
		if poolID == id && (inUse.Member == "" || username < inUse.Member) {
			inUse.Member = username
		}
	}
	if inUse.Member != "" {
		return inUse
	}
	delete(m.pools, id)
	return nil
}

func (m *Memory) SetPoolMembers(poolID string, usernames []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.pools[poolID]; !exists {
		return ErrPoolNotFound
	}
	for _, username := range usernames {
		if owner, ok := m.poolMembers[username]; ok && owner != poolID {
			return ErrPoolMemberTaken
		}
	}
	for username, owner := range m.poolMembers {
		if owner == poolID {
			delete(m.poolMembers, username)
		}
	}
	for _, username := range usernames {
		m.poolMembers[username] = poolID
	}
	return nil
}

func (m *Memory) ListPoolMemberships() (map[string]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]string, len(m.poolMembers))
	for username, poolID := range m.poolMembers {
		if pl, ok := m.pools[poolID]; ok {
			out[username] = pl.Code
		}
	}
	return out, nil
}

func (m *Memory) SetWorkerPool(workerID, pool string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.setWorkerPool(workerID, pool)
}

func (m *Memory) setWorkerPool(workerID, pool string) error {
	w, ok := m.workers[workerID]
	if !ok {
		return fmt.Errorf("worker %s not found", workerID)
	}
	if pool != model.DefaultPool {
		found := false
		for _, pl := range m.pools {
			if pl.Code == pool {
				found = true
				break
			}
		}
		if !found {
			return ErrPoolNotFound
		}
	}
	w.Pool = pool
	w.Revision++
	return nil
}

func (m *Memory) CreateInsightSnapshot(s *model.InsightSnapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.upsertInsightSnapshot(s)
	return nil
}

func (m *Memory) CreateInsightSnapshots(snapshots []*model.InsightSnapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, snapshot := range snapshots {
		m.upsertInsightSnapshot(snapshot)
	}
	return nil
}

func (m *Memory) upsertInsightSnapshot(s *model.InsightSnapshot) {
	for i := range m.snapshots {
		if m.snapshots[i].ID == s.ID {
			m.snapshots[i] = *s
			return
		}
	}
	m.snapshots = append(m.snapshots, *s)
}

func (m *Memory) ListInsightSnapshotsByTask(taskID string) []*model.InsightSnapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var result []*model.InsightSnapshot
	for i := range m.snapshots {
		if m.snapshots[i].TaskID == taskID {
			snapCopy := m.snapshots[i]
			result = append(result, &snapCopy)
		}
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].RunAt.Equal(result[j].RunAt) {
			return result[i].PathPrefix < result[j].PathPrefix
		}
		return result[i].RunAt.After(result[j].RunAt)
	})
	return result
}

func (m *Memory) ListInsightRunsByTask(taskID string) ([]InsightRun, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	totals := make(map[time.Time]InsightRun)
	for i := range m.snapshots {
		if m.snapshots[i].TaskID == taskID {
			snapshot := m.snapshots[i]
			run := totals[snapshot.RunAt]
			run.RunAt = snapshot.RunAt
			run.SnapshotCount++
			run.BytesDone += snapshot.BytesDone
			run.FilesDone += snapshot.FilesDone
			totals[snapshot.RunAt] = run
		}
	}
	runs := make([]InsightRun, 0, len(totals))
	for _, run := range totals {
		runs = append(runs, run)
	}
	sort.Slice(runs, func(i, j int) bool { return runs[i].RunAt.After(runs[j].RunAt) })
	return runs, nil
}

func (m *Memory) ListInsightSnapshotsByRun(taskID string, runAt time.Time, offset, limit int) ([]*model.InsightSnapshot, int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var all []*model.InsightSnapshot
	for i := range m.snapshots {
		if m.snapshots[i].TaskID == taskID && m.snapshots[i].RunAt.Equal(runAt) {
			snapshot := m.snapshots[i]
			all = append(all, &snapshot)
		}
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].PathPrefix == all[j].PathPrefix {
			return all[i].ID < all[j].ID
		}
		return all[i].PathPrefix < all[j].PathPrefix
	})
	total := len(all)
	if offset >= total {
		return []*model.InsightSnapshot{}, total, nil
	}
	end := offset + limit
	if limit <= 0 || end > total {
		end = total
	}
	return all[offset:end], total, nil
}

func (m *Memory) ListLatestInsightSnapshotsByTask(taskID string) ([]*model.InsightSnapshot, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var latest time.Time
	for i := range m.snapshots {
		if m.snapshots[i].TaskID == taskID && m.snapshots[i].RunAt.After(latest) {
			latest = m.snapshots[i].RunAt
		}
	}
	if latest.IsZero() {
		return nil, nil
	}

	var result []*model.InsightSnapshot
	for i := range m.snapshots {
		if m.snapshots[i].TaskID == taskID && m.snapshots[i].RunAt.Equal(latest) {
			snapshot := m.snapshots[i]
			result = append(result, &snapshot)
		}
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].PathPrefix == result[j].PathPrefix {
			return result[i].ID < result[j].ID
		}
		return result[i].PathPrefix < result[j].PathPrefix
	})
	return result, nil
}

func (m *Memory) CountInsightRuns() (map[string]int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	seen := make(map[string]map[time.Time]struct{})
	for i := range m.snapshots {
		runs, ok := seen[m.snapshots[i].TaskID]
		if !ok {
			runs = make(map[time.Time]struct{})
			seen[m.snapshots[i].TaskID] = runs
		}
		runs[m.snapshots[i].RunAt] = struct{}{}
	}
	counts := make(map[string]int, len(seen))
	for taskID, runs := range seen {
		counts[taskID] = len(runs)
	}
	return counts, nil
}

func (m *Memory) DeleteInsightSnapshotsByTask(taskID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	kept := m.snapshots[:0]
	for i := range m.snapshots {
		if m.snapshots[i].TaskID != taskID {
			kept = append(kept, m.snapshots[i])
		}
	}
	m.snapshots = kept
	return nil
}
