// Package model defines the core domain types shared across the
// dataflux control plane: Task, Shard, Worker, Remote and AuditLog.
// Each domain lives in its own file for navigability.
package model

import (
	"fmt"
	"time"
	"unicode/utf8"
)

const MaxTaskNameLength = 64

// ValidateTaskNameLength applies to user-supplied names on creation.
func ValidateTaskNameLength(name string) error {
	if utf8.RuneCountInString(name) > MaxTaskNameLength {
		return fmt.Errorf("任务名称最多 %d 个字符", MaxTaskNameLength)
	}
	return nil
}

// TaskStatus is the lifecycle state of a migration Task.
type TaskStatus string

const (
	TaskStatusPending TaskStatus = "pending"
	// TaskStatusImporting is a persistent dispatch barrier while a large
	// manifest is uploaded or split. No shard may run until the complete
	// manifest has been committed and the task transitions to running.
	TaskStatusImporting TaskStatus = "importing"
	TaskStatusRunning   TaskStatus = "running"
	// TaskStatusCanceling means a stop request is durable but at least one
	// Agent attempt has not reported its terminal result yet. It is deliberately
	// non-terminal: only a durable job_canceled event can make active work
	// canceled.
	TaskStatusCanceling TaskStatus = "canceling"
	// TaskStatusDeleting is a tombstone used while active Agent attempts are
	// being stopped. Execution history remains addressable until cleanup.
	TaskStatusDeleting  TaskStatus = "deleting"
	TaskStatusCompleted TaskStatus = "completed"
	TaskStatusFailed    TaskStatus = "failed"
	// TaskStatusCanceled is terminal and means every shard is terminal and at
	// least one shard was confirmed canceled (or no Agent job ever existed).
	TaskStatusCanceled TaskStatus = "canceled"
)

// TaskType classifies a Task by its workflow intent so each entry
// point in the UI can show and create only the relevant tasks.
type TaskType string

const (
	TaskTypeSync    TaskType = "sync"    // one-way sync (default)
	TaskTypeLanding TaskType = "landing" // local or S3 → S3 (data tiering down)
	TaskTypeWarmup  TaskType = "warmup"  // S3 → local file (data prefetch)
	TaskTypeInsight TaskType = "insight" // 数据洞察：只统计源端目录文件数/大小，不搬数据
)

// Dispatch priorities. A larger Priority is dispatched earlier: the pending
// task dispatcher orders by it first (ListPendingTasks), and the shard
// dispatcher orders the tasks in each per-task round by it (ListPendingShards,
// where task_rank comes first and priority then orders that round).
const (
	// PriorityDefault is the neutral priority: sync, insight and any task type
	// without a specialised default resolve an omitted priority to it.
	PriorityDefault = 0
	// PriorityLow is the default for bulk background workflows (landing and
	// warmup). They move large volumes but are not time-critical, so they must
	// not starve sync tasks, which keep PriorityDefault.
	PriorityLow = -1
)

// DefaultTaskPriority returns the dispatch priority of a newly created task
// when the caller omits priority. Landing and warmup are background data
// movement, so they start below sync instead of competing with it; every other
// type keeps the neutral default of 0.
func DefaultTaskPriority(taskType TaskType) int {
	switch taskType {
	case TaskTypeLanding, TaskTypeWarmup:
		return PriorityLow
	default:
		return PriorityDefault
	}
}

// FilterType controls which paths within the remotes are included in
// the sync operation.
type FilterType string

const (
	// FilterAll syncs every file in the remote – no path filtering.
	FilterAll FilterType = "all"
	// FilterFileList syncs only the exact file paths listed in FilterPaths.
	FilterFileList FilterType = "file_list"
	// FilterDirList syncs all files that live under the directory paths
	// listed in FilterPaths (recursive).
	FilterDirList FilterType = "dir_list"
)

// ManifestState describes the producer-side state of a manifest.
// Task.Status controls copy scheduling; this field makes the producer progress
// explicit so a zero final shard count is never overloaded as "not finished".
type ManifestState string

const (
	ManifestStateNone      ManifestState = ""
	ManifestStateListing   ManifestState = "listing"
	ManifestStateCommitted ManifestState = "committed"
	ManifestStateFailed    ManifestState = "failed"
	ManifestStateCanceled  ManifestState = "canceled"
	// ManifestStateReverted marks a scan-generated manifest whose production
	// failed after the task had already switched into manifest mode. The
	// retained shards are not a usable plan: only a rescan may rebuild them,
	// and shard/task retry must be refused until that rescan cleans them up.
	ManifestStateReverted ManifestState = "reverted"
)

// ConflictPolicy controls how rclone treats a file that already exists on
// the destination under the same name during a copy.
type ConflictPolicy string

const (
	// ConflictOverwrite unconditionally re-transfers and overwrites every
	// matched destination file, skipping rclone's mtime/size comparison
	// entirely (rclone --ignore-times).
	ConflictOverwrite ConflictPolicy = "overwrite"
	// ConflictNewest copies only when the source is newer than the
	// destination, so the newer copy is always kept (rclone --update).
	ConflictNewest ConflictPolicy = "newest"
	// ConflictSkip leaves any existing destination file untouched and copies
	// only files that do not yet exist (rclone --ignore-existing).
	ConflictSkip ConflictPolicy = "skip"
	// ConflictChecksum overwrites destination files whose MD5 checksum
	// differs from the source, regardless of mtime/size (rclone --checksum).
	ConflictChecksum ConflictPolicy = "checksum"
)

// ManifestDownloadStatus is the archive state of a locally uploaded manifest.
type ManifestDownloadStatus string

const (
	ManifestDownloadNone      ManifestDownloadStatus = ""
	ManifestDownloadUploading ManifestDownloadStatus = "uploading"
	ManifestDownloadReady     ManifestDownloadStatus = "ready"
	ManifestDownloadFailed    ManifestDownloadStatus = "failed"
)

// Task is a user-created migration job between two rclone remotes
// (each of which may be a file or object storage backend).
type Task struct {
	ID string `json:"id" doc:"Stable task identifier; use it with the task detail, shard, stop and delete endpoints."`
	// TaskType classifies the workflow. Defaults to TaskTypeSync.
	TaskType TaskType `json:"task_type,omitempty" doc:"Workflow type: sync (copy between two remotes), landing (local/S3 to S3), warmup (S3 to local) or insight (source-only analysis)."`
	// Owner is the IAM stable owner key of the user who created this task.
	// Owns also accepts a legacy username while old rows are migrated.
	// Empty for pre-RBAC (legacy) rows; those are visible only to admins.
	Owner            string `json:"owner,omitempty" doc:"Owner key (IAM ownership id, or a legacy username). Empty for rows created before ownership was recorded; only admins see those."`
	OwnerDisplayName string `json:"owner_display_name,omitempty" doc:"Human-readable owner name, when one is known."`
	Name             string `json:"name" doc:"User-visible task name, not unique."`
	SourceFS         string `json:"source_fs" doc:"Source location as remote:path."`                                                               // rclone remote spec, e.g. "s3:bucket/path"
	DestinationFS    string `json:"destination_fs" doc:"Destination location as remote:path. Empty for insight tasks, which have no destination."` // rclone remote spec for destination
	BWLimit          string `json:"bw_limit,omitempty" doc:"Per-shard bandwidth cap as configured (e.g. 10M). Empty means unlimited."`
	Transfers        int    `json:"transfers,omitempty" doc:"Parallel file transfers configured per shard."`
	Checkers         int    `json:"checkers,omitempty" doc:"Parallel checkers configured per shard; 0 means derived from transfers."`
	// MultiThreadStreams overrides the number of parallel streams rclone uses
	// per large file for this task. 0 means unset, in which case the scheduler
	// falls back to its global default (see cmd/server/main.go).
	MultiThreadStreams int `json:"multi_thread_streams,omitempty" doc:"Parallel streams rclone uses per large file. Absent means the server default."`
	// ConflictPolicy controls how rclone handles a same-name file that
	// already exists on the destination. Defaults to ConflictOverwrite.
	ConflictPolicy ConflictPolicy `json:"conflict_policy,omitempty" doc:"How an existing destination file is handled: overwrite (always re-copy), newest (only when the source is newer), skip (never overwrite), checksum (overwrite when MD5 differs)."`
	// DryRun maps to rclone --dry-run: the transfer is simulated end to end
	// (planning, filtering, logging) but no data is written. It is a persistent
	// task property, so a scheduled/cron task dry-runs on every run until changed.
	DryRun bool `json:"dry_run,omitempty" doc:"When true the task runs end to end without writing data, for a sizing rehearsal. Persists across scheduled runs."`
	// Links, when true, copies symbolic links instead of skipping them
	// (rclone --links). A local destination restores them as real symlinks; a
	// non-local destination stores each as a "<name>.rclonelink" text file
	// holding the link target. Defaults to false: symlinks are ignored.
	Links bool `json:"links,omitempty" doc:"Copy symbolic links as links (rclone --links); only supported for same-region filesystem sync. Disabled for cross-region and non-filesystem tasks."`
	// FilterType controls which paths are included in the sync.
	// Defaults to FilterAll (sync everything).
	FilterType FilterType `json:"filter_type,omitempty" doc:"Which paths are copied: all (whole tree), file_list (exact paths in filter_paths) or dir_list (everything under those directories)."`
	// FilterPaths holds the explicit file or directory paths to include.
	// Only meaningful when FilterType is FilterFileList or FilterDirList.
	// For large-manifest tasks this is cleared: the paths live in each
	// shard's manifest file instead, and the fields below describe the import.
	FilterPaths      []string `json:"filter_paths,omitempty" doc:"The explicit paths backing file_list/dir_list. Cleared for manifest-mode tasks, where the list lives in shard manifests instead; use filter_paths_count or the filter-paths endpoint to read large lists."`
	FilterPathsCount int      `json:"-"`
	// ManifestMode marks a task whose FilterPaths were imported from a large
	// manifest (local upload or remote file) and streamed into shard manifest
	// files rather than stored inline. The Manifest* fields describe that import.
	ManifestMode bool `json:"manifest_mode,omitempty" doc:"The path list came from an uploaded manifest and was streamed into shard files rather than stored inline. The task stays in 'importing' until that finishes."`
	// ListFirstCopy makes the source-side Agent turn the selected paths into
	// file manifests while it lists them. Each completed manifest shard becomes
	// schedulable immediately, so a large directory does not need one enormous
	// user-provided TXT file before copying can start.
	ListFirstCopy bool `json:"list_first_copy,omitempty" doc:"The source is listed first and its file manifests become shards as they complete, so copying can start before the whole tree is listed."`
	// ListFirstType records the user selection before it is expanded to the
	// file_list manifests consumed by the scheduler (all, file_list or dir_list).
	ListFirstType FilterType `json:"list_first_type,omitempty" doc:"The user's original selection (all, file_list or dir_list) before list-first expands it into file manifests."`
	// DiffPrecheck asks for a source-minus-destination manifest before copy when
	// ConflictPolicy is skip. It is deliberately separate from ListFirstCopy:
	// a diff must finish both inventories before any path is safe to dispatch.
	DiffPrecheck bool `json:"diff_precheck,omitempty" doc:"A diff runs before copying so only missing or changed files move. Requires conflict_policy=skip."`
	// ManifestStorageFS is retained for existing task records. New list-first and
	// diff artifacts are stored under worker_dir.
	ManifestStorageFS string `json:"manifest_storage_fs,omitempty" doc:"DEPRECATED: retained from older task records. New artifacts are stored in the Worker's work directory."`
	// DiffPrecheckTaskID identifies the internal Diff Manifest child task. It
	// is diagnostic metadata; the user-visible lifecycle remains this Task.
	DiffPrecheckTaskID string `json:"diff_precheck_task_id,omitempty" doc:"Identifier of the internal diff child task. Diagnostic only; the visible lifecycle is this task."`
	// DiffPrecheckMissing* describe selected source file-list entries that were
	// absent or not regular files. They never participate in copy shards.
	DiffPrecheckMissingPath  string `json:"diff_precheck_missing_path,omitempty" doc:"A selected path that was absent or not a regular file during the diff precheck; diagnostic only."`
	DiffPrecheckMissingLines int64  `json:"diff_precheck_missing_lines,omitempty" doc:"How many selected lines the diff precheck could not resolve. These never enter copy shards."`
	// ManifestVersion is an immutable producer attempt namespace. A retry must
	// use a new version, preventing a restarted producer from overwriting shards
	// already observed by the Server.
	ManifestVersion string `json:"manifest_version,omitempty" doc:"Immutable namespace of the current manifest producer attempt. Diagnostic; changes on retry."`
	// ManifestState and ManifestProducedShards describe in-progress streaming.
	// ManifestShards remains the final count and is populated only on commit.
	ManifestState            ManifestState `json:"manifest_state,omitempty" doc:"Streaming-import state of a manifest-mode task (e.g. producing, committed, failed). Present only while a manifest import is tracked."`
	ManifestProducedShards   int           `json:"manifest_produced_shards,omitempty" doc:"Shards produced so far while the manifest import is still streaming. Use it to show import progress; manifest_shards is the final count once committed."`
	ManifestCommitMarker     string        `json:"manifest_commit_marker,omitempty" doc:"Internal marker set when the manifest import committed. Diagnostic."`
	ManifestProducerWorkerID string        `json:"manifest_producer_worker_id,omitempty" doc:"Worker that produced the manifest shards. Diagnostic."`
	// ManifestSource records where the manifest came from: the remote fs spec
	// (e.g. "s3:bucket/list.txt") for a remote import, "source listing" or
	// "difference precheck" for one the Server generated, or "scan" when a scan
	// listed an oversized source root itself. Consumers must check for these
	// sentinels before treating the value as a path. Empty for a local upload
	// (see ManifestFileName for the uploaded file's name).
	ManifestSource string `json:"manifest_source,omitempty" doc:"Where the manifest came from: a remote fs spec (remote:path) for a user-named remote manifest, otherwise one of the Server-generated sentinels (\"source listing\", \"difference precheck\", \"scan\"). Empty for a locally uploaded file."`
	// ManifestFileName is the original filename of a locally uploaded manifest.
	// Empty for remote imports.
	ManifestFileName string `json:"manifest_file_name,omitempty" doc:"Original filename of a locally uploaded manifest. Empty for remote imports."`
	// ManifestDownloadStatus tracks the archive copy of a locally uploaded
	// manifest. Empty means the feature is off or the manifest did not come
	// from a browser upload.
	ManifestDownloadStatus ManifestDownloadStatus `json:"manifest_download_status,omitempty" doc:"Archive state of a locally uploaded manifest: uploading, ready or failed. Empty when the manifest is not a local upload or downloads are disabled."`
	// ManifestDownloadError is a short user-facing reason when the archive
	// upload failed. S3 details stay in the server log.
	ManifestDownloadError string `json:"manifest_download_error,omitempty" doc:"User-facing reason the manifest archive upload failed. Absent while uploading or ready."`
	// ManifestObjectKey is the S3 object key. Internal: never serialized.
	ManifestObjectKey string `json:"-"`
	// ManifestUploadTempPath is the local copy of a browser upload while its
	// archive upload is in flight. Cleared together with deleting the file once
	// the archive reaches a terminal state. Internal.
	ManifestUploadTempPath string `json:"-"`
	// ManifestDownloadUpdatedAt fences stale uploaders after a failover.
	ManifestDownloadUpdatedAt time.Time `json:"-"`
	// ManifestLines is the number of non-blank, non-comment path lines consumed
	// from the manifest during the most recent import.
	ManifestLines int `json:"manifest_lines,omitempty" doc:"Number of non-blank, non-comment path lines consumed by the most recent manifest import."`
	// ManifestShards is the number of shards the manifest was split into.
	ManifestShards int `json:"manifest_shards,omitempty" doc:"Total shards the manifest was split into. Populated on commit; compare with manifest_produced_shards to see import progress."`

	// InsightRuns is the number of finished insight runs whose snapshots are
	// persisted, i.e. how many downloadable CSV reports exist. Response-only
	// enrichment filled by the task list handler for insight tasks; it is not
	// a task column and is never written back to the store.
	InsightRuns int `json:"insight_runs,omitempty" doc:"Insight tasks only: number of finished runs whose snapshots are persisted, i.e. how many CSV reports can be downloaded."`

	// Lifetime totals summed from task_runs. Response-only enrichment like
	// InsightRuns; omitted from SSE broadcasts, which do not load task_runs.
	TransferredBytes int64 `json:"transferred_bytes,omitempty" doc:"Bytes transferred across every finished run of the task (completed, failed or canceled). The run in progress is not included. Absent when no finished run is recorded; history starts when the task_runs table was deployed."`
	TransferredFiles int64 `json:"transferred_files,omitempty" doc:"Files transferred across every finished run of the task. Same scope as transferred_bytes."`
	FinishedRuns     int64 `json:"finished_runs,omitempty" doc:"Number of finished runs summed into transferred_bytes and transferred_files."`

	// Denormalized shard counters are maintained atomically by the Store so
	// progress broadcasts and task finalization do not scan every shard. These
	// are dashboard gauges where 0 is a meaningful value (e.g. "0/5 done"), so
	// they are always serialized rather than omitted when zero.
	ShardsTotal    int   `json:"shards_total" doc:"Number of shards the current run was split into. 0 while the split is still running."`
	ShardsDone     int   `json:"shards_done" doc:"Shards that reached a successful terminal state."`
	ShardsRunning  int   `json:"shards_running" doc:"Shards currently assigned to or running on a Worker (includes attempts not yet reported)."`
	ShardsFailed   int   `json:"shards_failed" doc:"Shards in a failed, canceled or interrupted state. ShardsTotal = done + running + failed once every shard is terminal."`
	ShardBytesDone int64 `json:"shard_bytes_done" doc:"Bytes transferred so far, summed from shard progress."`
	ShardFilesDone int64 `json:"shard_files_done" doc:"Files transferred so far, summed from shard progress."`
	// TotalFiles is the total file count for the current run. A settled
	// file_list manifest uses its manifest line count (exact); other tasks
	// aggregate shard progress samples (best-effort). Zero means unknown.
	TotalFiles int64 `json:"total_files,omitempty" doc:"File count for the current run: the manifest line count for a settled file_list manifest (exact), otherwise a best-effort aggregate of shard progress samples. Absent (or 0) means the total is not yet known."`
	// ProgressPct is the canonical user-visible progress for the current
	// execution epoch. It is monotonic within an epoch and is shared by the
	// SSE stream and GET/List API fallbacks.
	ProgressPct int `json:"progress_pct" doc:"Canonical 0-100 progress for the current execution run. Monotonic within a run, reset when a new run starts, and 100 once the run completes. Prefer this over computing a ratio from the shard counters."`
	// ProgressEpoch identifies the current execution run. Automatic shard
	// retries stay in the same epoch; a new scan/import starts a new epoch.
	ProgressEpoch int64 `json:"-" doc:"Internal run counter used to fence stale writes; not serialized."`
	Priority      int   `json:"priority" doc:"Dispatch priority; higher runs first."` // 任务优先级，越大越优先
	// MaxShardsPerWorker limits how many active shards from this task may run
	// on one Worker. Zero means no task-level cap; the Worker/global cap still
	// applies. Lowering the value does not interrupt already active shards.
	MaxShardsPerWorker int `json:"max_shards_per_worker,omitempty" doc:"Task-level cap on concurrently active shards per Worker. Absent or 0 means no task-specific cap."`
	// DirsPerShard controls how many directories from FilterPaths are
	// bundled into each Shard when FilterType is dir_list. 0 or 1 means
	// one directory per shard (default). Values > 1 merge that many
	// consecutive directories into one shard.
	DirsPerShard int `json:"dirs_per_shard,omitempty" doc:"Directories bundled into each shard for a dir_list task. Absent or 1 means one directory per shard."`
	// FilesPerShard controls how many file paths are bundled into each
	// Shard when FilterType is file_list. Defaults to 500,000 when 0.
	FilesPerShard int `json:"files_per_shard,omitempty" doc:"File paths bundled into each shard for a file_list task. Absent means the default of 500,000."`
	// CapacitySharding opts this task into capacity-aware file-list sharding:
	// it estimates the list's average file size and picks files_per_shard so
	// each shard carries about the target bytes. Defaults to false; the
	// [scheduler] smart_sharding setting is a separate master switch.
	CapacitySharding bool `json:"capacity_sharding,omitempty" doc:"When true, sync file-list tasks use capacity-aware sharding instead of the fixed files_per_shard count. Requires the global smart_sharding switch to be on."`
	// Status is the task lifecycle state. The enum tag feeds the OpenAPI spec,
	// so keep it in sync with the TaskStatus constants above.
	Status TaskStatus `json:"status" enum:"pending,importing,running,canceling,deleting,completed,failed,canceled" doc:"Lifecycle state; this is the field to branch on when polling a task. pending: created, waiting to be scheduled. importing: a large manifest is being uploaded or split; no shard runs yet. running: shards are executing. canceling: stop requested, waiting for active attempts to report. deleting: delete in progress. completed, failed, canceled: terminal -- stop polling and read last_error on failure."`
	// LastError stores the most recent scan or shard failure reason. It is
	// cleared when a new run starts and after a successful completion.
	LastError string `json:"last_error,omitempty" doc:"Most recent scan or shard failure reason. Empty when the last run did not fail; cleared when a new run starts."`
	// BytesDone, FilesDone and AvgSpeed record the totals across the
	// per-path copies executed by doScan. They are cumulative for the
	// task's most recent scan run (reset at each scan start).
	BytesDone int64   `json:"bytes_done,omitempty" doc:"Total bytes copied during the most recent run; reset when a new run starts."`
	FilesDone int64   `json:"files_done,omitempty" doc:"Total files copied during the most recent run; reset when a new run starts."`
	AvgSpeed  float64 `json:"avg_speed,omitempty" doc:"Average throughput in bytes per second. While a run is active this is the live aggregate; after it ends it is computed from the run's duration."` // bytes/sec, computed at scan completion

	// Schedule is a 5-field cron expression (e.g. "0 2 * * *") that
	// causes the task to be scanned automatically. Empty = manual only.
	// Evaluated in the server's local time zone (deployment pins
	// TZ=Asia/Shanghai). Valid for plain sync/landing/warmup/insight
	// tasks; manifest_mode, list_first_copy and diff_precheck tasks are
	// rejected because their re-run path resets existing shards instead
	// of regenerating the listing.
	Schedule string `json:"schedule,omitempty" doc:"Five-field cron expression (minute hour day-of-month month day-of-week) evaluated in Asia/Shanghai time, for recurring runs. Absent means the task only runs when triggered manually."`
	// MinAgeDays, when > 0, restricts the copy to files whose mtime is at
	// least this many days old (rclone --min-age). Evaluated dynamically at
	// each dispatch so it stays correct for recurring (cron) tasks. Takes
	// precedence over MinAgeDate.
	MinAgeDays int `json:"min_age_days,omitempty" doc:"Only copy files whose mtime is at least this many days old (rclone --min-age). Re-evaluated on every dispatch, so it stays correct for scheduled tasks."`
	// MinAgeDate, when set, restricts the copy to files whose modification
	// time is before this date. Translated to rclone --min-age at dispatch.
	// Deprecated in favour of MinAgeDays; kept for backward compatibility.
	MinAgeDate *time.Time `json:"min_age_date,omitempty" doc:"DEPRECATED in favour of min_age_days: only copy files modified before this timestamp. Kept for existing tasks."`
	// NextRunAt and LastRunAt track scheduled execution history.
	NextRunAt *time.Time `json:"next_run_at,omitempty" doc:"When the next scheduled run is due. Absent for tasks without a schedule."`
	LastRunAt *time.Time `json:"last_run_at,omitempty" doc:"When the most recent run started. Absent if the task has never run."`

	// ScheduledStartAt, when set, defers task execution until this absolute
	// time. Used for delayed landing tasks ("start in N hours"). Mutually
	// exclusive with Schedule (cron). Cleared after first dispatch.
	ScheduledStartAt *time.Time `json:"scheduled_start_at,omitempty" doc:"Absolute time before which the task must not be dispatched (used by 'start in N hours'). Cleared after the first dispatch."`

	// PinnedWorkers, when non-empty, restricts dispatch to these worker IDs.
	// Useful when a task must run on specific machines (e.g. same-region workers).
	// Empty slice means "use any available worker" (default round-robin).
	PinnedWorkers []string `json:"pinned_workers,omitempty" doc:"Worker IDs this task's shards are restricted to. Absent means any available Worker."`

	CreatedAt time.Time `json:"created_at" doc:"When the task was created."`
	UpdatedAt time.Time `json:"updated_at" doc:"Last time any task field changed. Useful as a poll cursor: progress and status updates bump it."`

	// ShareToken is the random credential for a read-only share link. Empty
	// means the task is not shared. It is exposed in the task detail response
	// only to the owner/admin, and is never returned to a share-link visitor.
	ShareToken string `json:"share_token,omitempty" doc:"Read-only share credential. Only returned to the owner or an admin, never to a share-link visitor or in list responses."`
	IsPublic   bool   `json:"is_public" doc:"Whether the task is published to all authenticated users. Published tasks are visible read-only to non-owners."`

	// FeishuNotify sends the creator a Feishu message when the task enters
	// running or a terminal state. OwnerEmail is captured from the creator's
	// IAM profile at creation and is the Feishu receive_id; it is never exposed.
	FeishuNotify bool   `json:"feishu_notify,omitempty" doc:"When true the task creator receives a Feishu message when the task starts running and when it finishes."`
	OwnerEmail   string `json:"-"`
	// OwnerUsername is the creator's lowercased IAM login name. Worker pool
	// membership is configured by username, which Owner (iam:<subject>) is not.
	OwnerUsername string `json:"-"`
	// FeishuNotifiedState is the last notified "<phase>:<progress_epoch>".
	// A conditional write on it makes each transition notify exactly once
	// across control-plane replicas.
	FeishuNotifiedState string `json:"-"`
}

// ManifestFileTotal returns the authoritative file denominator for a settled
// file_list manifest task. ManifestLines counts the paths the producer wrote
// to the shard manifests, so it is exact once the split committed; until then
// (listing/failed/reverted) there is no trustworthy total and callers must
// keep the rolling sampled sum. dir_list manifests count directories in
// ManifestLines, not files, and are deliberately excluded.
//
// This exists because per-shard denominators are not always trustworthy:
// shards created before the per-shard prefill carry rclone's
// core/stats totalTransfers, which is a derived value that can undershoot the
// real file count. Aggregating those samples let a task report more files
// done than total (e.g. 636,374/12,215 for a 1,262,581-line manifest).
// Insight tasks are excluded: they keep their own scan semantics even if a
// future path gives one a file_list manifest.
func (t *Task) ManifestFileTotal() (int64, bool) {
	if t == nil || t.TaskType == TaskTypeInsight || !t.ManifestMode ||
		t.FilterType != FilterFileList ||
		t.ManifestState != ManifestStateCommitted || t.ManifestLines <= 0 {
		return 0, false
	}
	return int64(t.ManifestLines), true
}

// TaskRun is one completed execution of a task, read from the durable
// observation_executions history. The task row itself only keeps the newest
// run's counters (bytes_done/files_done reset each run), so this is the only
// place a recurring task's past results survive.
//
// It deliberately carries no transfer totals: the observation history records
// outcome and timing but not bytes/files, and shards are deleted and rebuilt
// on every run, so per-run volume is not recoverable from the current schema.
type TaskRun struct {
	RunNumber int    `json:"run_number" doc:"1-based sequence within this task, newest first. 1 is the most recent execution."`
	Status    string `json:"status" enum:"success,failed,canceled,running" doc:"How the run ended. running means the execution is still in flight."`
	// StartedAt is a pointer because observation_executions.started_at is
	// nullable: when the collector adopts a run that is already in flight it
	// records the phase but deliberately leaves started_at NULL rather than
	// inventing a start time. A missing value must stay distinguishable from a
	// real timestamp; the zero value would render as year 1 in JSON.
	StartedAt  *time.Time `json:"started_at,omitempty" doc:"When the run started. Absent when the run was adopted while already in flight, so the real start time is unknown. Do not substitute another timestamp for it."`
	FinishedAt *time.Time `json:"finished_at,omitempty" doc:"When the run ended; absent while it is still running."`
	// DurationMS is only computed when both endpoints are known, so an unknown
	// start never yields a fabricated duration.
	DurationMS *int64 `json:"duration_ms,omitempty" doc:"Elapsed milliseconds for a finished run. Absent unless both started_at and finished_at are known."`
	Phase      string `json:"phase,omitempty" doc:"Last recorded phase of the run (pending, importing, running, canceling, completed, failed, canceled)."`
}
