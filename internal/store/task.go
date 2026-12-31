package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"go.uber.org/zap"

	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
)

func (p *PG) CreateTask(t *model.Task) error {
	filterPathsJSON, _ := json.Marshal(t.FilterPaths)
	pinnedWorkersJSON, _ := json.Marshal(t.PinnedWorkers)
	taskType := string(t.TaskType)
	if taskType == "" {
		taskType = "sync"
	}
	_, err := p.pool.Exec(context.Background(), `
		INSERT INTO tasks
		  (id, owner, owner_display_name, name, task_type, source_fs, destination_fs, bw_limit, transfers, checkers,
		   filter_type, filter_paths, dirs_per_shard, files_per_shard, capacity_sharding, status, bytes_done, files_done, avg_speed,
		   schedule, min_age_days, min_age_date, next_run_at, last_run_at, scheduled_start_at, conflict_policy,
		   priority, max_shards_per_worker, pinned_workers, links, last_error,
		   manifest_mode, list_first_copy, list_first_type, diff_precheck, manifest_storage_fs, manifest_version, manifest_state, manifest_produced_shards, manifest_commit_marker, manifest_producer_worker_id, manifest_source, manifest_file_name, manifest_lines, manifest_shards, diff_precheck_task_id, diff_precheck_missing_path, diff_precheck_missing_lines,
		   created_at, updated_at, share_token, multi_thread_streams, dry_run, is_public, feishu_notify, owner_email, owner_username,
		   manifest_download_status, manifest_object_key, manifest_upload_temp_path, manifest_download_error, manifest_download_updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28,$29,$30,$31,$32,$33,$34,$35,$36,$37,$38,$39,$40,$41,$42,$43,$44,$45,$46,$47,$48,$49,$50,$51,$52,$53,$54,$55,$56,$57,$58,$59,$60,$61,$62)`,
		t.ID, t.Owner, t.OwnerDisplayName, t.Name, taskType, t.SourceFS, t.DestinationFS,
		t.BWLimit, t.Transfers, t.Checkers,
		string(t.FilterType), string(filterPathsJSON), t.DirsPerShard, t.FilesPerShard, t.CapacitySharding,
		string(t.Status), t.BytesDone, t.FilesDone, t.AvgSpeed,
		t.Schedule, t.MinAgeDays, t.MinAgeDate, t.NextRunAt, t.LastRunAt, t.ScheduledStartAt, conflictPolicyOr(t.ConflictPolicy),
		t.Priority, t.MaxShardsPerWorker, string(pinnedWorkersJSON), t.Links, t.LastError,
		t.ManifestMode, t.ListFirstCopy, string(t.ListFirstType), t.DiffPrecheck, t.ManifestStorageFS, t.ManifestVersion, string(t.ManifestState), t.ManifestProducedShards, t.ManifestCommitMarker, t.ManifestProducerWorkerID, t.ManifestSource, t.ManifestFileName, t.ManifestLines, t.ManifestShards, t.DiffPrecheckTaskID, t.DiffPrecheckMissingPath, t.DiffPrecheckMissingLines,
		t.CreatedAt, t.UpdatedAt, t.ShareToken, t.MultiThreadStreams, t.DryRun, t.IsPublic, t.FeishuNotify, t.OwnerEmail, t.OwnerUsername,
		t.ManifestDownloadStatus, t.ManifestObjectKey, t.ManifestUploadTempPath, t.ManifestDownloadError, t.ManifestDownloadUpdatedAt,
	)
	return err
}

func (p *PG) GetTask(id string) (*model.Task, bool) {
	return p.GetTaskContext(context.Background(), id)
}

func (storage *PG) GetTaskContext(ctx context.Context, id string) (*model.Task, bool) {
	task, err := storage.LookupTask(ctx, id)
	return task, err == nil && task != nil
}

// LookupTaskVersions returns the current manifest_version of every existing
// task in ids. Missing IDs are absent from the map; query errors are returned
// so callers that delete data never mistake an outage for a deleted task.
func (storage *PG) LookupTaskVersions(ctx context.Context, ids []string) (map[string]string, error) {
	out := make(map[string]string, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := storage.pool.Query(ctx, `SELECT id, manifest_version FROM tasks WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id, version string
		if err := rows.Scan(&id, &version); err != nil {
			return nil, err
		}
		out[id] = version
	}
	return out, rows.Err()
}

func (storage *PG) LookupTask(ctx context.Context, id string) (*model.Task, error) {
	row := storage.pool.QueryRow(ctx, `
		SELECT id, owner, owner_display_name, name, task_type, source_fs, destination_fs, bw_limit, transfers, checkers,
		       filter_type, filter_paths, dirs_per_shard, files_per_shard, capacity_sharding, status, bytes_done, files_done, avg_speed,
		       schedule, min_age_days, min_age_date, next_run_at, last_run_at, scheduled_start_at, conflict_policy,
		       priority, max_shards_per_worker, pinned_workers, links, last_error,
		       manifest_mode, list_first_copy, list_first_type, diff_precheck, manifest_storage_fs, manifest_version, manifest_state, manifest_produced_shards, manifest_commit_marker, manifest_producer_worker_id, manifest_source, manifest_file_name, manifest_lines, manifest_shards, diff_precheck_task_id, diff_precheck_missing_path, diff_precheck_missing_lines,
		       shards_total, shards_done, shards_running, shards_failed, shard_bytes_done, shard_files_done, total_files,
		       progress_pct, progress_epoch,
		       created_at, updated_at, share_token, multi_thread_streams, dry_run, is_public, feishu_notify, owner_email, owner_username,
		       manifest_download_status, manifest_object_key, manifest_upload_temp_path, manifest_download_error, manifest_download_updated_at
		FROM tasks WHERE id=$1`, id)
	task, err := scanTask(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return task, nil
}

func (p *PG) ListTasks() []*model.Task {
	rows, err := p.pool.Query(context.Background(), `
		SELECT id, owner, owner_display_name, name, task_type, source_fs, destination_fs, bw_limit, transfers, checkers,
		       filter_type, filter_paths, dirs_per_shard, files_per_shard, capacity_sharding, status, bytes_done, files_done, avg_speed,
		       schedule, min_age_days, min_age_date, next_run_at, last_run_at, scheduled_start_at, conflict_policy,
		       priority, max_shards_per_worker, pinned_workers, links, last_error,
		       manifest_mode, list_first_copy, list_first_type, diff_precheck, manifest_storage_fs, manifest_version, manifest_state, manifest_produced_shards, manifest_commit_marker, manifest_producer_worker_id, manifest_source, manifest_file_name, manifest_lines, manifest_shards, diff_precheck_task_id, diff_precheck_missing_path, diff_precheck_missing_lines,
		       shards_total, shards_done, shards_running, shards_failed, shard_bytes_done, shard_files_done, total_files,
		       progress_pct, progress_epoch,
		       created_at, updated_at, share_token, multi_thread_streams, dry_run, is_public, feishu_notify, owner_email, owner_username,
		       manifest_download_status, manifest_object_key, manifest_upload_temp_path, manifest_download_error, manifest_download_updated_at
		FROM tasks ORDER BY created_at DESC`)
	if err != nil {
		p.log().Error("store: listing tasks failed", logging.Err(err))
		return []*model.Task{}
	}
	defer rows.Close()
	return collectTasks(p.log(), rows)
}

func (p *PG) ListTaskSummaries() []*model.Task {
	return p.listTaskSummaries("", nil)
}

func (p *PG) ListTasksByOwner(owner string) []*model.Task {
	rows, err := p.pool.Query(context.Background(), `
		SELECT id, owner, owner_display_name, name, task_type, source_fs, destination_fs, bw_limit, transfers, checkers,
		       filter_type, filter_paths, dirs_per_shard, files_per_shard, capacity_sharding, status, bytes_done, files_done, avg_speed,
		       schedule, min_age_days, min_age_date, next_run_at, last_run_at, scheduled_start_at, conflict_policy,
		       priority, max_shards_per_worker, pinned_workers, links, last_error,
		       manifest_mode, list_first_copy, list_first_type, diff_precheck, manifest_storage_fs, manifest_version, manifest_state, manifest_produced_shards, manifest_commit_marker, manifest_producer_worker_id, manifest_source, manifest_file_name, manifest_lines, manifest_shards, diff_precheck_task_id, diff_precheck_missing_path, diff_precheck_missing_lines,
		       shards_total, shards_done, shards_running, shards_failed, shard_bytes_done, shard_files_done, total_files,
		       progress_pct, progress_epoch,
		       created_at, updated_at, share_token, multi_thread_streams, dry_run, is_public, feishu_notify, owner_email, owner_username,
		       manifest_download_status, manifest_object_key, manifest_upload_temp_path, manifest_download_error, manifest_download_updated_at
		FROM tasks WHERE owner=$1 AND owner<>'' ORDER BY created_at DESC`, owner)
	if err != nil {
		p.log().Error("store: listing tasks failed", logging.Err(err))
		return []*model.Task{}
	}
	defer rows.Close()
	return collectTasks(p.log(), rows)
}

func (p *PG) ListTaskSummariesByOwner(owner string) []*model.Task {
	return p.listTaskSummaries("WHERE owner=$1 AND owner<>''", []any{owner})
}

func (p *PG) ListPublicTasks() []*model.Task {
	rows, err := p.pool.Query(context.Background(), `
		SELECT id, owner, owner_display_name, name, task_type, source_fs, destination_fs, bw_limit, transfers, checkers,
		       filter_type, filter_paths, dirs_per_shard, files_per_shard, capacity_sharding, status, bytes_done, files_done, avg_speed,
		       schedule, min_age_days, min_age_date, next_run_at, last_run_at, scheduled_start_at, conflict_policy,
		       priority, max_shards_per_worker, pinned_workers, links, last_error,
		       manifest_mode, list_first_copy, list_first_type, diff_precheck, manifest_storage_fs, manifest_version, manifest_state, manifest_produced_shards, manifest_commit_marker, manifest_producer_worker_id, manifest_source, manifest_file_name, manifest_lines, manifest_shards, diff_precheck_task_id, diff_precheck_missing_path, diff_precheck_missing_lines,
		       shards_total, shards_done, shards_running, shards_failed, shard_bytes_done, shard_files_done, total_files,
		       progress_pct, progress_epoch,
		       created_at, updated_at, share_token, multi_thread_streams, dry_run, is_public, feishu_notify, owner_email, owner_username,
		       manifest_download_status, manifest_object_key, manifest_upload_temp_path, manifest_download_error, manifest_download_updated_at
		FROM tasks WHERE is_public ORDER BY created_at DESC`)
	if err != nil {
		p.log().Error("store: listing public tasks failed", logging.Err(err))
		return []*model.Task{}
	}
	defer rows.Close()
	return collectTasks(p.log(), rows)
}

func (p *PG) ListPublicTaskSummaries() []*model.Task {
	return p.listTaskSummaries("WHERE is_public", nil)
}

func (p *PG) listTaskSummaries(where string, args []any) []*model.Task {
	query := `SELECT ` + taskLiveSummaryColumns + ` FROM tasks` + taskLiveShardCountsJoin + ` ` + where + ` ORDER BY created_at DESC, id DESC`
	rows, err := p.pool.Query(context.Background(), query, args...)
	if err != nil {
		p.log().Error("store: listing task summaries failed", logging.Err(err))
		return []*model.Task{}
	}
	defer rows.Close()
	return collectTaskSummaries(p.log(), rows)
}

// listTaskSummariesPlain returns summaries without the live shard-count
// LATERAL. Background sweeps need status/manifest fields only and read the
// shard rows separately when they need per-shard detail.
func (p *PG) listTaskSummariesPlain(where string, args []any) []*model.Task {
	query := `SELECT ` + taskSummaryColumns + ` FROM tasks` + where + ` ORDER BY created_at DESC, id DESC`
	rows, err := p.pool.Query(context.Background(), query, args...)
	if err != nil {
		p.log().Error("store: listing task summaries failed", logging.Err(err))
		return []*model.Task{}
	}
	defer rows.Close()
	return collectTaskSummaries(p.log(), rows)
}

const taskSummaryColumns = `id, owner, owner_display_name, name, task_type, source_fs, destination_fs, bw_limit, transfers, checkers,
		       filter_type, '[]'::text, dirs_per_shard, files_per_shard, capacity_sharding, status, bytes_done, files_done, avg_speed,
		       schedule, min_age_days, min_age_date, next_run_at, last_run_at, scheduled_start_at, conflict_policy,
		       priority, max_shards_per_worker, pinned_workers, links, last_error,
		       manifest_mode, list_first_copy, list_first_type, diff_precheck, manifest_storage_fs, manifest_version, manifest_state, manifest_produced_shards, manifest_commit_marker, manifest_producer_worker_id, manifest_source, manifest_file_name, manifest_lines, manifest_shards, diff_precheck_task_id, diff_precheck_missing_path, diff_precheck_missing_lines,
		       shards_total, shards_done, shards_running, shards_failed, shard_bytes_done, shard_files_done, total_files,
		       progress_pct, progress_epoch,
		       created_at, updated_at, share_token, multi_thread_streams, dry_run, is_public, feishu_notify, owner_email, owner_username,
		       manifest_download_status, manifest_object_key, manifest_upload_temp_path, manifest_download_error, manifest_download_updated_at,
		       filter_paths_count`

func (p *PG) SetTaskPublic(id string, isPublic bool) error {
	result, err := p.pool.Exec(context.Background(), `UPDATE tasks SET is_public=$2 WHERE id=$1`, id, isPublic)
	if err == nil && result.RowsAffected() == 0 {
		return ErrTaskNotFound
	}
	return err
}

func (p *PG) ClaimTaskFeishuNotification(id string, status model.TaskStatus, state string) (bool, error) {
	result, err := p.pool.Exec(context.Background(), `
		UPDATE tasks SET feishu_notified_state=$3
		WHERE id=$1 AND feishu_notify AND status=$2 AND feishu_notified_state<>$3`, id, string(status), state)
	if err != nil {
		return false, err
	}
	return result.RowsAffected() == 1, nil
}

const updateTaskAssignmentsSQL = `
		UPDATE tasks SET
		  owner=$2, owner_display_name=$3, name=$4, task_type=$5, source_fs=$6, destination_fs=$7,
		  bw_limit=$8, transfers=$9, checkers=$10,
		  filter_type=$11, dirs_per_shard=$12, files_per_shard=$13,
		  status=$14, bytes_done=$15, files_done=$16, avg_speed=$17,
		  schedule=$18, min_age_days=$19, min_age_date=$20, next_run_at=$21, last_run_at=$22, scheduled_start_at=$23, conflict_policy=$24,
		  priority=$25, max_shards_per_worker=$26, pinned_workers=$27, links=$28, last_error=$29,
		  manifest_mode=$30, list_first_copy=$31, list_first_type=$32, diff_precheck=$33, manifest_storage_fs=$34, manifest_version=$35, manifest_state=$36, manifest_produced_shards=$37, manifest_commit_marker=$38, manifest_producer_worker_id=$39, manifest_source=$40, manifest_file_name=$41, manifest_lines=$42, manifest_shards=$43, diff_precheck_task_id=$44, diff_precheck_missing_path=$45, diff_precheck_missing_lines=$46,
		  updated_at=$47, share_token=$48, multi_thread_streams=$49, dry_run=$50, capacity_sharding=$51`

func (p *PG) UpdateTask(t *model.Task) error {
	_, err := p.execTaskUpdate(context.Background(), t, "")
	return err
}

// UpdateTaskIfManifestVersion writes the full task only while it still carries
// expectedVersion and is still importing or running. A replacing upload or a
// stop that landed first wins, so a restart admission built from a stale
// snapshot cannot roll the task back to its claimed state.
func (p *PG) UpdateTaskIfManifestVersion(t *model.Task, expectedVersion string) (bool, error) {
	rows, err := p.execTaskUpdate(context.Background(), t,
		` AND manifest_version=$52 AND status IN ('importing','running')`, expectedVersion)
	if err != nil {
		return false, err
	}
	return rows == 1, nil
}

// UpdateTaskForManifestImport atomically closes a replaced import, advances the
// progress epoch and writes the full task unless the row is already being
// stopped or deleted. Canceled tasks stay rewritable for rescan/re-upload.
func (p *PG) UpdateTaskForManifestImport(t *model.Task, replaced bool) (int64, bool, error) {
	ctx := context.Background()
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return 0, false, err
	}
	defer tx.Rollback(ctx)
	var status model.TaskStatus
	if err := tx.QueryRow(ctx, `SELECT status FROM tasks WHERE id=$1 FOR UPDATE`, t.ID).Scan(&status); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, false, fmt.Errorf("task %s not found", t.ID)
		}
		return 0, false, err
	}
	switch status {
	case model.TaskStatusCanceling, model.TaskStatusDeleting:
		return 0, false, nil
	}
	if replaced {
		if _, err := tx.Exec(ctx, `
			UPDATE tasks SET status='canceled', last_error=$2,
				manifest_state=CASE WHEN manifest_mode THEN 'canceled' ELSE manifest_state END,
				updated_at=$3
			WHERE id=$1`, t.ID, "manifest import replaced by a new upload", time.Now()); err != nil {
			return 0, false, fmt.Errorf("close previous manifest import: %w", err)
		}
	}
	var epoch int64
	if err := tx.QueryRow(ctx, `
		UPDATE tasks
		SET progress_epoch = progress_epoch + 1, progress_pct = 0, updated_at = $2
		WHERE id = $1
		RETURNING progress_epoch`, t.ID, t.UpdatedAt).Scan(&epoch); err != nil {
		return 0, false, err
	}
	args := taskUpdateArgs(t)
	tag, err := tx.Exec(ctx, updateTaskAssignmentsSQL+` WHERE id=$1`, args...)
	if err != nil {
		return 0, false, err
	}
	if tag.RowsAffected() != 1 {
		return 0, false, fmt.Errorf("task %s not found", t.ID)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, false, err
	}
	return epoch, true, nil
}

// taskUpdateArgs renders the placeholders for updateTaskAssignmentsSQL.
// FilterPaths is immutable after task creation: keep the existing column
// instead of re-encoding and rewriting a potentially large JSON value on
// every scheduler/status update.
func taskUpdateArgs(t *model.Task) []any {
	pinnedWorkersJSON, _ := json.Marshal(t.PinnedWorkers)
	taskType := string(t.TaskType)
	if taskType == "" {
		taskType = "sync"
	}
	return []any{
		t.ID, t.Owner, t.OwnerDisplayName, t.Name, taskType, t.SourceFS, t.DestinationFS,
		t.BWLimit, t.Transfers, t.Checkers,
		string(t.FilterType), t.DirsPerShard, t.FilesPerShard,
		string(t.Status), t.BytesDone, t.FilesDone, t.AvgSpeed,
		t.Schedule, t.MinAgeDays, t.MinAgeDate, t.NextRunAt, t.LastRunAt, t.ScheduledStartAt, conflictPolicyOr(t.ConflictPolicy),
		t.Priority, t.MaxShardsPerWorker, string(pinnedWorkersJSON), t.Links, t.LastError,
		t.ManifestMode, t.ListFirstCopy, string(t.ListFirstType), t.DiffPrecheck, t.ManifestStorageFS, t.ManifestVersion, string(t.ManifestState), t.ManifestProducedShards, t.ManifestCommitMarker, t.ManifestProducerWorkerID, t.ManifestSource, t.ManifestFileName, t.ManifestLines, t.ManifestShards, t.DiffPrecheckTaskID, t.DiffPrecheckMissingPath, t.DiffPrecheckMissingLines,
		t.UpdatedAt, t.ShareToken, t.MultiThreadStreams, t.DryRun, t.CapacitySharding,
	}
}

func (p *PG) execTaskUpdate(ctx context.Context, t *model.Task, extraWhere string, extraArgs ...any) (int64, error) {
	args := taskUpdateArgs(t)
	args = append(args, extraArgs...)
	tag, err := p.pool.Exec(ctx, updateTaskAssignmentsSQL+` WHERE id=$1`+extraWhere, args...)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// UpdateTaskShareToken writes only share_token/updated_at, so a concurrent
// full UpdateTask is not clobbered. Setting a fresh token revokes any old
// share link; setting "" disables sharing.
func (p *PG) UpdateTaskShareToken(id, token string, updatedAt time.Time) error {
	_, err := p.pool.Exec(context.Background(),
		`UPDATE tasks SET share_token=$2, updated_at=$3 WHERE id=$1`,
		id, token, updatedAt)
	return err
}

// SetTaskManifestDownload writes only the local-manifest download columns.
func (p *PG) SetTaskManifestDownload(id string, status model.ManifestDownloadStatus, objectKey, tempPath, errText string, updatedAt *time.Time) error {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE tasks
		SET manifest_download_status=$2, manifest_object_key=$3,
		    manifest_upload_temp_path=$4, manifest_download_error=$5,
		    manifest_download_updated_at=$6
		WHERE id=$1`,
		id, string(status), objectKey, tempPath, errText, updatedAt)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrTaskNotFound
	}
	return err
}

// SetTaskManifestDownloadIfCurrent writes the download columns only while the
// task is still the uploading attempt that started at or before updatedBefore.
// A clear (status none), a newer upload or a delete makes RowsAffected 0.
func (p *PG) SetTaskManifestDownloadIfCurrent(id string, status model.ManifestDownloadStatus, objectKey, tempPath, errText string, updatedBefore, updatedAt time.Time) (bool, error) {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE tasks
		SET manifest_download_status=$2, manifest_object_key=$3,
		    manifest_upload_temp_path=$4, manifest_download_error=$5,
		    manifest_download_updated_at=$6
		WHERE id=$1 AND manifest_download_status='uploading'
		  AND (manifest_download_updated_at IS NULL OR manifest_download_updated_at <= $7)`,
		id, string(status), objectKey, tempPath, errText, updatedAt, updatedBefore)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// FailUploadingManifestDownloads marks every in-flight archive upload failed.
func (p *PG) FailUploadingManifestDownloads(reason string, updatedAt time.Time) (int, error) {
	// Only the manifest download columns change; the task's updated_at is
	// deliberately left alone. The temp path is cleared because it points at
	// the previous primary's disk, which this Pod cannot read: a failed
	// archive upload is retried by uploading the manifest again.
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE tasks
		SET manifest_download_status='failed', manifest_download_error=$1,
		    manifest_upload_temp_path='', manifest_download_updated_at=$2
		WHERE manifest_download_status='uploading'`, reason, updatedAt)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

// SetTaskDispatchSettings writes only the PATCH-owned dispatch settings. A nil
// field keeps the stored value (COALESCE), so updating one setting never
// rewrites status, counters or manifest columns from a stale task snapshot.
func (p *PG) SetTaskDispatchSettings(id string, maxShardsPerWorker, transfers *int, updatedAt time.Time) error {
	_, err := p.pool.Exec(context.Background(), `
		UPDATE tasks SET
		  max_shards_per_worker=COALESCE($2, max_shards_per_worker),
		  transfers=COALESCE($3, transfers),
		  updated_at=$4
		WHERE id=$1`,
		id, maxShardsPerWorker, transfers, updatedAt)
	return err
}

// UpdateTaskStatus writes only status/last_error/updated_at, so a concurrent
// full UpdateTask (e.g. a manifest import filling in line/shard counts) is not
// clobbered by a scheduler status promotion. See the Store interface.
// manifest_state follows only terminal canceled/failed statuses: canceling and
// deleting are transient and must not overwrite a committed/listing manifest.
func (p *PG) UpdateTaskStatus(id string, status model.TaskStatus, lastError string, updatedAt time.Time) error {
	_, err := p.pool.Exec(context.Background(),
		`UPDATE tasks SET status=$2, last_error=$3,
		 manifest_state=CASE
			WHEN manifest_mode AND $2='canceled' THEN 'canceled'
			WHEN manifest_mode AND $2='failed' THEN 'failed'
			ELSE manifest_state END,
		 updated_at=$4 WHERE id=$1`,
		id, string(status), lastError, updatedAt)
	return err
}

// FinalizeTaskResult writes only the run-result columns, leaving manifest and
// other columns untouched. See the Store interface for why finalize must not
// use a full UpdateTask.
func (p *PG) FinalizeTaskResult(id string, status model.TaskStatus, lastError string, bytesDone, filesDone int64, avgSpeed float64, updatedAt time.Time) error {
	_, err := p.pool.Exec(context.Background(), `
		UPDATE tasks SET status=$2, last_error=$3, bytes_done=$4, files_done=$5, avg_speed=$6,
			progress_pct = CASE WHEN $2 = 'completed' THEN 100 ELSE progress_pct END,
			updated_at=$7
		WHERE id=$1`,
		id, string(status), lastError, bytesDone, filesDone, avgSpeed, updatedAt)
	return err
}

// SetTaskManifestInfo writes only manifest_lines/manifest_shards/updated_at.
func (p *PG) SetTaskManifestInfo(id string, lines, shards int, updatedAt time.Time) error {
	_, err := p.pool.Exec(context.Background(),
		`UPDATE tasks SET manifest_lines=$2, manifest_shards=$3, updated_at=$4 WHERE id=$1`,
		id, lines, shards, updatedAt)
	return err
}

// SetTaskManifestProgress writes streaming producer progress only for a live
// import. Both writers satisfy that predicate: handleUploadPathsFile parks the
// task in importing before it starts streaming, and manifest shard events only
// arrive while the task is importing or running. A terminal task must never be
// resurrected to "listing" by a late event.
func (p *PG) SetTaskManifestProgress(id string, lines, produced int, state model.ManifestState, updatedAt time.Time) error {
	_, err := p.pool.Exec(context.Background(), `
		UPDATE tasks SET manifest_lines=$2, manifest_produced_shards=$3, manifest_state=$4, updated_at=$5
		WHERE id=$1 AND status IN ('importing','running')`, id, lines, produced, string(state), updatedAt)
	return err
}

func (p *PG) CommitTaskManifest(id, expectedVersion string, lines, shards int, marker string, updatedAt time.Time) (bool, error) {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE tasks SET manifest_lines=$3, manifest_produced_shards=$4, manifest_shards=$4,
			manifest_commit_marker=$5, manifest_state='committed', updated_at=$6
		WHERE id=$1 AND manifest_version=$2 AND status IN ('importing','running')`,
		id, expectedVersion, lines, shards, marker, updatedAt)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// ClaimOrphanedManifestRestart atomically fences an orphan restart against a
// commit or a newer import: both would have changed the row after the sweep's
// snapshot. Advancing manifest_version here also makes the superseded
// producer's CommitTaskManifest fail its expectedVersion check.
func (p *PG) ClaimOrphanedManifestRestart(id, expectedVersion, newVersion string, updatedAt time.Time) (bool, error) {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE tasks SET manifest_version=$3, updated_at=$4
		WHERE id=$1 AND manifest_version=$2
		  AND manifest_mode
		  AND status IN ('importing','running')
		  AND manifest_state='listing' AND manifest_shards=0`,
		id, expectedVersion, newVersion, updatedAt)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// PromoteImportingToRunning flips importing→running only when the task is
// still importing, so cancellation or deletion cannot be overwritten by a
// concurrently completing manifest import.
func (p *PG) PromoteImportingToRunning(id string, lastRunAt, updatedAt time.Time) (bool, error) {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE tasks SET status='running', last_run_at=$2, updated_at=$3
		WHERE id=$1 AND status='importing'`,
		id, lastRunAt, updatedAt)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// ClaimPendingTask flips pending→running only when the task is still
// pending, so two dispatcher passes cannot both start the same task.
func (p *PG) ClaimPendingTask(id string, updatedAt time.Time) (bool, error) {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE tasks SET status='running', last_error='', updated_at=$2
		WHERE id=$1 AND status='pending'`,
		id, updatedAt)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// FailImportingTask flips importing→failed only when the task is still
// importing, so a promotion, cancellation or deletion that happened after the
// caller observed the import cannot be overwritten by a stale failure.
func (p *PG) FailImportingTask(id, lastError string, updatedAt time.Time) (bool, error) {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE tasks SET status='failed', last_error=$2,
			manifest_state=CASE WHEN manifest_mode THEN 'failed' ELSE manifest_state END,
			updated_at=$3
		WHERE id=$1 AND status='importing'`,
		id, lastError, updatedAt)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// FailOrphanedManifest fails a promoted manifest listing whose in-process
// producer was lost (a Server restart or primary handover). The first
// streamed shard promotes the task to running before the manifest commits, so
// FailImportingTask deliberately ignores it; only the orphaned shape (still
// listing, no shards committed) is matched here. A task that left importing
// for a real run, a cancel or a delete is still newer than this failure and
// wins.
func (p *PG) FailOrphanedManifest(id string, expectedEpoch *int64, lastError string, updatedAt time.Time) (bool, error) {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE tasks SET status='failed', last_error=$2, manifest_state='failed', updated_at=$3
		WHERE id=$1 AND status IN ('importing','running')
		  AND manifest_mode AND manifest_state='listing' AND manifest_shards=0
		  AND ($4::bigint IS NULL OR progress_epoch = $4)`,
		id, lastError, updatedAt, expectedEpoch)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// BeginTaskProgressEpoch starts a new execution run and clears its
// user-visible progress. The epoch fences delayed broadcasters from an older
// run, so a late max update cannot contaminate the new run.
func (p *PG) BeginTaskProgressEpoch(id string, updatedAt time.Time) (int64, error) {
	var epoch int64
	err := p.pool.QueryRow(context.Background(), `
		UPDATE tasks
		SET progress_epoch = progress_epoch + 1, progress_pct = 0, updated_at = $2
		WHERE id = $1
		RETURNING progress_epoch`, id, updatedAt).Scan(&epoch)
	if err != nil {
		return 0, err
	}
	return epoch, nil
}

// StartTaskRun opens a new execution run atomically: one UPDATE advances the
// progress epoch, resets the counters the previous run left behind, records
// last_run_at and moves the task to running.
//
// Splitting this into "bump epoch" then "write the whole task" left a window
// where the epoch belonged to the new run while status, last_run_at and the
// counters still belonged to the old one, and a reader in that window saw a
// running task with the previous run's totals. It also cost one extra
// round trip per scan.
//
// Only status, last_error and updated_at are written here. Everything else
// (paths, filters, priority, schedule, pinned workers) is owned by the caller
// and must not be clobbered by a scan start.
func (p *PG) StartTaskRun(id string, updatedAt time.Time) (int64, error) {
	var epoch int64
	err := p.pool.QueryRow(context.Background(), `
		UPDATE tasks
		SET progress_epoch = progress_epoch + 1,
		    progress_pct = 0,
		    bytes_done = 0,
		    files_done = 0,
		    avg_speed = 0,
		    last_run_at = $2,
		    status = 'running',
		    last_error = '',
		    updated_at = $2
		WHERE id = $1
		RETURNING progress_epoch`, id, updatedAt).Scan(&epoch)
	if err != nil {
		return 0, err
	}
	return epoch, nil
}

// UpdateTaskProgressMax advances canonical progress only for the current
// execution epoch. RETURNING gives callers the effective value when a
// concurrent writer has already advanced it further.
func (p *PG) UpdateTaskProgressMax(id string, epoch int64, candidate int) (int, error) {
	if candidate < 0 {
		candidate = 0
	}
	if candidate > 100 {
		candidate = 100
	}
	var effective int
	err := p.pool.QueryRow(context.Background(), `
		UPDATE tasks
		SET progress_pct = GREATEST(progress_pct, $3)
		WHERE id = $1 AND progress_epoch = $2
		RETURNING progress_pct`, id, epoch, candidate).Scan(&effective)
	if err != nil {
		return 0, err
	}
	return effective, nil
}

func (p *PG) ListPendingTasks() []*model.Task {
	rows, err := p.pool.Query(context.Background(), `
		SELECT id, owner, owner_display_name, name, task_type, source_fs, destination_fs, bw_limit, transfers, checkers,
		       filter_type, filter_paths, dirs_per_shard, files_per_shard, capacity_sharding, status, bytes_done, files_done, avg_speed,
		       schedule, min_age_days, min_age_date, next_run_at, last_run_at, scheduled_start_at, conflict_policy,
		       priority, max_shards_per_worker, pinned_workers, links, last_error,
		       manifest_mode, list_first_copy, list_first_type, diff_precheck, manifest_storage_fs, manifest_version, manifest_state, manifest_produced_shards, manifest_commit_marker, manifest_producer_worker_id, manifest_source, manifest_file_name, manifest_lines, manifest_shards, diff_precheck_task_id, diff_precheck_missing_path, diff_precheck_missing_lines,
		       shards_total, shards_done, shards_running, shards_failed, shard_bytes_done, shard_files_done, total_files,
		       progress_pct, progress_epoch,
		       created_at, updated_at, share_token, multi_thread_streams, dry_run, is_public, feishu_notify, owner_email, owner_username,
		       manifest_download_status, manifest_object_key, manifest_upload_temp_path, manifest_download_error, manifest_download_updated_at
		FROM tasks WHERE status='pending' ORDER BY priority DESC, created_at ASC`)
	if err != nil {
		p.log().Error("store: listing pending tasks failed", logging.Err(err))
		return []*model.Task{}
	}
	defer rows.Close()
	return collectTasks(p.log(), rows)
}

// ListScheduledTasks returns only tasks with a cron expression, using the
// summary column set so the per-minute cron scan never loads filter_paths.
// Unscheduleable rows (manifest-driven tasks) are filtered in the caller so
// the reason stays in one place.
func (p *PG) ListScheduledTasks() []*model.Task {
	rows, err := p.pool.Query(context.Background(), `
		SELECT `+taskSummaryColumns+`
		FROM tasks WHERE schedule <> '' ORDER BY created_at ASC`)
	if err != nil {
		p.log().Error("store: listing scheduled tasks failed", logging.Err(err))
		return []*model.Task{}
	}
	defer rows.Close()
	return collectTaskSummaries(p.log(), rows)
}

func (p *PG) DeleteTask(id string) error {
	_, err := p.pool.Exec(context.Background(), `DELETE FROM tasks WHERE id=$1`, id)
	return err
}

// AdjustTaskShardCounters atomically shifts the task's denormalized shard
// counters by the given deltas, each clamped at 0 via GREATEST. This is the
// only incremental writer of these columns; see the Store interface.
func (p *PG) AdjustTaskShardCounters(taskID string, dTotal, dDone, dRunning, dFailed int, dBytes, dFiles int64) error {
	_, err := p.pool.Exec(context.Background(), `
		UPDATE tasks SET
		  shards_total     = GREATEST(shards_total     + $2, 0),
		  shards_done      = GREATEST(shards_done      + $3, 0),
		  shards_running   = GREATEST(shards_running   + $4, 0),
		  shards_failed    = GREATEST(shards_failed    + $5, 0),
		  shard_bytes_done = GREATEST(shard_bytes_done + $6, 0),
		  shard_files_done = GREATEST(shard_files_done + $7, 0)
		WHERE id=$1`,
		taskID, dTotal, dDone, dRunning, dFailed, dBytes, dFiles)
	return err
}

// ReconcileTaskShardCounters recomputes the task's shard counters from the
// authoritative shards table in a single aggregate and force-writes them,
// correcting any drift from lost transition events.
func (p *PG) ReconcileTaskShardCounters(taskID string) error {
	_, err := p.pool.Exec(context.Background(), reconcileTaskShardCountersSQL, taskID)
	return err
}

const reconcileTaskShardCountersSQL = `
		UPDATE tasks t SET
		  shards_total     = agg.total,
		  shards_done      = agg.done,
		  shards_running   = agg.running,
		  shards_failed    = agg.failed,
		  shard_bytes_done = agg.bytes_done,
		  shard_files_done = agg.files_done,
		  -- A settled file_list manifest knows its exact denominator from the
		  -- split itself, so prefer manifest_lines over the shard sum. Shards
		  -- created before the per-shard prefill carry rclone's rolling
		  -- totalTransfers, which can undershoot the real line count and leave
		  -- the task reporting more files done than total. dir_list manifests
		  -- count directories in manifest_lines and keep the sampled sum, as do
		  -- manifests that have not committed yet. Insight tasks keep their own
		  -- scan semantics (mirrors model.Task.ManifestFileTotal).
		  total_files = CASE
		    WHEN t.manifest_mode AND t.filter_type='file_list'
		     AND t.task_type <> 'insight'
		     AND t.manifest_state='committed' AND t.manifest_lines > 0
		    THEN t.manifest_lines
		    ELSE agg.total_files
		  END
		FROM (
		  SELECT
		    count(*) AS total,
		    count(*) FILTER (WHERE status='succeeded') AS done,
		    count(*) FILTER (WHERE status IN ('dispatched','running')) AS running,
		    count(*) FILTER (WHERE status='failed') AS failed,
		    -- All three aggregates include pending shards: a requeued shard
		    -- parks in pending with its counters zeroed while total_files
		    -- keeps the previously observed denominator, so including it
		    -- keeps the task-level total flat while it waits for a worker;
		    -- a never-started pending shard contributes zero.
		    COALESCE(sum(bytes_done_prev + bytes_done), 0) AS bytes_done,
		    COALESCE(sum(files_done_prev + files_done), 0) AS files_done,
		    -- The file total must use the same scope as the done count:
		    -- requeued shards keep their previously observed denominator in
		    -- total_files while their counters are zeroed, so summing
		    -- total_files alone would drop those denominators from the task
		    -- total. The *_prev terms honor rows written before prev was
		    -- deprecated (always 0 going forward).
		    COALESCE(sum(files_done_prev + total_files), 0) AS total_files
		  FROM shards WHERE task_id=$1
		) agg
		WHERE t.id=$1`

// Both retry shapes (one shard and every failed shard) restart the task the
// same way, so the restart update lives here instead of being copied into the
// two transactions. Keep it aligned with StartTaskRun: a new progress epoch
// fences late broadcasts, progress_pct resets so the monotonic GREATEST
// update cannot pin the old peak, and last_run_at records the retry.
//
// The caller must have rejected a reverted manifest while holding the task's
// row lock; this statement does not re-check manifest_state.
const restartTaskRunOnRetrySQL = `
		UPDATE tasks SET status='running',last_error='',bytes_done=0,files_done=0,avg_speed=0,
		  progress_epoch=progress_epoch+1,progress_pct=0,last_run_at=$2,updated_at=$2
		WHERE id=$1`

// resetShardsOnRetrySQL is shared by RetryTaskShards and
// RetryTaskFailedShards; the callers choose which ids to pass.
//
// It does not reset shard.retries. That column counts automatic resubmissions,
// so a shard that already spent its maxRetries budget and is retried manually
// is marked failed immediately if it fails again, instead of starting another
// automatic retry round.
const resetShardsOnRetrySQL = `
		UPDATE shards SET status='pending',next_retry_at=NULL,bytes_done_prev=0,files_done_prev=0,bytes_done=0,files_done=0,avg_speed=0,
		  last_error='',last_error_detail=NULL,finished_at=NULL,updated_at=$3
		WHERE task_id=$1 AND id=ANY($2)`

// BackfillOwnerDisplayName sets owner_display_name for all tasks owned by
// the given owner that currently have an empty display name. Returns the
// number of rows updated.
func (p *PG) BackfillOwnerDisplayName(owner, displayName string) (int, error) {
	return p.BackfillOwnerDisplayNames(map[string]string{owner: displayName})
}

// BackfillOwnerDisplayNames batch-updates owner_display_name for multiple
// owners in a single transaction. The map keys are owner values (IAM
// ownership IDs or legacy usernames) and the values are the display names.
func (p *PG) BackfillOwnerDisplayNames(ownerToName map[string]string) (int, error) {
	owners := make([]string, 0, len(ownerToName))
	for owner, name := range ownerToName {
		if owner == "" || name == "" {
			continue
		}
		owners = append(owners, owner)
	}
	if len(owners) == 0 {
		return 0, nil
	}
	sort.Strings(owners)
	names := make([]string, len(owners))
	for index, owner := range owners {
		names[index] = ownerToName[owner]
	}
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE tasks SET owner_display_name=updates.display_name
		FROM unnest($1::text[], $2::text[]) AS updates(owner,display_name)
		WHERE tasks.owner=updates.owner AND tasks.owner_display_name=''
		  AND tasks.id=ANY(ARRAY(
		    SELECT candidate.id FROM tasks candidate
		    WHERE candidate.owner=ANY($1::text[]) AND candidate.owner_display_name=''
		    ORDER BY candidate.id FOR NO KEY UPDATE OF candidate
		  ))`, owners, names)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

func scanTask(row pgx.Row) (*model.Task, error) {
	return scanTaskFields(row.Scan)
}

func scanTaskFields(scan func(dest ...any) error) (*model.Task, error) {
	return scanTaskFieldsWithCount(scan, false)
}

func scanTaskFieldsWithCount(scan func(dest ...any) error, hasFilterPathsCount bool) (*model.Task, error) {
	t := &model.Task{}
	var taskType, filterType, listFirstType, manifestState, filterPathsStr, status, conflictPolicy, pinnedWorkersStr string
	var minAgeDate, nextRunAt, lastRunAt, scheduledStartAt *time.Time
	var manifestDownloadUpdatedAt *time.Time
	dest := []any{&t.ID, &t.Owner, &t.OwnerDisplayName, &t.Name, &taskType, &t.SourceFS, &t.DestinationFS,
		&t.BWLimit, &t.Transfers, &t.Checkers,
		&filterType, &filterPathsStr, &t.DirsPerShard, &t.FilesPerShard, &t.CapacitySharding,
		&status, &t.BytesDone, &t.FilesDone, &t.AvgSpeed,
		&t.Schedule, &t.MinAgeDays, &minAgeDate, &nextRunAt, &lastRunAt, &scheduledStartAt, &conflictPolicy,
		&t.Priority, &t.MaxShardsPerWorker, &pinnedWorkersStr, &t.Links, &t.LastError,
		&t.ManifestMode, &t.ListFirstCopy, &listFirstType, &t.DiffPrecheck, &t.ManifestStorageFS, &t.ManifestVersion, &manifestState, &t.ManifestProducedShards, &t.ManifestCommitMarker, &t.ManifestProducerWorkerID, &t.ManifestSource, &t.ManifestFileName, &t.ManifestLines, &t.ManifestShards, &t.DiffPrecheckTaskID, &t.DiffPrecheckMissingPath, &t.DiffPrecheckMissingLines,
		&t.ShardsTotal, &t.ShardsDone, &t.ShardsRunning, &t.ShardsFailed, &t.ShardBytesDone, &t.ShardFilesDone, &t.TotalFiles,
		&t.ProgressPct, &t.ProgressEpoch,
		&t.CreatedAt, &t.UpdatedAt, &t.ShareToken, &t.MultiThreadStreams, &t.DryRun, &t.IsPublic, &t.FeishuNotify, &t.OwnerEmail, &t.OwnerUsername}
	dest = append(dest,
		&t.ManifestDownloadStatus, &t.ManifestObjectKey, &t.ManifestUploadTempPath,
		&t.ManifestDownloadError, &manifestDownloadUpdatedAt)
	if hasFilterPathsCount {
		dest = append(dest, &t.FilterPathsCount)
	}
	err := scan(dest...)
	if err != nil {
		return nil, err
	}
	t.MinAgeDate = minAgeDate
	t.NextRunAt = nextRunAt
	t.LastRunAt = lastRunAt
	t.ScheduledStartAt = scheduledStartAt
	if manifestDownloadUpdatedAt != nil {
		t.ManifestDownloadUpdatedAt = *manifestDownloadUpdatedAt
	}
	t.TaskType = model.TaskType(taskType)
	t.FilterType = model.FilterType(filterType)
	t.ListFirstType = model.FilterType(listFirstType)
	t.ManifestState = model.ManifestState(manifestState)
	_ = json.Unmarshal([]byte(filterPathsStr), &t.FilterPaths)
	_ = json.Unmarshal([]byte(pinnedWorkersStr), &t.PinnedWorkers)
	t.Status = model.TaskStatus(status)
	t.ConflictPolicy = model.ConflictPolicy(conflictPolicy)
	return t, nil
}

func collectTaskSummaries(lg *zap.Logger, rows pgx.Rows) []*model.Task {
	out := make([]*model.Task, 0)
	for rows.Next() {
		t, err := scanTaskFieldsWithCount(rows.Scan, true)
		if err != nil {
			lg.Error("store: skipping unreadable task summary row", logging.Err(err))
			continue
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		lg.Error("store: iterating task summaries failed", logging.Err(err))
	}
	return out
}

func collectTasks(lg *zap.Logger, rows pgx.Rows) []*model.Task {
	out := make([]*model.Task, 0)
	for rows.Next() {
		t, err := scanTaskFields(rows.Scan)
		if err != nil {
			lg.Error("store: skipping unreadable task row", logging.Err(err))
			continue
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		lg.Error("store: iterating tasks failed", logging.Err(err))
	}
	return out
}

// conflictPolicyOr returns the stored string for a ConflictPolicy, defaulting
// empty (legacy rows) to overwrite.
func conflictPolicyOr(cp model.ConflictPolicy) string {
	if cp == "" {
		return string(model.ConflictOverwrite)
	}
	return string(cp)
}

// ListTaskRuns reads one page of a task's execution history from
// observation_executions, newest first, plus the total for pagination.
//
// The observation tables are the only durable per-run record: tasks keeps just
// the current run's counters and every run deletes and rebuilds its shards, so
// reading them here is what makes "previous executions" possible at all.
// observation_executions is never pruned (only its checkpoints are), so the
// history reaches back to the task's first run.
func (p *PG) ListTaskRuns(ctx context.Context, taskID string, offset, limit int) ([]*model.TaskRun, int, error) {
	if limit <= 0 || limit > 100 {
		limit = 10
	}
	if offset < 0 {
		offset = 0
	}
	// One statement instead of a separate COUNT plus a page read: the window
	// function reports the task's total while the LIMIT keeps the returned rows
	// to a page, halving the round trips and the scans on the hot detail path.
	// COUNT(*) OVER () is evaluated before LIMIT, so it counts the full history.
	rows, err := p.pool.Query(ctx, `
		SELECT COALESCE(result,''), started_at, ended_at, phase,
		       COUNT(*) OVER () AS total
		FROM observation_executions
		WHERE task_id=$1
		ORDER BY started_at DESC NULLS LAST, execution_id DESC
		LIMIT $2 OFFSET $3`, taskID, limit, offset)
	if err != nil {
		return nil, 0, fmt.Errorf("list task runs: %w", err)
	}
	defer rows.Close()
	total := 0
	runs := make([]*model.TaskRun, 0, limit)
	for rows.Next() {
		run := &model.TaskRun{}
		var startedAt *time.Time
		if err := rows.Scan(&run.Status, &startedAt, &run.FinishedAt, &run.Phase, &total); err != nil {
			return nil, 0, fmt.Errorf("scan task run: %w", err)
		}
		// started_at stays NULL for a run adopted while already in flight, so it
		// is kept as a pointer rather than collapsed to the zero time. Duration is
		// only meaningful when both endpoints are known; computing it against a
		// missing start would report roughly two thousand years.
		run.StartedAt = startedAt
		if startedAt != nil && run.FinishedAt != nil {
			elapsed := run.FinishedAt.Sub(*startedAt).Milliseconds()
			run.DurationMS = &elapsed
		}
		if run.Status == "" {
			// An execution row still open has no result yet.
			run.Status = "running"
		}
		runs = append(runs, run)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("iterate task runs: %w", err)
	}
	// Number the runs by their position in the whole history, not the page, so
	// page 2 continues at 11 instead of restarting at 1. 1 is the newest run.
	for i, run := range runs {
		run.RunNumber = offset + i + 1
	}
	return runs, total, nil
}
