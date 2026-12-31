package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/model"
)

// Rendered forms of the model status sets. Queries inline these instead of
// binding a text[]: the partial active indexes list the same statuses in their
// predicate, and PG can only match that predicate when the list is part of the
// query text (a bound array falls back under generic plans). Package-level so
// the progress-write hot path does not rebuild them per call.
var (
	activeShardStatusIn = model.ShardStatusSQLList(model.ActiveShardStatuses())
	liveShardStatusIn   = model.ShardStatusSQLList(model.LiveShardStatuses())
)

// escapeLike escapes the LIKE/ILIKE wildcards so a user-typed search string is
// matched literally: '\' first (it's the escape char), then '%' and '_'.
func escapeLike(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, "%", `\%`)
	s = strings.ReplaceAll(s, "_", `\_`)
	return s
}

func (p *PG) CreateShard(s *model.Shard) error {
	pathsJSON, _ := json.Marshal(s.Paths)
	dirsJSON, _ := json.Marshal(s.Dirs)
	_, err := p.pool.Exec(context.Background(), `
		INSERT INTO shards
		  (id, task_id, path_prefix, status, worker_id, job_id, retries, last_error, updated_at, bytes_done, files_done, total_files, total_bytes, avg_speed, paths, dirs, bytes_done_prev, files_done_prev, manifest_path, created_at, finished_at, attempt_id, assignment_version, scheduler_epoch, agent_epoch, last_error_detail, known_files, next_retry_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,NULLIF($22,''),$23,$24,$25,$26,$27,$28)`,
		s.ID, s.TaskID, s.PathPrefix, string(s.Status),
		s.WorkerID, s.JobID, s.Retries, s.LastError, s.UpdatedAt,
		s.BytesDone, s.FilesDone, s.TotalFiles, s.TotalBytes, s.AvgSpeed, string(pathsJSON), string(dirsJSON),
		s.BytesDonePrev, s.FilesDonePrev, s.ManifestPath, s.CreatedAt, s.FinishedAt,
		s.AttemptID, s.AssignmentVersion, s.SchedulerEpoch, s.AgentEpoch, nullableErrorDetail(s.ErrorDetail), s.KnownFiles, s.NextRetryAt,
	)
	return err
}

// CreateManifestShard persists the shard including its total_files prefill, so
// a file_list manifest shard starts with the manifest line count as its exact
// denominator. The INSERT is conditional on the task still being at the same
// manifest version and live, so a cancelled/retried import cannot create a
// shard for an obsolete version.
func (p *PG) CreateManifestShard(s *model.Shard, manifestVersion string) (bool, error) {
	pathsJSON, _ := json.Marshal(s.Paths)
	dirsJSON, _ := json.Marshal(s.Dirs)
	tag, err := p.pool.Exec(context.Background(), `
		INSERT INTO shards
		  (id, task_id, path_prefix, status, worker_id, job_id, retries, last_error, updated_at, bytes_done, files_done, avg_speed, paths, dirs, bytes_done_prev, files_done_prev, manifest_path, created_at, finished_at, attempt_id, assignment_version, scheduler_epoch, agent_epoch, last_error_detail, total_files)
		SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,NULLIF($20,''),$21,$22,$23,$24,$25
		WHERE EXISTS (
			SELECT 1 FROM tasks WHERE id=$2 AND manifest_version=$26 AND status IN ('importing','running')
		)
		ON CONFLICT (id) DO NOTHING`,
		s.ID, s.TaskID, s.PathPrefix, string(s.Status), s.WorkerID, s.JobID, s.Retries, s.LastError, s.UpdatedAt,
		s.BytesDone, s.FilesDone, s.AvgSpeed, string(pathsJSON), string(dirsJSON), s.BytesDonePrev, s.FilesDonePrev, s.ManifestPath, s.CreatedAt, s.FinishedAt,
		s.AttemptID, s.AssignmentVersion, s.SchedulerEpoch, s.AgentEpoch, nullableErrorDetail(s.ErrorDetail), s.TotalFiles, manifestVersion)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func (p *PG) GetShard(id string) (*model.Shard, bool) {
	return p.GetShardContext(context.Background(), id)
}

func (storage *PG) GetShardContext(ctx context.Context, id string) (*model.Shard, bool) {
	s, ok, _ := storage.LoadShardContext(ctx, id)
	return s, ok
}

// LoadShardContext reads a full shard row. found is false only when the row
// does not exist; a failed read is returned as an error so callers that must
// stop (or otherwise act on) the shard cannot mistake it for a vanished row.
func (storage *PG) LoadShardContext(ctx context.Context, id string) (*model.Shard, bool, error) {
	row := storage.pool.QueryRow(ctx, `
		SELECT id, task_id, path_prefix, status, worker_id, job_id, retries, last_error, updated_at, bytes_done, files_done, total_files, total_bytes, avg_speed, paths, dirs, bytes_done_prev, files_done_prev, manifest_path, created_at, finished_at, COALESCE(attempt_id, ''), assignment_version, scheduler_epoch, agent_epoch, COALESCE(last_error_detail, 'null'::jsonb), known_files, next_retry_at, `+rcdAssignmentStage+`
		FROM shards WHERE id=$1`, id)
	s, err := scanShard(row, true)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("load shard %s: %w", id, err)
	}
	return s, true, nil
}

func (p *PG) LoadShard(id string) (*model.Shard, bool, error) {
	return p.LoadShardContext(context.Background(), id)
}

func (p *PG) ListShardsByTask(taskID string) []*model.Shard {
	shards, _, _ := p.ListShardsByTaskPage(taskID, 0, 0, nil, "", "")
	return shards
}

func (p *PG) LiveShardSpeed(taskID string) float64 {
	var speed float64
	_ = p.pool.QueryRow(context.Background(), `
		SELECT COALESCE(SUM(avg_speed), 0)
		FROM shards
		WHERE task_id=$1 AND status IN (`+activeShardStatusIn+`)`, taskID).Scan(&speed)
	return speed
}

func (p *PG) LatestShardError(taskID string) *model.Shard {
	var shard model.Shard
	var detail []byte
	err := p.pool.QueryRow(context.Background(), `
		SELECT id, worker_id, COALESCE(attempt_id, ''), last_error, updated_at,
		       COALESCE(last_error_detail, 'null'::jsonb)
		FROM shards
		WHERE task_id=$1 AND (last_error <> '' OR (last_error_detail IS NOT NULL AND last_error_detail <> 'null'::jsonb AND last_error_detail <> '{}'::jsonb))
	ORDER BY updated_at DESC, id DESC
	LIMIT 1`, taskID).Scan(&shard.ID, &shard.WorkerID, &shard.AttemptID, &shard.LastError, &shard.UpdatedAt, &detail)
	if err != nil {
		return nil
	}
	_ = json.Unmarshal(detail, &shard.ErrorDetail)
	return &shard
}

func (p *PG) ListShardsByTaskPage(taskID string, offset, limit int, statuses []string, pathQuery, worker string) ([]*model.Shard, int, error) {
	return p.listShardsByTaskPage(taskID, offset, limit, statuses, pathQuery, worker, false)
}

func (p *PG) ListShardSummariesByTaskPage(taskID string, offset, limit int, statuses []string, pathQuery, worker string) ([]*model.Shard, int, error) {
	return p.listShardsByTaskPage(taskID, offset, limit, statuses, pathQuery, worker, true)
}

// Used by both shard reads and the locked operator disposition.
const rcdResolutionStage = `CASE
 WHEN shards.status='unknown' AND a.rcd_outcome IS NULL
      AND a.status IN ('assigned','starting','running','cancel_requested','stopping','unknown') THEN 'verify_lost_result'
 ELSE 'held' END`

const rcdAssignmentStage = `COALESCE((SELECT ` + rcdResolutionStage + `
 FROM independent_rcd_assignments h JOIN shard_attempts a ON a.attempt_id=h.attempt_id
 WHERE h.shard_id=shards.id AND h.attempt_id=shards.attempt_id), '')`

func (p *PG) listShardsByTaskPage(taskID string, offset, limit int, statuses []string, pathQuery, worker string, summaries bool) ([]*model.Shard, int, error) {
	var total int
	countQ := `SELECT COUNT(*) FROM shards WHERE task_id=$1`
	listQ := `
		SELECT id, task_id, path_prefix, status, worker_id, job_id, retries, last_error, updated_at, bytes_done, files_done, total_files, total_bytes, avg_speed, paths, dirs, bytes_done_prev, files_done_prev, manifest_path, created_at, finished_at, COALESCE(attempt_id, ''), assignment_version, scheduler_epoch, agent_epoch, COALESCE(last_error_detail, 'null'::jsonb), known_files, next_retry_at
		FROM shards WHERE task_id=$1`
	args := []any{taskID}
	if summaries {
		listQ = strings.Replace(listQ, ", paths, dirs,", ", '[]'::text, '[]'::text,", 1)
		listQ = strings.Replace(listQ, ", next_retry_at", ", next_retry_at, "+rcdAssignmentStage, 1)
	}
	if len(statuses) > 0 {
		placeholders := make([]string, 0, len(statuses))
		for _, status := range statuses {
			placeholders = append(placeholders, `$`+strconv.Itoa(len(args)+1))
			args = append(args, status)
		}
		condition := ` AND status IN (` + strings.Join(placeholders, `,`) + `)`
		countQ += condition
		listQ += condition
	}
	if pathQuery != "" {
		countQ += ` AND path_prefix ILIKE $` + strconv.Itoa(len(args)+1)
		listQ += ` AND path_prefix ILIKE $` + strconv.Itoa(len(args)+1)
		args = append(args, "%"+escapeLike(pathQuery)+"%")
	}
	if worker != "" {
		countQ += ` AND worker_id=$` + strconv.Itoa(len(args)+1)
		listQ += ` AND worker_id=$` + strconv.Itoa(len(args)+1)
		args = append(args, worker)
	}
	listQ += ` ORDER BY id ASC`

	if err := p.pool.QueryRow(context.Background(), countQ, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count task %s shards: %w", taskID, err)
	}
	if offset < 0 {
		offset = 0
	}
	if offset >= total {
		return []*model.Shard{}, total, nil
	}

	var rows pgx.Rows
	var err error
	if limit > 0 {
		rows, err = p.pool.Query(context.Background(), listQ+` LIMIT $`+strconv.Itoa(len(args)+1)+` OFFSET $`+strconv.Itoa(len(args)+2), append(args, limit, offset)...)
	} else if offset > 0 {
		rows, err = p.pool.Query(context.Background(), listQ+` OFFSET $`+strconv.Itoa(len(args)+1), append(args, offset)...)
	} else {
		rows, err = p.pool.Query(context.Background(), listQ, args...)
	}
	if err != nil {
		return nil, total, fmt.Errorf("list task %s shards: %w", taskID, err)
	}
	defer rows.Close()
	shards, err := collectShards(rows, summaries)
	if err != nil {
		return nil, total, fmt.Errorf("scan task %s shards: %w", taskID, err)
	}
	return shards, total, nil
}

// ListShardWorkersByTask returns distinct worker ids assigned to a task.
func (p *PG) ListShardWorkersByTask(taskID string) []string {
	rows, err := p.pool.Query(context.Background(), `
		SELECT DISTINCT worker_id FROM shards
		WHERE task_id=$1 AND worker_id <> '' ORDER BY worker_id`, taskID)
	if err != nil {
		return []string{}
	}
	defer rows.Close()
	workers := make([]string, 0)
	for rows.Next() {
		var worker string
		if err := rows.Scan(&worker); err == nil {
			workers = append(workers, worker)
		}
	}
	return workers
}

func (p *PG) TaskHasLiveShards(taskID string) (bool, error) {
	var exists bool
	if err := p.pool.QueryRow(context.Background(), `
		SELECT EXISTS(
			SELECT 1 FROM shards
			WHERE task_id=$1 AND status IN (`+liveShardStatusIn+`)
		)`, taskID).Scan(&exists); err != nil {
		return false, fmt.Errorf("check task %s live shards: %w", taskID, err)
	}
	return exists, nil
}

// ShardFinalizeSnapshot aggregates the shard columns the finalize decision
// needs in one pass: terminal status, transferred totals, failure counts and
// the lowest-id informative failure. It never selects paths/dirs, so finalizing
// a multi-million-path manifest does not TOAST-decode every payload. The
// informative-failure subquery mirrors shardFailureReason's "first usable
// reason" choice, keyed by the lowest shard id.
func (p *PG) ShardFinalizeSnapshot(taskID string) (ShardFinalizeResult, error) {
	// Fast path: finalize is called on every terminal event and every sweep tick,
	// and the overwhelmingly common case is that the task still has work in
	// flight. One LIMIT-1 probe answers that without aggregating the whole shard
	// set; only a fully-settled task pays for the aggregate below.
	//
	// The probe lists the live statuses positively (model.LiveShardStatuses) so
	// shards_task_status_idx (task_id, status) can seek each one. A NOT IN list
	// can only filter the entries of the excluded statuses it walks, and a
	// fully-settled task — the only case that pays for the aggregate — has every
	// entry in that excluded set.
	var live bool
	if err := p.pool.QueryRow(context.Background(), `
		SELECT EXISTS(
			SELECT 1 FROM shards WHERE task_id=$1
			  AND status IN (`+liveShardStatusIn+`)
			LIMIT 1)`, taskID).Scan(&live); err != nil {
		return ShardFinalizeResult{}, fmt.Errorf("probe shard finalize state: %w", err)
	}
	if live {
		// A non-terminal shard exists; ShardCount is not consulted on this path.
		return ShardFinalizeResult{AllTerminal: false}, nil
	}
	result := ShardFinalizeResult{AllTerminal: true}
	var terminal, total int
	var anyCanceled, failed, interrupted int
	var bytesDone, filesDone int64
	var lastErr *string
	var userMsg, techMsg *string
	err := p.pool.QueryRow(context.Background(), `
		WITH s AS (
			SELECT id, status, bytes_done_prev+bytes_done AS bytes, files_done_prev+files_done AS files,
			  last_error, COALESCE(last_error_detail,'{}'::jsonb) AS detail
			FROM shards WHERE task_id=$1
		), agg AS (
			SELECT COUNT(*) AS total,
			  COUNT(*) FILTER (WHERE status IN ('succeeded','failed','canceled','interrupted')) AS terminal,
			  COUNT(*) FILTER (WHERE status='canceled') AS canceled,
			  COUNT(*) FILTER (WHERE status IN ('failed','interrupted')) AS failed,
			  COUNT(*) FILTER (WHERE status='interrupted') AS interrupted,
			  COALESCE(SUM(CASE WHEN status IN ('succeeded','failed','canceled','interrupted') THEN bytes END),0) AS bytes,
			  COALESCE(SUM(CASE WHEN status IN ('succeeded','failed','canceled','interrupted') THEN files END),0) AS files
			FROM s
		)
		SELECT agg.total, agg.terminal, agg.canceled, agg.failed, agg.interrupted, agg.bytes, agg.files,
		  f.last_error, f.detail->>'user_message', f.detail->>'technical_message'
		FROM agg LEFT JOIN LATERAL (
			SELECT last_error, detail FROM s
			WHERE status IN ('failed','interrupted')
			  AND (btrim(COALESCE(last_error,''), E' \t\r\n\v\f')<>''
			       OR btrim(COALESCE(detail->>'user_message',''), E' \t\r\n\v\f')<>''
			       OR btrim(COALESCE(detail->>'technical_message',''), E' \t\r\n\v\f')<>'')
			ORDER BY id LIMIT 1
		) f ON true`, taskID).
		Scan(&total, &terminal, &anyCanceled, &failed, &interrupted, &bytesDone, &filesDone, &lastErr, &userMsg, &techMsg)
	if err != nil {
		// Return the error, do not present an empty aggregate. An empty result
		// reads as "no shards, all terminal", which would let CleanupDeletingTasks
		// drop the shards of a task that still has live work and let
		// maybeFinalizeTask close a canceling task. Finalize is idempotent and its
		// callers retry on the next tick, so failing closed is correct.
		return ShardFinalizeResult{}, fmt.Errorf("read shard finalize snapshot: %w", err)
	}
	result.ShardCount = total
	result.AllTerminal = total == terminal
	result.AnyCanceled = anyCanceled > 0
	result.FailedShards = failed
	result.InterruptedShards = interrupted
	result.BytesDone = bytesDone
	result.FilesDone = filesDone
	if lastErr != nil || userMsg != nil || techMsg != nil {
		result.FirstFailureFound = true
		if lastErr != nil {
			result.FirstFailureLastErr = *lastErr
		}
		if userMsg != nil {
			result.FirstFailureUserMsg = *userMsg
		}
		if techMsg != nil {
			result.FirstFailureTechMsg = *techMsg
		}
	}
	return result, nil
}

// CancelPendingShardsOfStoppedTasks makes orphaned pending shards terminal
// when their task can no longer run them. ListPendingShards only selects tasks
// in "running", so a shard requeued around a stop would otherwise never be
// visited again. Unknown shards are excluded: the Agent-side job may still be
// running, and the queued stop command must reach it after reconnect.
//
// Rows are locked in id order before the update, the same order
// RetryTaskShards uses; a bare multi-row UPDATE locks in scan order.
func (p *PG) CancelPendingShardsOfStoppedTasks(updatedAt time.Time) ([]string, error) {
	rows, err := p.pool.Query(context.Background(), `
		WITH locked AS (
			SELECT s.id FROM shards s
			JOIN tasks t ON t.id=s.task_id
			WHERE s.status='pending'
			  AND (t.status IN ('canceling','canceled','deleting')
			       OR (t.status='failed' AND t.manifest_state=$2))
			ORDER BY s.id
			FOR UPDATE OF s
		), canceled AS (
			UPDATE shards
			SET status='canceled', last_error='', last_error_detail=NULL,
			    updated_at=$1, finished_at=$1, next_retry_at=NULL
			FROM locked
			WHERE shards.id=locked.id AND shards.status='pending'
			RETURNING shards.task_id
		)
		SELECT DISTINCT task_id FROM canceled ORDER BY task_id`,
		updatedAt, string(model.ManifestStateReverted))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var taskIDs []string
	for rows.Next() {
		var taskID string
		if err := rows.Scan(&taskID); err != nil {
			return nil, err
		}
		taskIDs = append(taskIDs, taskID)
	}
	return taskIDs, rows.Err()
}

// ShardDenominatorsExact answers the "may we expose the aggregated
// total_files?" question with one index-backed aggregate over the counter
// column only. Unlike ListShardsByTask it never selects — and therefore
// never TOAST-decodes — the shards' paths/dirs payloads, keeping every
// settled-manifest GET/List cheap even for multi-million-path manifests.
// Errors conservatively report "not exact" so the denominator stays hidden.
func (p *PG) ShardDenominatorsExact(taskID string) bool {
	var ok bool
	_ = p.pool.QueryRow(context.Background(), `
		SELECT COUNT(*) > 0 AND COUNT(*) FILTER (WHERE total_files <= 0) = 0
		FROM shards WHERE task_id=$1`, taskID).Scan(&ok)
	return ok
}

// ListActiveShardsByTask returns only shards currently assigned to an Agent.
//
// A read failure is returned as an error rather than as an empty list: the
// caller (the manifest re-upload guard) treats an empty result as "no active
// shards" and admits the upload, so swallowing the failure would let it
// replace a task whose shards are still in flight. Fail-closed, matching
// ShardFinalizeSnapshot and the paginated list.
func (p *PG) ListActiveShardsByTask(taskID string) ([]*model.Shard, error) {
	rows, err := p.pool.Query(context.Background(), `
		SELECT id, task_id, path_prefix, status, worker_id, job_id, retries, last_error, updated_at, bytes_done, files_done, total_files, total_bytes, avg_speed, paths, dirs, bytes_done_prev, files_done_prev, manifest_path, created_at, finished_at, COALESCE(attempt_id, ''), assignment_version, scheduler_epoch, agent_epoch, COALESCE(last_error_detail, 'null'::jsonb), known_files, next_retry_at
		FROM shards WHERE task_id=$1 AND status IN (`+activeShardStatusIn+`)`, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return collectShards(rows, false)
}

// ListPendingShards returns dispatchable pending shards across running tasks.
//
// No error channel: a failed read returns nil, which the dispatcher treats as
// "nothing to do this tick" and retries on the next one. A scan failure that
// drops a row therefore only delays that shard by a tick; nothing acts on the
// partial set as if it were complete.
func (p *PG) ListPendingShards(limit int) []*model.Shard {
	// The bounded CTE takes at most limit rows from each running task before the
	// window function interleaves them. This avoids ranking or decoding an
	// unbounded manifest backlog merely to fill one scheduler tick.
	boundedQuery := `
		WITH bounded AS MATERIALIZED (
			SELECT s.id, s.task_id, s.path_prefix, s.status, s.worker_id, s.job_id, s.retries, s.last_error, s.updated_at, s.bytes_done, s.files_done, s.total_files, s.total_bytes, s.avg_speed, s.paths, s.dirs, s.bytes_done_prev, s.files_done_prev, s.manifest_path, s.created_at, s.finished_at, COALESCE(s.attempt_id, '') AS attempt_id, s.assignment_version, s.scheduler_epoch, s.agent_epoch, COALESCE(s.last_error_detail, 'null'::jsonb) AS last_error_detail,
			       t.priority, t.created_at AS task_created_at, s.known_files, s.next_retry_at
			FROM tasks t
			CROSS JOIN LATERAL (
				SELECT s.*
				FROM shards s
				WHERE s.task_id=t.id AND s.status='pending'
				  AND (s.next_retry_at IS NULL OR s.next_retry_at <= NOW())
				ORDER BY s.updated_at ASC, s.id ASC
				LIMIT $1
			) s
			WHERE t.status='running'
		), ranked AS (
			SELECT bounded.*,
			       ROW_NUMBER() OVER (PARTITION BY task_id ORDER BY updated_at ASC, id ASC) AS task_rank
			FROM bounded
		)
		SELECT id, task_id, path_prefix, status, worker_id, job_id, retries, last_error, updated_at, bytes_done, files_done, total_files, total_bytes, avg_speed, paths, dirs, bytes_done_prev, files_done_prev, manifest_path, created_at, finished_at, attempt_id, assignment_version, scheduler_epoch, agent_epoch, last_error_detail, known_files, next_retry_at
		FROM ranked
		ORDER BY task_rank ASC, priority DESC, task_created_at ASC, updated_at ASC, id ASC
		LIMIT $1`
	// Unbounded reads are retained for diagnostics and tests. The scheduler
	// always supplies a positive bounded limit.
	unboundedQuery := `
		SELECT id, task_id, path_prefix, status, worker_id, job_id, retries, last_error, updated_at, bytes_done, files_done, total_files, total_bytes, avg_speed, paths, dirs, bytes_done_prev, files_done_prev, manifest_path, created_at, finished_at, attempt_id, assignment_version, scheduler_epoch, agent_epoch, last_error_detail, known_files, next_retry_at
		FROM (
			SELECT s.id, s.task_id, s.path_prefix, s.status, s.worker_id, s.job_id, s.retries, s.last_error, s.updated_at, s.bytes_done, s.files_done, s.total_files, s.total_bytes, s.avg_speed, s.paths, s.dirs, s.bytes_done_prev, s.files_done_prev, s.manifest_path, s.created_at, s.finished_at, COALESCE(s.attempt_id, '') AS attempt_id, s.assignment_version, s.scheduler_epoch, s.agent_epoch, COALESCE(s.last_error_detail, 'null'::jsonb) AS last_error_detail,
			       t.priority, t.created_at AS task_created_at,
			       ROW_NUMBER() OVER (PARTITION BY s.task_id ORDER BY s.updated_at ASC, s.id ASC) AS task_rank, s.known_files, s.next_retry_at
			FROM shards s
			JOIN tasks t ON s.task_id = t.id
			WHERE s.status='pending' AND t.status='running'
			  AND (s.next_retry_at IS NULL OR s.next_retry_at <= NOW())
		) pending
		ORDER BY task_rank ASC, priority DESC, task_created_at ASC, updated_at ASC, id ASC`
	var rows pgx.Rows
	var err error
	if limit > 0 {
		rows, err = p.pool.Query(context.Background(), boundedQuery, limit)
	} else {
		rows, err = p.pool.Query(context.Background(), unboundedQuery)
	}
	if err != nil {
		return nil
	}
	defer rows.Close()
	shards, _ := collectShards(rows, false)
	return shards
}

func (p *PG) ListUnknownShards(limit int) []*model.Shard {
	return p.ListUnknownShardsAfter(time.Time{}, "", limit)
}

// ListIndependentShardStops returns current assignments whose task was stopped
// before the scheduler could persist a StopJob. No worker connection is needed.
func (p *PG) ListIndependentShardStops(ctx context.Context, afterID string, limit int) ([]*model.Shard, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT h.shard_id, s.task_id, h.attempt_id, h.worker_id, s.assignment_version, s.scheduler_epoch
		FROM independent_rcd_assignments h
		JOIN shards s ON s.id=h.shard_id AND s.attempt_id=h.attempt_id AND s.worker_id=h.worker_id
		JOIN tasks t ON t.id=s.task_id
		JOIN shard_attempts a ON a.attempt_id=h.attempt_id
		WHERE h.shard_id>$1 AND h.stop_command_id IS NULL
		  AND (t.status IN ('canceling','canceled','deleting') OR (t.status='failed' AND t.manifest_state=$3))
		  AND s.status IN (`+activeShardStatusIn+`)
		  AND a.rcd_outcome IS NULL AND a.move_verification IS NULL
		ORDER BY h.shard_id LIMIT $2`, afterID, limit, model.ManifestStateReverted)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var shards []*model.Shard
	for rows.Next() {
		shard := &model.Shard{}
		if err := rows.Scan(&shard.ID, &shard.TaskID, &shard.AttemptID, &shard.WorkerID, &shard.AssignmentVersion, &shard.SchedulerEpoch); err != nil {
			return nil, err
		}
		shards = append(shards, shard)
	}
	return shards, rows.Err()
}

// ListUnknownShardsAfter returns a keyset page of unknown shards for the
// recovery sweep.
//
// No error channel: a failed read returns nil, read as "no unknown shards this
// tick". The sweep advances its cursor only when a full batch came back, so a
// transient read failure re-reads the same window on the next tick rather than
// permanently skipping shards; recovery is idempotent and retried.
func (p *PG) ListUnknownShardsAfter(after time.Time, id string, limit int) []*model.Shard {
	// Canceled and deleting tasks are included on purpose: recovery turns
	// their leftover unknown shards terminal. Filtering on 'running' alone
	// left such shards unknown forever, which kept the task stuck in
	// canceling/deleting and never finalized it. The Memory store has always
	// used this wider set; see recoverUnknownShards for the task branches.
	q := `
		SELECT s.id, s.task_id, s.path_prefix, s.status, s.worker_id, s.job_id, s.retries, s.last_error, s.updated_at, s.bytes_done, s.files_done, s.total_files, s.total_bytes, s.avg_speed, s.paths, s.dirs, s.bytes_done_prev, s.files_done_prev, s.manifest_path, s.created_at, s.finished_at, COALESCE(s.attempt_id, ''), s.assignment_version, s.scheduler_epoch, s.agent_epoch, COALESCE(s.last_error_detail, 'null'::jsonb), s.known_files, s.next_retry_at
		FROM shards s
		JOIN tasks t ON s.task_id = t.id
		WHERE s.status='unknown' AND (s.updated_at,s.id)>($1,$2) AND NOT EXISTS (SELECT 1 FROM independent_rcd_assignments held WHERE held.shard_id=s.id) AND t.status IN ('running','canceling','canceled','deleting')
		ORDER BY s.updated_at,s.id`
	var rows pgx.Rows
	var err error
	if limit > 0 {
		rows, err = p.pool.Query(context.Background(), q+` LIMIT $3`, after, id, limit)
	} else {
		rows, err = p.pool.Query(context.Background(), q, after, id)
	}
	if err != nil {
		return nil
	}
	defer rows.Close()
	shards, _ := collectShards(rows, false)
	return shards
}

func (p *PG) UpdateShard(s *model.Shard) error {
	pathsJSON, _ := json.Marshal(s.Paths)
	dirsJSON, _ := json.Marshal(s.Dirs)
	// total_files is monotonic (GREATEST): callers holding stale shard copies
	// (scheduler retry/stop/status paths read the row earlier) must not drag
	// the denominator back below a prefilled or later-sampled value. A
	// file_list manifest shard keeps its manifest-line prefill instead; only
	// dir_list manifests and inline shards can raise it.
	// Counters (bytes_done/files_done/avg_speed) stay absolute writes — the
	// requeue flow zeroes them on purpose.
	_, err := p.pool.Exec(context.Background(), `
		UPDATE shards SET
		  task_id=$2, path_prefix=$3, status=$4,
		  worker_id=$5, job_id=$6, retries=$7, last_error=$8, updated_at=$9,
		  bytes_done=$10, files_done=$11,
		  total_files=CASE WHEN (SELECT filter_type FROM tasks WHERE id=$2)='file_list'
		                    AND manifest_path<>'' AND total_files>0
		                   THEN total_files ELSE GREATEST(total_files, $12) END,
		  total_bytes=$13, avg_speed=$14, paths=$15, dirs=$16,
		  bytes_done_prev=$17, files_done_prev=$18, manifest_path=$19, finished_at=$20,
		  attempt_id=NULLIF($21,''), assignment_version=$22, scheduler_epoch=$23,
		  agent_epoch=$24, last_error_detail=$25,
		  next_retry_at=CASE WHEN $4='pending' THEN $26::timestamptz END
		WHERE id=$1 AND (NOT EXISTS(SELECT 1 FROM independent_rcd_assignments h WHERE h.shard_id=shards.id)
             OR (shards.attempt_id=$21 AND shards.assignment_version=$22 AND shards.scheduler_epoch=$23 AND shards.status=$4))`,
		s.ID, s.TaskID, s.PathPrefix, string(s.Status),
		s.WorkerID, s.JobID, s.Retries, s.LastError, s.UpdatedAt,
		s.BytesDone, s.FilesDone, s.TotalFiles, s.TotalBytes, s.AvgSpeed, string(pathsJSON), string(dirsJSON),
		s.BytesDonePrev, s.FilesDonePrev, s.ManifestPath, s.FinishedAt, s.AttemptID,
		s.AssignmentVersion, s.SchedulerEpoch, s.AgentEpoch, nullableErrorDetail(s.ErrorDetail), s.NextRetryAt,
	)
	return err
}

// ClaimShardForDispatch atomically reserves a pending shard for a worker.
func (p *PG) ClaimShardForDispatch(shardID, workerID string, updatedAt time.Time) (bool, error) {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE shards SET status='dispatched', worker_id=$2, last_error='', updated_at=$3, next_retry_at=NULL
		WHERE id=$1 AND status='pending' AND (next_retry_at IS NULL OR next_retry_at <= $3)`, shardID, workerID, updatedAt)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// FailShardIfPending terminalizes one still-pending shard. Callers use it when
// a shard can never be dispatched: the status guard keeps the update from
// clobbering a concurrent cancel, revert or newer assignment.
func (p *PG) FailShardIfPending(shardID, errorMsg string, updatedAt time.Time) (bool, error) {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE shards SET status='failed', last_error=$2, updated_at=$3, finished_at=$3
		WHERE id=$1 AND status='pending'`, shardID, errorMsg, updatedAt)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// FailPendingShardsByTask terminalizes all pending shards in one statement.
func (p *PG) FailPendingShardsByTask(taskID, reason string, updatedAt time.Time) (int, error) {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE shards SET status='failed', last_error=$2, updated_at=$3, finished_at=$3, next_retry_at=NULL
		WHERE task_id=$1 AND status='pending'`, taskID, reason, updatedAt)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

// CancelPendingShardsByTask flips pending shards to canceled in one statement,
// matching the per-shard cancel StopTask would otherwise issue.
func (p *PG) CancelPendingShardsByTask(taskID string, updatedAt time.Time) (int, error) {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE shards SET status='canceled', last_error='', updated_at=$2, finished_at=$2, next_retry_at=NULL
		WHERE task_id=$1 AND status='pending'`, taskID, updatedAt)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

// MarkActiveShardsUnknown marks all active shards for a worker as "unknown"
// when the worker disconnects. This allows the scheduler to detect and retry
// them. Returns the number of shards marked.
//
// The worker reconcile lock is taken first, then the rows are locked in id
// order. A bare multi-row UPDATE locks in scan order, which deadlocks (40P01)
// against the reconcile transactions: AcceptDurableEvent and AcceptSnapshot
// hold the same lock and then update these rows through their attempts.
func (p *PG) MarkActiveShardsUnknown(workerID, reason string, updatedAt time.Time) (int, error) {
	ctx := context.Background()
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin mark shards unknown: %w", err)
	}
	defer tx.Rollback(ctx)
	if err := lockWorkerReconcile(ctx, tx, workerID); err != nil {
		return 0, err
	}
	marked, err := markActiveShardsUnknown(ctx, tx, workerID, reason, updatedAt)
	if err != nil {
		return 0, err
	}
	return marked, tx.Commit(ctx)
}

func markActiveShardsUnknown(ctx context.Context, tx pgx.Tx, workerID, reason string, updatedAt time.Time) (int, error) {
	tag, err := tx.Exec(ctx, `
		WITH locked AS (
			SELECT id FROM shards
			WHERE worker_id=$1 AND status IN ('assigned','dispatched','running')
			ORDER BY id
			FOR UPDATE
		)
		UPDATE shards SET status='unknown', last_error=$2, updated_at=$3
		FROM locked
		WHERE shards.id = locked.id
		  AND shards.worker_id=$1 AND shards.status IN ('assigned','dispatched','running')`,
		workerID, reason, updatedAt)
	if err != nil {
		return 0, fmt.Errorf("mark shards unknown: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// InterruptAttemptForRetry closes a non-terminal attempt under its row lock and
// reports whether it changed anything. Locking the attempt row is what orders
// this fence with AcceptSnapshot and applyDurableEvent: both read the same row
// with FOR UPDATE before deciding to rewrite the shard, so either they finish
// first (and the caller's post-fence shard re-read observes the result) or they
// see interrupted and ignore the late update. Returning false for a terminal
// attempt lets the retry path proceed without treating it as an error.
func (p *PG) InterruptAttemptForRetry(attemptID string, assignmentVersion, schedulerEpoch uint64) (bool, error) {
	if attemptID == "" {
		return false, nil
	}
	version, err := uint64ToInt64("assignment version", assignmentVersion)
	if err != nil {
		return false, err
	}
	epoch, err := uint64ToInt64("scheduler epoch", schedulerEpoch)
	if err != nil {
		return false, err
	}
	tx, err := p.pool.BeginTx(context.Background(), pgx.TxOptions{})
	if err != nil {
		return false, err
	}
	defer tx.Rollback(context.Background())
	changed, err := interruptAttemptTx(context.Background(), tx, attemptID, version, epoch)
	if err != nil {
		return false, err
	}
	return changed, tx.Commit(context.Background())
}
func interruptAttemptTx(ctx context.Context, tx pgx.Tx, attemptID string, version, epoch int64) (bool, error) {
	var status string
	var persistedVersion, persistedEpoch int64
	err := tx.QueryRow(ctx, `
		SELECT status, assignment_version, scheduler_epoch
		FROM shard_attempts WHERE attempt_id = $1 FOR UPDATE`, attemptID).
		Scan(&status, &persistedVersion, &persistedEpoch)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var protected bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM independent_rcd_assignments WHERE attempt_id=$1)`, attemptID).Scan(&protected); err != nil {
		return false, err
	}
	if protected {
		return false, fmt.Errorf("independent rcd assignment %s is awaiting reconciliation", attemptID)
	}
	if isTerminalServerAttempt(agentcontract.ServerAttemptState(status)) {
		return false, nil
	}
	if persistedVersion != version || persistedEpoch != epoch {
		return false, fmt.Errorf("attempt %s fencing fields changed: version %d->%d epoch %d->%d",
			attemptID, version, persistedVersion, epoch, persistedEpoch)
	}
	tag, err := tx.Exec(ctx, `
		UPDATE shard_attempts
		SET status='interrupted', finished_at=COALESCE(finished_at, NOW()), updated_at=NOW()
		WHERE attempt_id = $1`, attemptID)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() != 1 {
		// The row is locked and was non-terminal when read, so zero rows means
		// a consistency error rather than a no-op. Do not let the caller
		// requeue on a fence that did not take effect.
		return false, fmt.Errorf("attempt %s disappeared while being fenced", attemptID)
	}
	return true, nil
}

// UpdateShardErrorIfPending conditionally updates LastError only if the shard
// is still pending. Returns true if the update succeeded. Used by the scheduler
// to surface scheduling errors without racing with Agent status updates.
func (p *PG) UpdateShardErrorIfPending(shardID, errorMsg string, updatedAt time.Time) (bool, error) {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE shards SET last_error=$2, updated_at=$3
		WHERE id=$1 AND status='pending'`, shardID, errorMsg, updatedAt)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// DeleteShardsByTask removes every Shard belonging to the given Task,
// called when the Task itself is deleted.
func (p *PG) DeleteShardsByTask(taskID string) error {
	ctx := context.Background()
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin task shard cleanup: %w", err)
	}
	defer tx.Rollback(ctx)
	if _, err := deleteTaskShardsTx(ctx, tx, taskID); err != nil {
		return fmt.Errorf("delete task shard execution history: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit task shard cleanup: %w", err)
	}
	return nil
}

// DeleteShardsIfManifestVersion removes a Task's shards only while the task
// still carries expectedVersion and is still importing or running. Locking the
// task row serializes this against a full UpdateTask, so a replacing upload or
// a stop that lands first keeps ownership of its shards.
func (p *PG) DeleteShardsIfManifestVersion(taskID, expectedVersion string) (bool, error) {
	ctx := context.Background()
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin conditional task shard cleanup: %w", err)
	}
	defer tx.Rollback(ctx)
	var version string
	var status model.TaskStatus
	if err := tx.QueryRow(ctx, `SELECT manifest_version,status FROM tasks WHERE id=$1 FOR UPDATE`, taskID).Scan(&version, &status); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("read task for shard cleanup: %w", err)
	}
	if version != expectedVersion ||
		(status != model.TaskStatusImporting && status != model.TaskStatusRunning) {
		return false, nil
	}
	if _, err := deleteTaskShardsTx(ctx, tx, taskID); err != nil {
		return false, fmt.Errorf("delete task shard execution history: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit conditional task shard cleanup: %w", err)
	}
	return true, nil
}

// taskShardHistoryDeletes run in order, child tables first. The explicit IS NOT
// NULL lets the planner prove the partial indexes on those columns apply, and
// shard_events is deleted per column because an OR of two IN lists can use
// neither index and scans the whole table.
var taskShardHistoryDeletes = []string{
	`DELETE FROM result_sessions WHERE command_id IS NOT NULL AND command_id IN (
		SELECT c.command_id FROM agent_commands c
		JOIN shard_attempts a ON a.attempt_id = c.attempt_id
		JOIN shards s ON s.id = a.shard_id WHERE s.task_id = $1)`,
	`DELETE FROM shard_events WHERE attempt_id IN (
		SELECT a.attempt_id FROM shard_attempts a
		JOIN shards s ON s.id = a.shard_id WHERE s.task_id = $1)`,
	`DELETE FROM shard_events WHERE command_id IS NOT NULL AND command_id IN (
		SELECT c.command_id FROM agent_commands c
		JOIN shard_attempts a ON a.attempt_id = c.attempt_id
		JOIN shards s ON s.id = a.shard_id WHERE s.task_id = $1)`,
	`DELETE FROM agent_commands WHERE attempt_id IS NOT NULL AND attempt_id IN (
		SELECT a.attempt_id FROM shard_attempts a
		JOIN shards s ON s.id = a.shard_id WHERE s.task_id = $1)`,
	`DELETE FROM shard_attempts WHERE shard_id IN (SELECT id FROM shards WHERE task_id = $1)`,
}

// deleteTaskShardsTx removes one task's shards together with the attempt,
// command and event rows that reference them, and returns how many shards it
// deleted. It tolerates a task row that no longer exists, so orphan cleanup
// can reuse it.
//
// The lock order is the one the reconcile transactions use, so the two cannot
// deadlock: the task row first (they never lock tasks, and the observation
// triggers on shards and attempts write only observation tables), then the
// worker reconcile advisory locks in sorted key order (a hashtext collision
// must not invert the order), then attempts by attempt_id, then shards by id.
// Workers that acquire rows after the worker list is read are fenced: an
// assignment needs the task lock already held here, and a command for an
// existing attempt needs the attempt lock taken before the deletes.
func deleteTaskShardsTx(ctx context.Context, tx pgx.Tx, taskID string) (int, error) {
	if _, err := tx.Exec(ctx, `SELECT 1 FROM tasks WHERE id=$1 FOR UPDATE`, taskID); err != nil {
		return 0, fmt.Errorf("lock task %s: %w", taskID, err)
	}
	if err := lockTaskWorkersTx(ctx, tx, taskID, ""); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, `
		SELECT a.attempt_id FROM shard_attempts a
		JOIN shards s ON s.id=a.shard_id WHERE s.task_id=$1
		ORDER BY a.attempt_id FOR UPDATE OF a`, taskID); err != nil {
		return 0, fmt.Errorf("lock task %s attempts: %w", taskID, err)
	}
	if _, err := tx.Exec(ctx, `
		SELECT id FROM shards WHERE task_id=$1 ORDER BY id FOR UPDATE`, taskID); err != nil {
		return 0, fmt.Errorf("lock task %s shards: %w", taskID, err)
	}
	for _, statement := range taskShardHistoryDeletes {
		if _, err := tx.Exec(ctx, statement, taskID); err != nil {
			return 0, err
		}
	}
	tag, err := tx.Exec(ctx, `DELETE FROM shards WHERE task_id = $1`, taskID)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

// lockTaskWorkersTx takes the reconcile lock of every Worker referenced by the
// task's shards, attempts or commands (only shardID's when it is set), in
// sorted key order so a hashtext collision cannot invert the order. The caller
// must already hold the task row lock: that fences new assignments, so the
// Worker set cannot grow before the shard rows are locked.
func lockTaskWorkersTx(ctx context.Context, tx pgx.Tx, taskID, shardID string) error {
	rows, err := tx.Query(ctx, `
		SELECT DISTINCT worker_id FROM (
			SELECT s.worker_id FROM shards s
				WHERE s.task_id=$1 AND ($2::text='' OR s.id=$2::text)
			UNION ALL
			SELECT a.worker_id FROM shard_attempts a
				JOIN shards s ON s.id=a.shard_id
				WHERE s.task_id=$1 AND ($2::text='' OR s.id=$2::text)
			UNION ALL
			SELECT c.worker_id FROM agent_commands c
				JOIN shard_attempts a ON a.attempt_id=c.attempt_id
				JOIN shards s ON s.id=a.shard_id
				WHERE s.task_id=$1 AND ($2::text='' OR s.id=$2::text)
		) w WHERE worker_id <> ''`, taskID, shardID)
	if err != nil {
		return fmt.Errorf("list task %s workers: %w", taskID, err)
	}
	var workers []string
	for rows.Next() {
		var workerID string
		if err := rows.Scan(&workerID); err != nil {
			rows.Close()
			return fmt.Errorf("scan task %s worker: %w", taskID, err)
		}
		workers = append(workers, workerID)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("list task %s workers: %w", taskID, err)
	}
	if len(workers) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `
		SELECT pg_advisory_xact_lock($1, k) FROM (
			SELECT DISTINCT hashtext(w) AS k FROM unnest($2::text[]) w
		) s ORDER BY k`, int32(workerReconcileLockClass), workers); err != nil {
		return fmt.Errorf("lock task %s workers: %w", taskID, err)
	}
	return nil
}

// listOrphanShardTasksSQL uses NOT EXISTS rather than NOT IN (SELECT ...):
// with ~83k task ids and the default 4MB work_mem the planner cannot hash the
// subquery, so it materializes the id list and rescans it for every shard row,
// which took minutes on prod. NOT EXISTS stays an anti-join.
const listOrphanShardTasksSQL = `
		SELECT DISTINCT task_id FROM shards
		WHERE NOT EXISTS (SELECT 1 FROM tasks WHERE tasks.id = shards.task_id)
		ORDER BY task_id`

// DeleteOrphanShards removes shard rows whose owning Task no longer exists
// (left behind by versions predating cascading deletes). Each orphaned task is
// cleaned in its own transaction through deleteTaskShardsTx, so the attempt,
// command and event rows go with the shards and the reconcile lock order holds.
func (p *PG) DeleteOrphanShards() (int, error) {
	ctx := context.Background()
	rows, err := p.pool.Query(ctx, listOrphanShardTasksSQL)
	if err != nil {
		return 0, fmt.Errorf("list orphan shard tasks: %w", err)
	}
	var taskIDs []string
	for rows.Next() {
		var taskID string
		if err := rows.Scan(&taskID); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan orphan shard task: %w", err)
		}
		taskIDs = append(taskIDs, taskID)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("list orphan shard tasks: %w", err)
	}
	deleted := 0
	for _, taskID := range taskIDs {
		n, err := p.deleteOrphanTaskShards(ctx, taskID)
		if err != nil {
			return deleted, err
		}
		deleted += n
	}
	return deleted, nil
}

func (p *PG) deleteOrphanTaskShards(ctx context.Context, taskID string) (int, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin orphan shard cleanup: %w", err)
	}
	defer tx.Rollback(ctx)
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM tasks WHERE id=$1)`, taskID).Scan(&exists); err != nil {
		return 0, fmt.Errorf("check orphan shard task %s: %w", taskID, err)
	}
	if exists {
		return 0, nil
	}
	n, err := deleteTaskShardsTx(ctx, tx, taskID)
	if err != nil {
		return 0, fmt.Errorf("delete orphan shards of task %s: %w", taskID, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit orphan shard cleanup: %w", err)
	}
	return n, nil
}

// UpdateShardProgress writes live transfer totals for an in-flight shard.
//
// All four counters only ever rise within an attempt. total_files must not
// regress because samples arrive incrementally and a prefilled manifest count
// must survive; the other three must not either, because a stats group can go
// missing mid-transfer — an operator lowering --max-stats-groups below the
// worker's concurrent-shard count, a restarted rcd, an explicit stats-delete —
// and rclone then answers core/stats with HTTP 200 and every counter at zero,
// indistinguishable from a job that has not started. Such a sample wipes the
// shard's accumulated progress and collapses its task's to 0; zeroing
// total_bytes on its own would instead leave the numerator ahead of a lost
// denominator, which reads as 100%.
//
// Attempt boundaries still reset the counters: assignment and retry write zero
// explicitly rather than through this function, so requeue is unaffected.
//
// total_files is different for file_list manifest shards: their denominator is
// the manifest line count prefilled by CreateManifestShard, and rclone's
// totalTransfers is a derived value that can transiently overshoot it. Those
// shards keep the prefill; dir_list manifests (whose Lines counts directories,
// not files) and inline shards still sample it.
func (p *PG) UpdateShardProgress(id string, bytesDone, filesDone, totalFiles, totalBytes int64, speed float64, updatedAt time.Time) error {
	_, err := p.pool.Exec(context.Background(), `
		UPDATE shards SET
		  bytes_done=GREATEST(bytes_done, $2),
		  files_done=GREATEST(files_done, $3),
		  total_files=CASE WHEN (SELECT filter_type FROM tasks WHERE id=shards.task_id)='file_list'
		                    AND manifest_path<>'' AND total_files>0
		                   THEN total_files ELSE GREATEST(total_files, $4) END,
		  total_bytes=GREATEST(total_bytes, $5),
		  avg_speed=$6, updated_at=$7
		WHERE shards.id=$1 AND shards.status IN (`+activeShardStatusIn+`)`,
		id, bytesDone, filesDone, totalFiles, totalBytes, speed, updatedAt)
	return err
}

// UpdateAttemptProgress applies a best-effort progress sample to the shard
// currently owning the attempt. It intentionally does not create history or
// advance the attempt state; durable terminal events remain authoritative.
// Every counter only ever rises within an attempt, mirroring
// UpdateShardProgress: a zero sample means the stats group is gone, not that
// the transfer went backwards.
func (p *PG) UpdateAttemptProgress(attemptID string, bytesDone, filesDone, totalFiles, totalBytes int64, speed float64, updatedAt time.Time) error {
	_, err := p.pool.Exec(context.Background(), `
		UPDATE shards s SET
		  bytes_done=GREATEST(bytes_done, $2),
		  files_done=GREATEST(files_done, $3),
		  total_files=CASE WHEN (SELECT filter_type FROM tasks WHERE id=s.task_id)='file_list'
		                    AND s.manifest_path<>'' AND s.total_files>0
		                   THEN s.total_files ELSE GREATEST(s.total_files, $4) END,
		  total_bytes=GREATEST(total_bytes, $5),
		  avg_speed=$6, updated_at=$7
		FROM shard_attempts a
		WHERE a.attempt_id=$1 AND s.id=a.shard_id AND s.attempt_id=a.attempt_id
		  AND s.status IN (`+activeShardStatusIn+`)`,
		attemptID, bytesDone, filesDone, totalFiles, totalBytes, speed, updatedAt)
	return err
}

func (p *PG) CountActiveShardsByWorker(workerID string) (int, error) {
	var count int
	err := p.pool.QueryRow(context.Background(), `
		SELECT COUNT(*) FROM shards
		WHERE worker_id = $1 AND status IN (`+activeShardStatusIn+`)`, workerID).Scan(&count)
	return count, err
}

func (p *PG) ListActiveShardCountsByWorker(taskID string) (map[string]int, error) {
	rows, err := p.pool.Query(context.Background(), `
		SELECT worker_id, COUNT(*)
		FROM shards
		WHERE task_id = $1 AND worker_id <> ''
		  AND status IN (`+activeShardStatusIn+`)
		GROUP BY worker_id`, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	counts := make(map[string]int)
	for rows.Next() {
		var workerID string
		var count int
		if err := rows.Scan(&workerID, &count); err != nil {
			return nil, err
		}
		counts[workerID] = count
	}
	return counts, rows.Err()
}

func scanShard(row pgx.Row, includeAssignmentHold bool) (*model.Shard, error) {
	s := &model.Shard{}
	var status, pathsStr, dirsStr string
	var assignmentVersion, schedulerEpoch int64
	var errorDetail []byte
	dest := []any{&s.ID, &s.TaskID, &s.PathPrefix, &status,
		&s.WorkerID, &s.JobID, &s.Retries, &s.LastError, &s.UpdatedAt,
		&s.BytesDone, &s.FilesDone, &s.TotalFiles, &s.TotalBytes, &s.AvgSpeed, &pathsStr, &dirsStr,
		&s.BytesDonePrev, &s.FilesDonePrev, &s.ManifestPath, &s.CreatedAt, &s.FinishedAt,
		&s.AttemptID, &assignmentVersion, &schedulerEpoch, &s.AgentEpoch, &errorDetail, &s.KnownFiles, &s.NextRetryAt}
	var assignmentStage string
	if includeAssignmentHold {
		dest = append(dest, &assignmentStage)
	}
	if err := row.Scan(dest...); err != nil {
		return nil, err
	}
	s.RCDAssignmentHeld = assignmentStage != ""
	s.RCDResolutionEligible = assignmentStage == "verify_lost_result"
	s.Status = model.ShardStatus(status)
	s.AssignmentVersion = uint64(assignmentVersion)
	s.SchedulerEpoch = uint64(schedulerEpoch)
	_ = json.Unmarshal([]byte(pathsStr), &s.Paths)
	_ = json.Unmarshal([]byte(dirsStr), &s.Dirs)
	_ = json.Unmarshal(errorDetail, &s.ErrorDetail)
	return s, nil
}

func collectShards(rows pgx.Rows, includeAssignmentHold bool) ([]*model.Shard, error) {
	var out []*model.Shard
	for rows.Next() {
		s, err := scanShard(rows, includeAssignmentHold)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func nullableErrorDetail(detail map[string]any) any {
	if len(detail) == 0 {
		return nil
	}
	data, _ := json.Marshal(detail)
	return data
}

// RetireShardIfCurrent applies one scheduler retry/terminal decision and its
// attempt fence atomically. A reconnect or a competing retirement wins by
// changing the shard version/status or retry count before this write.
func (p *PG) RetireShardIfCurrent(before, after *model.Shard) (bool, error) {
	ctx := context.Background()
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	version, err := uint64ToInt64("assignment version", before.AssignmentVersion)
	if err != nil {
		return false, err
	}
	epoch, err := uint64ToInt64("scheduler epoch", before.SchedulerEpoch)
	if err != nil {
		return false, err
	}
	if before.AttemptID != "" {
		if _, err := interruptAttemptTx(ctx, tx, before.AttemptID, version, epoch); err != nil {
			return false, err
		}
	}
	tag, err := tx.Exec(ctx, `UPDATE shards SET status=$2,retries=$3,last_error=$4,
 updated_at=$5,finished_at=$6,bytes_done=$7,files_done=$8,bytes_done_prev=$9,files_done_prev=$10,avg_speed=$11,last_error_detail=$17,
 next_retry_at=CASE WHEN $2='pending' THEN $18::timestamptz END
 WHERE id=$1 AND status=$12 AND COALESCE(attempt_id,'')=$13 AND assignment_version=$14 AND scheduler_epoch=$15 AND retries=$16`,
		before.ID, after.Status, after.Retries, after.LastError, after.UpdatedAt, after.FinishedAt, after.BytesDone, after.FilesDone, after.BytesDonePrev, after.FilesDonePrev, after.AvgSpeed,
		before.Status, before.AttemptID, version, epoch, before.Retries, nullableErrorDetail(after.ErrorDetail), after.NextRetryAt)
	if err != nil || tag.RowsAffected() != 1 {
		return false, err
	}
	return true, tx.Commit(ctx)
}
