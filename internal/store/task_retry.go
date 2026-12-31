package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/microyahoo/dataflux/internal/model"
)

var ErrTaskRetryConflict = errors.New("task or shard cannot be retried in its current state")
var ErrShardNotFound = errors.New("shard not found")

type TaskShardRetry struct {
	Task       *model.Task
	Shard      *model.Shard
	ResetCount int
	// SkippedCount is how many failed/interrupted shards the bulk retry left
	// alone because an independent rcd assignment owns them. A single-shard
	// retry rejects such a shard with ErrTaskRetryConflict instead of skipping.
	SkippedCount int
}

func validateTaskShardRetry(status model.TaskStatus, manifest bool, manifestState model.ManifestState, shardID string) error {
	// A reverted scan manifest has no usable shard plan. Its retained shards
	// exist only until the next doScan cleans them up; retrying one would
	// re-dispatch a partial manifest and can end with a completed task that
	// copied only part of the source. Only a rescan may rebuild it.
	if manifestState == model.ManifestStateReverted {
		return ErrTaskRetryConflict
	}
	if shardID == "" {
		if !manifest || status == model.TaskStatusPending || status == model.TaskStatusImporting || status == model.TaskStatusRunning || status == model.TaskStatusCanceling || status == model.TaskStatusDeleting {
			return ErrTaskRetryConflict
		}
	} else if status == model.TaskStatusCanceled || status == model.TaskStatusCanceling || status == model.TaskStatusDeleting {
		return ErrTaskRetryConflict
	}
	return nil
}

func retryableShard(status model.ShardStatus, manifest bool) bool {
	return status == model.ShardStatusFailed || status == model.ShardStatusInterrupted || (manifest && (status == model.ShardStatusSucceeded || status == model.ShardStatusCanceled))
}

func (p *PG) RetryTaskShards(ctx context.Context, taskID, shardID string, updatedAt time.Time) (TaskShardRetry, error) {
	result := TaskShardRetry{}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return result, err
	}
	defer tx.Rollback(context.Background())
	var status model.TaskStatus
	var manifest bool
	var manifestState model.ManifestState
	if err := tx.QueryRow(ctx, `SELECT status,manifest_mode,manifest_state FROM tasks WHERE id=$1 FOR UPDATE`, taskID).Scan(&status, &manifest, &manifestState); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return result, ErrTaskNotFound
		}
		return result, err
	}
	if err := validateTaskShardRetry(status, manifest, manifestState, shardID); err != nil {
		return result, err
	}
	// The reconcile transactions lock a Worker's shards in event or attempt
	// order, which need not match id order, so queue behind them first.
	if err := lockTaskWorkersTx(ctx, tx, taskID, shardID); err != nil {
		return result, err
	}
	rows, err := tx.Query(ctx, `SELECT id,status FROM shards WHERE task_id=$1 AND ($2='' OR id=$2) ORDER BY id FOR UPDATE`, taskID, shardID)
	if err != nil {
		return result, err
	}
	selected := []string{}
	for rows.Next() {
		var identity string
		var state model.ShardStatus
		if err := rows.Scan(&identity, &state); err != nil {
			rows.Close()
			return result, err
		}
		if !retryableShard(state, shardID == "") {
			rows.Close()
			return result, ErrTaskRetryConflict
		}
		selected = append(selected, identity)
		result.ResetCount++
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return result, err
	}
	var protected bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM independent_rcd_assignments WHERE shard_id=ANY($1))`, selected).Scan(&protected); err != nil {
		return result, err
	}
	if protected {
		return result, ErrTaskRetryConflict
	}
	if shardID != "" && result.ResetCount == 0 {
		return result, ErrShardNotFound
	}
	if shardID == "" || status == model.TaskStatusFailed || status == model.TaskStatusCompleted {
		// Any retry that moves a failed/completed task back to running starts a
		// new progress run, whether it restarts one shard or all of them. Reset
		// the epoch/pct/last_run_at here too: otherwise a single-shard retry
		// that wins the task-row lock leaves the task running with the old
		// peak, and a concurrent bulk retry then correctly sees "running" and
		// skips its own reset. Stale broadcasts must be fenced in both shapes.
		if _, err := tx.Exec(ctx, restartTaskRunOnRetrySQL, taskID, updatedAt); err != nil {
			return result, err
		}
	}
	if _, err := tx.Exec(ctx, resetShardsOnRetrySQL, taskID, selected, updatedAt); err != nil {
		return result, err
	}
	if _, err := tx.Exec(ctx, reconcileTaskShardCountersSQL, taskID); err != nil {
		return result, err
	}
	result.Task, err = scanTaskFieldsWithCount(tx.QueryRow(ctx, `SELECT `+taskSummaryColumns+` FROM tasks WHERE id=$1`, taskID).Scan, true)
	if err != nil {
		return result, err
	}
	if shardID != "" {
		result.Shard, err = scanShard(tx.QueryRow(ctx, `SELECT id,task_id,path_prefix,status,worker_id,job_id,retries,last_error,updated_at,bytes_done,files_done,total_files,total_bytes,avg_speed,paths,dirs,bytes_done_prev,files_done_prev,manifest_path,created_at,finished_at,COALESCE(attempt_id,''),assignment_version,scheduler_epoch,agent_epoch,COALESCE(last_error_detail,'null'::jsonb),known_files,next_retry_at FROM shards WHERE id=$1`, shardID), false)
		if err != nil {
			return result, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return TaskShardRetry{}, err
	}
	return result, nil
}

func validateBulkShardRetry(status model.TaskStatus, manifestState model.ManifestState) error {
	// A reverted scan manifest has no usable shard plan; retrying its retained
	// shards would re-dispatch a partial manifest. Reject it here as the
	// single-shard path does.
	if manifestState == model.ManifestStateReverted {
		return ErrTaskRetryConflict
	}
	// pending/importing are deliberately allowed: a stale failed shard can
	// exist there, and resetting it to pending is harmless because the task is
	// not running yet. The single-shard whole-task path is stricter because it
	// also resets succeeded shards.
	switch status {
	case model.TaskStatusCanceled, model.TaskStatusCanceling, model.TaskStatusDeleting:
		return ErrTaskRetryConflict
	}
	return nil
}

// RetryTaskFailedShards resets every failed or interrupted shard of a task in
// one transaction. Unlike RetryTaskShards with an empty shard ID (a manifest
// re-run, which resets every shard), it leaves succeeded, pending and running
// shards alone, and it works for ordinary sync tasks. A task with nothing to
// retry is a no-op that returns the current task and a zero count.
//
// Shards protected by an independent rcd assignment are excluded from the
// selection and reported as SkippedCount: one protected shard must not block
// retrying the rest of the batch. The single-shard retry keeps its 409.
//
// Index usage and cost: the task row comes from the tasks primary key, the
// shard selection from shards_task_status_idx (task_id,status) plus a sort by
// id over the matched rows, the update by the shards primary key, and the
// protection probe by the independent_rcd_assignments primary key. There is
// no table scan, but the work is linear in the retried shards: each row fires
// the observation triggers (~70µs per row measured on PostgreSQL 16), and the
// counter reconcile aggregates every shard of the task. Retrying tens of
// thousands of failed shards therefore takes seconds and holds the task row
// lock for that long; that is acceptable for a manual "retry all" on an
// already failed task, but it is not a constant-time operation.
func (p *PG) RetryTaskFailedShards(ctx context.Context, taskID string, updatedAt time.Time) (TaskShardRetry, error) {
	result := TaskShardRetry{}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return result, err
	}
	defer tx.Rollback(context.Background())
	var status model.TaskStatus
	var manifestState model.ManifestState
	if err := tx.QueryRow(ctx, `SELECT status,manifest_state FROM tasks WHERE id=$1 FOR UPDATE`, taskID).Scan(&status, &manifestState); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return result, ErrTaskNotFound
		}
		return result, err
	}
	if err := validateBulkShardRetry(status, manifestState); err != nil {
		return result, err
	}
	// Same lock order as dispatch and RetryTaskShards: the task row first,
	// then the Workers that own any of its shards (the empty shard ID means
	// every Worker of the task).
	if err := lockTaskWorkersTx(ctx, tx, taskID, ""); err != nil {
		return result, err
	}
	rows, err := tx.Query(ctx, `SELECT s.id,
		  EXISTS (SELECT 1 FROM independent_rcd_assignments a WHERE a.shard_id=s.id)
		FROM shards s
		WHERE s.task_id=$1 AND s.status IN ('failed','interrupted')
		ORDER BY s.id FOR UPDATE`, taskID)
	if err != nil {
		return result, err
	}
	selected := []string{}
	for rows.Next() {
		var identity string
		var protected bool
		if err := rows.Scan(&identity, &protected); err != nil {
			rows.Close()
			return result, err
		}
		if protected {
			result.SkippedCount++
			continue
		}
		selected = append(selected, identity)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return result, err
	}
	if len(selected) > 0 {
		// A failed or completed task starts a new round; a running task keeps
		// its live progress because only the selected shards restart.
		if status == model.TaskStatusFailed || status == model.TaskStatusCompleted {
			// This is a whole-task restart, so mirror StartTaskRun: a new
			// progress epoch fences late broadcasts from the previous run,
			// progress_pct resets so the monotonic GREATEST update cannot pin
			// the bar at the previous peak, and last_run_at records the retry.
			if _, err := tx.Exec(ctx, restartTaskRunOnRetrySQL, taskID, updatedAt); err != nil {
				return result, err
			}
		}
		if _, err := tx.Exec(ctx, resetShardsOnRetrySQL, taskID, selected, updatedAt); err != nil {
			return result, err
		}
		if _, err := tx.Exec(ctx, reconcileTaskShardCountersSQL, taskID); err != nil {
			return result, err
		}
	}
	result.ResetCount = len(selected)
	result.Task, err = scanTaskFieldsWithCount(tx.QueryRow(ctx, `SELECT `+taskSummaryColumns+` FROM tasks WHERE id=$1`, taskID).Scan, true)
	if err != nil {
		return result, err
	}
	if err := tx.Commit(ctx); err != nil {
		return TaskShardRetry{}, err
	}
	return result, nil
}

// restartTaskRun marks a failed/completed task as a new run. Both retry shapes
// use it so the progress fields cannot drift between the single-shard and bulk
// implementations.
func restartTaskRun(task *model.Task, updatedAt time.Time) {
	task.Status, task.LastError = model.TaskStatusRunning, ""
	task.BytesDone, task.FilesDone, task.AvgSpeed = 0, 0, 0
	task.ProgressEpoch++
	task.ProgressPct = 0
	task.LastRunAt = &updatedAt
	task.UpdatedAt = updatedAt
}

func (m *Memory) RetryTaskShards(ctx context.Context, taskID, shardID string, updatedAt time.Time) (TaskShardRetry, error) {
	if err := ctx.Err(); err != nil {
		return TaskShardRetry{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	task, exists := m.tasks[taskID]
	if !exists {
		return TaskShardRetry{}, ErrTaskNotFound
	}
	if err := validateTaskShardRetry(task.Status, task.ManifestMode, task.ManifestState, shardID); err != nil {
		return TaskShardRetry{}, err
	}
	selected := []*model.Shard{}
	for _, shard := range m.shards {
		if shard.TaskID != taskID || (shardID != "" && shard.ID != shardID) {
			continue
		}
		if !retryableShard(shard.Status, shardID == "") {
			return TaskShardRetry{}, ErrTaskRetryConflict
		}
		selected = append(selected, shard)
	}
	if shardID != "" && len(selected) == 0 {
		return TaskShardRetry{}, ErrShardNotFound
	}
	if err := ctx.Err(); err != nil {
		return TaskShardRetry{}, err
	}
	taskCopy := *task
	if shardID == "" || task.Status == model.TaskStatusFailed || task.Status == model.TaskStatusCompleted {
		// A single-shard retry that restarts a failed/completed task is a new
		// progress run too; see the PG branch for why the epoch must move.
		restartTaskRun(&taskCopy, updatedAt)
	}
	m.tasks[taskID] = &taskCopy
	result := TaskShardRetry{ResetCount: len(selected)}
	for _, shard := range selected {
		shardCopy := *shard
		shardCopy.BytesDonePrev, shardCopy.FilesDonePrev = 0, 0
		shardCopy.BytesDone, shardCopy.FilesDone, shardCopy.AvgSpeed = 0, 0, 0
		shardCopy.LastError, shardCopy.ErrorDetail, shardCopy.FinishedAt = "", nil, nil
		shardCopy.Status, shardCopy.UpdatedAt, shardCopy.NextRetryAt = model.ShardStatusPending, updatedAt, nil
		m.shards[shard.ID] = &shardCopy
		if shardID != "" {
			result.Shard = cloneShard(&shardCopy)
		}
	}
	if err := m.reconcileTaskShardCountersLocked(taskID); err != nil {
		return TaskShardRetry{}, fmt.Errorf("reconcile retried task: %w", err)
	}
	result.Task = cloneTask(&taskCopy)
	return result, nil
}

// RetryTaskFailedShards is the Memory implementation of the bulk retry: it
// resets failed/interrupted shards only and leaves every other status alone.
func (m *Memory) RetryTaskFailedShards(ctx context.Context, taskID string, updatedAt time.Time) (TaskShardRetry, error) {
	if err := ctx.Err(); err != nil {
		return TaskShardRetry{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	task, exists := m.tasks[taskID]
	if !exists {
		return TaskShardRetry{}, ErrTaskNotFound
	}
	if err := validateBulkShardRetry(task.Status, task.ManifestState); err != nil {
		return TaskShardRetry{}, err
	}
	selected := []*model.Shard{}
	for _, shard := range m.shards {
		if shard.TaskID == taskID && (shard.Status == model.ShardStatusFailed || shard.Status == model.ShardStatusInterrupted) {
			selected = append(selected, shard)
		}
	}
	if len(selected) > 0 {
		taskCopy := *task
		if task.Status == model.TaskStatusFailed || task.Status == model.TaskStatusCompleted {
			restartTaskRun(&taskCopy, updatedAt)
		}
		m.tasks[taskID] = &taskCopy
		for _, shard := range selected {
			shardCopy := *shard
			shardCopy.BytesDonePrev, shardCopy.FilesDonePrev = 0, 0
			shardCopy.BytesDone, shardCopy.FilesDone, shardCopy.AvgSpeed = 0, 0, 0
			shardCopy.LastError, shardCopy.ErrorDetail, shardCopy.FinishedAt = "", nil, nil
			shardCopy.Status, shardCopy.UpdatedAt, shardCopy.NextRetryAt = model.ShardStatusPending, updatedAt, nil
			m.shards[shard.ID] = &shardCopy
		}
		if err := m.reconcileTaskShardCountersLocked(taskID); err != nil {
			return TaskShardRetry{}, fmt.Errorf("reconcile retried task: %w", err)
		}
	}
	return TaskShardRetry{Task: cloneTask(m.tasks[taskID]), ResetCount: len(selected)}, nil
}
