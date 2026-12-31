package store

import (
	"context"
	"fmt"
	"strconv"
)

func (p *PG) ListShardAttempts(ctx context.Context, shardID string) ([]ShardAttempt, error) {
	if shardID == "" {
		return nil, fmt.Errorf("shard id is required")
	}
	rows, err := p.pool.Query(ctx, `
		SELECT attempt_id, attempt_number, worker_id, status, COALESCE(stage, ''), created_at, updated_at
		FROM shard_attempts WHERE shard_id=$1
		ORDER BY attempt_number DESC, created_at DESC`, shardID)
	if err != nil {
		return nil, fmt.Errorf("list shard attempts: %w", err)
	}
	defer rows.Close()
	items := make([]ShardAttempt, 0)
	for rows.Next() {
		var item ShardAttempt
		if err := rows.Scan(&item.AttemptID, &item.AttemptNumber, &item.WorkerID, &item.Status, &item.Stage, &item.CreatedAt, &item.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan shard attempt: %w", err)
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

// ListTaskErrorEvents returns one row for every durable attempt event carrying
// a structured error. Keeping this event based preserves failures from earlier
// attempts even after a later retry succeeds.
func (p *PG) ListTaskErrorEvents(ctx context.Context, params ListTaskErrorEventsParams) ([]TaskErrorEvent, int, error) {
	if params.TaskID == "" {
		return nil, 0, fmt.Errorf("task id is required")
	}
	if params.Offset < 0 {
		params.Offset = 0
	}
	if params.Limit <= 0 || params.Limit > 100 {
		params.Limit = 20
	}

	where := `s.task_id = $1`
	args := []any{params.TaskID}
	if params.ShardID != "" {
		args = append(args, params.ShardID)
		where += ` AND s.id = $2`
	}
	where += `
		  AND e.payload ? 'error'
		  AND jsonb_typeof(e.payload->'error') = 'object'
		  AND e.payload->'error' <> '{}'::jsonb`

	var total int
	if err := p.pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM shard_events e
		JOIN shard_attempts a ON a.attempt_id = e.attempt_id
		JOIN shards s ON s.id = a.shard_id
		WHERE `+where, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count task error events: %w", err)
	}

	args = append(args, params.Offset, params.Limit)
	rows, err := p.pool.Query(ctx, `
		SELECT e.event_id, e.event_type, s.task_id, s.id, a.attempt_id,
		       a.attempt_number, COALESCE(e.command_id, ''), e.worker_id,
		       e.agent_epoch, COALESCE(e.payload->>'stage', a.stage),
		       COALESCE(e.payload->>'state', a.status), e.payload->'error',
		       e.received_at
		FROM shard_events e
		JOIN shard_attempts a ON a.attempt_id = e.attempt_id
		JOIN shards s ON s.id = a.shard_id
		WHERE `+where+`
		ORDER BY e.received_at DESC, e.event_id DESC
		OFFSET $`+strconv.Itoa(len(args)-1)+` LIMIT $`+strconv.Itoa(len(args)), args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list task error events: %w", err)
	}
	defer rows.Close()

	items := make([]TaskErrorEvent, 0, params.Limit)
	for rows.Next() {
		var item TaskErrorEvent
		if err := rows.Scan(&item.EventID, &item.EventType, &item.TaskID, &item.ShardID,
			&item.AttemptID, &item.AttemptNumber, &item.CommandID, &item.WorkerID,
			&item.AgentEpoch, &item.Stage, &item.AttemptStatus, &item.ErrorDetail,
			&item.OccurredAt); err != nil {
			return nil, 0, fmt.Errorf("scan task error event: %w", err)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("iterate task error events: %w", err)
	}
	return items, total, nil
}
