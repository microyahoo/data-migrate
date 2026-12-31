package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Only CreateAssignmentAndCommand creates these unbound shard starts.
// The delivery poll must leave them pending for transactional expiry.
const ordinaryShardStart = `(command_scope='attempt' AND resource_type='shard'
 AND command_type IN ('start_copy','start_move','start_size')
 AND bound_execute_id IS NULL AND bound_state_store_id IS NULL AND bound_node_uid IS NULL)`

const schedulerExpiresStart = `(` + ordinaryShardStart + ` OR EXISTS (
    SELECT 1 FROM independent_rcd_assignments h WHERE h.command_id=agent_commands.command_id))`

func expiredStartParams(commandID, workerID string, now time.Time) FailUndeliverableCommandParams {
	const message = "启动命令在首次投递前已过期"
	return FailUndeliverableCommandParams{
		CommandID: commandID, WorkerID: workerID, UpdatedAt: now, UserMessage: message,
		ErrorDetail: json.RawMessage(`{"reason":"start_expired_before_delivery","user_message":"` + message + `"}`),
	}
}

// StartExpiryCursor belongs to one scheduler generation. Cutoff stays fixed
// across pages so new expirations cannot postpone retries of failed rows.
type StartExpiryCursor struct {
	Cutoff    time.Time
	Deadline  time.Time
	CommandID string
}

func (p *PG) ExpireUnsentShardStarts(ctx context.Context, now time.Time, after StartExpiryCursor) ([]FailUndeliverableCommandResult, StartExpiryCursor, error) {
	const batch = 100
	if after.Cutoff.IsZero() {
		after.Cutoff = now
	}
	rows, err := p.pool.Query(ctx, `SELECT command_id,worker_id,expires_at FROM agent_commands
 WHERE status='pending' AND `+ordinaryShardStart+` AND expires_at <= $1
 AND (expires_at,command_id)>($2,$3)
 ORDER BY expires_at,command_id LIMIT $4`, after.Cutoff, after.Deadline, after.CommandID, batch)
	if err != nil {
		return nil, after, err
	}
	type candidate struct {
		CommandID, WorkerID string
		Deadline            time.Time
	}
	page, err := pgx.CollectRows(rows, pgx.RowToStructByPos[candidate])
	if err != nil {
		return nil, after, err
	}
	var updates []FailUndeliverableCommandResult
	var firstErr error
	for _, c := range page {
		if ctx.Err() != nil {
			return updates, after, errors.Join(ctx.Err(), firstErr)
		}
		after.Deadline, after.CommandID = c.Deadline, c.CommandID
		result, err := p.closeUndeliverableCommand(ctx, expiredStartParams(c.CommandID, c.WorkerID, now), shardStartExpired)
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("expire shard start %s: %w", c.CommandID, err)
			}
			continue
		}
		if result.AttemptTerminated {
			updates = append(updates, result)
		}
	}
	if len(page) < batch {
		after = StartExpiryCursor{}
	}
	return updates, after, firstErr
}
