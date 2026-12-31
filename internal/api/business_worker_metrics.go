package api

import (
	"context"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/observability"
	"github.com/microyahoo/dataflux/internal/store"
)

// businessActiveShardStatusSQL renders the active shard set for the metrics
// query; the status list must stay in the query text so the partial active
// indexes still match under a generic plan.
var businessActiveShardStatusSQL = model.ShardStatusSQLList(model.ActiveShardStatuses())

func (collector *businessCollector) workerSpeeds(ctx context.Context, transaction *store.BusinessObservationTx, workers map[string]*model.Worker, speeds map[string]*businessWorkerSpeed) error {
	cursor := ""
	for {
		rows, err := transaction.Query(ctx, `SELECT attempt.attempt_id,attempt.shard_id,attempt.worker_id,attempt.status,progress.connection_id,progress.received_at,progress.speed,
          COALESCE(execution.task_type,NULLIF(task.task_type,''),''),COALESCE(shard.attempt_id=attempt.attempt_id AND shard.worker_id=attempt.worker_id,FALSE)
          FROM shard_attempts attempt JOIN shards shard ON shard.id=attempt.shard_id
          LEFT JOIN observation_executions execution ON execution.execution_id=attempt.observation_execution_id
          LEFT JOIN tasks task ON task.id=shard.task_id AND task.observation_instance=attempt.observation_task_instance
          LEFT JOIN observation_live_progress progress ON progress.attempt_id=attempt.attempt_id
          WHERE attempt.attempt_id>$1 AND attempt.status IN ('assigned','starting','running','cancel_requested','stopping','unknown')
          ORDER BY attempt.attempt_id LIMIT 1000`, cursor)
		if err != nil {
			return err
		}
		count := 0
		for rows.Next() {
			var identity, shardID, workerID, state, taskType string
			var current bool
			var connection *string
			var received *time.Time
			var speed *float64
			if err := rows.Scan(&identity, &shardID, &workerID, &state, &connection, &received, &speed, &taskType, &current); err != nil {
				rows.Close()
				return err
			}
			cursor = identity
			count++
			if taskType == "insight" {
				continue
			}
			worker, total := workers[workerID], speeds[workerID]
			if total == nil {
				continue
			}
			if (taskType == "sync" || taskType == "landing" || taskType == "warmup") &&
				(state == "running" || state == "cancel_requested" || state == "stopping") {
				total.shards[shardID] = struct{}{}
			}
			valid := current && (taskType == "sync" || taskType == "landing" || taskType == "warmup") &&
				worker != nil && worker.ConnectionState == "connected" && connection != nil && *connection == worker.ConnectionID &&
				(state == "running" || state == "cancel_requested" || state == "stopping") &&
				received != nil && transaction.Now.Sub(*received) >= 0 && transaction.Now.Sub(*received) <= collector.speedMaxAge &&
				speed != nil && observability.ValidMetricNumber(*speed)
			total.observable = total.observable && valid
			if valid {
				total.speed += *speed
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if count < 1000 {
			break
		}
	}
	rows, err := transaction.Query(ctx, `SELECT DISTINCT shard.worker_id FROM shards shard
      LEFT JOIN shard_attempts attempt ON attempt.attempt_id=shard.attempt_id AND attempt.shard_id=shard.id AND attempt.worker_id=shard.worker_id
      LEFT JOIN observation_executions execution ON execution.execution_id=shard.observation_execution_id
      LEFT JOIN tasks task ON task.id=shard.task_id AND task.observation_instance=shard.observation_task_instance
      WHERE shard.status IN (`+businessActiveShardStatusSQL+`) AND shard.worker_id<>'' AND attempt.attempt_id IS NULL
        AND COALESCE(execution.task_type,task.task_type,'')<>'insight'`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var workerID string
		if err := rows.Scan(&workerID); err != nil {
			return err
		}
		if total := speeds[workerID]; total != nil {
			total.observable = false
		}
	}
	return rows.Err()
}
