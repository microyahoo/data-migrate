package api

import (
	"context"
	"fmt"

	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/observability"
	"github.com/microyahoo/dataflux/internal/store"
)

type taskInventoryKey struct {
	region, taskType, status string
}

type taskOwnerKey struct {
	region, taskType, owner, displayName string
}

func (collector *businessCollector) collectInventory(ctx context.Context, lease store.SchedulerLease) (observability.BusinessSnapshot, error) {
	reader, ok := collector.server.Store.(interface {
		ObserveTaskInventory(context.Context, store.SchedulerLease, func(*store.BusinessObservationTx) error) error
	})
	if !ok {
		return observability.BusinessSnapshot{}, fmt.Errorf("task inventory requires an independent PostgreSQL reader")
	}
	var snapshot observability.BusinessSnapshot
	err := reader.ObserveTaskInventory(ctx, lease, func(transaction *store.BusinessObservationTx) error {
		regions := map[string][2]float64{}
		for _, region := range builtInRegions {
			regions[region.Code] = [2]float64{}
		}
		rows, err := transaction.Query(ctx, `SELECT code FROM custom_regions UNION SELECT region FROM workers WHERE deleted_at IS NULL`)
		if err != nil {
			return err
		}
		for rows.Next() {
			var region string
			if err := rows.Scan(&region); err != nil {
				rows.Close()
				return err
			}
			regions[region] = [2]float64{}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		return collector.taskInventory(ctx, transaction, &snapshot, regions)
	})
	if err != nil {
		return observability.BusinessSnapshot{}, logging.WithErrorStage("task_inventory", err)
	}
	return snapshot, nil
}

func (collector *businessCollector) taskInventory(ctx context.Context, transaction *store.BusinessObservationTx, snapshot *observability.BusinessSnapshot, regions map[string][2]float64) error {
	// remotes.params is TOASTed text holding a ~4KB JSON blob. Extracting
	// dm_region once per remote keeps the join from re-detosting it for every
	// task row.
	rows, err := transaction.Query(ctx, `WITH remote_regions AS MATERIALIZED (
        SELECT name, params::jsonb->>'dm_region' AS dm_region FROM remotes
      )
      SELECT
        CASE WHEN task.task_type='insight' THEN COALESCE(src.dm_region,'')
          ELSE COALESCE(NULLIF(dst.dm_region,''),src.dm_region,'') END AS region,
        COALESCE(NULLIF(task.task_type,''),'sync'),task.status,COALESCE(task.owner,''),COALESCE(task.owner_display_name,''),COUNT(*),
        SUM(CASE WHEN task.task_type='insight' THEN 0
          WHEN task.shards_total>0 THEN GREATEST(task.shard_bytes_done,0)
          ELSE GREATEST(task.bytes_done,0) END)::double precision
        FROM tasks task
        LEFT JOIN remote_regions src ON src.name=split_part(task.source_fs,':',1)
        LEFT JOIN remote_regions dst ON dst.name=split_part(task.destination_fs,':',1)
        GROUP BY 1,2,3,4,5`)
	if err != nil {
		return err
	}
	defer rows.Close()
	counts := map[taskInventoryKey]float64{}
	transferred := map[taskInventoryKey]float64{}
	owners := map[taskOwnerKey]float64{}
	for rows.Next() {
		var key taskInventoryKey
		var owner, displayName string
		var count int64
		var bytesDone float64
		if err := rows.Scan(&key.region, &key.taskType, &key.status, &owner, &displayName, &count, &bytesDone); err != nil {
			return err
		}
		counts[key] += float64(count)
		transferred[key] += bytesDone
		owners[taskOwnerKey{key.region, key.taskType, owner, displayName}] += float64(count)
		if _, exists := regions[key.region]; !exists {
			regions[key.region] = [2]float64{}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for region := range regions {
		for _, taskType := range []string{"sync", "landing", "warmup", "insight"} {
			for _, status := range []string{"pending", "importing", "running", "canceling", "deleting", "completed", "failed", "canceled"} {
				key := taskInventoryKey{region, taskType, status}
				if _, exists := counts[key]; !exists {
					counts[key] = 0
				}
			}
		}
	}
	for key, count := range counts {
		snapshot.Metrics = append(snapshot.Metrics, collector.metric("tasks", count, key.region, key.taskType, key.status))
		snapshot.Metrics = append(snapshot.Metrics, collector.metric("task_inventory_transferred_bytes", transferred[key], key.region, key.taskType, key.status))
	}
	for key, count := range owners {
		snapshot.Metrics = append(snapshot.Metrics, collector.metric("tasks_by_owner", count, key.region, key.taskType, key.owner, key.displayName))
	}
	return nil
}
