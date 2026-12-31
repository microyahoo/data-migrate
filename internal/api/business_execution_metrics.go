package api

import (
	"context"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/observability"
	"github.com/microyahoo/dataflux/internal/store"
	"github.com/prometheus/client_golang/prometheus"
)

type observedShard struct {
	id, attempt, worker, state    string
	bytes, files, checks          int64
	speed                         *float64
	sampled, received             *time.Time
	oldAttempt, oldState          *string
	oldBytes, oldFiles, oldChecks *int64
	connection                    *string
	phase                         string
}

func (shard observedShard) progressed() bool {
	if shard.state == "succeeded" && (shard.oldState == nil || *shard.oldState != "succeeded") {
		return true
	}
	if shard.oldAttempt == nil || *shard.oldAttempt != shard.attempt || shard.oldBytes == nil || shard.oldFiles == nil || shard.oldChecks == nil {
		return false
	}
	terminal := shard.state == "succeeded" || shard.state == "failed" || shard.state == "canceled" || shard.state == "interrupted"
	return shard.bytes > *shard.oldBytes || shard.files > *shard.oldFiles || shard.checks > *shard.oldChecks || (terminal && shard.oldState != nil && *shard.oldState != shard.state)
}

func (collector *businessCollector) execution(ctx context.Context, transaction *store.BusinessObservationTx, execution store.BusinessObservation, labels []string, aggregate *businessAggregate, workers map[string]*model.Worker, budget *observability.DetailBudget, remotes map[string]*model.Remote) error {
	counts := map[string]float64{}
	var completedBytes, completedFiles int64
	var speed float64
	var exactFiles int64
	filesExact := true
	workKnown := true
	complete, observable, progressed := true, false, false
	unknown, disconnected, reconciling := false, false, false
	verifying, transferring := false, false
	cursor := ""
	for {
		rows, err := transaction.Query(ctx, `SELECT shard.id,COALESCE(shard.attempt_id,''),COALESCE(shard.worker_id,''),shard.status,
          CASE WHEN shard.status IN ('pending','succeeded','failed','canceled','interrupted') THEN shard.bytes_done ELSE COALESCE(progress.bytes_done,0) END,
          CASE WHEN shard.status IN ('pending','succeeded','failed','canceled','interrupted') THEN shard.files_done ELSE COALESCE(progress.files_done,0) END,COALESCE(progress.checks_done,0),
          progress.speed,progress.sampled_at,progress.received_at,baseline.attempt_id,baseline.state,baseline.bytes_done,baseline.files_done,baseline.checks_done,progress.connection_id,shard.total_files,COALESCE(progress.phase,'transferring')
          FROM shards shard LEFT JOIN observation_live_progress progress ON progress.attempt_id=shard.attempt_id AND shard.status<>'pending'
          LEFT JOIN observation_unit_checkpoints baseline ON baseline.execution_id=$1::uuid AND baseline.unit_id=shard.id
          WHERE shard.task_id=$2 AND shard.observation_execution_id=$1::uuid AND shard.id>$3 ORDER BY shard.id LIMIT 1000`, execution.ExecutionID, execution.TaskID, cursor)
		if err != nil {
			return err
		}
		page := make([]observedShard, 0, 1000)
		for rows.Next() {
			var shard observedShard
			var totalFiles int64
			if err := rows.Scan(&shard.id, &shard.attempt, &shard.worker, &shard.state, &shard.bytes, &shard.files, &shard.checks, &shard.speed, &shard.sampled, &shard.received, &shard.oldAttempt, &shard.oldState, &shard.oldBytes, &shard.oldFiles, &shard.oldChecks, &shard.connection, &totalFiles, &shard.phase); err != nil {
				rows.Close()
				return err
			}
			filesExact = filesExact && totalFiles > 0
			exactFiles += totalFiles
			page = append(page, shard)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, shard := range page {
			cursor = shard.id
			counts[shard.state]++
			aggregate.shards++
			completedBytes += shard.bytes
			completedFiles += shard.files
			terminal := shard.state == "succeeded" || shard.state == "failed" || shard.state == "canceled" || shard.state == "interrupted"
			workKnown = workKnown && (terminal || shard.state == "pending" || shard.sampled != nil)
			progressed = progressed || shard.progressed()
			changed := shard.oldAttempt == nil || shard.oldState == nil || shard.oldBytes == nil || shard.oldFiles == nil || shard.oldChecks == nil || *shard.oldAttempt != shard.attempt || *shard.oldState != shard.state || *shard.oldBytes != shard.bytes || *shard.oldFiles != shard.files || *shard.oldChecks != shard.checks
			if changed {
				transaction.StageUnit(execution.ExecutionID, shard.id, shard.attempt, shard.state, shard.bytes, shard.files, shard.checks)
			}
			if terminal || shard.state == "pending" {
				continue
			}
			worker := workers[shard.worker]
			connected := worker != nil && worker.ConnectionState == "connected"
			disconnected = disconnected || !connected
			unknown = unknown || shard.state == "unknown"
			reconciling = reconciling || (shard.state == "assigned" || shard.state == "dispatched")
			fresh := connected && shard.connection != nil && *shard.connection == worker.ConnectionID && shard.state == "running" && shard.sampled != nil && shard.received != nil && transaction.Now.Sub(*shard.received) >= 0 && transaction.Now.Sub(*shard.received) <= collector.speedMaxAge
			observable = observable || fresh
			verifying = verifying || (fresh && shard.phase == "verifying")
			transferring = transferring || (fresh && shard.phase != "verifying")
			if execution.TaskType == "insight" {
				continue
			}
			valid := fresh && shard.speed != nil && observability.ValidMetricNumber(*shard.speed)
			complete = complete && valid
			if valid {
				speed += *shard.speed
			}
			shardLabels := append(append([]string(nil), labels...), shard.id, shard.attempt, shard.worker)
			metrics := []prometheus.Metric{collector.metric("shard_transfer_speed_observable", metricBool(valid), shardLabels...)}
			if fresh {
				metrics = append(metrics, collector.metric("shard_bytes_transferred", float64(shard.bytes), shardLabels...))
			}
			if valid {
				metrics = append(metrics, collector.metric("shard_transfer_speed_bytes_per_second", *shard.speed, shardLabels...))
			}
			if err := budget.Add(observability.DetailGroup{Kind: "shard", Identity: execution.ExecutionID + "/" + shard.id + "/" + shard.attempt, StartedAt: execution.ObservedAt, Metrics: metrics}); err != nil {
				return err
			}
		}
		if err := transaction.FlushUnits(ctx); err != nil {
			return err
		}
		if len(page) < 1000 {
			break
		}
	}
	var total, terminal float64
	for state, count := range counts {
		total += count
		if state == "succeeded" || state == "failed" || state == "canceled" || state == "interrupted" {
			terminal += count
		}
	}
	if execution.Phase == "importing" {
		if entry, found := collector.server.manifestImports.Load(execution.TaskID); found {
			importing := entry.(*manifestImportEntry)
			select {
			case <-importing.done:
			default:
				observable = importing.local
				if !importing.local {
					for _, identity := range importing.workerIDs {
						if worker := workers[identity]; worker != nil && worker.ConnectionState == "connected" {
							observable = true
						}
					}
				}
			}
		}
		if execution.Checkpoint.ManifestVersion == execution.Task.ManifestVersion {
			progressed = progressed || execution.Task.ManifestProducedShards > execution.Checkpoint.ManifestProduced || execution.Task.ManifestLines > execution.Checkpoint.ManifestLines
		}
	}
	dispatch := execution.DispatchWaitStartedAt != nil
	reason := ""
	if total > 0 && terminal == total {
		reason = "terminal_not_finalized"
	} else if !dispatch && !observable {
		switch {
		case disconnected:
			reason = "worker_disconnected"
		case unknown:
			reason = "shard_unknown"
		case reconciling:
			reason = "reconciling"
		case total == 0:
			reason = "no_active_work"
		default:
			reason = "unsupported_progress"
		}
	}
	if execution.Checkpoint.Phase == "importing" && execution.Phase == "running" {
		progressed = true
	}
	phase := execution.Phase
	if phase == "running" {
		phase = "transferring"
		if verifying && !transferring {
			phase = "verifying"
		}
	}
	checkpoint := execution.Checkpoint.Evaluate(transaction.Now, transaction.Lease.Epoch, observability.WorkObservation{Phase: phase, Observable: observable, Progressed: progressed, DispatchWaiting: dispatch, UnobservableReason: reason})
	checkpoint.ManifestProduced, checkpoint.ManifestLines, checkpoint.ManifestVersion = execution.Task.ManifestProducedShards, execution.Task.ManifestLines, execution.Task.ManifestVersion
	if err := transaction.SaveCheckpoint(ctx, execution.ExecutionID, checkpoint); err != nil {
		return err
	}
	metrics := []prometheus.Metric{}
	add := func(name string, value float64, extra ...string) {
		values := append(append([]string(nil), labels...), extra...)
		metrics = append(metrics, collector.metric(name, value, values...))
	}
	if execution.StartedAt != nil {
		value := elapsed(transaction.Now, execution.StartedAt)
		aggregate.maxElapsed = max(aggregate.maxElapsed, value)
		add("task_execution_elapsed_seconds", value)
	}
	observableReason := reason
	if observable {
		observableReason = "observable"
	} else if dispatch || reason == "terminal_not_finalized" {
		observableReason = "no_active_work"
	}
	add("task_execution_observable", metricBool(observable), phase, observableReason, execution.Task.Name, string(execution.Task.Status))
	add("task_no_progress_observable_seconds", checkpoint.NoProgressSeconds, phase)
	if checkpoint.UnobservableReason != "" {
		add("task_execution_unobservable_seconds", checkpoint.UnobservableSeconds, checkpoint.UnobservableReason)
	}
	if dispatch {
		aggregate.dispatch++
		_, reason, err := collector.server.Scheduler.ObserveSchedulingSnapshot(execution.Task, workers, remotes, nil)
		if err != nil {
			return err
		}
		add("task_dispatch_wait_seconds", elapsed(transaction.Now, execution.DispatchWaitStartedAt), reason)
	}
	for _, state := range []string{"pending", "assigned", "dispatched", "running", "unknown", "succeeded", "failed", "canceled", "interrupted"} {
		add("task_shards", counts[state], state)
	}
	add("task_progress_ratio", float64(min(100, max(0, execution.Task.ProgressPct)))/100)
	populationComplete := businessExecutionComplete(execution.Task, execution.Phase, int64(total), exactFiles)
	filesExact = filesExact && execution.TaskType != "insight" && execution.Task.FilterType == model.FilterFileList && populationComplete
	if execution.TaskType != "insight" && workKnown {
		add("task_bytes_transferred", float64(completedBytes))
		add("task_files_transferred", float64(completedFiles))
	}
	bytesExact := execution.TaskType != "insight" && populationComplete && counts["succeeded"] == total
	add("task_total_known", metricBool(bytesExact), "bytes")
	if bytesExact {
		add("task_bytes_total", float64(completedBytes))
	}
	add("task_total_known", metricBool(filesExact), "files")
	if filesExact {
		add("task_files_total", float64(exactFiles))
	}
	if execution.TaskType != "insight" {
		add("task_transfer_speed_observable", metricBool(complete))
		if complete {
			add("task_transfer_speed_bytes_per_second", speed)
		} else {
			aggregate.unknown++
		}
	}
	return budget.Add(observability.DetailGroup{Kind: "execution", Identity: execution.ExecutionID, StartedAt: execution.ObservedAt, Metrics: metrics})
}

func businessExecutionComplete(task *model.Task, phase string, shards, files int64) bool {
	if phase != "running" || shards <= 0 {
		return false
	}
	if task.ManifestMode {
		return task.ManifestShards > 0 && int64(task.ManifestShards) == shards
	}
	paths := int64(task.FilterPathsCount)
	if task.FilterType != model.FilterFileList || paths <= 0 || files != paths {
		return false
	}
	batchSize := int64(task.FilesPerShard)
	if batchSize <= 0 {
		batchSize = defaultFilesPerShard
	}
	// The count bound gives the fewest shards a scan can produce. batchPaths
	// also splits a batch whose paths would overflow the Agent command budget,
	// so a scan may produce more, never fewer. Each shard holds at least one
	// path, so there are never more shards than paths. files == paths already
	// rules out a missing or duplicated shard. Capacity sharding changes the
	// batch size without rewriting FilesPerShard for the same reason.
	return shards >= 1+(paths-1)/batchSize && shards <= paths
}

func (collector *businessCollector) queues(ctx context.Context, transaction *store.BusinessObservationTx, budget *observability.DetailBudget, group func(string, string) *businessAggregate, regions map[string][2]float64, workers map[string]*model.Worker, remotes map[string]*model.Remote) error {
	cursor := "00000000-0000-0000-0000-000000000000"
	for {
		rows, err := transaction.Query(ctx, `SELECT queue.queue_id::text,queue.task_id,queue.queued_at,task.task_type,task.source_fs,task.destination_fs,
          COALESCE(src.params::jsonb->>'dm_region',''),COALESCE(dst.params::jsonb->>'dm_region','')
          FROM observation_queues queue JOIN tasks task ON task.id=queue.task_id LEFT JOIN remotes src ON src.name=split_part(task.source_fs,':',1) LEFT JOIN remotes dst ON dst.name=split_part(task.destination_fs,':',1)
          WHERE queue.queue_id>$1::uuid AND queue.closed_at IS NULL AND task.status='pending' AND queue.queued_at<=$2 ORDER BY queue.queue_id LIMIT 1000`, cursor, transaction.Now)
		if err != nil {
			return err
		}
		type queueRow struct {
			identity, taskID, taskType, source, destination, srcRegion, dstRegion string
			queued                                                                time.Time
		}
		page := []queueRow{}
		for rows.Next() {
			var entry queueRow
			if err := rows.Scan(&entry.identity, &entry.taskID, &entry.queued, &entry.taskType, &entry.source, &entry.destination, &entry.srcRegion, &entry.dstRegion); err != nil {
				rows.Close()
				return err
			}
			page = append(page, entry)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, entry := range page {
			identity, taskID, taskType, srcRegion, dstRegion, queued := entry.identity, entry.taskID, entry.taskType, entry.srcRegion, entry.dstRegion, entry.queued
			cursor = identity
			region := dstRegion
			if region == "" || taskType == "insight" {
				region = srcRegion
			}
			if taskType == "" {
				taskType = "sync"
			}
			aggregate := group(region, taskType)
			aggregate.due++
			task, err := transaction.Task(ctx, taskID)
			if err != nil {
				return err
			}
			_, reason, err := collector.server.Scheduler.ObserveSchedulingSnapshot(task, workers, remotes, nil)
			if err != nil {
				return err
			}
			if _, ok := regions[region]; !ok {
				regions[region] = [2]float64{}
			}
			metric := collector.metric("task_queue_wait_seconds", max(0, transaction.Now.Sub(queued).Seconds()), taskID, observability.TaskMetricURL(collector.publicURL, taskID), identity, region, taskType, srcRegion, dstRegion, task.Owner, task.OwnerDisplayName, reason, task.Name, string(task.Status))
			if err := budget.Add(observability.DetailGroup{Kind: "queue", Identity: identity, StartedAt: queued, Metrics: []prometheus.Metric{metric}}); err != nil {
				return err
			}
		}
		if len(page) < 1000 {
			return nil
		}
	}
}
