package api

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/observability"
	"github.com/microyahoo/dataflux/internal/store"
	"github.com/prometheus/client_golang/prometheus"
)

type businessCollector struct {
	server      *Server
	publicURL   string
	speedMaxAge time.Duration
	definitions map[string]observability.BusinessMetricDefinition
	descriptors map[string]*prometheus.Desc
	duration    *prometheus.Desc
}

func newBusinessCollector(server *Server, publicURL string, maxAge time.Duration) *businessCollector {
	collector := &businessCollector{server: server, publicURL: publicURL, speedMaxAge: maxAge, definitions: map[string]observability.BusinessMetricDefinition{}, descriptors: map[string]*prometheus.Desc{}}
	for _, definition := range observability.BusinessMetricDefinitions() {
		collector.definitions[definition.Name] = definition
		collector.descriptors[definition.Name] = prometheus.NewDesc(definition.Name, definition.Help, definition.Labels, nil)
	}
	collector.duration = prometheus.NewDesc("dataflux_task_execution_duration_seconds", "Durable terminal execution duration, observed once per execution.", []string{"region", "task_type", "result"}, nil)
	return collector
}

func (collector *businessCollector) metric(name string, value float64, labels ...string) prometheus.Metric {
	name = "dataflux_" + name
	return prometheus.MustNewConstMetric(collector.descriptors[name], collector.definitions[name].Type, value, labels...)
}

type businessWorkerSpeed struct {
	speed      float64
	observable bool
	region     string
	shards     map[string]struct{}
}
type businessGroup struct{ region, taskType string }
type businessAggregate struct {
	states                                                          map[string]float64
	failures, shards, maxElapsed, unknown, dispatch, canceling, due float64
}

func (collector *businessCollector) collect(ctx context.Context, lease store.SchedulerLease) (observability.BusinessSnapshot, error) {
	reader, ok := collector.server.Store.(interface {
		ObserveBusiness(context.Context, store.SchedulerLease, func(*store.BusinessObservationTx) error) error
	})
	if !ok {
		return observability.BusinessSnapshot{}, fmt.Errorf("business observation requires a transactional PostgreSQL store")
	}
	var result observability.BusinessSnapshot
	err := reader.ObserveBusiness(ctx, lease, func(transaction *store.BusinessObservationTx) error {
		result = observability.BusinessSnapshot{}
		// Diagnostic gate: a failure drops this sample (the exporter marks it
		// invalid). The grace only controls the log level; the root fix is a
		// scan_id watermark, not a larger grace.
		if err := transaction.RequireProjected(ctx, observability.ProjectionDeferredGrace); err != nil {
			return logging.WithErrorStage("projection_consistency", err)
		}
		budget := observability.NewDetailBudget()
		groups := map[businessGroup]*businessAggregate{}
		group := func(region, taskType string) *businessAggregate {
			key := businessGroup{region, taskType}
			if groups[key] == nil {
				groups[key] = &businessAggregate{states: map[string]float64{}}
			}
			return groups[key]
		}
		workers := map[string]*model.Worker{}
		speeds := map[string]*businessWorkerSpeed{}
		regions := map[string][2]float64{}
		for _, region := range builtInRegions {
			regions[region.Code] = [2]float64{}
		}
		rows, err := transaction.Query(ctx, `SELECT id,region,connection_state,scheduling_state,health_state,scheduling_disabled,max_shards,active_shards,connection_id,local_mount_points,local_mount_checked_at,local_mount_check_error FROM workers WHERE deleted_at IS NULL`)
		if err != nil {
			return logging.WithErrorStage("workers", err)
		}
		for rows.Next() {
			worker := &model.Worker{}
			var mounts []byte
			if err := rows.Scan(&worker.ID, &worker.Region, &worker.ConnectionState, &worker.SchedulingState, &worker.HealthState, &worker.SchedulingDisabled, &worker.MaxShards, &worker.ActiveShards, &worker.ConnectionID, &mounts, &worker.LocalMountCheckedAt, &worker.LocalMountCheckError); err != nil {
				rows.Close()
				return logging.WithErrorStage("workers", err)
			}
			if err := json.Unmarshal(mounts, &worker.LocalMountPoints); err != nil {
				rows.Close()
				return logging.WithErrorStage("worker_mounts", err)
			}
			workers[worker.ID] = worker
			speeds[worker.ID] = &businessWorkerSpeed{region: worker.Region, observable: worker.ConnectionState == "connected", shards: map[string]struct{}{}}
			capacity := regions[worker.Region]
			if worker.ConnectionState == "connected" && worker.SchedulingState == "enabled" && worker.HealthState == "healthy" && !worker.SchedulingDisabled {
				capacity[0]++
				capacity[1] += float64(max(0, collector.server.Scheduler.ObservationWorkerLimit(worker)-worker.ActiveShards))
			}
			regions[worker.Region] = capacity
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return logging.WithErrorStage("workers", err)
		}
		remotes := map[string]*model.Remote{}
		rows, err = transaction.Query(ctx, `SELECT id,name,type,jsonb_build_object('dm_region',COALESCE(params::jsonb->>'dm_region',''),'sftp_enabled',COALESCE(params::jsonb->>'sftp_enabled',''),'root',COALESCE(params::jsonb->>'root','')),mount_points,updated_at FROM remotes`)
		if err != nil {
			return logging.WithErrorStage("remotes", err)
		}
		for rows.Next() {
			remote := &model.Remote{}
			var params, mounts []byte
			if err := rows.Scan(&remote.ID, &remote.Name, &remote.Type, &params, &mounts, &remote.UpdatedAt); err != nil {
				rows.Close()
				return logging.WithErrorStage("remotes", err)
			}
			if err := json.Unmarshal(params, &remote.Params); err != nil {
				rows.Close()
				return logging.WithErrorStage("remote_params", err)
			}
			if err := json.Unmarshal(mounts, &remote.MountPoints); err != nil {
				rows.Close()
				return logging.WithErrorStage("remote_mounts", err)
			}
			remotes[remote.Name] = remote
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return logging.WithErrorStage("remotes", err)
		}
		rows, err = transaction.Query(ctx, `SELECT code FROM custom_regions`)
		if err != nil {
			return logging.WithErrorStage("regions", err)
		}
		for rows.Next() {
			var region string
			if err := rows.Scan(&region); err != nil {
				rows.Close()
				return logging.WithErrorStage("regions", err)
			}
			if _, ok := regions[region]; !ok {
				regions[region] = [2]float64{}
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return logging.WithErrorStage("regions", err)
		}
		if err := transaction.Executions(ctx, func(execution store.BusinessObservation) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			aggregate := group(execution.Region, execution.TaskType)
			if _, ok := regions[execution.Region]; !ok {
				regions[execution.Region] = [2]float64{}
			}
			labels := []string{execution.TaskID, observability.TaskMetricURL(collector.publicURL, execution.TaskID), execution.ExecutionID, execution.Region, execution.TaskType, execution.SourceRegion, execution.DestinationRegion, execution.Owner, execution.OwnerDisplayName}
			if execution.EndedAt != nil {
				aggregate.failures++
				phase := businessFailurePhase(execution)
				return budget.Add(observability.DetailGroup{Kind: "task_failure", Identity: execution.ExecutionID, StartedAt: *execution.EndedAt, Metrics: []prometheus.Metric{collector.metric("task_execution_failure_timestamp_seconds", float64(execution.EndedAt.UnixNano())/1e9, append(labels, phase)...)}})
			}
			aggregate.states[execution.Phase]++
			if execution.Phase == "canceling" || execution.Phase == "deleting" {
				rows, err := transaction.Query(ctx, `SELECT EXISTS(SELECT 1 FROM shard_attempts attempt JOIN shards shard ON shard.id=attempt.shard_id WHERE shard.task_id=$1 AND attempt.status IN ('assigned','starting','running','cancel_requested','stopping','unknown'))`, execution.TaskID)
				if err != nil {
					return err
				}
				var active bool
				if rows.Next() {
					err = rows.Scan(&active)
				}
				rows.Close()
				if err != nil {
					return err
				}
				if err = rows.Err(); err != nil {
					return err
				}
				if active {
					aggregate.canceling++
				}
				return nil
			}
			return collector.execution(ctx, transaction, execution, labels, aggregate, workers, budget, remotes)
		}); err != nil {
			return logging.WithErrorStage("executions", err)
		}
		if err := collector.queues(ctx, transaction, budget, group, regions, workers, remotes); err != nil {
			return logging.WithErrorStage("queues", err)
		}
		unresolved, err := transaction.OldestUnresolvedRCDAssignmentAge(ctx)
		if err != nil {
			return logging.WithErrorStage("rcd_assignments", err)
		}
		result.Metrics = append(result.Metrics, collector.metric("rcd_oldest_unresolved_assignment_seconds", unresolved))
		for region, capacity := range regions {
			result.Metrics = append(result.Metrics, collector.metric("region_eligible_workers", capacity[0], region), collector.metric("region_available_worker_slots", capacity[1], region))
			for _, taskType := range []string{"sync", "landing", "warmup", "insight"} {
				group(region, taskType)
			}
		}
		for key, aggregate := range groups {
			for _, state := range []string{"importing", "running", "canceling", "deleting"} {
				result.Metrics = append(result.Metrics, collector.metric("task_executions", aggregate.states[state], key.region, key.taskType, state))
			}
			for name, value := range map[string]float64{"region_due_tasks": aggregate.due, "task_recent_failures": aggregate.failures, "task_active_shards": aggregate.shards, "task_active_max_execution_elapsed_seconds": aggregate.maxElapsed, "task_active_transfer_speed_unknown": aggregate.unknown, "task_dispatch_waiting_executions": aggregate.dispatch, "task_canceling_executions": aggregate.canceling} {
				result.Metrics = append(result.Metrics, collector.metric(name, value, key.region, key.taskType))
			}
		}
		if err := collector.workerSpeeds(ctx, transaction, workers, speeds); err != nil {
			return logging.WithErrorStage("worker_speeds", err)
		}
		for identity, speed := range speeds {
			result.Metrics = append(result.Metrics, collector.metric("worker_transferring_shards", float64(len(speed.shards)), identity, speed.region))
			result.Metrics = append(result.Metrics, collector.metric("worker_transfer_speed_observable", metricBool(speed.observable), identity, speed.region))
			if speed.observable {
				result.Metrics = append(result.Metrics, collector.metric("worker_transfer_speed_bytes_per_second", speed.speed, identity, speed.region))
			}
		}
		if err := collector.results(ctx, transaction, &result, budget, regions); err != nil {
			return logging.WithErrorStage("results", err)
		}
		details, used, dropped := budget.Finish()
		result.Metrics = append(result.Metrics, details...)
		for _, kind := range []string{"queue", "execution", "shard", "task_failure", "remote_failure"} {
			result.Metrics = append(result.Metrics, collector.metric("business_metrics_detail_series", float64(used[kind]), kind), collector.metric("business_metrics_detail_series_dropped", float64(dropped[kind]), kind))
			result.Dropped += dropped[kind]
		}
		return nil
	})
	return result, logging.WithErrorStage("business_snapshot", err)
}

func businessFailurePhase(execution store.BusinessObservation) string {
	if execution.Phase != "running" {
		return execution.Phase
	}
	checkpoint := execution.Checkpoint
	if execution.PhaseStartedAt != nil && !checkpoint.LastEvaluatedAt.Before(*execution.PhaseStartedAt) &&
		(checkpoint.Phase == "transferring" || checkpoint.Phase == "verifying") {
		return checkpoint.Phase
	}
	return "transferring"
}

func (collector *businessCollector) results(ctx context.Context, transaction *store.BusinessObservationTx, result *observability.BusinessSnapshot, budget *observability.DetailBudget, regions map[string][2]float64) error {
	seen := map[[4]string]bool{}
	rows, err := transaction.Query(ctx, `SELECT kind,region,task_type,result,count,duration_count,duration_sum,duration_buckets FROM observation_results`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var kind, region, taskType, outcome string
		var count, durationCount uint64
		var seconds float64
		var counts []int64
		if err := rows.Scan(&kind, &region, &taskType, &outcome, &count, &durationCount, &seconds, &counts); err != nil {
			rows.Close()
			return err
		}
		seen[[4]string{kind, region, taskType, outcome}] = true
		if kind == "remote" {
			result.Metrics = append(result.Metrics, collector.metric("remote_sync_total", float64(count), region, outcome))
			continue
		}
		result.Metrics = append(result.Metrics, collector.metric("task_executions_total", float64(count), region, taskType, outcome))
		buckets := map[float64]uint64{}
		for index, boundary := range observability.ExecutionDurationBuckets {
			buckets[boundary] = uint64(counts[index])
		}
		result.Metrics = append(result.Metrics, prometheus.MustNewConstHistogram(collector.duration, durationCount, seconds, buckets, region, taskType, outcome))
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for region := range regions {
		for _, outcome := range []string{"success", "failed", "canceled"} {
			if !seen[[4]string{"remote", region, "", outcome}] {
				result.Metrics = append(result.Metrics, collector.metric("remote_sync_total", 0, region, outcome))
			}
			for _, taskType := range []string{"sync", "landing", "warmup", "insight"} {
				if !seen[[4]string{"task", region, taskType, outcome}] {
					buckets := map[float64]uint64{}
					for _, boundary := range observability.ExecutionDurationBuckets {
						buckets[boundary] = 0
					}
					result.Metrics = append(result.Metrics, collector.metric("task_executions_total", 0, region, taskType, outcome), prometheus.MustNewConstHistogram(collector.duration, 0, 0, buckets, region, taskType, outcome))
				}
			}
		}
	}
	failures := map[string]float64{}
	for region := range regions {
		failures[region] = 0
	}
	cursor := ""
	for {
		rows, err := transaction.Query(ctx, `SELECT sync_id,remote_id,region,ended_at FROM observation_remote_syncs WHERE sync_id>$1 AND result='failed' AND ended_at>$2 ORDER BY sync_id LIMIT 1000`, cursor, transaction.Now.Add(-24*time.Hour))
		if err != nil {
			return err
		}
		count := 0
		for rows.Next() {
			var identity, remote, region string
			var ended time.Time
			if err := rows.Scan(&identity, &remote, &region, &ended); err != nil {
				rows.Close()
				return err
			}
			cursor = identity
			count++
			failures[region]++
			if err := budget.Add(observability.DetailGroup{Kind: "remote_failure", Identity: identity, StartedAt: ended, Metrics: []prometheus.Metric{collector.metric("remote_sync_failure_timestamp_seconds", float64(ended.UnixNano())/1e9, remote, identity, region)}}); err != nil {
				rows.Close()
				return err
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
	for region, count := range failures {
		result.Metrics = append(result.Metrics, collector.metric("remote_sync_recent_failures", count, region))
	}
	collector.insightAttrsMetrics(result, regions)
	return nil
}

// insightAttrsMetrics aggregates the data-insight attribute counters across
// completed export manifests, keyed by region.
//
// These are gauges over current task records (matching the rest of the business
// collector), not monotonic counters: deleting a task legitimately lowers them.
func (collector *businessCollector) insightAttrsMetrics(result *observability.BusinessSnapshot, regions map[string][2]float64) {
	type aggregate struct {
		lines, hashBytes, hashErrors, skipped, archiveFailures float64
	}
	byRegion := map[string]*aggregate{}
	for region := range regions {
		byRegion[region] = &aggregate{}
	}
	for _, task := range collector.server.Store.ListDiffManifestTasks() {
		if task == nil || task.AttrsPath == "" {
			continue
		}
		region := strings.TrimSpace(task.SourceRegion)
		if region == "" {
			region = "unknown"
		}
		agg := byRegion[region]
		if agg == nil {
			agg = &aggregate{}
			byRegion[region] = agg
		}
		agg.lines += float64(task.AttrsLines)
		agg.hashBytes += float64(task.HashBytes)
		agg.hashErrors += float64(task.HashErrors)
		agg.skipped += float64(task.AttrsSkipped)
		if task.AttrsDownloadStatus == model.ManifestDownloadFailed {
			agg.archiveFailures++
		}
	}
	for region, agg := range byRegion {
		result.Metrics = append(result.Metrics,
			collector.metric("insight_attrs_lines", agg.lines, region),
			collector.metric("insight_attrs_hash_bytes", agg.hashBytes, region),
			collector.metric("insight_attrs_hash_errors", agg.hashErrors, region),
			collector.metric("insight_attrs_skipped", agg.skipped, region),
			collector.metric("insight_attrs_archive_failures", agg.archiveFailures, region),
		)
	}
}

func elapsed(now time.Time, started *time.Time) float64 {
	if started == nil {
		return 0
	}
	return math.Max(0, now.Sub(*started).Seconds())
}
