package observability

import (
	"fmt"
	"math"
	"net/url"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
)

type BusinessMetricDefinition struct {
	Name   string
	Help   string
	Labels []string
	Type   prometheus.ValueType
}

var ExecutionDurationBuckets = []float64{10, 30, 60, 120, 300, 600, 1800, 3600, 7200, 14400, 28800, 86400}

func BusinessMetricDefinitions() []BusinessMetricDefinition {
	var definitions []BusinessMetricDefinition
	add := func(name, help string, kind prometheus.ValueType, labels ...string) {
		definitions = append(definitions, BusinessMetricDefinition{Name: "dataflux_" + name, Help: help, Type: kind, Labels: append([]string(nil), labels...)})
	}
	region := []string{"region", "task_type"}
	task := []string{"task_id", "task_url", "execution_id", "region", "task_type", "source_region", "destination_region", "owner", "owner_display_name"}
	add("tasks", "Current task records by stored status, including future scheduled and retained terminal tasks; not execution count.", prometheus.GaugeValue, "region", "task_type", "status")
	add("task_inventory_transferred_bytes", "Persisted logical bytes for retained tasks: shard aggregate when shards exist, otherwise latest task result; excludes insight scan bytes, can decrease on retry or deletion, not lifetime traffic.", prometheus.GaugeValue, "region", "task_type", "status")
	add("tasks_by_owner", "Current task records by creator, including all stored statuses; independent of detail quotas.", prometheus.GaugeValue, "region", "task_type", "owner", "owner_display_name")
	for _, item := range []struct{ name, help string }{
		{"region_due_tasks", "Due tasks waiting to start, before detail truncation."},
		{"task_recent_failures", "Failed executions within the last 24 hours, before detail truncation."},
		{"task_active_shards", "Logical shards belonging to importing or running executions."},
		{"task_active_max_execution_elapsed_seconds", "Longest active execution elapsed time; zero when no execution exists."},
		{"task_active_transfer_speed_unknown", "Active executions whose complete transfer speed is not observable."},
		{"task_dispatch_waiting_executions", "Running executions whose remaining shards are all pending."},
		{"task_canceling_executions", "Canceling or deleting executions with active attempts."},
	} {
		add(item.name, item.help, prometheus.GaugeValue, region...)
	}
	add("task_executions", "Current execution count before detail truncation.", prometheus.GaugeValue, append(append([]string(nil), region...), "state")...)
	add("region_eligible_workers", "Connected healthy scheduling-enabled workers in the region.", prometheus.GaugeValue, "region")
	add("region_available_worker_slots", "Available basic shard slots in the region.", prometheus.GaugeValue, "region")
	add("rcd_oldest_unresolved_assignment_seconds", "Seconds since attempt creation for the oldest held rcd assignment whose shard or attempt is unknown, or whose attempt is cancel_requested without a job ID. Zero if none.", prometheus.GaugeValue)
	add("remote_sync_recent_failures", "Remote synchronizations failed within the last 24 hours.", prometheus.GaugeValue, "region")
	// Data-insight export attribute artifacts. These are aggregates over
	// completed export manifests, not per-task series: the per-task counters
	// live on the task record (attrs_lines, hash_bytes, ...).
	for _, item := range []struct{ name, help string }{
		{"insight_attrs_lines", "Data rows written to attribute manifests by completed export tasks."},
		{"insight_attrs_hash_bytes", "Bytes read while hashing attribute manifests by completed export tasks."},
		{"insight_attrs_hash_errors", "Files whose content could not be hashed while building attribute manifests."},
		{"insight_attrs_skipped", "Entries rejected by the source-root prefix check while building attribute manifests."},
		{"insight_attrs_archive_failures", "Attribute manifests whose archive to object storage failed."},
	} {
		add(item.name, item.help, prometheus.GaugeValue, "region")
	}
	add("task_queue_wait_seconds", "Elapsed time of the current durable due queue entry, with current task name and stored status.", prometheus.GaugeValue, "task_id", "task_url", "queue_id", "region", "task_type", "source_region", "destination_region", "owner", "owner_display_name", "reason", "task_name", "status")
	for _, item := range []struct{ name, help string }{
		{"task_execution_elapsed_seconds", "Elapsed wall time since the logical execution started."},
		{"task_progress_ratio", "Canonical current execution progress in [0,1]."},
		{"task_files_transferred", "Completed logical file work for the current execution, not cumulative retry traffic."},
		{"task_bytes_transferred", "Completed logical byte work for the current execution, not cumulative retry traffic."},
		{"task_files_total", "Exact file total, omitted when unknown or inapplicable; this is a gauge."},
		{"task_bytes_total", "Exact byte total, omitted when unknown or inapplicable; this is a gauge."},
		{"task_transfer_speed_bytes_per_second", "Sum of all active shard speeds, omitted unless every required shard is observable."},
		{"task_transfer_speed_observable", "Whether the complete current execution transfer speed is observable."},
	} {
		add(item.name, item.help, prometheus.GaugeValue, task...)
	}
	for _, item := range []struct{ name, help, extra string }{
		{"task_shards", "Logical shard count by lifecycle state, including terminal shards of active executions.", "state"},
		{"task_total_known", "Whether an exact current execution denominator is available.", "unit"},
		{"task_dispatch_wait_seconds", "Elapsed durable dispatch wait; reason changes do not reset time.", "reason"},
		{"task_execution_unobservable_seconds", "Confirmed accumulated time without observable work or terminal convergence.", "reason"},
		{"task_no_progress_observable_seconds", "Confirmed observable duration without useful progress; unknown gaps are frozen.", "phase"},
		{"task_execution_failure_timestamp_seconds", "Immutable terminal failure time, retained for 24 hours.", "phase"},
	} {
		add(item.name, item.help, prometheus.GaugeValue, append(append([]string(nil), task...), item.extra)...)
	}
	add("task_execution_observable", "Whether at least one remaining execution unit can be observed, with current task name and stored status.", prometheus.GaugeValue, append(append([]string(nil), task...), "phase", "reason", "task_name", "status")...)
	add("task_executions_total", "Durable number of terminal logical executions, deduplicated by execution identity.", prometheus.CounterValue, "region", "task_type", "result")
	add("remote_sync_total", "Durable number of terminal remote synchronizations, deduplicated by sync identity.", prometheus.CounterValue, "region", "result")
	add("remote_sync_failure_timestamp_seconds", "Immutable remote synchronization failure time retained for 24 hours.", prometheus.GaugeValue, "remote_id", "sync_id", "region")
	add("worker_transfer_speed_bytes_per_second", "Complete active DataFlux transfer speed on this worker, including attempts still canceling or deleting, not interface traffic.", prometheus.GaugeValue, "worker_id", "region")
	add("worker_transfer_speed_observable", "Whether every required active transfer on this connected worker, including attempts still canceling or deleting, has a valid speed.", prometheus.GaugeValue, "worker_id", "region")
	add("worker_transferring_shards", "Distinct transfer shards with running, cancel_requested or stopping attempts on this worker, including attempts of ended executions; not proof of current byte movement.", prometheus.GaugeValue, "worker_id", "region")
	shard := append(append([]string(nil), task...), "shard_id", "attempt_id", "worker_id")
	add("shard_bytes_transferred", "Completed logical bytes reported by the current shard attempt in its latest fresh progress sample.", prometheus.GaugeValue, shard...)
	add("shard_transfer_speed_bytes_per_second", "Latest valid live speed of the current shard attempt.", prometheus.GaugeValue, shard...)
	add("shard_transfer_speed_observable", "Whether the current shard attempt has fresh valid live speed.", prometheus.GaugeValue, shard...)
	add("business_metrics_detail_series", "Number of published detail samples by quota kind.", prometheus.GaugeValue, "kind")
	add("business_metrics_detail_series_dropped", "Number of omitted detail samples in the current successful snapshot.", prometheus.GaugeValue, "kind")
	return definitions
}

func NormalizePublicURL(raw string) (string, error) {
	parsed, err := url.Parse(raw)
	if err != nil || parsed == nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Hostname() == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || strings.Contains(raw, "#") {
		return "", fmt.Errorf("public_url must be an absolute HTTP(S) URL without credentials, query or fragment")
	}
	return strings.TrimRight(parsed.String(), "/"), nil
}

func TaskMetricURL(publicURL, taskID string) string {
	return publicURL + "/#/task/" + url.PathEscape(taskID)
}

func WorkerMetricURL(publicURL, workerID string) string {
	return publicURL + "/#/workers/" + url.PathEscape(workerID)
}

func ValidMetricNumber(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0) && value >= 0
}
