package observability

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func TestExecutionCheckpointFreezesUnknownGaps(t *testing.T) {
	base := time.Unix(1000, 0)
	checkpoint := ExecutionCheckpoint{}.Evaluate(base, 1, WorkObservation{Phase: "running", Observable: true})
	checkpoint = checkpoint.Evaluate(base.Add(10*time.Second), 1, WorkObservation{Phase: "running", Observable: true})
	if checkpoint.NoProgressSeconds != 10 {
		t.Fatal(checkpoint)
	}
	checkpoint = checkpoint.Evaluate(base.Add(20*time.Second), 2, WorkObservation{Phase: "running", Observable: true})
	if checkpoint.NoProgressSeconds != 10 {
		t.Fatal("lease gap accumulated")
	}
	checkpoint = checkpoint.Evaluate(base.Add(time.Minute), 2, WorkObservation{Phase: "running", Observable: true})
	if checkpoint.NoProgressSeconds != 10 {
		t.Fatal("long gap accumulated")
	}
	checkpoint = checkpoint.Evaluate(base.Add(70*time.Second), 2, WorkObservation{Phase: "running", UnobservableReason: "worker_disconnected"})
	checkpoint = checkpoint.Evaluate(base.Add(80*time.Second), 2, WorkObservation{Phase: "running", UnobservableReason: "shard_unknown"})
	if checkpoint.UnobservableSeconds != 10 || checkpoint.NoProgressSeconds != 10 {
		t.Fatal(checkpoint)
	}
	checkpoint = checkpoint.Evaluate(base.Add(90*time.Second), 2, WorkObservation{Phase: "running", DispatchWaiting: true})
	if checkpoint.UnobservableSeconds != 0 || checkpoint.NoProgressSeconds != 10 {
		t.Fatal(checkpoint)
	}
	checkpoint = checkpoint.Evaluate(base.Add(100*time.Second), 2, WorkObservation{Phase: "running", Observable: true, Progressed: true})
	if checkpoint.NoProgressSeconds != 0 {
		t.Fatal(checkpoint)
	}
}

func TestBusinessDetailBudgetBoundsAndReservations(t *testing.T) {
	budget := NewDetailBudget()
	descriptor := prometheus.NewDesc("test_detail", "test", []string{"identity"}, nil)
	for _, kind := range detailPriority {
		for index := 0; index < 25000; index++ {
			cost := 1
			if kind == "execution" {
				cost = 23
			}
			if kind == "shard" {
				cost = 2
			}
			group := DetailGroup{Kind: kind, Identity: fmt.Sprintf("%s-%06d", kind, index), StartedAt: time.Unix(int64(index), 0)}
			for part := 0; part < cost; part++ {
				group.Metrics = append(group.Metrics, prometheus.MustNewConstMetric(descriptor, prometheus.GaugeValue, 1, fmt.Sprintf("%s-%d", group.Identity, part)))
			}
			if err := budget.Add(group); err != nil {
				t.Fatal(err)
			}
		}
		if budget.retained[kind] > BusinessDetailLimit+23 {
			t.Fatalf("unbounded candidates: %d", budget.retained[kind])
		}
	}
	metrics, used, dropped := budget.Finish()
	if len(metrics) > BusinessDetailLimit {
		t.Fatalf("published %d", len(metrics))
	}
	for _, kind := range detailPriority {
		if used[kind] < BusinessDetailReservation-23 || used[kind]+dropped[kind] != budget.total[kind] {
			t.Fatalf("invalid budget for %s: used=%d dropped=%d", kind, used[kind], dropped[kind])
		}
	}
	if used["execution"]%23 != 0 || used["shard"]%2 != 0 {
		t.Fatal("partial detail group published")
	}
}

func TestBusinessPublicURL(t *testing.T) {
	for _, raw := range []string{"", "relative", "ftp://example.com", "https://user:pass@example.com", "https://example.com?q=x", "https://example.com#fragment", "https://example.com?"} {
		if _, err := NormalizePublicURL(raw); err == nil {
			t.Errorf("accepted %q", raw)
		}
	}
	base, err := NormalizePublicURL("https://example.com/base/")
	if err != nil {
		t.Fatal(err)
	}
	if actual := TaskMetricURL(base, "task /#?"); actual != "https://example.com/base/#/task/task%20%2F%23%3F" {
		t.Fatal(actual)
	}
}

func TestBusinessMetricContract(t *testing.T) {
	expected := []string{
		"tasks", "tasks_by_owner", "task_inventory_transferred_bytes",
		"rcd_oldest_unresolved_assignment_seconds",
		"region_due_tasks", "region_eligible_workers", "region_available_worker_slots", "task_executions", "task_recent_failures", "remote_sync_recent_failures", "task_active_shards", "task_active_max_execution_elapsed_seconds", "task_active_transfer_speed_unknown", "task_dispatch_waiting_executions", "task_canceling_executions", "task_queue_wait_seconds",
		"task_execution_elapsed_seconds", "task_execution_observable", "task_no_progress_observable_seconds", "task_execution_unobservable_seconds", "task_dispatch_wait_seconds", "task_shards", "task_progress_ratio", "task_bytes_transferred", "task_files_transferred", "task_total_known", "task_files_total", "task_bytes_total", "task_execution_failure_timestamp_seconds", "remote_sync_failure_timestamp_seconds", "task_executions_total", "remote_sync_total",
		"worker_transfer_speed_bytes_per_second", "worker_transfer_speed_observable", "worker_transferring_shards", "task_transfer_speed_bytes_per_second", "task_transfer_speed_observable", "shard_transfer_speed_bytes_per_second", "shard_transfer_speed_observable", "shard_bytes_transferred", "business_metrics_detail_series", "business_metrics_detail_series_dropped",
		"insight_attrs_lines", "insight_attrs_hash_bytes", "insight_attrs_hash_errors", "insight_attrs_skipped", "insight_attrs_archive_failures",
	}
	definitions := map[string]BusinessMetricDefinition{}
	for _, definition := range BusinessMetricDefinitions() {
		if _, exists := definitions[definition.Name]; exists {
			t.Fatalf("duplicate %s", definition.Name)
		}
		definitions[definition.Name] = definition
		if definition.Help == "" {
			t.Fatalf("missing HELP %s", definition.Name)
		}
	}
	if len(definitions) != len(expected) {
		t.Fatalf("metric count got %d want %d", len(definitions), len(expected))
	}
	for _, name := range expected {
		if _, ok := definitions["dataflux_"+name]; !ok {
			t.Errorf("missing %s", name)
		}
	}
	inventoryBytes := definitions["dataflux_task_inventory_transferred_bytes"]
	if inventoryBytes.Type != prometheus.GaugeValue || fmt.Sprint(inventoryBytes.Labels) != "[region task_type status]" {
		t.Fatalf("unexpected inventory byte contract: %+v", inventoryBytes)
	}
	for _, name := range []string{"task_execution_elapsed_seconds", "shard_transfer_speed_bytes_per_second"} {
		labels := map[string]bool{}
		for _, label := range definitions["dataflux_"+name].Labels {
			labels[label] = true
		}
		for _, label := range []string{"task_id", "task_url", "execution_id", "region", "task_type", "source_region", "destination_region", "owner", "owner_display_name"} {
			if !labels[label] {
				t.Errorf("%s missing %s", name, label)
			}
		}
	}
	for _, name := range []string{"tasks_by_owner", "task_queue_wait_seconds", "task_execution_failure_timestamp_seconds"} {
		labels := map[string]bool{}
		for _, label := range definitions["dataflux_"+name].Labels {
			labels[label] = true
		}
		if !labels["owner"] || !labels["owner_display_name"] {
			t.Errorf("%s missing creator labels", name)
		}
	}
	for _, name := range []string{"task_queue_wait_seconds", "task_execution_observable"} {
		labels := map[string]bool{}
		for _, label := range definitions["dataflux_"+name].Labels {
			labels[label] = true
		}
		if !labels["task_name"] || !labels["status"] {
			t.Errorf("%s missing task identity labels", name)
		}
	}
}

func TestBusinessExporterFailureAndGeneration(t *testing.T) {
	descriptor := prometheus.NewDesc("test_business", "test", nil, nil)
	exporter := NewBusinessExporter([]*prometheus.Desc{descriptor})
	exporter.ctx = context.Background()
	exporter.generation = 1
	exporter.source = func(context.Context) (BusinessSnapshot, error) {
		return BusinessSnapshot{Metrics: []prometheus.Metric{prometheus.MustNewConstMetric(descriptor, prometheus.GaugeValue, 7)}, Dropped: 3}, nil
	}
	exporter.refresh(context.Background(), 1)
	if len(exporter.snapshot.metrics) != 1 || exporter.dropped != 3 {
		t.Fatal("snapshot not published")
	}
	if !exporter.valid {
		t.Fatal("successful business snapshot is invalid")
	}
	success := exporter.snapshot.lastSuccess
	exporter.source = func(context.Context) (BusinessSnapshot, error) { return BusinessSnapshot{}, errors.New("failed") }
	exporter.refresh(context.Background(), 1)
	if exporter.snapshot.lastSuccess != success || len(exporter.snapshot.metrics) != 1 || exporter.snapshot.errors != 1 {
		t.Fatal("failure replaced snapshot")
	}
	if exporter.valid {
		t.Fatal("failed business observation retained validity")
	}
	exporter.Stop()
	exporter.refresh(context.Background(), 1)
	if len(exporter.snapshot.metrics) != 0 || exporter.snapshot.lastSuccess != 0 {
		t.Fatal("old generation revived snapshot")
	}
	exporter.ctx = context.Background()
	exporter.source = func(context.Context) (BusinessSnapshot, error) { return BusinessSnapshot{}, nil }
	exporter.refresh(context.Background(), exporter.generation)
	if exporter.snapshot.lastSuccess == 0 || len(exporter.snapshot.metrics) != 0 {
		t.Fatal("empty success not published")
	}
}

func TestBusinessInvalidityDoesNotSuppressWorkerMetrics(t *testing.T) {
	exporter := newTestExporter(func(context.Context) ([]prometheus.Metric, error) {
		return []prometheus.Metric{prometheus.MustNewConstMetric(testWorkerDesc, prometheus.GaugeValue, 12)}, nil
	}, nil)
	ctx, generation := activateTestExporter(t, exporter)
	exporter.refreshWorker(ctx, generation)
	business := NewBusinessExporter(nil)
	exporter.RegisterBusiness(business)
	business.ctx = context.Background()
	business.source = func(context.Context) (BusinessSnapshot, error) { return BusinessSnapshot{}, nil }
	business.refresh(context.Background(), business.generation)
	if testGauge(gatherTestMetrics(t, exporter), "dataflux_business_observation_valid", "") != 1 {
		t.Fatal("valid business snapshot was not exported")
	}
	business.source = func(context.Context) (BusinessSnapshot, error) {
		return BusinessSnapshot{}, errors.New("projection behind")
	}
	business.refresh(context.Background(), business.generation)
	families := gatherTestMetrics(t, exporter)
	if testGauge(families, "dataflux_business_observation_valid", "") != 0 || testGauge(families, "test_worker_value", "") != 12 {
		t.Fatal("invalid business observations affected independent worker metrics")
	}
}
