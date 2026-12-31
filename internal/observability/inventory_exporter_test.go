package observability

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func TestInventoryExporterIsolationAndRecovery(t *testing.T) {
	exporter := newTestExporter(nil, nil)
	business := NewBusinessExporter(nil)
	exporter.RegisterBusiness(business)
	descriptor := prometheus.NewDesc("test_inventory_value", "test", nil, nil)
	inventory := NewTaskInventoryExporter([]*prometheus.Desc{descriptor})
	exporter.RegisterInventory(inventory)
	if inventory.interval != time.Minute || inventory.timeout != 5*time.Second || business.interval != 10*time.Second {
		t.Fatal("unexpected independent collection budgets")
	}
	business.ctx = context.Background()
	business.source = func(context.Context) (BusinessSnapshot, error) { return BusinessSnapshot{}, nil }
	business.refresh(business.ctx, business.generation)
	inventory.ctx = context.Background()
	inventory.source = func(context.Context) (BusinessSnapshot, error) {
		return BusinessSnapshot{Metrics: []prometheus.Metric{prometheus.MustNewConstMetric(descriptor, prometheus.GaugeValue, 5)}}, nil
	}
	inventory.refresh(inventory.ctx, inventory.generation)
	success := inventory.snapshot.lastSuccess
	inventory.source = func(context.Context) (BusinessSnapshot, error) {
		return BusinessSnapshot{}, errors.New("inventory failed")
	}
	inventory.refresh(inventory.ctx, inventory.generation)
	families := gatherTestMetrics(t, exporter)
	if testGauge(families, "dataflux_business_observation_valid", "") != 1 || testGauge(families, "dataflux_task_inventory_valid", "") != 0 || testGauge(families, "test_inventory_value", "") != 5 {
		t.Fatal("inventory failure altered business validity or lost last successful snapshot")
	}
	if inventory.snapshot.lastSuccess != success || inventory.snapshot.errors != 1 {
		t.Fatal("failure refreshed inventory timestamp")
	}
	business.source = func(context.Context) (BusinessSnapshot, error) {
		return BusinessSnapshot{}, errors.New("projector behind")
	}
	business.refresh(business.ctx, business.generation)
	inventory.source = func(context.Context) (BusinessSnapshot, error) { return BusinessSnapshot{}, nil }
	inventory.refresh(inventory.ctx, inventory.generation)
	families = gatherTestMetrics(t, exporter)
	if testGauge(families, "dataflux_business_observation_valid", "") != 0 || testGauge(families, "dataflux_task_inventory_valid", "") != 1 || families["test_inventory_value"] != nil {
		t.Fatal("inventory cannot recover independently or empty inventory retained stale samples")
	}
	inventory.timeout = time.Millisecond
	inventory.source = func(ctx context.Context) (BusinessSnapshot, error) {
		<-ctx.Done()
		return BusinessSnapshot{}, ctx.Err()
	}
	inventory.refresh(inventory.ctx, inventory.generation)
	if inventory.valid || inventory.snapshot.errors != 2 {
		t.Fatal("inventory timeout did not invalidate latest collection")
	}
	inventory.Stop()
	families = gatherTestMetrics(t, exporter)
	if testGauge(families, "dataflux_metrics_collector_enabled", "task_inventory") != 0 || testGauge(families, "dataflux_metrics_snapshot_last_success_timestamp_seconds", "task_inventory") != 0 {
		t.Fatal("stopped inventory retained enabled/fresh state")
	}
}

func TestInventoryExporterDiscardsOldGeneration(t *testing.T) {
	exporter := NewTaskInventoryExporter(nil)
	started, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	exporter.ctx = context.Background()
	exporter.source = func(context.Context) (BusinessSnapshot, error) {
		close(started)
		<-release
		return BusinessSnapshot{}, nil
	}
	go func() {
		exporter.refresh(context.Background(), 0)
		close(finished)
	}()
	<-started
	exporter.Stop()
	close(release)
	<-finished
	if exporter.valid || exporter.snapshot.lastSuccess != 0 {
		t.Fatal("old generation published after lease loss")
	}
}
