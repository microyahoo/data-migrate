package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	prommodel "github.com/prometheus/common/model"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func scrapeMetrics(t *testing.T, server *Server) map[string]*dto.MetricFamily {
	t.Helper()
	response := httptest.NewRecorder()
	server.MetricsHandler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("scrape status=%d body=%s", response.Code, response.Body.String())
	}
	parser := expfmt.NewTextParser(prommodel.LegacyValidation)
	families, err := parser.TextToMetricFamilies(strings.NewReader(response.Body.String()))
	if err != nil {
		t.Fatal(err)
	}
	return families
}

func findMetric(family *dto.MetricFamily, labels map[string]string) *dto.Metric {
	for _, metric := range family.GetMetric() {
		actual := make(map[string]string)
		for _, label := range metric.GetLabel() {
			actual[label.GetName()] = label.GetValue()
		}
		if reflect.DeepEqual(actual, labels) {
			return metric
		}
	}
	return nil
}

func requireMetricGauge(t *testing.T, families map[string]*dto.MetricFamily, name string, labels map[string]string, expected float64) {
	t.Helper()
	family := families[name]
	metric := findMetric(family, labels)
	if family.GetType() != dto.MetricType_GAUGE || family.GetHelp() == "" || metric == nil || metric.GetGauge().GetValue() != expected {
		t.Fatalf("metric %s labels=%v expected=%g got=%v", name, labels, expected, metric)
	}
}

func startWorkerMetrics(t *testing.T, server *Server) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	server.StartMetrics(ctx, true)
	t.Cleanup(func() { cancel(); server.StopMetrics() })
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		metric := findMetric(scrapeMetrics(t, server)["dataflux_metrics_snapshot_last_success_timestamp_seconds"], map[string]string{"collector": "worker"})
		if metric.GetGauge().GetValue() > 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("worker metrics did not publish their first snapshot")
}

type observedWorkerStore struct {
	*store.Memory
	reads atomic.Int64
}

func (metadata *observedWorkerStore) ListWorkers() []*model.Worker {
	panic("scrape must not use the legacy worker reader")
}

func (metadata *observedWorkerStore) ListWorkersContext(ctx context.Context) ([]*model.Worker, error) {
	metadata.reads.Add(1)
	return metadata.Memory.ListWorkersContext(ctx)
}

func TestMetricsScrapeUsesOnlyPublishedSnapshot(t *testing.T) {
	metadata := &observedWorkerStore{Memory: store.NewMemory()}
	if err := metadata.RegisterWorker(&model.Worker{ID: "snapshot-worker", Region: "test"}); err != nil {
		t.Fatal(err)
	}
	server := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	initial := scrapeMetrics(t, server)
	if initial["dataflux_worker_connected"] != nil || metadata.reads.Load() != 0 {
		t.Fatal("initial scrape read storage or fabricated a worker snapshot")
	}
	requireMetricGauge(t, initial, "dataflux_metrics_collector_enabled", map[string]string{"collector": "worker"}, 0)
	requireMetricGauge(t, initial, "dataflux_metrics_collector_enabled", map[string]string{"collector": "business"}, 0)
	for _, name := range []string{"go_goroutines", "go_info", "process_start_time_seconds", "process_cpu_seconds_total"} {
		if initial[name] == nil {
			t.Fatalf("missing standard metric %s", name)
		}
	}
	startWorkerMetrics(t, server)
	if err := metadata.Memory.DeleteWorker("snapshot-worker"); err != nil {
		t.Fatal(err)
	}
	var concurrent sync.WaitGroup
	for index := 0; index < 10; index++ {
		concurrent.Add(1)
		go func() {
			defer concurrent.Done()
			requireMetricGauge(t, scrapeMetrics(t, server), "dataflux_worker_connected", map[string]string{"worker_id": "snapshot-worker", "region": "test", "worker_url": "", "ip_address": ""}, 0)
		}()
	}
	concurrent.Wait()
	if metadata.reads.Load() != 1 {
		t.Fatalf("scrapes read storage: calls=%d", metadata.reads.Load())
	}
	server.StopMetrics()
	if scrapeMetrics(t, server)["dataflux_worker_connected"] != nil {
		t.Fatal("standby continued to export a worker snapshot")
	}
	startWorkerMetrics(t, server)
	if scrapeMetrics(t, server)["dataflux_worker_connected"] != nil {
		t.Fatal("successful empty snapshot retained deleted workers")
	}
}

func TestMetricsMissingValuesAndSchedulingState(t *testing.T) {
	metadata := store.NewMemory()
	if err := metadata.RegisterWorker(&model.Worker{ID: "legacy", SchedulingState: "disabled"}); err != nil {
		t.Fatal(err)
	}
	server := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	startWorkerMetrics(t, server)
	families := scrapeMetrics(t, server)
	labels := map[string]string{"worker_id": "legacy", "region": "", "worker_url": "", "ip_address": ""}
	requireMetricGauge(t, families, "dataflux_worker_resource_protocol_supported", labels, 0)
	requireMetricGauge(t, families, "dataflux_worker_scheduling_state", map[string]string{"worker_id": "legacy", "region": "", "worker_url": "", "ip_address": "", "state": "disabled"}, 1)
	for _, suffix := range []string{"resource_sample_age_seconds", "resource_sequence_gap", "cpu_utilization_ratio", "memory_utilization_ratio", "host_load1"} {
		if families["dataflux_worker_"+suffix] != nil {
			t.Fatalf("unknown %s exported as a numeric value", suffix)
		}
	}
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(server.metrics, &server.taskQueryMetrics)
	if _, err := registry.Gather(); err != nil {
		t.Fatalf("invalid collector: %v", err)
	}
	separate := NewServer(store.NewMemory(), scheduler.New(store.NewMemory()), nil, nil, nil)
	if scrapeMetrics(t, separate)["dataflux_worker_connected"] != nil {
		t.Fatal("worker metrics leaked between Server registries")
	}
}
