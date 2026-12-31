package observability

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

var testWorkerDesc = prometheus.NewDesc("test_worker_value", "Test worker snapshot.", nil, nil)

func newTestExporter(source SnapshotSource, dependencies map[string]DependencyCheck) *Exporter {
	return New(source, []*prometheus.Desc{testWorkerDesc}, dependencies)
}

func activateTestExporter(t *testing.T, exporter *Exporter) (context.Context, uint64) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	exporter.mu.Lock()
	exporter.stopLocked()
	exporter.ctx, exporter.cancel = ctx, cancel
	exporter.workerEnabled = true
	generation := exporter.generation
	exporter.mu.Unlock()
	t.Cleanup(exporter.Stop)
	return ctx, generation
}

func gatherTestMetrics(t *testing.T, exporter *Exporter) map[string]*dto.MetricFamily {
	t.Helper()
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(exporter)
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	result := make(map[string]*dto.MetricFamily, len(families))
	for _, family := range families {
		result[family.GetName()] = family
	}
	return result
}

func testGauge(families map[string]*dto.MetricFamily, name, labelValue string) float64 {
	for _, metric := range families[name].GetMetric() {
		if labelValue == "" || (len(metric.GetLabel()) == 1 && metric.GetLabel()[0].GetValue() == labelValue) {
			return metric.GetGauge().GetValue()
		}
	}
	return -1
}

func waitForTest(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("timed out waiting for background collector")
}

func TestSnapshotFailureRetainsDataAndSuccessTime(t *testing.T) {
	var failure error
	values := []prometheus.Metric{prometheus.MustNewConstMetric(testWorkerDesc, prometheus.GaugeValue, 12)}
	exporter := newTestExporter(func(context.Context) ([]prometheus.Metric, error) { return values, failure }, nil)
	ctx, generation := activateTestExporter(t, exporter)
	initial := gatherTestMetrics(t, exporter)
	if initial["test_worker_value"] != nil || testGauge(initial, "dataflux_metrics_snapshot_last_success_timestamp_seconds", "worker") != 0 {
		t.Fatal("initial snapshot was not unknown")
	}
	exporter.refreshWorker(ctx, generation)
	first := gatherTestMetrics(t, exporter)
	stamp := testGauge(first, "dataflux_metrics_snapshot_last_success_timestamp_seconds", "worker")
	if stamp <= 0 || testGauge(first, "test_worker_value", "") != 12 {
		t.Fatal("successful snapshot missing")
	}
	failure = errors.New("database unavailable")
	values = nil
	exporter.refreshWorker(ctx, generation)
	failed := gatherTestMetrics(t, exporter)
	if testGauge(failed, "test_worker_value", "") != 12 || testGauge(failed, "dataflux_metrics_snapshot_last_success_timestamp_seconds", "worker") != stamp {
		t.Fatal("failure changed the published snapshot")
	}
	if failed["dataflux_metrics_snapshot_errors_total"].GetMetric()[0].GetCounter().GetValue() != 1 {
		t.Fatal("snapshot error was not counted")
	}
	failure = nil
	exporter.refreshWorker(ctx, generation)
	empty := gatherTestMetrics(t, exporter)
	if empty["test_worker_value"] != nil || testGauge(empty, "dataflux_metrics_snapshot_last_success_timestamp_seconds", "worker") < stamp {
		t.Fatal("successful empty snapshot retained previous data")
	}
	histogram := empty["dataflux_metrics_collect_duration_seconds"].GetMetric()[0].GetHistogram()
	if histogram.GetSampleCount() != 3 || len(histogram.GetBucket()) != len(durationBuckets) {
		t.Fatalf("unexpected duration histogram: %v", histogram)
	}
	for index, bucket := range histogram.GetBucket() {
		if bucket.GetUpperBound() != durationBuckets[index] {
			t.Fatalf("unexpected duration bucket: %v", bucket)
		}
	}
	activateTestExporter(t, exporter)
	restarted := gatherTestMetrics(t, exporter)
	if testGauge(restarted, "dataflux_metrics_snapshot_last_success_timestamp_seconds", "worker") != 0 || restarted["dataflux_metrics_snapshot_errors_total"].GetMetric()[0].GetCounter().GetValue() != 1 || restarted["dataflux_metrics_collect_duration_seconds"].GetMetric()[0].GetHistogram().GetSampleCount() != 3 {
		t.Fatal("leader transition failed to reset freshness or retain process counters")
	}
}

func TestSnapshotTimeoutDiscardsLateSuccess(t *testing.T) {
	exporter := newTestExporter(func(ctx context.Context) ([]prometheus.Metric, error) {
		<-ctx.Done()
		return []prometheus.Metric{prometheus.MustNewConstMetric(testWorkerDesc, prometheus.GaugeValue, 1)}, nil
	}, nil)
	exporter.workerTimeout = time.Millisecond
	ctx, generation := activateTestExporter(t, exporter)
	exporter.refreshWorker(ctx, generation)
	families := gatherTestMetrics(t, exporter)
	if families["test_worker_value"] != nil || testGauge(families, "dataflux_metrics_snapshot_last_success_timestamp_seconds", "worker") != 0 {
		t.Fatal("timed out result was published")
	}
	if families["dataflux_metrics_snapshot_errors_total"].GetMetric()[0].GetCounter().GetValue() != 1 {
		t.Fatal("timeout was not counted")
	}
}

func TestOldGenerationCannotPublishOrOverlapNewCollection(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int64
	exporter := newTestExporter(func(context.Context) ([]prometheus.Metric, error) {
		call := calls.Add(1)
		if call == 1 {
			close(entered)
			<-release
		}
		return []prometheus.Metric{prometheus.MustNewConstMetric(testWorkerDesc, prometheus.GaugeValue, float64(call))}, nil
	}, nil)
	oldCtx, oldGeneration := activateTestExporter(t, exporter)
	finished := make(chan struct{})
	go func() { defer close(finished); exporter.refreshWorker(oldCtx, oldGeneration) }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("collection did not start")
	}
	exporter.Stop()
	newCtx, newGeneration := activateTestExporter(t, exporter)
	exporter.refreshWorker(newCtx, newGeneration)
	if calls.Load() != 1 {
		t.Fatal("new generation overlapped an in-flight collection")
	}
	close(release)
	<-finished
	if gatherTestMetrics(t, exporter)["test_worker_value"] != nil {
		t.Fatal("revoked generation published its result")
	}
	exporter.refreshWorker(newCtx, newGeneration)
	if testGauge(gatherTestMetrics(t, exporter), "test_worker_value", "") != 2 {
		t.Fatal("new generation did not publish")
	}
}

func TestLeaderSinceTracksEachLease(t *testing.T) {
	exporter := newTestExporter(nil, nil)
	t.Cleanup(exporter.Stop)
	since := func() float64 {
		return testGauge(gatherTestMetrics(t, exporter), "dataflux_server_leader_since_timestamp_seconds", "")
	}
	for i := 0; i < 2; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		start := float64(time.Now().UnixNano()) / 1e9
		exporter.Start(ctx, false)
		stamp := since()
		if stamp < start || since() != stamp {
			cancel()
			t.Fatal("leader timestamp must be stable across scrapes of the current lease")
		}
		cancel()
		if since() != 0 {
			t.Fatal("standby exported an active lease timestamp")
		}
	}
}

func TestLeaderCancellationImmediatelyHidesSnapshot(t *testing.T) {
	exporter := newTestExporter(func(context.Context) ([]prometheus.Metric, error) {
		return []prometheus.Metric{prometheus.MustNewConstMetric(testWorkerDesc, prometheus.GaugeValue, 1)}, nil
	}, nil)
	ctx, generation := activateTestExporter(t, exporter)
	exporter.refreshWorker(ctx, generation)
	exporter.cancel()
	families := gatherTestMetrics(t, exporter)
	if testGauge(families, "dataflux_server_is_leader", "") != 0 || testGauge(families, "dataflux_metrics_collector_enabled", "worker") != 0 || families["test_worker_value"] != nil {
		t.Fatal("cancelled lease remained enabled before Stop callback")
	}
}

func TestDependenciesUnknownFailureRecoveryAndTimeout(t *testing.T) {
	var failure error
	exporter := newTestExporter(nil, map[string]DependencyCheck{"postgres": func(context.Context) error { return failure }})
	ctx, generation := activateTestExporter(t, exporter)
	initial := gatherTestMetrics(t, exporter)
	if initial["dataflux_dependency_up"] != nil || testGauge(initial, "dataflux_dependency_check_last_completed_timestamp_seconds", "postgres") != 0 {
		t.Fatal("dependency result should initially be unknown")
	}
	dependency := exporter.dependencies[0]
	failure = errors.New("offline")
	exporter.checkDependency(ctx, generation, dependency)
	failed := gatherTestMetrics(t, exporter)
	if testGauge(failed, "dataflux_dependency_up", "postgres") != 0 || testGauge(failed, "dataflux_dependency_check_last_completed_timestamp_seconds", "postgres") <= 0 {
		t.Fatal("dependency failure did not complete")
	}
	failure = nil
	exporter.checkDependency(ctx, generation, dependency)
	if testGauge(gatherTestMetrics(t, exporter), "dataflux_dependency_up", "postgres") != 1 {
		t.Fatal("dependency recovery not observed")
	}
	dependency.check = func(ctx context.Context) error { <-ctx.Done(); return nil }
	exporter.dependencyTimeout = time.Millisecond
	exporter.checkDependency(ctx, generation, dependency)
	timedOut := gatherTestMetrics(t, exporter)
	if testGauge(timedOut, "dataflux_dependency_up", "postgres") != 0 || timedOut["dataflux_dependency_check_errors_total"].GetMetric()[0].GetCounter().GetValue() != 2 {
		t.Fatal("dependency timeout was not counted")
	}
	for _, metric := range timedOut["dataflux_dependency_check_last_completed_timestamp_seconds"].GetMetric() {
		if metric.GetLabel()[0].GetValue() == "redis" {
			t.Fatal("unconfigured Redis exported a health result")
		}
	}
}

func TestBackgroundCollectorsIndependentAndDisabledWorker(t *testing.T) {
	var workerCalls, redisCalls atomic.Int64
	exporter := newTestExporter(func(context.Context) ([]prometheus.Metric, error) {
		workerCalls.Add(1)
		return nil, nil
	}, map[string]DependencyCheck{
		"postgres": func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() },
		"redis":    func(context.Context) error { redisCalls.Add(1); return nil },
	})
	exporter.dependencyTimeout = time.Second
	exporter.Start(context.Background(), false)
	t.Cleanup(exporter.Stop)
	waitForTest(t, func() bool {
		return testGauge(gatherTestMetrics(t, exporter), "dataflux_dependency_up", "redis") == 1
	})
	if testGauge(gatherTestMetrics(t, exporter), "dataflux_server_is_leader", "") != 1 {
		t.Fatal("disabling Worker collection hid the active lease")
	}
	if workerCalls.Load() != 0 {
		t.Fatal("disabled worker collector ran")
	}
	exporter.Start(context.Background(), true)
	waitForTest(t, func() bool {
		return testGauge(gatherTestMetrics(t, exporter), "dataflux_metrics_snapshot_last_success_timestamp_seconds", "worker") > 0
	})
	if workerCalls.Load() != 1 || redisCalls.Load() < 1 {
		t.Fatal("slow dependency blocked independent collectors")
	}
	var readers sync.WaitGroup
	for index := 0; index < 8; index++ {
		readers.Add(1)
		go func() { defer readers.Done(); gatherTestMetrics(t, exporter) }()
	}
	readers.Wait()
	exporter.Stop()
	if testGauge(gatherTestMetrics(t, exporter), "dataflux_metrics_collector_enabled", "worker") != 0 {
		t.Fatal("collector remained enabled after Stop")
	}
}

func TestOldDependencyCheckCannotPublishAfterLeaseChange(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int64
	exporter := newTestExporter(nil, map[string]DependencyCheck{
		"postgres": func(context.Context) error {
			if calls.Add(1) == 1 {
				close(entered)
				<-release
			}
			return nil
		},
	})
	oldCtx, oldGeneration := activateTestExporter(t, exporter)
	dependency := exporter.dependencies[0]
	finished := make(chan struct{})
	go func() { defer close(finished); exporter.checkDependency(oldCtx, oldGeneration, dependency) }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("dependency check did not start")
	}
	newCtx, newGeneration := activateTestExporter(t, exporter)
	exporter.checkDependency(newCtx, newGeneration, dependency)
	if calls.Load() != 1 {
		t.Fatal("dependency checks overlapped across generations")
	}
	close(release)
	<-finished
	if gatherTestMetrics(t, exporter)["dataflux_dependency_up"] != nil {
		t.Fatal("old dependency result was published")
	}
	exporter.checkDependency(newCtx, newGeneration, dependency)
	if testGauge(gatherTestMetrics(t, exporter), "dataflux_dependency_up", "postgres") != 1 {
		t.Fatal("current dependency check did not recover")
	}
}

func TestPrimaryAPIConcurrencyAcrossRoutes(t *testing.T) {
	exporter := newTestExporter(nil, nil)
	const metric = "dataflux_primary_http_api_requests_in_flight"
	if gatherTestMetrics(t, exporter)[metric] != nil {
		t.Fatal("standby exported primary concurrency")
	}
	activateTestExporter(t, exporter)
	mux := http.NewServeMux()
	entered := make(chan struct{}, 3)
	release := make(chan struct{})
	var wg sync.WaitGroup
	for _, path := range []string{"/api/a", "/api/b", "/api/events"} {
		mux.HandleFunc(path, func(http.ResponseWriter, *http.Request) { entered <- struct{}{}; <-release })
	}
	handler := exporter.httpMetrics.Wrap(mux, mux)
	for _, path := range []string{"/api/a", "/api/b", "/api/events"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", path, nil))
		}()
	}
	for i := 0; i < 3; i++ {
		<-entered
	}
	active := testGauge(gatherTestMetrics(t, exporter), metric, "")
	close(release)
	wg.Wait()
	if active != 2 || testGauge(gatherTestMetrics(t, exporter), metric, "") != 0 {
		t.Fatalf("ordinary API concurrency during requests: %g, want 2 then 0", active)
	}
}

func TestExporterExposesDroppedLogLines(t *testing.T) {
	families := gatherTestMetrics(t, newTestExporter(nil, nil))
	family := families["dataflux_log_lines_dropped_total"]
	if family == nil || len(family.GetMetric()) != 1 {
		t.Fatalf("log lines dropped metric missing: %v", families)
	}
	if family.GetType() != dto.MetricType_COUNTER {
		t.Fatalf("log lines dropped metric type = %v, want counter", family.GetType())
	}
}
