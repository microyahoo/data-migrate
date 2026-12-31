package observability

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"

	"github.com/microyahoo/dataflux/internal/logging"
)

type SnapshotSource func(context.Context) ([]prometheus.Metric, error)

type DependencyCheck func(context.Context) error

var durationBuckets = [...]float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5}

var (
	apiInFlightDesc         = prometheus.NewDesc("dataflux_primary_http_api_requests_in_flight", "Ordinary API handlers executing when the primary is scraped.", nil, nil)
	leaderDesc              = prometheus.NewDesc("dataflux_server_is_leader", "Whether this server currently holds the scheduler lease.", nil, nil)
	leaderSinceDesc         = prometheus.NewDesc("dataflux_server_leader_since_timestamp_seconds", "Unix timestamp when metrics collection started for the current scheduler lease, or zero on standby.", nil, nil)
	enabledDesc             = prometheus.NewDesc("dataflux_metrics_collector_enabled", "Whether this node is leader and the collector is enabled.", []string{"collector"}, nil)
	successDesc             = prometheus.NewDesc("dataflux_metrics_snapshot_last_success_timestamp_seconds", "Unix timestamp of the last successful snapshot in this leader generation.", []string{"collector"}, nil)
	errorsDesc              = prometheus.NewDesc("dataflux_metrics_snapshot_errors_total", "Number of failed snapshot collections since process start.", []string{"collector"}, nil)
	durationDesc            = prometheus.NewDesc("dataflux_metrics_collect_duration_seconds", "Background snapshot collection duration including publication.", []string{"collector"}, nil)
	droppedDesc             = prometheus.NewDesc("dataflux_metrics_series_dropped_total", "Number of metric samples omitted due to detail limits since process start.", []string{"collector", "reason"}, nil)
	dependencyUpDesc        = prometheus.NewDesc("dataflux_dependency_up", "Whether the most recently completed dependency check succeeded.", []string{"dependency"}, nil)
	dependencyCompletedDesc = prometheus.NewDesc("dataflux_dependency_check_last_completed_timestamp_seconds", "Unix timestamp of the last completed dependency check.", []string{"dependency"}, nil)
	dependencyErrorsDesc    = prometheus.NewDesc("dataflux_dependency_check_errors_total", "Number of failed dependency checks since process start.", []string{"dependency"}, nil)
	logLinesDroppedDesc     = prometheus.NewDesc("dataflux_log_lines_dropped_total", "Number of log lines dropped because the asynchronous stderr log queue was full since process start.", nil, nil)
)

type snapshotState struct {
	diagnostics failureLogState
	metrics     []prometheus.Metric
	lastSuccess float64
	errors      uint64
	count       uint64
	seconds     float64
	buckets     [len(durationBuckets)]uint64
}

type dependencyState struct {
	diagnostics failureLogState
	name        string
	check       DependencyCheck
	busy        sync.Mutex
	up          float64
	completed   float64
	errors      uint64
}

type Exporter struct {
	logger             *zap.Logger
	registry           *prometheus.Registry
	handler            http.Handler
	httpMetrics        *HTTPMetrics
	source             SnapshotSource
	descriptors        []*prometheus.Desc
	mu                 sync.Mutex
	workerBusy         sync.Mutex
	ctx                context.Context
	cancel             context.CancelFunc
	generation         uint64
	leaderSince        float64
	workerEnabled      bool
	business           *BusinessExporter
	inventory          *BusinessExporter
	cleanup            *Cleanup
	projection         *Projection
	worker             snapshotState
	dependencies       []*dependencyState
	workerInterval     time.Duration
	workerTimeout      time.Duration
	dependencyInterval time.Duration
	dependencyTimeout  time.Duration
}

func (exporter *Exporter) RegisterBusiness(business *BusinessExporter) {
	exporter.registry.Unregister(exporter)
	exporter.business = business
	exporter.registry.MustRegister(exporter)
}

func (exporter *Exporter) RegisterInventory(inventory *BusinessExporter) {
	exporter.registry.Unregister(exporter)
	exporter.inventory = inventory
	exporter.registry.MustRegister(exporter)
}

func (exporter *Exporter) Register(collectors ...prometheus.Collector) {
	exporter.registry.MustRegister(collectors...)
}

func (exporter *Exporter) StartCleanup(ctx context.Context, source func(context.Context) (float64, error)) {
	exporter.cleanup.Start(ctx, source)
}

func (exporter *Exporter) StartProjection(ctx context.Context, source func(context.Context) (ProjectionStatus, error), busy func(error) bool) {
	exporter.projection.Start(ctx, source, busy)
}

// logger defaults to logging.L(); construct metrics after logging.Setup and
// override this field in tests instead of swapping the global logger.
func New(source SnapshotSource, descriptors []*prometheus.Desc, dependencies map[string]DependencyCheck, extra ...prometheus.Collector) *Exporter {
	exporter := &Exporter{
		logger:   logging.L(),
		registry: prometheus.NewRegistry(), source: source, descriptors: descriptors,
		httpMetrics:    NewHTTPMetrics(),
		cleanup:        &Cleanup{},
		projection:     &Projection{},
		workerInterval: 10 * time.Second, workerTimeout: 5 * time.Second,
		dependencyInterval: 15 * time.Second, dependencyTimeout: 2 * time.Second,
	}
	for _, name := range []string{"postgres", "redis"} {
		if check := dependencies[name]; check != nil {
			exporter.dependencies = append(exporter.dependencies, &dependencyState{name: name, check: check})
		}
	}
	exporter.registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}), exporter)
	exporter.registry.MustRegister(extra...)
	exporter.registry.MustRegister(exporter.httpMetrics)
	exporter.registry.MustRegister(exporter.cleanup)
	exporter.registry.MustRegister(exporter.projection)
	exporter.handler = promhttp.HandlerFor(exporter.registry, promhttp.HandlerOpts{})
	return exporter
}

func (exporter *Exporter) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	exporter.handler.ServeHTTP(writer, request)
}

func (exporter *Exporter) Start(parent context.Context, workerEnabled bool) {
	exporter.mu.Lock()
	defer exporter.mu.Unlock()
	exporter.stopLocked()
	exporter.ctx, exporter.cancel = context.WithCancel(parent)
	exporter.leaderSince = float64(time.Now().UnixNano()) / 1e9
	exporter.workerEnabled = workerEnabled
	ctx, generation := exporter.ctx, exporter.generation
	if workerEnabled {
		go poll(ctx, exporter.workerInterval, func() { exporter.refreshWorker(ctx, generation) })
	}
	for _, dependency := range exporter.dependencies {
		go poll(ctx, exporter.dependencyInterval, func() { exporter.checkDependency(ctx, generation, dependency) })
	}
}

func (exporter *Exporter) Stop() {
	if exporter.cleanup != nil {
		exporter.cleanup.Stop()
		exporter.projection.Stop()
	}
	exporter.mu.Lock()
	defer exporter.mu.Unlock()
	exporter.stopLocked()
}

func (exporter *Exporter) stopLocked() {
	if exporter.cancel != nil {
		exporter.cancel()
	}
	exporter.generation++
	exporter.workerEnabled = false
	exporter.worker.metrics = nil
	exporter.worker.lastSuccess = 0
	exporter.worker.diagnostics = failureLogState{}
	for _, dependency := range exporter.dependencies {
		dependency.completed = 0
		dependency.diagnostics = failureLogState{}
	}
}

func poll(ctx context.Context, interval time.Duration, collect func()) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		collect()
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (exporter *Exporter) refreshWorker(parent context.Context, generation uint64) {
	if !exporter.workerBusy.TryLock() {
		return
	}
	defer exporter.workerBusy.Unlock()
	if parent.Err() != nil {
		return
	}
	started := time.Now()
	ctx, cancel := context.WithTimeout(parent, exporter.workerTimeout)
	defer cancel()
	metrics, err := exporter.source(ctx)
	exporter.mu.Lock()
	if parent.Err() != nil || generation != exporter.generation {
		exporter.mu.Unlock()
		return
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil || ctx.Err() != nil {
		exporter.worker.errors++
	} else {
		exporter.worker.metrics = metrics
		exporter.worker.lastSuccess = float64(time.Now().UnixNano()) / 1e9
	}
	seconds := time.Since(started).Seconds()
	exporter.worker.count++
	exporter.worker.seconds += seconds
	for index, upper := range durationBuckets {
		if seconds <= upper {
			exporter.worker.buckets[index]++
		}
	}
	event := exporter.worker.diagnostics.record(time.Now(), err)
	exporter.mu.Unlock()
	event.log(exporter.logger, "worker", time.Since(started))
}

func (exporter *Exporter) checkDependency(parent context.Context, generation uint64, dependency *dependencyState) {
	if !dependency.busy.TryLock() {
		return
	}
	defer dependency.busy.Unlock()
	if parent.Err() != nil {
		return
	}
	started := time.Now()
	ctx, cancel := context.WithTimeout(parent, exporter.dependencyTimeout)
	defer cancel()
	err := dependency.check(ctx)
	exporter.mu.Lock()
	if parent.Err() != nil || generation != exporter.generation {
		exporter.mu.Unlock()
		return
	}
	if err == nil {
		err = ctx.Err()
	}
	dependency.completed = float64(time.Now().UnixNano()) / 1e9
	dependency.up = 1
	if err != nil || ctx.Err() != nil {
		dependency.up = 0
		dependency.errors++
	}
	event := dependency.diagnostics.record(time.Now(), err)
	exporter.mu.Unlock()
	event.log(exporter.logger, "dependency."+dependency.name, time.Since(started))
}

func (exporter *Exporter) Describe(descriptors chan<- *prometheus.Desc) {
	for _, descriptor := range []*prometheus.Desc{apiInFlightDesc, leaderDesc, leaderSinceDesc, enabledDesc, successDesc, errorsDesc, durationDesc, droppedDesc, dependencyUpDesc, dependencyCompletedDesc, dependencyErrorsDesc, logLinesDroppedDesc} {
		descriptors <- descriptor
	}
	for _, descriptor := range exporter.descriptors {
		descriptors <- descriptor
	}
	if exporter.business != nil {
		descriptors <- businessValidDesc
		for _, descriptor := range exporter.business.descriptors {
			descriptors <- descriptor
		}
	}
	if exporter.inventory != nil {
		descriptors <- inventoryValidDesc
		for _, descriptor := range exporter.inventory.descriptors {
			descriptors <- descriptor
		}
	}
}

func (exporter *Exporter) Collect(metrics chan<- prometheus.Metric) {
	if exporter.inventory != nil {
		exporter.inventory.Collect(metrics)
	}
	exporter.mu.Lock()
	worker := exporter.worker
	active := exporter.ctx != nil && exporter.ctx.Err() == nil
	apiInFlight := exporter.httpMetrics.apiInFlight.Load()
	leaderSince := exporter.leaderSince
	if !active {
		leaderSince = 0
	}
	enabled := active && exporter.workerEnabled
	dependencyMetrics := make([]prometheus.Metric, 0, len(exporter.dependencies)*3)
	for _, dependency := range exporter.dependencies {
		completed := dependency.completed
		if !active {
			completed = 0
		}
		dependencyMetrics = append(dependencyMetrics,
			prometheus.MustNewConstMetric(dependencyCompletedDesc, prometheus.GaugeValue, completed, dependency.name),
			prometheus.MustNewConstMetric(dependencyErrorsDesc, prometheus.CounterValue, float64(dependency.errors), dependency.name))
		if completed != 0 {
			dependencyMetrics = append(dependencyMetrics, prometheus.MustNewConstMetric(dependencyUpDesc, prometheus.GaugeValue, dependency.up, dependency.name))
		}
	}
	exporter.mu.Unlock()
	if !enabled {
		worker.metrics = nil
		worker.lastSuccess = 0
	}
	if active {
		metrics <- prometheus.MustNewConstMetric(apiInFlightDesc, prometheus.GaugeValue, float64(apiInFlight))
	}
	metrics <- prometheus.MustNewConstMetric(leaderDesc, prometheus.GaugeValue, boolValue(active))
	metrics <- prometheus.MustNewConstMetric(leaderSinceDesc, prometheus.GaugeValue, leaderSince)
	metrics <- prometheus.MustNewConstMetric(enabledDesc, prometheus.GaugeValue, boolValue(enabled), "worker")
	if exporter.business == nil {
		metrics <- prometheus.MustNewConstMetric(enabledDesc, prometheus.GaugeValue, 0, "business")
	} else {
		exporter.business.Collect(metrics)
	}
	metrics <- prometheus.MustNewConstMetric(successDesc, prometheus.GaugeValue, worker.lastSuccess, "worker")
	metrics <- prometheus.MustNewConstMetric(errorsDesc, prometheus.CounterValue, float64(worker.errors), "worker")
	metrics <- prometheus.MustNewConstMetric(droppedDesc, prometheus.CounterValue, 0, "worker", "detail_limit")
	metrics <- prometheus.MustNewConstMetric(logLinesDroppedDesc, prometheus.CounterValue, float64(logging.DroppedLogLines()))
	buckets := make(map[float64]uint64, len(durationBuckets))
	for index, upper := range durationBuckets {
		buckets[upper] = worker.buckets[index]
	}
	metrics <- prometheus.MustNewConstHistogram(durationDesc, worker.count, worker.seconds, buckets, "worker")
	for _, metric := range worker.metrics {
		metrics <- metric
	}
	for _, metric := range dependencyMetrics {
		metrics <- metric
	}
}

func boolValue(value bool) float64 {
	if value {
		return 1
	}
	return 0
}
