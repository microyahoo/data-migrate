package observability

import (
	"context"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"

	"github.com/microyahoo/dataflux/internal/logging"
)

type BusinessSnapshot struct {
	Metrics []prometheus.Metric
	Dropped uint64
}

type BusinessSource func(context.Context) (BusinessSnapshot, error)

type BusinessExporter struct {
	logger      *zap.Logger
	collector   string
	interval    time.Duration
	timeout     time.Duration
	validDesc   *prometheus.Desc
	mu          sync.Mutex
	busy        sync.Mutex
	ctx         context.Context
	cancel      context.CancelFunc
	generation  uint64
	source      BusinessSource
	descriptors []*prometheus.Desc
	snapshot    snapshotState
	dropped     uint64
	valid       bool
}

var businessValidDesc = prometheus.NewDesc("dataflux_business_observation_valid", "Whether the latest business snapshot passed lifecycle projection consistency checks.", nil, nil)
var inventoryValidDesc = prometheus.NewDesc("dataflux_task_inventory_valid", "Whether the latest independent task inventory collection succeeded in the current leader generation.", nil, nil)

// logger defaults to logging.L(); construct metrics after logging.Setup and
// override this field in tests instead of swapping the global logger.
func NewBusinessExporter(descriptors []*prometheus.Desc) *BusinessExporter {
	return &BusinessExporter{logger: logging.L(), descriptors: descriptors, collector: "business", interval: 10 * time.Second, timeout: 5 * time.Second, validDesc: businessValidDesc}
}

// logger defaults to logging.L(); construct metrics after logging.Setup and
// override this field in tests instead of swapping the global logger.
func NewTaskInventoryExporter(descriptors []*prometheus.Desc) *BusinessExporter {
	return &BusinessExporter{logger: logging.L(), descriptors: descriptors, collector: "task_inventory", interval: time.Minute, timeout: 5 * time.Second, validDesc: inventoryValidDesc}
}

func (exporter *BusinessExporter) Start(ctx context.Context, source BusinessSource) {
	exporter.mu.Lock()
	defer exporter.mu.Unlock()
	exporter.stopLocked()
	exporter.ctx, exporter.cancel = context.WithCancel(ctx)
	exporter.source = source
	if source != nil {
		generation, active := exporter.generation, exporter.ctx
		go poll(active, exporter.interval, func() { exporter.refresh(active, generation) })
	}
}

func (exporter *BusinessExporter) Stop() {
	exporter.mu.Lock()
	defer exporter.mu.Unlock()
	exporter.stopLocked()
}

func (exporter *BusinessExporter) stopLocked() {
	if exporter.cancel != nil {
		exporter.cancel()
	}
	exporter.generation++
	exporter.source = nil
	exporter.snapshot.metrics = nil
	exporter.snapshot.lastSuccess = 0
	exporter.snapshot.diagnostics = failureLogState{}
	exporter.valid = false
}

func (exporter *BusinessExporter) refresh(parent context.Context, generation uint64) {
	if !exporter.busy.TryLock() {
		return
	}
	defer exporter.busy.Unlock()
	exporter.mu.Lock()
	ctx, source := exporter.ctx, exporter.source
	valid := generation == exporter.generation && source != nil
	exporter.mu.Unlock()
	if !valid || parent.Err() != nil || ctx.Err() != nil {
		return
	}
	started := time.Now()
	limited, cancel := context.WithTimeout(ctx, exporter.timeout)
	defer cancel()
	snapshot, err := source(limited)
	exporter.mu.Lock()
	if generation != exporter.generation || ctx.Err() != nil {
		exporter.mu.Unlock()
		return
	}
	if err == nil {
		err = limited.Err()
	}
	if err != nil || limited.Err() != nil {
		exporter.snapshot.errors++
		exporter.valid = false
	} else {
		exporter.valid = true
		exporter.snapshot.metrics = snapshot.Metrics
		exporter.snapshot.lastSuccess = float64(time.Now().UnixNano()) / 1e9
		exporter.dropped += snapshot.Dropped
	}
	seconds := time.Since(started).Seconds()
	exporter.snapshot.count++
	exporter.snapshot.seconds += seconds
	for index, upper := range durationBuckets {
		if seconds <= upper {
			exporter.snapshot.buckets[index]++
		}
	}
	event := exporter.snapshot.diagnostics.record(time.Now(), err)
	exporter.mu.Unlock()
	event.log(exporter.logger, exporter.collector, time.Since(started))
}

func (exporter *BusinessExporter) Describe(descriptors chan<- *prometheus.Desc) {
	descriptors <- exporter.validDesc
	for _, descriptor := range []*prometheus.Desc{enabledDesc, successDesc, errorsDesc, durationDesc, droppedDesc} {
		descriptors <- descriptor
	}
	for _, descriptor := range exporter.descriptors {
		descriptors <- descriptor
	}
}

func (exporter *BusinessExporter) Collect(metrics chan<- prometheus.Metric) {
	exporter.mu.Lock()
	snapshot, dropped, valid := exporter.snapshot, exporter.dropped, exporter.valid
	enabled := exporter.ctx != nil && exporter.ctx.Err() == nil && exporter.source != nil
	exporter.mu.Unlock()
	if !enabled {
		snapshot.metrics, snapshot.lastSuccess = nil, 0
	}
	metrics <- prometheus.MustNewConstMetric(enabledDesc, prometheus.GaugeValue, boolValue(enabled), exporter.collector)
	metrics <- prometheus.MustNewConstMetric(exporter.validDesc, prometheus.GaugeValue, boolValue(enabled && valid))
	metrics <- prometheus.MustNewConstMetric(successDesc, prometheus.GaugeValue, snapshot.lastSuccess, exporter.collector)
	metrics <- prometheus.MustNewConstMetric(errorsDesc, prometheus.CounterValue, float64(snapshot.errors), exporter.collector)
	if exporter.collector == "business" {
		metrics <- prometheus.MustNewConstMetric(droppedDesc, prometheus.CounterValue, float64(dropped), exporter.collector, "detail_limit")
	}
	buckets := map[float64]uint64{}
	for index, upper := range durationBuckets {
		buckets[upper] = snapshot.buckets[index]
	}
	metrics <- prometheus.MustNewConstHistogram(durationDesc, snapshot.count, snapshot.seconds, buckets, exporter.collector)
	for _, metric := range snapshot.metrics {
		metrics <- metric
	}
}
