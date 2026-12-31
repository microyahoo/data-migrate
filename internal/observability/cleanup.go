package observability

import (
	"context"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

var cleanupEnabled = prometheus.NewDesc("dataflux_observation_cleanup_enabled", "Whether this leader is configured to clean expired diagnostic observations.", nil, nil)
var cleanupSuccess = prometheus.NewDesc("dataflux_observation_cleanup_last_success_timestamp_seconds", "Last successful bounded cleanup and backlog observation.", nil, nil)
var cleanupErrors = prometheus.NewDesc("dataflux_observation_cleanup_errors_total", "Cleanup rounds that failed in this process.", nil, nil)
var cleanupOverdue = prometheus.NewDesc("dataflux_observation_cleanup_oldest_overdue_seconds", "Age beyond retention of the oldest eligible remaining diagnostic row.", nil, nil)

type Cleanup struct {
	mu               sync.Mutex
	busy             sync.Mutex
	ctx              context.Context
	cancel           context.CancelFunc
	generation       uint64
	success, overdue float64
	errors           uint64
}

func (cleanup *Cleanup) Start(parent context.Context, source func(context.Context) (float64, error)) {
	cleanup.mu.Lock()
	defer cleanup.mu.Unlock()
	cleanup.stopLocked()
	cleanup.ctx, cleanup.cancel = context.WithCancel(parent)
	active, generation := cleanup.ctx, cleanup.generation
	go poll(active, time.Hour, func() {
		if !cleanup.busy.TryLock() {
			return
		}
		defer cleanup.busy.Unlock()
		if active.Err() != nil {
			return
		}
		ctx, cancel := context.WithTimeout(active, 30*time.Second)
		defer cancel()
		age, err := source(ctx)
		cleanup.mu.Lock()
		defer cleanup.mu.Unlock()
		if generation != cleanup.generation || active.Err() != nil {
			return
		}
		if err != nil || ctx.Err() != nil {
			cleanup.errors++
			return
		}
		cleanup.success = float64(time.Now().UnixNano()) / 1e9
		cleanup.overdue = age
	})
}
func (cleanup *Cleanup) stopLocked() {
	if cleanup.cancel != nil {
		cleanup.cancel()
	}
	cleanup.generation++
	cleanup.success = 0
	cleanup.overdue = 0
}
func (cleanup *Cleanup) Stop() { cleanup.mu.Lock(); defer cleanup.mu.Unlock(); cleanup.stopLocked() }
func (cleanup *Cleanup) Describe(descriptors chan<- *prometheus.Desc) {
	for _, descriptor := range []*prometheus.Desc{cleanupEnabled, cleanupSuccess, cleanupErrors, cleanupOverdue} {
		descriptors <- descriptor
	}
}
func (cleanup *Cleanup) Collect(metrics chan<- prometheus.Metric) {
	cleanup.mu.Lock()
	enabled := cleanup.ctx != nil && cleanup.ctx.Err() == nil
	success, overdue, errors := cleanup.success, cleanup.overdue, cleanup.errors
	cleanup.mu.Unlock()
	if !enabled {
		success = 0
	}
	metrics <- prometheus.MustNewConstMetric(cleanupEnabled, prometheus.GaugeValue, boolValue(enabled))
	metrics <- prometheus.MustNewConstMetric(cleanupSuccess, prometheus.GaugeValue, success)
	metrics <- prometheus.MustNewConstMetric(cleanupErrors, prometheus.CounterValue, float64(errors))
	if enabled && success > 0 {
		metrics <- prometheus.MustNewConstMetric(cleanupOverdue, prometheus.GaugeValue, overdue)
	}
}
