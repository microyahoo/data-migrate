package api

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

var taskQueryDurationBuckets = [...]float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10}

var taskQueryDurationDesc = prometheus.NewDesc("dataflux_task_query_duration_seconds", "Task query handler duration, excluding authentication and response serialization.", []string{"endpoint"}, nil)

type taskQueryObservation struct {
	Count   uint64
	Seconds float64
	Buckets [len(taskQueryDurationBuckets)]uint64
}

const (
	taskListOperation = iota
	taskStatsOperation
	taskPageOperation
	taskFacetsOperation
)

var taskQueryEndpoints = [...]string{
	taskListOperation:   "/api/tasks",
	taskStatsOperation:  "/api/tasks/stats",
	taskPageOperation:   "/api/tasks/list/page",
	taskFacetsOperation: "/api/tasks/list/facets",
}

type taskQueryMetrics struct {
	mu           sync.Mutex
	observations [len(taskQueryEndpoints)]taskQueryObservation
}

func (metrics *taskQueryMetrics) observe(operation int, seconds float64) {
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	observation := &metrics.observations[operation]
	observation.Count++
	observation.Seconds += seconds
	for index, upper := range taskQueryDurationBuckets {
		if seconds <= upper {
			observation.Buckets[index]++
		}
	}
}

func (metrics *taskQueryMetrics) Describe(descriptors chan<- *prometheus.Desc) {
	descriptors <- taskQueryDurationDesc
}

func (metrics *taskQueryMetrics) Collect(samples chan<- prometheus.Metric) {
	metrics.mu.Lock()
	observations := metrics.observations
	metrics.mu.Unlock()
	for index, endpoint := range taskQueryEndpoints {
		observation := observations[index]
		buckets := make(map[float64]uint64, len(taskQueryDurationBuckets))
		for bucket, upper := range taskQueryDurationBuckets {
			buckets[upper] = observation.Buckets[bucket]
		}
		samples <- prometheus.MustNewConstHistogram(taskQueryDurationDesc, observation.Count, observation.Seconds, buckets, endpoint)
	}
}
