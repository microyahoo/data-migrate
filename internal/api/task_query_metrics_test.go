package api

import (
	"math"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func TestTaskQueryMetricsObserveHandlers(t *testing.T) {
	metadata := store.NewMemory()
	server := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	routes := server.Routes()
	for _, path := range []string{"/api/tasks", "/api/tasks?time_field=created&time_from=bad", "/api/tasks/stats", "/api/tasks/list/page?page=2&size=10", "/api/tasks/list/facets?task_type=sync"} {
		request := httptest.NewRequest(http.MethodGet, path, nil)
		request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "admin", IsAdmin: true}))
		routes.ServeHTTP(httptest.NewRecorder(), request)
	}
	family := scrapeMetrics(t, server)["dataflux_task_query_duration_seconds"]
	if family.GetType() != dto.MetricType_HISTOGRAM || family.GetHelp() != "Task query handler duration, excluding authentication and response serialization." {
		t.Fatalf("unexpected task query metric: %v", family)
	}
	for endpoint, count := range map[string]uint64{"/api/tasks": 2, "/api/tasks/stats": 1, "/api/tasks/list/page": 1, "/api/tasks/list/facets": 1} {
		histogram := findMetric(family, map[string]string{"endpoint": endpoint}).GetHistogram()
		if histogram.GetSampleCount() != count {
			t.Fatalf("endpoint %s histogram=%v", endpoint, histogram)
		}
	}
}

func TestTaskQueryMetricsConcurrentBucketsAndInstanceIsolation(t *testing.T) {
	var metrics taskQueryMetrics
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(&metrics)
	var workers sync.WaitGroup
	for index := 0; index < 100; index++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			metrics.observe(taskListOperation, 0.02)
			if _, err := registry.Gather(); err != nil {
				t.Error(err)
			}
		}()
	}
	workers.Wait()
	families, err := registry.Gather()
	if err != nil || len(families) != 1 || families[0].GetType() != dto.MetricType_HISTOGRAM {
		t.Fatalf("invalid histogram families=%v error=%v", families, err)
	}
	histogram := findMetric(families[0], map[string]string{"endpoint": "/api/tasks"}).GetHistogram()
	if histogram.GetSampleCount() != 100 || math.Abs(histogram.GetSampleSum()-2) > 1e-9 || len(histogram.GetBucket()) != len(taskQueryDurationBuckets) {
		t.Fatalf("invalid histogram: %v", histogram)
	}
	for index, bucket := range histogram.GetBucket() {
		expected := uint64(0)
		if taskQueryDurationBuckets[index] >= 0.02 {
			expected = 100
		}
		if bucket.GetUpperBound() != taskQueryDurationBuckets[index] || bucket.GetCumulativeCount() != expected {
			t.Fatalf("invalid bucket %d: %v", index, bucket)
		}
	}
	if findMetric(families[0], map[string]string{"endpoint": "/api/tasks/stats"}).GetHistogram().GetSampleCount() != 0 {
		t.Fatal("observations leaked between endpoints")
	}
	var separate taskQueryMetrics
	separateRegistry := prometheus.NewRegistry()
	separateRegistry.MustRegister(&separate)
	families, err = separateRegistry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if findMetric(families[0], map[string]string{"endpoint": "/api/tasks"}).GetHistogram().GetSampleCount() != 0 {
		t.Fatal("query metrics leaked across Server instances")
	}
}
