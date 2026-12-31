package api

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/microyahoo/dataflux/internal/observability"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
	"google.golang.org/grpc/stats"
)

type metricsTestStore struct {
	store.Store
	metrics *observability.DatabaseMetrics
}

func (metadata metricsTestStore) DatabaseMetrics() *observability.DatabaseMetrics {
	return metadata.metrics
}

func TestDatabaseAndGRPCMetricsExportWithoutBusinessCollection(t *testing.T) {
	metrics := observability.NewDatabaseMetrics()
	metadata := metricsTestStore{Store: store.NewMemory(), metrics: metrics}
	server := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	tracer := metrics.PostgresTracer("business")
	ctx := tracer.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
	tracer.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{})
	grpcMetrics := observability.NewGRPCMetrics()
	server.RegisterMetrics(grpcMetrics)
	grpcMetrics.HandleConn(ctx, &stats.ConnBegin{})
	for scrape := 0; scrape < 2; scrape++ {
		families := scrapeMetrics(t, server)
		metric := findMetric(families["dataflux_database_operations_total"], map[string]string{"database": "postgres", "pool": "business", "operation": "select", "result": "success"})
		if metric.GetCounter().GetValue() != 1 {
			t.Fatalf("unexpected database metric: %v", metric)
		}
		requireMetricGauge(t, families, "dataflux_grpc_connections", map[string]string{}, 1)
		if families["go_goroutines"] == nil || families["dataflux_task_query_duration_seconds"] == nil {
			t.Fatal("existing collector missing")
		}
	}
}
