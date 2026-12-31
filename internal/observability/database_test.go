package observability

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/redis/go-redis/v9"

	"github.com/microyahoo/dataflux/internal/logging"
)

func runtimeFamilies(t *testing.T, collector prometheus.Collector) map[string]*dto.MetricFamily {
	t.Helper()
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(collector)
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	result := make(map[string]*dto.MetricFamily)
	for _, family := range families {
		result[family.GetName()] = family
	}
	return result
}

func runtimeMetric(t *testing.T, collector prometheus.Collector, name string, labels map[string]string) *dto.Metric {
	t.Helper()
	for _, metric := range runtimeFamilies(t, collector)[name].GetMetric() {
		matches := len(metric.Label) == len(labels)
		for _, label := range metric.Label {
			matches = matches && labels[label.GetName()] == label.GetValue()
		}
		if matches {
			return metric
		}
	}
	t.Fatalf("missing %s %v", name, labels)
	return nil
}

func databaseLabels(database, pool, operation, result string) map[string]string {
	return map[string]string{"database": database, "pool": pool, "operation": operation, "result": result}
}

func TestDatabaseTraceErrorsAndNestedOperations(t *testing.T) {
	metrics := NewDatabaseMetrics()
	tracer := metrics.PostgresTracer("business")
	for _, test := range []struct {
		err      error
		category string
	}{
		{context.DeadlineExceeded, "timeout"}, {context.Canceled, "canceled"},
		{&pgconn.PgError{Code: "40P01", Message: "private SQL"}, "deadlock"},
		{&pgconn.PgError{Code: "40001"}, "serialization"}, {&pgconn.PgError{Code: "23505"}, "constraint"},
		{&pgconn.PgError{Code: "08006"}, "connection"}, {redis.ErrPoolTimeout, "pool_timeout"},
	} {
		if actual := databaseErrorType(fmt.Errorf("wrapped: %w", test.err)); actual != test.category {
			t.Fatalf("%v: %s", test.err, actual)
		}
	}
	ctx := tracer.TraceAcquireStart(context.Background(), nil, pgxpool.TraceAcquireStartData{})
	connect := tracer.TraceConnectStart(ctx, pgx.TraceConnectStartData{})
	tracer.TraceConnectEnd(connect, pgx.TraceConnectEndData{})
	tracer.TraceAcquireEnd(ctx, nil, pgxpool.TraceAcquireEndData{})
	ctx = tracer.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: " SELECT secret FROM private WHERE id=$1", Args: []any{"secret"}})
	prepare := tracer.TracePrepareStart(ctx, nil, pgx.TracePrepareStartData{})
	tracer.TracePrepareEnd(prepare, nil, pgx.TracePrepareEndData{})
	tracer.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: &pgconn.PgError{Code: "40P01", Message: "private SQL"}})
	for _, operation := range []string{"acquire", "connect", "prepare"} {
		if got := runtimeMetric(t, metrics, "dataflux_database_operations_total", databaseLabels("postgres", "business", operation, "success")).GetCounter().GetValue(); got != 1 {
			t.Fatal(operation, got)
		}
	}
	if got := runtimeMetric(t, metrics, "dataflux_database_errors_total", map[string]string{"database": "postgres", "pool": "business", "operation": "select", "error_type": "deadlock"}).GetCounter().GetValue(); got != 1 {
		t.Fatal(got)
	}
	var workers sync.WaitGroup
	for index := 0; index < 32; index++ {
		workers.Add(1)
		go func(index int) {
			defer workers.Done()
			request := tracer.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{SQL: fmt.Sprintf("PRIVATE_STATEMENT_%d", index)})
			tracer.TraceQueryEnd(request, nil, pgx.TraceQueryEndData{})
		}(index)
	}
	workers.Wait()
	if got := runtimeMetric(t, metrics, "dataflux_database_operations_total", databaseLabels("postgres", "business", "other", "success")).GetCounter().GetValue(); got != 32 {
		t.Fatal(got)
	}
	for _, family := range runtimeFamilies(t, metrics) {
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				if strings.Contains(strings.ToLower(label.GetValue()), "private") || strings.Contains(label.GetValue(), "secret") {
					t.Fatal("sensitive label", label)
				}
			}
		}
	}
}

func TestRedisMetricsHookPreservesResults(t *testing.T) {
	metrics := NewDatabaseMetrics()
	hook := &redisMetricsHook{metrics: metrics, pool: "sessions"}
	ctx := context.Background()
	process := hook.ProcessHook(func(context.Context, redis.Cmder) error { return redis.Nil })
	if err := process(ctx, redis.NewCmd(ctx, "GET", "secret-key")); err != redis.Nil {
		t.Fatal(err)
	}
	runtimeMetric(t, metrics, "dataflux_database_operations_total", databaseLabels("redis", "sessions", "get", "not_found"))
	if len(runtimeFamilies(t, metrics)["dataflux_database_errors_total"].GetMetric()) != 0 {
		t.Fatal("miss counted as error")
	}
	commands := []redis.Cmder{redis.NewCmd(ctx, "GET", "missing"), redis.NewCmd(ctx, "SET", "secret", "value")}
	commands[0].SetErr(redis.Nil)
	commands[1].SetErr(context.DeadlineExceeded)
	pipeline := hook.ProcessPipelineHook(func(context.Context, []redis.Cmder) error { return redis.Nil })
	if err := pipeline(ctx, commands); err != redis.Nil {
		t.Fatal("changed pipeline result", err)
	}
	runtimeMetric(t, metrics, "dataflux_database_errors_total", map[string]string{"database": "redis", "pool": "sessions", "operation": "pipeline", "error_type": "timeout"})
	dial := hook.DialHook(func(context.Context, string, string) (net.Conn, error) { return nil, context.DeadlineExceeded })
	if _, err := dial(ctx, "tcp", "private-address"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	runtimeMetric(t, metrics, "dataflux_database_errors_total", map[string]string{"database": "redis", "pool": "sessions", "operation": "connect", "error_type": "timeout"})
}

func TestDatabaseMetricsPostgresIntegration(t *testing.T) {
	dsn := os.Getenv("DATAFLUX_METRICS_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DATAFLUX_METRICS_TEST_PG_DSN is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	ctx = logging.WithLogContext(ctx, logging.LogContext{RequestID: "pg-integration-request", TaskID: "task-integration"})
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	metrics, observed := databaseLogCapture()
	logs := newDatabaseLogs(observed)
	config.MaxConns = 1
	config.MinConns = 0
	config.ConnConfig.Tracer = metrics.PostgresTracer("business")
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	metrics.RegisterPostgres("business", pool)
	connection, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Release()
	if _, err := connection.Exec(ctx, "CREATE TEMP TABLE metrics_probe(value integer UNIQUE)"); err != nil {
		t.Fatal(err)
	}
	if _, err := connection.CopyFrom(ctx, pgx.Identifier{"metrics_probe"}, []string{"value"}, pgx.CopyFromRows([][]any{{1}})); err != nil {
		t.Fatal(err)
	}
	if _, err := connection.Exec(ctx, "INSERT INTO metrics_probe VALUES (1)"); err == nil {
		t.Fatal("expected unique violation")
	}
	rows, err := connection.Query(ctx, "SELECT value FROM metrics_probe")
	if err != nil {
		t.Fatal(err)
	}
	rows.Close()
	batch := &pgx.Batch{}
	batch.Queue("SELECT 1")
	batch.Queue("SELECT 1/0")
	if err := connection.SendBatch(ctx, batch).Close(); err == nil {
		t.Fatal("expected batch failure")
	}
	waitCtx, stop := context.WithTimeout(ctx, 20*time.Millisecond)
	defer stop()
	if _, err := pool.Acquire(waitCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("expected pool wait timeout", err)
	}
	for _, operation := range []string{"copy", "select", "connect", "acquire"} {
		runtimeMetric(t, metrics, "dataflux_database_operations_total", databaseLabels("postgres", "business", operation, "success"))
	}
	for operation, category := range map[string]string{"insert": "constraint", "batch": "server", "acquire": "timeout"} {
		runtimeMetric(t, metrics, "dataflux_database_errors_total", map[string]string{"database": "postgres", "pool": "business", "operation": operation, "error_type": category})
	}
	if got := runtimeMetric(t, metrics, "dataflux_database_pool_connections", map[string]string{"database": "postgres", "pool": "business", "state": "acquired"}).GetGauge().GetValue(); got != 1 {
		t.Fatal(got)
	}
	for _, fields := range []string{`operation="insert"`, `error_type="constraint"`, `sqlstate="23505"`, `operation="batch"`, `sqlstate="22012"`, `operation="acquire"`, `error_type="timeout"`} {
		if !strings.Contains(logs.String(), fields) {
			t.Fatalf("missing log fields %s: %s", fields, logs.String())
		}
	}
	if strings.Contains(logs.String(), "metrics_probe") || strings.Contains(logs.String(), dsn) {
		t.Fatal("database log leaked SQL or connection credentials")
	}
	logs.Reset()
	if _, err := connection.Exec(ctx, "SELECT pg_sleep(1.05)"); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "database operation slow") || strings.Contains(logs.String(), "pg_sleep") {
		t.Fatalf("missing or unsafe slow query log: %s", logs.String())
	}
	logs.Reset()
	if _, err := connection.Exec(ctx, "SET statement_timeout = '20ms'"); err != nil {
		t.Fatal(err)
	}
	if _, err := connection.Exec(ctx, "SELECT pg_sleep(1)"); err == nil {
		t.Fatal("expected server statement timeout")
	}
	if !strings.Contains(logs.String(), `sqlstate="57014"`) || !strings.Contains(logs.String(), "database operation failed") {
		t.Fatalf("missing server statement timeout log: %s", logs.String())
	}
	if _, err := connection.Exec(ctx, "SET statement_timeout = 0"); err != nil {
		t.Fatal(err)
	}
	logs.Reset()
	queryCtx, stopQuery := context.WithTimeout(ctx, 20*time.Millisecond)
	defer stopQuery()
	if _, err := connection.Exec(queryCtx, "SELECT pg_sleep(1)"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("expected query deadline", err)
	}
	if !strings.Contains(logs.String(), `operation="select"`) || !strings.Contains(logs.String(), `error_type="timeout"`) {
		t.Fatalf("missing query deadline log: %s", logs.String())
	}
	if !strings.Contains(logs.String(), `request_id="pg-integration-request"`) ||
		!strings.Contains(logs.String(), `task_id="task-integration"`) {
		t.Fatalf("missing PostgreSQL correlation fields: %s", logs.String())
	}
}

func TestDatabaseMetricsRedisIntegration(t *testing.T) {
	address := os.Getenv("DATAFLUX_METRICS_TEST_REDIS_ADDR")
	if address == "" {
		t.Skip("DATAFLUX_METRICS_TEST_REDIS_ADDR is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ctx = logging.WithLogContext(ctx, logging.LogContext{RequestID: "redis-integration-request", ShardID: "shard-integration"})
	client := redis.NewClient(&redis.Options{Addr: address, MaxRetries: -1})
	defer client.Close()
	metrics, observed := databaseLogCapture()
	logs := newDatabaseLogs(observed)
	metrics.RegisterRedis("event_hub", client)
	key := fmt.Sprintf("dataflux-metrics-test-%d", time.Now().UnixNano())
	defer client.Del(context.Background(), key)
	if err := client.Get(ctx, key).Err(); err != redis.Nil {
		t.Fatal(err)
	}
	if err := client.Set(ctx, key, "secret", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if value, err := client.Get(ctx, key).Result(); err != nil || value != "secret" {
		t.Fatal(value, err)
	}
	pipeline := client.Pipeline()
	pipeline.Get(ctx, key+"-missing")
	wrongType := pipeline.LPush(ctx, key, "value")
	if _, err := pipeline.Exec(ctx); err != redis.Nil {
		t.Fatal("expected first missing result", err)
	}
	if err := wrongType.Err(); err == nil || !strings.HasPrefix(err.Error(), "WRONGTYPE") {
		t.Fatalf("LPUSH on a string must fail with WRONGTYPE: %v", err)
	}
	runtimeMetric(t, metrics, "dataflux_database_operations_total", databaseLabels("redis", "event_hub", "get", "not_found"))
	runtimeMetric(t, metrics, "dataflux_database_operations_total", databaseLabels("redis", "event_hub", "get", "success"))
	errorLabels := map[string]string{"database": "redis", "pool": "event_hub", "operation": "pipeline", "error_type": "server"}
	if got := runtimeMetric(t, metrics, "dataflux_database_errors_total", errorLabels).GetCounter().GetValue(); got != 1 {
		t.Fatalf("pipeline server errors: %v", got)
	}
	listKey := key + "-list"
	defer client.Del(context.Background(), listKey)
	pipeline = client.Pipeline()
	missing := pipeline.Get(ctx, key+"-missing")
	pushed := pipeline.LPush(ctx, listKey, "value")
	if _, err := pipeline.Exec(ctx); err != redis.Nil || missing.Err() != redis.Nil || pushed.Err() != nil {
		t.Fatalf("expected miss plus successful LPUSH: pipeline=%v get=%v lpush=%v", err, missing.Err(), pushed.Err())
	}
	if got := runtimeMetric(t, metrics, "dataflux_database_operations_total", databaseLabels("redis", "event_hub", "pipeline", "not_found")).GetCounter().GetValue(); got != 1 {
		t.Fatalf("pipeline not_found results: %v", got)
	}
	if got := runtimeMetric(t, metrics, "dataflux_database_errors_total", errorLabels).GetCounter().GetValue(); got != 1 {
		t.Fatalf("normal miss increased server errors: %v", got)
	}
	if got := runtimeMetric(t, metrics, "dataflux_database_pool_connections", map[string]string{"database": "redis", "pool": "event_hub", "state": "total"}).GetGauge().GetValue(); got < 1 {
		t.Fatal(got)
	}
	if !strings.Contains(logs.String(), `operation="pipeline"`) || !strings.Contains(logs.String(), `error_type="server"`) {
		t.Fatalf("missing Redis pipeline failure log: %s", logs.String())
	}
	// task_id is absent from this context, and empty log fields are omitted.
	if !strings.Contains(logs.String(), `request_id="redis-integration-request"`) ||
		!strings.Contains(logs.String(), `shard_id="shard-integration"`) {
		t.Fatalf("missing Redis correlation fields: %s", logs.String())
	}
	if strings.Contains(logs.String(), key) || strings.Contains(logs.String(), "secret") || strings.Contains(logs.String(), address) {
		t.Fatal("Redis log leaked keys, values or connection details")
	}
}
