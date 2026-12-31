package observability

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/microyahoo/dataflux/internal/logging"
)

func databaseLogCapture() (*DatabaseMetrics, *observer.ObservedLogs) {
	core, observed := observer.New(zapcore.DebugLevel)
	metrics := NewDatabaseMetrics()
	metrics.logger = zap.New(core)
	return metrics, observed
}

func TestDatabaseErrorLogs(t *testing.T) {
	tests := []struct {
		name      string
		err       error
		errorType string
		sqlState  string
		errorKind string
		level     zapcore.Level
	}{
		{name: "deadline", err: fmt.Errorf("private-deadline: %w", context.DeadlineExceeded), errorType: "timeout", level: zapcore.ErrorLevel},
		{name: "canceled", err: context.Canceled, errorType: "canceled", level: zapcore.WarnLevel},
		{name: "statement_timeout", err: &pgconn.PgError{Code: "57014", Message: "canceling statement due to statement timeout"}, errorType: "canceled", sqlState: "57014", errorKind: "*pgconn.PgError", level: zapcore.WarnLevel},
		{name: "constraint", err: &pgconn.PgError{Code: "23505", Message: "private-message", Detail: "private-detail"}, errorType: "constraint", sqlState: "23505", errorKind: "*pgconn.PgError", level: zapcore.ErrorLevel},
		{name: "deadlock", err: fmt.Errorf("private-wrapper: %w", &pgconn.PgError{Code: "40P01"}), errorType: "deadlock", sqlState: "40P01", errorKind: "*pgconn.PgError", level: zapcore.ErrorLevel},
		{name: "connection", err: io.EOF, errorType: "connection", level: zapcore.ErrorLevel},
		{name: "network_timeout", err: &net.OpError{Op: "read", Net: "private-network", Err: &databaseTimeoutError{}}, errorType: "timeout", errorKind: "*observability.databaseTimeoutError", level: zapcore.ErrorLevel},
		{name: "unknown", err: errors.New("private-secret-error"), errorType: "other", level: zapcore.ErrorLevel},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			metrics, observed := databaseLogCapture()
			statement := "SELECT 'private-sql-literal' FROM private_table WHERE value=$1"
			metrics.observe(context.Background(), "postgres", "business", "select", time.Now().Add(-2*time.Second), statement, testCase.err)
			entries := observed.All()
			require.Len(t, entries, 1)
			last := entries[len(entries)-1]
			require.Equal(t, "database operation failed", last.Message)
			require.Equal(t, testCase.level, last.Level)
			fields := last.ContextMap()
			require.Equal(t, "postgres", fields["database"])
			require.Equal(t, "business", fields["pool"])
			require.Equal(t, "select", fields["operation"])
			require.Contains(t, fields, "duration_ms")
			require.Equal(t, testCase.errorType, fields["error_type"])
			require.Equal(t, testCase.sqlState, fields["sqlstate"])
			require.Equal(t, "database.select", fields["stage"])
			if testCase.errorKind != "" {
				require.Equal(t, testCase.errorKind, fields["error_kind"])
			}
			digest := sha256.Sum256([]byte(statement))
			require.Equal(t, fmt.Sprintf("%x", digest[:8]), fields["sql_fingerprint"])
			require.NotContains(t, fmt.Sprint(fields), "private")
			require.Equal(t, float64(1), runtimeMetric(t, metrics, "dataflux_database_errors_total", map[string]string{"database": "postgres", "pool": "business", "operation": "select", "error_type": testCase.errorType}).GetCounter().GetValue())
		})
	}
}

type databaseTimeoutError struct{}

func (*databaseTimeoutError) Error() string   { return "private-timeout-message" }
func (*databaseTimeoutError) Timeout() bool   { return true }
func (*databaseTimeoutError) Temporary() bool { return true }

func TestDatabaseSlowAndMissLogs(t *testing.T) {
	tests := []struct {
		name       string
		database   string
		err        error
		elapsed    time.Duration
		wantResult string
	}{
		{name: "fast_success", database: "postgres"},
		{name: "postgres_miss", database: "postgres", err: pgx.ErrNoRows},
		{name: "redis_miss", database: "redis", err: redis.Nil},
		{name: "at_threshold", database: "postgres", elapsed: time.Second, wantResult: "success"},
		{name: "slow_success", database: "postgres", elapsed: 2 * time.Second, wantResult: "success"},
		{name: "slow_miss", database: "postgres", elapsed: 2 * time.Second, err: pgx.ErrNoRows, wantResult: "not_found"},
		{name: "slow_redis", database: "redis", elapsed: 2 * time.Second, wantResult: "success"},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			metrics, observed := databaseLogCapture()
			metrics.observe(context.Background(), testCase.database, "inventory", "select", time.Now().Add(-testCase.elapsed), "SELECT 'private-value'", testCase.err)
			entries := observed.All()
			if testCase.wantResult == "" {
				require.Empty(t, entries)
			} else {
				require.Len(t, entries, 1)
				slow := entries[0]
				require.Equal(t, "database operation slow", slow.Message)
				require.Equal(t, zapcore.WarnLevel, slow.Level)
				fields := slow.ContextMap()
				require.Equal(t, "inventory", fields["pool"])
				require.Equal(t, testCase.database, fields["database"])
				require.Equal(t, testCase.wantResult, fields["result"])
				require.NotContains(t, fmt.Sprint(fields), "private")
			}
			for _, entry := range entries {
				require.NotEqual(t, "database operation failed", entry.Message)
			}
			require.Empty(t, runtimeFamilies(t, metrics)["dataflux_database_errors_total"].GetMetric())
		})
	}
}

func TestPostgresTracerOperationLogs(t *testing.T) {
	metrics, observed := databaseLogCapture()
	tracer := metrics.PostgresTracer("projection")
	ctx := logging.WithLogContext(context.Background(), logging.LogContext{RequestID: "request-1", TaskID: "task_1", ShardID: "shard_1"})
	failure := &pgconn.PgError{Code: "08006", Message: "private-connect-error"}
	tracer.TraceQueryEnd(tracer.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "UPDATE private_table SET value=$1", Args: []any{"private-value"}}), nil, pgx.TraceQueryEndData{Err: failure})
	tracer.TraceBatchEnd(tracer.TraceBatchStart(ctx, nil, pgx.TraceBatchStartData{}), nil, pgx.TraceBatchEndData{Err: failure})
	tracer.TraceCopyFromEnd(tracer.TraceCopyFromStart(ctx, nil, pgx.TraceCopyFromStartData{TableName: pgx.Identifier{"private_table"}}), nil, pgx.TraceCopyFromEndData{Err: failure})
	tracer.TracePrepareEnd(tracer.TracePrepareStart(ctx, nil, pgx.TracePrepareStartData{SQL: "SELECT 'private-literal'"}), nil, pgx.TracePrepareEndData{Err: failure})
	config, err := pgx.ParseConfig("postgres://private-user:private-password@localhost/private-database")
	require.NoError(t, err)
	tracer.TraceConnectEnd(tracer.TraceConnectStart(ctx, pgx.TraceConnectStartData{ConnConfig: config}), pgx.TraceConnectEndData{Err: failure})
	tracer.TraceAcquireEnd(tracer.TraceAcquireStart(ctx, nil, pgxpool.TraceAcquireStartData{}), nil, pgxpool.TraceAcquireEndData{Err: context.DeadlineExceeded})
	entries := observed.All()
	require.Len(t, entries, 6)
	for index, operation := range []string{"update", "batch", "copy", "prepare", "connect", "acquire"} {
		fields := entries[index].ContextMap()
		require.Equal(t, "request-1", fields["request_id"])
		require.Equal(t, "task_1", fields["task_id"])
		require.Equal(t, "shard_1", fields["shard_id"])
		require.Equal(t, operation, fields["operation"])
		require.Equal(t, "projection", fields["pool"])
		require.NotContains(t, fmt.Sprint(fields), "private")
	}
	require.Equal(t, "timeout", entries[5].ContextMap()["error_type"])
}

func TestPostgresTracerSlowLog(t *testing.T) {
	metrics, observed := databaseLogCapture()
	tracer := metrics.PostgresTracer("business")
	ctx := tracer.TraceQueryStart(logging.WithLogContext(context.Background(), logging.LogContext{RequestID: "slow-request"}), nil, pgx.TraceQueryStartData{SQL: "SELECT 'private-value'"})
	observation := ctx.Value(databaseTraceKey("query")).(databaseTrace)
	observation.started = time.Now().Add(-2 * time.Second)
	ctx = context.WithValue(ctx, databaseTraceKey("query"), observation)
	tracer.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{})
	entries := observed.All()
	require.Len(t, entries, 1)
	require.Equal(t, "database operation slow", entries[0].Message)
	fields := entries[0].ContextMap()
	require.Equal(t, "slow-request", fields["request_id"])
	require.Equal(t, "select", fields["operation"])
	require.NotContains(t, fmt.Sprint(fields), "private")
}

func TestRedisHookErrorLogs(t *testing.T) {
	metrics, observed := databaseLogCapture()
	hook := &redisMetricsHook{metrics: metrics, pool: "sessions"}
	ctx := logging.WithLogContext(context.Background(), logging.LogContext{RequestID: "request-1", TaskID: "task_1", ShardID: "shard_1"})
	failure := errors.New("private-command-error")
	process := hook.ProcessHook(func(context.Context, redis.Cmder) error { return failure })
	require.ErrorIs(t, process(ctx, redis.NewCmd(ctx, "SET", "private-key", "private-value")), failure)
	process = hook.ProcessHook(func(context.Context, redis.Cmder) error { return redis.ErrPoolTimeout })
	require.ErrorIs(t, process(ctx, redis.NewCmd(ctx, "GET", "private-key")), redis.ErrPoolTimeout)
	dial := hook.DialHook(func(context.Context, string, string) (net.Conn, error) { return nil, context.DeadlineExceeded })
	_, err := dial(ctx, "tcp", "private-address")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	commands := []redis.Cmder{redis.NewCmd(ctx, "GET", "private-missing-key"), redis.NewCmd(ctx, "SET", "private-key", "private-value")}
	commands[0].SetErr(redis.Nil)
	commands[1].SetErr(failure)
	pipeline := hook.ProcessPipelineHook(func(context.Context, []redis.Cmder) error { return redis.Nil })
	require.ErrorIs(t, pipeline(ctx, commands), redis.Nil)
	entries := observed.All()
	require.Len(t, entries, 4)
	for index, operation := range []string{"set", "get", "connect", "pipeline"} {
		fields := entries[index].ContextMap()
		require.Equal(t, "request-1", fields["request_id"])
		require.Equal(t, "task_1", fields["task_id"])
		require.Equal(t, "shard_1", fields["shard_id"])
		require.Equal(t, "redis", fields["database"])
		require.Equal(t, operation, fields["operation"])
		require.NotContains(t, fmt.Sprint(fields), "private")
	}
	require.Equal(t, "pool_timeout", entries[1].ContextMap()["error_type"])
	require.Equal(t, "timeout", entries[2].ContextMap()["error_type"])
}

func TestDatabaseLogsConcurrent(t *testing.T) {
	metrics, observed := databaseLogCapture()
	tracer := metrics.PostgresTracer("business")
	var workers sync.WaitGroup
	for index := 0; index < 32; index++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			ctx := tracer.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{SQL: "SELECT $1", Args: []any{"private-value"}})
			tracer.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: context.DeadlineExceeded})
		}()
	}
	workers.Wait()
	entries := observed.All()
	require.Len(t, entries, 32)
	failed := 0
	for _, entry := range entries {
		if entry.Message == "database operation failed" {
			failed++
		}
		require.NotContains(t, fmt.Sprint(entry.ContextMap()), "private")
	}
	require.Equal(t, 32, failed)
}

// databaseLogs renders captured zap entries into the legacy `key=value` text
// shape so the DB integration tests can keep their Buffer-style assertions.
type databaseLogs struct {
	mu       sync.Mutex
	observed *observer.ObservedLogs
	buffer   bytes.Buffer
}

func newDatabaseLogs(observed *observer.ObservedLogs) *databaseLogs {
	return &databaseLogs{observed: observed}
}

func (logs *databaseLogs) String() string {
	logs.mu.Lock()
	defer logs.mu.Unlock()
	logs.buffer.WriteString(databaseLogText(logs.observed.TakeAll()))
	return logs.buffer.String()
}

func (logs *databaseLogs) Reset() {
	logs.mu.Lock()
	defer logs.mu.Unlock()
	logs.observed.TakeAll()
	logs.buffer.Reset()
}

// databaseLogText renders the captured entries as the string the integration
// tests inspect with strings.Contains, preserving the OLD stdlib log line shape
// (message first, then key=value fields) those tests were written against.
func databaseLogText(entries []observer.LoggedEntry) string {
	var builder strings.Builder
	for _, entry := range entries {
		builder.WriteString(entry.Message)
		builder.WriteString(" level=")
		builder.WriteString(entry.Level.String())
		encoder := zapcore.NewMapObjectEncoder()
		for _, field := range entry.Context {
			field.AddTo(encoder)
		}
		keys := make([]string, 0, len(encoder.Fields))
		for key := range encoder.Fields {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			fmt.Fprintf(&builder, " %s=%q", key, fmt.Sprint(encoder.Fields[key]))
		}
		builder.WriteString("\n")
	}
	return builder.String()
}
