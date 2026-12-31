package observability

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/microyahoo/dataflux/internal/logging"
)

const databaseSlowOperationThreshold = time.Second

type DatabaseMetrics struct {
	operations *prometheus.CounterVec
	errors     *prometheus.CounterVec
	duration   *prometheus.HistogramVec
	mu         sync.RWMutex
	postgres   map[string]*pgxpool.Pool
	redis      map[string]*redis.Client
	poolDescs  map[string]*prometheus.Desc
	logger     *zap.Logger
}

// logger defaults to logging.L(); construct metrics after logging.Setup and
// override this field in tests instead of swapping the global logger.
func NewDatabaseMetrics() *DatabaseMetrics {
	metrics := &DatabaseMetrics{
		logger: logging.L(),
		operations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "dataflux_database_operations_total", Help: "Completed driver operations; batch and pipeline are counted once, not once per contained statement.",
		}, []string{"database", "pool", "operation", "result"}),
		errors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "dataflux_database_errors_total", Help: "Driver operation failures by bounded error category; misses are not errors.",
		}, []string{"database", "pool", "operation", "error_type"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "dataflux_database_operation_duration_seconds", Help: "Driver operation elapsed time; acquire, connect and prepare are separate, potentially nested operations.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
		}, []string{"database", "pool", "operation"}),
		postgres: make(map[string]*pgxpool.Pool), redis: make(map[string]*redis.Client), poolDescs: make(map[string]*prometheus.Desc),
	}
	for name, help := range map[string]string{
		"connections":                 "Current pool connections by state, sampled without database IO.",
		"limit":                       "Configured pool connection limit; Redis max-active limit or normal pool size when unlimited.",
		"waits_total":                 "Cumulative pool acquisition waits; PostgreSQL includes successful waits only.",
		"timeouts_total":              "PostgreSQL canceled acquisitions or Redis pool timeouts.",
		"wait_duration_seconds_total": "Cumulative Redis pool wait duration; not available for PostgreSQL wait-only time.",
		"pending_requests":            "Current Redis requests waiting for a pool connection.",
	} {
		labels := []string{"database", "pool"}
		if name == "connections" {
			labels = append(labels, "state")
		}
		metrics.poolDescs[name] = prometheus.NewDesc("dataflux_database_pool_"+name, help, labels, nil)
	}
	return metrics
}

func (metrics *DatabaseMetrics) Describe(descriptors chan<- *prometheus.Desc) {
	metrics.operations.Describe(descriptors)
	metrics.errors.Describe(descriptors)
	metrics.duration.Describe(descriptors)
	for _, descriptor := range metrics.poolDescs {
		descriptors <- descriptor
	}
}

func (metrics *DatabaseMetrics) Collect(samples chan<- prometheus.Metric) {
	metrics.operations.Collect(samples)
	metrics.errors.Collect(samples)
	metrics.duration.Collect(samples)
	metrics.mu.RLock()
	defer metrics.mu.RUnlock()
	emit := func(name string, kind prometheus.ValueType, value float64, labels ...string) {
		samples <- prometheus.MustNewConstMetric(metrics.poolDescs[name], kind, value, labels...)
	}
	for name, pool := range metrics.postgres {
		state := pool.Stat()
		for label, value := range map[string]int32{"total": state.TotalConns(), "idle": state.IdleConns(), "acquired": state.AcquiredConns(), "constructing": state.ConstructingConns()} {
			emit("connections", prometheus.GaugeValue, float64(value), "postgres", name, label)
		}
		emit("limit", prometheus.GaugeValue, float64(state.MaxConns()), "postgres", name)
		emit("waits_total", prometheus.CounterValue, float64(state.EmptyAcquireCount()), "postgres", name)
		emit("timeouts_total", prometheus.CounterValue, float64(state.CanceledAcquireCount()), "postgres", name)
	}
	for name, client := range metrics.redis {
		state := client.PoolStats()
		for label, value := range map[string]uint32{"total": state.TotalConns, "idle": state.IdleConns} {
			emit("connections", prometheus.GaugeValue, float64(value), "redis", name, label)
		}
		limit := client.Options().MaxActiveConns
		if limit == 0 {
			limit = client.Options().PoolSize
		}
		emit("limit", prometheus.GaugeValue, float64(limit), "redis", name)
		emit("pending_requests", prometheus.GaugeValue, float64(state.PendingRequests), "redis", name)
		emit("waits_total", prometheus.CounterValue, float64(state.WaitCount), "redis", name)
		emit("timeouts_total", prometheus.CounterValue, float64(state.Timeouts), "redis", name)
		emit("wait_duration_seconds_total", prometheus.CounterValue, float64(state.WaitDurationNs)/float64(time.Second), "redis", name)
	}
}

func (metrics *DatabaseMetrics) RegisterPostgres(name string, pool *pgxpool.Pool) {
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	metrics.postgres[name] = pool
}

func (metrics *DatabaseMetrics) RegisterRedis(name string, client *redis.Client) {
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	if _, exists := metrics.redis[name]; exists {
		panic("duplicate Redis metrics pool")
	}
	client.AddHook(&redisMetricsHook{metrics: metrics, pool: name})
	metrics.redis[name] = client
}

func (metrics *DatabaseMetrics) observe(ctx context.Context, database, pool, operation string, started time.Time, statement string, err error) {
	elapsed := time.Since(started)
	result := "success"
	errorType := ""
	if errors.Is(err, redis.Nil) || errors.Is(err, pgx.ErrNoRows) {
		result = "not_found"
	} else if err != nil {
		result = "error"
		errorType = databaseErrorType(err)
		metrics.errors.WithLabelValues(database, pool, operation, errorType).Inc()
	}
	metrics.operations.WithLabelValues(database, pool, operation, result).Inc()
	metrics.duration.WithLabelValues(database, pool, operation).Observe(elapsed.Seconds())
	if result != "error" && elapsed < databaseSlowOperationThreshold {
		return
	}
	fingerprint := ""
	if statement != "" {
		digest := sha256.Sum256([]byte(statement))
		fingerprint = fmt.Sprintf("%x", digest[:8])
	}
	if result == "error" {
		tagged := logging.WithErrorStage("database."+operation, err)
		RecordRequestError(ctx, tagged)
		details := describeError(tagged)
		fields := logging.LogContextFrom(ctx)
		logFields := []zap.Field{
			logging.OptString("request_id", fields.RequestID),
			logging.OptString("task_id", fields.TaskID),
			logging.OptString("shard_id", fields.ShardID),
			zap.String("database", database),
			zap.String("pool", pool),
			zap.String("operation", operation),
			zap.Float64("duration_ms", float64(elapsed)/float64(time.Millisecond)),
			logging.OptString("sql_fingerprint", fingerprint),
		}
		logFields = append(logFields, errorFields(details)...)
		if details.category == "canceled" {
			metrics.logger.Warn("database operation failed", logFields...)
		} else {
			metrics.logger.Error("database operation failed", logFields...)
		}
		return
	}
	fields := logging.LogContextFrom(ctx)
	metrics.logger.Warn("database operation slow",
		logging.OptString("request_id", fields.RequestID),
		logging.OptString("task_id", fields.TaskID),
		logging.OptString("shard_id", fields.ShardID),
		zap.String("database", database),
		zap.String("pool", pool),
		zap.String("operation", operation),
		zap.Float64("duration_ms", float64(elapsed)/float64(time.Millisecond)),
		zap.String("result", result),
		logging.OptString("sql_fingerprint", fingerprint))
}

func databaseErrorType(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, redis.ErrPoolTimeout):
		return "pool_timeout"
	case errors.Is(err, redis.ErrPoolExhausted):
		return "pool_exhausted"
	}
	var postgresError *pgconn.PgError
	if errors.As(err, &postgresError) {
		switch postgresError.Code {
		case "40P01":
			return "deadlock"
		case "40001":
			return "serialization"
		case "57014":
			return "canceled"
		case "55P03":
			return "lock_unavailable"
		}
		switch {
		case strings.HasPrefix(postgresError.Code, "23"):
			return "constraint"
		case strings.HasPrefix(postgresError.Code, "08"):
			return "connection"
		default:
			return "server"
		}
	}
	var networkError net.Error
	if errors.As(err, &networkError) {
		if networkError.Timeout() {
			return "timeout"
		}
		return "connection"
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) || errors.Is(err, redis.ErrClosed) {
		return "connection"
	}
	var redisError redis.Error
	if errors.As(err, &redisError) {
		return "server"
	}
	return "other"
}

type databaseTraceKey string
type databaseTrace struct {
	started   time.Time
	operation string
	statement string
}
type PostgresTracer struct {
	metrics *DatabaseMetrics
	pool    string
}

func (metrics *DatabaseMetrics) PostgresTracer(pool string) *PostgresTracer {
	return &PostgresTracer{metrics: metrics, pool: pool}
}

func (tracer *PostgresTracer) start(ctx context.Context, key databaseTraceKey, operation, statement string) context.Context {
	return context.WithValue(ctx, key, databaseTrace{started: time.Now(), operation: operation, statement: statement})
}
func (tracer *PostgresTracer) end(ctx context.Context, key databaseTraceKey, err error) {
	if observation, ok := ctx.Value(key).(databaseTrace); ok {
		tracer.metrics.observe(ctx, "postgres", tracer.pool, observation.operation, observation.started, observation.statement, err)
	}
}
func (tracer *PostgresTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	statement := strings.TrimSpace(data.SQL)
	if end := strings.IndexFunc(statement, unicode.IsSpace); end >= 0 {
		statement = statement[:end]
	}
	operation := strings.ToLower(statement)
	switch operation {
	case "select", "insert", "update", "delete", "with", "begin", "commit", "rollback", "savepoint", "release", "set", "show":
	default:
		operation = "other"
	}
	return tracer.start(ctx, "query", operation, data.SQL)
}
func (tracer *PostgresTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	tracer.end(ctx, "query", data.Err)
}
func (tracer *PostgresTracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return tracer.start(ctx, "batch", "batch", "")
}
func (tracer *PostgresTracer) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}
func (tracer *PostgresTracer) TraceBatchEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchEndData) {
	tracer.end(ctx, "batch", data.Err)
}
func (tracer *PostgresTracer) TraceCopyFromStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceCopyFromStartData) context.Context {
	return tracer.start(ctx, "copy", "copy", "")
}
func (tracer *PostgresTracer) TraceCopyFromEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceCopyFromEndData) {
	tracer.end(ctx, "copy", data.Err)
}
func (tracer *PostgresTracer) TracePrepareStart(ctx context.Context, _ *pgx.Conn, data pgx.TracePrepareStartData) context.Context {
	return tracer.start(ctx, "prepare", "prepare", data.SQL)
}
func (tracer *PostgresTracer) TracePrepareEnd(ctx context.Context, _ *pgx.Conn, data pgx.TracePrepareEndData) {
	tracer.end(ctx, "prepare", data.Err)
}
func (tracer *PostgresTracer) TraceConnectStart(ctx context.Context, _ pgx.TraceConnectStartData) context.Context {
	return tracer.start(ctx, "connect", "connect", "")
}
func (tracer *PostgresTracer) TraceConnectEnd(ctx context.Context, data pgx.TraceConnectEndData) {
	tracer.end(ctx, "connect", data.Err)
}
func (tracer *PostgresTracer) TraceAcquireStart(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireStartData) context.Context {
	return tracer.start(ctx, "acquire", "acquire", "")
}
func (tracer *PostgresTracer) TraceAcquireEnd(ctx context.Context, _ *pgxpool.Pool, data pgxpool.TraceAcquireEndData) {
	tracer.end(ctx, "acquire", data.Err)
}

type redisMetricsHook struct {
	metrics *DatabaseMetrics
	pool    string
}

func (hook *redisMetricsHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		started := time.Now()
		connection, err := next(ctx, network, address)
		hook.metrics.observe(ctx, "redis", hook.pool, "connect", started, "", err)
		return connection, err
	}
}
func (hook *redisMetricsHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, command redis.Cmder) error {
		operation := strings.ToLower(command.Name())
		switch operation {
		case "get", "set", "setnx", "del", "unlink", "exists", "expire", "pexpire", "ttl", "pttl", "incr", "incrby", "decr", "hget", "hset", "hgetall", "hdel", "sadd", "srem", "smembers", "scan", "sscan", "eval", "evalsha", "script", "publish", "ping", "hello", "auth", "select", "client", "watch", "unwatch":
		default:
			operation = "other"
		}
		started := time.Now()
		err := next(ctx, command)
		hook.metrics.observe(ctx, "redis", hook.pool, operation, started, "", err)
		return err
	}
}
func (hook *redisMetricsHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, commands []redis.Cmder) error {
		started := time.Now()
		err := next(ctx, commands)
		observed := err
		for _, command := range commands {
			if commandErr := command.Err(); commandErr != nil && !errors.Is(commandErr, redis.Nil) {
				observed = commandErr
				break
			}
		}
		hook.metrics.observe(ctx, "redis", hook.pool, "pipeline", started, "", observed)
		return err
	}
}
