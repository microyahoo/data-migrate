package logging

import (
	"context"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

type logContextKey struct{}
type loggerKey struct{}

// LogContext is the request-scoped set of identifiers attached to log entries.
type LogContext struct {
	RequestID string
	TaskID    string
	ShardID   string
}

// WithLogContext merges fields into ctx. Non-empty values are validated; an
// invalid value clears that field, matching the previous observability behavior.
func WithLogContext(ctx context.Context, fields LogContext) context.Context {
	if fields.RequestID == "" && fields.TaskID == "" && fields.ShardID == "" {
		return ctx
	}
	current := LogContextFrom(ctx)
	if fields.RequestID != "" {
		current.RequestID = safeLogID(fields.RequestID)
	}
	if fields.TaskID != "" {
		current.TaskID = safeLogID(fields.TaskID)
	}
	if fields.ShardID != "" {
		current.ShardID = safeLogID(fields.ShardID)
	}
	return context.WithValue(ctx, logContextKey{}, current)
}

// LogContextFrom reads the identifiers attached to ctx.
func LogContextFrom(ctx context.Context) LogContext {
	fields, _ := ctx.Value(logContextKey{}).(LogContext)
	return fields
}

// FromContextWith returns FromContext with any missing identifiers filled in.
// Existing context values win, so a caller can pass TaskID/ShardID without
// risking duplicate fields on contexts that already carry them. Invalid values
// are dropped by the same rules as WithLogContext.
func FromContextWith(ctx context.Context, fields LogContext) *zap.Logger {
	return FromContextWithOf(ctx, L(), fields)
}

// FromContextWithOf is FromContextWith with an explicit base logger instead of
// the process-wide one. Missing identifiers are merged into ctx, then the
// merged logger is built on base; a ctx logger (WithLogger) and ctx fields
// still win inside FromContextOf. A nil base falls back to L().
func FromContextWithOf(ctx context.Context, base *zap.Logger, fields LogContext) *zap.Logger {
	current := LogContextFrom(ctx)
	if current.RequestID == "" && fields.RequestID != "" {
		current.RequestID = safeLogID(fields.RequestID)
	}
	if current.TaskID == "" && fields.TaskID != "" {
		current.TaskID = safeLogID(fields.TaskID)
	}
	if current.ShardID == "" && fields.ShardID != "" {
		current.ShardID = safeLogID(fields.ShardID)
	}
	// Nothing was filled in: keep the parent ctx to stay allocation-free.
	if current == LogContextFrom(ctx) {
		return FromContextOf(ctx, base)
	}
	return FromContextOf(context.WithValue(ctx, logContextKey{}, current), base)
}

// WithLogger attaches a scoped logger to ctx. The logger must not pre-bind
// request_id/task_id/shard_id: FromContext is the single place that turns
// LogContext into fields, and pre-binding would duplicate them.
func WithLogger(ctx context.Context, logger *zap.Logger) context.Context {
	return context.WithValue(ctx, loggerKey{}, logger)
}

// Enabled reports whether the logger FromContextOf would use enables level,
// without binding the context's request fields. Use it before building a
// field-bound logger for a message that is usually disabled.
func Enabled(ctx context.Context, base *zap.Logger, level zapcore.Level) bool {
	if logger, ok := ctx.Value(loggerKey{}).(*zap.Logger); ok && logger != nil {
		base = logger
	}
	if base == nil {
		base = L()
	}
	return base.Core().Enabled(level)
}

// FromContext returns the ctx-scoped logger with the request fields attached.
// Without a ctx logger it falls back to the process-wide logger.
func FromContext(ctx context.Context) *zap.Logger {
	return FromContextOf(ctx, L())
}

// FromContextOf returns ctx's request fields attached to base. A logger stored
// in ctx with WithLogger takes precedence over base; a nil base falls back to L().
func FromContextOf(ctx context.Context, base *zap.Logger) *zap.Logger {
	if logger, ok := ctx.Value(loggerKey{}).(*zap.Logger); ok && logger != nil {
		base = logger
	}
	if base == nil {
		base = L()
	}
	return withLogContextFields(base, LogContextFrom(ctx))
}

func withLogContextFields(base *zap.Logger, fields LogContext) *zap.Logger {
	// The empty path must stay allocation-free: every call site uses FromContext.
	if fields.RequestID == "" && fields.TaskID == "" && fields.ShardID == "" {
		return base
	}
	contextFields := make([]zap.Field, 0, 3)
	if fields.RequestID != "" {
		contextFields = append(contextFields, zap.String("request_id", fields.RequestID))
	}
	if fields.TaskID != "" {
		contextFields = append(contextFields, zap.String("task_id", fields.TaskID))
	}
	if fields.ShardID != "" {
		contextFields = append(contextFields, zap.String("shard_id", fields.ShardID))
	}
	return base.With(contextFields...)
}

func safeLogID(value string) string {
	if len(value) > 128 {
		return ""
	}
	for _, character := range value {
		if character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' || character >= '0' && character <= '9' || character == '_' || character == '-' || character == '.' || character == ':' {
			continue
		}
		return ""
	}
	return value
}
