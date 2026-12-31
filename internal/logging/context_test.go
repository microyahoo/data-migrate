package logging_test

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/microyahoo/dataflux/internal/logging"
)

func TestLogContextMergesAndRejectsUnsafeIDs(t *testing.T) {
	parent := logging.WithLogContext(context.Background(), logging.LogContext{RequestID: "request-1", TaskID: "task_1"})
	child := logging.WithLogContext(parent, logging.LogContext{ShardID: "shard_1"})
	require.Equal(t, logging.LogContext{RequestID: "request-1", TaskID: "task_1", ShardID: "shard_1"}, logging.LogContextFrom(child))
	require.Empty(t, logging.LogContextFrom(parent).ShardID)
	for _, invalid := range []string{"invalid\nvalue", "token=value", strings.Repeat("x", 129), "中文"} {
		ctx := logging.WithLogContext(child, logging.LogContext{RequestID: invalid, TaskID: invalid, ShardID: invalid})
		require.Equal(t, logging.LogContext{}, logging.LogContextFrom(ctx))
	}
}

func TestFromContextAddsRequestFields(t *testing.T) {
	core, observed := observer.New(zapcore.DebugLevel)
	restore := logging.SetLogger(zap.New(core))
	defer restore()
	ctx := logging.WithLogContext(context.Background(),
		logging.LogContext{RequestID: "request-1", TaskID: "task-1", ShardID: "shard-1"})
	logging.FromContext(ctx).Info("hello")
	entries := observed.All()
	require.Len(t, entries, 1)
	fields := entries[0].ContextMap()
	require.Equal(t, "request-1", fields["request_id"])
	require.Equal(t, "task-1", fields["task_id"])
	require.Equal(t, "shard-1", fields["shard_id"])
}

func TestFromContextFallsBackToGlobal(t *testing.T) {
	require.Same(t, logging.L(), logging.FromContext(context.Background()))
}

func TestWithLoggerOverridesGlobal(t *testing.T) {
	core, observed := observer.New(zapcore.DebugLevel)
	ctx := logging.WithLogger(context.Background(), zap.New(core))
	logging.FromContext(ctx).Warn("scoped")
	require.Equal(t, "scoped", observed.All()[0].Message)
}

func TestFromContextWithFillsOnlyMissingIDs(t *testing.T) {
	core, observed := observer.New(zapcore.DebugLevel)
	restore := logging.SetLogger(zap.New(core))
	defer restore()

	ctx := logging.WithLogContext(context.Background(), logging.LogContext{TaskID: "task-1"})
	logging.FromContextWith(ctx, logging.LogContext{TaskID: "task-ignored", ShardID: "shard-1"}).Info("filled")
	fields := observed.All()[0].ContextMap()
	require.Equal(t, "task-1", fields["task_id"])
	require.Equal(t, "shard-1", fields["shard_id"])
	require.Len(t, fields, 2)
}

func TestFromContextWithRejectsInvalidValues(t *testing.T) {
	core, observed := observer.New(zapcore.DebugLevel)
	restore := logging.SetLogger(zap.New(core))
	defer restore()

	logging.FromContextWith(context.Background(), logging.LogContext{TaskID: "bad id", ShardID: "shard-1"}).Info("sanitized")
	fields := observed.All()[0].ContextMap()
	require.NotContains(t, fields, "task_id")
	require.Equal(t, "shard-1", fields["shard_id"])
}

func TestFromContextWithDoesNotMutateParentContext(t *testing.T) {
	parent := logging.WithLogContext(context.Background(), logging.LogContext{RequestID: "request-1"})
	logging.FromContextWith(parent, logging.LogContext{TaskID: "task-1", ShardID: "shard-1"})
	require.Equal(t, logging.LogContext{RequestID: "request-1"}, logging.LogContextFrom(parent))
}

func TestFromContextWithKeepsScopedLogger(t *testing.T) {
	scopedCore, scoped := observer.New(zapcore.DebugLevel)
	globalCore, global := observer.New(zapcore.DebugLevel)
	restore := logging.SetLogger(zap.New(globalCore))
	defer restore()

	ctx := logging.WithLogger(context.Background(), zap.New(scopedCore))
	logging.FromContextWith(ctx, logging.LogContext{TaskID: "task-1"}).Info("scoped")
	require.Len(t, scoped.All(), 1)
	require.Empty(t, global.All())
	require.Equal(t, "task-1", scoped.All()[0].ContextMap()["task_id"])
}

func TestFromContextOfUsesBaseAndAddsFields(t *testing.T) {
	baseCore, baseObserved := observer.New(zapcore.DebugLevel)
	globalCore, globalObserved := observer.New(zapcore.DebugLevel)
	restore := logging.SetLogger(zap.New(globalCore))
	defer restore()

	ctx := logging.WithLogContext(context.Background(),
		logging.LogContext{RequestID: "request-1", TaskID: "task-1", ShardID: "shard-1"})
	logging.FromContextOf(ctx, zap.New(baseCore)).Info("hello")

	entries := baseObserved.All()
	require.Len(t, entries, 1)
	fields := entries[0].ContextMap()
	require.Equal(t, "request-1", fields["request_id"])
	require.Equal(t, "task-1", fields["task_id"])
	require.Equal(t, "shard-1", fields["shard_id"])
	require.Empty(t, globalObserved.All(), "base logger must win over the global one")
}

func TestFromContextOfCtxLoggerWins(t *testing.T) {
	baseCore, baseObserved := observer.New(zapcore.DebugLevel)
	ctxCore, ctxObserved := observer.New(zapcore.DebugLevel)
	ctx := logging.WithLogger(context.Background(), zap.New(ctxCore))

	logging.FromContextOf(ctx, zap.New(baseCore)).Info("scoped")

	require.Equal(t, "scoped", ctxObserved.All()[0].Message)
	require.Empty(t, baseObserved.All(), "injected base must not receive entries when ctx carries a logger")
}

func TestFromContextOfNilBaseFallsBack(t *testing.T) {
	core, observed := observer.New(zapcore.DebugLevel)
	restore := logging.SetLogger(zap.New(core))
	defer restore()

	require.Same(t, logging.L(), logging.FromContextOf(context.Background(), nil))

	ctx := logging.WithLogContext(context.Background(), logging.LogContext{TaskID: "task-1"})
	logging.FromContextOf(ctx, nil).Info("fallback")
	fields := observed.All()[0].ContextMap()
	require.Equal(t, "task-1", fields["task_id"])
}

// TestFromContextOfEmptyPathDoesNotAllocate guards the property the
// dispatch hot paths rely on: a ctx without request fields returns the base
// logger as-is instead of wrapping it in With (which allocates).
func TestFromContextOfEmptyPathDoesNotAllocate(t *testing.T) {
	base := zap.NewNop()
	ctx := context.Background()
	allocs := testing.AllocsPerRun(100, func() {
		if logging.FromContextOf(ctx, base) != base {
			t.Fatal("empty path must return the base logger unchanged")
		}
	})
	require.Zero(t, allocs)
}

func TestFromContextWithWithNothingToAddMatchesFromContext(t *testing.T) {
	core, observed := observer.New(zapcore.DebugLevel)
	restore := logging.SetLogger(zap.New(core))
	defer restore()

	// Fields on a context that already carries all three: unchanged, no duplicates.
	all := logging.WithLogContext(context.Background(), logging.LogContext{RequestID: "request-1", TaskID: "task-1", ShardID: "shard-1"})
	logging.FromContextWith(all, logging.LogContext{RequestID: "ignored", TaskID: "ignored", ShardID: "ignored"}).Info("all-set")
	// Empty fields: unchanged.
	logging.FromContextWith(context.Background(), logging.LogContext{}).Info("empty")

	entries := observed.All()
	require.Len(t, entries, 2)
	require.Equal(t, map[string]interface{}{"request_id": "request-1", "task_id": "task-1", "shard_id": "shard-1"}, entries[0].ContextMap())
	require.Empty(t, entries[1].ContextMap())
}

// TestFromContextWithOfUsesInjectedBase proves the injected base receives the
// merged request fields and the process-wide logger stays untouched.
func TestFromContextWithOfUsesInjectedBase(t *testing.T) {
	baseCore, baseObserved := observer.New(zapcore.DebugLevel)
	globalCore, globalObserved := observer.New(zapcore.DebugLevel)
	restore := logging.SetLogger(zap.New(globalCore))
	defer restore()

	ctx := logging.WithLogContext(context.Background(), logging.LogContext{TaskID: "task-1"})
	logging.FromContextWithOf(ctx, zap.New(baseCore), logging.LogContext{TaskID: "task-ignored", ShardID: "shard-1"}).Info("merged")

	entries := baseObserved.All()
	require.Len(t, entries, 1)
	fields := entries[0].ContextMap()
	require.Equal(t, "task-1", fields["task_id"], "existing ctx value wins")
	require.Equal(t, "shard-1", fields["shard_id"])
	require.Len(t, fields, 2)
	require.Empty(t, globalObserved.All(), "injected base must win over the global logger")
}

// TestFromContextWithOfNothingToAddDoesNotAllocate guards the hot path: when
// ctx carries no identifiers and none are asked for, no merge happens and the
// call allocates nothing.
func TestFromContextWithOfNothingToAddDoesNotAllocate(t *testing.T) {
	base := zap.NewNop()
	allocs := testing.AllocsPerRun(100, func() {
		logging.FromContextWithOf(context.Background(), base, logging.LogContext{})
	})
	require.Zero(t, allocs)
}

func TestEnabledRespectsContextLoggerWithoutBindingFields(t *testing.T) {
	debugCore, _ := observer.New(zapcore.DebugLevel)
	infoCore, _ := observer.New(zapcore.InfoLevel)

	require.True(t, logging.Enabled(
		logging.WithLogger(context.Background(), zap.New(debugCore)),
		zap.New(infoCore), zapcore.DebugLevel),
		"a debug ctx logger must enable Debug even when the base is Info")

	require.False(t, logging.Enabled(
		logging.WithLogger(context.Background(), zap.New(infoCore)),
		zap.New(debugCore), zapcore.DebugLevel),
		"an info ctx logger must disable Debug even when the base is Debug")

	require.False(t, logging.Enabled(context.Background(), zap.New(infoCore), zapcore.DebugLevel))
}
