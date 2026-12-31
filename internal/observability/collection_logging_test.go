package observability

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/microyahoo/dataflux/internal/logging"
)

func newObservedLogger() (*zap.Logger, *observer.ObservedLogs) {
	core, observed := observer.New(zapcore.DebugLevel)
	return zap.New(core), observed
}

func TestWorkerAndDependencyFailureLogs(t *testing.T) {
	for _, collector := range []string{"worker", "dependency.postgres"} {
		t.Run(collector, func(t *testing.T) {
			failure := logging.WithErrorStage("list_workers", context.DeadlineExceeded)
			exporter := newTestExporter(func(context.Context) ([]prometheus.Metric, error) { return nil, failure }, map[string]DependencyCheck{
				"postgres": func(context.Context) error { return failure },
			})
			logger, observed := newObservedLogger()
			exporter.logger = logger
			ctx, generation := activateTestExporter(t, exporter)
			refresh := func() { exporter.refreshWorker(ctx, generation) }
			if collector != "worker" {
				refresh = func() { exporter.checkDependency(ctx, generation, exporter.dependencies[0]) }
			}
			refresh()
			refresh()
			entries := observed.FilterMessage("collection failed").All()
			require.Len(t, entries, 1)
			require.Equal(t, zapcore.ErrorLevel, entries[0].Level)
			failed := entries[0].ContextMap()
			require.Equal(t, collector, failed["collector"])
			require.Equal(t, "list_workers", failed["stage"])
			require.Equal(t, "timeout", failed["error_type"])
			require.Contains(t, failed, "duration_ms")
			require.Contains(t, failed, "sqlstate")
			require.Contains(t, failed, "error_kind")
			require.Contains(t, failed, "suppressed")
			require.NotContains(t, fmt.Sprint(failed), "private")
			failure = nil
			refresh()
			refresh()
			recovered := observed.FilterMessage("collection recovered").All()
			require.Len(t, recovered, 1)
			require.Equal(t, zapcore.InfoLevel, recovered[0].Level)
			recoveredFields := recovered[0].ContextMap()
			require.Equal(t, collector, recoveredFields["collector"])
			require.Equal(t, uint64(1), recoveredFields["suppressed"])
			observed.TakeAll()
			failure = logging.WithErrorStage("list_workers", context.DeadlineExceeded)
			exporter.Stop()
			refresh()
			require.Empty(t, observed.All())
		})
	}
}

func TestWorkerAndDependencyLateSuccessLogsTimeout(t *testing.T) {
	exporter := newTestExporter(func(ctx context.Context) ([]prometheus.Metric, error) {
		<-ctx.Done()
		return nil, nil
	}, map[string]DependencyCheck{"redis": func(ctx context.Context) error {
		<-ctx.Done()
		return nil
	}})
	logger, observed := newObservedLogger()
	exporter.logger = logger
	exporter.workerTimeout, exporter.dependencyTimeout = time.Millisecond, time.Millisecond
	ctx, generation := activateTestExporter(t, exporter)
	exporter.refreshWorker(ctx, generation)
	exporter.checkDependency(ctx, generation, exporter.dependencies[0])
	timeouts := 0
	for _, entry := range observed.All() {
		if entry.ContextMap()["error_type"] == "timeout" {
			timeouts++
		}
	}
	require.Equal(t, 2, timeouts)
	require.Equal(t, uint64(1), exporter.worker.errors)
	require.Equal(t, uint64(1), exporter.dependencies[0].errors)
}

func TestBusinessAndInventoryFailureLogs(t *testing.T) {
	for _, exporter := range []*BusinessExporter{NewBusinessExporter(nil), NewTaskInventoryExporter(nil)} {
		t.Run(exporter.collector, func(t *testing.T) {
			logger, observed := newObservedLogger()
			exporter.logger = logger
			exporter.ctx = context.Background()
			failure := logging.WithErrorStage("queues", context.DeadlineExceeded)
			exporter.source = func(context.Context) (BusinessSnapshot, error) { return BusinessSnapshot{}, failure }
			exporter.refresh(exporter.ctx, exporter.generation)
			exporter.refresh(exporter.ctx, exporter.generation)
			failed := observed.FilterMessage("collection failed").All()
			require.Len(t, failed, 1)
			fields := failed[0].ContextMap()
			require.Equal(t, exporter.collector, fields["collector"])
			require.Equal(t, "queues", fields["stage"])
			require.Equal(t, "timeout", fields["error_type"])
			failure = nil
			exporter.refresh(exporter.ctx, exporter.generation)
			require.Len(t, observed.FilterMessage("collection recovered").All(), 1)
			require.True(t, exporter.valid)
			observed.TakeAll()
			exporter.timeout = time.Millisecond
			exporter.source = func(ctx context.Context) (BusinessSnapshot, error) {
				<-ctx.Done()
				return BusinessSnapshot{}, nil
			}
			exporter.refresh(exporter.ctx, exporter.generation)
			failed = observed.FilterMessage("collection failed").All()
			require.Len(t, failed, 1)
			require.Equal(t, "timeout", failed[0].ContextMap()["error_type"])
			require.False(t, exporter.valid)
			observed.TakeAll()
			exporter.source = func(context.Context) (BusinessSnapshot, error) {
				exporter.Stop()
				return BusinessSnapshot{}, context.Canceled
			}
			exporter.refresh(exporter.ctx, exporter.generation)
			require.Empty(t, observed.All())
		})
	}
}

func TestCanceledCollectorGenerationDoesNotLog(t *testing.T) {
	exporter := newTestExporter(nil, nil)
	logger, observed := newObservedLogger()
	exporter.logger = logger
	exporter.source = func(context.Context) ([]prometheus.Metric, error) {
		exporter.Stop()
		return nil, context.Canceled
	}
	ctx, generation := activateTestExporter(t, exporter)
	exporter.refreshWorker(ctx, generation)
	require.Empty(t, observed.All())
	ctx, generation = activateTestExporter(t, exporter)
	dependency := &dependencyState{name: "postgres", check: func(context.Context) error {
		exporter.Stop()
		return context.Canceled
	}}
	exporter.checkDependency(ctx, generation, dependency)
	require.Empty(t, observed.All())
}

type detailedCollectionError struct {
	details  map[string]any
	deferred bool
}

func (e detailedCollectionError) Error() string { return "observation behind" }

func (e detailedCollectionError) ErrorDetails() map[string]any { return e.details }

func (e detailedCollectionError) CollectionDeferred() bool { return e.deferred }

func TestCollectionDeferredIncludesStructuredObservationDetails(t *testing.T) {
	exporter := NewBusinessExporter(nil)
	logger, observed := newObservedLogger()
	exporter.logger = logger
	exporter.ctx = context.Background()
	exporter.source = func(context.Context) (BusinessSnapshot, error) {
		return BusinessSnapshot{}, logging.WithErrorStage("projection_consistency", detailedCollectionError{
			deferred: true,
			details: map[string]any{
				"observation_pending":            int64(3),
				"observation_pending_shard":      int64(2),
				"observation_oldest_age_seconds": 1.5,
			},
		})
	}
	exporter.refresh(exporter.ctx, exporter.generation)
	deferred := observed.FilterMessage("collection deferred").All()
	require.Len(t, deferred, 1)
	// A deferral is the projector waiting out its grace window, not a failure;
	// it stays below Warn so a healthy backlog does not page anyone.
	require.Equal(t, zapcore.InfoLevel, deferred[0].Level)
	fields := deferred[0].ContextMap()
	require.Equal(t, "projection_consistency", fields["stage"])
	require.Equal(t, int64(3), fields["observation_pending"])
	require.Equal(t, int64(2), fields["observation_pending_shard"])
	require.Equal(t, 1.5, fields["observation_oldest_age_seconds"])
	require.Empty(t, observed.FilterMessage("collection failed").All())
}

func TestCollectionFailedIncludesDetailsForStuckBacklog(t *testing.T) {
	exporter := NewBusinessExporter(nil)
	logger, observed := newObservedLogger()
	exporter.logger = logger
	exporter.ctx = context.Background()
	exporter.source = func(context.Context) (BusinessSnapshot, error) {
		return BusinessSnapshot{}, logging.WithErrorStage("projection_consistency", detailedCollectionError{
			details: map[string]any{
				"observation_pending":             int64(1),
				"observation_pending_quarantined": int64(1),
				"observation_oldest_age_seconds":  60.0,
			},
		})
	}
	exporter.refresh(exporter.ctx, exporter.generation)
	failed := observed.FilterMessage("collection failed").All()
	require.Len(t, failed, 1)
	require.Equal(t, zapcore.ErrorLevel, failed[0].Level)
	fields := failed[0].ContextMap()
	require.Equal(t, int64(1), fields["observation_pending_quarantined"])
	require.Equal(t, 60.0, fields["observation_oldest_age_seconds"])
	require.Empty(t, observed.FilterMessage("collection deferred").All())
}

func TestDeferredThenFailedLogsBothWithinOneMinute(t *testing.T) {
	exporter := NewBusinessExporter(nil)
	logger, observed := newObservedLogger()
	exporter.logger = logger
	exporter.ctx = context.Background()
	deferred := true
	exporter.source = func(context.Context) (BusinessSnapshot, error) {
		return BusinessSnapshot{}, logging.WithErrorStage("projection_consistency", detailedCollectionError{
			deferred: deferred,
			details:  map[string]any{"observation_pending": int64(1)},
		})
	}
	exporter.refresh(exporter.ctx, exporter.generation)
	deferred = false
	exporter.refresh(exporter.ctx, exporter.generation)
	require.Len(t, observed.FilterMessage("collection deferred").All(), 1)
	require.Len(t, observed.FilterMessage("collection failed").All(), 1)
}
