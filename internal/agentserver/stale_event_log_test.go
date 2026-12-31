package agentserver

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/microyahoo/dataflux/internal/logging"
)

func newStaleLogServer(t *testing.T) (*Server, *observer.ObservedLogs) {
	t.Helper()
	core, observed := observer.New(zapcore.DebugLevel)
	srv := &Server{lg: zap.New(core)}
	t.Cleanup(func() {
		// The window timers outlive the assertions; stop them so they cannot log
		// into a finished test.
		srv.staleLogMu.Lock()
		for _, state := range srv.staleLogs {
			if state.flush != nil {
				state.flush.Stop()
			}
		}
		srv.staleLogMu.Unlock()
	})
	return srv, observed
}

func staleLines(observed *observer.ObservedLogs) []observer.LoggedEntry {
	return observed.FilterMessage("agentserver: consumed stale durable events").All()
}

// The window timer is what reports a burst that stops: without it the tail of
// the burst — the part this exists to measure — would never reach the log.
func TestLogStaleEventsReportsOneLinePerWindow(t *testing.T) {
	srv, observed := newStaleLogServer(t)

	srv.logStaleEvents(context.Background(), "worker-a", "epoch-1", 1, 100)
	srv.staleLogMu.Lock()
	scheduled := srv.staleLogs["worker-a"] != nil && srv.staleLogs["worker-a"].flush != nil
	srv.staleLogMu.Unlock()
	require.True(t, scheduled, "the window must be closed by a timer, not by the next event")

	srv.logStaleEvents(context.Background(), "worker-a", "epoch-1", 3, 120)
	require.Empty(t, staleLines(observed), "events must collect until the window closes")

	srv.flushStaleEvents("worker-a", "epoch-1")

	lines := staleLines(observed)
	require.Len(t, lines, 1)
	fields := lines[0].ContextMap()
	require.Equal(t, "worker-a", fields["worker_id"])
	require.Equal(t, "epoch-1", fields["agent_epoch"])
	require.Equal(t, int64(4), fields["count"], "both events are reported")
	require.Equal(t, uint64(120), fields["cursor"], "highest cursor of the window")
}

// A reconnect restarts the Agent's cursors. Folding the previous epoch into the
// new one would attribute old counts to a new assignment and take a maximum over
// cursors that are not comparable.
func TestLogStaleEventsKeepsEpochsApart(t *testing.T) {
	srv, observed := newStaleLogServer(t)

	srv.logStaleEvents(context.Background(), "worker-a", "epoch-1", 2, 50)
	srv.logStaleEvents(context.Background(), "worker-a", "epoch-2", 1, 3)

	lines := staleLines(observed)
	require.Len(t, lines, 1, "the epoch change closes the previous window")
	fields := lines[0].ContextMap()
	require.Equal(t, "epoch-1", fields["agent_epoch"])
	require.Equal(t, int64(2), fields["count"])
	require.Equal(t, uint64(50), fields["cursor"])

	srv.flushStaleEvents("worker-a", "epoch-2")

	lines = staleLines(observed)
	require.Len(t, lines, 2)
	fields = lines[1].ContextMap()
	require.Equal(t, "epoch-2", fields["agent_epoch"])
	require.Equal(t, int64(1), fields["count"])
	require.Equal(t, uint64(3), fields["cursor"])
}

// The window closes on a timer, which has no ctx of its own. The request-scoped
// logger captured at open must reach the line, otherwise a cancellation burst
// cannot be tied back to the Stop request that caused it.
func TestLogStaleEventsKeepsRequestContext(t *testing.T) {
	srv, observed := newStaleLogServer(t)

	ctx := logging.WithLogContext(context.Background(), logging.LogContext{RequestID: "req-42"})
	srv.logStaleEvents(ctx, "worker-a", "epoch-1", 2, 7)
	srv.flushStaleEvents("worker-a", "epoch-1")

	lines := staleLines(observed)
	require.Len(t, lines, 1)
	require.Equal(t, "req-42", lines[0].ContextMap()["request_id"])
}

// A window timer that outlived its window must not report the next one early.
func TestFlushStaleEventsIgnoresPreviousEpochTimer(t *testing.T) {
	srv, observed := newStaleLogServer(t)

	srv.logStaleEvents(context.Background(), "worker-a", "epoch-1", 1, 10)
	srv.logStaleEvents(context.Background(), "worker-a", "epoch-2", 1, 20)
	require.Len(t, staleLines(observed), 1)

	srv.flushStaleEvents("worker-a", "epoch-1")

	require.Len(t, staleLines(observed), 1, "epoch-1 has no window left")
}

// Window state must not accumulate: a flushed entry is gone, so the map tracks
// only the Workers replaying right now.
func TestFlushStaleEventsDropsTheWindow(t *testing.T) {
	srv, observed := newStaleLogServer(t)

	srv.logStaleEvents(context.Background(), "worker-a", "epoch-1", 1, 10)
	srv.flushStaleEvents("worker-a", "epoch-1")

	require.Len(t, staleLines(observed), 1)
	srv.staleLogMu.Lock()
	remaining := len(srv.staleLogs)
	srv.staleLogMu.Unlock()
	require.Zero(t, remaining)
	// A manual flush leaves the timer armed, but it only looks the window up by
	// worker id and finds nothing, so it cannot log into a finished test.
}

func TestLogStaleEventsIgnoresEmptyCounts(t *testing.T) {
	srv, observed := newStaleLogServer(t)

	srv.logStaleEvents(context.Background(), "worker-a", "epoch-1", 0, 10)

	require.Empty(t, staleLines(observed))
	srv.staleLogMu.Lock()
	remaining := len(srv.staleLogs)
	srv.staleLogMu.Unlock()
	require.Zero(t, remaining)
}
