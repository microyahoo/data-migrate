// Package loggingtest installs an observable logger for tests.
package loggingtest

import (
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/microyahoo/dataflux/internal/logging"
)

// New replaces the global logger with an observer for the test duration and
// returns both the logger and the captured entries. Callers must not use
// t.Parallel because this swaps a package-global logger.
//
// Inject the returned logger into the component under test: components never
// fall back to the global logger, so a global observer alone captures nothing.
func New(t testing.TB) (*zap.Logger, *observer.ObservedLogs) {
	t.Helper()
	core, observed := observer.New(zapcore.DebugLevel)
	logger := zap.New(core)
	t.Cleanup(logging.SetLogger(logger))
	return logger, observed
}
