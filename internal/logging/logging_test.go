// These tests swap the process-wide logger, so they must not call t.Parallel.
// Parallel tests must use logging.WithLogger(ctx, logger) instead.
package logging_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/microyahoo/dataflux/internal/logging"
)

func TestSetupJSONEncodesLevelAndRootFields(t *testing.T) {
	var buffer bytes.Buffer
	t.Cleanup(logging.SetLogger(logging.L()))
	require.NoError(t, logging.Setup(logging.Config{
		Format: logging.FormatJSON, Level: zapcore.WarnLevel,
		Service: "test-service", Version: "v1", Writer: &buffer,
	}))
	logging.L().Info("hidden")
	logging.L().Warn("visible", zap.String("task_id", "task-1"))
	output := buffer.String()
	require.NotContains(t, output, "hidden")
	require.Contains(t, output, `"level":"warn"`)
	require.Contains(t, output, `"msg":"visible"`)
	require.Contains(t, output, `"service":"test-service"`)
	require.Contains(t, output, `"version":"v1"`)
	require.Contains(t, output, `"task_id":"task-1"`)
	require.True(t, logging.Configured())
}

func TestSetupConsoleFormat(t *testing.T) {
	var buffer bytes.Buffer
	t.Cleanup(logging.SetLogger(logging.L()))
	require.NoError(t, logging.Setup(logging.Config{Format: logging.FormatConsole, Level: zapcore.InfoLevel, Writer: &buffer}))
	logging.L().Info("hello", zap.String("worker_id", "worker-a"))
	require.Contains(t, buffer.String(), "INFO")
	require.Contains(t, buffer.String(), "hello")
	// zap's console encoder renders the field bag as compact JSON, so the
	// field appears as "worker_id": "worker-a" rather than key=value.
	require.Contains(t, buffer.String(), `"worker_id": "worker-a"`)
	require.NotContains(t, buffer.String(), `"level"`)
}

func TestReportStartupErrorUsesConfiguredLogger(t *testing.T) {
	var buffer bytes.Buffer
	t.Cleanup(logging.SetLogger(logging.L()))
	require.NoError(t, logging.Setup(logging.Config{
		Format: logging.FormatJSON, Level: zapcore.InfoLevel,
		Service: "server", Version: "v1", Writer: &buffer,
	}))
	logging.ReportStartupError(errors.New(`load config "x": bad`))
	output := buffer.String()
	require.Contains(t, output, `"msg":"startup failed"`)
	require.Contains(t, output, `"error":"load config`)
	require.Contains(t, output, `"service":"server"`)
	require.Contains(t, output, `"version":"v1"`)
}

func TestParseFormatAndLevelFallBack(t *testing.T) {
	require.Equal(t, logging.FormatConsole, logging.ParseFormat("CONSOLE", logging.FormatJSON))
	require.Equal(t, logging.FormatJSON, logging.ParseFormat("bogus", logging.FormatJSON))
	require.Equal(t, zapcore.DebugLevel, logging.ParseLevel("DEBUG", zapcore.InfoLevel))
	require.Equal(t, zapcore.WarnLevel, logging.ParseLevel("warn", zapcore.InfoLevel))
	require.Equal(t, zapcore.InfoLevel, logging.ParseLevel("bogus", zapcore.InfoLevel))
}

func TestSetupSerializesConcurrentWrites(t *testing.T) {
	var buffer bytes.Buffer
	t.Cleanup(logging.SetLogger(logging.L()))
	require.NoError(t, logging.Setup(logging.Config{Format: logging.FormatJSON, Level: zapcore.InfoLevel, Writer: &buffer}))
	var wait sync.WaitGroup
	for worker := 0; worker < 64; worker++ {
		wait.Add(1)
		go func(worker int) {
			defer wait.Done()
			for line := 0; line < 10; line++ {
				logging.L().Info("concurrent", zap.Int("worker", worker), zap.Int("line", line))
			}
		}(worker)
	}
	wait.Wait()
	lines := strings.Split(strings.TrimSpace(buffer.String()), "\n")
	require.Len(t, lines, 640)
	var decoded map[string]any
	for _, line := range lines {
		require.NoError(t, json.Unmarshal([]byte(line), &decoded), "torn log line: %q", line)
	}
}

func TestSetupRejectsInvalidLevel(t *testing.T) {
	var buffer bytes.Buffer
	t.Cleanup(logging.SetLogger(logging.L()))
	require.Error(t, logging.Setup(logging.Config{Format: logging.FormatJSON, Level: zapcore.InvalidLevel, Writer: &buffer}))
	require.Error(t, logging.Setup(logging.Config{Format: logging.FormatJSON, Level: zapcore.DebugLevel - 1, Writer: &buffer}))
	require.NoError(t, logging.Setup(logging.Config{Format: logging.FormatJSON, Level: zapcore.DebugLevel, Writer: &buffer}))
	require.NoError(t, logging.Setup(logging.Config{Format: logging.FormatJSON, Level: zapcore.FatalLevel, Writer: &buffer}))
}

func TestStacktraceOnlyAtErrorLevel(t *testing.T) {
	var info bytes.Buffer
	t.Cleanup(logging.SetLogger(logging.L()))
	require.NoError(t, logging.Setup(logging.Config{Format: logging.FormatJSON, Level: zapcore.InfoLevel, Writer: &info}))
	logging.L().Info("no stack")
	require.NotContains(t, info.String(), "stacktrace")

	var failure bytes.Buffer
	require.NoError(t, logging.Setup(logging.Config{Format: logging.FormatJSON, Level: zapcore.InfoLevel, Writer: &failure}))
	logging.L().Error("with stack")
	require.Contains(t, failure.String(), "stacktrace")
}

func TestNopLoggerIsNotInjected(t *testing.T) {
	require.False(t, logging.Injected(zap.NewNop()))
	var buffer bytes.Buffer
	t.Cleanup(logging.SetLogger(logging.L()))
	require.NoError(t, logging.Setup(logging.Config{Format: logging.FormatJSON, Level: zapcore.InfoLevel, Writer: &buffer}))
	require.True(t, logging.Injected(logging.L()))
	require.NoError(t, logging.Setup(logging.Config{Format: logging.FormatJSON, Level: zapcore.FatalLevel, Writer: &buffer}))
	require.True(t, logging.Injected(logging.L()), "a real core must enable FatalLevel at every configured level")
}

func TestResolveLoggerFallsBackBeforeSetup(t *testing.T) {
	restore := logging.SetLogger(logging.L()) // resets Configured
	defer restore()
	require.False(t, logging.Configured())
	resolved := logging.ResolveLogger("component", nil)
	require.NotNil(t, resolved)
	require.False(t, logging.Injected(resolved))
}

func TestResolveLoggerPanicsAfterSetupWithoutInjection(t *testing.T) {
	var buffer bytes.Buffer
	t.Cleanup(logging.SetLogger(logging.L()))
	require.NoError(t, logging.Setup(logging.Config{Format: logging.FormatJSON, Level: zapcore.InfoLevel, Writer: &buffer}))
	const wantPanic = "logging: store constructed without an injected logger after Setup"
	require.PanicsWithValue(t, wantPanic, func() { logging.ResolveLogger("store", nil) })
	require.PanicsWithValue(t, wantPanic, func() { logging.ResolveLogger("store", zap.NewNop()) })
	require.Same(t, logging.L(), logging.ResolveLogger("store", logging.L()))
}

func TestSetOperationalLevelChangesFiltering(t *testing.T) {
	var buffer bytes.Buffer
	t.Cleanup(logging.SetLogger(logging.L()))
	require.NoError(t, logging.Setup(logging.Config{Format: logging.FormatJSON, Level: zapcore.InfoLevel, Writer: &buffer}))
	child := logging.L().With(zap.String("component", "child"))
	logging.L().Debug("hidden")
	previous, err := logging.SetOperationalLevel("DEBUG")
	require.NoError(t, err)
	require.Equal(t, zapcore.InfoLevel, previous)
	require.Equal(t, zapcore.DebugLevel, logging.Level())
	child.Debug("visible")
	output := buffer.String()
	require.NotContains(t, output, `"msg":"hidden"`)
	require.Contains(t, output, `"msg":"visible"`)
	require.Contains(t, output, `"component":"child"`)
}

func TestSetOperationalLevelRejectsUnsupported(t *testing.T) {
	var buffer bytes.Buffer
	t.Cleanup(logging.SetLogger(logging.L()))
	require.NoError(t, logging.Setup(logging.Config{Format: logging.FormatJSON, Level: zapcore.InfoLevel, Writer: &buffer}))
	for _, value := range []string{"", "panic", "fatal", "bogus"} {
		_, err := logging.SetOperationalLevel(value)
		require.Error(t, err, "level %q must be rejected", value)
	}
	require.Equal(t, zapcore.InfoLevel, logging.Level())
}

func TestSetOperationalLevelBeforeSetup(t *testing.T) {
	restore := logging.SetLogger(logging.L())
	defer restore()
	require.False(t, logging.Configured())
	_, err := logging.SetOperationalLevel("debug")
	require.ErrorIs(t, err, logging.ErrNotConfigured)
	require.Equal(t, zapcore.InfoLevel, logging.Level())
}

func TestSetLoggerRestoresLevel(t *testing.T) {
	var buffer bytes.Buffer
	restore := logging.SetLogger(logging.L())
	t.Cleanup(restore)
	require.NoError(t, logging.Setup(logging.Config{Format: logging.FormatJSON, Level: zapcore.DebugLevel, Writer: &buffer}))
	require.Equal(t, zapcore.DebugLevel, logging.Level())
	restore()
	require.False(t, logging.Configured())
	require.Equal(t, zapcore.InfoLevel, logging.Level())
}
