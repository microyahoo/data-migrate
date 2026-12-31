// Package logging is the single logging entry point for every DataFlux binary.
// It owns the process-wide zap logger, the request context fields and the
// redaction rules; no package may import the standard library "log" instead.
package logging

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync/atomic"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/microyahoo/dataflux/internal/loglevel"
)

// Format selects the encoder.
type Format string

const (
	FormatJSON    Format = "json"
	FormatConsole Format = "console"
)

// Config is the process-wide logger configuration.
type Config struct {
	Format  Format
	Level   zapcore.Level
	Service string // "server", "agent", "migrate"
	Version string
	Writer  io.Writer // defaults to os.Stderr
}

var (
	current            atomic.Pointer[zap.Logger]
	configured         atomic.Bool
	currentLevel       atomic.Pointer[zap.AtomicLevel]
	currentAsyncWriter atomic.Pointer[asyncLogWriter]
)

// ErrNotConfigured is returned by level controls before Setup has run.
var ErrNotConfigured = errors.New("logging is not configured")

func init() { current.Store(zap.NewNop()) }

// L returns the process-wide logger. Call it at the use site; never cache the
// result in a package-level variable, because Setup runs after package init.
func L() *zap.Logger { return current.Load() }

// SetLogger swaps the global logger and returns a restore function. It is
// intended for tests and for bootstrap code that must restore state.
func SetLogger(logger *zap.Logger) func() {
	previous := current.Swap(logger)
	previousConfigured := configured.Swap(false)
	previousLevel := currentLevel.Swap(nil)
	previousWriter := currentAsyncWriter.Swap(nil)
	return func() {
		current.Store(previous)
		configured.Store(previousConfigured)
		currentLevel.Store(previousLevel)
		currentAsyncWriter.Store(previousWriter)
	}
}

// Level returns the process-wide level. Info is returned before Setup.
func Level() zapcore.Level {
	level := currentLevel.Load()
	if level == nil {
		return zapcore.InfoLevel
	}
	return level.Level()
}

// SetLevel applies an already-validated level to the process-wide logger. All
// component loggers share the same core, so the change takes effect everywhere
// without a restart.
func SetLevel(level zapcore.Level) error {
	if level < zapcore.DebugLevel || level > zapcore.FatalLevel {
		return fmt.Errorf("invalid log level %d", level)
	}
	lvl := currentLevel.Load()
	if lvl == nil {
		return ErrNotConfigured
	}
	lvl.SetLevel(level)
	return nil
}

// SetOperationalLevel parses debug|info|warn|error and applies it, returning
// the previous level. Log levels that can panic the process (dpanic/panic) are
// not accepted from a runtime control surface.
func SetOperationalLevel(value string) (zapcore.Level, error) {
	normalized, ok := loglevel.Normalize(value)
	if !ok {
		return 0, fmt.Errorf("unsupported log level %q; want debug, info, warn or error", value)
	}
	var level zapcore.Level
	if err := level.UnmarshalText([]byte(normalized)); err != nil {
		return 0, err
	}
	lvl := currentLevel.Load()
	if lvl == nil {
		return 0, ErrNotConfigured
	}
	previous := lvl.Level()
	lvl.SetLevel(level)
	return previous, nil
}

// Configured reports whether Setup has run successfully.
func Configured() bool { return configured.Load() }

// Injected reports whether lg is a real logger rather than the Nop fallback.
// A Nop core has Enabled(false) at every level, while Setup's cores always
// enable FatalLevel. The check assumes that invariant: a custom LevelEnabler
// that excludes FatalLevel would be misread as "not injected".
func Injected(lg *zap.Logger) bool {
	return lg != nil && lg.Core().Enabled(zapcore.FatalLevel)
}

// ResolveLogger returns the injected logger. Before Setup (unit tests) a nil
// logger becomes zap.NewNop(). After Setup, nil or an explicit Nop is a wiring
// bug: every log line would be dropped, so panic with the component name.
func ResolveLogger(component string, injected *zap.Logger) *zap.Logger {
	if Injected(injected) {
		return injected
	}
	if Configured() {
		panic("logging: " + component + " constructed without an injected logger after Setup")
	}
	return zap.NewNop()
}

// Sync flushes buffered log entries. Call it on shutdown.
func Sync() { _ = L().Sync() }

// DroppedLogLines returns how many lines the default asynchronous stderr
// writer has discarded because its queue was full. It is zero when logging
// uses a caller-supplied synchronous writer or Setup has not run.
func DroppedLogLines() uint64 {
	if w := currentAsyncWriter.Load(); w != nil {
		return w.Dropped()
	}
	return 0
}

// Setup installs the process-wide logger. The last call wins; call it once
// during startup.
func Setup(cfg Config) error {
	format := cfg.Format
	if format == "" {
		format = FormatJSON
	}
	var encoder zapcore.Encoder
	switch format {
	case FormatJSON:
		encoder = zapcore.NewJSONEncoder(encoderConfig())
	case FormatConsole:
		// Console output is read by people, so use the familiar all-caps
		// level labels; machine-readable JSON keeps lowercase levels.
		console := encoderConfig()
		console.EncodeLevel = zapcore.CapitalLevelEncoder
		encoder = zapcore.NewConsoleEncoder(console)
	default:
		return fmt.Errorf("unsupported log format %q", format)
	}
	if cfg.Level < zapcore.DebugLevel || cfg.Level > zapcore.FatalLevel {
		return fmt.Errorf("invalid log level %d", cfg.Level)
	}
	writer := cfg.Writer
	if writer == nil {
		// stderr may be a journald socket; don't let a blocked sink hold the
		// zap writer lock and stall control-plane work such as heartbeats.
		async := newAsyncLogWriter(os.Stderr)
		writer = async
		currentAsyncWriter.Store(async)
	} else {
		currentAsyncWriter.Store(nil)
	}
	level := zap.NewAtomicLevelAt(cfg.Level)
	logger := zap.New(
		zapcore.NewCore(encoder, zapcore.Lock(zapcore.AddSync(writer)), level),
		zap.AddCaller(), zap.AddStacktrace(zapcore.ErrorLevel),
	)
	if cfg.Service != "" {
		logger = logger.With(zap.String("service", cfg.Service))
	}
	if cfg.Version != "" {
		logger = logger.With(zap.String("version", cfg.Version))
	}
	current.Store(logger)
	currentLevel.Store(&level)
	configured.Store(true)
	return nil
}

func encoderConfig() zapcore.EncoderConfig {
	cfg := zap.NewProductionEncoderConfig()
	cfg.TimeKey = "time"
	cfg.EncodeTime = zapcore.ISO8601TimeEncoder
	cfg.EncodeLevel = zapcore.LowercaseLevelEncoder
	cfg.EncodeDuration = zapcore.MillisDurationEncoder
	return cfg
}

// ReportStartupError writes err through the configured logger and flushes it.
// Before Setup it falls back to a plain stderr line because there is no logger
// to attach service/version fields yet. It never exits the process.
func ReportStartupError(err error) {
	if err == nil {
		return
	}
	if !Configured() {
		fmt.Fprintln(os.Stderr, err)
		return
	}
	L().Error("startup failed", Err(err))
	Sync()
}

// ParseFormat converts a configured value to a Format. Empty or invalid values
// fall back and print one warning to stderr so boot does not depend on it.
func ParseFormat(value string, fallback Format) Format {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "":
		return fallback
	case string(FormatJSON):
		return FormatJSON
	case string(FormatConsole):
		return FormatConsole
	default:
		fmt.Fprintf(os.Stderr, "ignoring invalid log format %q; using %q\n", value, fallback)
		return fallback
	}
}

// ParseLevel converts a configured value to a level, falling back on error.
func ParseLevel(value string, fallback zapcore.Level) zapcore.Level {
	value = strings.ToLower(strings.TrimSpace(value))
	if value == "" {
		return fallback
	}
	var level zapcore.Level
	if err := level.UnmarshalText([]byte(value)); err != nil {
		fmt.Fprintf(os.Stderr, "ignoring invalid log level %q; using %q\n", value, fallback)
		return fallback
	}
	return level
}
