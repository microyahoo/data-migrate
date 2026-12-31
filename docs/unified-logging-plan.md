# Unified Logging Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace every ad-hoc logging entry point (stdlib `log`, injected `*log.Logger`, `logf` callbacks, hand-built `key=value` strings) with one zap-based `internal/logging` package that emits real levels, fields and request context.

**Architecture:** A single `internal/logging` package owns the global `*zap.Logger` (atomic pointer), the log context (`request_id`/`task_id`/`shard_id`), staged-error tagging and redaction. Call sites use `logging.L()` or `logging.FromContext(ctx)` directly; `observability` keeps database/Redis error classification and exposes it as zap fields. Default output is JSON on stderr; console and level are configurable.

**Tech Stack:** Go 1.25, `go.uber.org/zap` v1.28.0, `go.uber.org/zap/zaptest/observer`, `github.com/stretchr/testify`.

**Design:** [`docs/unified-logging-design.md`](unified-logging-design.md)

---

## 附录 A：批量调用点转换契约

Task 6–8 的所有批量改写都适用本契约。每个文件改完后必须用该任务的验收命令确认，不允许遗留。

### A.1 获取 logger

| 场景 | 写法 |
|---|---|
| 函数有 `ctx context.Context` | `logging.FromContext(ctx)` |
| ctx 可能已带某些 ID，需要补缺失的 ID | `logging.FromContextWith(ctx, logging.LogContext{TaskID: ...})`（已有值优先，不产生重复字段） |
| 无 ctx（后台循环、init 之外的纯计算） | `logging.L()` |
| 需要子系统前缀 | 在消息里保留前缀，例如 `"diff manifest: source listing failed"` |
| 结构体已有 logger 字段 | 改为 `*zap.Logger`，构造时默认 `logging.L()` |
| 长生命周期组件（scheduler、api.Server、agentserver、leader、store、agent Client/Executor/Supervisor、rcloneclient） | etcd 风格注入：构造默认 `zap.NewNop()`，由 main 注入 `logging.L()`；请求路径用 `logging.FromContextOf(ctx, s.lg)` |

**禁止**把 logger 存进包级变量（`var logger = logging.L()`）：`Setup` 在 `main` 里才执行，包级缓存会永远拿到 `Nop`。每次调用点现取，atomic load 可忽略。

### A.2 消息与字段

- 消息：保留原句主干，小写英文，去掉 `task %s:`、`worker=%s`、`error=%v` 等变量与内嵌 `key=value`。
- 变量全部转字段，snake_case，沿用现有名字。
- 空值字符串用 `logging.OptString(key, value)`。
- 不要把 `task_id`/`shard_id` 同时放在 `FromContext(ctx)` 的显式字段里：ctx 已有值时会输出重复 key。需要补 ctx 缺失的 ID 时用 `logging.FromContextWith(ctx, logging.LogContext{...})`。
- 错误：普通链路 `logging.Err(err)`；核心链路（database/auth/http/collection）用 observability 包内的 `errorFields(describeError(err))`。
- 时长：`zap.Float64("duration_ms", float64(d)/float64(time.Millisecond))`。
- 布尔：`zap.Bool`；整数：`zap.Int`/`zap.Int64`/`zap.Uint64`。

### A.3 级别判定

| 关键词 / 语义 | 级别 |
|---|---|
| 启动、配置生效、状态迁移、创建/完成、统计汇总、连接建立 | `Info` |
| `failed`、`error`、`unavailable`、连接断开、数据丢失、无法恢复 | `Error` |
| `WARNING`、`slow`、`canceled`、`retry`、`degraded`、`superseded`、`stale`、`ignored`、`skipped`、`dropped`（预期内竞态） | `Warn` |
| 每文件 / 每分片 / 每行的明细进度 | `Debug` |
| 初始化失败且必须立即退出 | `Fatal`（优先改为返回 error） |

**凡是降为 `Debug` 的消息，必须在提交信息里逐条列出**，供评审确认不会静音运维依赖的信息。

### A.4 典型改写

```go
// 1. 错误
// before
log.Printf("diff manifest %s: source list failed worker=%s error=%v", t.ID, src.Worker.ID, err)
// after
logging.FromContext(ctx).Error("diff manifest: source listing failed",
    zap.String("task_id", t.ID),
    zap.String("worker_id", src.Worker.ID),
    logging.Err(err))

// 2. 启动/状态迁移
// before
log.Printf("worker %s (%s) scheduling %s", id, worker.RCAddr, state)
// after
logging.L().Info("worker scheduling state changed",
    zap.String("worker_id", id),
    zap.String("rc_addr", worker.RCAddr),
    zap.String("status", state))

// 3. WARNING
// before
log.Printf("WARNING: AUTHENTICATION AND AUTHORIZATION ARE DISABLED - every request has administrator access")
// after
logging.L().Warn("authentication and authorization are disabled; every request has administrator access")

// 4. 高频明细 → Debug
// before
log.Printf("scan task %s: dir_list shards=%d dirs=%d root_files=%d batch_size=%d", task.ID, shards, dirs, roots, batch)
// after
logging.FromContext(ctx).Debug("scan: dir_list shard plan",
    zap.String("task_id", task.ID), zap.Int("shards", shards),
    zap.Int("dirs", dirs), zap.Int("root_files", roots), zap.Int("batch_size", batch))

// 5. 字段拼接 helper
// before
func (m smartShardMeasurement) statsFields() string { return fmt.Sprintf(" entries=%d ...", ...) }
smartShardLog(task, outcome, source, fmt.Sprintf(" list_files=%d%s", files, m.statsFields()), started)
// after
func (m smartShardMeasurement) statsFields() []zap.Field { return []zap.Field{zap.Int64("entries", m.Entries), ...} }
logging.FromContext(ctx).Info("smart_shard: plan",
    append([]zap.Field{zap.String("task_id", task.ID), zap.String("outcome", outcome),
        zap.String("source", source), zap.Int("list_files", files)}, m.statsFields()...)...)
```

### A.5 初始化失败

```go
// before
log.Fatalf("connect postgres: %v", err)
// after（runServer 返回 error）
return fmt.Errorf("connect postgres: %w", err)
// 无法返回（goroutine、必须退出的位置）
logging.L().Error("connect postgres", logging.Err(err))
os.Exit(1)
```

### A.6 验收命令

```bash
grep -n '"log"' <file>                         # 必须无输出
grep -n '\blog\.\(Printf\|Println\|Print\|Fatal\|Fatalf\)' <file>  # 必须无输出
go build ./... && go test <package>
```

---

## Task 1+2: 引入 zap 依赖并实现 `internal/logging` 核心

> **执行顺序修正**：`go mod tidy` 会删除未被任何文件 import 的依赖，`go mod vendor`
> 也只复制被 import 的包。因此 zap 必须在 `internal/logging` 首次 import 之后再执行
> tidy+vendor，否则 vendor 树里没有 zap 源码，后续 `-mod=vendor` 构建会失败。
> 依赖引入与核心包合并为一个任务、一个提交。

**Files:**
- Modify: `go.mod`, `go.sum`, `vendor/modules.txt`, `vendor/go.uber.org/**`
- Create: `internal/logging/logging.go`
- Test: `internal/logging/logging_test.go`

（`go get` 在写测试前执行也可以，但 `go mod tidy` / `go mod vendor` 必须等
`internal/logging/logging.go` 存在之后再执行。）

**Files:**
- Create: `internal/logging/logging.go`
- Test: `internal/logging/logging_test.go`

- [ ] **Step 1: 写失败测试**

```go
package logging_test

import (
	"bytes"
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
	require.Contains(t, buffer.String(), `"worker_id": "worker-a"`)
	require.NotContains(t, buffer.String(), `"level"`)
}

// zap v1.28 的 console encoder 固定把字段包渲染成紧凑 JSON（不是 key=value），
// 且 console 分支使用大写级别；JSON 分支保持小写。

func TestParseFormatAndLevelFallBack(t *testing.T) {
	require.Equal(t, logging.FormatConsole, logging.ParseFormat("CONSOLE", logging.FormatJSON))
	require.Equal(t, logging.FormatJSON, logging.ParseFormat("bogus", logging.FormatJSON))
	require.Equal(t, zapcore.DebugLevel, logging.ParseLevel("DEBUG", zapcore.InfoLevel))
	require.Equal(t, zapcore.WarnLevel, logging.ParseLevel("warn", zapcore.InfoLevel))
	require.Equal(t, zapcore.InfoLevel, logging.ParseLevel("bogus", zapcore.InfoLevel))
}
```

- [ ] **Step 2: 运行确认失败**

Run: `go test ./internal/logging`
Expected: FAIL — `internal/logging` 不存在

- [ ] **Step 3: 实现**

`internal/logging/logging.go`:

```go
// Package logging is the single logging entry point for every DataFlux binary.
// It owns the process-wide zap logger, the request context fields and the
// redaction rules; no package may import the standard library "log" instead.
package logging

import (
	"fmt"
	"io"
	"os"
	"strings"
	"sync/atomic"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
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
	current    atomic.Pointer[zap.Logger]
	configured atomic.Bool
)

func init() { current.Store(zap.NewNop()) }

// L returns the process-wide logger. Call it at the use site; never cache the
// result in a package-level variable, because Setup runs after package init.
func L() *zap.Logger { return current.Load() }

// SetLogger swaps the global logger and returns a restore function. It is
// intended for tests and for bootstrap code that must restore state.
func SetLogger(logger *zap.Logger) func() {
	previous := current.Swap(logger)
	previousConfigured := configured.Swap(false)
	return func() {
		current.Store(previous)
		configured.Store(previousConfigured)
	}
}

// Configured reports whether Setup has run successfully.
func Configured() bool { return configured.Load() }

// Sync flushes buffered log entries. Call it on shutdown.
func Sync() { _ = L().Sync() }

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
		writer = os.Stderr
	}
	logger := zap.New(
		zapcore.NewCore(encoder, zapcore.Lock(zapcore.AddSync(writer)), cfg.Level),
		zap.AddCaller(), zap.AddStacktrace(zapcore.ErrorLevel),
	)
	if cfg.Service != "" {
		logger = logger.With(zap.String("service", cfg.Service))
	}
	if cfg.Version != "" {
		logger = logger.With(zap.String("version", cfg.Version))
	}
	current.Store(logger)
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
```

- [ ] **Step 4: 引入并 vendor zap 依赖**

```bash
go get go.uber.org/zap@v1.28.0
go mod tidy
go mod vendor
```

Run: `grep -n 'go.uber.org/zap' vendor/modules.txt`
Expected: `# go.uber.org/zap v1.28.0` 行，且 `vendor/go.uber.org/zap/` 目录存在

- [ ] **Step 5: 运行测试**

Run: `go test ./internal/logging -run 'TestSetup|TestParseFormatAndLevel' -v`
Expected: PASS

- [ ] **Step 6: 编译**

Run: `go build ./...`
Expected: 无输出

- [ ] **Step 7: 提交**

```bash
git add go.mod go.sum vendor internal/logging
git commit -m "feat(logging): add zap dependency and global logger with setup/parsing"
```

---

## Task 3: 日志上下文、错误与测试辅助

**Files:**
- Create: `internal/logging/context.go`
- Create: `internal/logging/errors.go`
- Create: `internal/logging/loggingtest/loggingtest.go`
- Test: `internal/logging/context_test.go`, `internal/logging/errors_test.go`

- [ ] **Step 1: 写失败测试**

`internal/logging/context_test.go`:

```go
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

func TestWithLoggerOverridesGlobal(t *testing.T) {
	core, observed := observer.New(zapcore.DebugLevel)
	ctx := logging.WithLogger(context.Background(), zap.New(core))
	logging.FromContext(ctx).Warn("scoped")
	require.Equal(t, "scoped", observed.All()[0].Message)
}
```

`internal/logging/errors_test.go`:

```go
package logging_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/microyahoo/dataflux/internal/logging"
)

type fakeCause struct{ text string }

func (c fakeCause) Error() string { return c.text }

func TestErrorStagePreservesCauseAndFirstStageWins(t *testing.T) {
	cause := fakeCause{text: "database unavailable"}
	err := logging.WithErrorStage("business_snapshot",
		errors.Join(cause, logging.WithErrorStage("queues", cause)))
	require.ErrorIs(t, err, cause)
	require.Equal(t, "queues", logging.StageOf(err))
	require.Equal(t, "business_snapshot", logging.StageOf(logging.WithErrorStage("business_snapshot", cause)))
	require.Nil(t, logging.WithErrorStage("unused", nil))
}

func TestErrRedactsCredentials(t *testing.T) {
	err := fakeCause{text: `connect https://user:secret@example.com/x access_key=AKIA123 token=abc&sig=zzz`}
	field := logging.Err(err)
	require.Contains(t, field.String, "[REDACTED]")
	require.NotContains(t, field.String, "secret")
	require.NotContains(t, field.String, "AKIA123")
}

func TestOptStringSkipsEmpty(t *testing.T) {
	require.Equal(t, "", logging.OptString("k", "").Key)
	require.Equal(t, "k", logging.OptString("k", "v").Key)
}
```

- [ ] **Step 2: 运行确认失败**

Run: `go test ./internal/logging`
Expected: FAIL — `WithLogContext`、`Err` 等未定义

- [ ] **Step 3: 实现 context.go**

```go
package logging

import (
	"context"

	"go.uber.org/zap"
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

// WithLogger attaches a scoped logger to ctx.
func WithLogger(ctx context.Context, logger *zap.Logger) context.Context {
	return context.WithValue(ctx, loggerKey{}, logger)
}

// FromContext returns the ctx-scoped logger with the request fields attached.
// Without a ctx logger it falls back to the process-wide logger.
func FromContext(ctx context.Context) *zap.Logger {
	logger, _ := ctx.Value(loggerKey{}).(*zap.Logger)
	if logger == nil {
		logger = L()
	}
	fields := LogContextFrom(ctx)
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
	if len(contextFields) == 0 {
		return logger
	}
	return logger.With(contextFields...)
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
```

- [ ] **Step 4: 实现 errors.go**

```go
package logging

import (
	"errors"

	"go.uber.org/zap"

	"github.com/microyahoo/dataflux/internal/errtext"
)

// Err renders a redacted error field. Credentials in URLs, access keys,
// passwords, tokens and signed-URL parameters are masked before logging.
func Err(err error) zap.Field {
	if err == nil {
		return zap.Skip()
	}
	return zap.String("error", errtext.Redact(err.Error()))
}

// OptString emits a field only when value is non-empty.
func OptString(key, value string) zap.Field {
	if value == "" {
		return zap.Skip()
	}
	return zap.String(key, value)
}

type stagedError struct {
	stage string
	cause error
}

func (failure *stagedError) Error() string { return failure.cause.Error() }
func (failure *stagedError) Unwrap() error { return failure.cause }

// WithErrorStage tags err with the stage that failed. The innermost stage wins:
// tagging an already-staged error returns it unchanged.
func WithErrorStage(stage string, err error) error {
	if err == nil {
		return nil
	}
	var staged *stagedError
	if errors.As(err, &staged) {
		return err
	}
	return &stagedError{stage: safeLogID(stage), cause: err}
}

// StageOf returns the stage recorded by WithErrorStage, if any.
func StageOf(err error) string {
	var staged *stagedError
	if errors.As(err, &staged) {
		return staged.stage
	}
	return ""
}
```

- [ ] **Step 5: 实现测试辅助包**

`internal/logging/loggingtest/loggingtest.go`:

```go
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
// returns both the logger and the captured entries.
func New(t testing.TB) (*zap.Logger, *observer.ObservedLogs) {
	t.Helper()
	core, observed := observer.New(zapcore.DebugLevel)
	logger := zap.New(core)
	t.Cleanup(logging.SetLogger(logger))
	return logger, observed
}
```

- [ ] **Step 6: 从 observability 删除已迁移的 API**

编辑 `internal/observability/logging.go`：删除 `LogContext`、`WithLogContext`、
`LogContextFrom`、`safeLogID`、`WithErrorStage`、`stagedError` 及其方法。
`describeError` 保留，stage 来源改为：

```go
	if stage := logging.StageOf(err); stage != "" {
		description.stage = stage
	}
```

同包内两处上下文调用同步改名并新增 import：

- `internal/observability/http.go:86`：`WithLogContext` → `logging.WithLogContext`
- `internal/observability/http.go:117`、`database.go:160,165`：`LogContextFrom` → `logging.LogContextFrom`

- [ ] **Step 7: 更新全部跨包引用**

把下列文件中的 `observability.WithErrorStage`、`observability.WithLogContext`、
`observability.LogContextFrom`、`observability.LogContext` 全部改为
`logging.*`，并把 import `"github.com/microyahoo/dataflux/internal/observability"`
替换为或补充 `"github.com/microyahoo/dataflux/internal/logging"`：

- `internal/api/business_metrics.go`（18）
- `internal/api/business_inventory_metrics.go`（1）
- `internal/api/diff_manifest.go`（1）
- `internal/api/insight_tasks.go`（2）
- `internal/api/metrics.go`（3）
- `internal/api/openapi.go`（1）
- `internal/api/request_store.go`（5）
- `internal/api/task_visibility.go`（2）
- `internal/api/request_logging_test.go`（3）
- `internal/api/task_visibility_logging_test.go`（1）
- `internal/api/manifest_request_logging_test.go`（1）
- `internal/api/insight_request_logging_test.go`（1）
- `internal/auth/logging.go`（1）
- `internal/auth/logging_test.go`（1）
- `internal/auth/middleware.go`（5）

`observability.LogContext{}` 字面量改为 `logging.LogContext{}`。

- [ ] **Step 8: 格式检查**

Run: `gofmt -l internal/logging internal/observability internal/api internal/auth`
Expected: 无输出

- [ ] **Step 9: 全仓编译与相关测试**

```bash
go build ./...
go test ./internal/logging/... ./internal/observability/... ./internal/auth/... ./internal/api/...
```
Expected: PASS（api 的日志调用仍是 stdlib，不影响编译）

验收引用清理：

```bash
grep -rn 'observability\.\(WithErrorStage\|WithLogContext\|LogContextFrom\|LogContext\)' --include='*.go' --exclude-dir=vendor .
```
Expected: 无输出

- [ ] **Step 10: 提交**

```bash
git add internal/logging internal/observability internal/api internal/auth
git commit -m "refactor(logging): move log context and staged errors out of observability"
```

---

## Task 4: observability 结构化

**Files:**
- Modify: `internal/observability/http.go:24,30,118`
- Modify: `internal/observability/database.go:33,38,152-168`
- Modify: `internal/observability/exporter.go:53,103,218,249`
- Modify: `internal/observability/business_exporter.go:20,41,45,121`
- Modify: `internal/observability/logging.go`（新增包内 `errorFields`，改写 `failureLogState.log`）
- Test: `internal/observability/logging_test.go`, `database_logging_test.go`, `collection_logging_test.go`, `http_response_failure_test.go`

- [ ] **Step 1: 写失败测试**

在 `internal/observability/logging_test.go` 增加：

```go
func TestErrorFieldsExposeCategoryNotMessage(t *testing.T) {
	failure := logging.WithErrorStage("database.connection",
		&pgconn.PgError{Code: "08006", Message: "private-error", Detail: "private-detail"})
	values := make(map[string]string)
	for _, field := range errorFields(describeError(failure)) {
		values[field.Key] = field.String
	}
	require.Equal(t, "database.connection", values["stage"])
	require.Equal(t, "connection", values["error_type"])
	require.Equal(t, "08006", values["sqlstate"])
	require.Equal(t, "*pgconn.PgError", values["error_kind"])
	require.NotContains(t, fmt.Sprint(values), "private")
}
```

- [ ] **Step 2: 运行确认失败**

Run: `go test ./internal/observability -run TestErrorFields`
Expected: FAIL — `errorFields` 未定义

- [ ] **Step 3: 新增 errorFields 并改写 collection 日志**

在 `internal/observability/logging.go` 新增（import 增加 `go.uber.org/zap` 与
`github.com/microyahoo/dataflux/internal/logging`，删除不再使用的 `log`）：

```go
// errorFields renders a classified error as the four operator-visible fields.
// The underlying message is never included. The kind is the unwrapped root
// type, matching how http and collection classify the same error.
func errorFields(details errorDescription) []zap.Field {
	return []zap.Field{
		zap.String("stage", details.stage),
		zap.String("error_type", details.category),
		zap.String("sqlstate", details.code),
		zap.String("error_kind", details.kind),
	}
}
```

database/http/collection 三条链路都通过 `append(baseFields, errorFields(details)...)`
展开；database 失败路径先用 `logging.WithErrorStage("database."+operation, err)`
标记再 `describeError`，使 `stage=database.<operation>` 进入日志。

`failureLogState.log` 改为：

```go
func (event collectionLogEvent) log(logger *zap.Logger, collector string, elapsed time.Duration) {
	if !event.write {
		return
	}
	durationMS := float64(elapsed) / float64(time.Millisecond)
	if event.recovered {
		logger.Info("collection recovered",
			zap.String("collector", collector),
			zap.Float64("duration_ms", durationMS),
			zap.Uint64("suppressed", event.suppressed))
		return
	}
	logger.Error("collection failed",
		zap.String("collector", collector),
		zap.String("stage", event.details.stage),
		zap.Float64("duration_ms", durationMS),
		zap.String("error_type", event.details.category),
		zap.String("sqlstate", event.details.code),
		zap.String("error_kind", event.details.kind),
		zap.Uint64("suppressed", event.suppressed))
}
```

- [ ] **Step 4: 迁移 http.go**

```go
type HTTPMetrics struct {
	...
	logger *zap.Logger
}

func NewHTTPMetrics() *HTTPMetrics {
	...
	return &HTTPMetrics{
		logger: logging.L(),
		...
	}
}
```

日志行替换为：

```go
				fields := logging.LogContextFrom(ctx)
				metrics.logger.Error("http request failed",
					logging.OptString("request_id", fields.RequestID),
					zap.String("method", method),
					zap.String("route", route),
					zap.String("status", status),
					zap.Bool("response_failed", responseFailed),
					zap.Float64("duration_ms", float64(time.Since(started))/float64(time.Millisecond)),
					logging.OptString("task_id", fields.TaskID),
					logging.OptString("shard_id", fields.ShardID),
					zap.String("stage", details.stage),
					zap.String("error_type", details.category),
					zap.String("sqlstate", details.code),
					zap.String("error_kind", details.kind))
```

`http.go` 的 `log` import 删除，新增 `go.uber.org/zap` 与
`github.com/microyahoo/dataflux/internal/logging`。

- [ ] **Step 5: 迁移 database.go**

字段改为 `logger *zap.Logger`，构造改为 `logging.L()`。日志段：

```go
	if result == "error" {
		RecordRequestError(ctx, logging.WithErrorStage("database."+operation, err))
		logger := metrics.logger
		details := describeError(err)
		fields := logging.LogContextFrom(ctx)
		logFields := []zap.Field{
			logging.OptString("request_id", fields.RequestID),
			logging.OptString("task_id", fields.TaskID),
			logging.OptString("shard_id", fields.ShardID),
			zap.String("database", database),
			zap.String("pool", pool),
			zap.String("operation", operation),
			zap.Float64("duration_ms", float64(elapsed)/float64(time.Millisecond)),
			zap.String("error_type", details.category),
			zap.String("sqlstate", details.code),
			zap.String("error_kind", details.kind),
			logging.OptString("sql_fingerprint", fingerprint),
		}
		if details.category == "canceled" {
			logger.Warn("database operation failed", logFields...)
		} else {
			logger.Error("database operation failed", logFields...)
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
```

- [ ] **Step 6: 迁移 exporter.go / business_exporter.go**

字段类型改 `*zap.Logger`，构造默认 `logging.L()`；`event.log(exporter.logger, ...)` 签名已在上一步改为 `*zap.Logger`。

- [ ] **Step 7: 更新测试辅助与断言**

四个测试文件的 import 增加 `go.uber.org/zap`、`go.uber.org/zap/zapcore`、
`go.uber.org/zap/zaptest/observer`，删除 `log`。

`database_logging_test.go`、`collection_logging_test.go`、`http_response_failure_test.go`、
`logging_test.go` 中所有 `log.New(&output, "", 0)` 改为：

```go
	core, observed := observer.New(zapcore.DebugLevel)
	metrics.logger = zap.New(core)
```

**不要**用 `loggingtest.New(t)` 替换全局 logger：`database_logging_test.go` 使用
`t.Parallel`，全局替换会与其他并行测试竞争。`observability` 的日志路径都通过注入字段
输出，直接用 observer 构造注入 logger 即可。

`logging_test.go` 的 `TestFailureLogStateRateLimitAndRecovery` 直接构造 logger，
改为：

```go
	core, observed := observer.New(zapcore.DebugLevel)
	logger := zap.New(core)
	state.record(now.Add(3*time.Minute), errors.New("private-error-with-password")).log(logger, "worker", time.Second)
	recovered.log(logger, "worker", time.Millisecond)
	entries := observed.All()
	require.Len(t, entries, 2)
	require.Equal(t, "collection failed", entries[0].Message)
	require.Equal(t, zapcore.ErrorLevel, entries[0].Level)
	require.Equal(t, "collection recovered", entries[1].Message)
	require.Equal(t, zapcore.InfoLevel, entries[1].Level)
	require.NotContains(t, fmt.Sprint(entries[0].ContextMap()), "private")
```

断言从字符串包含改为读取 observer：

```go
	entries := observed.All()
	require.NotEmpty(t, entries)
	require.Equal(t, zapcore.ErrorLevel, entries[len(entries)-1].Level)
	fields := entries[len(entries)-1].ContextMap()
	require.Equal(t, "postgres", fields["database"])
	require.Equal(t, "business", fields["pool"])
	require.Equal(t, "select", fields["operation"])
	require.Equal(t, testCase.errorType, fields["error_type"])
	require.Equal(t, testCase.sqlState, fields["sqlstate"])
	require.Contains(t, fields, "error_kind")
	require.NotContains(t, fmt.Sprint(fields), "private")
```

`TestLogContextMergesAndRejectsUnsafeIDs` 已在 Task 3 移到 `internal/logging`，
从本包删除。`TestErrorStagePreservesCause` 保留：输入改用 `logging.WithErrorStage`，
对 `describeError` 的断言不变。

- [ ] **Step 8: 运行测试**

Run: `go test ./internal/observability/...`
Expected: PASS

- [ ] **Step 9: 提交**

```bash
git add internal/observability
git commit -m "refactor(observability): emit structured zap logs for http/database/collection"
```

---

## Task 5: auth 结构化

**Files:**
- Modify: `internal/auth/logging.go`
- Modify: `internal/auth/middleware.go:23,73-82,456`
- Test: `internal/auth/logging_test.go`

- [ ] **Step 1: 写失败测试**

```go
func TestAuthFailureIsWarnWithFields(t *testing.T) {
	_, observed := loggingtest.New(t)
	ctx := logging.WithLogContext(context.Background(), logging.LogContext{RequestID: "request-1"})
	logAuthFailure(ctx, "bearer", http.StatusUnauthorized, errIAMDenied)
	entries := observed.All()
	require.Len(t, entries, 1)
	require.Equal(t, zapcore.WarnLevel, entries[0].Level)
	require.Equal(t, "auth failed", entries[0].Message)
	fields := entries[0].ContextMap()
	require.Equal(t, "request-1", fields["request_id"])
	require.Equal(t, "bearer", fields["stage"])
	require.Equal(t, float64(http.StatusUnauthorized), fields["status"])
	require.Equal(t, "denied", fields["error_type"])
}
```

- [ ] **Step 2: 运行确认失败**

Run: `go test ./internal/auth -run TestAuthFailureIsWarn`
Expected: FAIL

- [ ] **Step 3: 实现**

`internal/auth/logging.go`：去掉 logger 参数，签名改为
`logAuthFailure(ctx, stage, status, err)`，输出改为：

```go
	logging.FromContext(ctx).Warn("auth failed",
		zap.String("stage", stage),
		zap.Int("status", status),
		zap.String("error_type", category),
		zap.Int("upstream_status", upstreamStatus))
```

**删除** `Guard.logger` 字段和 `NewGuard` 里的 `logging.L()` 初始化：auth 的所有
日志点都有 ctx，用 `FromContext` 可以避免 Guard 在 `logging.Setup` 之前构造时把
全局 `Nop` logger 固定下来。`iam.go` 的 `logAuthFailure(ctx, nil, ...)` 同步去掉 `nil`。
`middleware.go:456` 的 `log.Printf("auth: IAM password login succeeded for user %q", username)`
改为：

```go
	logging.FromContext(ctx).Info("auth: IAM password login succeeded", zap.String("username", username))
```

- [ ] **Step 4: 运行测试**

Run: `go test ./internal/auth/...`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add internal/auth
git commit -m "refactor(auth): emit structured warn logs for auth failures"
```

---

## Task 6: internal/api 迁移（201 处）

按附录 A 转换。每个子任务完成后立即编译、跑该包测试并提交；子任务之间不共享未完成的改动。

### Task 6.1: `internal/api/api.go`（107 处）

**Files:**
- Modify: `internal/api/api.go`

- [ ] **Step 1: 按附录 A 逐条改写**

重点判断：

| 站点类型 | 例子 | 级别 |
|---|---|---|
| 启动/完成/状态切换 | `"worker %s (%s) scheduling %s"`、`"promoted task %s from importing to running"` | `Info` |
| 失败 | `"upload paths task %s: import failed: %v"`、`"create shard %s: %v"` | `Error` |
| 竞态丢弃/过期/忽略 | `"superseded"`、`"stale"`、`"ignored failure because"`、`"skipped %d line(s) outside source root"` | `Warn` |
| 每文件/每分片明细 | `"imported %d lines, %d shards created"`（逐批） | `Debug` |

有 ctx 的方法一律 `logging.FromContext(ctx)`；无 ctx 的纯函数用 `logging.L()`。
`HandleManifestShardWritten` 一类 gRPC 回调使用其入参 ctx。

- [ ] **Step 2: 编译**

Run: `go build ./internal/api`
Expected: 无输出

- [ ] **Step 3: 测试**

Run: `go test ./internal/api`
Expected: PASS

- [ ] **Step 4: 验收**

Run: `grep -n '\blog\.\(Printf\|Println\|Print\|Fatal\|Fatalf\)' internal/api/api.go`
Expected: 无输出

- [ ] **Step 5: 提交**

```bash
git add internal/api/api.go
git commit -m "refactor(api): convert api.go logging to structured zap"
```

### Task 6.2: diff/manifest 文件组

**Files:**
- Modify: `internal/api/diff_manifest.go`（24）
- Modify: `internal/api/manifest_download.go`（17）
- Modify: `internal/api/manifest_imports.go`（9）
- Modify: `internal/api/manifest_reader.go`（1）

- [ ] **Step 1: 改写**

消息前缀保留（`"diff manifest: ..."`、`"manifest export: ..."`），变量进字段；
`error=%v` 改 `logging.Err(err)`；`error=%v; canceling active operations` 中的
`retryable` 作为 `zap.Bool("retryable", ...)`，`stage` 作为字段。

- [ ] **Step 2: 编译并测试**

Run: `go build ./internal/api && go test ./internal/api`
Expected: PASS

- [ ] **Step 3: 验收**

Run: `grep -n '\blog\.' internal/api/diff_manifest.go internal/api/manifest_download.go internal/api/manifest_imports.go internal/api/manifest_reader.go`
Expected: 无输出

- [ ] **Step 4: 提交**

```bash
git add internal/api
git commit -m "refactor(api): convert manifest and diff logging to structured zap"
```

### Task 6.3: 其余 api 文件

**Files（按 count 递减）:**
- Modify: `internal/api/openapi.go`（11）
- Modify: `internal/api/remote_sync.go`（6）
- Modify: `internal/api/list_first_copy.go`（6）
- Modify: `internal/api/diff_precheck.go`（5）
- Modify: `internal/api/diff_transport.go`（4）
- Modify: `internal/api/smart_shard.go`（3）+ `statsFields()/dirsForLog()` 改为 `[]zap.Field`
- Modify: `internal/api/pool.go`（2）、`insight_cancel.go`（2）、`hub.go`（2）
- Modify: `internal/api/insight_export.go`（1）、`artifact_paths.go`（1）

- [ ] **Step 1: 改写 smart_shard 的字段 helper**

```go
func (m smartShardMeasurement) statsFields() []zap.Field {
	fields := []zap.Field{
		zap.Int64("entries", m.Entries),
		zap.Int64("readable", m.Readable),
		zap.Int64("bytes", m.Bytes),
		zap.Int64("dirs", m.Dirs),
		zap.Bool("dirs_known", m.DirsKnown),
		zap.Float64("cv", m.CV),
	}
	if m.WorkerID != "" {
		fields = append(fields, zap.String("worker_id", m.WorkerID))
	}
	return fields
}
```

`statsFields()` 原实现包含的其余字段按原样保留为 zap 字段。

`smartShardLog` 改为：

```go
func smartShardLog(ctx context.Context, task *model.Task, outcome, source string, fields []zap.Field, started time.Time) {
	logging.FromContext(ctx).Info("smart_shard: sharding decision",
		append([]zap.Field{
			zap.String("task_id", task.ID),
			zap.String("outcome", outcome),
			zap.String("source", source),
			zap.Int64("total_ms", time.Since(started).Milliseconds()),
		}, fields...)...)
}
```

调用点把 `fmt.Sprintf(" list_files=%d%s", files, m.statsFields())` 替换为
`append([]zap.Field{zap.Int("list_files", files)}, m.statsFields()...)`。

- [ ] **Step 2: 改写其余文件**

按附录 A。`remote_sync` 的 `elapsed=%s` 改 `zap.Float64("elapsed_ms", ...)`；
`reason=no-workers` 改为 `zap.String("reason", "no_workers")`；`hub.go` 的 Redis
发布失败 `Error`，订阅成功 `Info`。

- [ ] **Step 3: 编译、测试、验收**

```bash
go build ./internal/api
go test ./internal/api
grep -rn '\blog\.\(Printf\|Println\|Print\|Fatal\|Fatalf\)' internal/api
```
Expected: 构建与测试 PASS；grep 无输出

- [ ] **Step 4: 提交**

```bash
git add internal/api
git commit -m "refactor(api): convert remaining api logging and smart-shard field helpers"
```

---

## Task 7: 其余 server 侧包（85 处）

**Files:**
- Modify: `internal/scheduler/scheduler.go`（28）
- Modify: `internal/agentserver/server.go`（27）
- Modify: `internal/store/task.go`（11）、`internal/store/business_observation.go`（1）
- Modify: `internal/leader/elector.go`（7）
- Modify: `internal/agent/rcloneclient/client.go`（8）
- Modify: `internal/config/config.go`（3）

- [ ] **Step 1: scheduler**

`logDispatchWait` 的限流状态机保留，输出改为：

```go
	logging.L().Warn("scheduler: dispatch waiting",
		zap.String("task_id", task.ID),
		zap.String("task_name", task.Name),
		zap.String("task_type", task.TaskType),
		zap.String("shard_id", shard.ID),
		zap.String("plans", formatTransferPlans(s.transferPlans(task))),
		zap.String("pool", snapshot.pool),
		zap.Int("task_worker_limit", taskWorkerShardLimit(task)),
		zap.Int("workers_total", snapshot.totalWorkers),
		zap.Int("workers_matching", snapshot.matchingWorkers),
		zap.Int("workers_available", snapshot.availableWorkers),
		zap.Int("pool_available", snapshot.homePoolAvailable),
		zap.Int("task_limit_reached", snapshot.taskLimitReached),
		zap.Int("worker_limit_reached", snapshot.workerLimitReached),
		zap.Int("unavailable", snapshot.unavailableWorkers),
		zap.Int("drained", snapshot.drainedWorkers),
		zap.Int("unpinned", snapshot.unpinnedWorkers),
		zap.Int("wrong_pool", snapshot.wrongPoolWorkers),
		zap.Int("wrong_plan", snapshot.wrongPlanWorkers),
		zap.Any("mount_remotes", snapshot.mountRemotes),
		zap.Any("mount_excluded", snapshot.mountExclusions),
		zap.Int("suppressed", suppressed),
		zap.String("reason", dispatchErr.Error()),
		logging.OptString("diagnostic_error", snapshot.diagnosticError))
```

测试 `TestDispatchWaitLogIsTaskScopedAndRateLimited` 改为
`logger, observed := loggingtest.New(t)`，断言：

```go
	require.Len(t, observed.FilterMessage("scheduler: dispatch waiting").All(), 1)
	fields := observed.FilterMessage("scheduler: dispatch waiting").All()[0].ContextMap()
	require.Equal(t, "task-limited", fields["task_id"])
	require.Equal(t, "large sync", fields["task_name"])
	require.Equal(t, int64(1), fields["task_worker_limit"])
	require.Equal(t, int64(1), fields["task_limit_reached"])
```

（`taskWorkerShardLimit`、`dispatchCapacitySnapshot` 的字段与 `suppressed` 均为
`int`，observer 的 `ContextMap()` 返回 `int64`，因此断言写 `int64(1)`。）

- [ ] **Step 2: agentserver / store / leader / rcloneclient / config**

按附录 A。`config.go:201,208` 的 `WARNING:` 改 `logging.L().Warn`；`config.go:362`
的环境变量忽略告警改 `Warn`，非法值保留回退行为。

- [ ] **Step 3: 编译、测试、验收**

```bash
go build ./internal/scheduler ./internal/agentserver ./internal/store ./internal/leader ./internal/agent/rcloneclient ./internal/config
go test ./internal/scheduler ./internal/agentserver ./internal/store ./internal/leader ./internal/agent/rcloneclient ./internal/config
grep -rn '\blog\.\(Printf\|Println\|Print\|Fatal\|Fatalf\)' internal/scheduler internal/agentserver internal/store internal/leader internal/agent/rcloneclient internal/config
```
Expected: PASS；grep 无输出

- [ ] **Step 4: 提交**

```bash
git add internal/scheduler internal/agentserver internal/store internal/leader internal/agent/rcloneclient internal/config
git commit -m "refactor(server): convert scheduler/agentserver/store/leader/rcloneclient logging"
```

---

## Task 8: Agent 删除 `Logf` 回调（176 处）

**Files:**
- Modify: `internal/agent/client.go`（40 处 `c.logf`，`ClientConfig.Logf` 字段）
- Modify: `internal/agent/executor.go`（89 处 `e.logf`，`ExecutorConfig.Logf` 字段）
- Modify: `internal/agent/diff_manifest.go`（15）
- Modify: `internal/agent/manifest_split.go`（9）
- Modify: `internal/agent/manifest_transport.go`（5）
- Modify: `internal/agent/manifest_staging.go`（4）
- Modify: `internal/agent/supervisor.go`（3，`SupervisorConfig.Logf`、`Supervisor.logf`）
- Modify: `internal/agent/smart_shard.go`（3）
- Modify: `internal/agent/list_manifest.go`（3）、`list_top_level.go`（2）
- Test: `internal/agent/client_watchdog_test.go`、`client_watchdog_e2e_test.go`、`client_handshake_test.go`、`client_reconnect_test.go`、`executor_test.go`、`smart_shard_test.go`、`manifest_integration_test.go`

- [ ] **Step 1: 删除配置字段**

```go
// internal/agent/client.go
type ClientConfig struct {
	...
	// 删除: Logf func(string, ...any)
}

// internal/agent/executor.go
type ExecutorConfig struct {
	...
	// 删除: Logf func(string, ...any)
}

// internal/agent/supervisor.go
type SupervisorConfig struct {
	...
	// 删除: Logf func(string, ...any)
}
type Supervisor struct {
	...
	// 删除: logf func(string, ...any)
}
```

同时删除 `Client.logf`、`Executor.logf` 两个方法与 `supervisor.go` 中所有
`if s.logf != nil { s.logf(...) }` 分支（改为直接 `logging.L().Info/Warn/Error`）。

- [ ] **Step 2: 改写 176 个调用点**

按附录 A。`c.logf` / `e.logf` 的每个调用替换为 `logging.L().<Level>(msg, fields...)`
或 `logging.FromContext(ctx).<Level>(...)`（方法内 ctx 可用时优先 FromContext）。
`executor.go` 有 `e.ctx` 字段，后台路径用 `logging.FromContext(e.ctx)`。

典型：

```go
// before
c.logf("Agent control stream opening server=%s", c.cfg.ServerAddress)
// after
logging.FromContext(ctx).Info("Agent control stream opening", zap.String("server", c.cfg.ServerAddress))

// before
e.logf("manifest staging copyfile task_id=%s attempt_id=%s source=%s destination=%s src_fs=%q src_remote=%q",
	taskID, attemptID, sourceSpec, localPath, sourceFS, sourceRemote)
// after
logging.FromContext(ctx).Info("manifest staging copyfile",
	zap.String("task_id", taskID), zap.String("attempt_id", attemptID),
	zap.String("source", sourceSpec), zap.String("destination", localPath),
	zap.String("src_fs", sourceFS), zap.String("src_remote", sourceRemote))
```

- [ ] **Step 3: 修正测试**

删除所有 `Logf:` 初始化行与 `watchdogTestLogf`。测试默认使用全局 `Nop` logger，
不会产生输出；只有当测试需要断言日志时才调用 `loggingtest.New(t)`。

若测试依赖 `logs.Logf` 收集子进程输出，保留该结构体本身，仅删除传给 `ClientConfig`
的那一行；其内部 `Logf` 方法与 Client 无关。

- [ ] **Step 4: 编译、测试、验收**

```bash
go build ./internal/agent/...
go test ./internal/agent/...
grep -rn '\.logf(\|Logf:' internal/agent
```
Expected: PASS；grep 无输出

- [ ] **Step 5: 提交**

```bash
git add internal/agent
git commit -m "refactor(agent): remove Logf callbacks and emit structured zap logs"
```

---

## Task 9: 三个 main 接线

**Files:**
- Modify: `cmd/server/main.go`（52 处）
- Modify: `cmd/agent/main.go`（10 处 + 3 处 `Logf: log.Printf`）
- Modify: `cmd/migrate/main.go`（7 处）
- Modify: `internal/agentconfig/config.go`（新增 `agent.log_level` / `agent.log_format`）
- Modify: `deploy/baremetal/agent.toml.example`
- Modify: `dataflux.toml.example`（server 日志说明）

- [ ] **Step 1: server 接线**

`main()` 增加 `logFormatFlag`：

```go
	rootCmd.Flags().StringVar(&logFormatFlag, "log-format", "", "log format: json (default) or console")
	rootCmd.Flags().BoolVar(&debugFlag, "debug", false, "enable verbose debug logging")
```

`logFormatFlag` 加入 `main` 的 var 块，并作为新参数传给 `runServer`：

```go
		RunE: func(cmd *cobra.Command, args []string) error {
			return runServer(cfgFile, addrFlag, grpcAddrFlag, metricsAddrFlag, pgFlag, redisFlag, logFormatFlag, debugFlag)
		},
...
func runServer(cfgFile, addrFlag, grpcAddrFlag, metricsAddrFlag, pgFlag, redisFlag, logFormatFlag string, debugFlag bool) error {
```

`runServer` 在 `cfg.ApplyEnv()` + flags 覆盖后、任何业务日志之前：

```go
	defaultLevel := zapcore.InfoLevel
	if debugFlag {
		defaultLevel = zapcore.DebugLevel
	}
	if err := logging.Setup(logging.Config{
		Format:  logging.ParseFormat(firstNonEmpty(os.Getenv("DATAFLUX_LOG_FORMAT"), logFormatFlag), logging.FormatJSON),
		Level:   logging.ParseLevel(os.Getenv("DATAFLUX_LOG_LEVEL"), defaultLevel),
		Service: "server",
		Version: cfg.Server.Version,
	}); err != nil {
		return fmt.Errorf("configure logging: %w", err)
	}
	defer logging.Sync()
```

新增本地 helper：

```go
func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}
```

`runServer` 之前（配置加载/校验阶段）的 `log.Fatalf` 改为
`return fmt.Errorf(...)`；Setup 之后的 `log.Printf` 按附录 A 改写；必须立即退出的
位置保留 `logging.L().Fatal`（zap Fatal 会 `os.Exit(1)`）。

- [ ] **Step 2: agent config 增加日志字段**

`internal/agentconfig/config.go` 的 `AgentConfig` 增加：

```go
	LogLevel  string `toml:"log_level"`
	LogFormat string `toml:"log_format"`
```

`Default()` 的 `Agent` 增加：

```go
		LogLevel:  "info",
		LogFormat: "json",
```

`ApplyEnv()` 增加：

```go
	applyString(&c.Agent.LogLevel, "DATAFLUX_LOG_LEVEL")
	applyString(&c.Agent.LogFormat, "DATAFLUX_LOG_FORMAT")
```

- [ ] **Step 3: agent 接线**

在 `ApplyEnv()` 成功之后、`log.Printf("Agent runtime environment...")` 之前：

```go
	if err := logging.Setup(logging.Config{
		Format:  logging.ParseFormat(cfg.Agent.LogFormat, logging.FormatJSON),
		Level:   logging.ParseLevel(cfg.Agent.LogLevel, zapcore.InfoLevel),
		Service: "agent",
		Version: cfg.Agent.Version,
	}); err != nil {
		return fmt.Errorf("configure logging: %w", err)
	}
	defer logging.Sync()
```

删除 3 处 `Logf: log.Printf,` 与 `log` import；10 处 `log.Printf` 按附录 A 改写。

- [ ] **Step 4: migrate 接线**

`main()` 开头：

```go
	if err := logging.Setup(logging.Config{
		Format:  logging.ParseFormat(os.Getenv("DATAFLUX_LOG_FORMAT"), logging.FormatJSON),
		Level:   logging.ParseLevel(os.Getenv("DATAFLUX_LOG_LEVEL"), zapcore.InfoLevel),
		Service: "migrate",
		Version: dbmigrations.LatestVersionString(),
	}); err != nil {
		fmt.Fprintln(os.Stderr, "configure logging:", err)
	}
	defer logging.Sync()
```

`Version` 直接用现有常量格式化，不新增导出 API：

```go
		Version: fmt.Sprintf("%d", dbmigrations.LatestVersion),
```

`log.Fatalf` 改为 `return fmt.Errorf(...)`（cobra RunE 已返回 error）；
`log.Printf("PostgreSQL schema is at version %d", ...)` 改为
`logging.L().Info("PostgreSQL schema version", zap.Any("version", dbmigrations.LatestVersion))`。

- [ ] **Step 5: 文档示例**

`deploy/baremetal/agent.toml.example` 的 `[agent]` 段增加：

```toml
# Agent 进程日志。json 供采集，console 供本地开发。
log_level = "info"   # debug | info | warn | error
log_format = "json"  # json | console
```

`dataflux.toml.example` 顶部说明增加：

```toml
# Server 日志通过 --log-format / DATAFLUX_LOG_FORMAT（json|console）
# 与 --debug / DATAFLUX_LOG_LEVEL（debug|info|warn|error）配置，默认 json+info。
```

- [ ] **Step 6: 编译、测试、验收**

```bash
go build ./cmd/...
go test ./cmd/... ./internal/agentconfig/...
grep -rn '"log"' cmd internal/agentconfig
```
Expected: PASS；grep 无输出

- [ ] **Step 7: 提交**

```bash
git add cmd internal/agentconfig deploy/baremetal/agent.toml.example dataflux.toml.example
git commit -m "refactor(cmd): configure zap logging from flags, env and agent TOML"
```

---

## Task 10: CI 门禁与文档

**Files:**
- Modify: `Makefile`（新增 `lint-logs` target，挂到 `check`；CI 的 lint job 已执行 `make check`，无需改 `.gitlab-ci.yml`）
- Modify: `README.md`（日志章节）
- Create: `internal/logging/logging_guard_test.go`

- [ ] **Step 1: 写门禁测试**

`internal/logging/logging_guard_test.go` 放在仓库根之外无法扫描全仓；改用 Makefile 脚本。
测试只覆盖包内约定：

```go
package logging_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/microyahoo/dataflux/internal/logging"
)

func TestGlobalLoggerDefaultsToNop(t *testing.T) {
	restore := logging.SetLogger(logging.L())
	defer restore()
	require.NotNil(t, logging.L())
	require.False(t, logging.Configured())
}
```

- [ ] **Step 2: Makefile 门禁**

在 `lint` target 之后新增：

```make
lint-logs:
	@echo "==> checking logging entry points"
	@bad=$$(grep -rn --include='*.go' --exclude-dir=vendor --exclude-dir=node_modules '"log"' . | grep -v '^\./internal/logging/' || true); \
	if [ -n "$$bad" ]; then echo "$$bad"; echo "stdlib log import is only allowed in internal/logging"; exit 1; fi
	@bad=$$(grep -rn --include='*.go' --exclude='*_test.go' --exclude-dir=vendor 'logf(' internal cmd || true); \
	if [ -n "$$bad" ]; then echo "$$bad"; echo "custom logf callbacks are forbidden"; exit 1; fi
	@bad=$$(grep -rn --include='*.go' --exclude='*_test.go' --exclude-dir=vendor '\blog\.\(Printf\|Println\|Print\|Fatal\|Fatalf\)' internal cmd || true); \
	if [ -n "$$bad" ]; then echo "$$bad"; echo "use internal/logging instead of stdlib log"; exit 1; fi
```

把 `lint-logs` 加入 `.PHONY` 与 `check` 依赖：

```make
check: lint lint-logs test
```

- [ ] **Step 3: 跑门禁**

Run: `make lint-logs`
Expected: 无输出、退出码 0

- [ ] **Step 4: README 日志章节**

在 `README.md` 的运维/部署章节新增：

```markdown
### 日志

所有进程使用统一的 `internal/logging`（zap）输出结构化日志：

- 默认 JSON 到 stderr，字段包含 `service`、`version`、`level`、`caller`，
  HTTP/DB 链路自动带 `request_id`、`task_id`、`shard_id`。
- Server：`--log-format json|console`、`--debug`、`DATAFLUX_LOG_LEVEL`。
- Agent：`agent.log_level`、`agent.log_format`（TOML）或
  `DATAFLUX_LOG_LEVEL`、`DATAFLUX_LOG_FORMAT`。
- 错误文本经 `errtext.Redact` 脱敏；database/auth/http 链路只记录分类字段。
```

- [ ] **Step 5: 全量检查**

```bash
make fmt
make lint-logs
go build ./...
go test ./...
```
Expected: 全部 PASS

- [ ] **Step 6: 提交**

```bash
git add Makefile README.md internal/logging
git commit -m "test(ci): enforce unified logging entry points and document configuration"
```

---

## 验收清单

- [ ] `grep -rn '"log"' --include='*.go' --exclude-dir=vendor .` 只命中 `internal/logging`
- [ ] `grep -rn '\.logf(\|Logf:' --include='*.go' --exclude='*_test.go' --exclude-dir=vendor .` 无输出
- [ ] `grep -rn '\blog\.\(Printf\|Println\|Print\|Fatal\|Fatalf\)' --include='*.go' --exclude='*_test.go' --exclude-dir=vendor .` 无输出
- [ ] `go build ./... && go vet ./... && go test ./...` 全绿
- [ ] `make lint-logs` 退出码 0
- [ ] `observability` 的 `NotContains "private"` 安全断言仍通过
- [ ] 三个进程分别以 JSON/console、info/debug 启动，日志字段与级别符合设计
- [ ] 提交信息中列出所有降为 `Debug` 的消息

## 风险与回滚

每个 Task 独立提交、独立测试，失败时 `git revert <commit>` 即可回滚该批。
Task 1 引入的 zap 依赖可保留；Task 2–3 的 `internal/logging` 在 Task 10 之前不与旧日志路径冲突，
可先合入而不影响行为。