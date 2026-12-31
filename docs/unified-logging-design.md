# DataFlux 日志统一 — 设计

日期：2026-11-24
状态：已批准，待实现

本文说明如何把 Server、Agent、Migrate 三个进程的日志统一到单一的
[`go.uber.org/zap`](https://github.com/uber-go/zap) 底座，消灭 stdlib `log`、
注入式 `*log.Logger`、`logf` 回调三种并存的入口，并把当前"消息里手写
`level=` / `key=value`"的伪结构化日志升级为真正的级别与字段。

## 1. 背景

当前仓库没有任何第三方日志库，日志由三种自建方式拼出：

| 形态 | 位置 | 规模（非测试） |
|---|---|---|
| stdlib 全局 `log.Printf/Fatalf` | api 201、cmd/server 52、scheduler 28、agentserver 27、store 12、cmd/agent 10、rcloneclient 8、leader 7、cmd/migrate 7、config 3、auth 1 | 356 处 |
| 注入式 `*log.Logger` 字段 | `observability` 的 http/database/exporter/business_exporter，`auth/middleware.go` | 5 个字段 |
| 自封装 `logf func(string, ...any)` 回调 | `agent.Client`、`agent.Executor`、agent `Supervisor`、`agentconfig` | 176 个调用点 |
| 手工字段拼接 helper | `smartShardMeasurement.statsFields()`、`dirsForLog()` 等 | 若干 |

由此带来三个问题：

1. **没有真正的级别**。级别是写进消息文本的 `level=error` / `level=warn`，
   所有日志走同一输出流，无法按级别过滤或采样。
2. **没有真正的字段**。消息里是 `task_id=%q worker_id=%s` 文本，只能 `grep`，
   无法被 JSON 采集端解析。
3. **入口不统一**。同一类事件在不同包可能走 `log.Printf`、`metrics.logger.Printf`
   或 `cfg.Logf`，格式与上下文（`request_id/task_id/shard_id`）覆盖不一致。

## 2. 目标与非目标

目标：

- 全仓库只有一种日志调用方式：`internal/logging` 包，底座为 zap。
- 级别（Debug/Info/Warn/Error/Fatal）、字段、请求上下文都是一等公民。
- 默认输出 JSON 到 stderr，可切换 console 便于本地开发。
- 核心链路（database / auth / HTTP）保留"只记分类字段、不记底层错误原文"的
  安全约束；其余链路记录原文但统一脱敏。

非目标：

- 不接管日志文件轮转。deploy 侧继续用重定向 / 容器采集。
- 不改 `dmctl` 的终端输出：它是用户界面，不是日志，保持 `fmt`。
- 不改 rclone 子进程自己的日志文件与 `--log-level` 机制。
- 不引入日志聚合后端（ELK/Loki）的客户端代码。

## 3. 选型

| 候选 | 结论 |
|---|---|
| **`go.uber.org/zap`** | **采用**。级别、字段、JSON/console 编码器、采样、调用方信息齐全；是 k8s 生态（zapr）的常用底座；`go.uber.org/atomic` 已是现有间接依赖，模块缓存中已有 zap，`go mod vendor` 可离线完成。 |
| `logr` + `zapr` | 否决。logr v1 接口只有 `Info/Error/V(level)`，没有 `Warn`、没有 printf；本代码有大量 warn 语义与 356 处 printf，迁移成本更高。 |
| `log/slog` | 否决（相对 zap）。零依赖且够用，但用户明确要求第三方库；采样、编码器生态弱于 zap。 |

版本：`go.uber.org/zap v1.28.0`（最新），间接依赖 `go.uber.org/multierr v1.11.0`。

## 4. 架构

### 4.1 `internal/logging` 包

新增包，唯一持有 logger 与日志上下文。依赖仅 `internal/errtext` + zap，不产生环。

```go
type Config struct {
    Format  Format          // FormatJSON（默认）| FormatConsole
    Level   zapcore.Level   // 默认 Info
    Service string          // "server" | "agent" | "migrate"
    Version string
}

func Setup(cfg Config) error          // main 里调用一次；失败写 stderr 并返回错误
func Sync()                           // 退出前 flush
func L() *zap.Logger                  // 包级根 logger（atomic.Pointer，测试可替换）
func FromContext(ctx context.Context) *zap.Logger // 附加 request_id/task_id/shard_id
func FromContextOf(ctx context.Context, base *zap.Logger) *zap.Logger // 同上，但以注入的 logger 为底
func FromContextWith(ctx context.Context, fields LogContext) *zap.Logger // 只补缺失字段，避免重复
func FromContextWithOf(ctx context.Context, base *zap.Logger, fields LogContext) *zap.Logger
func WithLogger(ctx context.Context, logger *zap.Logger) context.Context
func SetLogger(logger *zap.Logger) (restore func()) // 替换全局，返回恢复函数（测试用）
func Configured() bool                             // Setup 是否已成功执行
func Level() zapcore.Level                         // 当前进程级别（未 Setup 时为 Info）
func SetLevel(level zapcore.Level) error           // 编程式调整
func SetOperationalLevel(value string) (zapcore.Level, error) // debug|info|warn|error
var ErrNotConfigured error
func Injected(lg *zap.Logger) bool                 // 是否为真实 logger（非 Nop）
func ResolveLogger(component string, lg *zap.Logger) *zap.Logger // Setup 后未注入则 panic
func ReportStartupError(err error)                 // 启动失败：已配置走 Error + Sync，否则裸 stderr

// 错误
func Err(err error) zap.Field           // zap.String("error", errtext.Redact(err.Error()))
func WithErrorStage(stage string, err error) error
func StageOf(err error) string

// 可选字段
func OptString(key, value string) zap.Field // value 为空时返回 zap.Skip()
```

`Setup` 行为：

- JSON：ISO8601 时间、小写 `level`、`caller` 常开、`stacktrace` 仅 Error 级别、
  根字段 `service`、`version`。
- Console：zap 的 console encoder，供本地开发。
- 输出固定 `os.Stderr`。
- 默认 logger 为 `zap.NewNop()`，未调用 `Setup` 的进程/测试不会产生噪声；
  三个 main 必须在任何业务日志前调用 `Setup`。

### 4.2 日志上下文的归属迁移

`observability.LogContext`、`WithLogContext`、`LogContextFrom`、
`WithErrorStage`、`stagedError` 是纯日志设施，移入 `internal/logging`：

- `logging.WithErrorStage(stage, err)` / `logging.StageOf(err)`
- `observability` 保留 `RecordRequestError`、`MarkExpectedHTTPError` 与各
  Metrics/Exporter，改为 import `logging`。
- `observability.describeError` / `databaseErrorType` 依赖 pgconn/redis 分类，
  继续留在 observability，并新增包内 helper：
  `errorFields(details errorDescription) []zap.Field`，返回 stage / error_type /
  sqlstate / error_kind，由 database/http/collection 三条链路共用。
  `error_kind` 统一取 unwrap 后的根类型（与 http 原有行为一致）。
  `logging` 不引入数据库依赖。
- 现有 `observability.WithErrorStage` 的 33 个调用点改为 `logging.WithErrorStage`。

### 4.2.1 组件注入（参考 etcd 的 `lg` 模式）

全局 `L()` 只用于 `main` 装配和无法注入的散点；长生命周期组件显式持有
`*zap.Logger`，与 etcd 一致：

- 已迁移：`scheduler.Scheduler`、`api.Server`、`agentserver.Server`、
  `leader.Elector`、`store.PG`、`agent.Client` / `agent.Executor` /
  `agent.Supervisor`、`agent/rcloneclient.Client`。
- 注入方式：构造函数/配置默认 `zap.NewNop()`；server 侧组件用 `WithLogger`
  option 或 `Config.Logger`，agent 侧用 `ClientConfig.Logger` /
  `ExecutorConfig.Logger` / `SupervisorConfig.Logger` 或
  `rcloneclient.WithLogger`。`cmd/server`、`cmd/agent` 在 Setup 后取一次
  `logger := logging.L()` 并注入全部组件。
- 组件内用 `s.lg`（无 ctx）或 `logging.FromContextOf(ctx, s.lg)`（请求路径，
  照常附加 request_id/task_id/shard_id），不再读取全局。
- 测试通过注入 observer logger（`zap.New(observer.New(...).Core())`）断言日志，
  不再替换全局；未注入的组件默认静默。
- 构造期不变量：`logging.Setup` 之后，组件构造时未注入 logger（nil 或
  `zap.NewNop()`）会 panic（`logging.ResolveLogger`），避免静默丢日志；Setup
  之前（单测）回退 Nop。因此同一测试进程里调用过 `Setup` 之后，不能再构造未注入
  的组件；测试用 `loggingtest.New` 拿到 observer 后必须注入到被测组件，组件不会
  回退到全局 logger。
- `Injected` 用 `Core().Enabled(FatalLevel)` 判定：Nop core 恒为 false，Setup
  构建的 core 在任意配置级别下都启用 Fatal；自定义 `LevelEnabler` 若排除 Fatal
  会被误判，属于已知假设。
- 例外：`internal/config` 的启动校验发生在组件创建之前，仍用 `L()`；
  `observability` 早已是字段注入（默认进程 logger）；`auth` 的 2 处请求日志
  走 `FromContext`。

这样既保留 HTTP 请求关联字段，又消除组件内部的全局读取，测试不依赖全局状态。

### 4.3 observability / auth 的 logger 字段

`observability` 的 4 个 `*log.Logger` 字段改为 `*zap.Logger`，构造时默认取
`logging.L()`。保留字段注入而不是全部改全局，原因：
`internal/observability/database_logging_test.go` 使用 `t.Parallel`，注入可避免测试
并发替换全局 logger。

`auth` 不保留 logger 字段：所有 auth 日志点都有 `ctx`，统一用
`logging.FromContext(ctx)`。这样可以避免 `NewGuard` 在 `logging.Setup` 之前构造时
把全局 `Nop` logger 固定下来。`auth.logAuthFailure` 的 `level=warn` 变为真正的 `Warn`。

`failureLogState` 的限流/恢复/抑制计数语义保持不变，输出改为字段。

### 4.4 Agent 的 `Logf` 回调删除

删除 `ClientConfig.Logf`、`ExecutorConfig.Logf`、`Supervisor` 的 `logf` 字段、
`agentconfig` 中的相关传递与 `cmd/agent/main.go` 的 `Logf: log.Printf` 注入。
`agent` 内部改为使用注入的 `lg` 与 `logging.FromContextOf(ctx, lg)`。

测试中的 `Logf: t.Logf` / `discard` 改为：
- 需要捕获：`loggingtest.New(t)` 的 observer 注入到组件（`ClientConfig.Logger` 等）
- 不需要：不注入，构造期在测试里回退 `zap.NewNop()`

### 4.5 运行时日志级别

`Setup` 用 `zap.NewAtomicLevelAt` 创建 core 的 LevelEnabler；所有组件 logger 都是
同一 core 的子 logger，因此改一次级别对全进程立即生效，无需重启，也与注入式
`lg`/`FromContextOf` 完全兼容。

- Server：管理员 `GET/PUT /api/admin/log-level`，PUT body `{"level":"debug"}`；
  active/standby 部署下普通 HTTP 只在 primary 可用，因此该接口作用于 primary 进程。
- Agent：本地 admin（默认 `127.0.0.1:9081`）`GET/PUT /log-level`，每台单独调整。
- 只接受 `debug|info|warn|error`，避免运维接口引入可 panic 的 dpanic/panic。
- 级别是进程内存状态，重启回落到 `--debug` / `DATAFLUX_LOG_LEVEL` / TOML；
  不持久化、不跨副本/不批量下发（需要时再走方案 B/C）。
- `dmctl log-level show` / `dmctl log-level set --level debug|info|warn|error --yes`
  封装 Server 端接口；Agent 仍用本地 admin。

## 5. 调用点迁移规则

| 现状 | 迁移后 |
|---|---|
| `log.Printf("diff manifest %s: source list failed worker=%s error=%v", id, w, err)` | `logger.Error("source listing failed", zap.String("task_id", id), zap.String("worker_id", w), logging.Err(err))` |
| `log.Printf("WARNING: ...")` | `logger.Warn(...)` |
| `log.Printf("Agent worker=%s ... connecting to %s", ...)` | `logger.Info("connecting to server", zap.String("worker_id", ...), ...)` |
| `log.Fatalf("connect postgres: %v", err)` | 初始化失败：`logger.Error("connect postgres", logging.Err(err)); return err`（优先返回错误；必须立即退出处保留 `logger.Fatal`） |
| `metrics.logger.Printf("database operation failed level=%s ...")` | `metrics.logger.Error("database operation failed", fields...)`（级别由 `error_type` 决定，canceled → Warn） |
| `e.logf(...)` / `c.logf(...)` | 直接调 `logging.L()` / `logging.FromContext(ctx)` |
| `statsFields() string`（`"a=%s b=%d"`） | 返回 `[]zap.Field`，日志处 `logger.Info(msg, fields...)` |

### 5.1 级别判定

一次性人工过完 329 条消息：

- 启动、配置加载、状态迁移、统计汇总、连接建立 → `Info`
- `failed` / `error` / `dropped` / `unavailable` / 连接断开 / 数据丢失 → `Error`
- `WARNING` / `slow` / `canceled` / `retry` / `degraded` / 降级回退 → `Warn`
- 高频逐条进度（每文件、每分片明细）→ `Debug`（`--debug` 打开）
- `Fatal*` → `Fatal`（保留原"初始化失败即退出"语义）

实现计划中必须列出每条降为 `Debug` 的消息及原级别，作为评审清单，避免误把
运维依赖的日志静音。

### 5.2 消息与字段规范

- 消息：短句、小写英文、不以标点结尾；去掉 `task %s:` 前缀和 msg 内嵌
  `key=value`，变量全部进字段。
- 字段名沿用现有 snake_case，保证看板与 grep 平滑迁移：
  `service version task_id worker_id shard_id attempt_id job_id stage status
  outcome source fs region mode list_type lines bytes duration_ms error
  error_type sqlstate error_kind suppressed collector`
- 时长统一 `zap.Float64("duration_ms", ms)`，与现有 `duration_ms=%.3f` 对齐。
- 空值用 `logging.OptString` 跳过，避免字段噪声。
- 错误：
  - 核心链路（database/auth/http/collection）只用 observability 包内的
    `errorFields`，不出现原文；级别随分类变化（canceled → Warn）。
  - 其余链路用 `logging.Err(err)`，原文经 `errtext.Redact` 脱敏。

## 6. 配置

| 进程 | 级别 | 格式 |
|---|---|---|
| `cmd/server` | 现有 `--debug`（Debug）或 `DATAFLUX_LOG_LEVEL`（优先） | `--log-format` / `DATAFLUX_LOG_FORMAT` |
| `cmd/agent` | TOML `log_level` + `DATAFLUX_LOG_LEVEL` | TOML `log_format` + `DATAFLUX_LOG_FORMAT` |
| `cmd/migrate` | 同上（env） | 同上 |

- 默认 `INFO` + `JSON`，输出 stderr。
- 非法值：写一条 stderr 警告后回退默认值，不阻止启动（与现有
  `DATAFLUX_*` 参数的处理一致）。
- `cmd/server` 先加载配置（service/version 来自配置），再 `logging.Setup`；
  配置加载/校验失败直接 `fmt.Fprintln(os.Stderr, ...)` + 返回 error。
  Setup 之后的失败用 `logging.L().Error(...)` + 返回 error，不再 `log.Fatalf`。
- `cmd/agent` 同理：先加载 TOML（日志配置在 TOML/环境变量里），再 Setup。

## 7. 测试策略

先写测试再迁移（TDD）：

1. `internal/logging` 包测试先行：
   - `Setup` 的 JSON/console/级别生效，非法配置回退。
   - `FromContext` 合并 `request_id/task_id/shard_id`，空值与非法 ID 被过滤
     （沿用 `safeLogID` 规则）。
   - `WithLogger` / `SetLogger` 可替换且恢复函数生效；`Configured` 反映 Setup 状态。
   - `Err` 对 URL 凭据、`access_key`、`token`、签名参数脱敏。
   - `OptString` 空值返回 `zap.Skip()`。
2. 逐包迁移并更新受影响断言：
   `observability/logging_test.go`、`database_logging_test.go`、
   `collection_logging_test.go`、`http_response_failure_test.go`、
   `auth/logging_test.go`、`scheduler_test.go`（`log.Writer/SetFlags` 捕获）。
   断言从 `require.Contains(output, "level=error")` 改为 observer 的
   `Entry.Level` / `Entry.ContextMap()`。
3. 守卫测试：
   - 核心链路日志中不出现底层错误原文（沿用现有 `NotContains "private"`）。
   - 相同的错误在 1 分钟内重复出现只记一条并累计 `suppressed`。
4. CI 门禁（Makefile target + `.gitlab-ci.yml`）：
   - 除 `internal/logging` 外禁止 import `"log"`。
   - 非测试代码禁止出现 `logf(` 自定义回调。
   - 每批迁移后 `go build ./... && go vet ./... && go test ./...` 通过。

## 8. 实施批次

每批独立可回滚，且必须绿灯后再进入下一批：

1. `feat(logging)`：新增 `internal/logging` + 测试 + zap/multierr 依赖 + vendor。
2. `refactor(auth,observability)`：4 个 logger 字段、auth 改上下文取 logger、错误分类、上下文迁移。
3. `refactor(api)`：201 处（最大批），含 `smart_shard.go` 字段 helper。
4. `refactor(scheduler,agentserver,store,leader,rcloneclient,config)`：其余 server 侧。
5. `refactor(agent)`：删除 176 处 `Logf` 与相关配置传递。
6. `refactor(cmd)`：server/agent/migrate 的 `Setup`、flag/env、TOML。
7. `docs(ci)`：README 日志章节、CI 门禁、运维字段映射表。

## 9. 风险

| 风险 | 对策 |
|---|---|
| 一次性 500+ 处 diff，审查困难 | 按包分批提交，每批独立测试；调用点机械转换，语义变更集中在级别与错误字段 |
| 运维现有 grep / 看板依赖人类可读单行 | 字段名沿用 snake_case；console 格式可回退；文档给出新旧字段映射 |
| 部分高频日志降为 Debug 后"变少了" | 默认 Info 保持现状可见性；Debug 清单逐条评审；`--debug` 可恢复 |
| 全局 logger 被测试并发替换 | 核心链路保留注入字段；`SetLogger` 仅用于非 parallel 测试，并行测试用 `WithLogger` 注入 context |
| vendor 更新引入新依赖 | 仅 zap + multierr；proxy 与模块缓存均可达 |
| 忘记 `Setup` 导致无日志 | 默认 Nop 但三个 main 首行即 Setup；新增启动 smoke 测试断言 Setup 已调用 |