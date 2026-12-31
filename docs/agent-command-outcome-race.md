# Agent 命令终态与结果事件的乱序：单文件源扫描误判的根因与修复

> 代码基准：分支 `fix/agent-command-outcome-event-race`，基于 `86de0ea`（测试环境 事故版本）。
> 涉及文件：`internal/store/agent_commands_pg.go`、`internal/store/agent_uow.go`、
> `internal/store/agent_uow_pg.go`、`internal/agentserver/server.go`、
> `internal/agentcontract/command_error.go`、`migrations/000058_agent_commands_closed_by.*`、
> `internal/api/openapi.go`、`internal/api/api.go`。

## 0. 一页结论

1. 一条命令的"终态"和"终态原因"由**两条不同的消息**写入 `agent_commands`：
   - **回执 ACK**（终态）：走控制流，**不排队**，只写 `status`；
   - **`command_result` durable event**：走 Agent 的 SQLite outbox，**按连续序号排队**，一次 UPDATE 同时写 `status + last_error`。
2. outbox 积压时 ACK 会**超车**事件，命令行出现"已经 failed、但 `last_error` 还是 NULL"的中间态。
3. 旧实现把这个中间态当结果：状态终态 5 秒后仍无详情，就合成
   `"...error details were not delivered..."` 交给调用方。扫描正是靠错误文本里的
   `is a file not a directory` 判断"源是单文件"，合成文本不含这句 → 扫描失败，
   而不是改写成单文件拷贝。
4. 2026-11-25 测试环境 事故的时间线（命令 `c560a9f2`）：19:39:36 创建，终态 ACK 在创建后
   **≤12s** 到达，`command_result` 在创建后 **30s**（19:40:06）才落库——即 ACK 之后
   至少 **18s**。调用方在事件落库前 **12.8s** 就拿到了占位文本，`auto-scan` 失败
   311 次；同一批路径在事件不积压时 100 次全部成功。
5. 修复规则：**终态命令只有在 `command_result` 事件落库后才对调用方算完成**；
   事件确实不会再来时（命令 deadline，或终态写入后 `commandResultEventWait = 60s`）
   才报告"缺失"，并给出可区分的错误。上界不能靠调用方预算——scan 的 30 分钟 ctx
   会把一次丢事件拖成 30 分钟挂起（见 4.1）。
6. 已用 PG 集成测试把规则钉死（见第 5 节）：3 个存储层用例在旧代码上直接失败，
   另有两个用例锁住等待上界与 `closed_by` 语义。

## 1. 两条消息的差异

| 消息 | 是否按序号排队 | 写入路径 | 携带内容 | 写入 SQL |
|---|---|---|---|---|
| 回执 ACK（终态） | **否**（控制流直发） | `agentserver.handleIncoming` → `AdvanceCommandFromReconciliation` | 仅 `status` | `SET status=$3, last_error=COALESCE($4,last_error), updated_at=$5`（`$4` 为空 → 不覆盖） |
| `command_result` durable event | **是**（Agent SQLite outbox，按 `durable_sequence`） | `AcceptDurableEvent` → `applyDurableEvent` | `status` + `error` 详情 / `result_id` | `SET status=$2, last_error=CASE WHEN $2='failed' THEN ... END`（同一事务一条 UPDATE） |

Agent 侧 `client.go` 对每条收到的命令回 ACK 时带上本地持久化状态
（`PersistedCommandState = CommandStatus(commandID)`）：重投一条已经执行完的命令，
它会回一个终态 ACK，而不是重新执行。outbox 满/积压时，事件排在后面，
ACK 先到 Server。

## 2. 事故时序（测试环境，2026-11-25，命令 `c560a9f2-f3f7-4d02-b447-c305a255a147`）

| 时刻（+08） | 事件 | 数据 |
|---|---|---|
| 19:39:36.944 | Server 创建 `list_top_level` 命令（pending） | `agent_commands.created_at` |
| 19:39:3x | Agent 执行完毕：`fsinfo` 判定为文件，入队 `command_result` seq=1875，回终态 ACK | Agent 侧 SQLite outbox |
| ≤19:39:49 | Server 收到终态 ACK，`status=failed`，`last_error=NULL`（`updated_at` 至少已过 5 秒） | 行状态可推断 |
| 19:39:54 | 调用方（scan）读到 failed + 空详情，5 秒宽限已过 → 合成"details not delivered"，扫描失败 | `auto-scan failed` 日志 |
| 19:40:06.842 | `command_result` seq=1875 落库，`last_error` 写入真实详情 | `shard_events.received_at` |
| 19:40:06.845 | 命令行被事件路径更新（failed→failed 允许） | `agent_commands.updated_at` |

由上表可推：创建→事件 **30s**；创建→终态 ACK **≤12s**（19:39:54 的调用方读取已满足
5 秒宽限，说明 `updated_at` ≤19:39:49）；因此 **ACK→事件的空窗 ≥18s**（最坏约 30s，
取决于 ACK 多早到达）。调用方则在事件落库前 12.8s 放弃了等待。

`last_error` 内容（事件带的原文，注意这正是扫描需要的信号）：

```
ERROR_CODE_RCLONE_UNAVAILABLE / stage=list_top_level
technical_message: source "/mnt/public-data-a1/user/alice/.../obj-00000001-16k.bin":
                   is a file not a directory
```

## 3. 为什么这会打掉单文件扫描

`internal/api/api.go` 的 `doScanDirList`：

```go
listing, err := s.listTopLevelForScan(...)
if err != nil {
    if isNotADirectoryErr(err) {          // 字符串匹配 "is a file not a directory"
        return s.doScanSingleFile(ctx, task)
    }
    return nil, fmt.Errorf("list top-level for scan: %w", err)
}
```

`isNotADirectoryErr` 只看**文本**。事件未到时 `agentserver.Execute` 返回的是
`Agent command list_top_level failed: Agent reported command ... details were not delivered`，
不含该句 → 不进单文件分支。

同一批源文件、同一 Agent 的对照：

| 时段 | 单文件改写成功 | auto-scan 失败 |
|---|---|---|
| 19:39–20:22（outbox 积压） | 12 | **311** |
| 20:31–20:38（链路健康） | **100** | 0 |

## 4. 修复规则

`store.GetAgentCommandOutcome`（代码里带同一张表与时序图）：

| 命令状态 | 事件已收到 | 仍在等待预算内 | 行为 |
|---|---|---|---|
| failed | 否 | 是 | `Complete=false`，`AwaitingResultEvent=true`，继续轮询 |
| failed | 否 | 否 | 返回 failed + `command_result_event_wait_expired`（结果未知：事件可能仍在 outbox） |
| failed | 是 | — | 返回 failed；事件没带详情则同样给可操作文案 |
| completed | 否 | 是 | `Complete=false`，`AwaitingResultEvent=true`（提前返回只会让调用方一直空转到自己的 deadline） |
| completed | 否 | 否 | 返回 failed + `ERROR_CODE_RESULT_LOST`（`command_result_event_wait_expired`） |
| completed | 是 | — | 照常读取 `result_id` / `result_sessions` / `result_chunks` |
| failed，`closed_by='server'` | 否 | — | 立即完成：`FailUndeliverableCommand` 的命令没到过 Agent，永远不会有事 |
| expired | — | — | 立即完成（Server 自己的过期决定） |
| pending/sent/acked/executing/unknown | — | — | `Complete=false`，非等待态 |

"仍在等待预算内" = 命令未过期，且终态写入（`updated_at`）至今 < `commandResultEventWait`。

### 4.1 等待上界为什么是 60s，而不是 5s 或调用方预算

- **不能是 5s**：事故里事件在终态 ACK 之后至少 18s 才到（命令创建后 30s 落库，ACK 在
  创建后 ≤12s 到达；当时 outbox 已在积压），5s 会重现误判。
- **不能靠调用方预算**：`Execute` 把 `command.Deadline` 直接设成调用方 ctx 的
  deadline，所以 `expires_at <= NOW()` 成立时调用方 ctx 也在同一瞬间到期——pgx
  查询先返回 ctx 错误，或 `select` 先落 `<-ctx.Done()`。store 里基于 deadline 的
  兜底实际上只对"无 deadline 的调用方"和时钟偏移窗口可达。如果只靠调用方预算，
  `list_top_level` 挂在 scan 的 30 分钟 ctx 上，事件真丢时会把任务挂 30 分钟，
  最后只拿到 `context deadline exceeded`——这正是这个上界要避免的。
- **60s**：从终态写入的 `updated_at` 起算。对 failed 行这是稳定值：
  `ListCommandsForDelivery` 不再投递它，而 `AdvanceCommandFromReconciliation` 的 SQL 带
  `WHERE command_id=$1 AND status=$2`，行已 failed 后固定候选集里没有一个能命中，
  `RowsAffected=0` → `ErrInvalidTransition`，不会再次 bump。**不要把这里改成"先读当前
  状态再迁移到相同状态"**——`allows(x,x)` 为 true，那样 60s 上界将永远不会触发。
  事故实测 ACK→事件 ≥18s（最坏约 30s），60s 留有约 2 倍余量，同时把最坏挂起从
  30 分钟缩到 1 分钟。
- **哪些调用方看不到这个上界**：预算不长于 60s 的调用方（fs/stat 5s、manifest 30s、
  remote sync 60s）会先撞上自己的 deadline，拿到的是自己的超时——这是设计，不是
  保底覆盖全路径。
  注释和本文都按这个事实写。

### 4.2 `closed_by`：不再从"last_error 非空"反推

旧写法把"failed + 非空 last_error + 无事件"当作 `FailUndeliverableCommand`。这只在
reconciliation 恰好不写 reason 时成立；一旦有人给 `AdvanceCommandFromReconciliation`
带上 reason，failed + reason + 事件仍在队列会被立刻判成完整结果，单文件信号再次丢失。

改为显式标记：迁移 `000058` 给 `agent_commands` 加 `closed_by TEXT NOT NULL DEFAULT ''`，
只有 `FailUndeliverableCommand` 写 `'server'`，reader 只认这个标记。标记没有塞进
`last_error`，因为后者会经 `commandErrorMessage` 和 API 回显，属于用户可见错误。
列上有约束 `agent_commands_closed_by_check`（`closed_by IN ('', 'server')`），以
`NOT VALID` 添加：新写入仍然校验，但不做整表校验，避免迁移 Job 在大表上持
ACCESS EXCLUSIVE 做全表扫描。将来新增其它关闭来源时，必须同时改这条约束。

### 4.3 等待期间退避

`Execute` 在 `AwaitingResultEvent` 时把轮询间隔从 100ms 逐步退到 1s（翻终态前保持
100ms）。等待最长 60s，若仍用 100ms 就是每条卡住命令 ~600 次查询——正好压在事故
那种"池已被打满"的时刻。

附带修正：`missingCommandError` 按字段判断（`user_message` / `technical_message`
/ `reason` / `error.*` 全空视为缺失），并与 `agentserver.commandErrorMessage` 共用
`agentcontract.CommandErrorDetail`，避免两侧字段漂移。

### 4.4 收到 ≠ 已应用

`EXISTS(shard_events)` 只证明事件行已落库。`applyDurableEvent` 拒绝把终态命令推进到
另一个终态（终态之间的矛盾），这种事件会留在表里而 `last_error` 保持 ACK 留下的
空值。因此字段与注释一律用 "received"，不要写成 "applied"；真正的主路（ACK failed
+ 事件 failed）`from==to` 是允许的，`last_error` 会被正常补上。

### 新增日志

| 位置 | 级别 | 内容 | 用途 |
|---|---|---|---|
| `agentserver.Execute` | warn（每命令一次，2s） | `Agent command is terminal but its result event is still queued`，字段：worker_id / command_type / command_id / status / waited / reason | 开始等待：outbox 积压的第一个可观测信号 |
| `agentserver.Execute` | warn | `Agent command closed without its result event; the outcome is unknown` + waited | **等到上界/命令 deadline，事件仍未到**：这是"结果未知"，不是"已解析" |
| `agentserver.Execute` | info | `... outcome resolved after waiting for its result event` + `lag` | 事件**真的到了**（只对等待超过 2s 的命令打） |
| `agentserver.Execute` | debug | 调用方放弃等待时的 waited 与 ctx 错误 | 区分"调用方超时"与"Agent 失败" |
| `api.humaFsStat` | warn（超时 debug） | `fs stat: probe failed`，字段：route / fs / remote / worker / error | 补上 HTTP 指标日志缺的错误文本（事故里 502 的原因当时不可见） |
| `api.doScanAsyncAndUnlock` | error（原日志） | 追加 task_type / source_fs / destination_fs / filter_type | 任务终态后会被自动删除，复盘要能知道是哪个路径失败 |

## 5. 测试覆盖（怎么证明真的修好了）

### 5.1 全链路集成测试：真实 PG + 真实 gRPC 流

`internal/agentserver/execute_postgres_race_test.go` 的
`TestPostgresExecuteWaitsForQueuedResultEvent` 用真实组件复现事故：

- 真实 PostgreSQL（迁移 + `store.PG` 作为 UOW 与 metadata）
- 真实 gRPC 双向流（bufconn），真实 `Connect` 握手与 `RunDelivery` 投递循环
- 假 Agent：收到 `list_top_level` 后**先发终态 ACK**（`PersistedCommandState=failed`），
  **6 秒后**才发 `command_result` 事件（旧实现的宽限是 5 秒）

断言：`Execute` 返回的错误里有 `is a file not a directory`，且没有
`error details were not delivered`，耗时 ≥ 事件延迟。

A/B 实测（同一测试、同一测试库）：

| 代码 | 结果 | 错误文本 | 耗时 |
|---|---|---|---|
| 基线 `86de0ea` | **FAIL** | `Agent reported command ... failed, but its error details were not delivered` | 5.18s |
| 本分支 | PASS | `source "...obj-00000001-16k.bin": is a file not a directory` | 6.20s |

复现"旧代码必失败"：

```bash
git worktree add /tmp/dm-base 86de0ea
cp internal/agentserver/execute_postgres_race_test.go /tmp/dm-base/internal/agentserver/
(cd /tmp/dm-base && DATAFLUX_TEST_PG_DSN='postgresql://...dataflux_server_test...' \
  go test ./internal/agentserver -run TestPostgresExecuteWaitsForQueuedResultEvent -count=1 -v)
# 期望：--- FAIL，错误文本含 "error details were not delivered"
git worktree remove --force /tmp/dm-base
```

### 5.2 存储层规则（`internal/store/agent_command_failure_pg_test.go`）

真实 PG + 真实 `shard_events` 行，逐条钉住读侧规则：

| 用例 | 旧代码 | 新代码 |
|---|---|---|
| `failed terminal ACK waits past the old 5s grace` | **FAIL**（返回合成文本） | PASS（保持等待） |
| `failed command completes when the event arrives` | PASS | PASS（`is a file not a directory` 原样返回） |
| `failed event without detail completes immediately` | **FAIL**（返回 `{"success": false}` 噪声） | PASS（可操作文案） |
| `completed terminal ACK waits for the result event` | PASS（但无等待语义标记） | PASS |
| `failed command past its deadline fails without detail` | PASS | PASS |
| `failed terminal ACK gives up after the result event wait` | — | PASS（>60s 后关闭） |
| `reconciliation reason does not complete a waiting command` | — | PASS（只认 `closed_by`） |
| `completed command past its deadline reports a lost result` | **FAIL**（`Status=completed` 且 `Complete=false`，调用方只能等到 ctx 结束） | PASS（`ERROR_CODE_RESULT_LOST`） |
| `non-terminal command is not waiting` | — | PASS |
| `result event lookup is per command` | PASS | PASS（同 worker 两条命令不串） |
| `server-side undeliverable failure is immediate` | PASS | PASS（`closed_by='server'`，不误伤） |

### 5.3 执行层（`internal/agentserver/execute_wait_test.go`）

| 用例 | 证明什么 |
|---|---|
| `TestExecuteWaitsThroughTerminalACKForResultEvent` | `Execute` 在 `AwaitingResultEvent` 上持续轮询，最终返回 Agent 的真实错误；断言至少读了 3 次 |
| `TestExecuteDeadlineWhileAwaitingResultEvent` | 调用方 deadline 先到时报 `context.DeadlineExceeded`，不伪造 Agent 失败 |
| `TestNextCommandPollInterval` | 等待期间 100ms→200→400→800→1s 退避，非等待时回到 100ms |

### 5.4 消费层（既有，作为契约锚点）

`internal/api/single_file_scan_test.go` 的
`TestDoScanDirListSingleFileSignalRewritesToFileList` 断言"错误文本含
`is a file not a directory` → 改写成 file_list"。它保证存储层一旦把真实信号
送上来，扫描就一定走对分支。

### 5.5 复跑方式

```bash
# 1) 门禁（不需要 PG）
make fmt && make lint && make lint-logs && make test

# 2) 全部 Server 侧 PG 集成测试（-p 1 串行；已包含 ./internal/agentserver）
DATAFLUX_TEST_PG_DSN='postgresql://dataflux:dataflux123@localhost:5432/dataflux_server_test?sslmode=disable' \
  make test-postgres-store

# 3) 只跑本次新增的用例
DATAFLUX_TEST_PG_DSN='postgresql://...dataflux_server_test...' \
  go test ./internal/agentserver/ -run TestPostgresExecuteWaitsForQueuedResultEvent -count=1 -v
DATAFLUX_TEST_PG_DSN='postgresql://...dataflux_server_test...' \
  go test ./internal/store/ -run TestPostgresCommandOutcomeWaitsForResultEvent -count=1 -v
go test ./internal/agentserver/ -run 'TestExecuteWaitsThroughTerminalACKForResultEvent|TestExecuteDeadlineWhileAwaitingResultEvent' -count=1 -v
```

判定标准：5.1 的 A/B 表（旧代码失败、新代码通过）是直接证据；5.2 的 3 个
**FAIL→PASS** 用例锁住读侧规则；5.3/5.4 保证等待循环与扫描分类在上层不被破坏。

## 6. 影响面

- **v0.5.2 及以上 Agent**：每条命令都发 `command_result`（测试环境 实测
  `query_local_mounts` 1652/1652、`update_remote_config` 8/8），新规则对它们是
  "事件到了立刻完成、没到就等"，**正常路径零变化**。
- **v0.4.5 等老 Agent**：不发 `command_result`（测试环境 实测 6 条
  `update_remote_config`、83 条 `query_local_mounts`，0 条事件）。它们的失败命令
  不会再有事件，等待由"终态写入后 60s"和"调用方预算"两者中先到的那个结束：
  - 预算 > 60s 的调用方（scan 的 30 分钟）在终态写入后 **60s** 拿到
    `command_result_event_wait_expired`（结果未知，而不是"详情丢失"），不会挂满 30 分钟；
  - 预算 ≤60s 的调用方（fs/stat 5s、manifest 30s、`PushAllRemotesToWorker` 60s）
    仍然只看到自己的超时（`context deadline exceeded`）。
  测试环境 上只剩 `VM-128-129-ubuntu` 一台（调度已禁用）；**生产 38/38 均为 v0.5.2**，
  不受影响。
- **成功但无事件**：旧代码既不完成也不报错，调用方只能等到自己的 ctx deadline；
  新代码在"终态写入后 60s"与"命令 deadline"二者先到时显式报
  `ERROR_CODE_RESULT_LOST`，错误可区分、可告警。

## 7. 后续（本分支不含）

1. **Agent 端顺序保证**：终态 ACK 只在对应 `command_result` 已从 outbox 清除后发送
   （outbox 需要 `command_id` 列）。这是从发送端消除乱序，可让读侧的等待窗口缩短到
   一个往返；需要 Agent 升级。
2. **去掉 100ms 轮询**：本次已在等待期间退避（100ms→1s），但翻终态前仍是 10Hz。
   彻底方案是事件落库后唤醒（进程内 waiter / LISTEN-NOTIFY），PG 仍是权威，
   唤醒后回读。量化：每个 in-flight 命令每秒轮询 10 次，每次轮询 = 一次 acquire +
   一次 select，即 20 次池操作/秒；Prometheus 记录到 business 池爆点约 11,900 次/秒
   （基线约 110 次/秒），对应约 600 个 in-flight 命令——5 分钟采样点上的瞬时值是
   384，采样点之间还有更高的峰值。10 连接的池在这个量级下被打满。
3. **单文件信号结构化**：`isNotADirectoryErr`（`internal/api/api.go`）现在仍靠错误
   文本在 6 个转发环节中原样存活。本分支修掉的是"读侧把文本换掉"这一种丢失方式，
   文本依赖本身还在。应让 `list_top_level` 在结果 payload 里回 `is_file`（或稳定
   error code），扫描按结构化信号判断；届时 agent 措辞变化、任何一层改写错误都不再
   影响单文件路径。
4. **fs/stat 探针的容量治理（TODO，本分支未做）**：这次事故的放大器主要不是命令结果
   乱序，而是探针本身——2026-11-25 的爆点是**同一个目录被 60,616 次探针命中**，
   75 rps、384 in-flight，每个请求在 5s 预算内以 100ms 轮询
   `GetAgentCommandOutcome`，把 10 连接的 business 池打到约 1.2 万池操作/秒。
   本分支只覆盖了"终态后等待事件"那一段（退避到 1Hz），**非终态的 10Hz 轮询没有改**。
   按收益排序的候选项：
   - **同路径 single-flight + 1–2s TTL 缓存**（改动最小）：本案例可直接消掉 99% 以上
     的命令与查询；它和 `docs/fs-stat-diagnosis.md` §5 的"前端重复探测"是同一问题的
     服务端兜法，两处应一起做；
   - **每 worker / 全局并发上限 + 入口限流**：过载时快速 503/429，把压力挡在连接池外；
   - **事件驱动唤醒替代 100ms 轮询**（即第 2 条）：根治放大器，但要改 `Execute` 的
     等待机制；
   - **池隔离/扩容**：交互式探针与控制面共用 business 池，拆池能缩小爆炸半径，但不
     解决放大本身。

## 8. 在 测试环境 上验证

测试环境 无法"注入"这个竞态（它发生在 Agent outbox 的排队顺序里，没有外部开关），
能做的是**功能回归**和**观察**。三层做法：

### A. 功能回归（每次发版）

用 `POST /api/tasks/sync` 建一个单文件源任务（source 指向真实存在的单个文件），
然后轮询 `GET /api/tasks/{id}`：

- `filter_type` 必须是 `file_list`，`shards_total=1`，分片 paths 只有该文件；
- 最终 `completed`；
- 服务器日志**不应**出现 `auto-scan failed`。

这条在健康环境下旧代码也能过（事故里 20:31–20:38 有 100 次成功），所以它只防
"单文件路径整体坏掉"，不能单独证明竞态修复。

### B. 观察（无需人为施压）

部署后盯这几条日志：

| 日志 | 含义 |
|---|---|
| `agentserver: Agent command is terminal but its result event is still queued` | 竞态真实发生（ACK 抢跑），新代码在等 |
| `agentserver: Agent command outcome resolved after waiting for its result event`（带 `lag`） | 事件**真的到了**；`lag` 就是滞后时长 |
| `agentserver: Agent command closed without its result event; the outcome is unknown` | 等满上界（60s）或命令 deadline 仍未收到事件：扫描会失败，错误文本为 `command_result_event_wait_expired`（说明事件可能仍积压在 outbox，而不是"没送达"） |
| `fs stat: probe failed` | 探针失败的具体错误文本（旧日志只有状态码） |

### C. 受控复现（可选，会短时给 测试环境 加压，先确认）

目的：人为制造那台 worker 的 outbox 积压，让 ACK 超车。

1. 选一台 worker（如 aliyun 的 `iZ0jl4a9mmzis4n814qqucZ`），确认它上面某个目录存在；
2. 对该目录并发打 `GET /api/fs/stat?fs=<remote>:<dir>&region=aliyun`，
   建议 64 并发、60 秒（**远小于**事故的 384 并发/75 rps）；
3. 同时创建一个指向该目录下**单个文件**的 sync 任务；
4. 预期：B 的 warn 行出现，且任务仍是 `file_list` 并完成。

注意：这只提高竞态发生的概率，不是确定性复现；确定性证明以 5.1 的 A/B 为准。
共享环境上执行前必须确认并发与时长。

