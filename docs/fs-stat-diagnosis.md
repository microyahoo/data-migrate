# fs/stat 并发延迟：诊断与修复

> 状态：**前端重复探测与服务端合并均已修复，32 台阶已修复并验证；64 台阶（结果落库串行）仍已定位未修**。
>
> 2026-12-15 更新：§7.1 的 Worker-local `stat_path` 数据库开销已改为 BEST_EFFORT 直通查询（`stat_query` / `stat_query_result`）；e2e 130 次本地探测 p50 由约 1027ms 降至约 3.7ms，且不再新增 `agent_commands` 行。rclone 路由的 `stat` 也已改为同一 BEST_EFFORT 直通通道。

---

## 0. 结论摘要

三个独立因素叠加，全部已实测确认：

| # | 因素 | 影响 | 状态 |
|---|---|---|---|
| 1 | **前端重复探测**：同一 `fs\|region` 并发发 9 次，无去重/取消/防抖 | 浏览器侧排队 3.63s | **已修**（前端 in-flight 去重 + AbortController + 200ms debounce；服务端 `fsStatCache` 兜底） |
| 2 | **结果回传批量 32**：Agent 每轮只转发 32 条结果，轮次间隔 1s | 并发 >32 时延迟翻倍 | **已修**（按通道空闲容量取数，一轮发完） |
| 3 | **结果落库串行**：`ResultStream` 逐条同步执行 PG 事务 | 并发 >48 时出现台阶 | 已定位未修 |

**关键澄清**：单请求约 1s 的基线来自命令通道固有开销（派发 250ms 轮询 + 结果 100ms 轮询 + 建表/落库），**与并发无关**。三个因素只影响并发场景。

---

## 1. 现象

### 1.1 用户报告

测试环境，同步任务创建页，9 个并发 `GET /api/fs/stat`（同一 `fs` 与 `region`）：

```
stat?fs=深圳万国:/mnt/public-data  200  1.21s
stat?fs=深圳万国:/mnt/public-data  200  1.70s
...                                        （等差递增）
stat?fs=深圳万国:/mnt/public-data  200  4.65s
workers                            200  4ms
```

DevTools 显示只有 **2 个 Connection ID**，最慢请求 `stalled 3.63s` + `waiting for server response 1.02s`。

**结论**：3.63s 是浏览器连接池排队（9 个请求挤 2 条 HTTP/1.1 连接），1.02s 才是服务端耗时。

### 1.2 一条未能复现的记录

早期压测（2026-11-19，`10.0.0.84`）记录：单线程顺序请求 1000 次，前 600 次稳定约 1.0s/次，第 800 次时劣化到 **21.6s/次**。

**该现象事后从未复现**——同环境重跑 60 次与 300 次，p50 全程稳定在约 1013ms。判定为**同期负载污染，非代码缺陷**。本文后续分析不依赖这条记录。

---

## 2. 诊断过程（含两次误判）

记录误判过程，因为每一次都留下了可复用的判据。

### 2.1 第一次误判：Agent 侧 SQLite 单连接

**假设**：`store.go:65` 的 `db.SetMaxOpenConns(1)` + `synchronous=FULL` 导致每条命令的 2 次事务串行 fsync，48 并发累积约 1 秒。

**推翻证据**（三项实测）：

| 检验 | 结果 |
|---|---|
| SQLite 写入微基准（在 Worker 上实跑） | `synchronous=FULL` **0.51ms/命令**，NORMAL 0.12ms；48 并发 × 2 次 = **49ms**，仅占观测台阶的 5% |
| 磁盘 fdatasync 实测 | **0.15ms/次**（SATA SSD，ROTA=0） |
| **Agent 日志** | 48 条 `stat_path` 全部在 **同一秒内** received 且 completed |

**教训**：Agent 侧日志的「到达时间 vs 完成时间」是区分「Agent 慢」与「Server 慢」的最快判据，应优先于任何理论推算。

### 2.2 第二次误判：派发批量 `Limit: 32`

**假设**：`server.go` 的 `ListCommandsForDelivery(..., Limit: 32)` 每轮只派发 32 条命令。

**推翻证据**：把 `Limit` 改为 128、并同步放开 store 层 clamp 后**重新编译部署，台阶纹丝不动**（并发 40/48 的 p90 仍是 1812/2028ms）。

**教训**：`32` 这个数字在代码里多处出现，**不能靠数字吻合来定位**——必须用「到达/完成时间戳」或分段打点确认是哪一段。此改动已回滚。

### 2.3 正确的定位方法

关键证据链：

```
Agent 日志：64 条命令在 17:07:08 同一秒「received」
Agent 日志：64 条结果在 17:07:08 同一秒「result chunk sent」
=> 命令派发与 Agent 执行都不是瓶颈
=> 瓶颈在 Server 侧的结果接收
```

再用临时打点测 `acceptResultChunk`（Server 侧结果落库）：

```
n=64  min=4.6ms  p50=7.2ms  p90=9.0ms  max=12.4ms
串行累计 = 469ms
```

---

## 3. 根因一：结果回传批量 32（已修）

### 3.1 代码事实

`internal/agent/client.go`

```go
func (c *Client) replayResultsOnce(...) error {
    chunks, err := c.state.ListPendingResultChunks(ctx, 32)   // ← 每轮 32 条
```

`internal/agentstate/results_config.go`

```go
func (s *Store) ListPendingResultChunks(ctx context.Context, limit int) ([]ResultChunk, error) {
    if limit <= 0 || limit > 100 {
        limit = 32        // ← 请求超过 100 时静默退回 32
    }
```

`replayLoop` 由 `ReplayInterval` 驱动，**默认 1 秒**（`client.go:121-122`）。

修复后两处改为一处：

```go
// internal/agent/client.go
chunks, err := c.state.ListPendingResultChunks(ctx, agentstate.MaxResultReplayBatch)
```

### 3.2 为什么表现为「翻倍」而非线性

结果 ≤32 条 → 一轮发完（约 1s）；33–64 条 → 剩余的等到下一轮（**多等整整 1 秒**）→ 约 2s。

**慢请求数 = `n − 32`**，与实测精确吻合：

| 并发 | 修复前 p90 | 慢请求数（>1.4s） | 预期 `n−32` |
|---|---|---|---|
| 32 | 1051ms | **0** | 0 |
| 33 | 979ms | **1** | 1 |
| 40 | 2009ms | **8** | 8 |
| 48 | 2003ms | **16** | 16 |

### 3.3 修复

**`internal/agentstate/results_config.go`** — 导出上限，修正 clamp 语义：

```go
// MaxResultReplayBatch is the largest number of result chunks one replay round
// may forward.
const MaxResultReplayBatch = 256

const defaultResultReplayBatch = 32   // 仅用于 limit <= 0

if limit <= 0 {
    limit = defaultResultReplayBatch
}
if limit > MaxResultReplayBatch {
    limit = MaxResultReplayBatch   // 截断，而非静默重置为默认
}
```

**`internal/agent/client.go`** — 直接引用导出常量，不再自带一份：

```go
chunks, err := c.state.ListPendingResultChunks(ctx, agentstate.MaxResultReplayBatch)
```

> **第二处 bug 更隐蔽**：即使把调用方改成 128，也会被 store 里的 clamp 悄悄打回 32。修第一处而不修第二处等于没修。

**常量必须只有一份**：clamp 的上限与调用方请求的量必须同源。若各自写死一个字面量，唯一的保证就只剩注释——下次谁把调用方改成 512，store 会静默截到 256，与本次修的 bug 同形状。`agent` 本来就 import `agentstate`，导出常量即可彻底消除这个隐患。

此外，结果发送还改为**通道满即返回**（见 §3.4）。这一条并非放大批量的必要组成部分，而是批量放大后必须一并处理的副作用。

### 3.4 批量放大必须同时消除阻塞放大

`replayLoop` 在**同一个 goroutine** 里顺序执行 `replayEventsOnce` → `replayResultsOnce`：

```go
if err := c.replayEventsOnce(ctx, outbound); err != nil { ... }
if err := c.replayResultsOnce(ctx, outbound, resultOutbound); err != nil { ... }
```

而 `replayResultsOnce` 原来逐条**阻塞**发送（`select` 无 `default`）。所以结果流一旦卡住（网络慢、Server 处理不过来），`resultOutbound` 填满后整个 `replayLoop` 停在 send 上，**durable events 也一起被阻塞**。

批量从 32 提到 256 会放大这个窗口：卡住时积压的待发条目多了一个量级。虽然这是既有设计问题（非本次引入），但既然改了批量就必须一并处理。

**修法**——按通道空闲容量取数，满则整轮跳过：

```go
// 只读通道装得下的量
limit := agentstate.MaxResultReplayBatch
if resultOutbound != nil {
    free := cap(resultOutbound) - len(resultOutbound)
    if free <= 0 {
        return nil                  // 满：整轮跳过，一次也不读
    }
    limit = min(limit, free)
}
chunks, err := c.state.ListPendingResultChunks(ctx, limit)
...
    if resultOutbound != nil {
        select {
        case resultOutbound <- envelope:
            continue
        case <-ctx.Done():
            return nil
        default:
            return nil          // 并发消费已排空，本批到此为止
        }
    }
```

**`free <= 0` 必须在读之前返回**：`ListPendingResultChunks(0)` 会回落到默认 32，交给它处理等于「通道满时还读 32 条」。

> **为什么不能只做非阻塞发送**：只在 `select` 上加 `default`、每轮仍读满 `MaxResultReplayBatch`，通道满时就会**每轮物化最多 64 MiB、只塞进 1~2 条、其余全部丢弃**，而循环间隔仅 1 秒——结果流卡住期间每秒产生约 64 MiB 临时分配，GC 压力恰好落在系统已经不健康的时候。按空闲容量取数后，卡住时**一条也不读**，健康时一轮仍能填满通道。

**为什么不会丢结果**：未入队的 chunk 仍留在 `result_outbox`，`acked_chunk` 只在收到 Server ACK 时才推进（`AckResult`），所以下一轮会重新读到并重发。

**测试**：`TestReplayResultsStopsWhenResultChannelIsFull` 用容量 1 且无人消费的通道验证「调用立即返回、未 ACK 的 chunk 全部仍待发」。它钉住的是**按容量取数**，不是非阻塞发送本身——`limit <= free` 已保证那次发送不会阻塞，`default` 分支因此不可达（见 §8 的覆盖说明）。

### 3.5 256 的取值依据

不是凭直觉，而是由两条边界夹定：

| 边界 | 值 | 理由 |
|---|---|---|
| **下界** | ≥128 | 一轮（1s）须清空任何可能的 burst。**派发侧速率**是 32 条 command / 250ms = **每秒 128 条命令**，所以一轮要能接住 1 秒内派发出的全部命令（**在「每命令 1 chunk」的前提下**，即每秒 128 chunk） |
| **上界** | 256 | `ListPendingResultChunks` **一次性把整批读进内存**，每 chunk 最多 `defaultResultChunkSize = 256 KiB`。256 × 256 KiB = **约 64 MiB**（不含正在扫描的那一行原始 blob——大结果时该 blob 可能远大于 256 KiB） |

**生产上读不到 256**：Agent 每轮只取「通道空闲容量」条，而 `resultOutbound` 容量是 **128**，所以一轮最多 128 chunk，真实内存上界是 **128 × 256 KiB = 32 MiB**。256 是 `ListPendingResultChunks` 对「不填通道的调用方」的查询兜底，不是健康会话的批量。

这也意味着「下界 ≥128」**恰好等于**通道深度：一轮刚好接住 1 秒的派发量，没有余量。若派发侧提速或通道调小，就会重新跨轮——那时该调的是通道深度，不是这个常量。

> **注意单位是 chunk，不是 result，下界推导也受此约束。** 一个结果按 `defaultResultChunkSize` 切分成多个 chunk（`total = ceil(len(data)/chunk_size)`），所以 1 MiB 的结果占 **4 个 slot**。
>
> 上面「下界 ≥128」的推导只在**每命令 1 chunk** 时成立。若结果普遍很大，128 条命令/秒 × 4 chunk = **512 chunk/秒 > 128**，仍会跨轮。`stat_path` 这个场景不受影响（一次探测的响应是十几字节，恒定 1 chunk），但**按本表估算别的命令类型时必须按 chunk 数而非命令数**。

### 3.6 修复效果

| 并发 | 修复前 p90 | 修复前慢请求 | 修复后 p90 | 修复后慢请求 |
|---|---|---|---|---|
| 32 | 1051ms | 0 | 1075ms | **0** |
| 33 | 979ms | 1 | 989ms | **0** |
| 40 | **2009ms** | 8 | 993ms | **0** |
| 48 | **2003ms** | 16 | 1013ms | **0** |
| 64 | — | — | 1619ms | 8 |
| 96 | — | — | 1591ms | 37 |

32 台阶完全消失；**64 仍有台阶，属于另一个根因**（见 §4）。

### 3.7 长时间压测验证

96 并发持续 180 秒，两个场景各跑一轮（本地环境）：

| 场景 | 请求数 | 状态码 | p50 | p90 | p99 | 错误 |
|---|---|---|---|---|---|---|
| `exists:false`（不存在的随机路径） | **16,408** | 200 ×16408 | 1033ms | 1153ms | 1318ms | **0** |
| `exists:true`（目录 + 3 个文件） | **16,488** | 200 ×16488 | 1029ms | 1142ms | 1317ms | **0** |

`exists:true` 那轮四条路径的响应**与路径类型 100% 匹配**（目录 4122 次全为
`is_dir:true`，三个文件各 4124/4124/4118 次全为 `is_dir:false`），并发下 `is_dir`
判定不会串。

**两种场景耗时几乎相同**（p50 1033ms vs 1029ms）——这正是本次改动的目标：
存在的路径与不存在的路径不再有数量级差异。

**资源零泄漏**：18 个采样窗口内 goroutine 稳定在 237、打开 fd 稳定在 126、
PostgreSQL business 池 acquired 在 2–10 之间（limit 10，从未打满）。

**无劣化**：t=10s 与 t=180s 的 p50 分别为 1036ms 与 1027ms。

---

## 4. 根因二：结果落库串行（已定位，未修）

### 4.1 代码事实

`internal/agentserver/server.go:870-879` 的 `ResultStream`：

```go
case result := <-received:
    envelope := result.request.GetEnvelope()
    ...
    ack, err := s.acceptResultChunk(sessionCtx, current, envelope)   // :870，同步：一次 PG 事务
    if err != nil {
        return err
    }
    ...
    go receiveResultStream(stream, received)   // :879，处理完才发起下一次读
```

**接收与落库严格交替**：每收到一条就同步执行一次 `AcceptResultChunk`（含 `SELECT ... FOR UPDATE` 行锁的事务），处理完才开始接收下一条。

### 4.2 实测

| 项 | 值 |
|---|---|
| 单条 `acceptResultChunk` | min 4.6ms / **p50 7.2ms** / p90 9.0ms / max 12.4ms |
| 64 条串行累计 | **469ms** |
| 64 并发实测台阶 | p50 从约 1000ms 升到 **1632ms** |

SQL 本身不是问题——`EXPLAIN ANALYZE` 显示该查询 **0.049ms**（`Index Cond: result_id = 'x'`，`shared hit=2`）。瓶颈是**串行化与事务往返**，不是查询慢。

### 4.3 为什么在 48 就看不出来、64 才显现

台阶的可见性取决于「串行累计是否跨过下一个秒级台阶」：

```
串行累计 = n × 7.2ms
  n=32 →  230ms   未跨台阶
  n=48 →  346ms   未跨台阶（实测 1013ms，正常）
  n=64 →  461ms   + 基线约 1000ms ≈ 1.5s，跨入 1.5–2s 区间（实测 1632ms）
  n=96 →  691ms   同上（实测 1591ms）
```

### 4.4 生产可达性

| 场景 | 并发 | 是否触及 |
|---|---|---|
| 1 用户（前端 9 重复） | 9 | 否 |
| 5 用户 × 9 重复 | 45 | 否 |
| **7 用户 × 9 重复** | **63** | **是** |
| 前端去重后 10 用户 | 10 | 否 |

**结论**：修了 §3 之后，安全边界从 32 提升到约 48；再往上需要修 §4。若前端做了去重（§5），生产上几乎不可能触及。

---

## 5. 前端重复探测（已修）

### 5.1 事实

| 项 | 位置 |
|---|---|
| `runPathCheck` 原先只做 stale 丢弃（`checkSeq`），**无 AbortController / debounce / in-flight 去重** | `web/src/components/shared/RemotePathPicker.tsx` |
| 由路径变更处理直接调用 | 同文件 `handleSubBlur` |
| `RemotePathPicker` 在创建页用 **3 次** | `TaskCreatePage.tsx:1129 / 1282 / 1613` |
| `checkPath` 原先不接受 `signal`，请求不可取消 | `web/src/api/fs.ts` |

`3 个 picker × 重渲染 × StrictMode 双调用 × remotes 效应重跑` 足以堆出 9–13 个并发相同请求。

### 5.2 修复

- `RemotePathPicker` 用 in-flight Map 按 `fs|region` 合并相同探测；路径变化/卸载时 `AbortController.abort()` 取消旧请求；
- blur 后加 200ms debounce，焦点在字段间移动只发最后一次；
- `checkPath` 接受 `AbortSignal` 并传给 `fetch`；
- 服务端 `fsStatCache`（singleflight + 2s TTL，按 worker/route/path）只服务**不可省的流量**：
  多标签页、脚本直连或 curl 绕过前端。它不是前端修复的补丁，而是对确定存在的外部流量的容量
  保护，前端本身已不再产生重复请求；等待方通过 `singleflight.DoChan` 随自己的请求取消退出，
  共享探测用 5s 独立预算跑完并写入缓存，最坏延迟不再叠加成约 10s。

### 5.3 收益

把 9 个并发降到 1 个，生产并发从「用户数 × 9」变「用户数」，§4 的台阶基本不可能触及。

---

## 6. 已排除的候选

| 候选 | 结论 | 判据 |
|---|---|---|
| PostgreSQL 连接池 | ❌ 排除 | 13 并发 = 130 q/s，`pool_max_conns` 实测 **10**（非 toml 注释的 4），利用率约 8%；且同批 `workers` 请求 49ms 正常 |
| 1s 重试退避 | ❌ 排除 | `CreateAgentCommand` 插入时 `next_retry_at` 为 **NULL**，首次立即放行 |
| 表行数增长 | ❌ 排除 | `WHERE command_id = $1` 索引查找，600 行影响可忽略 |
| Agent SQLite 单连接 | ❌ 排除 | 见 §2.1，三项实测否定 |
| 派发批量 `Limit: 32` | ❌ 排除 | 见 §2.2，改为 128 后台阶不变 |
| HTTP/1.1 连接池排队 | ✅ 成立但属前端 | 见 §1.1，DevTools 只有 2 个 Connection ID |

### SQLite 参数调整（未采用）

`synchronous=NORMAL` 能省约 4×的提交开销（0.51ms → 0.12ms），**但对本问题无实质帮助**——48 并发只能省约 37ms。改动虽小且对全部持久化命令有利，但与本缺陷无关，未纳入。

---

## 7. 附带发现

### 7.1 `stat_path` 的 SQLite 开销（历史问题，已由 `stat_query` 解决）

本可完全避免：`stat_path` 是幂等只读探针，却走完整 durable 路径（`ReceiveCommand` → `ClaimCommandExecution` → 执行 → `CompleteCommandAndEnqueueEvent`，**4 次数据库访问、2 个事务**）。

> 2026-12-15 更新：`GET /api/fs/stat` 已改走瞬态 `stat_query`，不再新增 `stat_path` 命令；本文保留作历史诊断记录。
> 持久化 `stat_path` 目前只剩旧 Server 回滚兼容分支，**不要再给 `/api/fs/stat` 新增 durable 调用**。

理想做法是走 best-effort 通道（`QueryAttemptLogs` 已是此范式，实测单请求 **28ms**、48 并发 p90 **269ms**，对比 durable 的 1000ms/2026ms）。

**但这不是本缺陷的根因**，且修它需要改协议（虽然只在 3 个字段）。建议单独立项。

### 7.2 `replayEventsOnce` 有同形状的固定上限（已知，未修）

`client.go:1104`：

```go
events, err := c.state.ListEventsAfter(ctx, epoch, 0, 100)
```

事件通道每轮上限 **100**，与已修的结果通道（原 32）是同一类形状：超过就等下一轮 `ReplayInterval`（1s）。

**是否可触达取决于每条命令产出多少事件**，目前未观测到相关延迟。记录在此以明确「已知、未修、可接受」，避免下次重复排查。

### 7.3 `result_outbox` 排序索引（本次已补）

`results_config.go` 的查询：

```sql
SELECT ... FROM result_outbox ORDER BY created_at, result_id
```

原来 `result_outbox` 只有 `command_id` 上的唯一索引，**没有与排序匹配的索引**。该查询没有 `LIMIT`（靠 Go 侧 `len(chunks) < limit` 提前退出），所以每轮 replay 都要把整张表排成 temp b-tree 才能吐出第一行——在「结果积压」（断连重连后 outbox 较大）场景恰恰最贵。

**`rows.Next()` 是惰性的，但排序不是**：Go 侧靠 `len(chunks) < limit` 提前退出只能省掉取行，省不掉 SQLite 为 `ORDER BY` 建 temp b-tree。

**本次已补索引**（`schema.go`）：

```sql
CREATE INDEX IF NOT EXISTS result_outbox_created_idx
ON result_outbox(created_at, result_id);
```

查询计划已验证（对真实 SELECT 取 `EXPLAIN QUERY PLAN`）：

```
SCAN result_outbox USING INDEX result_outbox_created_idx
```

temp b-tree 消失。注意是 `USING INDEX` 而非 `USING COVERING INDEX`——查询要取 `data` BLOB，而索引只含 `(created_at, result_id)`，必须回表，不可能覆盖。

**升级期行为**：`agentSchema` 在每次 `Open` 时通过 `db.Exec` 执行（`CREATE INDEX IF NOT EXISTS` 幂等）。因此 Agent 升级后**首次启动会同步建索引**；若 `result_outbox` 此时积压较大，启动会被阻塞一段时间。属于一次性成本，但滚动升级时需留意启动超时配置。

### 7.4 单请求基线约 1s 的构成

| 来源 | 量级 | 位置 |
|---|---|---|
| `RunDelivery` 派发轮询 | ≤250ms | `main.go:482` |
| `Execute` 结果轮询 | ≤100ms | `server.go:473` |
| 命令建表 + 结果落库 | 剩余 | — |

实测 40 次采样落在 `900 / 1000 / 1100ms` 三档，间隔正好 100ms，印证轮询量化。

## 8. 当前改动

```
internal/agent/client.go                    +45 -4
internal/agent/client_replay_results_test.go +223  (新增)
internal/agentstate/results_config.go       +33 -3
internal/agentstate/schema.go               +6
internal/agentstate/store_test.go           +57
scripts/perf/fs_stat_sweep.py               +178  (新增)
```

| 文件 | 改动 |
|---|---|
| `internal/agentstate/results_config.go` | 导出 `MaxResultReplayBatch = 256`；clamp 改为「超过上限时截断」而非静默重置为默认 |
| `internal/agent/client.go` | 引用导出常量；**按通道空闲容量取数**，满则整轮跳过，发送不阻塞（§3.4） |
| `internal/agentstate/schema.go` | 新增 `result_outbox_created_idx(created_at, result_id)` 支撑 replay 排序 |
| `internal/agentstate/store_test.go` | 回归测试（300 条数据）：超默认 limit 被完整兑现、超上限被截断到 256、`limit <= 0` 回退默认 32 |
| `internal/agent/client_replay_results_test.go` | 三个用例：一轮只读空闲容量条、并发排空时恰好搬走空闲容量的条数、通道满时在读之前返回 |
| `scripts/perf/fs_stat_sweep.py` | 并发扫描脚本，产出 `slow` 列与退出码（§10） |

**未改动**：`server.go`（§4 的串行化保持原样）、前端、proto。

验证：

- `go build ./...` ✓
- `go vet ./internal/agent ./internal/agentstate` ✓
- `go test ./internal/agent ./internal/agentstate ./internal/agentserver` ✓
- `go test -race`（`TestReplayResults*`、`TestControl*`）✓
- `gofmt` ✓（本次改动文件）
- **mutation 验证（6 项，5 项被捕获）**：
  - 恢复旧的 `limit > 100 → 32` → `chunks with MaxResultReplayBatch=32, want 256` ✓
  - 去掉上限截断 → `chunks over cap=300, want exactly MaxResultReplayBatch=256` ✓
  - 去掉 `limit <= 0` 回退 → `chunks with limit=0=0, want default 32` ✓
  - 去掉 `free <= 0` 早返回 → `replayResultsOnce: sql: database is closed` ✓
  - 忽略空闲容量、固定读上限 → `drained=5, want 4` ✓（25 次里挂 22 次，**约 12% 漏检**）
  - 恢复阻塞发送 → **未捕获**
- 索引查询计划：`SCAN result_outbox USING INDEX result_outbox_created_idx`（回表取 blob，非 covering）
- **端到端压测**（96 并发 × 180 秒 × 2 场景，见 §3.7）：32,896 次请求，0 错误、0 泄漏、0 劣化
- 按空闲容量取数后复测（32/64/96 并发）：p50 1016/957/1191ms，无异常响应

> **两处测试覆盖不足，已知：**
>
> 1. **非阻塞发送未被钉住。** `limit = min(256, free)` 保证一轮读出的 chunk 数不超过通道空闲位，
>    因此那一次发送**永远不可能阻塞**，`default` 分支实际不可达（单生产者 + 容量快照）。
>    把非阻塞 `select` 换回阻塞发送，`TestReplayResults*` 全绿。该分支是防御性代码，不是被测行为。
> 2. **`drained` 断言有竞态。** 固定读上限时排空协程若跑得慢，`drained` 可能正好等于 4 而通过。
>    想真正钉住「只读空闲容量」需要观察读侧（例如注入可计数的 store），当前只是近似。

> **`free <= 0` 早返回怎么测的**：它唯一的可观测后果是「没有发生那次读」，而读本身没有副作用。
> `TestReplayResultsSkipsTheReadWhenResultChannelIsFull` 先 `Close()` store 再调用——
> 早返回就不会碰到已关闭的数据库，去掉守卫则必然报 `sql: database is closed`。这样把
> 「有没有读」变成了确定性断言，不依赖时序。

## 9. 下一步（待决策）

| 项 | 收益 | 成本 |
|---|---|---|
| **修 §5（前端去重）** ✅ 已完成 | 浏览器 3.63s 排队消失；并发降到 1/9 | 低：in-flight Map + AbortController + debounce |
| **修 §4（结果落库串行）** | 64 并发台阶消失 | 中：接收与落库解耦 + 有界 worker pool |
| **修 §10.2（跨区探针 504）** | CI e2e 恢复 | 未知：需先定位是连接慢还是重放慢 |
| **修探针容量（single-flight + 准入）** | 384 并发风暴下 10 连接的 business 池不再被打满 | 低–中：见 `agent-command-outcome-race.md` §7 第 4 条 |

**建议顺序**：前端去重已完成；服务端 single-flight + 2s TTL 只针对绕过前端的不可省流量
（多标签页/脚本）保留，不是前端修复的替代。接下来定位 §10.2，最后视需要评估 §4（结果落库
串行）。准入控制仍未做。

---

## 10. 复现方法

```bash
# 本地已部署改动后的环境
./deploy/local/up.sh --agent --skip-frontend

# 并发扫描（关键指标：慢请求数应恒为 0）
scripts/perf/fs_stat_sweep.py --base http://localhost:8080
```

判据：**`n>32` 时慢请求数（>1.4s）必须为 0**。修复前该值恒等于 `n−32`。

脚本已入库（[`scripts/perf/fs_stat_sweep.py`](../scripts/perf/fs_stat_sweep.py)），只依赖标准库：

| 参数 | 用途 |
|---|---|
| `--slow-ms` | 慢请求阈值，默认 1400ms（基线约 1s + 一轮重放 1s 的一半） |
| `--unique` | 每次探测换一个不存在的路径，对应 §3.7 的 `exists:false` 场景 |
| `--concurrency` | 并发档位，默认 `1,4,8,12,16,20,24,28,32,40,48` |
| `--session` | `dm_session` cookie 值；本地无鉴权栈可省略 |

**默认档位刻意停在 48**：再往上测的是 §4 那个**未修**的串行落库缺陷，失败不代表 §3 的重放批量退化。

退出码：慢请求数或非 200 响应数为 0 才返回 0，可直接做 CI 门禁。**非 200 也算失败**——504 是探测超时、5xx 是栈坏了，只看延迟的话它们会静默通过。

脚本同时输出 `slow` 列与退出码，因为**判据本身必须由脚本产出**：只报 p50/p90 的话，「慢请求数为 0」这个结论无从验证。

### 10.1 本次实跑结果

本地栈（`./deploy/local/up.sh --agent --skip-frontend`，单 Worker `local-worker`），两轮各 11 个档位：

| 场景 | 请求数 | 慢请求 | 非 200 | p50 区间 | p90 区间 |
|---|---|---|---|---|---|
| 默认（`fs=test:` `remote=/tmp`，路径存在） | 272 | **0** | **0** | 853–1030ms | 941–1136ms |
| `--unique`（每请求一个不存在的路径） | 272 | **0** | **0** | 931–1027ms | 946–1060ms |

两轮退出码均为 0。**32 台阶没有复现**——`n=40/48` 的 p90 分别是 1058/976ms（默认）与 968/980ms（`--unique`），与 `n=1` 的 1012/1010ms 同档。

`exists:true` 与 `exists:false` 的 p50 区间高度重合（853–1030ms vs 931–1027ms，差值在轮询量化的 100ms 档内），再次印证 §3.7 的结论：路径是否存在不再影响耗时。

### 10.2 未决：CI 的跨区 504

CI 的 `TestE2ESuite/TestFsStatProbesPaths/cross-region_sftp_fallback` 报 504，耗时 **5.02s**，正好等于 `fsStatProbeBudget`。

**这不是本次改动引入的，本次也没有修它。** 预算 5s 是产品决策（交互式探测，用户不能等 10 秒），测试应当反映它，而不是反过来——**不能因为 CI 挂就改业务代码**。

已知的成因（未验证，本地复现不了）：

- §1 的基线是**一次** rclone 往返约 1s（250ms 派发轮询 + 100ms 结果轮询 + 1s 重放间隔）；
- 跨区 SFTP 的**目录**探测要两段（Server 在子路径返回 `null` 后，再把整条路径当 fs 根发一次瞬态 `stat_query`）；
- 两段 ≈ 2s，加跨区 SSH 握手（DNS + TCP + 密钥交换）就顶到 5s。

本地 `cross-region sftp fallback` 走同机 SFTP，两段约 2s，**碰不到这个上限**，所以只能靠 CI 观察。

**下一步（未做）**：在 `probeRcloneStat` 的两段瞬态查询各自打点计时，先确认是 rclone 调用慢还是连接建链慢；若确实是 SFTP 目录必须两段，再讨论缩短超时还是让 e2e 对这个用例放宽断言——**都不该是调大预算**。

---

## 11. `stat_query` 并发无上限：生产排障

> 状态：**已知设计、暂不新增并发上限**（review 反复讨论后保留现状）。本节记录如何用
> Debug 日志确认问题，不是容量承诺。

### 11.1 背景与可观察窗口

- `stat_query` 没有 per-Worker / per-Agent 并发上限，也没有信号量；每条未合并的查询在
  Agent 侧起一个 goroutine 并调用 rclone `operations/stat` 或本地 `lstat`。改造前的
  durable `stat_path` 路径同样没有上限，因此这不是本次引入的回归。
- Server 侧只有两类削峰：同 key（`workerID + route + fs/remote + remote_config_version`，
  local 按 `local_path`）的并发调用合并到一个共享 waiter；2s TTL 缓存命中直接返回。
  它们只合并「同一路径的重复探测」，**不能限制不同路径的并发探测**。
- 每条共享查询的预算固定为 5s（`statQueryTimeout`），不随创建它的单个 HTTP 调用方
  deadline 缩短；该调用方取消或提前超时只停止自己的等待，不结束共享 waiter。因此
  一次探测风暴停止后，Agent 的未完成查询应在 5s 内排空；若 `in_flight`（见下）长期不降，
  优先排查 rclone/后端卡死，而不是当成正常的并发积压。
- 前端已有 debounce 与每路径 in-flight 去重，正常目录浏览只产生少量探测。能造成积压的
  是：多个用户/多个标签页同时展开或输入大量**不同**路径，或脚本绕过页面并发打
  `GET /api/fs/stat`，同时 rclone 后端单次耗时较高（S3 缺失路径要枚举父目录、跨区 SFTP
  要建链、慢 NFS）。普通文件选择不会为本地路径补尾斜杠。

### 11.2 打开 Debug 日志

**Server**（只影响当前 primary 进程的运行时级别，重启回落到启动配置）：

```bash
dmctl log-level show
dmctl log-level set --level debug --yes
# 排查结束恢复：
dmctl log-level set --level info --yes
```

等价地，启动时用 `--debug` 或 `DATAFLUX_LOG_LEVEL=debug`（环境变量优先），或管理员
`PUT /api/admin/log-level`（body `{"level":"debug"}`）。日志默认 JSON 到 stderr，
按 `msg` 字段过滤。

**Agent**（每台 Worker 单独调；本地 admin 默认 `127.0.0.1:9081`，`agent.admin_addr`
可改；同为运行时生效、重启回退）：

```bash
curl -s http://127.0.0.1:9081/log-level
curl -s -X PUT http://127.0.0.1:9081/log-level \
  -H 'Content-Type: application/json' -d '{"level":"debug"}'
# 排查结束恢复：
curl -s -X PUT http://127.0.0.1:9081/log-level \
  -H 'Content-Type: application/json' -d '{"level":"info"}'
```

也可在启动前给 `/etc/dataflux/agent.toml` 的 `[agent]` 段加
`log_level = "debug"`（或环境变量 `DATAFLUX_LOG_LEVEL=debug`）后重启 Agent。Agent
日志用 `journalctl -u dataflux-agent -f` 查看。只有需要看 rclone 自己的
`operations/stat` 细节时，才把 `[rclone] log_level` 临时调到 `DEBUG` 并重启 rclone；
它日志量很大，排查完恢复 `INFO`。Debug 会为每条探针增加 2–3 条日志，高并发时注意
日志落盘与采集带宽，不要长期开着。

### 11.3 看哪些日志与指标

Server（Debug；cache miss 实际发生的探针才有，合并后的调用与缓存命中不记）：

| 消息 `msg` | 主要字段 | 含义 |
|---|---|---|
| `fs stat: probing` | `route`（`local`/`rclone`）、`fs`、`resolved_fs`、`remote`、`worker_id`、`worker_region`、`requested_region`、`region_fallback`；local 另有 `path` | 一次实际发往 Agent 的探针开始 |
| `fs stat: probe completed` | 同上 + `elapsed_ms`、`state`、`is_dir`、`path`（local） | 探针返回；与同 Worker 的 `probing` 配对可算在途数与单条耗时 |
| `fs stat: probe timed out` | `route`、`fs`、`remote`、Worker/区域字段、`error` | Debug；探针耗尽 5s，API 返回 504 |
| `fs stat: probe failed` | 同上 | Warn；非超时的探测失败（502/503） |
| `fs stat: s3 path does not exist` | `route`、`fs`、`resolved_fs`、`remote`、Worker/区域、`remote_type`、`username`、`elapsed_ms` | S3 缺失路径（rclone 通常要枚举父目录，是典型慢点） |

HTTP 指标（`method="GET",route="/api/fs/stat",request_kind="api"`）：
`dataflux_http_requests_in_flight` 看 HTTP 并发，`dataflux_http_request_duration_seconds`
看 p95/p99，`dataflux_http_requests_total{status_code="504"}` / `{status_code="502"}`
看失败量。注意 HTTP 指标包含缓存命中与等待 singleflight 合并的调用，**不等于**发往
Agent 的探针数；实际探针数看 `fs stat: probing` 条数。

Agent（Debug；只反映对应 Worker）：

| 消息 `msg` | 主要字段 | 含义 |
|---|---|---|
| `agent stat query started` | `query_id`、`route`（`local`/`rclone`）、`in_flight`、`fs`/`remote` 或 `local_path` | `in_flight` 是开始后的并发 stat_query 数（含本条，进程内原子计数） |
| `agent stat query finished` | `query_id`、`route`、上述路径字段、`elapsed_ms`、`in_flight`、`state`、`is_dir`、有错时 `error` | 探测返回；`elapsed_ms` 是 Agent 侧执行耗时 |
| `agent stat query abandoned` | `query_id`、`route`、路径字段、`elapsed_ms`、`in_flight`、`error` | 命令 deadline 已到仍未返回，迟到结果被丢弃（Server 按 504 处理） |

### 11.4 如何确认是「并发 stat 探针堆积」

1. **量化实际探针并发**：在异常时间窗内，按 Server Debug 日志的 `worker_id` 统计
   `fs stat: probing` 与 `fs stat: probe completed` 的未配对数；或在嫌疑 Worker 的
   Agent 日志里取 `agent stat query started` 的 `in_flight` 峰值。正常单人浏览是个位数；
   若并发随目录展开/脚本并发上升，且几十上百条同时未完成，说明确实有多路径探针同时
   压在同一 Worker。
2. **看耗时是否随并发恶化**：看 `elapsed_ms` 的分布（Agent 的完成日志最直接）。如果并发
   低时后端本身也慢，那是后端问题；如果并发升高后 p50/p95 同步抬升，并出现
   `fs stat: probe timed out`（504）或 `agent stat query abandoned`，且路径集中在 S3 缺失
   路径、跨区 SFTP 等慢场景，才符合并发堆积。
3. **排除其他原因**：
   - `in_flight` 高但每条 `elapsed_ms` 都很小（本地 route 常是微秒/毫秒级）→ 只是请求量
     大或日志刷屏，不是慢查询堆积，转查 HTTP QPS、CPU 等。
   - `in_flight` 很低（个位数）、单条耗时却很高 → 单个慢后端/连接/冷启动问题，不是并发
     上限缺失的典型表现；先查 rclone、网络、NFS/SFTP 延迟。
   - 同一路径反复刷新：同 key 并发会被合并，2s 内重复命中缓存，通常只看到一条
     `probing` 或没有任何新日志；若同一路径反复出现探针，检查是否超过 TTL、`fs`/`remote`
     形态不同，或落在不同 `worker_id`。
   - 排除泄漏：停止探测流量后等待 5s，`in_flight` 应回到 0；长期不降说明 rclone 调用
     卡住/泄漏，作为 bug 另行处理。
4. **看影响面**：同时观察该 Worker 上传输任务的吞吐/耗时与主机 CPU、内存、网络、rclone
   进程负载。只有同一时间窗内 `in_flight` 高企、单条探针 `elapsed_ms` 上升，并且同 Worker
   的传输也同时变慢/超时，才能判断是探测并发挤占了 rclone 或节点资源。
5. **留存证据**：记录告警时间窗、`worker_id`、实际探测数、`in_flight` 峰值、p95 耗时、
   超时/放弃条数、涉及路径类型和资源指标。需要复现时可按 §10 的方法用不同路径并发压测
   （同路径会被合并，必须用不同路径或不同 Worker），观察「并发越高，单条越慢、超时越多，
   降并发后恢复」。

### 11.5 确认后的处置（不在本次代码改动内）

- **止血**：停止或限速异常来源（批量脚本、多个标签页同时展开巨大目录），避开集中探测
  不同路径。若该 Worker 正被探测拖慢并影响在跑任务，可临时在控制台调整该 Worker 的
  调度状态/摘流（会同时停止新任务派发，属应急操作），排查完恢复。
- **后续治理（另立改动）**：在 Server `QueryStat` 增加 per-Worker 并发上限（可参考
  `QueryAttemptLogs` 的 `logActiveByWorker` 模式，超限返回 `ResourceExhausted` 并让 API
  给出明确提示），或在 Agent 侧限制同时进行的 rclone stat 数。落地前需要同步更新
  `TestQueryStatDoesNotRejectBulkConcurrency`、`docs/agent-data-plane.md` 的不设上限约定
  和本节判据；在没有本文日志证据前不要盲目加限流。
