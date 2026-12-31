# DataFlux Agent 数据面与 rclone 管理

本文是 Worker Agent 数据面的**单一事实来源**：说明 Server 与 Agent 之间会上传、下发哪些信息，Agent 如何持久化和重放这些信息，以及 Agent 如何管理 rclone。新增 Agent 命令、事件、能力或持久化字段时，按文末清单同步更新。

> 部署、升级、离线安装和排障见 [`worker-agent-guide.md`](worker-agent-guide.md)。
> 协议状态机与持久化边界的决策背景见 [`adr/0002-agent-protocol-and-state-machines.md`](adr/0002-agent-protocol-and-state-machines.md)。

---

## 1. 总体结构

```text
Server (HTTP/Web/Scheduler/PostgreSQL)
   │
   │  Connect gRPC 双工流：命令下发、事件上行、ACK、心跳
   │  ResultStream gRPC 流：大结果分块上行
   │  SplitManifestStream gRPC 流：远端清单增量进度（预留协议）
   ▼
dataflux-agent
   │  1. 命令 receipt 先落 SQLite，再返回 received ACK
   │  2. 执行命令，业务执行状态先落 SQLite
   │  3. durable event 落 SQLite outbox，再上行；Server 按连续序号 ACK
   │  4. 大 JSON 结果落 result_outbox，分块上行，Server 按 chunk 序号 ACK
   ▼
rclone rcd (Agent 拉起并监督，通过 RC HTTP API 操作)
```

Agent 使用主动长连接，因此裸金属与 Kubernetes 部署天然可以穿透 Service / Ingress / NAT，不需要 Server 回连 Worker。

---

## 2. 会话与身份

每次 Agent 进程启动生成两个稳定标识，进程重启会生成新的：

- `agent_epoch`：本次 Agent 进程代际，用于 Server 栅栏旧流，并关联 durable event cursor。
- `rclone_instance_id`：被监督 rclone 进程代际，用于恢复时区分“旧 rclone 进程产生的 Job”。

`WorkerHello` 还上报：

| 字段 | 用途 |
|---|---|
| `protocol_version` / `min_compatible_version` | 协议兼容栅栏 |
| `agent_version` / `rclone_version` | 版本展示与排障 |
| `capabilities` | 能力协商，Server 据此决定是否启用 `split_manifest`、`result_stream` 等 |
| `node_uid` | 重装后保持不变的节点身份 |
| `region` | Worker 调度区域 |
| `advertised_ip` | Worker 展示 IP；为空时 Server 回退为连接对端 IP |
| `state_summary` | 当前 event 游标、pending event 数、最高 scheduler epoch、effective/pending config 版本 |

`ServerHello` 回报协议版本、当前 `scheduler_epoch`、心跳周期、最大 envelope 大小和 Server 启用的能力集。

---

## 3. 下行数据：Server → Agent

所有持久化命令都带：

- `command_id`：幂等键。
- `scope`：`worker` / `attempt` / `config` / `runtime`。
- `payload_hash`：`worker_id + attempt_id + assignment_version + scheduler_epoch + payload_hash` 是 attempt 命令的 fencing key。
- `deadline`、`scheduler_epoch`、`assignment_version`、`attempt_id`（按命令类型可选）。

Agent 对每个命令的接收语义是 **at-least-once**：先把 `payload` 和 `payload_hash` 写入 `command_receipts`，再发送 `ACK_KIND_COMMAND_RECEIVED`；ACK 只表示已持久化，不表示副作用已经开始或完成。

### 3.1 当前实际由 Server 下发的命令

| 命令 | scope | 作用 | 结果返回方式 |
|---|---|---|---|
| `start_copy` | attempt | 启动一次 rclone `sync/copy` | `command_result`，成功无大结果 |
| `start_size` | attempt | 启动一次 rclone `operations/size`，用于数据洞察 | `command_result` + `result_stream` JSON |
| `stop_job` | attempt | 中止指定 attempt 对应 rclone Job | `command_result` |
| `request_snapshot` | worker | 请求本地 attempt/config 快照 | 上行 `Snapshot` + `command_result` |
| `update_remote_config` | config | 全量下发版本化 remote 清单 | `config_apply_result` + `command_result` |
| `start_list` | worker | 递归 `operations/list` | `command_result` + `result_stream` JSON |
| `start_list_top_level` | worker | 非递归列举一级目录和根散文件 | `command_result` + `result_stream` JSON |
| `stat` | worker | 对远端 `fs` + `remote` 做 rclone `operations/stat`，回答存在/目录/文件；扫描确认使用（`GET /api/fs/stat` 已改走 `stat_query`） | `command_result` + `result_stream` JSON |
| `read_file` | worker | 按 offset 读取远端文件 4 MiB chunk，用于远端清单源 | `command_result` + `result_stream` JSON |
| `stat_path` | worker | 对 Worker 本机绝对路径做 POSIX `lstat`，回答「存在 / 不存在 / 未知」以及是否目录。**已废弃**（保留回滚兼容）：`GET /api/fs/stat` 已改走瞬态 `stat_query`，当前 Server 不再发送该命令；仅保留旧 Server 持久化命令的解码与 Agent 回滚兼容 | `command_result` + `result_stream` JSON |
| `copy_file` | worker | 单个对象 `operations/copyfile`，用于冲突解决 | `command_result` |
| `get_job_status` | worker | 按 attempt 关联的 rclone Job ID 查状态 | `command_result` + `result_stream` JSON |
| `get_progress` | worker | 按 attempt group 查 `core/stats` 进度 | `command_result` + `result_stream` JSON |
| `ping` | worker | `rc/noop` 探测 | `command_result` |
| `split_manifest` | worker | 远端大清单拆分 | `command_result` + `result_stream` JSON；流式 `manifest_shard_written` |

除上表的持久化命令外，控制流还承载两种 **BEST_EFFORT 瞬态查询**：日志查询
`query_rclone_logs` → `LogQueryResult`，以及路径探测
`stat_query` → `StatQueryResult`。它们不写 `command_receipts`、不创建
`agent_commands`、不进 `result_outbox`，Server 也不重放丢失的响应；调用方只在
通道明确不可用时返回探测失败，不再回落持久化命令。

`stat_query` 复用 `StatPathState` 的三值语义（存在 / 不存在 / 未知），
由 `GET /api/fs/stat` 的两条路由共用：Worker 本地路径走 POSIX `lstat`，
其余路径走 rclone `operations/stat`（两段目录回退由 Server 发起第二次查询）。
Server 只在当前会话上报 `stat_transient` 时发送它；未上报的旧 Agent 直接
返回 503（提示升级 Agent），不再写 `agent_commands`，也不回落持久化命令。
`stat_query` 不设并发上限：同一 key 的并发调用在 Server 侧合并到同一个 waiter，
该共享查询（含其 `Command.deadline`）固定使用 5s 预算，不随某个调用方的剩余时间
缩短；单个调用方取消或自己的 deadline 先到只停止它自身等待，不会结束共享 waiter。
Agent 侧对带 `Command.deadline` 的查询取剩余预算与 30s 中更紧者，不带 deadline
的查询回落到 30s 兜底；因此慢后端可能在 Agent 侧积压 goroutine 和 rclone 调用，
而不是在 Server 侧拒绝请求。旧 Agent 不支持 `stat_transient` 时仍返回 503，需先
升级 Agent。Agent 重连替换会话时，旧会话上等待中的查询会以 `Unavailable` 失败；
由于探测只读，Server 会在当前新会话上自动重试一次（仅一次），仍失败才返回调用方。

S3 路径不存在的实际探测会在 Server 侧记一条 Debug 日志
`fs stat: s3 path does not exist`（含 `username`、Worker、路径和探测耗时）；
同一 key 的并发探针会被合并，2s 内重复请求命中缓存，所以日志条数不等于请求
数，`username` 也只代表首个触发探测的用户。

**并发探针排障**：无并发上限是改造前就存在的设计（旧 durable `stat_path` 路径同样
没有上限），不是本次回归，因此本次不新增限流。生产若怀疑多用户同时探不同路径压住了
某个 Worker/rclone，如何打开 Server/Agent Debug 日志、看哪些字段（`fs stat: probing`、
`fs stat: probe completed`、`agent stat query started/finished` 的 `in_flight` 与
`elapsed_ms`）以及如何判断是并发积压而非单条后端慢，见
[fs-stat-diagnosis.md](fs-stat-diagnosis.md) 第 11 节。

### 3.2 协议已定义、当前未下发的预留命令

这些 action 已存在于 `proto/dataflux/agent/v1/agent.proto`，但当前控制面还没有创建对应命令：

- `drain_worker`
- `resume_worker`
- `restart_rclone`
- `query_rclone_logs`

其中 Agent 的本地 graceful drain 由 `POST /drain` 本地 admin 端点触发；正式下发 drain/resume 时应补充 Server 端 API、命令创建和状态流转。

---

## 4. 上行数据：Agent → Server

Agent 上行按可靠性分为两类：

| 类别 | 内容 | 可靠性 |
|---|---|---|
| `DELIVERY_CLASS_DURABLE` | 任务状态事件、命令结果、配置应用结果 | 先写 SQLite，按连续 sequence 上行，Server ACK 后清理 |
| `DELIVERY_CLASS_BEST_EFFORT` | 心跳、实时进度、指标、`manifest_shard_written` | 断线可丢弃；重连后由 durable event / snapshot 兜底 |

### 4.1 durable event

| 事件 | 含义 |
|---|---|
| `job_started` | rclone Job 已接受，记录 `rclone_job_id` |
| `job_running` | 运行中（内部用于持久化进度快照） |
| `job_unknown` | rclone 状态无法确认，进入 reconciliation |
| `job_succeeded` / `job_failed` | 业务 attempt 终态 |
| `job_canceled` | 任务停止或 stop 命令完成 |
| `job_interrupted` | rclone 代际变化、Agent 重启、断流导致 attempt 中断 |
| `command_result` | 命令执行结果；携带 `success`、`error`、`result_id`、`result_type` |
| `config_apply_result` | remote 配置应用结果；携带 `desired_version`、`effective_version`、`applied` |

### 4.2 best-effort event

| 事件 | 含义 |
|---|---|
| `job_progress` | `completed_bytes`、`total_bytes`、`completed_files`、`total_files`、`bytes_per_second` |
| `HealthEvent` | `health_state`、`scheduling_state`、原因和 state summary |
| `ResourceMetrics` | CPU、内存、磁盘、网络指标（协议已定义；Agent 当前未定时采集上报） |
| `manifest_shard_written` | 远端清单拆分过程中每个分片完成时的增量事件 |

### 4.3 ACK

Agent 上行两类 ACK：

- `ACK_KIND_COMMAND_RECEIVED`：命令已持久化。
- `ACK_KIND_DURABLE_EVENT_CURSOR`：确认某个 `agent_epoch` 下的 durable event 连续 sequence。

ResultStream 中上行 `ResultAck`，确认已收到的 result chunk 连续序号。

### 4.4 Snapshot

`request_snapshot` 触发。Agent 返回当前代际的：

- `rclone_instance_id`
- `effective_config_version` / `pending_config_version`
- 所有持久化 attempt 的 `state`、`progress`、`last_error`

Server 用快照关闭缺口，但终态 attempt 不可被快照复活。

### 4.5 ResultStream

适合 `list`、`list_top_level`、`read_file`、`size`、`split_manifest` 等可能较大的 JSON 结果。

- Agent 先把完整结果写入 SQLite `result_outbox`，再公布 `result_id`。
- 每个 chunk 带 SHA-256 checksum；Server 只 ACK 已持久化的最大连续 chunk。
- 断线后从 Server 返回的 `ResultResume` 游标继续。
- 单个 chunk 256 KiB，默认 TTL 30 分钟；Agent 心跳时清理过期结果。

---

## 5. 本地持久化：SQLite

路径默认 `/var/lib/dataflux-agent/agent.db`，必须放在持久化磁盘。主要表：

| 表 | 用途 |
|---|---|
| `command_receipts` | 命令幂等、payload hash、status、小结果引用 |
| `task_attempts` | attempt 状态、rclone Job ID、progress、last_error |
| `execution_intents` | 在 rclone 副作用发生前持久化 fencing 与 group |
| `event_sequences` / `event_outbox` | 每个 agent_epoch 的 durable 序列与待上行事件 |
| `result_outbox` | 大结果分块、checksum、ACK 游标、TTL |
| `remote_config_state` | 单例 desired / effective remote 配置 |

本地容量上限（达到后 Agent 进入 degraded/draining）：

- durable event outbox：`100 MiB`
- result outbox：`512 MiB`

---

## 6. rclone 管理

### 6.1 进程管理

`dataflux-agent` 根据 `[rclone]` 配置启动并监督一个共享 `rclone rcd`：

```text
rclone rcd --rc-addr=127.0.0.1:5572 --config=/var/lib/dataflux-agent/rclone.conf ...
```

- Agent 与 rclone 是**同一执行故障域**：新 Agent 代际不接管旧 rclone 代际的 Job。
- `supervise=true` 时，Agent 等待 `/rc/noop` 就绪后才会开始接收任务。
- rclone 退出会使当前代际的进行中 attempt 变成 `interrupted` 或进入 reconciliation。

### 6.2 使用的 rclone RC 端点

| 端点 | 场景 |
|---|---|
| `rc/noop` | 健康 / 就绪探测 |
| `sync/copy` | `start_copy`，带 `_async` 和 `_group=attempt_id` |
| `operations/size` | `start_size` 数据洞察 |
| `operations/copyfile` | `copy_file` 冲突解决 |
| `operations/list` | `start_list` / `start_list_top_level` 列举 |
| `operations/stat` | 远端后端的路径探测（瞬态 `stat_query` 的非本地路由）；Worker 本机路径走瞬态 `stat_query` 的 POSIX `lstat`，不再经过 rclone（持久化 `stat_path` 仅保留回滚兼容） |
| `core/stats` | `get_progress` / `watch` 轮询进度 |
| `job/list` + `job/status` | 按 `_group` 唯一恢复 attempt Job |
| `job/stop` | 停止 Job |
| `config/dump` | 列出当前 remote（凭据不离开 Agent） |
| `config/create` | 创建 remote，`obscure` 敏感字段 |
| `config/delete` | 删除不再下发的 stale remote |
| `operations/uploadfile` | 远端清单拆分的分片文件写入 |
| `operations/purge` | 通用远端目录清理能力；当前不会自动清理 `worker_dir` 任务目录 |
| `core/command` + `cat` | 通用远端文件分块读取；清单切分、清单搬运不再使用 |

### 6.3 远端配置管理

Server 把 remote 清单以**全量、版本化、哈希校验**的方式下发到每个 Agent：

- 只允许 S3 / SFTP 白名单参数；`local` remote 不下发。
- Server 端剥离控制面专属字段：SFTP `root`、`dm_region`、`local_root`。
- Agent 校验 deterministic SHA-256 后，先持久化 desired 状态，再调用 rclone 应用。
- 先创建/更新所有 remote，再删除不在清单中的 stale remote；全部成功后记录 `effective_version`。
- 相同 version/hash 重复下发是 no-op；相同 version 不同 hash 会被拒绝。
- 凭据只保存在本地 desired/effective payload，不会进入 durable event 或错误文本。

创建、更新和删除远端后，Server 仅向在线且 `connection_state=connected` 的 Worker 推送全量配置。每批最多并行 8 个 Worker，每个 Worker 开始执行时获得独立的 15 秒超时；一个节点超时不会使其他节点继承已过期的 context。该超时不是整批请求的总超时，大批量慢节点仍可能需要多轮等待。

同一 Worker 的推送（包括重连后的自动同步）串行执行，等待也受 context 约束；不同 Worker 不共用等待 Agent 结果的锁。离线节点显示 Worker ID 并跳过，重新连接后由原有重连逻辑同步配置。远端已保存和配置推送失败是两个独立结果，不应因部分节点未同步而重复创建远端。

排查时在 **Server 日志**搜索 `remote sync:`：

- `batch start` / `batch finished`：远端名称、Worker 数量、批次耗时。
- `skip` / `applying` / `apply failed` / `apply succeeded`：Worker ID、连接状态或执行耗时；跳过日志包含地址与区域，避免 Agent 没有 RC 地址时显示空名称。
- `command start` / `command persisted` / `command finished`：Worker ID、command ID、配置版本、截止时间和错误。`stage=persist` 表示命令入库阶段失败；`stage=wait_result` 表示命令已入库，等待结果过程中失败或超时，可用 command ID 对照 Agent 日志。日志不打印远端参数或凭据。

旧实现对所有 Worker 串行复用一个 15 秒 context，且等待 Agent 结果时持有全局锁；首个慢节点耗尽期限后，后续节点会报 `begin Agent command transaction: context deadline exceeded`。这种报错不一定代表 PostgreSQL 自身异常。

### 6.4 大清单

- 本地清单：Server 自己解析，不经过 Agent rclone。
- 远端清单：Server 下发 `split_manifest`，保留远端文件地址并附带同区域的本地路径提示。Agent 优先读取本地文件，不可读则启动异步 RC `operations/copyfile`，完整落地到 `worker_dir` 后本地切分。`part-*.txt` 和最后的 `_COMMITTED.json` 原子发布；分片 summary 通过 `result_stream` 返回并补齐丢失事件，`manifest_shard_written` 提供提前调度。
- 分片交接：同区域允许本地直读，有映射时保留 SFTP 兜底；跨区域强制使用网络来源，避免误读不同存储中的同名路径。所有下载通过异步 Job 等待、处理超时/失败/取消，失败的临时文件保留用于定位。

---

## 7. 能力协商

Agent 在 `WorkerHello` 上报 `supportedCapabilities`，当前集合定义在
`internal/agent/client.go`：

```text
start_copy, start_size, list, list_top_level, copy_file, read_file,
get_job_status, get_progress, ping, update_remote_config, stop_job,
request_snapshot, split_manifest, durable_events, paged_results, result_stream,
stat_local, stat_transient
```

Server 端有 P0 能力集合（`internal/agentserver/server.go`）。缺少 P0 能力的 Agent 保持连接但被标记 unhealthy；`split_manifest`、`result_stream` 和 `stat_local` 是可选能力，Server 按能力协商行为。

`stat_local` 尤其不能升为 P0：它只影响 `GET /api/fs/stat` 的一条加速路由，Server 在 Agent 未上报时改走 rclone 的瞬态 `stat_query`。升为 P0 会让所有未升级 Agent 在滚动升级期间变成 unhealthy，代价远大于收益。

`stat_transient` 同样不能升为 P0：它只决定 `GET /api/fs/stat` 是否走
BEST_EFFORT 直通查询。未上报时该端点返回 503，不会退回持久化命令；由于没有
回落路径，发布时必须先升级 Agent 再升级 Server。两个能力仍保持可选，避免
未升级 Agent 在滚动升级期间被标记 unhealthy；但这不等于旧 Agent 的
`/api/fs/stat` 仍可用。

---

## 8. 后续新增 Agent 功能的检查清单

新增一个下行命令时，至少同步处理：

1. `proto/dataflux/agent/v1/agent.proto`：action、request/response 或 event 字段；运行 `make proto`。
2. `internal/agent/client.go`：如需协商，加入 `supportedCapabilities`。
3. `internal/agent/executor.go`：
   - `HandleCommand` switch 中允许该命令；
   - `executeCommand` 中执行并定义 `resultType`；
   - 如涉及 attempt，更新 `task_attempts` 状态和 durable event。
4. `internal/agentserver/server.go`：`decodeCommand` 支持持久化 payload 的解码与重放。
5. Server 创建命令处：`internal/scheduler` 或 `internal/api` 使用 `Execute` / `AgentCommands` 下发。
6. 若返回大结果：使用 `result_stream`；若返回进度：使用 best-effort event。
7. 更新本文第 3 / 4 节的命令与事件表。

新增上行数据时同步处理：

1. 更新 `internal/agentstate` 的 schema、读写和清理逻辑。
2. 更新 `internal/agent/client.go` 的发送 / 重放逻辑。
3. 更新 `internal/agentserver/server.go` 的接收、持久化和 ACK。
4. 判断 durable / best-effort 边界并记录到本文。

rclone 功能升级时同步更新：

1. rclone 版本与 SHA-256：`Dockerfile` 的 `RCLONE_VERSION` / `RCLONE_SHA256`、裸金属打包脚本和 `make poc-rclone` 基线。
2. `internal/agent/rcloneclient/client.go`：RC 调用与 JSON 字段。
3. `internal/agent/supervisor.go`：启动参数与进程监督。
4. 本文第 6 节的 rclone RC 端点与 remote 参数白名单说明。
