# Worker 资源可观测性

本文说明 Worker Agent 当前资源可观测性的实现，包括运行环境识别、资源采集、协议上报、Server 端接收与聚合，以及 API 和 Prometheus 暴露方式。

本能力当前只用于观测和排障，不参与 Worker 调度打分、容量决策或任务准入。调度器不应直接消费 `ResourceStore.View` 中的资源数值。

## 1. 总体链路

```text
Agent 启动
  │
  ├─ 读取 DATAFLUX_RUNTIME_ENVIRONMENT，确定部署语义
  ├─ 读取 /proc/self/cgroup 和 /proc/self/mountinfo，识别 cgroup 拓扑
  ├─ 首次立即采样，之后按采样周期采样
  │     ├─ service cgroup：Worker 服务所在 cgroup
  │     ├─ host：裸金属整机 CPU/内存/PSI
  │     ├─ rclone process：rclone 进程
  │     ├─ 文件系统、块设备、网络接口
  │     └─ rclone RC 统计
  │
  ├─ 生成 ResourceMetrics(schema_version=2)
  ├─ 包装为 Event.resource_metrics
  ├─ 通过 resource_metrics_v2 协商后的控制流发送
  │     └─ best-effort + latest-only，允许覆盖旧样本
  │
Server
  ├─ schema_version=0：沿用旧 Worker 更新路径
  ├─ schema_version=2：写入内存 ResourceStore
  ├─ 校验 agent epoch、resource_sequence、字段合法性
  ├─ 计算窗口指标、数据质量状态和压力观测状态
  └─ 通过 Worker API、资源详情 API、/metrics 提供读取
```

资源样本不复用心跳语义。心跳发送的是 `HealthEvent`，用于连接、健康、调度状态和 Agent 状态摘要；资源样本是独立的 `resource_update` 事件。这样资源采集或资源发送的短暂阻塞不会阻塞控制面心跳和任务事件。

## 2. 运行环境和 cgroup 识别

### 2.1 部署环境是显式声明

Agent 使用 `DATAFLUX_RUNTIME_ENVIRONMENT` 表示部署语义：

| 值 | 含义 |
|---|---|
| `bare_metal` | 裸金属/主机进程部署，也是默认值 |
| `container` | 容器或 Kubernetes Pod 部署 |

未设置变量时，Agent 按 `bare_metal` 启动。只有显式设置为 `container` 时，才将资源样本的 `environment` 标记为容器。

这个字段不通过猜测容器运行时、hostname 或文件路径推断。这样可以避免不同容器运行时、宿主机挂载方式或 cgroup namespace 导致环境误判。

### 2.2 cgroup 模式独立检测

部署环境和 cgroup 模式是两个维度。Agent 无论是裸金属还是容器，都会检测当前进程可见的 cgroup：

1. 读取 `/proc/self/cgroup`。
2. 读取 `/proc/self/mountinfo`，将进程的相对 cgroup 路径解析到实际挂载点。
3. 结合 cgroup membership、实际挂载点和 CPU/内存控制文件判断有效模式：
   - `CGROUP_MODE_NONE`：没有可识别的 cgroup。
   - `CGROUP_MODE_V1`：CPU/内存实际从 v1 控制器读取。
   - `CGROUP_MODE_V2`：CPU/内存实际从 v2 unified hierarchy 读取。
   - `CGROUP_MODE_HYBRID`：CPU 和内存实际分别从 v1、v2 读取。
   - `CGROUP_MODE_UNKNOWN`：两套层级都可见但 CPU/内存控制文件均不可确认，或检测文件不可读。

仅仅同时看到 v1 和 v2 不会直接显示为 hybrid。例如 legacy systemd hierarchy 使用 v1、而 Worker 的 CPU 和内存控制器都在 v2 时，仍显示 `CGROUP_MODE_V2`。采集时同一资源域优先使用 v2，v2 不可用时才回退到 v1。

因此，裸金属 Worker 显示 `bare_metal + cgroup v1/v2` 是正常的。systemd 通常会把裸金属上的 Agent 放在 `system.slice` 等服务 cgroup 中；这表示服务有 cgroup 统计，不表示它是容器。

### 2.3 拓扑刷新和检测失败

- Agent 启动时检测一次拓扑。
- 默认每 5 分钟重新检测，发现 cgroup 路径、挂载或模式变化时生成新的 `topology_generation`。
- Server 看到拓扑世代变化后，会清理旧窗口点和压力状态，避免把不同资源口径混在一起。
- 初始检测失败不会终止采样循环。Agent 保留显式环境，cgroup 模式设为 `unknown`，并把检测错误写入样本的 `collection_errors`；后续仍会继续采集可用资源。
- 周期重检测失败时保留上一份可用拓扑，并在下一次刷新继续重试，同时在采样中记录检测错误。

## 3. Agent 采集的资源域

每个样本是一个 `ResourceMetrics`，包含多个 scope。字段缺失表示该数值不可用，不应把缺失值当成 0。每个资源域还有 `CollectionStatus`，用 `available`、`unavailable` 或 `not_applicable` 表示采集结果；错误通过错误码和消息说明。

### 3.1 service cgroup：服务级 CPU 和内存

`service_cgroup` 的 `scope_id` 为 `worker`，表示 Agent 所在的服务 cgroup。容器中通常是 Worker Pod 的 cgroup；裸金属中通常是 Agent systemd service 的 cgroup，可能包含 Agent 启动的 rclone 子进程。

#### cgroup v1

CPU：

- `cpuacct.usage`：累计 CPU 使用纳秒。
- `cpu.cfs_quota_us` 和 `cpu.cfs_period_us`：有限 CPU 配额及换算后的 quota cores。
- `cpu.stat`：周期数、被限流周期数、被限流时间。

内存：

- `memory.usage_in_bytes`：当前使用量。
- `memory.limit_in_bytes`：有限内存上限；接近内核无穷大哨兵值时按 unlimited 处理。
- `memory.stat`：用于计算 working set 和 cache。
- `memory.failcnt`：OOM/failure 累计计数。

#### cgroup v2

CPU：

- `cpu.stat` 的 `usage_usec`、`nr_periods`、`nr_throttled`、`throttled_usec`。
- `cpu.max`：读取 `quota period`，换算为 quota cores；`max` 表示 unlimited。
- v2 的微秒计数统一转换为协议中的纳秒累计值。

内存：

- `memory.current`：当前使用量。
- `memory.max`：有限上限或 `max` unlimited。
- `memory.stat` 的 `inactive_file` 和 `file`：计算 working set 和 cache。
- `memory.events` 的 `oom`：OOM 累计计数。

CPU/内存压力：

- cgroup v2 读取 cgroup 目录下的 `cpu.pressure` 和 `memory.pressure`。
- 每类 PSI 包含 `some`、`full` 的 `avg10` 和累计 stall 微秒。
- cgroup v1 没有统一的 cgroup PSI 文件；纯 v1 场景不会伪造 service PSI。hybrid 场景如果 v2 hierarchy 可读，则使用 v2 PSI。

### 3.2 host：裸金属整机资源

只有 `environment=bare_metal` 的样本包含 `host` scope，`scope_id` 为 `host`。容器样本不把宿主机数据伪装成容器可用资源。

CPU：

- 读取 `/proc/stat` 的聚合 `cpu` 行。
- 计算整机累计 busy CPU 纳秒。
- CPU 容量使用 `runtime.NumCPU()`。

内存：

- 读取 `/proc/meminfo` 的 `MemTotal` 和 `MemAvailable`。
- `current_bytes = MemTotal - MemAvailable`。
- 同时上报 total、available 和 cache（若可读）。

压力：

- 读取 `/proc/pressure/cpu` 和 `/proc/pressure/memory`。
- 这表示整机压力，不是 Agent 服务的 cgroup 压力。

因此服务 cgroup 和 Host 在裸金属上不是同一口径：前者是 Agent 服务及其子进程，后者是整台主机。即使两者没有配额限制，CPU 使用量、内存使用量和 PSI 仍可能不同。

### 3.3 rclone process：进程级资源

`rclone_process` 的 `scope_id` 为 `rclone`，采集内容包括：

- PID。
- `/proc/<pid>/stat` 中的 user/system CPU time，转换为累计纳秒。
- RSS 常驻内存。
- `/proc/<pid>/io` 的读写字节（若可读）。
- 线程数。

当前 `RclonePID` 在 Agent generation 启动时捕获一次。rclone 被外部重启后，旧 PID 不会自动更新，该 scope 会转为不可用，直到 Agent 新 generation 重新获取 PID。rclone 的业务统计则通过 RC 接口独立读取。

### 3.4 文件系统

文件系统列表由显式配置路径、实际生效的 rclone 日志路径，以及 Agent 在 `/proc/self/mountinfo` 中可见的全部挂载点组成，并按路径去重。没有配置路径时仍默认采集 `/`；rclone 日志路径角色为 `rclone_log`，自动发现的挂载点角色为 `mount`。每个路径通过 `statfs` 读取，并关联对应挂载信息：

- 路径和业务角色 `role`。
- 文件系统类型、挂载源、挂载点和挂载选项。
- total bytes。
- available bytes。
- inode 总量、可用量、已用量和使用率。
- 是否只读。
- 单路径采集状态和错误。

最多保留 64 个文件系统条目；超过上限时设置 `truncated=true`，而不是无限扩大样本。

### 3.5 块设备

读取 `/proc/diskstats`，对每个设备采集：

- 设备名。
- 读/写操作次数。
- 读/写字节数（扇区按 512 字节换算）。
- 累计 IO 时间毫秒。

major number 为 1 的 ram 设备和为 7 的 loop 设备会被过滤。结果按设备名排序，最多保留 64 个设备。Server 根据相邻样本的 IO 时间差计算 busy ratio。

### 3.6 网络接口

读取 `/proc/net/dev`，排除 loopback 接口 `lo`，对每个接口采集：

- 接口名。
- 收/发字节。
- 收/发包数。
- 收/发错误数。
- 收/发丢包数。
- 如果 `/sys/class/net/<name>/speed` 提供正数，则采集链路速率。

当前使用 `/proc/net/dev`，没有使用 netlink。最多保留 32 个接口。Server 根据相邻样本的收发字节差和链路速率计算网络利用率；没有链路速率时保留原始计数，但不伪造利用率。

### 3.7 rclone RC 统计和静态信息

Agent 使用 rclone RC 的 `core/stats` 获取动态统计，并与启动配置合并到 `rclone_info`：

- RC 地址、配置文件、日志文件、日志级别、rclone binary。
- 是否由 Agent supervise。
- 当前传输速率。
- 累计传输字节。
- 已完成、进行中、排队中的传输数量。
- retry errors。
- RC 请求失败时保留静态信息，并追加 `RESOURCE_DOMAIN_RCLONE` 采集错误。

`supervise=true` 表示 Agent 负责启动并等待这一代 rclone rcd 的就绪和退出事件；当前 Supervisor 没有内部重启循环。rclone 异常退出后 Agent 会感知并结束自身运行，实际是否重新拉起由 Kubernetes/systemd 等外部编排负责。

## 4. 配置

资源配置使用 TOML 的 `[resources]` 段。

```toml
[resources]
sample_interval_seconds = 5

[[resources.extra_paths]]
path = "/data"
role = "data"
```

当前约束：

- 采样周期为 2 到 30 秒，默认 5 秒。
- `DATAFLUX_RESOURCE_SAMPLE_INTERVAL_SECONDS` 可以覆盖配置文件中的采样周期。
- 默认路径为 `/`；配置额外路径后按配置路径采集。
- 资源采集不改变任务执行和调度行为。

## 5. Protobuf 契约

资源事件复用 `Event.resource_metrics = 14`，但 v2 数据使用新增字段，不覆盖旧字段。

### 5.1 ResourceMetrics

`ResourceMetrics` 的主要字段如下：

| 字段 | 用途 |
|---|---|
| `schema_version` | `0` 表示旧 v1，`2` 表示当前 v2 |
| `environment` | 显式部署环境：container 或 bare metal |
| `cgroup_mode` | 当前可见 cgroup 模式 |
| `topology_generation` | 环境/cgroup 路径世代标识 |
| `host` | 裸金属整机 scope |
| `service_cgroup` | Worker 服务 cgroup scope |
| `rclone_process` | rclone 进程 scope |
| `filesystems` | 文件系统数组 |
| `block_devices` | 块设备数组 |
| `network_interfaces` | 网络接口数组 |
| `collection_errors` | 本次采样的全局采集错误 |
| `truncated` | 资源列表是否达到上限 |
| `configured_sample_interval_milliseconds` | Agent 配置的采样周期 |
| `resource_sequence` | 资源样本独立序号 |
| `host_load` | `/proc/loadavg` 的 1/5/15 分钟负载 |
| `rclone_info` | rclone 配置和 RC 动态统计 |

v2 字段使用了 `reserved 9 to 19`，并保留了旧 v1 的 1 到 8 字段。独立的 `resource_sequence` 位于 `ResourceMetrics` 字段 34，不使用 `Envelope.sequence`，因为 Envelope 序号属于传输事件序列，资源序号属于采样序列，两者语义不同。

### 5.2 Scope 和状态

`ResourceScopeMetrics` 按 CPU、内存、进程分别提供 status 和 payload：

- `cpu_status` + `cpu`。
- `memory_status` + `memory`。
- `process_status` + `process`。

这样 CPU、内存、进程可以独立降级。例如 cgroup 可读内存但 CPU 文件权限不足时，内存仍可以是 available，CPU 则是 unavailable。

资源数值使用 optional 字段。不可用时不写入伪造的 0；错误通过 `CollectionErrorCode` 和 `error_message` 表达。

## 6. Agent 上报流程

### 6.1 capability 协商

Agent 在 `WorkerHello.capabilities` 声明 `resource_metrics_v2`。Server 在 `ServerHello.enabled_capabilities` 返回 Agent 声明能力与 Server 支持能力的交集。

Agent 只有在 ServerHello 中明确收到 `resource_metrics_v2` 后才启动资源采样和发送循环。未协商时：

- Agent 不发送 v2 样本。
- Server 侧 API 返回 `resource_metrics_v2_not_negotiated` 的结构化降级原因。
- 旧 Agent 或旧 Server 仍可按兼容路径工作。

### 6.2 采样和发送

1. 资源循环先执行一次立即采样。
2. 后续按采样周期触发。
3. 采样成功后保存本地 latest snapshot，并创建：

   - `Event.event_type = "resource_update"`。
   - `Event.resource_metrics = metrics`。
   - `Envelope.delivery_class = BEST_EFFORT`。
   - `Envelope.sequence` 使用 Agent 的 best-effort 传输序号。
   - `ResourceMetrics.resource_sequence` 使用采样序号，每次采样递增。

4. 资源发送采用 latest-only 单槽：新样本替换尚未发出的旧样本，并通过通知 channel 唤醒发送循环。
5. 如果发生覆盖，Agent 本地 `dataflux_agent_resource_samples_dropped_total{reason="pending_overwritten"}` 递增。

该策略优先保证控制流不被资源样本堆积拖垮。资源样本不是 durable event，不会写入 Agent 的 durable event 队列，也不保证每一个样本都到达 Server。

### 6.3 Agent 本地观测指标

Agent admin HTTP 服务的 `/metrics` 暴露：

- `dataflux_agent_resource_samples_total`：成功生成的样本数。
- `dataflux_agent_resource_collection_errors_total`：采集或拓扑检测失败次数。
- `dataflux_agent_resource_snapshot_size_bytes`：最近样本 protobuf 大小。
- `dataflux_agent_resource_samples_dropped_total{reason="pending_overwritten"}`：latest-only 覆盖次数。
- `dataflux_agent_log_lines_dropped_total`：默认的异步 stderr 日志队列满时，当前进程累计丢弃的日志行数；显式传入 Writer 时为 0。
- `dataflux_agent_resource_sample_timestamp_seconds`：最近样本采样时间。
- `dataflux_agent_resource_collection_state{domain,state}`：service CPU、service memory、rclone process 的采集状态。

这些指标不包含 Worker ID、路径或任务内容，主要用于 Agent 自身排障。

## 7. Server 接收和 ResourceStore

### 7.1 v1/v2 分流

Server 在 Agent 控制流收到 best-effort resource event 后按 `schema_version` 分流：

- `schema_version=0`：旧 v1 资源事件维持旧 Worker 更新路径，不写入 v2 ResourceStore。
- `schema_version=2`：只有当前会话已协商 v2 时才接受，写入 ResourceStore。
- 其他版本：返回 unsupported schema 错误。

如果收到未协商的 v2 样本，Server 丢弃并记录 `resource_metrics_v2_not_negotiated`，不会把它当成普通 Worker 更新。

### 7.2 接收校验和序号

ResourceStore 只接受：

- `schema_version=2`。
- 正数 `resource_sequence`。
- 有效 `sampled_at`。
- 字段范围、NaN/Inf、负值等校验通过的样本。

Store 按 Worker 和 Agent epoch 保存状态：

- 新 Agent epoch 会创建新的资源视图。
- 小于等于最近序号的重复或乱序样本被忽略。
- 序号跳跃会累计 `ResourceSequenceGap`。
- 该 gap 是 Server 观测到的传输缺口，不能单独证明一定是 Agent 覆盖了样本。

### 7.3 内存窗口和状态

ResourceStore 是 Server 进程内的有界观测缓存，不是调度事实源，也不是 PostgreSQL 持久化数据：

- 保存最近完整 snapshot。
- 保存有限时间窗口内的派生点。
- 默认窗口 60 秒，保留时间 90 秒。
- 默认最大样本数 47，并受采样周期校验约束。
- Worker 断连后保留最近资源信息，用于展示和 freshness 判断。
- 连接状态单独由 `dataflux_worker_connected` 表示，不应仅根据旧资源样本推断在线。

### 7.4 派生指标

Server 根据相邻样本和有效数据计算：

- CPU 使用 cores 和 utilization ratio。
- 裸金属的通用 CPU 派生值来自 Host；`service_cpu_*` 单独表示 Agent 服务 cgroup 的 CPU 使用量、容量和使用率。
- rclone 进程当前 CPU 使用 cores（由相邻 `cpu_usage_nanoseconds_total` 样本换算）。
- CPU throttled ratio。
- 内存 utilization ratio。
  - 容器优先使用 service cgroup 有限 limit。
  - 裸金属在 service cgroup 没有有限 limit 时使用 Host total/used 口径。
- 磁盘 busy ratio：各有效块设备的 IO 忙碌时间增量除以采样间隔，限制在 `[0,1]` 后取最大值，不累加不同设备的忙碌时间。
- 块设备累计读取/写入字节数和操作数，以及基于相邻样本计算的读取/写入字节速率和 IOPS。
- 网络 utilization ratio：各有效接口的收发字节增量之和换算为 bit/s，除以链路速率，限制在 `[0,1]` 后取最大值。
- 网络接口收发丢包率：分别用丢包增量除以对应方向的包增量与丢包增量之和；计数器回退或没有活动时不伪造为 0。
- 网络接口累计收发字节/包/错误/丢包数，以及基于相邻样本计算的收发字节速率和包速率。
- 文件系统最大已用比例和最小可用空间。
- Host load1/load5/load15。

每次接受新样本时先清除上一轮的当前资源数值，再按本轮可用字段重新计算。内存、文件系统和 Host load 使用当前样本，不依赖相邻采样间隔；CPU、磁盘、网络等速率要求前后样本的对应采集状态均为 `AVAILABLE`、所需计数器存在且未回退、采样间隔在 `[2s,30s]`。缺失字段、不可用状态、计数器重置或无有效基线时，对应速率为未知，不沿用旧值。

有效磁盘/网络计数器不增长表示空闲，当前值和压力窗口均记录 `0`；没有任何可计算设备则为未知。网络利用率需要收发两个方向的字节计数器和非零链路速率，单方向字节速率仍可独立计算。未知值不作为零值导出。

Prometheus 按块设备和网卡分别导出原始计数器、派生速率及利用率，附带 Worker、地域、节点 UID、IP、运行环境、设备标识及方向标签；Worker 最大值聚合指标保持兼容。指标名称、标签契约、有效性与查询示例见 [指标采集](metrics.md#磁盘与网卡明细)。

容器的 service cgroup 采集失败时不会静默回退到宿主机 Host scope；否则会把宿主机资源错误地当成容器资源。

Host 内存使用 `/proc/meminfo` 口径，详情页展示当前使用、可用、缓存和总量。`working_set` 与 `oom_total` 是 cgroup 统计字段，Host 没有等价的统一内核计数器，因此不在 Host 卡片中伪造展示。

### 7.5 freshness、availability 和 coverage

这些状态是 Server 端观测质量，不是调度结论：

- `sample_state`：无样本 `missing`，随后按收到时间进入 `fresh`、`aging`、`stale`。
- `availability_state`：CPU/内存关键域不可用时为 `unavailable`；非关键资源域或采集错误存在时为 `partial`；全部可用时为 `complete`。
- `coverage_state`：根据有效窗口覆盖比例分为 `insufficient`、`partial`、`sufficient`、`complete`。
- `pressure_state`：数据不足时为 `unknown`，其余状态为 `normal`、`high`、`critical` 或 `recovering`。

压力状态使用 CPU、CPU throttling、内存、Host 内存、磁盘、网络、文件系统等观测值和 OOM/预留空间信号。进入高/恢复状态使用连续样本确认，critical 和 OOM/reserve 信号按配置执行。该状态目前只用于展示和监控。

## 8. API 和 Prometheus

### 8.1 Worker API

Worker 列表和单 Worker API 会附带 `resource_summary`，其中包含：

- `environment`、`cgroup_mode`。
- CPU、内存、磁盘、网络的派生百分比。
- CPU capacity、Host memory、文件系统已用比例。
- `sample_state`、`availability_state`、`coverage_state`、`pressure_state`。
- `collection_error_count` 和结构化 `resource_errors`。
- `resource_sequence`、`age_seconds`、`connected`。

详情接口：

```text
GET /api/workers/{id}/resources
```

返回 `resource_summary`、最近完整 `snapshot`、块设备 busy ratio 和网络接口收发丢包率。详情页使用 snapshot 展示 service cgroup、Host、rclone、文件系统、块设备、网络、PSI 和采集错误。rclone CPU 使用量来自 `resource_summary.rclone_cpu_usage_cores`；网络丢包率来自 `network_packet_loss_rates`，只在详情 API 返回，不加入 Prometheus。

### 8.2 Server `/metrics`

Server 端按 `worker_id`、`region` 暴露低基数 Worker 观测指标，主要包括：

- `dataflux_worker_connected`。
- `dataflux_worker_resource_sample_age_seconds`。
- `dataflux_worker_resource_sequence_gap`。
- `dataflux_worker_resource_sample_state`。
- `dataflux_worker_resource_availability_state`。
- `dataflux_worker_resource_coverage_state`。
- `dataflux_worker_resource_pressure_state`。
- `dataflux_worker_cpu_utilization_ratio`、`cpu_usage_cores`、`cpu_capacity_cores`。
- `dataflux_worker_memory_utilization_ratio`、`host_memory_utilization_ratio`。
- `dataflux_worker_disk_busy_ratio`、`network_utilization_ratio`。
- `dataflux_worker_filesystem_max_used_ratio`。
- `dataflux_worker_host_load1`。

状态指标采用 one-hot gauge：当前状态为 1，其他状态为 0。断连 Worker 仍可保留最近资源样本，但连接指标独立为 0，避免把陈旧资源误判为在线。

## 9. 失败和降级语义

资源观测应优先暴露“哪里不可用以及为什么”，而不是用 0 填充：

- cgroup 文件不存在、权限不足或解析失败：对应 scope/domain 标记 unavailable，并记录错误码。
- PSI 不受内核支持：不生成 0 PSI；仅缺失可选 PSI，不影响其他 CPU/内存数值。
- 单个文件系统、块设备或网络接口失败：保留其他条目，availability 可能为 partial。
- 资源列表超过上限：设置 `truncated`，Server 将 availability 视为 partial。
- rclone RC 失败：保留静态 rclone 信息，动态字段缺失并记录 RCLONE 错误。
- topology 检测失败：保留显式环境，cgroup mode 为 unknown，继续上报可用域和 collection error。
- 未协商 v2：不发送 v2 资源样本，Server API 返回结构化降级原因。
- Agent 发送槽被覆盖：本地 dropped counter 增加；Server 可通过 `resource_sequence_gap` 观察到序号缺口。

## 10. 当前边界

- 资源可观测性不参与调度，不改变 Worker 的调度排序或容量。
- rclone 重启后，当前 Agent generation 不会动态更新 `RclonePID`；rclone process scope 可能暂时不可用。
- 块设备采集使用 `/proc/diskstats`，网络采集使用 `/proc/net/dev`，PSI/netlink 等增强能力不作为当前协议的必要条件。
- ResourceStore 当前是内存状态；Server 重启后需要 Worker 重新上报样本才能恢复资源视图。
- Agent `/metrics` 的实际监听地址取决于部署配置。Kubernetes 示例使用 `0.0.0.0:9081` 以支持 probe，必须通过受控集群网络访问，不应直接暴露到公网。
