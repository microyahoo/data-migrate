# 指标采集

Server 在独立的指标 HTTP 端口提供 `GET /metrics`，默认监听 `:9091`。业务 HTTP 端口（默认 `8080`）的 `/metrics` 及其子路径返回 `404`，不会进入 IAM 登录或前端页面兜底。指标端口不挂载业务 API、页面或健康检查。每个 Server 实例拥有独立的注册表，显式注册 Go/process 标准采集器、任务查询耗时和动态 Worker 快照，不使用全局默认注册表。

## 配置与生命周期

```toml
[server]
metrics_addr = ":9091"
public_url = "https://dataflux.example.com"

[observability]
worker_enabled = true
business_enabled = true
transfer_speed_max_age = "30s"
```

`server.metrics_addr` 可通过 `DATAFLUX_SERVER_METRICS_ADDR` 或 `--metrics-addr` 覆盖，优先级为 CLI > 环境变量 > TOML > 默认值。指标端口必须与业务 HTTP、Agent gRPC 端口不同；配置非法或监听失败会使 Server 启动失败，不回退到业务端口。独立监听随进程启动，在优雅退出时与业务 HTTP 同时停止接收新请求并排空已有请求。

环境变量 `DATAFLUX_OBSERVABILITY_WORKER_ENABLED`、`DATAFLUX_OBSERVABILITY_BUSINESS_ENABLED` 覆盖 TOML 配置。Worker 采集默认开启，业务采集默认关闭（`make local` 内置监控自动开启两者）；业务采集开启时必须设置稳定的外部访问地址 `server.public_url`（环境变量 `DATAFLUX_PUBLIC_URL`）。地址只允许 HTTP(S)，不能包含认证信息、查询参数或 fragment。任务链接为 `public_url/#/task/:id`。

`DATAFLUX_OBSERVABILITY_TRANSFER_SPEED_MAX_AGE` 覆盖速度有效期，默认 30 秒，最小 30 秒；运维应使其至少覆盖 Agent 实际进度上报周期的三倍。部署前升级数据库至版本 36，并升级 Agent 才能获得明确有效的实时进度和速度；旧 Agent 不把缺失速度伪装成零。关闭业务导出不关闭数据库中的生命周期记账，不会因临时关闭采集而遗漏终态结果。迁移需暂停业务写入并安排维护窗口，具体要求见 [业务观测事件与异步归并](observation-events.md)。

仅持有主节点租约时执行后台采集；失去租约立即关闭采集状态，丢弃旧代次尚未完成的结果。重新成为主节点时先回到未知状态，再发布新快照。进程累计失败次数及耗时直方图在主备切换时不清零。指标 HTTP 入口不受业务 readiness 或 IAM 中间件拦截，主备实例均可抓取；备节点仍提供 Go/process 和采集器自监控，不应通过其 Worker 系列缺失推断 Worker 离线。当前业务与资源查询必须在同一实例内匹配对应 collector 的启用状态和快照新鲜度。

原生 Worker 历史图使用 VictoriaMetrics 的 MetricsQL。配置 `monitoring.query_url` 后，Server 启动时异步验证查询能力，验证失败会记录错误日志。`transfer_speed_max_age` 控制业务采集器接受的 Agent 进度上报年龄。历史图另检查每次抓取时距采集器最近一次成功快照是否超过 30 秒，防止采集器故障后继续展示旧快照。

配置同一环境的 `monitoring.query_url`、`query_cluster` 后，`monitoring.server_enabled = true` 为管理员启用「基础设施 → 服务监控」。关闭此开关即可恢复原有 Grafana 入口。使用各自的 VM 租户和集群标签。`monitoring.scrape_interval_seconds` 应与采集间隔一致，支持 30（默认）或 60 秒。`monitoring.process_mode = true` 时使用进程 CPU 核数和常驻内存，隐藏容器限额和网络流量面板。以下容器规则适用于 Kubernetes 模式。CPU 使用率优先按 cAdvisor 容器 CPU 累计秒数的增量除以实际采样间隔计算使用核数，再分别除以 CPU Limit（quota / period）和 Kubernetes CPU Request。摘要展示占 Limit 的比例。按 5、2、1 分钟的顺序选取首末采样均在当前主副本任期内的窗口，至少需要两次采样。内存使用率优先用同一次 cAdvisor 抓取的容器工作集除以内存硬上限。两类资源的最新采样均需在 3 分钟内，缺少有效的原始数据时按指标分别回退到当前主副本的 Kubernetes 记录规则。顶部摘要固定展示七个指标格，首次取得数值前留空，后续缺样时保留上一次有效数值，确认切主后重新获取资源读数。请求统计在同一时间范围内逐项保留最近有效结果，切换范围时重新计算。切主时无法归属的计数器增量不进入汇总。服务监控自动刷新时保留原图和路由表，收到新结果后更新。请求统计仅计入所选时段内同一主实例上有起止采样的完整抓取周期。平均 QPS 的分母累计有效增量两端实际抓取时间之差，路由按各自的覆盖秒数计算。HTTP 请求与写失败、gRPC 调用与消息、数据库操作、错误和耗时桶的标签组合按需创建。写入失败速率在有有效 HTTP 计数区间且窗口内没有写入失败序列时显示 0 次/秒。同一主实例的上一轮抓取完整，且有任期时间时基线位于当前任期内，才计入首值。五分钟速率用增量之和除以相应的实际覆盖秒数。顶部的 SSE 事件订阅连接数和「HTTP 请求」分组的同名趋势图使用 `dataflux_sse_subscriptions` 统计主实例已建立且未取消的订阅，排除授权探测、等待认证和认证失败的请求。升级前的时段没有这项采样。一个用户可以建立多个连接。「HTTP 请求」分组中的「API 并发请求数」使用主实例导出的普通 API 当前并发总数 `dataflux_primary_http_api_requests_in_flight`。VM 按图表时间桶取峰值，包含所选起止时刻。峰值为 0 表示各次抓取瞬间都没有正在处理的普通 API 请求，两次抓取之间完成的请求仍会计入请求总数。峰值仅覆盖新指标开始采集后的时段。网络流量使用独立的容器采样，连续确认同一主实例满五分钟后开始展示；有任期时间时，同一 Pod 重新获主也会重新开始这五分钟的确认。

「服务端错误率（5xx）」和「客户端错误率（4xx）」按每个采样点向前滚动 15 分钟统计。悬停在非零点时，浮层按错误次数列出前 5 条 HTTP 路由，超过 5 条时注明总数。明细按路由模板合并不同方法和同类状态码，沿用图表的路由和请求类型筛选。总体错误率包含筛选范围内全部路由。

服务监控通过 `dataflux_server_is_leader` 识别持有调度租约的实例，关闭 Worker 采集也能识别。CPU 和内存的规则样本必须晚于或等于该任期开始采集的时间（`dataflux_server_leader_since_timestamp_seconds`）。旧版本可从已启用的 Worker 采集器识别主实例；缺少任期时间时，若资源样本的三分钟回看窗口内每个抓取周期均确认同一主实例，可使用该窗口内的资源样本；角色确认中断后，仅接受最近一次主角色确认以来的样本，直至重新覆盖完整窗口。PostgreSQL 和 Redis 使用抓取时最近 45 秒内完成的检查结果，超过一个抓取周期未收到新样本时显示「未知」。

### Kubernetes 内部抓取与访问边界

`deploy/k8s/03-dataflux.yaml` 为 Pod 增加 `metrics:9091`，并创建专用 `dataflux-metrics` ClusterIP Service；业务 Service 和 Agent gRPC Service 不增加指标端口。指标 Service 设置 `publishNotReadyAddresses: true`，使未通过业务 readiness 的备用实例也能被发现。不要将指标端口加入 LoadBalancer、NodePort、Ingress、Gateway 或外部反向代理，也不要使用 hostPort/hostNetwork 暴露它。

集群内可通过 `http://dataflux-metrics.dataflux.svc.cluster.local:9091/metrics` 检查连通性。正式采集应使用 Service 对应的 Endpoints/EndpointSlice 发现，以 `metrics` 端口逐 Pod 抓取，并保留独立的 instance/pod 标签；不要将负载均衡的 Service DNS 地址配置成单一静态目标。VMServiceScrape/ServiceMonitor 应精确选择 `app=dataflux,component=metrics` 和端口 `metrics`，且不能再次过滤备用实例的 Pod readiness。

指标端口不要求 IAM 会话，包含任务、执行、Worker 和设备身份信息，网络访问控制属于部署前提。ClusterIP 不是访问授权机制：生产环境应使用受 CNI 支持的 NetworkPolicy，仅允许实际监控采集器的 namespace 和 Pod 标签访问 TCP 9091，同时保留现有 8080/9090 业务与 Agent 通信。NetworkPolicy 的允许规则取并集，已有的全端口放行策略也须一并核对。仓库不假设采集器所在 namespace 或标签，不自动下发可能阻断现有业务的网络策略。

升级时须同步迁移抓取配置：旧的 `8080/metrics` 将返回 404。部署验收覆盖域名与 LoadBalancer 上 `/metrics` 不可用、授权采集器可抓取两个 Server Pod、未授权 Pod 无法访问 9091，以及切主期间自监控连续、业务快照按新鲜度切换。本地启动多个 Server 时需分别设置 `--metrics-addr`，避免默认 9091 冲突。

## Worker 快照

- 每 10 秒刷新，成为主节点后立即进行首轮采集，每轮上下文超时为 5 秒。同一采集器不重叠执行，跨租约代次也不会并发扫描。
- 使用可返回错误、接收上下文的 Worker 查询，再读取资源观测内存视图；查询或计算失败均不发布部分结果。
- 一次发布整组不可变样本及其成功时间。失败保留上一份快照，成功读取为空时移除全部 Worker 系列。初次成功前不提供 Worker 明细。
- `/metrics` 只读取已发布快照，不访问 Store、ResourceStore、PostgreSQL、Redis 或 Agent。样本年龄和资源状态在后台采集时计算，失败后的旧值必须结合快照新鲜度使用。
- 保留既有连接、资源状态、数值和 `resource_sequence_gap` 指标的名称、类型及标签；未知资源数值不补零。`resource_sequence_gap` 仍为当前 Agent epoch 的 gauge，不是跨进程累计 counter。
- 资源视图按最新接受的 Agent 样本重新计算：有效空闲的磁盘/网络数值导出为 `0`；缺失、不可用或无法计算的数值在下一次成功快照中移除，不沿用历史值。磁盘繁忙率取有效设备的最大值，而非总和。这与后台采集失败时保留整份最近成功快照是两种不同语义。
- 新增 `dataflux_worker_scheduling_state{worker_id,region,state}` 与 `dataflux_worker_resource_protocol_supported{worker_id,region}`。调度开关与连接状态独立；协议支持以当前连接的实际协商结果为准。

## Worker 整体资源使用率

CPU 总使用率为筛选范围内在线 Worker 的 `cpu_usage_cores` 之和除以 `cpu_capacity_cores` 之和。新增以下内存 Gauge，标签为 `worker_id,region`，与 `memory_utilization_ratio` 使用相同有效作用域，并且成对导出：

| 指标（`dataflux_worker_` 前缀） | 含义 |
| --- | --- |
| `memory_usage_bytes` | 有限 service cgroup 的 working set；裸金属无有限 service 限制时使用 host current bytes |
| `memory_capacity_bytes` | 与用量配对的有限 service 内存限制或 host total bytes；未知、无限、零容量或缺少用量时不导出 |
| `filesystem_capacity_complete` | 当前报告的文件系统均有有效容量、可确认的去重身份，且没有截断或文件系统采集错误时为 1；不保证发现了全部物理存储 |

内存总使用率为有效用量之和除以有效容量之和，不取各 Worker 百分比的平均值。CPU 和内存按 Worker 有效资源视图计入，不做物理主机去重：同机多个 Worker、重叠容器配额不能用于推算唯一物理集群容量。

Worker 详情的「监控 → 内存」展示四张趋势图。原有的「内存使用与容量」和「内存使用率」沿用同一口径。有服务内存限额时取工作集（WSS）和限额，裸机无服务限额时取宿主机的 `MemTotal - MemAvailable` 和 `MemTotal`。使用率图另列含缓存的服务总用量占限额的百分比，未设置有限正值上限时不显示这条线。

「服务内存用量」与「文件系统缓存（Page Cache）」复用现有 Agent 的 resource v2 样本。以下 Gauge 均以 `dataflux_worker_` 为前缀，升级 Server 并成功抓取后才有新曲线。各项独立判断可用性，缺失时不补零。

| 指标 | 采集口径 |
| --- | --- |
| `service_memory_current_bytes` | Worker 服务 cgroup 的总用量，含计入该组的文件缓存 |
| `service_memory_working_set_bytes` | 服务工作集，扣除非活跃文件页，可能仍包含部分缓存 |
| `service_memory_current_ratio` | 同一样本的服务总用量除以服务内存上限 |
| `rclone_resident_memory_bytes` | rclone 进程 RSS，仅在进程采集可用时展示 |
| `service_memory_cache_bytes` | 服务 cgroup 的 `memory.stat`，v1 取 `cache`，v2 取 `file`，可含 tmpfs 等共享内存 |
| `host_memory_cache_bytes` | 裸机宿主机的 `/proc/meminfo` 中的 `Cached` |

服务总用量、WSS 和进程 RSS 有重叠，不能相加。服务与宿主机缓存的范围也有重叠。趋势图只反映采样时刻，无法判断两次抓取之间是否触发了 OOM。

新增逐文件系统 Gauge：`filesystem_available`、`filesystem_capacity_bytes`、`filesystem_available_bytes`、`filesystem_used_bytes`。其中 `filesystem_used_bytes=total_bytes-available_bytes`，包含普通用户不可用的保留空间，与现有单 Worker 文件系统使用率一致，不等于仅已分配数据块。缺失、不可用、容量为零或 available 大于 total 时不导出字节值；有效空闲导出 used=0。

单个 Worker 样本中的 `filesystem_id` 重复时，仅隔离该 Worker 的文件系统指标：导出的文件系统域状态为 `unavailable`，`filesystem_capacity_complete=0`，不导出该样本的文件系统明细和最大使用率，也不沿用上一轮文件系统数值。该 Worker 的其他资源域、连接状态和其他 Worker 的指标继续更新，不使整轮 Worker 快照失败；后续合法样本在下一次成功快照中恢复导出。

文件系统明细包含标签：`worker_id,region,node_uid,ip_address,resource_environment,cgroup_mode,filesystem_id,path,role,filesystem_type,mount_source,mount_point,read_only,capacity_id,capacity_identity`。身份和元数据均来自现有注册信息及 resource v2 样本，不增加 Agent 采集、协议字段或数据库结构。

Agent 自动发现或显式配置路径时会过滤 `rpc_pipefs` 等内核伪文件系统，过滤发生在文件系统采样上限判定之前；Server 接收旧 Agent 样本时也会过滤这些确定的伪文件系统，避免将其错误计入资源压力、逐文件系统指标和容量完整性校验。两端对伪文件系统采用相同的类型判定。未知类型和实际数据文件系统不能仅因暂时无法识别去重身份而被忽略；真实文件系统采集失败或截断仍保持不完整。仅靠 Server 过滤无法恢复旧 Agent 因伪挂载占满采样上限而未上报的数据文件系统，此时仍需升级 Agent 才能恢复完整性。

`capacity_id` 是规范化身份字段的 SHA-256，`capacity_identity` 定义其边界：

- `node_device`：同一 `node_uid`、文件系统类型、`/dev/` 设备源的 ext2/ext3/ext4/xfs/btrfs/vfat，忽略 Worker 和挂载路径，去重同节点重复挂载。vfat 如 `/boot/efi` 需要同时具备节点及设备身份；缺失时仍不参与可靠总量计算。
- `shared_source`：同一 NFS/SMB 挂载源，忽略节点与挂载路径；nfs/nfs4、cifs/smb3 分别规范化。不同源别名、嵌套导出可能仍指向同一物理池，不推测其关系。
- `unresolved`：overlay、tmpfs、其他未确认的实际数据文件系统类型、本地节点身份缺失或挂载源缺失；仍可导出原始字节明细，但 `capacity_id` 为空，整体容量判定不完整。不得按 Worker、IP 或挂载路径猜测物理身份。

文件系统总使用率按 `capacity_id` 去重，分子取每个身份最大 used，分母取其 total 后再分别求和；同一身份的 total 不一致则整体显示 N/A。它描述可识别的已观测挂载容量，不是唯一物理存储池资产盘点；不同配额视图、设备别名、共享导出别名不能据此自动合并。

三个总览 Gauge 跟随 Region、Worker 筛选，不受单 Worker 详情选择影响；离线 Worker 不参与。任一在线 Worker 没有新鲜样本、对应资源域或容量，文件系统身份无法确认、截断或容量不一致时，显示 N/A，不将部分小计当作整体值。详情仍显示单 Worker 资源趋势，文件系统详情沿用最满文件系统的使用率。新增字节指标与伪文件系统兼容过滤需要升级 Server；已有 resource v2 Agent 可继续上报，升级 Agent 能在采集阶段过滤伪挂载、避免占用样本上限；未知旧 Agent 数据不补零。

## 磁盘与网卡明细

每块上报的块设备、每张上报的网卡独立导出，不仅提供 Worker 最大值。原有 `dataflux_worker_disk_busy_ratio`、`dataflux_worker_network_utilization_ratio` 的名称、类型及标签保持不变，供兼容查询使用；新面板可使用明细自行计算最大值、均值、总吞吐或 Top N。

### 标签

| 标签 | 适用范围 | 来源与含义 |
| --- | --- | --- |
| `worker_id` | 所有设备指标 | Worker 注册 ID；设备身份需与 Worker 组合使用。 |
| `region` | 所有设备指标 | Worker 注册地域，可用于跨节点分组。 |
| `node_uid` | 所有设备指标 | Worker 注册的节点 UID；未上报时为空，不推测节点名。 |
| `ip_address` | 所有设备指标 | Server 从 Agent 连接观测的 IP，可能是 Pod/容器 IP，不一定是宿主机 IP。 |
| `resource_environment` | 所有设备指标 | 当前资源样本的 `container` / `bare_metal` / `unknown` / `unspecified`，不占用部署侧 `environment` 标签。 |
| `cgroup_mode` | 所有设备指标 | 当前样本的 `none` / `v1` / `v2` / `hybrid` / `unknown` / `unspecified`。 |
| `device_id` | 磁盘指标 | Agent 上报的块设备名，例如 `sda`、`nvme0n1`；不是磁盘序列号。 |
| `interface_id` | 网卡指标 | Agent 上报的接口名，例如 `eth0`、`ens5`；不是 MAC 地址。 |
| `direction` | 分方向指标 | 磁盘为 `read` / `write`，网络为 `receive` / `transmit`。 |

运行环境和 cgroup 标签描述 Worker 运行上下文，不表示磁盘/网络统计被隔离到服务 cgroup；数据范围仍由 Agent 的 proc/sys 可见范围决定。节点信息来自注册记录，设备信息来自同一份资源视图。IP、节点或环境变化会产生新的标签组合；Agent epoch、连接 ID、采样时间、任务 ID、错误文本不放入标签。链路速率作为数值指标，不作为标签。磁盘型号、介质类型、网卡类型和设备到挂载点的映射尚未采集，不做推断。

### 指标列表

下表名称均带 `dataflux_worker_` 前缀。`direction` 列为“是”的指标每个方向独立导出。

| 指标后缀 | 类型 | direction | 含义 |
| --- | --- | --- | --- |
| `block_device_available` | Gauge | 否 | 当前块设备采集状态为 AVAILABLE 时为 1，否则为 0；不是硬件健康度。 |
| `block_device_busy_ratio` | Gauge | 否 | 本设备 IO 忙碌时间增量 / 采样间隔，限制为 `[0,1]`。 |
| `block_device_io_bytes_total` | Counter | 是 | 设备累计读写字节数。 |
| `block_device_io_operations_total` | Counter | 是 | 设备累计读写操作数。 |
| `block_device_io_time_seconds_total` | Counter | 否 | 设备累计 IO 忙碌时间，毫秒换算为秒。 |
| `block_device_io_bytes_per_second` | Gauge | 是 | 最近有效相邻 Agent 样本间的读写字节速率。 |
| `block_device_io_operations_per_second` | Gauge | 是 | 最近有效相邻 Agent 样本间的读写 IOPS。 |
| `network_interface_available` | Gauge | 否 | 当前接口采集状态为 AVAILABLE 时为 1，否则为 0；不是链路 up/down 状态。 |
| `network_interface_bytes_total` | Counter | 是 | 接口累计收发字节数。 |
| `network_interface_packets_total` | Counter | 是 | 接口累计收发包数。 |
| `network_interface_errors_total` | Counter | 是 | 接口累计收发错误数。 |
| `network_interface_drops_total` | Counter | 是 | 接口累计收发丢包数。 |
| `network_interface_bytes_per_second` | Gauge | 是 | 最近有效相邻样本间的收发字节速率。 |
| `network_interface_packets_per_second` | Gauge | 是 | 最近有效相邻样本间的收发包速率。 |
| `network_interface_packet_loss_ratio` | Gauge | 是 | 最近有效区间内丢包增量 /（包增量 + 丢包增量）；无活动时不导出。 |
| `network_interface_utilization_ratio` | Gauge | 否 | 接口收发速率之和换算为 bit/s 后除以链路速率，限制为 `[0,1]`；不是单方向全双工占用率。 |
| `network_interface_speed_bits_per_second` | Gauge | 否 | 已知且大于零的接口链路速率；缺失时不导出。 |

### 有效性与生命周期

- AVAILABLE 仅表示设备采集状态，不保证每个可选字段都存在。缺失字段不补零；新设备的首个样本可导出已有原始计数器，但相邻样本派生值需等待有效基线。
- 有效空闲导出零速率和零利用率；计数器回退时原始 Counter 发布新值，当前区间派生值不导出，下一有效区间恢复。Counter 是 Agent 上报的设备原始累计值，不是 Server 自行累加，Server 重启不主动清零。
- 链路速率未知时仍导出已有的收发计数器和速率，仅省略链路速率和利用率。利用率要求两个方向字节计数器均有效。
- 设备采集不可用时仅导出该设备 `available=0`。设备从样本中消失时，下一成功快照移除其所有系列；Worker 删除、空快照和失去租约同样遵循快照整体替换规则。
- 空设备 ID 不导出；同一 Worker 同类设备 ID 重复时整轮采集失败，不发布重复序列或部分快照。失败保留旧快照，必须同时观察快照错误及新鲜度。
- Agent 当前过滤分区、部分虚拟块设备、回环及部分虚拟网络接口，磁盘最多 64 个、网卡最多 32 个；因此这里的“每个设备”指采集协议上报的设备集合，并非主机所有内核对象。所有字段齐全时，每块磁盘最多 11 条、每张网卡最多 17 条系列，每 Worker 新增最多 1,248 条。离线 Worker 不自动 TTL 删除，容量仍需按累计保留的注册数规划。

### PromQL 示例

以下使用单个采集范围 `job="dataflux"`，实际使用时替换，并增加部署侧的集群/namespace 筛选。跨集群联查时匹配键也应包含集群标签，避免连接到另一个集群的同名 Worker。

查看在线、样本新鲜、快照成功时间不超过 30 秒的设备繁忙率，保留全部设备标签：

```promql
dataflux_worker_block_device_busy_ratio{job="dataflux"}
  and on(job, instance, worker_id, region)
    (dataflux_worker_connected{job="dataflux"} == 1)
  and on(job, instance, worker_id, region)
    (dataflux_worker_resource_sample_state{job="dataflux",state="fresh"} == 1)
  and on(job, instance)
    (dataflux_metrics_collector_enabled{job="dataflux",collector="worker"} == 1)
  and on(job, instance)
    (time() - dataflux_metrics_snapshot_last_success_timestamp_seconds{job="dataflux",collector="worker"} < 30)
```

以下展示聚合逻辑，生产面板/告警需在聚合前对输入补上同样的新鲜度和连接过滤。对于按 `rate()` 计算的历史区间，还应按当前设备 `available=1` 过滤，避免消失设备的区间数据继续参与当前结果。

```promql
max by (region, worker_id) (
  dataflux_worker_block_device_busy_ratio{job="dataflux"}
)
```

按 Worker、网卡、方向查看五分钟平均吞吐（bit/s）；先对每条 Counter 求速率，不先聚合累计值：

```promql
sum by (region, worker_id, interface_id, direction) (
  rate(dataflux_worker_network_interface_bytes_total{job="dataflux"}[5m])
) * 8
```

按地域统计读写 IOPS，或查看每张网卡的单方向利用率，不使用预先截断的收发合计值：

```promql
sum by (region, direction) (
  rate(dataflux_worker_block_device_io_operations_total{job="dataflux"}[5m])
)
```

```promql
(dataflux_worker_network_interface_bytes_per_second{job="dataflux"} * 8)
  / ignoring(direction) group_left
    dataflux_worker_network_interface_speed_bits_per_second{job="dataflux"}
```

同一宿主机上多个 Worker 可能观察到同一组磁盘/接口，跨 Worker 求和前需按部署和采集范围决定是否去重；不能把每个 Worker 的主机级观测直接相加当作物理节点总量。快照默认每 10 秒刷新，原始计数器在抓取间可能重复，查询窗口应覆盖多个刷新周期；派生 Gauge 已是速率，不再对其使用 `rate()`。

## 自监控

| 指标 | 语义 |
| --- | --- |
| `dataflux_metrics_collector_enabled{collector}` | 主节点且配置开启为 1；备节点或关闭为 0。collector 为 worker 或 business。 |
| `dataflux_metrics_snapshot_last_success_timestamp_seconds{collector}` | 当前主节点代次最近一次成功发布的 Unix 时间戳；尚未成功或未启用为 0。 |
| `dataflux_metrics_snapshot_errors_total{collector}` | 当前进程累计失败轮数，包含超时。租约取消不记为采集失败。 |
| `dataflux_metrics_collect_duration_seconds{collector}` | 后台采集耗时直方图，桶为 0.01、0.05、0.1、0.25、0.5、1、2、5 秒。 |
| `dataflux_metrics_series_dropped_total{collector,reason="detail_limit"}` | 因明细配额逐轮累计丢弃的样本数；Worker 快照不截断，值为 0。 |
| `dataflux_log_lines_dropped_total` | 默认的异步 stderr 日志队列满时，当前进程累计丢弃的日志行数；显式传入 Writer 时为 0。 |
| `dataflux_dependency_up{dependency}` | 最近一次依赖检查成功为 1，失败为 0；首次完成前不提供。 |
| `dataflux_dependency_check_last_completed_timestamp_seconds{dependency}` | 最近一次检查完成时间，成功或失败均更新；尚未完成为 0。 |
| `dataflux_dependency_check_errors_total{dependency}` | 当前进程累计依赖检查失败次数。 |

PostgreSQL 和已配置的 Redis 分别每 15 秒检查一次，各自使用 2 秒上下文超时；相互独立，不阻塞 Worker 快照，也不通过抓取触发。复用现有连接池／客户端。未配置 Redis 时不输出 Redis 检查结果。检查结果随主节点代次重新初始化，累计失败次数保留。

既有 `dataflux_task_query_duration_seconds{endpoint}` 按 `/api/tasks`、`/api/tasks/stats`、`/api/tasks/list/page` 和 `/api/tasks/list/facets` 分别统计，不含认证与响应序列化。所有节点提供此进程级指标以及标准 `go_*`、`process_*` 指标。

## Server HTTP 请求指标

业务 HTTP 端口的所有请求由统一中间件观测，指标从独立的9091端口导出，不受Worker或业务快照开关、主节点身份限制。备用节点拒绝业务请求的503也计入；指标抓取不会计入HTTP请求指标。此处不包含Agent gRPC流量，不需要修改Agent或数据库。

| 指标 | 类型 | 标签 | 含义 |
| --- | --- | --- | --- |
| `dataflux_http_requests_total` | Counter | `method,route,request_kind,status_code` | 已结束的HTTP处理函数数量，包含成功、认证/权限拒绝、参数错误、路由404/405、备用节点503及异常中断。 |
| `dataflux_http_response_errors_total` | Counter | `method,route,request_kind,stage,error_type` | 响应写入、复制、刷新或编码失败的请求数，每个请求只计首次失败，不修改实际已发送的状态码。 |
| `dataflux_http_request_duration_seconds` | Histogram | 同上 | 请求进入观测中间件至处理函数退出的耗时，包含路由匹配、认证、主节点检查、业务处理及响应序列化/写入。 |
| `dataflux_http_requests_in_flight` | Gauge | `method,route,request_kind` | 当前尚未退出的HTTP处理函数数量，包含等待认证及未关闭的事件流。 |
| `dataflux_sse_subscriptions` | Gauge | 无 | 当前实例 EventHub 中的活跃订阅数。无订阅时导出 0。 |

耗时桶为0.005、0.01、0.025、0.05、0.1、0.25、0.5、1、2.5、5、10、30、60秒以及`+Inf`。这不是客户端端到端耗时，不包含进入处理函数前的连接排队，也不保证客户端已收到全部数据。长于最大有限桶的请求不适合用这套桶精确估计尾延迟。

标签约束：

- `method`仅保留GET、HEAD、POST、PUT、PATCH、DELETE、OPTIONS、CONNECT、TRACE，其他方法归为`OTHER`。
- `route`使用已注册的路由模板，如`/api/tasks/{id}`，不包含实际任务/Worker ID、用户、token或查询参数。未知路径、方法不匹配且无匹配兜底路由的请求归为`__unmatched__`。CONNECT也归入该标签，避免自动重定向路径携带动态值。静态资源合并为`/static/`。
- `request_kind`为固定枚举：`api`普通API；`stream`事件流`/api/events`；`transfer`清单上传与CSV导出；`probe`健康、就绪探针及事件流权限探测；`static`静态资源；`other`其他请求。分类依据路由，而非响应是否成功。
- `status_code`为首个最终HTTP状态码，100/103等临时响应不作为最终结果；正常返回且未显式写入状态默认为200。发生panic或`http.ErrAbortHandler`时记录`aborted`并原样继续传播，不伪造500，也不改变原有恢复行为。无已记录状态的连接接管记为`hijacked`。
- `cluster/namespace/job/pod/instance`由抓取系统添加，不由应用硬编码；`route`避免了业务`endpoint`标签与抓取端口标签的冲突。

Counter和Histogram在请求退出时更新。SSE 请求进入中间件时计入 in-flight，通过认证并订阅后才计入订阅数，关闭时才计入完成数和总连接时长，因此普通接口QPS及延迟必须筛选`request_kind="api"`。上传下载也独立分组，避免大文件处理时长污染普通API分位数。正常取消后返回仍按实际记录的状态计数，不能把这些指标解读为客户端实际成功接收数据的证明。

指标按实际出现的标签组合创建；从未收到请求的组合没有序列，进程重启后Counter归零。未部署、无流量、不足两个抓取点、抓取失败应区别看待；不要把全局缺失补为0。通过`rate`处理重启，先求各序列速率再按Pod或接口聚合，不对分位数做平均。HTTP指标不使用业务快照新鲜度过滤。

普通API QPS：

```promql
sum by (method, route) (
  rate(dataflux_http_requests_total{
    cluster="${cluster}", namespace="${namespace}", job="${job}",
    request_kind="api"
  }[$__rate_interval])
)
```

普通API P95：

```promql
histogram_quantile(0.95,
  sum by (le, method, route) (
    rate(dataflux_http_request_duration_seconds_bucket{
      cluster="${cluster}", namespace="${namespace}", job="${job}",
      request_kind="api"
    }[$__rate_interval])
  )
)
```

服务端失败率的分子为`status_code=~"5..|aborted"`，分母为同范围普通API总请求数；401/403归入单独的4xx比例。只有分母有正速率时才展示比例；已存在有效请求速率但没有错误序列时才可以将错误数按该分母补0。

HTTP QPS不等于业务TPS。异步任务完成吞吐继续使用`dataflux_task_executions_total{region,task_type,result}`，Remote同步完成吞吐使用`dataflux_remote_sync_total{region,result}`；如只统计成功完成，应筛选`result="success"`。数据库驱动操作和gRPC通信使用下述独立指标。

## 数据库驱动与连接池

指标从Server的9091端口导出，不依赖主节点身份、Worker或业务快照开关。PostgreSQL在创建pgx连接池前安装tracer，Redis在客户端首次使用前安装hook，覆盖后台任务而非仅HTTP入口。采集连接池状态只读取本地统计，不访问数据库，也不在SQL执行路径写入观测表。

| 指标 | 类型 | 标签 | 含义 |
| --- | --- | --- | --- |
| `dataflux_database_operations_total` | Counter | `database,pool,operation,result` | 已结束的驱动操作次数；result为success、not_found、error。 |
| `dataflux_database_errors_total` | Counter | `database,pool,operation,error_type` | 失败操作数，按有限错误类别统计，不含正常未命中。 |
| `dataflux_database_operation_duration_seconds` | Histogram | `database,pool,operation` | 成功和失败操作的耗时；桶为0.001、0.005、0.01、0.025、0.05、0.1、0.25、0.5、1、2.5、5、10、30秒。 |
| `dataflux_database_pool_connections` | Gauge | `database,pool,state` | PostgreSQL的total/idle/acquired/constructing，Redis的total/idle；total包含子状态，不能把各状态相加。 |
| `dataflux_database_pool_limit` | Gauge | `database,pool` | PostgreSQL的MaxConns；Redis的MaxActiveConns，未设硬限制时显示PoolSize参考值。 |
| `dataflux_database_pool_waits_total` | Counter | `database,pool` | PostgreSQL成功Acquire中发生等待的次数；Redis等待连接次数。 |
| `dataflux_database_pool_timeouts_total` | Counter | `database,pool` | PostgreSQL上下文取消的Acquire次数，含deadline；Redis连接池等待超时次数。 |
| `dataflux_database_pool_pending_requests` | Gauge | `database="redis",pool` | 当前等待Redis连接的请求数。 |
| `dataflux_database_pool_wait_duration_seconds_total` | Counter | `database="redis",pool` | Redis累计连接等待时间；不以PostgreSQL Acquire总耗时冒充纯等待时间。 |

`database`为postgres或redis。PostgreSQL的`pool`为business、projection与inventory，分别为业务、观测归并和独立库存连接池；inventory最多一个连接，不挤占另两池的连接额度。Redis分别为baseline、scheduler、sessions、event_hub，对应四个实际客户端，不遗漏调度器、鉴权或事件广播访问。

`operation`为固定类别。PostgreSQL按SQL首词区分select/insert/update/delete/with/begin/commit/rollback/savepoint/release/set/show，其他归为other；带前导注释或使用预备语句名称的调用可能归为other，不进行完整SQL解析。batch、copy、prepare、connect和acquire分别统计。Redis仅保留代码中允许的常见命令名，其他归为other；pipeline按整批计数和计时，connect单列。SQL全文、参数、表名、Redis key/value、DSN、原始错误信息均不进入标签。

`error_type`为timeout、canceled、pool_timeout、pool_exhausted、deadlock、serialization、constraint、connection、lock_unavailable、server或other。SQLSTATE 57014归为canceled，不能仅据此区分主动取消与statement timeout；详细原因需查PostgreSQL服务端日志。Redis.Nil属于正常未命中。PostgreSQL QueryRow的零行结果通常在Scan时才形成ErrNoRows，而tracer已将查询本身记为success，因此不能用这些指标计算业务对象不存在的次数。

计时及统计边界：

- PostgreSQL Query/QueryRow计到结果Rows关闭，可能包含应用消费结果的时间；Exec计到驱动操作结束。它们不是纯数据库内部SQL执行时间。获取连接等待在acquire中单列，事务整体持续时间没有单独计时，begin/commit/rollback按操作记录。
- PostgreSQL Batch按整个SendBatch到结果Close的周期计一次，包含其中语句失败；不会把整批时长重复赋给每条SQL。CopyFrom、prepare和建连也有观测。
- Redis命令/pipeline耗时包含连接获取、网络、驱动内部重试；不是每次网络重试各计一次。pipeline任一命令发生非Nil错误即标记整批失败，同时原样返回驱动结果。未增加逐命令的pipeline耗时。
- acquire/connect/prepare可能嵌套于其他操作，排查时分别查看，不能把所有操作次数当数据库QPS，也不能把所有耗时相加。只要一个嵌套操作失败，其外层也可能记录失败，错误计数不代表唯一事故数。
- Redis PubSub收消息不经过普通命令hook，未统计每条订阅消息的处理耗时/错误；常规PoolStats也不包含PubSub专用连接。没有配置Redis时对应序列缺失，不补零。

### 数据库操作日志

上述 PostgreSQL tracer 与 Redis hook 同时写入 Server 标准日志，不依赖 API、
调度器等调用方是否继续传递或记录错误。覆盖 PostgreSQL 的 business、projection、
inventory 三个连接池及 Redis 的 baseline、scheduler、sessions、event_hub 客户端。

- 日志为 zap JSON；驱动操作失败的消息为 `database operation failed`，级别由独立字段
  `level` 表示：普通错误和超时为 `error`，取消类为 `warn`。`pgx.ErrNoRows` 和 `redis.Nil` 不作为错误日志。
- 已结束操作耗时达到 1 秒记录消息 `database operation slow`，级别 `warn`；失败操作
  只写失败日志，不再重复写慢日志。此阈值不取消 SQL，也不为请求增加执行期限。
- 日志包含 `database`、`pool`、`operation`、`duration_ms`；失败时包含有界的
  `error_type`、可用的 `sqlstate` 和 Go 错误类型 `error_kind`。不输出原始错误文本，
  避免数据库错误的 Message、Detail 或包装错误泄漏数据、SQL、凭据。
- Query/Prepare 的 `sql_fingerprint` 为原始 SQL 文本 SHA-256 的前 16 个十六进制字符，
  用于关联同一 SQL；不是 SQL 全文，空白变化也会改变指纹。不记录参数、Redis key/value、
  DSN、连接地址或批量 SQL。其余操作的指纹为空，指纹不进入指标标签。
- acquire/connect/prepare 与外层 SQL 可能各写一条日志；这是不同驱动阶段，不能按
  日志行数计算唯一故障次数。日志耗时与指标边界相同，并非纯数据库执行时间。

仅覆盖已结束的驱动操作；尚未返回的阻塞查询不会在 1 秒到达时主动发出日志。
Redis PubSub 接收不经过命令 hook，此处不覆盖其订阅消息错误。日志补齐不改变
Store 方法现有的错误返回、未找到判断或调用方忽略错误的行为。

### 请求及采集诊断日志

以下日志均为 zap JSON：`level`、`msg`、`service`、`version`、`caller` 是独立字段，
不再把级别拼进消息文本。

认证失败使用 `auth failed` 安全日志（级别 `warn`），包含 `request_id`、固定的 `stage`、
调用方收到的 HTTP `status`、有界的 `error_type` 和可用的 `upstream_status`。`status` 是
调用方拿到的结果状态（Bearer 401、OAuth redirect 302、授权拒绝 403），不是上游状态；
上游未知时 `upstream_status=0`。Bearer 401、OAuth 失败 302、密码登录失败以及退出/能力
查询降级不依赖集中 5xx 日志。

IAM 授权拒绝（`stage=authorization`、`error_type=denied`）额外记录 `action`、`resource`、
`username` 和 `subject`。拒绝结果有 5 分钟决策缓存，只有每个
`(subject, action, resource)` 的首次判定落盘，因此这一行是定位"谁在反复申请自己不拥有的
权限"的唯一线索；缺少身份字段时该问题无法排查。`username` 是 IAM 登录名，`subject` 是稳定
主体标识，与任务 `owner` 的 `iam:<subject>` 同源。身份字段只出现在授权拒绝这一条路径上，
不含邮箱、令牌或凭据。

除上述身份字段外，不记录原始错误文本、IAM 响应正文、OAuth error 参数、邮箱或凭据；
IAM HTTP 错误也不再将响应正文存入错误对象。授权拒绝日志不输出上游
reason/decision/trace_id。

HTTP 观测中间件为每个请求生成新的 `X-Request-ID` 响应头，不信任客户端传入的同名头。
非探针请求返回 5xx 时集中记录一条 `http request failed`（级别 `error`），包含
`request_id`、归一化的 `method`/`route`、`status`、`duration_ms`，以及可用的
`task_id`、`shard_id`、`stage`、`error_type`、`sqlstate`、`error_kind`。
标准 API、Huma 和鉴权错误均可登记原始错误用于安全分类；没有登记原因的 5xx
仍有状态日志，但 `error_type=unknown`。异常退出的 handler 使用 `status=aborted`，
不吞掉 panic，也不记录 panic 内容。`/healthz`、`/readyz` 及备用节点的预期 503
在没有响应传输/编码失败时不记故障日志；原有 HTTP 指标仍照常统计，响应正文和流式传输行为不变。

`Write`、`ReadFrom`、可返回错误的 Flush 及 `writeJSON` 编码失败会在 handler 结束时
记录同一条集中失败日志，带 `response_failed=true`，每个请求仅记录和计数首次响应失败。
`stage` 为 `response_write`、`response_copy`、`response_flush` 或 `response_encode`；
复制失败也可能来自源 Reader，不能仅凭该阶段认定客户端断连。
状态码仍反映已发送的 HTTP 头，已发出 200 后不会伪改为 500；此类失败应使用
`dataflux_http_response_errors_total` 区分，不能只查询 5xx 计数。仅记录 writer/encoder
实际返回的错误，不保证探测内核缓冲后才发生的断连，也不记录响应内容或原始错误文本。

PostgreSQL 和 Redis 失败/慢操作日志会读取传入 context 中的
`request_id`、`task_id`、`shard_id`，不将这些高基数字段加入指标标签。
HTTP 中间件从 task/shard 详情路由设置业务标识；API 的 task 读取、task summary、
shard 读取及主要 worker/remote 详情读取也已接入可传递请求 context 的 Store 方法。
洞察详情的 task、差异清单及父任务读取使用保留错误的 lookup 接口；数据库错误/超时返回
通用 500 并保留安全的错误归因，只有真实不存在或不可见才返回 404。洞察详情路由也设置 `task_id`。
`/api/admin/diff-manifests/{id}`、`/api/insight/manifests/{id}` 详情及取消/删除接口的
前置读取同样使用该 lookup 接口，并设置 `task_id`；查询失败时不执行后续更新/删除，
取消/删除接口会释放生命周期互斥锁。管理员要求及原有的 403/404 隐藏规则保持不变。
`PUT /api/tasks/{id}/visibility` 的 task 和差异清单查询同样保留请求上下文和错误，
查询失败返回通用 500，不更新可见性，也不发送可见性变更事件。
已有 context-aware 查询自动继承这些字段。后台调用没有 HTTP request ID，
仍使用 `context.Background()` 的其他旧 Store 方法不会自动带上请求关联字段；
需要调用方显式使用 context-aware 接口或 `logging.WithLogContext`，不从 SQL 参数推断身份。

Worker、依赖探测、business 和 task_inventory 采集失败通常记录
`collection failed`（级别 `error`），包含 `collector`、安全的失败 `stage`、耗时及错误分类。
唯一例外是 business 采集因 observation 投影未追平失败：当 `ErrObservationBehind` 的积压满足
`observation_pending > 0`、没有隔离事件（`observation_pending_quarantined = 0`），且最老事件年龄
小于 `ProjectionDeferredGrace`（等于 `10 * ProjectionPollInterval`，当前 projector 每秒轮询，
即 10 秒）时，记为 `collection deferred`（级别 `info`）。积压含隔离事件、最老事件超过阈值或
其他采集错误仍是 `collection failed`（`error`）。延后是预期内的等待而不是故障：样本里 74 次
延后全部自行恢复，因此它不占 `warn`，落后程度由 `dataflux_business_observation_valid` 与
`collection recovered` 体现。

两类日志都附带以下结构化字段：
`observation_pending`、`observation_pending_task`、`observation_pending_shard`、
`observation_pending_attempt`、`observation_pending_remote`、`observation_pending_quarantined`、
`observation_pending_waiting`（`waiting_*` 事件）、`observation_pending_failed`（其他非空 error）、
`observation_oldest_age_seconds`、`observation_next_retry_seconds`、
`observation_deferred_grace_seconds`；`error_kind` 为 `*store.ObservationBehindError`。

`collection deferred` 只改变日志级别，该次采集仍被丢弃（`dataflux_business_observation_valid=0`）；
根因修复是 scan_id 水位，不是日志分级。同一采集器相同错误在一分钟内只记录首次；
去重签名包含 `deferred` 状态，因此 deferred 升级为 failed 会立即记录，不被抑制。
恢复时记录一次 `collection recovered`（级别 `info`）；`suppressed` 表示期间抑制的重复次数。
限频不影响错误计数、快照有效性和最后成功时间；切主或主动停止造成的取消/旧代结果不记故障，
采集超时后返回的“成功”仍按超时处理。错误日志不输出原始错误文本、请求体、响应体、
查询参数、认证头、凭据或 SQL/Redis 参数；关联 ID 有长度及字符白名单限制。

## gRPC 通信

gRPC StatsHandler覆盖Server已注册的AgentControlService方法，无需修改Agent或Protobuf协议。方法标签从静态ServiceDesc解析，不使用客户端传入的任意方法字符串、Worker ID、IP、消息ID或消息内容；未知方法统一归为unknown。gRPC库在进入RPC处理前拒绝的非法/不存在方法未必触发完整Begin/End，因此不宣称这些计数覆盖所有无效HTTP/2请求。

| 指标 | 类型 | 标签 | 含义 |
| --- | --- | --- | --- |
| `dataflux_grpc_started_total` | Counter | `service,method,rpc_type` | 已进入处理的RPC/流启动次数。 |
| `dataflux_grpc_completed_total` | Counter | 上述标签及`code` | 已结束RPC/流的标准gRPC状态码分布。 |
| `dataflux_grpc_active` | Gauge | `service,method,rpc_type` | 正在执行的RPC或存续的流。 |
| `dataflux_grpc_duration_seconds` | Histogram | 上述标签及`code` | 完整RPC/流生命周期时长，结束时记录，不是单条消息处理耗时。 |
| `dataflux_grpc_messages_total` | Counter | `service,method,rpc_type,direction` | Server收到或成功发送的消息数；长连接未结束也持续增长。 |
| `dataflux_grpc_message_bytes_total` | Counter | 同上 | 未压缩Protobuf消息字节，不含协议头。 |
| `dataflux_grpc_wire_bytes_total` | Counter | 同上 | 压缩后消息字节加gRPC framing，不含HTTP/2、TLS、TCP开销。 |
| `dataflux_grpc_connections` | Gauge | 无应用标签 | 当前底层transport连接数。 |
| `dataflux_grpc_connections_total` | Counter | 无应用标签 | 底层transport累计建连次数。 |

`rpc_type`为unary、client_stream、server_stream、bidi_stream或unknown；现有Connect/ResultStream是双向流，SplitManifestStream是服务端流。direction为receive/transmit，以Server视角定义。code为标准gRPC状态名称，例如OK、Canceled、DeadlineExceeded、Unavailable；Canceled可能是正常退出或切主，不直接等于Server故障。

时长桶为0.005、0.01、0.05、0.1、0.5、1、5、10、30、60、300、900、3600秒及+Inf，长于最大有限桶的流无法精确估计尾分位数。流活跃期间使用active、messages及bytes观察，不将调用启动QPS当消息吞吐，不将数小时连接寿命当处理卡顿。一个连接可复用多条RPC，一个Agent也可能使用多条流，因此transport连接数、active流数和在线Worker数不可互换。

## Server Pod 网络吞吐

Server网卡层流量使用平台现有kubelet/cAdvisor的`container_network_receive_bytes_total`和`container_network_transmit_bytes_total`，而不是在应用进程内重复采集宿主机网卡。Server Dashboard通过Pod→ReplicaSet→Deployment owner链定位Server Pod，按cluster/namespace/pod/interface对重复抓取去重，再展示每张接口的收发B/s，不跨接口求和以避免隧道流量重复计算。

当前平台匹配`job="kubelet",metrics_path="/metrics/cadvisor"`，网络通常由Pod的pause容器导出，不能按`container="dataflux-server"`筛选。KSM owner信息和原始网络样本使用45秒展示新鲜度门槛，缺失或过期保留N/A。这是Pod网络命名空间的全部流量，包含HTTP、gRPC、数据库和其他通信，不等同于应用有效传输速度；hostNetwork场景还可能包含宿主机共享流量，应结合部署模式判断。

## 资源类别可用性

`dataflux_worker_resource_domain_state{worker_id,region,domain,state}` 按 CPU、memory、filesystem、disk、network、pressure 六类输出 one-hot 状态（CPU 的标签值为 `cpu`）。`available` 表示已有可计算值，`unavailable` 表示缺失、失败或连续样本不足，`not_applicable` 表示协议不支持或明确没有适用设备。没有磁盘／网卡且无对应采集错误时为不适用；权限、读取错误和截断不能归为不适用。压力需要 CPU、内存及时间覆盖均满足要求。所有资源阈值查询还需检查连接、样本新鲜度及 Worker 快照新鲜度。

## 业务指标

业务采集独立于 Worker 采集，每 10 秒生成一次不可变快照，单轮预算 5 秒；抓取不访问数据库。事务一致性读取任务、分片、Worker 和 Remote，成功后整体发布；读取或提交失败保留旧快照并增加失败次数。查询必须同时检查 `collector="business"` 开启及快照成功时间，不能把旧值当成当前状态。

正常续租引起的序列化冲突在同一采集预算内重试完整事务，最多三次尝试；每次重新构建快照、配额与 checkpoint，不复用已回滚尝试的输出。重试不延长 5 秒总预算；租约失效或 owner／epoch 改变时拒绝提交，不作为正常续租放行。

### 标签约定

| 标签组 | 字段与用途 |
| --- | --- |
| 区域汇总 R | `region,task_type`；task_type 为 sync、landing、warmup、insight |
| 执行明细 E | `task_id,task_url,execution_id,region,task_type,source_region,destination_region,owner,owner_display_name` |
| 排队明细 Q | `task_id,task_url,queue_id,region,task_type,source_region,destination_region,owner,owner_display_name` |
| 分片明细 S | E 加 `shard_id,attempt_id,worker_id`，明确逻辑分片、重试及归属 |
| Worker W | `worker_id,region`；不混入任务身份，完整汇总不受明细限额影响 |

region 是执行记录中的业务归属区域（洞察使用源区域，其他任务优先目的区域、为空时使用源区域），不等同于每个分片实际 Worker 区域。跨区域排查可保留源／目的区域并与 Worker 信息关联。部署侧附加 `environment,namespace,cluster,job,instance`，应用不猜测部署标签。路径清单、错误原文、凭据和不断变化的时间戳不进入标签；错误原因使用有限枚举。

创建者标签使用任务的 `owner`（稳定 IAM 身份，兼容历史用户名）和 `owner_display_name`（展示名），不表示当前抓取者或操作人。标签取同一快照中的当前任务记录；旧任务缺失身份时使用空字符串，不推断为管理员。任务物理删除后，仍保留的失败执行明细创建者为空；此处不承诺历史身份审计。显示名补全或修改会产生新的标签组合，按人聚合优先使用 owner。现有区域汇总、累计执行结果及耗时 Histogram 不增加创建者维度，不能据此追溯按创建者统计的历史终态次数。包含身份信息的9091端口及监控数据源应限制为授权内部访问。

排队身份指标 `task_queue_wait_seconds` 和执行身份指标 `task_execution_observable` 额外带 `task_name,status`，供任务列表展示当前任务名称和数据库原始状态。名称可重复、可修改，不能作为关联键；仍按 `task_id` 关联，未知名称不以ID伪造。两字段从同一次一致性快照中已读取的任务记录取得，不新增数据库查询、迁移或Agent字段。标签仍受queue/task明细配额和快照替换生命周期约束，不传播到区域汇总、累计结果或其他逐分片指标。升级前的Server不提供这两个标签，Dashboard对应字段显示N/A。

### 任务库存

`dataflux_task_inventory_transferred_bytes{region,task_type,status}` 为现存任务最近一轮已落库的逻辑传输字节总量（Gauge）。任务的 `shards_total>0` 时读取 `tasks.shard_bytes_done`，否则读取 `tasks.bytes_done`；不叠加两者，不用旧任务结果补偿已重置分片。洞察任务的扫描字节不计入，导出0。包含终态保留任务，不受执行明细配额限制；Server重启或切主后重新读取数据库，不依赖进程内累加。重试、重跑或物理删除任务可使值下降，不代表历史所有轮次累计流量，也不是所选时间范围内增量，禁止使用rate/increase。该值复用任务库存的同一GROUP BY，不扫描分片或实时进度表；任务级分片汇总依赖业务更新和校准，叠加60秒库存周期，可能落后实时进度。与任务数共用独立库存有效性和150秒新鲜度门槛；空库存导出0，采集失败不能补0。

`dataflux_tasks{region,task_type,status}` 是当前数据库保留的任务记录数；`dataflux_tasks_by_owner{region,task_type,owner,owner_display_name}` 是同一批记录按创建者汇总的数量。两者为 Gauge，不使用 rate/increase；后者已包含所有状态，不能与前者相加。统计涵盖 sync、landing、warmup、insight，包括未来才到期的定时任务、终态保留任务及 canceling/deleting 记录；物理删除后移除。重跑只改变状态，不增加库存，同一任务多轮执行仅占一条任务记录。

status 使用数据库原始状态 pending/importing/running/canceling/deleting/completed/failed/canceled，不是任务列表派生的 waiting/scanning 阶段。统计为整个环境的库存，不应用当前用户的权限过滤或列表搜索条件。region 根据当前 Remote 配置推导，洞察使用源区域，其他任务优先目的区域；无法解析使用空字符串，因此可能与旧执行登记时的区域不同。

库存独立于10秒业务快照：主节点在业务观测配置开启时立即采集一次，此后每60秒采集；单轮总预算5秒，使用专用inventory连接池（最多1连接，最小连接数及最小空闲数为0）。只读REPEATABLE READ事务内通过数据库GROUP BY读取当前任务及Remote，不读取路径清单、不增加逐任务查询、不写观测表或checkpoint、不依赖事件归并完成。单SQL超时4秒、锁等待上限500毫秒，关闭该事务的并行查询工作进程。查询前及事务结束后检查当前租约，失去主身份清空库存快照并拒绝旧代次发布。

库存失败仅增加 `dataflux_metrics_snapshot_errors_total{collector="task_inventory"}`，不会使业务快照无效或打断业务无进展计时。业务归并落后也不阻止读取真实任务库存。两份快照并非同一时间点，库存与执行数量不可假定严格同步。专用连接池隔离的是连接额度与采集超时，不隔离数据库CPU、磁盘和内存；查询仍随任务记录与创建者分组数量增长，需按部署规模验证容量。

每个已知区域的四种类型和八种状态均补齐真实零值；创建者汇总仅导出当前实际存在的分组，最后一个任务删除后对应系列消失。失败保留最后成功快照及其时间戳供诊断，但 `dataflux_task_inventory_valid` 立即归零；恢复成功后重新置1，空库成功也更新快照。展示库存必须同时满足抓取up=1、`dataflux_metrics_collector_enabled{collector="task_inventory"}=1`、`dataflux_task_inventory_valid=1`及独立成功时间戳年龄在0至150秒内。不能沿用business的30秒门槛或business valid替代，禁止用vector(0)伪造空库。

库存观测链路使用 `dataflux_metrics_snapshot_last_success_timestamp_seconds`、`dataflux_metrics_snapshot_errors_total`、`dataflux_metrics_collect_duration_seconds` 的 `collector="task_inventory"` 系列；`dataflux_task_inventory_valid` 是最新采集成功性，不单独保证新鲜度。告警应结合启用状态及持续失败/停更判断，不将备节点的禁用状态解释为库存故障。库存池延迟和错误可通过数据库指标的 `pool="inventory"` 单独查看。

容量验证参考（2026-10-21）：隔离PostgreSQL 16、2 CPU/3 GiB、tmpfs、work_mem=4MB，50个Worker、20个活动执行，20个Remote、最多100个创建者，其余为合成历史任务。每档各采集六次，下表为中位数；库存和业务采集顺序执行，无并发业务压力，不能解释为生产容量上限。

| 现存任务记录 | 10秒业务采集耗时 | 独立库存采集耗时 |
| --- | --- | --- |
| 1,000 | 25.7 ms | 5.5 ms |
| 10,000 | 26.9 ms | 33.0 ms |
| 100,000 | 23.7 ms | 518.4 ms |
| 500,000 | 22.8 ms | 1,084.3 ms |

该验证覆盖历史记录增长，不覆盖大量活动分片、真实存储延迟、高基数创建者或生产并发竞争。库存仍执行全量扫描及聚合；上线后应监控inventory池耗时、库存采集失败和快照年龄，并在规模增长时重测。

以下名称均带 `dataflux_` 前缀；未标注 Counter／Histogram 的为 Gauge。

| 指标后缀 | 标签 | 含义 |
| --- | --- | --- |
| `tasks` | R,status | 当前现存任务记录数量，不是累计执行次数 |
| `tasks_by_owner` | R,owner,owner_display_name | 当前现存任务按创建者汇总，覆盖全部状态 |
| `task_inventory_transferred_bytes` | R,status | 现存任务最近一轮已落库的传输字节总量，含终态记录，不计洞察扫描量；Gauge，重试／删除可下降 |
| `region_due_tasks` | R | 已到执行时间、仍等待启动的完整任务数量 |
| `region_eligible_workers` | region | 已连接、健康且允许调度的 Worker 数量 |
| `region_available_worker_slots` | region | 上述 Worker 基础分片余量，不代表满足某个任务所有约束 |
| `task_executions` | R,state | importing/running/canceling/deleting 的执行数量 |
| `task_recent_failures` | R | 最近 24 小时失败执行数量 |
| `remote_sync_recent_failures` | region | 最近 24 小时 Remote 同步失败数量 |
| `task_active_shards` | R | 活动执行下所有逻辑分片数量，含已经终态的分片 |
| `task_active_max_execution_elapsed_seconds` | R | 活动执行最大已知耗时；无已知执行为 0 |
| `task_active_transfer_speed_unknown` | R | 完整传输速度未知的活动传输执行数量，不含 insight |
| `task_dispatch_waiting_executions` | R | 剩余非终态分片全 pending 且没有活动 attempt 的运行执行数量 |
| `task_canceling_executions` | R | canceling/deleting 且仍有活动 attempt 的执行数量 |
| `task_queue_wait_seconds` | Q,reason,task_name,status | 当前排队轮次的等待时长；未到调度时间不导出，名称和状态为当前任务记录值 |
| `task_execution_elapsed_seconds` | E | 当前逻辑执行开始至今的墙钟时长；未知开始时间不导出 |
| `task_execution_observable` | E,phase,reason,task_name,status | 当前至少一个工作单元可以观测；reason 为 observable 或有限不可观测原因，status为原始任务状态而非phase |
| `task_no_progress_observable_seconds` | E,phase | 连续可观测但没有有效进展的累计秒数 |
| `task_execution_unobservable_seconds` | E,reason | 没有可观测工作或全部分片终态但任务未收敛的已确认累计秒数 |
| `task_dispatch_wait_seconds` | E,reason | 当前连续调度等待时长；原因改变不重置 |
| `task_shards` | E,state | pending/assigned/dispatched/running/unknown/succeeded/failed/canceled/interrupted 九种分片数 |
| `task_progress_ratio` | E | 复用业务进度口径并限制为 0–1 |
| `task_bytes_transferred`, `task_files_transferred` | E | 当前逻辑工作处理量，不是包含历史重试流量的 Counter；不用于 rate |
| `task_total_known` | E,unit | files/bytes 总量是否精确已知；不适用和未知为 0 |
| `task_files_total`, `task_bytes_total` | E | 精确分母，未知时不导出；目录扫描不猜文件总量，字节总量只在已确认全部分片成功且清单完整时可知 |
| `task_execution_failure_timestamp_seconds` | E,phase | 本次执行不可变失败时间，phase 按最新生命周期阶段及有效 checkpoint 细分，保留 24 小时 |
| `remote_sync_failure_timestamp_seconds` | remote_id,sync_id,region | 同步失败时间，保留 24 小时 |
| `task_executions_total`（Counter） | R,result | 持久化执行终态累计次数；result 为 success/failed/canceled |
| `remote_sync_total`（Counter） | region,result | 持久化同步终态累计次数，sync_id 去重 |
| `task_execution_duration_seconds`（Histogram） | R,result | 已知开始时间的终态执行时长；桶为 10/30/60/120/300/600/1800/3600/7200/14400/28800/86400 秒 |
| `worker_transfer_speed_bytes_per_second`, `worker_transfer_speed_observable` | W | Worker 完整业务传输速度及有效性，包含取消／删除中尚未停止的传输，不是网卡吞吐 |
| `worker_transferring_shards` | W | 每个 Worker 的传输分片数，按 Worker、shard 去重；统计 sync/landing/warmup 的 running/cancel_requested/stopping attempt，包含已结束任务尚未退出的传输，不含排队、启动中与洞察任务，不依赖速度采样，不受明细配额限制；是数据库执行状态统计，不保证此刻有字节流动 |
| `task_transfer_speed_bytes_per_second`, `task_transfer_speed_observable` | E | 全部应计活动传输分片速度之和及有效性，不含 insight |
| `shard_bytes_transferred` | S | 当前尝试最近有效进度的累计逻辑字节。零字节有效，断连、过期或尚无进度时缺样；重试按新的 attempt_id 分线。两次抓取之间已结束的尝试可能没有样本 |
| `shard_transfer_speed_bytes_per_second`, `shard_transfer_speed_observable` | S | 当前 attempt 的实时速度及有效性；不使用终态平均速度 |
| `business_metrics_detail_series`, `business_metrics_detail_series_dropped` | kind | 当前成功快照已提供／因配额省略的明细系列数量 |

### 持久化与有效性

phase 为 `importing`、`transferring`、`verifying`；运行采样明确存在检查工作且没有传输工作时归为 verifying，混合工作归为 transferring。阶段切换不更换 execution_id。不可观测原因包括 `worker_disconnected`、`shard_unknown`、`reconciling`、`no_active_work`、`unsupported_progress`；终态未收敛另有 `terminal_not_finalized` 诊断。

任务在 pending 轮次预留执行 UUID，进入 importing/running 后启用；阶段切换和分片重试不重建执行。业务事务只追加生命周期事件，归并事务原子更新执行状态、累计结果及事件处理标记。重复终态更新不重复计数；任务删除保留结果。再次执行生成新 UUID。迁移时已在运行的任务不推测历史起点，继续提供其他可判断的指标。Remote 同步超时由有界后台扫描收敛为失败。

任务、分片、attempt 和 Remote 触发器只更新各自业务行上的版本/身份并追加不可变事件，不锁定共享观测汇总行。主节点在独立连接池中异步归并；实体版本用于顺序，执行 UUID 用于生命周期关联，自增事件 ID 只用于扫描排序。普通扫描创建目录、根文件或文件清单分片失败时立即终止并将扫描标记为失败，不跳过失败批次继续报告成功。协议、初始化和修复流程见 [业务观测事件与异步归并](observation-events.md)。

业务快照只在同一 REPEATABLE READ 视图中所有可见事件已处理时有效；当前分片只参与所属执行 UUID 的统计，不能将旧轮次残留分片拼入新执行。积压或隔离事件使 `dataflux_business_observation_valid=0`，保留旧快照不代表观测仍然有效。业务告警必须同时检查该指标、业务采集启用状态和快照新鲜度；Worker 资源和连接告警独立判断。

| 观测链路指标 | 含义 |
| --- | --- |
| `dataflux_observation_projection_enabled` | 当前主节点是否运行生命周期归并，不受业务指标发布开关控制 |
| `dataflux_observation_projection_last_success_timestamp_seconds` | 最近成功提交归并批次的时间，空批次也更新；不表示积压已经清空 |
| `dataflux_observation_projection_errors_total` | 当前进程失败的归并批次数 |
| `dataflux_observation_events_pending` | 所有可见未处理事件数量，包含依赖等待和隔离事件 |
| `dataflux_observation_events_oldest_pending_age_seconds` | 最老未处理事件的年龄 |
| `dataflux_observation_events_quarantined` | 连续处理失败而隔离的事件数，需要人工修复，不能直接跳过 |
| `dataflux_business_observation_valid` | 最新业务采集是否通过投影一致性检查；采集失败、停采和切主时为 0 |

排队、执行及调度等待起点持久化；普通更新不重置已开始的等待。当前 pending 轮次以入队时间和 `scheduled_start_at` 的较晚值作为等待起点；`next_run_at` 仅表示下一次 cron 触发时间，不参与当前排队判断，也不重置当前轮次。迁移回填以迁移时刻和预约时间的较晚值为起点，不推测历史等待时长。

精确分母要求本轮分片集合可证明完整。普通内联文件清单仅在当前执行分片数等于按 `files_per_shard`（未设置时使用默认值）计算的预期分片数、且分片文件总数等于完整清单条数时提供精确文件分母；扫描途中不将已有分片的小计声明为总量。Manifest 使用导入完成后保存的最终分片数确认完整性。字节分母还要求本轮全部分片成功。普通目录扫描没有持久化的扫描完成依据，因此不提供精确字节分母。终态任务的单分片重试只统计本轮参与分片，不将历史分片迁入新执行；本轮未覆盖完整清单时分母保持未知，不沿用旧轮次总量。

分片重试回到 pending 后，处理量使用分片已重置的持久化计数，不读取保留的旧 attempt 实时进度或检查数；新 attempt 的实时进度独立计算，终态使用分片最终持久化计数。执行中的分片尚无实时样本时仍按不可观测处理，不导出完整零值。

无进展／不可观测计时使用持久化 checkpoint，只累计同一租约代次内不超过 30 秒的相邻成功观测间隔；切主、失败、长间隔均冻结空白时间。同 attempt 的字节、文件、检查数增加和终态推进可重置无进展计时；逻辑分片首次成功完成也属于进展，包括在两次采集之间首次分配或重试后成功的短分片。仅更换 attempt、计数器清零或重复看到同一成功结果不重置计时。

失败阶段以执行账本保存的最新生命周期阶段为准。running 阶段仅在 checkpoint 的采集时间不早于当前阶段起点时，使用其 transferring／verifying 细分；否则回退为 transferring。其他阶段不沿用旧 checkpoint 的阶段。后续采集失败造成的连续性中断只冻结活动执行的计时，不改写已经结束执行的失败阶段。

任何最终失败的采集轮次都打断连续性，包括数据库超时、读取／写入错误和重试耗尽；同轮内部最终成功的事务重试不打断。失败先保留待持久化中断，下一次有效数据库访问在读取快照前写入失效边界，恢复首轮不累计失败间隔，随后正常累计；边界无法写入时不发布有效业务快照。

速度采样必须来自当前 Worker 连接、当前 attempt 的新 best-effort 进度消息，按 sample_id 与采样顺序去重；新鲜度按 Server 接收时间判断。心跳、重放、属性更新不会刷新速度。速度显式有效且为零时导出 0；缺失、过期、断连或状态不明时只导出 observable=0。任何应计分片不可判断时不导出任务／Worker 的不完整小计。旧连接样本不参与重连后的计算。进度可观测与速度有效分别判断：没有速度也可通过有效进度采样观察检查数等工作。

Worker 吞吐在同一业务观测事务中独立分页汇总所有尚未确认终态的 attempt，按 attempt_id 唯一计入，不依赖任务展示生命周期、执行轮次或失败明细的 24 小时窗口。任务进入 failed、canceling/deleting 或新轮次后，旧 attempt 未退出仍参与完整性判断。任务与分片明细不再向 Worker 累加速度，避免重复计数；任务失败明细的保留规则不变。

running、cancel_requested、stopping 的当前 attempt、当前 Worker 连接下的新鲜有效速度可参与汇总；其余活动状态、替换后尚未退出的旧 attempt、缺失或过期采样，使对应 Worker 的 observable=0，不输出不完整小计。活动分片无法关联其 Worker 上的 attempt 时也标记不可观测。任务类型优先采用 attempt 所属执行的历史类型；没有执行时只能回退到同一任务实体，类型无法确认则保守标记不可观测，不关联复用 task_id 的新任务。洞察任务不作为传输计入速度。所有传输确认退出、没有其他待确认传输且 Worker 仍连接时才提供有效的 0。

### 容量与清理

业务明细最多 20,000 条系列；execution/queue/task_failure/remote_failure/shard 各预留 2,000，余量按这个顺序共享。执行全部指标整组取舍，分片的速度和有效性整组取舍；活动对象优先最早开始，失败优先最近，身份作为稳定排序键。超限不影响完整的区域／Worker／结果汇总。任务及分片按不超过 1,000 条分页处理，候选集有界；采集超过预算报错而非发布半份结果。

正常结束、canceling/deleting 后移除活动身份明细，失败明细仅保留 24 小时。7 天后的 checkpoint、结束队列、终态／孤立进度和已处理生命周期事件由主节点每小时清理，每批最多 1,000 行、每轮最多 30 秒，成为主节点时立即运行一轮。未处理事件、实体游标及墓碑、执行与同步去重记录、累计结果长期保留，不因诊断清理而重新计数。未终态的 checkpoint 不按年龄误删。清理独立于业务指标发布开关；业务采集默认关闭或长期关闭时仍清理诊断数据，失去主节点租约时停止。业务开关不关闭生命周期记账与实时进度写入。

| 清理指标 | 含义 |
| --- | --- |
| `dataflux_observation_cleanup_enabled` | 当前节点是否运行清理；持有租约且支持 PostgreSQL 清理为 1，失去租约为 0，不受业务指标开关控制 |
| `dataflux_observation_cleanup_last_success_timestamp_seconds` | 最近成功清理并核对积压的时间，无候选也更新 |
| `dataflux_observation_cleanup_errors_total` | 当前进程清理失败轮数 |
| `dataflux_observation_cleanup_oldest_overdue_seconds` | 剩余可清理记录超出保留期的最大时间；含 `shard_events`（14 天保留），首次接入时该值会以真实积压天数量级出现，并非故障，发布前应先静默/调整 `DataFluxCleanupOverdue` 阈值，随后观察其单调下降 |

Server 运行时只提供指标和持久化观测事实，不自动创建 Grafana 面板或 Observability 告警规则。可导入的 Server、Worker、业务三个 Dashboard、Provisioning 示例与校验工具见 [Grafana 仪表盘](../deploy/monitoring/grafana/README.md)。面板／告警接入时应同时检查启用状态、快照新鲜度、明细遗漏与相关 observable，不以缺失数据替代正常零值。

告警项目、阈值及未知／恢复语义见 [告警设计](alerting.md)；可独立执行的 PromQL、告警规则与部署模板见 [告警部署说明](../deploy/monitoring/alerts/README.md)。规则文件不自动启用，事件去重及恢复判定仍须由通知平台落实。

### 任务详情的传输历史

迁移 68 保存任务与执行的绑定。迁移 69～71 分别为分配、启动和结束时间建立索引，恢复时间范围和事件分页依赖这些索引来限制读取量。启用任务监控前应完成迁移 71。配置本环境的 VictoriaMetrics 并启用 `monitoring.task_enabled`（或 `DATAFLUX_MONITORING_TASK_ENABLED`）后，任务监控沿用任务详情的读取权限。登录用户可查看自己或公开的同步任务，也可通过有效分享链接查看对应任务的监控，无需额外授予 IAM `dataflux_task:Read`。公开和分享访问保持只读。数据洞察任务沿用原有详情页。Worker 和服务监控仅对管理员开放。

默认窗口跟随本次执行，运行时截止最近的观测检查点。执行耗时短于一个抓取周期时，图表查询延伸至结束后的一个抓取周期，最晚到服务端当前时间，页面会在窗口补齐后停止轮询。运行耗时和事件仍使用实际结束时间。仅当前执行已完成时，监控窗口接口才按任务实例和执行 UUID 汇总该轮分片的最终传输量。部分分片重试时，上一轮已成功的分片不计入本轮。任务没有任何分片记录时沿用任务详情的传输量。图表、筛选和事件分页请求不重复汇总。缺少采样时不会用最终传输量生成曲线。单次查询最多覆盖 30 天，可通过自定义窗口回看更早的采样。调度耗时只使用能与本次启动对应的到期队列时间。数据库按任务实体和执行 UUID 保存已观测的起止时间，七天清理后仍可据此查询 VM。迁移后创建的任务按实际观测到的执行保存稳定序号；迁移时已经存在的任务以时间标识执行。任务进入终态后，若观测系统尚未处理到该任务的当前版本，页面会继续刷新。迁移前已清理执行时间的终态任务，仅在确定预设时间范围时按已绑定的任务和执行 UUID 从 VM 查找首末采样，并合并仍保留的分片分配、启动和结束时间。VM 查找范围以任务最后更新时间加一个抓取周期为上限，最多回看 30 天。分片晚于该上限结束时，事件列表仍会包含结束记录。恢复的时间范围只用于查询，不据此推算运行耗时。事件列出仍保留的尝试分配、启动和终止记录。

任务及分片的速度、累计量分别以 MiB/s、GiB 展示。分片尝试按 Worker 分线，每组最多展示 6 条，筛选候选按页读取。降采样时先按抓取间隔检查有效性，再在每个显示区间的末端绘制该区间最后一个有效值。短窗口允许传输指标与健康指标的时间戳错开。窗口上限为两个抓取周期，另计起止时间向外取整可能多出的一秒。查询要求同一主实例有有效采集快照且在传输采样时快照不超过 30 秒，速度与可观测标识须匹配完整标签和采样时间。若回看周期内出现明确无效的业务快照，查询只接受与最新有效抓取时间一致的读数。同一时间桶内若因标签变化出现多条有效序列，任务和各分片尝试分别取采样时间最新的有效读数。空区间保持缺样。累计量取逻辑字节 Gauge，保留重试或进度校准引起的变化。明细配额、采集上线时间及指标保留期均会影响可见样本。
