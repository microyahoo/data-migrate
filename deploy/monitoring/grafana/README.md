# DataFlux Grafana 仪表盘

交付一个导航首页和三个可直接导入的监控 Dashboard，分别负责 DataFlux Server、Worker 和业务监控。监控页面使用 Row 组织指标，使用 Prometheus 数据源访问 VictoriaMetrics，不调用 DataFlux API，不依赖 TestData，不创建告警、ServiceMonitor 或 NetworkPolicy。与[指标实现](../../../docs/metrics.md)及[业务观测链路](../../../docs/observation-events.md)配合使用。

## DataFlux 页面内嵌

`embedded/` 额外交付三份独立 UID 的内嵌版 JSON，由同一生成器派生，不替换 `dashboards/` 或已有线上看板：

| 文件 | DataFlux 页面 |
| --- | --- |
| `embedded/dataflux-overview-embed.json` | 基础设施 → 监控 → 业务监控 |
| `embedded/dataflux-server-health-embed.json` | 基础设施 → 监控 → Server 监控 |
| `embedded/dataflux-worker-resources-embed.json` | 基础设施 → 监控 → Worker 监控 |

启用前需要将这三份文件另行导入 Grafana 的 DataFlux Folder。嵌入版隐藏数据源选择器、移除顶部跨看板及 Home 链接，保留时间范围、手动刷新、任务/Worker/副本筛选；使用 `kiosk=1` 隐藏 Grafana 导航。内部 Worker 选择/清空链接指向嵌入 UID 并保留数据源、时间、kiosk、主题及关闭自动刷新的参数。任务、Worker 的 DataFlux 详情链接仍在新标签打开。原版 JSON、查询和面板布局不变。

数据源 UID 由 Server 运行时配置指定。这是固定环境的展示策略，不是 Grafana 数据权限隔离；隐藏变量仍可被直接访问 Grafana 的用户修改。DataFlux 配置接口与导航仅对管理员开放，不改变 Grafana 既有访问策略，不新增匿名访问、不在 URL 或浏览器中放 Token。完整配置、登录兜底、导入顺序和验收步骤见[内嵌监控说明](../../../docs/monitoring-embedding.md)。

file provisioning 示例仍只加载 `dashboards/`。需要自动加载嵌入版时，额外挂载 `embedded/` 到 `/var/lib/grafana/dashboards/dataflux-embedded`，并合并 `provisioning/dashboards/dataflux-embedded.yaml.example` 中的 provider；不要只升级 DataFlux Server 而遗漏三份新看板。

## 导入

任务失败数和 Remote 失败数使用最近24小时的执行失败数量：0为绿色，非零为红色，无数据为灰色N/A。颜色仅表示该保留窗口内有失败，不等于任务当前仍失败，也不替代告警规则。

### 全新部署首页与三个监控面板

1. 在 Grafana 中选择 **Connections → Data sources**，使用现有 `DataFlux-Prometheus`，或创建 Prometheus 类型数据源。查询根地址是 `https://vm.example.com/select/0/prometheus`，抓取间隔应匹配实际配置，示例为 `30s`。面板查询的 Min step 显式设为 `30s`，避免数据源默认15秒使速率窗口过短。不要使用 `/vmui/` 页面、`/api/v1/query` 完整地址或 `9091/metrics` 作为数据源 URL。请求从 Grafana 后端发出，须确认其网络可达性与认证。
2. 创建 `DataFlux` Folder，选择 **Dashboards → New → Import → Upload dashboard JSON file**，上传 `dashboards/` 中的四个 JSON 文件，包含导航首页 `dataflux-home.json` 和三个监控页面。
3. 顶部可选择 Prometheus 类型的数据源。Server页面另提供 **副本** 筛选，可单选、多选Pod或选择All（默认全部），候选项随数据源和时间范围刷新。可用 `var-datasource=<UID>` 指定已有数据源。
4. 隐藏变量 `cluster` 从所选数据源的 `up{job="dataflux-metrics",namespace="dataflux"}` 读取 cluster 标签，不接受 URL 覆盖。请确保抓取配置包含该标签。

兼容性基线为Grafana 11.6的内置Prometheus、Table、Time series、Stat和Gauge。查询使用Prometheus插件原生字符串转义，而不是会把单个字符串原样输出的`:json`格式。Grafana 11.6若要完整支持身份中的双引号等特殊字符，须启用`prometheusSpecialCharsInLabelValues` feature toggle；较新版本以插件实际实现为准。示例见`provisioning/grafana.ini.example`，启用时合并平台已有开关，不覆盖它们。当前常规hostname/UUID身份不依赖特殊字符，但在未验证转义的实例中不要手工传入包含引号的选中身份。

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `datasource` | Grafana 选择 | Prometheus 类型的数据源 |
| `cluster` | 自动读取 | 隐藏，从当前数据源的 up 标签获取，不接受 URL 覆盖 |
| `job` | `dataflux-metrics` | 隐藏配置，匹配 VMServiceScrape 的 job |
| `namespace` | `dataflux` | 隐藏配置，业务命名空间 |
| `region` / `worker_id` | All | Worker页面提供Region和Worker多选筛选框，Worker候选项随Region联动，默认覆盖全部；其他页面仍为隐藏配置 `.*` |
| `task_type` | `.*` | 隐藏配置，默认覆盖全部任务类型 |
| `pod` | All | Server页面可见的“副本”多选框，从当前集群、命名空间及metrics job的up标签获取Pod，含抓取失败的副本；其他页面仍为隐藏配置 `.*`。抓取状态、业务采集器状态、业务数据有效性，以及进程、HTTP、数据库、gRPC及网络查询均按所选Pod筛选，内存总量也只汇总所选副本；Server副本数中的运行、期望、可用均保持整个Deployment口径，不受Pod筛选影响 |

若当前没有新鲜数据，在 **Server 运行** Row 查看抓取状态、业务采集器状态和业务数据有效性；不要将 N/A 当成无任务或 Worker 离线。Kubernetes副本、采集状态及关键业务观测状态集中在此Row，不单独展示依赖/归并/清理内部诊断。业务端口8080不提供metrics；9091仅用于抓取，正常应通过ClusterIP发现每个Server Pod，而非经过公网业务入口。

### Server HTTP 监控

Server运行区提供“Server 内存用量”趋势图，同图展示各Pod的Go堆内存、常驻内存RSS和主备RSS总和，不再展示独立内存总量卡片。总量按当前抓取成功的Server进程RSS求和，不将Go堆与RSS重复累加，曲线不堆叠。抓取失败节点不计入，因此须结合采集状态判断覆盖是否完整；该数值不是容器内存limit。

Server运行区顶部一行集中展示“Server 副本数”“抓取状态”“业务采集器状态”“业务数据有效性”四张圆形仪表卡片；副本卡展示运行、期望、可用三个独立数值，运行和期望为蓝色，可用为绿色。三个状态仪表关闭阈值渐变和圆环分段，按当前值使用单色：值为1时整个圆环显示绿色，0时圆环为空并显示红色端点和光晕；缺失保留灰色N/A，不补零。下方再展示内存、CPU、Goroutines及任务查询趋势。

HTTP速率、失败率及耗时统一使用滚动5分钟窗口，接口QPS和HTTP响应状态的图例放右侧。抓取正常且HTTP计数器有有效速率样本时，服务端失败率和客户端错误率在无普通API请求或无对应错误时显示0%；零值按Pod由全部HTTP请求计数器派生，因此只有探针流量时也可显示0%。抓取失败、HTTP指标缺失或样本不足仍保留N/A，不使用无条件零值兜底。低流量接口在无请求窗口内没有有效耗时分位数，新进程首次请求前也尚未产生路由系列，这些情况仍保留空白，不跨缺失连线。孤立有效点允许显示点标记，避免只有一个采样点时看不到结果。

`dashboards/dataflux-server-health.json`的 **HTTP 接口** Row提供HTTP总QPS、分接口QPS、响应状态、服务端失败率、客户端错误率、接口P50/P95/P99及平均耗时、普通API并发、SSE连接数和文件传输请求数。每个Panel只展示一种量，只有一个数据源选择器。

需要Server导出`dataflux_http_requests_total`、`dataflux_http_request_duration_seconds`和`dataflux_http_requests_in_flight`后才有数据；仅导入JSON不能补齐旧Server的埋点。指标覆盖认证与主节点检查，独立于业务观测开关，不套Worker或业务快照有效性过滤。普通API使用`request_kind="api"`排除事件流、上传下载、探针和静态资源；HTTP总QPS和响应状态面板保留所有类型。服务端失败率包含5xx和`aborted`，4xx另列；失败率的零值兜底只影响展示，不改变分子和分母的普通API口径。

SSE及文件传输以in-flight观测正在进行的请求，连接/请求结束才更新完成数和耗时。任务完成TPS继续从业务Dashboard查看，不与HTTP吞吐混淆。标签`route`是路由模板，不包含任务身份。既有任务查询耗时与次数面板保留5分钟窗口及`exported_endpoint`适配，它们只覆盖两个任务查询处理函数，不等同于全接口耗时。

### 数据库、gRPC与网络流量

Server Dashboard还包含三个独立Row：

- **数据库访问**：PostgreSQL与Redis各自独立展示操作速率、错误速率、操作P95/P99、连接数、连接池配置和连接池等待速率；PostgreSQL另外展示获取连接P95和连接获取取消速率（含deadline超时），Redis另外展示连接池等待超时速率、等待请求数与平均连接等待。PostgreSQL等待速率仅统计成功Acquire中发生的等待；Redis池配置优先为MaxActiveConns，未设硬限制时展示PoolSize参考值。所有图表的图例统一放右侧，按Pod和连接池区分，连接数额外保留状态，操作速率保留操作，错误速率额外保留错误类别。操作速率排除acquire/connect/prepare，错误速率保留这些阶段；缺失不补零。区分business/projection PostgreSQL池以及baseline/scheduler/sessions/event_hub Redis客户端。驱动操作统计不等于数据库TPS；batch/pipeline按批计时，SQL/Redis参数不进入标签。
- **gRPC 通信**：调用启动速率、活动RPC、底层HTTP/2 transport连接与建连速率、流内消息速率、消息/帧吞吐对比。不展示流结束次数或完整调用时长P95，后端结束计数及耗时指标继续保留。Transport连接不等于Worker数，一个连接可复用承载多个Worker的RPC流。长连接的消息吞吐持续更新，不等于单条消息处理延迟。
- **网络流量**：读取现有cAdvisor Pod网络计数器，逐Pod/接口展示收发B/s，通过新鲜KSM owner链定位Server，不依赖Pod名称前缀，不按业务容器名筛掉pause容器网络样本。逐接口去重而不跨网卡求和，缺少平台指标保留N/A。

数据库和gRPC面板需要部署包含相应埋点的Server；Server网络面板依赖平台采集，无需Agent升级。所有查询均不套业务快照有效性条件。数据库错误详情仍需查日志，指标不存储SQL正文、Redis key或异常原文。PubSub收消息不是普通Redis命令，当前未提供其逐消息处理耗时。完整口径见`docs/metrics.md`。

“Redis 平均连接等待”展示Server获取Redis连接时，因连接池没有空闲连接而发生的平均排队时间，仅统计发生等待的获取操作，不是Redis命令耗时或建立连接的时间，单位为毫秒。抓取成功、等待次数和累计等待时间的样本均在45秒内且速率有效时，没有发生等待显示0 ms；指标缺失、样本不足、未配置Redis或抓取失败仍显示N/A，不使用无条件零值兜底。该图用于发现连接池争用，应结合等待请求数、池连接数和Redis操作耗时定位并发压力、连接占用过久或池容量不足，不能单凭等待时间决定扩容连接池或认定Redis服务端慢。

## 页面与分组

“任务传输速度”的右侧图例使用“任务名 / 任务类型 / 创建者：姓名”，保留平均速度、最大速度。任务名通过执行身份指标关联，创建者使用 `owner_display_name`，不显示任务ID或IAM编号；缺失时显示“任务名缺失”或“未知创建者”，仅表示指标缺少标签，不代表数据库任务实际未命名。同名任务仍保留独立执行身份，不合并曲线。原版和嵌入版同步使用这一格式。

业务页顶部“任务创建者”支持搜索、多选及全部，按时间范围和任务类型加载姓名候选，实际使用稳定的 `owner` 身份匹配，避免同名用户被当成同一人。它仅筛选任务传输速度，并联动任务ID候选，不影响业务总览、状态分布或当前任务表。创建者候选不依赖任务ID，不形成变量循环；没有owner身份的记录仅在全部选择下展示。历史姓名标签缺失时显示“未知创建者”，不显示IAM编号。需要包含任务名标签的Server版本才能显示完整名称；升级前写入TSDB的历史样本不会被追溯改写，不使用后来的任务名反填旧样本。

| Dashboard / 文件 | Row 与职责 |
| --- | --- |
| DataFlux Home / `dataflux-home.json` | 独立导航首页，蓝色分类标题、彩色分隔线与按钮，沿用平台Home的网格导航样式；三个入口分别跳转业务、Server和Worker监控，不执行指标查询 |
| DataFlux Server Insight / `dataflux-server-health.json` | Server 运行、HTTP、数据库、gRPC、网络流量；Kubernetes副本与关键采集状态集中在 Server 运行，观测/清理链路仅保留业务采集器状态和业务数据有效性 |
| DataFlux Worker Resources / `dataflux-worker-resources.json` | Worker 总览、Worker 详情；在线/可调度/离线数、统一状态表、资源、传输速度与逐设备数据，磁盘和网卡面板统一放入详情 |
| DataFlux Business Overview & Task Details / `dataflux-overview.json` | 业务总览、当前任务、任务传输趋势；任务数量、传输总字节数、失败率、平均执行时长、当前任务列表、四类任务状态环形图和逐任务传输速度，共14个Panel |

导航首页UID固定为 `dataflux-home`，导入后打开 `/d/dataflux-home`。首页仅保留数据源选择器，点击导航按钮时携带所选数据源UID与当前时间范围，在当前页打开目标仪表盘，不覆盖目标页的区域、任务或Worker筛选。三个监控页面顶部均增加返回 `DataFlux Home` 的链接，同样保留数据源和时间范围；首页顶部“监控首页”链接返回平台现有首页。只新增DataFlux独立首页，不覆盖或修改平台Home；如需从平台Home增加DataFlux入口，应单独维护平台Home。首页使用内置Text的HTML模式，无外部图片、脚本或插件，不要求关闭HTML净化；分类容器按可用宽度自动换行，标题颜色继承主题，默认关闭自动刷新。

Worker总览顶部按顺序展示在线Worker数、可调度Worker数、离线Worker数、当前总传输速度、当前总传输分片数五张卡片，同一行布局，前三张各占4格、后两张各占6格。可调度数仅统计在线且管理员调度开关开启的Worker，不表示实时容量、资源健康、Remote或任务约束均满足。不单独展示速度已知/未知Worker计数。当前总传输速度仍是筛选范围内可观测Worker的速度小计，不代表未知速度节点为0；Worker列表中的传输速度未知时显示N/A，确认空闲才显示0。下一行三张Gauge按顶部Region、Worker筛选汇总在线Worker，不依赖单Worker详情选择：CPU总使用率为有效使用核数之和/有效CPU容量之和，内存总使用率为有效内存用量之和/有效内存容量之和，不平均或累加各Worker百分比。CPU/内存是Worker有效资源视图之和，不是去重后的物理节点资源；容器配额重叠或多个裸金属Worker同机时不能当作物理集群容量。文件系统总使用率为可确认身份去重后的占用空间之和/容量之和，同一身份的占用取最大值，容量不一致时不展示。任一在线Worker样本、资源域、容量缺失，文件系统身份无法确认或采集被截断时，对应Gauge显示N/A，不输出部分小计；离线Worker不参与。

内存和文件系统总览需要升级Server以导出新增容量指标。Server接收旧resource v2 Agent样本时过滤rpc_pipefs等确定的内核伪文件系统；升级Agent可在采集前过滤伪挂载，避免伪挂载占用采样上限。真实文件系统仍按完整性规则计算，不补零。文件系统目前可确认同节点同设备源的ext2/ext3/ext4/xfs/btrfs/vfat，以及同一挂载源的NFS/SMB。overlay、tmpfs、节点身份缺失及其他无法可靠确认的文件系统仍提供原始容量明细，但会使整体Gauge显示N/A；不以worker_id或挂载路径猜测全局存储身份。设备路径别名、NFS导出别名、嵌套导出或不同配额视图不能据此认定为独立物理存储池，整体Gauge只描述已识别挂载容量，不是物理存储资产盘点。

Worker列表增加当前传输分片数，详情提供“Worker 传输分片数”趋势，使用完整聚合指标`dataflux_worker_transferring_shards`，不依赖有配额的分片明细。该指标需要升级Server后才有数据；未升级或观测失效时不补零。详情中的传输速度、分片数、CPU、内存、文件系统、资源容量和宿主机负载趋势均跟随顶部Region、Worker筛选，All或多选时按Worker分别展示，不自动缩小到某一个节点。CPU、内存、文件系统使用率在同一行各占三分之一；文件系统每条曲线仍表示对应Worker最满文件系统的使用率。下一行分别为“CPU 使用与容量”（核数）和“内存使用与容量”（字节），各自同时显示已使用和总量；容器总量按有效CPU容量/有限内存限制，并非宿主机总容量。

Worker详情保留磁盘繁忙率、吞吐、IOPS及网卡收发流量、包速率、丢包率、链路利用率趋势，移除磁盘和网卡的状态表、累计计数表。底层采集状态、链路速率、原始字节/包/错误/丢弃累计计数继续保留，可用于专项诊断；移除表格不代表这些指标无价值。趋势保留Worker、Region、设备ID标签，避免不同Worker的同名设备合并。每个Worker在时间范围终点固定选择最多20个设备绘制趋势。网卡链路利用率为收发字节速率之和×8/链路速率并截断到1，不是全双工链路单方向饱和度；依赖Agent从sysfs读到正值链路速率及连续有效计数。虚拟网卡或驱动不提供速率时显示N/A，不将未知链路当作0或猜测容量；有效收发流量仍可展示。移除独立的资源域状态、样本序列缺口诊断面板，保留底层指标及资源域有效性过滤，不将不可计算的资源值显示为正常数值。

所有Worker趋势图的图例同时显示Worker ID、IP和Region；设备图另保留设备名及读写/收发方向。CPU、内存、传输速度、分片数等无原生IP标签的查询通过同一Worker、Region的资源身份指标补充IP，并保留没有身份样本的原始曲线；磁盘、网卡趋势直接保留对应设备样本的IP。缺失或空IP统一显示“IP 未知”，不补造地址、不改变数值或扩大筛选范围。该IP来自Server对Agent连接的观测，容器环境可能是Pod IP，不保证为宿主机IP。

三个 Dashboard UID 与文件名相同，不含 `.json` 后缀。每页首个 Row 默认展开，其余 Row 默认折叠，点击后加载。顶部提供数据源筛选及另两页的导航链接，Server页面额外提供副本筛选，Worker页面额外提供Region和Worker多选筛选。导航保留数据源和时间范围，不传递副本选择，集群由目标页重新解析。标题只展示简洁名称，定义、范围、计算限制及交互说明放在 Panel 描述中，不添加编号或说明文本面板。每个 Panel 只采用一种呈现形式；Server堆内存、常驻内存与总量合并为一张趋势图，运行/期望/可用副本合为一张数值卡；Worker CPU使用/容量合为一张趋势图，内存使用/容量合为另一张趋势图。耗时分位数、字节/文件处理量分别展示。表格在同一对象身份下保留相关字段，设备趋势保留同一指标的读写或收发方向。

实际Panel数量以自动生成的 `inventory.json` 为准。清单按 Dashboard 和 Row 记录实际监控 Panel 和查询数量，不将 Row 计作监控图。设计编号仅作为相关设计条目的参考，不表示该条目全部能力已展示，也不再要求页面覆盖全部历史设计编号。

默认时间范围6h、关闭自动刷新、查询Min step为30s；需要更新数据时手动刷新，也可自行选择刷新间隔。使用旧链接时请移除URL中的`refresh=30s`等刷新参数，避免覆盖导入的默认设置。筛选变量仍会按配置在加载或时间范围变化时更新。Table开启列过滤与分页；Grafana原生分页行数随面板高度变化，不把前端分页当作PromQL范围限制。UID与Panel ID由生成器确定，更新应基于现有布局，避免随意重排导致链接漂移。

## 有效性与读图规则

- 当前Worker值：同一`cluster/environment/namespace/job/instance`匹配collector启用、`up=1`、成功时间大于0、成功年龄在0–30s。资源数值还要求Worker连接、资源样本fresh及对应域可计算。
- 当前业务值：上述条件之外必须有同实例`dataflux_business_observation_valid=1`。Worker资源不依赖business valid，不能因为业务归并故障把资源告警一起屏蔽。
- 快照新鲜度表达式直接内联，不依赖上一轮recording rule。30s是展示门槛，不是120s快照停止告警门槛。依赖展示要求完成年龄0–45s；告警设计的60s门槛与此不同。
- 未知/过期/未启用保留N/A；不使用`or vector(0)`，不把No data映射为绿色。业务采集器在备节点为0是预期行为，需结合主备角色判断；业务数据有效性为0表示当前业务观测快照不可用于判断。
- 单个Worker和任务速度只展示完整可观测值；Worker页面当前总传输速度仅汇总已知值，检查各Worker列表的传输速度是否存在N/A后再判断覆盖情况，不将部分小计当作完整总吞吐。全未知时小计N/A，真实空闲可为0。速度Gauge不做rate；处理字节/文件量也不是Counter。
- 耗时分位数/平均值默认只算success，按`$__rate_interval`滚动，不代表整个6h的总体分位数。无完成样本为N/A。总执行时长保持中性色，不等于停滞。
- 最近失败数量和明细固定24h，不随全局时间范围变成6h。失败历史不套当前业务valid过滤，可能保留最后成功快照；失效/过期导致消失不表示恢复。
- 结果Counter/Histogram用于历史趋势，先rate再聚合；切主短时双导出可能有毛刺。归并无效时结果可能尚未更新，零结果速率不能独立解释为没有业务完成。
- 明细配额上限20000是实现常量。遗漏值单位为系列而非任务。摘要直接使用完整汇总指标，不用执行/分片表行数反推全量数量。Worker资源不截断；业务明细遗漏按kind显示。

## 交互与范围限制

节点表点击`worker_id`提供两个入口：“打开 DataFlux Worker 详情”在新标签页进入`/#/workers/:id`，继续执行DataFlux原有登录和权限检查；“选择此 Worker”保留Region和时间范围，将顶部Worker筛选替换为点击的节点，同步更新总览、列表和详情。隐藏变量`worker_public_url`从节点指标的 `worker_url` 标签提取控制台地址，请正确配置 `server.public_url`，不接受URL覆盖；worker_id使用百分号编码。任务表点击`execution_id`查看本次执行，点击`task_id`在新标签页打开指标中提供的`task_url`。任务ID使用Auto单元格和单个Data Link，完整任务URL通过`${__data.fields.task_url:raw}`插值，不再对整个地址进行额外编码；`task_url`仅在显示层隐藏，不能在变换中删除。表格外连接保留无法计算的行。任务执行表以`execution_observable`补充身份锚点，避免迁移前未知开始时间、缺少elapsed的执行整行消失；未知耗时仍为N/A。

表格各查询先按唯一行身份去重，辅助查询仅保留关联键与数值，再使用`joinByField`的`outer`模式关联；Worker行键包含worker_id/region。不要改成`outerTabular`：Grafana 11.6该实现对三个以上输入逐对关联，会产生同一身份的多条不完整行。

顶部Region和Worker支持All、单选及多选，总览、列表、全部详情趋势按两者共同过滤，Worker候选项包含离线节点。Worker页面不再使用隐藏的`selected_worker_id`或默认首个节点；旧链接中的该参数不影响展示范围。切换数据源或Region后重新读取Worker候选项，多选时逐Worker展示，不合并CPU、内存百分比或同名设备。Worker列表保留IP、部署方式、在线、管理员调度开关、协议v2、资源压力、CPU/内存/文件系统使用率、传输分片数和传输速度；不单独展示样本状态、资源可用性、样本年龄、时间覆盖和速度可判断五项诊断列，底层指标与查询有效性门槛仍保留。在线绿色、离线灰色，可调度绿色、不可调度黄色；列表“可调度”仅表示管理员允许调度，不保证容量充足或已连接，顶部可调度数另要求在线。部署方式中容器蓝色、裸金属紫色、未知灰色。CPU、内存、文件系统列使用0–100%的进度条并保留百分比：低于80%绿色，达到80%黄色，达到90%红色；文件系统列表示最满文件系统，不是总使用率。缺失仍显示N/A，不绘制正常零值。IP和部署方式来自最近设备身份，没有设备样本的Worker仍保留列表行，但相关字段为未知或N/A，不从worker_id猜测。

列表“资源压力”紧邻CPU左侧，直接采用`dataflux_worker_resource_pressure_state`的原生Server综合压力结果：`normal`正常绿色、`high`偏高橙色、`critical`过高红色、`recovering`恢复中橙色、`unknown`未知灰色。Server综合考虑时间加权窗口、CPU使用与限流、内存、文件系统、磁盘/网络、绝对可用空间和恢复滞回，不按统一80%/90%在Dashboard重新分级。压力观测缺失时仍保留Worker行并显示未知；快照新鲜度过滤保留。CPU、内存、文件系统三列进度条仍分别按80%/90%展示颜色，与综合压力的判定口径不同。后端压力算法及调度行为不变。

`selected_execution_id`仍是隐藏文本变量，不枚举全部任务。选中身份使用Prometheus插件原生字符串转义，Data Link身份使用URL百分号编码；链接通过`__from/__to`保留毫秒时间范围。设备查询要求Region、Worker筛选和非空Worker身份，分片查询要求精确执行身份和非空约束。分片外连接使用execution/shard/attempt/worker复合键，不合并不同attempt；前三种身份由系统生成，不含`|`，worker位于末段。隐藏的task_url列通过字段override保留数据，不在变换中删除，以便任务链接仍可读取。

执行详情链接固定选中时的cluster，查询检查当前与选中集群一致；切换集群后旧执行详情显示N/A。Worker详情直接使用当前数据源派生cluster，不依赖selected_cluster文本变量。点击列表身份或调整顶部筛选后，展开Worker详情Row查看；Worker筛选为All时展示筛选Region内的所有Worker，执行未选中时不查询分片。

Worker资源趋势按顶部Region、Worker筛选逐节点展示，执行详情仍限定单次执行，未实现多任务比较模式。设备趋势在时间范围终点为每个Worker固定最多20个设备身份，不使用逐时刻topk冒充全范围限制。范围终点已不存在的设备可能需要调整时间范围后查看。

逐磁盘和逐网卡同时提供瞬时派生值及原始累计计数。设备可采集为身份锚点，其他字段缺失不补零；链路速度未知不隐藏有效收发流量。网卡利用率是收发合计除链路速率并截断到1，不是单方向全双工利用率。不要把多个Worker观察到的同宿主机设备直接相加作为物理节点总量。

### 任务库存与创建者

“任务传输速度”使用全宽、14格高度的大趋势图，右侧表格图例显示各任务曲线在所选时间范围内有效采样点的平均速度（Mean）和最大速度（Max），单位随速度轴自动换算。缺失点不补0；平均值不是总字节量除以完整执行时长，最大值不是未采样到的真实瞬时峰值。仅调整展示，不增加PromQL查询。

“传输总字节数”使用新增的 `dataflux_task_inventory_transferred_bytes`，展示现存任务最近一轮已落库字节量，包含已完成／失败等终态保留任务，不是历史累计流量或时间范围内增量。有分片读取任务级分片汇总，无分片读取任务结果，避免双重计算；洞察扫描字节不计入。重试、重跑、删除任务可使总量下降；分片汇总校准及60秒库存周期会导致延迟。按区域、类型、状态去重主备系列后求和，不累计采样点、不对Gauge做rate/increase。该卡片与任务总数一样不受顶部趋势任务筛选影响。必须升级Server并完成一次库存采集后再查看；旧版Server缺少指标时显示N/A，而非伪造0。

业务页依次展示“业务总览”“当前任务”和“任务传输趋势”三个Row。业务总览第一行展示任务总数、传输总字节数、任务失败率、任务平均执行时长，每张占6格；第二行展示同步、归档、预热、洞察任务数，每张占6格；第三行展示四类任务状态环形图。全宽任务表单独放在“当前任务”Row，默认折叠，展开后加载。失败率为所选时间范围内失败次数除以成功与失败执行次数，平均执行时长为成功与失败且起点已知执行的耗时sum/count；两者均不包含取消，检查业务快照有效性，无终态样本不补零。环形图按各自任务类型查询即时库存，图例展示中文状态、任务数及该类型内占比，不对历史样本求和。完成绿色、失败红色、运行蓝色、等待灰色、导入青色、取消中橙色、已取消深灰色、删除中黄色；全零表示无任务，不造扇区，无效或缺失不补零。不展示重复的任务状态统计表、区域容量表和创建者任务数。库存读取 `dataflux_tasks`，包含未来定时任务及终态保留记录，重跑不增加库存，物理删除才移除，不与累计执行次数混用。status 是数据库原始状态，不是 UI 派生阶段；统计不按登录用户权限过滤。库存查询仍保留有效性和新鲜度校验，`dataflux_tasks_by_owner`指标仍可独立查询。

“当前任务”按 `task_id` 外连接已到期排队任务和导入/运行中的当前执行，仅展示12列，依次为任务ID、任务名、任务类型、创建者、源区域、目标区域、状态、分片数、已传输文件数、已传输字节数、进度、传输速度。进度为0–100%进度条，未知值为N/A；状态为数据库原始状态，等待灰色、导入蓝色、运行绿色、取消中橙色、删除中黄色、失败红色。任务名与状态来自Server新增的身份标签，旧版Server没有这两个标签时显示N/A，需要升级Server后才显示真实值；不改Agent协议或数据库结构。名称可重复，不作为关联键。分片数包含本执行的所有逻辑分片，文件和字节数是当前执行处理量，不是重试累计流量。没有执行身份或起点未知的记录仍能展示，排队任务不伪造执行字段。任务ID保留DataFlux详情链接。该表不是任务库存全量枚举：未到期定时任务、取消/删除中的逐任务明细没有相应明细指标；历史任务、失败原因和分片明细进入DataFlux查看。queue/task明细配额可能截断列表，不能用表格行数代替顶部全量统计。

业务页不再展示执行与分片下钻、固定24小时失败记录、Remote配置同步结果、任务结果速率以及成功执行耗时P50/P95/P99/平均值趋势。仅移除展示，底层metrics及告警能力不变；Remote同步失败仍应通过Remote管理页或专项查询排查。

“任务传输趋势”仅保留全宽的“任务传输速度”图，逐任务展示各历史采样时刻处于 `transferring` / `verifying` 阶段的完整可观测速度，并非仅筛选此刻还在运行的任务；导入中、已结束或速度未知的执行不补零。顶部“任务类型”可多选同步、归档、预热、洞察，默认全部；“任务创建者”按姓名展示、按稳定owner身份匹配；“任务ID”为可搜索、多选的查询下拉框，默认全部，选中后按完整ID匹配。任务ID候选使用`query_result(max by(task_id) (count_over_time(dataflux_task_execution_observable{...}[$__range])))`，按数据源、集群、命名空间、抓取job、区域、任务类型及创建者限制，随时间范围、任务类型和创建者刷新，包含该时段曾采集到执行身份的任务，而非仅列出当前仍在运行的任务。不查询全库任务或无限历史标签；扩大时间范围会增加查询扫描量和候选数。未采集、超出指标保留期或被明细配额截断的任务不会出现在候选中；有身份样本不代表一定有有效速度曲线。三个筛选框只影响传输趋势，不影响业务总览的统计、环形图和任务表。它是任务明细趋势，受task明细配额限制，不据此计算全量速度总和；Worker速度及其完整性在Worker资源页查看。

库存每60秒独立采集，单轮预算5秒，所有库存查询检查 `collector="task_inventory"` 的启用及最近成功时间（年龄0至150秒）、`dataflux_task_inventory_valid=1` 和抓取up=1，不再依赖business快照。失败立即隐藏旧数值，未部署独立库存采集的Server显示N/A，不能用business快照时间兜底。库存故障不影响原有执行/停滞面板，业务归并落后也不影响直接读取任务库存；两组面板可能相差一个库存采集周期，不要求瞬时一致。Server采集状态、快照耗时及失败轮数面板按collector区分，已覆盖task_inventory。

排队、执行、分片及失败明细中的创建者使用 `owner_display_name`，不展示 `owner` 中的IAM编号；缺少姓名时显示未知，不推断身份。稳定owner仍保留在查询标签中，避免错误合并同名用户。标签从当前任务记录读取，未知创建者或已物理删除任务的失败明细为空。累计结果 Counter 不增加创建者维度。顶部不新增高基数创建者下拉框。

## 平台指标适配

当前KSM序列具有`cluster/namespace/service`，但不带`environment/job`，所以Kubernetes查询用当前cluster和`service=kube-state-metrics`隔离，不强加会过滤全部数据的environment/job。它们独立于DataFlux业务新鲜度；KSM数值逐序列检查原始样本时间0–45s，避免无KSM样本时把缺失误认为正常。Dashboard不单独展示KSM target的`up`状态；KSM异常时，依赖其数据的面板会因样本缺失或过期显示N/A。

Server 运行 Row 中的 Kubernetes 副本面板使用这些隐藏适配变量：

| 变量 | 默认值 | 用途 |
| --- | --- | --- |
| `ksm_service` | `kube-state-metrics` | 平台KSM来源 |
| `server_deployment` | `dataflux-server` | Server期望副本、可用副本与owner链；不写死副本数 |
| `server_container` | `dataflux-server` | 只计Server主容器，不把仍在运行的sidecar当作Server存活 |
| `agent_statefulset` | `dataflux-worker-.*` | 按Worker部署的StatefulSet正则 |
| `agent_daemonset` | `dataflux-agent` | 可选DaemonSet部署；没有该控制器时N/A |

Running数量通过Pod→ReplicaSet→Deployment所有者关联，先按Pod去重，不能把Agent容器算成Server；Agent部署区不在本版仪表盘中展示。

**Server 副本数中的“可用”：** 使用`kube_deployment_status_replicas_available`展示所选Deployment中持续Ready达到`minReadySeconds`的Pod数量。它不等于Running Pod数，也不等于业务Service就绪端点数；不再依赖Endpoint适配规则。查询覆盖整个Deployment，不受页面“副本”筛选影响，KSM的`pod`标签不能作为Server Pod筛选条件。

查询如下；按Deployment取最大值去重重复采集，不累加KSM副本。原始样本必须在0–45秒内，有效零值显示0，缺失或过期显示N/A，不用`or vector(0)`补零。

```promql
max by (cluster, namespace, deployment) (
  kube_deployment_status_replicas_available{cluster="${cluster}",namespace="${namespace}",service="${ksm_service}",deployment="${server_deployment}"}
  and (time() - timestamp(kube_deployment_status_replicas_available{cluster="${cluster}",namespace="${namespace}",service="${ksm_service}",deployment="${server_deployment}"}) >= 0)
  and (time() - timestamp(kube_deployment_status_replicas_available{cluster="${cluster}",namespace="${namespace}",service="${ksm_service}",deployment="${server_deployment}"}) <= 45)
)
```

若需单独监控业务Service就绪端点数，仍需平台提供完整的Endpoints或EndpointSlice身份、地址及Ready指标，不能用Deployment可用副本或metrics抓取目标数替代。

## 配置即代码

已有数据源时直接导入JSON即可。需要file provisioning时：

- 将`provisioning/dashboards/dataflux.yaml`挂载到`/etc/grafana/provisioning/dashboards/dataflux.yaml`。
- 将`dashboards/`中的四个JSON挂载到`/var/lib/grafana/dashboards/dataflux/`，Folder UID固定为`dataflux`，禁用UI持久修改并防止文件误移除导致Dashboard自动删除。
- 数据源示例在`provisioning/datasources/victoriametrics.yaml.example`。仅在需要创建数据源时复制为`.yaml`并挂载；不要与现有同名数据源冲突，不在仓库提交Token。选择已有平台鉴权/Secret方案，不关闭TLS校验。
- 本交付不修改远端Grafana、不部署告警。仪表盘确认数据与查询预算后，再单独实施Observability告警规则和通知。

## 修改与验证

已在线上调整过布局的 Dashboard，可先通过 Grafana 导出 JSON 或读取 `/api/dashboards/uid/<uid>` 保存备份，再仅修复数据源变量，不用仓库布局覆盖线上修改：

```bash
python3 deploy/monitoring/grafana/patch_datasource.py existing-dashboard.json datasource-fixed.json
```

脚本保留标题、UID、Panel、查询、布局与其他变量，只替换 `datasource/cluster` 定义及移除链接传递的旧 cluster 参数。输出为可导入 JSON；不会向远端写入。保存到线上需要 Grafana 编辑权限，并应保留原文件夹与同一 UID。

使用Python3标准库生成和检查，无需安装依赖：

```bash
python3 deploy/monitoring/grafana/generate.py
python3 deploy/monitoring/grafana/validate.py
```

`generate.py`是公共新鲜度、身份去重、单位、外连接和查询范围的单一来源；不要只修改生成后的JSON。`validate.py`检查四个Dashboard的可重现输出、首页三个入口及数据源／时间参数、子页面返回首页链接、默认关闭自动刷新、变量、UID/Panel ID、业务页三个Row及14个Panel布局、环形图即时查询及状态颜色、设计编号合法性、非空身份约束以及高基数变量限制。首页没有PromQL查询，不增加监控查询数量。

有网络权限时验证全部去重表达式，结果写入指定文件，不修改业务数据：

```bash
python3 deploy/monitoring/grafana/validate.py \
  --vm-url https://vm.example.com/select/0/prometheus \
  --output /tmp/dataflux-grafana-instant.json

python3 deploy/monitoring/grafana/validate.py \
  --vm-url https://vm.example.com/select/0/prometheus \
  --range --selected-worker-id '<worker_id>' --selected-execution-id '<execution_id>' \
  --output /tmp/dataflux-grafana-range.json
```

其他集群传`--cluster`与对应`--selected-cluster`，部署身份不同时调整`--namespace/--job`。可用`--at <Unix秒>`固定历史验证时点。该脚本将所有表达式分别送往instant或range接口检查，空结果只表示语法/执行成功，不证明该指标已真实上报。

`--grafana-url`仅供已授权的临时匿名Grafana实例做导入校验，不应用于生产。正式验收还需检查真实浏览器中的表格外连接、下钻/清空、设备数据和主备切换；按设计记录30轮刷新P95以及20000系列场景，不能把单次查询毫秒数当作完整页面性能验收。实测记录见`VALIDATION.md`。
