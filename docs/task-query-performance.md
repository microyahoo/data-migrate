# 任务列表和详情查询

## 分页与筛选

同步、归档和预热任务的原列表接口 `GET /api/tasks` 始终返回 `items`、`total`、`page`、`size`、`facets`。默认每页 10 条，最大 100 条；数据库按 `created_at DESC, id DESC` 排序，先过滤再分页。超出结果范围的页码返回空列表并保留符合筛选条件的总数；偏移计算在乘法前检查整数溢出，极大页码不会回退到第一页。

单次分页请求的总数和当前页在同一个 `REPEATABLE READ` 只读事务中查询，使用同一数据库快照。期间发生的任务新增、删除或分片状态变化不会造成该响应内 `total` 与 `items` 不一致；后续请求读取新的快照。当前页的分片计数也使用该快照，仍只聚合分页后的任务。

支持以下查询参数：

| 参数 | 含义 |
| --- | --- |
| `task_type` | `sync`、`landing`、`warmup`、`insight`，省略时查询可见的 tasks 表任务 |
| `status` | 可重复，多选取并集；`running`、`waiting`、`scanning` 按统计使用的阶段判定匹配，`scanning` 用于洞察任务；`failed` 包含取消任务；也支持 `pending`、`importing`、`completed`、`canceled`、`canceling`、`deleting` 原始状态 |
| `priority`、`owner` | 可重复，分别匹配优先级和任务所有者 |
| `mine` | 仅查询当前用户的任务，同时兼容 IAM owner key 和历史用户名 |
| `scope` | 可重复：`all` 或 `manifest`；文件列表、目录列表和清单导入都归入 `manifest` |
| `source_region`、`dest_region` | 可重复，根据任务引用的 Remote 当前 `dm_region` 匹配 |
| `q` | 名称或任务 ID 的不区分大小写子串搜索，`%`、`_` 按字面量处理 |
| `time_field`、`time_from`、`time_to` | `created` 按 `created_at` 筛选，`finished` 按 `updated_at` 筛选，后者不代表独立的完成时间字段；日期格式 `YYYY-MM-DD`，含首尾日期，使用 UTC |

普通用户仅可查询自己的同步任务和公开同步任务；管理员可以查询其他类型。公开可见性不授予写权限。分享 token 不参与任务列表授权；详情和路径分页接口支持分享访问，包括管理员分享的非同步任务。

`GET /api/tasks/stats` 返回 `{total,active,by_type}`，统计当前用户可见任务的总数、活跃数和各类型数量。列表响应的 `facets` 包含 `all/status/priority/owners/scope/source_region/dest_region`，来自整个可见任务分类，不受当前筛选和页码影响。facets 使用独立汇总查询，不保证与当前页使用同一数据库快照。内嵌页面使用 `GET /api/tasks/list/page` 查询分页，由 `GET /api/tasks/list/facets?task_type=sync` 独立读取整类任务的筛选统计。翻页和搜索复用该统计。统计接口 `/api/tasks/stats` 只按任务类型和活跃状态计数。

任务页顶部的「全部」和各状态计数反映所有符合当前筛选条件、**但忽略状态筛选**的任务，包含当前页以外的结果；顶部是状态导航，选状态只收窄下方列表。已取消任务计入「失败」，未展示的阶段（如 `canceling`、`deleting`）仍属于「全部」。只有存在状态之外的收窄筛选（搜索、owner、优先级、区域、时间等）时，页面向 `GET /api/tasks/list/page` 或 `GET /api/insight/tasks` 发送 `include_status_counts=true`；仅点击状态按钮时顶部继续使用整类任务的 facets/全局 summary（普通列表 facets 缓存 30 秒，洞察列表每次返回），只请求该状态的分页结果。响应中三个字段的口径如下：

| 字段 | 口径 | 页面用途 |
| --- | --- | --- |
| `total` | 应用全部筛选参数（含 `status`）的匹配数 | 表格行数、翻页和底部总数 |
| `status_counts` | 应用除 `status` 外的全部筛选后，按展示阶段分组的数量 | 顶部各状态按钮 |
| `status_total` | 与 `status_counts` 同一范围的总数；包含未展示阶段，不能由展示状态求和得到 | 顶部「全部」 |

`total`、`status_counts`、`status_total` 与当前页共享同一数据库只读快照。只请求了 `include_status_counts=true` 而未带 `status` 时，`status_total` 等于 `total`，`status_counts` 覆盖该结果集合。未传 `include_status_counts` 时响应不返回 `status_counts` 和 `status_total`，保持原样。没有任何收窄筛选（含仅选状态）时页面使用整类任务 facets/summary，顶部和列表分别刷新，短时间内可能来自不同快照。非状态筛选与状态筛选同时存在时，页面向列表接口请求状态统计，后端一次聚合扫描同时产出忽略状态的范围分布和含状态的过滤总数，不新增 HTTP 请求或数据库事务。

筛选条件按账号和任务类型保存在当前标签页，优先使用 IAM ownership_id。打开创建者、优先级、区域、范围或标记菜单时，保留其他条件（包括状态），去掉当前列的条件。创建者菜单同时去掉“我创建的”，因为选择创建者会退出该模式。例如选中源端区域和运行中后，创建者菜单显示该区域内各创建者正在运行的任务数。没有其他条件时复用全局统计。否则按需请求 `GET /api/tasks/list/facets`，忽略分页，权限范围与列表相同。洞察使用 `GET /api/insight/tasks?facets_only=true`，仅返回筛选统计。

阶段筛选和状态 facets 根据分片表的当前状态判断运行中任务是否等待调度，不依赖后台周期性校准的任务计数。分片活动口径与 SSE 一致：`assigned/dispatched/running/unknown` 属于活动分片，`succeeded` 计入完成，`failed/canceled/interrupted` 计入异常；运行中任务已有分片且所有分片均为 `pending`，并且清单任务已完成导入时，归入“等待中”。`pending` 和 `importing` 任务也归入“等待中”。`status=running` 排除归入 waiting 或 scanning 的任务，与 facets 的 running 计数采用相同口径。

分页先限制任务行数，再只读取当前页运行中或取消中任务的分片状态计数；详情和摘要列表使用相同计数口径。读取不会修改任务的持久化计数，也不会加载分片路径大列。迁移 33 的 `(task_id,status)` 索引支持状态存在性检查和轻量计数。

普通任务列表依赖 SSE 状态事件刷新，不使用固定轮询。连接建立或重连、任务更新、公开状态变化、任务删除以及活动状态边界事件触发列表刷新。普通列表将 SSE 引发的筛选统计刷新合并在 750 毫秒窗口内，公开状态变更时立即重新读取。如果对应查询已经在执行，前端会在该请求结束后合并补查一次，首次加载没有缓存时也适用，避免旧快照覆盖事件刷新。同一请求期间收到的多个事件不会反复取消或叠加请求；持续传输的速度、文件数等进度变化只更新本地进度，不触发列表查询。详情和分片缓存按任务失效、取消或清理。

日期参数未设置 `time_field` 时不参与筛选。标准日期转换为时间范围后在数据库中过滤；非标准日期字符串与任务日期的 `YYYY-MM-DD` 字符串按字典序比较。

洞察列表接口 `GET /api/insight/tasks` 默认返回 `items`、`total`、`page`、`size`、`facets`。PostgreSQL 合并容量任务和用户创建的清单任务，在数据库内筛选并按创建时间、ID 和类型稳定分页。内嵌页面每次从该接口读取同一快照的分页与全局统计。全局有未结束任务时每 30 秒刷新一次，包括当前页为空或只含终态任务的情况。容量任务尚未生成分片、或清单任务处于 listing 阶段时归入 scanning，不匹配 running；排队任务归入 waiting。极大页码同样返回空列表和准确总数，切片边界在计算前进行溢出保护。

## 详情读取

`GET /api/tasks/{id}` 直接读取任务摘要，不读取大 `filter_paths` 列。对于不超过 100 条、序列化后不超过 64 KiB 的小列表，仍返回内联路径，以兼容复制/编辑；其他列表只返回 `filter_paths_count`，由独立路径接口读取。

`GET /api/tasks/{id}/filter-paths?page=...&size=...` 在 PostgreSQL 内提取指定范围，仅把当前页路径传给 Server。`all=1` 用于复制完整列表，会读取所有路径，调用方应避免将其用于常规浏览。分页读取仍需要数据库解析路径 JSON。

运行中的任务速度使用活动分片 `avg_speed` 的数据库求和，状态范围为 `assigned`、`dispatched`、`running`、`unknown`。最新错误只读取一条包含错误的分片记录，按 `updated_at DESC, id DESC` 决定，返回前执行脱敏。分片分页接口也不读取 `paths`、`dirs` 大列。调度器使用完整的 Task/Shard 查询，不使用面向展示的摘要查询。

## 部署与边界

查询功能要求数据库 schema 版本至少为 33，由 Server 的 schema gate 检查。迁移 33 回填 `filter_paths_count` 并安装触发器，在插入或修改路径时维护计数，避免每次列表查询解析所有路径。回填会读取历史路径并更新 tasks 表，应安排合适的迁移窗口，在部署 Server 前完成迁移。

排序索引包括 `(created_at DESC,id DESC)` 全表索引，以及带 `task_type`、`owner` 前导列的索引。全表索引支持管理员不限定任务类型的分页查询；普通首页仍按 `task_type=sync` 查询。精确 COUNT 不会因添加排序索引变成常量时间。

分页/筛选切换保留同一任务类型、同一用户的上次结果，显示“更新中”，暂不提供旧行的写操作。用户或任务类型切换不复用其他视图的占位数据；新结果返回前不根据旧总数纠正页码。

`/metrics` 导出 `dataflux_task_query_duration_seconds` histogram，`endpoint` 包含 `/api/tasks`、`/api/tasks/stats`、`/api/tasks/list/page` 和 `/api/tasks/list/facets` 四种值，无用户、筛选或任务 ID 标签。时间覆盖实际进入查询 handler 的可见性读取、COUNT、分页、汇总和响应对象构造，不含鉴权网络往返、参数绑定失败及 JSON 序列化。每个 Server 维护自己的计数，成功和 handler 内失败请求都计入；进程重启归零。

分页与统计接口的请求频率：`sum by(endpoint)(rate(dataflux_task_query_duration_seconds_count[5m]))`；P95：`histogram_quantile(0.95,sum by(endpoint,le)(rate(dataflux_task_query_duration_seconds_bucket[5m])))`。这些指标用于观察任务量和在线用户数增长时的查询耗时与请求频率。列表返回精确总数，分页和统计均应用用户可见性约束。

分页使用 OFFSET，深分页和任意子串搜索会随着数据量增长而变慢；汇总也需要扫描可见任务的轻量字段。普通任务列表在数据库中筛选和分页，Server 无需读取全量 Task；详情统计无需在 Server 解码全量 Shard。这些查询并非恒定时间操作。SSE 后台仍有全量扫描，大清单路径仍以 JSON 存储，这些开销不由普通任务分页查询消除。
