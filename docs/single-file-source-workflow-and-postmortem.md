# 单文件源任务：端到端工作流与生产问题复盘

> 代码基准：`fix/single-file-source-scan`，基于 `1a4b6a8`（已合入死代码清理），当前提交：
> - `c1d1e83 fix(scan): confirm ambiguous single-file listings at scan time`
> - `2640f5b test(e2e): inject probe failures to cover single-file detection`
> - `82a5898 fix(scan): log ambiguity confirmation inputs and stat result`
>
> 本文行号以当前 HEAD（`82a5898`）为准，后续改动可能漂移。
>
> **本 PR 的边界**：只修"扫描侧如何正确识别单文件"。`source_path_type` 的持久化、
> 扫描快路径、以及字段本身的清理**不在本 PR**，留给后续单独 PR；本文会明确标注哪些是
> 现状/遗留，避免把两件事混在一起看。

---

## 0. 一页结论

1. 单文件源的识别发生在**扫描阶段**，两条路径：
   - Agent 的 `operations/fsinfo` 返回 `ErrorIsFile`（正常信号）；
   - 没有信号时，Server 对"单条目且条目名等于根名"的歧义 listing 做一次
     `operations/stat` 确认（新增）。
2. 分片规划只在 Server 侧。Agent 只负责列举、执行拷贝；Server 决定 file_list /
   dir_list / 单文件分片。
3. 生产事故的触发链：`fsinfo` 探测瞬时失败 → 回落到 `lsf` → `lsf` 对文件根打印文件名 →
   旧 Server 把 listing 当目录 → 规划出 dir_list 根散文件分片 → rclone 报
   `is a file not a directory`。
4. 本 PR 的修复是**确认 + fail-closed**：确认是文件就改写成 file_list；确认是目录就按目录
   规划；确认不了就让扫描失败，绝不再建坏分片。同时补了探测失败日志。
5. `source_path_type` 在代码里仍然存在（前端/dmctl/API 仍可能传），但本 PR **不持久化、扫描也不使用**
   它；它的持久化和清理是独立 PR。生产上不能依赖它。
6. 当前剩余风险见第 4 节，重点是：歧义确认在 stat 抖动时可能误伤合法目录；一次性任务的
   扫描失败需要手工重扫；`/api/fs/stat` 的 5s 预算只影响前端提示。

---

## 1. 端到端工作流（代码级）

### 1.1 前端：路径探测与创建请求

入口：

- 路径输入/选择：`web/src/components/shared/RemotePathPicker.tsx`
- 探测：`web/src/api/fs.ts:43 checkPath()`
- 创建表单：`web/src/pages/TaskCreatePage.tsx`
- 创建 API：`web/src/api/tasks.ts:107 createTask()`

流程：

1. 用户选定 `remote:path` 后，`RemotePathPicker` 变化时调用 `checkPath(fs, "", region)`
   （`RemotePathPicker.tsx:126` 附近的 `runPathCheck`）。
2. `checkPath` 发 `GET /api/fs/stat?fs=<完整路径>&remote=&region=<region>`（`fs.ts:43`）。
3. 结果映射：
   - `exists=true && is_dir=false` → `{type:'file'}`
   - `exists=true && is_dir=true` → `{type:'directory'}`
   - 探测 5xx/超时 → `inconclusive:true`，界面显示"⚠ 无法确认"，**不会**当成"不存在"
   - 探测 4xx（越挂载点/ACL）→ 显示后端原文
4. `TaskCreatePage.buildBody()`：
   - `filter_type = filterScope === 'all' ? 'all' : listKind`（`TaskCreatePage.tsx:468`）
   - 前端**仍会**在探测为文件时设置 `source_path_type='file'`（`TaskCreatePage.tsx:490`）——
     这是历史遗留字段，本 PR **不落库、扫描也不使用**，见 1.2。
5. `createTask(body)` → `POST /api/tasks/{sync|landing|warmup|insight}`。

注意：前端探测和扫描是**两次独立的后端调用**，可能落在不同 Worker/Region；本 PR 之后，
扫描不再依赖这份探测结果，而是自己在扫描时识别/确认。

### 1.2 Server：校验、落库

关键代码：

- 创建入口：`internal/api/openapi.go` 的 `humaCreateSyncTask`（以及 landing / warmup 版本）
- 统一构建：`openapi.go:841 buildAndCreateTask()`
- 模型字段：`internal/model/task.go:139-143 SourcePathType`（历史遗留）
- 持久化：本 PR **没有**给 `tasks` 表加列，也没有改 `internal/store/task.go`。

创建时发生的事：

1. 别名/路径归一化（`aliasFSIn` 等），校验远端、挂载点、筛选参数。
2. `task := &model.Task{ ... SourcePathType: req.SourcePathType ... }`（`openapi.go:1017`）。
3. 任务以 `pending` 落库（清单类任务为 `importing`）。**`source_path_type` 不落库**：
   这是本 PR 刻意保持的现状（也是事故中的历史缺陷，清理留给独立 PR）。
4. 创建响应返回的是内存里的 task，所以前端能看到 `source_path_type`；dispatcher 之后从
   数据库读回的任务里它是空字符串。
5. 因此，**扫描和调度都不能依赖这个字段**；本 PR 的扫描逻辑完全基于 Agent 的探测/确认。

### 1.2.1 `/api/fs/stat` 详细代码流

契约：

```http
GET /api/fs/stat?fs=<remote:path 或 remote:>&remote=<sub path>&region=<region>
200 {"exists": true, "is_dir": false}   # 文件
200 {"exists": true, "is_dir": true}    # 目录
200 {"exists": false}                   # 不存在；不返回 is_dir
5xx / 504                               # 探测失败/超时（前端渲染为"无法确认"）
```

实现：`internal/api/openapi.go:1517 humaFsStat`；输入 `fsStatInput`（`openapi.go:1486`）；
交互预算 `fsStatProbeBudget = 5s`（`openapi.go:1506`）。

#### 分步代码流

1. **参数与鉴权**
   - `fs` 不能为空；`userFromCtx` 取当前用户；
   - `region` 不能为空、必须是已知 region（`regionExists`）。

2. **别名归一化**：`s.aliasFSBrowse(fs, remote)`（`internal/api/aliased.go:69`）
   - `remote == ""`：整个 `fs` 走 `aliasFSIn`（display 形态 → actual 形态）；
   - `remote != ""`：只对 `remote` 做 `ApplyPathAlias`，并去掉尾斜杠（Ceph/S3 对带尾斜杠的
     前缀会返回空列表）。

3. **拆成 rclone 的 `(fs root, remote sub path)`**
   - `remote` 非空：`statFS = fs`、`statRemote = remote`；
   - `remote` 为空：在第一个冒号处拆开，`statFS = "name:"`、`statRemote = 路径`
     （`checkPath` 的 full-path 表单形态）。

4. **ACL / 挂载点校验**：`validateRemoteFS(user, joinStatFS(statFS, statRemote))`
   （`api.go:3801`、`joinStatFS` `api.go:6375`）
   - 必须对**完整目标路径**校验，否则 `fs="name:"` + `remote="/etc"` 可以绕过挂载点约束。

5. **选 Worker**：`schedulableClientForFS(statFS, region)`（`api.go:3448`）
   - `remoteRegionForFS`（`api.go:3636`）校验请求 region 与 remote 的 `dm_region` 一致；
   - `regionMandatoryForFS`（`api.go:3818`）：local 挂载必须同 region；S3 这类网络后端 region
     只是偏好，可跨 region 回退；
   - `pickSchedulableWorker`（`api.go:3524`）：`online` + 未禁用调度 + 有活跃连接 +
     具备所需本地挂载点；
   - `listFSForWorker`（`api.go:3486`）：同 region 的 local remote 用本地挂载路径；
     跨 region 的 SFTP-enabled remote 用 `remote:/abs/path` 走 remote 自带的 SFTP 后端；
   - 返回 `listWorkerSelection{Client(agentWorker), Worker, Region, FS, SFTPLocalized}`。

6. **5s 预算与端到端 deadline**
   - `ctx, cancel := context.WithTimeout(ctx, fsStatProbeBudget)`；
   - `agentserver.Execute`（`internal/agentserver/server.go:426`）把 ctx deadline 写进
     `command.Deadline`；
   - Agent 的 `commandScopedContext`（`internal/agent/executor.go:450`）用该 deadline；
   - `rcloneclient.Stat`（`internal/agent/rcloneclient/client.go:866`）用
     `callWithTimeout(ctx, 0, "operations/stat", ...)`：禁用 HTTP client 自带的 30s 超时，
     完全由 ctx 兜底。
   - 因此 5s 是**整条链路**（Server → 命令网关 → Agent → rclone）的总预算，不是单跳超时。

7. **第一阶段：探测子路径**
   - Server：`agentWorker.Stat`（`internal/api/agent_worker.go:131`）复用
     `StartListTopLevel` 信封，给 `remote` 加前缀 `statMarker = "dataflux-stat:"`
     （`executor.go:1449`）；
   - Agent：`StartListTopLevel` 处理器识别 marker（`executor.go:1319`）→
     `e.rclone.Stat(fs, remote)`；
   - rclone：RC `operations/stat {fs, remote}`。有原生 stat 的后端直接 stat；没有原生 stat 的
     文件系统后端，rclone 会退化为列举父目录——耗时取决于父目录大小，**这是 5s 预算存在的
     原因**；
   - 路径不存在时 `item == nil`，不视为错误。

8. **第二阶段：整路径再 stat（仅当 `item == nil` 且允许 fallback）**
   - `statDirFallbackAllowed(fs, remote)`（`api.go:6365`）：
     - `remote` 为空 → 不允许（root 本身没有可 fallback 的目标）；
     - S3 → 仅 bucket root（`remote` 不含 `/`）允许；
     - 其他后端 → 允许。
   - 与第一阶段共享同一个 5s ctx；调用
     `selection.Client.Stat(ctx, localProbePath(selection.FS, statRemote), "")`
     （`localProbePath` `api.go:6390`）：把完整目标路径当成独立 fs root 再 stat 一次；
     `localProbePath` 负责避免 alias 转换后的整路径把 root 重复拼一次。
   - 错误映射：
     - `isNotADirectoryErr` → `item = {IsDir:false}`（rclone 对文件根返回
       `is a file not a directory`）；
     - `isDirectoryNotFoundErr`（`api.go:6442`）→ `item = nil`；
     - 其他错误 → `fsStatProbeError`。

9. **响应与错误**
   - `item == nil` → `{"exists": false}`（**不带** `is_dir`，调用方不会把"不存在"误判为"不是目录"）；
   - `item != nil` → `{"exists": true, "is_dir": item.IsDir}`；
   - `fsStatProbeError`（`openapi.go:1510`）：
     - `context.DeadlineExceeded` → 504 `path probe timed out; confirm the path manually or retry`；
     - 其他 → 502 + 错误正文。

10. **前端消费**
    - 200 → 文件/目录标签；
    - 5xx/超时 → `inconclusive:true`（"⚠ 无法确认"），**绝不渲染成"路径不存在"**；
    - 4xx → 显示后端原文；创建接口会再次 `validateRemoteFS`，所以这类路径也不会创建成功。

11. **与扫描的关系（本 PR 后）**
    - 这是**创建时**的交互式探测，只服务前端展示/校验；
    - 前端仍会在探测为文件时发送 `source_path_type`，但本 PR **不落库、扫描不使用**；
    - 扫描在需要时自己调用 `operations/fsinfo`、`lsf`、`operations/stat` 重新判定（见 1.3/2）；
    - 5s 超时只影响"前端是否显示文件/目录标签"，不影响任务能否创建或扫描如何规划。

```mermaid
sequenceDiagram
    participant FE as 前端 checkPath
    participant API as Server humaFsStat
    participant GW as Agent 命令网关
    participant AG as Agent Executor
    participant RC as rclone RC

    FE->>API: GET /api/fs/stat?fs&remote&region
    API->>API: aliasFSBrowse → 拆 fs/remote
    API->>API: validateRemoteFS(完整路径)
    API->>API: schedulableClientForFS(region)
    API->>GW: Execute(StartListTopLevel + statMarker, 5s deadline)
    GW->>AG: command (persisted, deadline)
    AG->>RC: operations/stat(fs, remote)
    RC-->>AG: {item} / HTTP error
    alt item == nil && fallback allowed
        API->>GW: Stat(whole path as fs root)
        GW->>AG: command
        AG->>RC: operations/stat(fsRoot, "")
    end
    API-->>FE: {exists, is_dir?} / 504 / 502
```

### 1.3 扫描：dispatcher → doScan

关键代码：

- 轮询：`internal/api/api.go:5095 runPendingTaskDispatcher()`，3 秒一次
- 领取：`Store.ListPendingTasks()`（`internal/store/task.go:547`）→ 过滤延迟/清单任务 → 分布式锁
- 异步扫描：`api.go:5307 doScanAsyncAndUnlock()`，30 分钟预算
- 主入口：`api.go:3313 doScan()`

`doScan` 的顺序：

1. 清理上一轮 shard（`DeleteShardsByTask`）、复位计数器。
2. `StartTaskRun` → `status=running`，清空 `LastError`。
3. 按任务形态选择规划器（`api.go:3377-3391`）：

| 条件 | 规划器 |
|---|---|
| `TaskType == insight` | `doScanDirList` |
| `FilterType == dir_list` | `doScanDirList` |
| `FilterType == file_list && len(FilterPaths) > 0` | `doScanFileList` |
| 其它（默认，含 `filter_type=all`） | `doScanDirList` |

4. 规划失败时：`task.LastError = err.Error()`；`finalizeScanTask(failed)`；整任务失败，不留半成品分片（此时 shard 已被清空）。

### 1.4 分片规划

#### 1.4.1 `doScanSingleFile`（扫描确认后）

`api.go:4018 doScanSingleFile()` → `api.go:4070 planSingleFileSource()`：

- `SplitSingleFileSource(task.SourceFS)` 必须能拆出 parent/leaf，否则报
  `single-file source ... has no file component`；
- 写任务：`FilterType = file_list`，`FilterPaths = [SourceFS]`，`UpdateTask`；
- 转 `doScanFileList`。

进入 `doScanSingleFile` 有两个来源：

1. Agent 的 `fsinfo` 成功返回 `ErrorIsFile`（`isNotADirectoryErr`）；
2. Server 的歧义确认判定为文件（`confirmSingleFileListing`）。

#### 1.4.2 `doScanFileList`

`api.go:4150 doScanFileList()`：

- 按 `FilesPerShard`（默认 500,000）和 `inlineBatchBytes` 切 batch；
- 每个 batch 建一个 shard：`PathPrefix = files[offset-end]`、`Paths = batch`、
  `TotalFiles = len(batch)`；
- 单文件源就是 `files[0-0]` + `Paths=[完整源路径]`。

#### 1.4.3 `doScanDirList`

`api.go:3890 doScanDirList()`：

1. `srcFs = task.SourceFS`；`schedulableClientForFS(srcFs, "", task.PinnedWorkers...)` 选一个扫描 Worker。
2. `listTopLevelForScan`（`api.go:4103`）→ 对 sync 任务设置首条目超时（默认 60s），向 Agent 发
   `StartListTopLevel`；浏览类任务传 0。
3. 分支：
   - listing 返回 `isNotADirectoryErr`（Agent 的 fsinfo 成功识别为文件）→ 日志
     `source ... is a single file, copying as file_list` → `doScanSingleFile`。
   - 否则 `confirmSingleFileListing`（`api.go:4039`）：
     - 仅当"0 个目录、1 个文件、文件条目名 == 源路径的 leaf"才触发；
     - `selection.Client.Stat(ctx, parent, leaf)`（30s）；
     - 是文件 → true → `doScanSingleFile`；
     - 是目录 → false，继续按目录规划；
     - stat 返回空 → `source ...: directory not found`；
     - stat 报错/超时 → `confirm source ... type: ...`，**扫描失败**。
   - `listing.Truncated` → 超大根：sync 任务走递归清单分片（manifest），landing/insight
     退化为整根分片。
   - 正常 → 一级目录切 shard（`Dirs`），根散文件切 root-file shard
     （`PathPrefix=""`、`Paths=rootFiles`、`KnownFiles=true`）。

### 1.5 派发：Scheduler → Agent

关键代码：

- 入口：`internal/scheduler/scheduler.go:963 Dispatch()`
- 选 Worker：`eligibleWorkers` / `buildDispatchCandidates` / `selectDispatchCandidate`
  （`scheduler.go:452/551/818`）
- 单文件折叠：`scheduler.go:988-1010`
- `KnownFiles`：`scheduler.go:1047`
- 下发：`scheduler.go:1089 dispatchViaAgent()`

单文件分片的派发细节：

1. shard 只有一个 path 且没有 Dirs/ManifestPath 时，检查 `resolvedPath == srcFs`。
2. 相等 → 用 `SplitSingleFileSource` 拆成 `fs=parent` + `files=[leaf]`，`singleFile=true`。
3. 历史遗留：同一个 fold 分支里还有一段基于 `task.SourcePathType == "file"` 的目标端去文件名
   （`scheduler.go:1011`）。任务从 DB 读回后字段为空，实际不触发；本 PR 不依赖它，
   清理留给独立 PR。
4. `KnownFiles = singleFile || task.SourcePathType=="file" || shard.KnownFiles`。
   - `task.SourcePathType` 这一项同样是历史遗留；从 DB 读回后为空，实际由 `singleFile`
     生效。
5. 生成 `start_copy` 命令（或 `start_move` / `start_size`），`agentserver.Execute` 落
   `agent_commands` 并设 5 分钟 deadline（`internal/agentserver/server.go:426`）。

Agent 执行：

- 命令处理：`internal/agent/executor.go` 的 `StartCopy`；
- 若 `KnownFiles && files > 0` 且没有其它过滤条件，先 spill 成 `--files-from-raw` 文件
  （避免 2N IncludeRule）；
- `AsyncCopy`（`sync/copy`）→ 轮询进度 → 完成后上报 shard 事件/结果；
- 目录分片直接带 Dirs IncludeRule，文件分片带 Paths。

### 1.6 结果、重试、终态

- 分片失败：`scheduler.go:1590 failOrRetryShard()`；`defaultMaxRetries = 3`
  （`scheduler.go:41`），即最多执行 4 次；
- 重试是同一个 shard 的复用，进度计数会重置（不是累加）；
- 全部 shard 终态后任务 `completed` / `failed`；扫描阶段失败则没有 shard，任务直接
  `failed` + `LastError`。

### 1.7 时序图

```mermaid
sequenceDiagram
    participant FE as 前端
    participant API as Server API
    participant DB as PostgreSQL
    participant DSP as Dispatcher/Scanner
    participant AG as Agent
    participant RC as rclone RC

    FE->>API: GET /api/fs/stat (5s)
    API->>AG: StartListTopLevel(stat marker)
    AG->>RC: operations/stat
    RC-->>AG: {item} / error
    AG-->>API: Stat result
    API-->>FE: {exists, is_dir}
    FE->>API: POST /api/tasks/sync
    API->>DB: INSERT task (pending)
    DSP->>DB: ListPendingTasks()
    DSP->>DSP: doScan → 列举/确认 → 规划 shard
    DSP->>DB: INSERT shards
    DSP->>AG: start_copy (fs/files/dirs)
    AG->>RC: sync/copy (files-from / include rules)
    RC-->>AG: job progress
    AG-->>DSP: shard events / result
    DSP->>DB: 更新 shard/task 终态
```

---

## 2. 单文件源的识别路径（本 PR 之后）

| 路径 | 触发条件 | 代码 | 本 PR 是否使用 |
|---|---|---|---|
| A. 前端提示 | `/api/fs/stat` 成功且 `is_dir=false` → 请求带 `source_path_type=file` | `fs.ts:43`、`TaskCreatePage.tsx:490` | **否**：不落库、扫描不读；只是 UI 展示/校验 |
| B. 扫描探测 | `operations/fsinfo` 返回 `ErrorIsFile` | `agent/list_top_level.go:63` | 是 |
| C. 歧义确认 | listing 只有 1 个条目且条目名 == 根 leaf | `api.go:4039` | 是（新增） |

- B 依赖 Worker 对路径的 stat 成功；事故就是它瞬时失败。
- C 是 B 失效后的兜底，也是导入方/dmctl/API 创建任务的唯一防线。
- A 的历史问题（字段不落库、可能过期）本 PR 不修；扫描已经不再依赖它，所以不影响正确性。
  后续 PR 会决定是删除它，还是把它持久化并作为纯优化。
- dmctl/API 也仍然可以传 `source_path_type`（字段还在），但同样不落库、不参与扫描规划。

---

## 3. 生产问题复盘

### 3.1 现象与证据

任务：`task_1794971857162075321`（线上 API 读取）

| 字段 | 值 |
|---|---|
| 名称 | `import-dataflux-import-...`（导入方创建） |
| 类型 | sync，`filter_type=all` |
| 源 | `阿里云cpfs:/.../20261022_v1/one_model_v1.0.2_60w_default_169case_4885frame.pkl`（单个文件） |
| 目标 | `深圳万国:/.../20261022_v1`（目录） |
| `source_path_type` | 空（导入方未传；且本 PR 不落库） |
| 任务状态 | `failed` |
| `last_error` | `is a file not a directory` |
| shard | `path_prefix=""`，`known_files=true`，`retries=3` |
| 任务 run | 11:17:41 → 11:18:05（约 24.6s） |

关键点：`path_prefix=""` 表示扫描把它当成了 **dir_list 的"根散文件"分片**，`paths` 是相对
文件根的文件名（`one_model_....pkl`），而不是完整源路径。

### 3.2 时间线

| 时间（2026-11-18, +08） | 事件 |
|---|---|
| 11:17:37 | 导入方创建任务，`status=pending` |
| 11:17:41 | dispatcher 领取，`doScan` 开始 |
| 11:17:43 | 扫描建出 1 个 shard：`path_prefix=""`、`paths=[文件名]`、`known_files=true` |
| 11:18:05 | shard 连续失败（`retries=3`，共 4 次尝试），任务 `failed`，`last_error=is a file not a directory` |

同一天另一次日志（`task_1794974666880888263`）显示的是正常路径：
`list top-level ...` → `source "...history.sqlite" is a single file, copying as file_list`。
说明 fsinfo 信号一旦成功，旧代码也能正确改写；事故是信号丢失后的分支。

### 3.3 根因链

```text
single-file source
  ├─ 扫描 fsinfo：Worker 对该路径 stat 瞬时失败
  │    → 返回非 ErrorIsFile 错误（旧代码静默忽略）
  │    → 回落到 lsf
  ├─ lsf 对文件根不报错，打印文件自己的名字
  │    → listing: 0 dirs, 1 file，条目名恰好等于根 leaf
  ├─ 旧 Server 没有歧义确认
  │    → 按 dir_list 根散文件规划：path_prefix="", paths=["xxx.pkl"]
  ├─ 派发：srcFs 仍是文件路径；相对 path ≠ srcFs → 不折叠
  │    → rclone 以文件为 fs 根，报 "is a file not a directory"
  └─ 调度器自动重试 3 次（确定性失败）→ 任务 failed
```

两个直接缺陷 + 一个历史缺陷：

1. **探测脆弱**：单文件发现完全依赖 `fsinfo` 的 `ErrorIsFile`；瞬时 stat 失败就会让信号
   消失，而 `lsf` 恰好能成功，形成"探测失败但列举成功"的误导性组合。
2. **歧义未裁决**：Server 看到"0 目录 + 1 文件 + 名字等于根名"与"目录里恰好有一个同名文件"
   无法区分，直接把 listing 当目录规划。
3. **历史遗留（本 PR 不修）**：`source_path_type` 从未落库。UI 任务即使探测成功，dispatcher
   从 DB 读回后字段也是空；导入方任务则根本没有这个字段。它本来可以当优化，但当时的扫描
   又没有消费它，所以对事故没有帮助。清理/重做留给独立 PR。

### 3.3.1 旧代码如何一步步产出这个分片

用事故任务的具体值走一遍：

- 源：`阿里云cpfs:/.../20261022_v1/one_model_....pkl`（文件）
- 目标：`深圳万国:/.../20261022_v1`（目录）
- `filter_type=all` → `doScan` 走 default → `doScanDirList`

1. **自动列举**（`api.go:3890`）
   - `srcFs := task.SourceFS`（`api.go:3896`）就是完整文件路径；
   - `dirs = task.FilterPaths` 为空 → 走"自动列源端一级"分支；
   - `listTopLevelForScan`（`api.go:3908`）对 sync 任务发出带 60s 首条目超时的
     `StartListTopLevel`：`Fs = 完整文件路径`、`Remote = ""`。

2. **Agent 探测**（`agent/list_top_level.go:63`）
   - `target = 完整文件路径`；
   - `operations/fsinfo(target)`：
     - 正常：rclone 构造 fs 时发现路径是文件，返回 `ErrorIsFile`（HTTP 500
       `is a file not a directory`）；Agent 把它转成错误，Server 走 `isNotADirectoryErr`
       分支改写成 file_list。
     - 事故：Worker 对路径的 stat 瞬时失败，`fsinfo` 返回的是那个失败（不是
       `ErrorIsFile`）；旧代码忽略它，继续往下走。

3. **lsf 列举**（`agent/list_top_level.go:103`）
   - `rclone lsf <完整文件路径> --max-depth 1 -q`；
   - rclone 对文件目标不报错，打印文件自己的名字（无尾斜杠）：
     `one_model_v1.0.2_60w_default_169case_4885frame.pkl`；
   - 解析（`list_top_level.go` 的扫描循环）：无尾斜杠 → `Files`；
     `Directories=[]`、`Files=["one_model_....pkl"]`；
   - Agent 把这个 listing 当**成功结果**返回给 Server。

4. **Server 规划**（`api.go:3946`、`api.go:3978`）
   - `err == nil`，所以旧代码的改写分支
     `if _, _, ok := SplitSingleFileSource(srcFs); ok && isNotADirectoryErr(err)`
     （`689be0d:internal/api/api.go:3912`）**不会执行**——它要求 err 本身就是单文件信号；
   - 旧代码没有对 listing 形状的二次确认；
   - `dirs = listing.Directories = []`；
     `rootFiles = listing.Files = ["one_model_....pkl"]`（`api.go:3946`）；
   - 目录分片循环 0 次；
   - 根散文件分片循环（`api.go:3978`）把 `rootFiles` 直接 `batchPaths` 后建 shard：
     `PathPrefix=""`、`Paths=["one_model_....pkl"]`、`KnownFiles=true`
     （`api.go:3982-3988`）。

**为什么 `PathPrefix=""`**：

- `PathPrefix` 是相对源根的标签/作用域；目录分片用 `dirBatchPrefix`（如 `a/,b/`），
  file_list 分片用 `files[0-0]`，根散文件分片没有子目录前缀，所以是空串。

**为什么 `Paths` 是文件名而不是完整源路径**：

- `listing.Files` 是 `lsf` 的输出，按契约就是"相对被列举根的名字"；Server 原样存进
  `Shard.Paths`；
- 对于目录根（`srcFs` 是目录），这个相对名是对的；
- 这里 `srcFs` 是文件本身，"相对文件根"没有意义，坏就坏在这个前提。

5. **派发**（`scheduler.go:988`）
   - `directionFs` 先 `ResolveFs(task.SourceFS)` 得到 `/mnt/.../one_model_....pkl`；
   - fold 条件：`len(Paths)==1 && Dirs==0 && ManifestPath==""`，然后
     `resolvedPath = FsResolver("one_model_....pkl")`；
   - `ResolveFs` 对没有 `remote:` 前缀的相对名直接原样返回（`api.go:4720-4723`），
     所以 `resolvedPath = "one_model_....pkl"`；
   - 它不等于 `srcFs`（完整文件路径）→ **不 fold**，`files` 保持相对名；
   - `KnownFiles = singleFile(false) || task.SourcePathType=="file"(空) || shard.KnownFiles(true) = true`；
   - 任务参数：`srcFs=<文件路径>` + `files=["one_model_....pkl"]` + `KnownFiles=true`。

6. **Agent 执行**（`executor.go:848`）
   - `KnownFiles` → `spillKnownFiles` 把文件名写进临时 `--files-from-raw`；
   - `AsyncCopy(srcFs=<文件路径>, dstFs=<目录>, FilesFromRaw=...)`；
   - rclone 先构造源 fs 根：文件不是目录 → `is a file not a directory`；
     filter/files-from 根本没机会匹配；
   - 调度器按 `defaultMaxRetries=3` 重试，确定性失败 → 任务 failed。

**对比正确路径**：

- `doScanSingleFile` 把 `FilterPaths` 设为 `[完整 SourceFS]`，`doScanFileList` 建
  `files[0-0]` + `Paths=[完整 SourceFS]`；
- 派发时 `FsResolver(完整 SourceFS)` 等于 `srcFs` → fold 成 `fs=parent` +
  `files=[leaf]`，rclone 的源根变成父目录，能正常列举/拷贝。

一句话：旧代码把 `lsf` 的"文件名"误当成了"目录根下的相对路径"，而调度器只会在
"相对路径解析后恰好等于源 fs"时才折叠单文件；两者叠加就产生了这个坏分片。

### 3.3.2 修复后的流程（同一场景）

同样的源、同样的瞬时 stat 失败，现在会这样走：

1. **Server 发起列举**（不变）
   - `doScanDirList` 仍然以完整文件路径作为列举根，发 `StartListTopLevel`
     （`api.go:3908`）。

2. **Agent 探测失败后记日志**（新增）
   - `operations/fsinfo` 返回非 `ErrorIsFile` 错误；
   - `agent/list_top_level.go:85` 记录：
     `top-level probe of ... failed (...); falling back to the listing`；
   - `lsf` 仍然打印文件自己的名字，listing 仍是 `0 dirs + 1 file`。

3. **Server 歧义确认**（新增，`api.go:3919`）
   - listing 成功后调用 `confirmSingleFileListing`（`api.go:4039`）；
   - 触发条件：`Directories == 0`、`Files == 1`、`Files[0] == leaf`；
   - 单条目名字不等于根 leaf（或无法拆分）时，打印
     `skip single-file confirmation source=... listing_fs=... split_ok=... dirs=... files=... leaf=...`
     后按目录继续；
   - 确认前打印 `confirm ambiguous listing source=... worker=... listing_fs=... dirs=... files=... parent=... leaf=...`；
     stat 后打印 `confirm source ... stat item=... err=...`，便于事后定位；
   - 用 `operations/stat`（30s，`api.go:4029/4053`）确认：
     - `!item.IsDir` → 文件 → 日志 `listing confirmed source ... is a single file`
       → `doScanSingleFile`；
     - `item.IsDir` → 目录 → 继续正常目录规划（目录根下"根散文件"分片是合法的）；
     - `item == nil` → `source ...: directory not found` → 扫描失败；
     - stat 报错/超时 → `confirm source ... type: ...` → 扫描失败。
   - 扫描失败时任务直接 `failed`、**0 个 shard**，不会留下坏分片。

4. **单文件规划**
   - `doScanSingleFile`（`api.go:4018`）→ `planSingleFileSource`（`api.go:4070`）：
     `FilterType=file_list`、`FilterPaths=[完整 SourceFS]`、`UpdateTask`；
   - `doScanFileList`（`api.go:4150`）建一个分片：
     `PathPrefix="files[0-0]"`、`Paths=[完整 SourceFS]`、`TotalFiles=1`。

5. **派发折叠**（不变）
   - `srcFs = ResolveFs(SourceFS)` = 完整文件绝对路径；
   - `shard.Paths[0]` 也是完整 SourceFS，`FsResolver` 后等于 `srcFs` → 进入
     `scheduler.go:988-1015` 的 fold：
     `srcFs=父目录`、`files=[文件名]`、`singleFile=true`、`KnownFiles=true`。

6. **Agent 执行**
   - rclone 的源根是**父目录**，`--files-from-raw` 里是文件名；
   - rclone 列举父目录、命中该文件、正常拷贝。

### 旧 vs 新（同一故障点）

| 步骤 | 旧代码 | 新代码 |
|---|---|---|
| fsinfo 非 `ErrorIsFile` 失败 | 静默忽略 | 记日志后回落 lsf |
| listing 成功但形状是"单条目同名" | 无检查，直接当目录 | `confirmSingleFileListing` 用 stat 裁决 |
| 确认是文件 | — | 改写为 file_list |
| 确认是目录 | — | 正常目录规划 |
| 确认不了 | — | 扫描失败，0 分片 |
| 分片 | `PathPrefix=""`、`Paths=[文件名]` | `PathPrefix="files[0-0]"`、`Paths=[完整源路径]` |
| 派发 | 相对名 ≠ srcFs，不折叠 | 完整路径 == srcFs，折叠成 parent + files-from |
| rclone | 把文件当源根 → `is a file not a directory` | 父目录为源根，正常拷贝 |

补充：本 PR **没有**启用前端 `source_path_type` 的扫描快路径；即使前端传了该字段，
扫描仍然走上面的列举 + 信号/确认流程。这样正确性只依赖扫描侧，不依赖创建时的探测结果。

### 3.4 为什么之前没发现

- 旧 e2e `TestDirListSingleFileSource` 在本地文件系统上运行，`fsinfo` 稳定成功，走的是
  安全的 `ErrorIsFile` 分支；
- 没有故障注入，无法构造"fsinfo 失败、lsf 成功"的窗口；
- 事故任务是**导入方创建**的，天生没有 `source_path_type`，本来就只能依赖扫描侧识别——
  而扫描侧当时没有确认逻辑。

### 3.5 本 PR 的修复

1. **Server 侧歧义确认（唯一决策点）**
   - `confirmSingleFileListing`（`api.go:4039`）：
     - 只在"0 目录 + 1 文件 + 条目名 == leaf"时触发；
     - `operations/stat` 确认文件/目录；
     - 空结果/错误/超时 → 扫描失败，不规划分片；
     - 确认是文件 → `doScanSingleFile` 改写成 file_list。
   - Agent 不参与歧义裁决，只返回 listing 与 fsinfo 信号；两处实现同一条规则的问题被消除。
2. **可观测性**
   - 非 `ErrorIsFile` 的 fsinfo 失败会记日志：
     `top-level probe ... failed ...; falling back to the listing`；
   - 不进入确认的"单条目但名字不等于根名"分支也会打印
     `skip single-file confirmation ...`；
   - 歧义确认前后打印输入和 stat 结果：
     `confirm ambiguous listing source=... worker=... listing_fs=... dirs=... files=... parent=... leaf=...`
     与 `confirm source ... stat item=... err=...`。
3. **单测**
   - `TestDoScanDirListSingleFileSignalRewritesToFileList`：fsinfo 信号 → file_list。
   - `TestDoScanDirListConfirmsAmbiguousSingleEntry`：文件/同名目录/不存在/stat 错误/
     不同名（含 stat 调用次数）。
4. **不做的事（明确留给独立 PR）**
   - 不给 `tasks` 加 `source_path_type` 列、不改 store；
   - 不加 `SourcePathType == "file"` 的扫描快路径；
   - 不删除/不改造历史字段；
   - 不依赖前端探测结果做规划。

### 3.6 验证

红（旧代码，`--ref 689be0d`）：

```text
task should complete (status=failed last_error="is a file not a directory")
shard plan: path_prefix="" (empty) paths=["inject-fsinfo-src.jsonl"]
==> REPRODUCED
```

绿（当前代码）：

```text
--- PASS: TestSingleFileFsInfoFailureFallsBackToConfirm
--- PASS: TestSingleFileConfirmFailureFailsScan
--- PASS: TestDirListSingleFileSource
```

分片形态断言：`files[0-0]`、`paths=[完整源路径]`，而不是 `path_prefix=""` 的根散文件分片。

### 3.7 上线步骤与生产验证

1. **无 schema 变更**：本 PR 没有迁移；Server/Agent 按正常流程升级。
2. **先升级 Server**（Agent 可不动；Server 先升级是既定策略，也是确认逻辑所在）。
3. 重扫事故任务 `task_1794971857162075321`：预期 completed，shard 的 `path_prefix` 从 `""`
   变为 `files[0-0]`。
4. 观察：
   - 旧的失败特征 `technical_message="is a file not a directory"` + `stage=rclone_job` +
     `path_prefix=""` 应归零；
   - 新增关注 `confirm source ... type:`（确认失败）和
     `listing confirmed source ...`（Server 确认成功）的日志频率。
5. 回滚：没有 schema 依赖，回滚 Server 即可。

---

## 4. 剩余风险与评审要点

| # | 风险 | 当前行为 | 建议 |
|---|---|---|---|
| 1 | 歧义确认误伤 | "目录里恰好有一个同名文件"每次扫描会触发一次 stat；stat 抖动时扫描直接失败（旧代码能正常规划） | 确认失败做一次短重试（1 次，1–2s），仍失败才 fail-closed |
| 2 | 一次性任务无自动重扫 | 扫描失败后需要手工 `POST /api/tasks/{id}/scan`；cron 任务下一周期自愈 | 可对确认类瞬时错误做一次延迟重试 |
| 3 | `/api/fs/stat` 5s 预算 | 慢后端（如大目录 fallback 列举）会超时 → 前端 inconclusive | 只影响展示；扫描不依赖它。可考虑把预算做成可配置 |
| 4 | 升级顺序 | 确认逻辑在 Server；新 Agent + 旧 Server 时，旧 Server 仍只有 fsinfo 信号 | 必须 Server 先升级；在发布流程中明确 |
| 5 | 对象存储的单文件语义 | `ErrorIsFile` 是文件系统语义；S3 等对象存储的"单文件源"没有同等信号，确认依赖 `operations/stat` | 如果业务有 S3 单文件源，需要单独验证 `SplitSingleFileSource` + `operations/stat` |
| 6 | 调度器重试不区分确定性错误 | 事故中的坏分片被自动重试 3 次（共 4 次） | 可把这类"过滤/规划错误"标记为不可重试 |
| 7 | 历史字段残留 | `source_path_type` 仍在前端/模型/dmctl/调度器中；扫描不使用、DB 不落库；调度器的两处使用实际为空 | 独立 PR 决定：删除，或持久化并作为纯优化；在此之前不要依赖它 |
| 8 | 确认失败的文案 | `confirm source ... type: ...` 能区分超时/不存在 | 可进一步区分 deadline 与后端错误，便于告警分级 |

### 评审时建议重点核对

- `confirmSingleFileListing` 的触发条件是否可能漏掉合法单文件形态（例如 `--links` 后的
  `.rclonelink` 名称、带尾随斜杠的 fs）；
- `planSingleFileSource` 的 `SplitSingleFileSource` 对不同 remote 形态
  （`remote:file`、`remote:/abs/file`、S3 bucket/key）的行为；
- 调度器单文件折叠条件 `resolvedPath == srcFs` 是否覆盖所有 file_list 规划形态；
- 确认失败时任务是否正确进入 failed 且 0 shard（不残留上一轮计数）；
- 事故任务的 rescan 结果是否真的变成 `files[0-0]`。

---

## 5. 代码索引（按流程顺序）

| 阶段 | 位置 |
|---|---|
| 前端探测 | `web/src/api/fs.ts:43`；`web/src/components/shared/RemotePathPicker.tsx:126` |
| 前端创建 | `web/src/pages/TaskCreatePage.tsx:468,490,521`；`web/src/api/tasks.ts:107` |
| `/api/fs/stat` | `internal/api/openapi.go:1506,1510,1517`；`internal/api/api.go:3448,3486,3524,3636,3801,3818,6365,6375,6390,6442`；`internal/api/agent_worker.go:131`；`internal/agent/executor.go:450,1319,1449`；`internal/agent/rcloneclient/client.go:866` |
| 创建/落库 | `internal/api/openapi.go:841,1017`；`internal/model/task.go:139-143`（历史字段） |
| Dispatcher | `internal/api/api.go:5095,5307` |
| doScan | `internal/api/api.go:3313,3376-3394` |
| 单文件规划 | `internal/api/api.go:4018,4070,4150` |
| dir_list 扫描/确认 | `internal/api/api.go:3890,4039,4103` |
| 扫描 Worker 选择 | `internal/api/api.go:3448` |
| Agent 侧 listing | `internal/api/agent_worker.go:96,100,131`；`internal/agent/list_top_level.go:63,103` |
| Agent 命令执行 | `internal/agentserver/server.go:426`；`internal/agent/executor.go:1311,861` |
| 派发/单文件折叠 | `internal/scheduler/scheduler.go:963,988-1011,1047,1089` |
| 重试 | `internal/scheduler/scheduler.go:41,1590` |
| 故障注入 shim | `test/e2e/faultinject/rclone_flaky/main.go` |
| e2e 用例 | `test/e2e/single_file_fault_injection_test.go` |
| 复现脚本 | `test/e2e/single_file_misplan_repro.sh` |

---

## 6. 附录：常用命令

```bash
# 单元测试
go test ./internal/api ./internal/agent ./internal/agent/rcloneclient \
        ./internal/scheduler ./internal/store ./migrations ./internal/dmctl

# 单文件相关 e2e（注入 + fsinfo 信号）
RUN_E2E=true go test ./test/e2e -run TestE2ESuite \
  -testify.m 'TestSingleFileFsInfoFailureFallsBackToConfirm|TestSingleFileConfirmFailureFailsScan|TestDirListSingleFileSource'

# 旧代码复现（红）
test/e2e/single_file_misplan_repro.sh --ref 689be0d

# 生产重扫（示例；需要认证）
curl -X POST -H "Authorization: Bearer <token>" \
  https://dataflux.example.com/api/tasks/task_1794971857162075321/scan
```