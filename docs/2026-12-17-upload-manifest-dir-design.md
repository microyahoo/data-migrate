# 上传清单（file_list / dir_list）经 manifest_dir 切分设计

日期：2026-12-17　分支：`feat/manifest-dir-uploads`

## 1. 背景与目标

### 1.1 现状与痛点

以下数据为 2026-12-16/17 在 prod 只读统计的结果（`postgres:16-alpine` 容器连 PDB，
`pg_column_size` 统计 TOAST 压缩后的存储大小，不解压）。上传接口同时支持
`file_list` 和 `dir_list`（`list_type` 缺省是 `dir_list`，`api.go` 上传接口注释），
两种都在本期范围内，口径分别是
`tasks.manifest_mode AND filter_type=<类型> AND manifest_source='' AND
manifest_file_name<>''`。

**file_list（2026-12-16）**

- 共 48,917 个任务、65,171 个分片，`sum(pg_column_size(shards.paths))` = 473MB。
- 最大清单 `omd_roam_clips_filelist_round*` 3,712,755 行，切成 277 个分片（约 13.4k
  行/片）；另有 1,675,835 行 / 188 片、1,622,103 行 / 175 片。
- 这些分片对应的 `start_copy`/`start_move` 命令 73,882 条，
  `sum(pg_column_size(agent_commands.payload))` = 1,022MB，占全部 transfer payload
  （445,450 条 / 1,489MB）的 69%；`omd_roam_clips` 一组 9,941 条命令 / 607MB，平均
  每条约 14KB（均为压缩后）。
- 2026-11-25 同一天把同一份 371 万行清单上传了 11 次（10 次 failed、1 次 completed），
  同一分片被反复尝试，每条命令都内联一份路径。

**dir_list（2026-12-17）**

- 共 122 个任务、7,181 个分片，`sum(pg_column_size(shards.dirs))` = 148MB。
- 最大清单 2,827,314 行，切成 2,828 个分片。
- 对应的 `start_copy`/`start_move` 命令 7,783 条，
  `sum(pg_column_size(agent_commands.payload))` = 57MB（压缩后）。

**共同**

- 内联批量的上限是 `defaultMaxAgentInlineBatchBytes = 1 << 20`（`internal/api/api.go`），
  每个分片最多携带 1MiB 路径/目录，分片数由此被卡住。

内联内容带来三个问题：

- PG 和命令通道被路径撑大；每重试一次，分片路径再写一遍。
- 分片数被 1MiB 内联上限卡住，百万行级的清单拆成两三百片（dir_list 更大）。
- 命令 payload 随路径线性增长，与"命令只带元数据"的设计目标相悖。

同时目标架构要求：**`worker_dir` 改为 Worker 本地盘，不再依赖共享存储；清单统一放
`manifest_dir`（按 region 部署的共享存储）**。当前所有清单（远端清单切分、list-first、
容量测量）都写在 `worker_dir/sync-tasks/<task>/manifests/<version>/`
（`internal/agent/work_paths.go` `syncManifestWorkDir`），调度器假定同 region 共享
`worker_dir`（`internal/scheduler/scheduler.go` 的 `TODO(manifest-visibility)`）。

### 1.2 目标

- 上传的 `file_list` 不再写 `shards.paths`、`dir_list` 不再写 `shards.dirs`，都不进入
  任何命令 payload。
- 上传清单落到 `manifest_dir`，与远端清单共用同一套切分、分片、下发、跨 region 中转；
  两种类型都走 Agent 切分（Agent 已支持 dir_list 清单：切分用 `filterManifestLine`
  的 dirList 分支，复制用 `readManifestAsDirs`，`executor.go:1277`）。
- 最终状态：`worker_dir` 只放 attempt 私有数据（日志、spill、staging 副本），可以
  本地化。本期做不到——list-first/扫描清单和 diff/insight 产物仍在 `worker_dir`
  （§1.3、§4 第 3 步）。
- 复制路径不新增对象存储依赖；ManifestStore 只服务"下载清单"，可选。
- **本期所有 `splitManifest` 切分（上传清单 file_list/dir_list + 远端清单）都走
  清单根**。远端清单切出来的 part 本来就要被同 region 其他 Worker 读，迁过去是
  一致的；不做一个"上传走清单根、远端走 worker_dir"的分叉。

### 1.3 非目标

- `worker_dir` 本地化本身是部署动作，不在代码范围；list-first、扫描清单和
  diff/insight 产物已在本分支迁到清单根（§11.1/§11.2），验证后即可把 `worker_dir`
  换成本地盘。
- 存量 `shards.paths`/`dirs` 的回收仍是独立的数据迁移工作（§11.3）。

## 2. 方案

### 2.1 数据流

1. 客户端 POST 上传清单，Server 落到本地临时文件，立即返回 202（与现状一致）。
2. 异步导入选一台**源 region 的 Split Worker**，把本次上传登记到 Server 内存中的
   upload source（task、upload_id、打开的文件描述符、长度）。清单根取该 Worker
   所在 region 的 `manifest_dir` 配置（§2.3）；未配置时用 `worker_dir`。

   这里**新写一个上传导入函数**，只把 `handleManifestSplitOnWorker` 里的 Worker 选择
   抽出来复用，不调用它本身：它会设置 `ManifestSource=sourceFS`、
   `ManifestFileName=""`（`api.go:3150-3153`），而上传身份靠
   `ManifestSource=="" && ManifestFileName!=""` 识别（下载入口
   `manifest_download.go:544`、`failRejectedUpload`、孤儿清扫 `api.go:5922`、以及
   §1.1 的统计口径）；它对裸路径（`workerID==""` 且 `sourceFS` 不含 `:`）还会把任务
   pin 到 Split Worker（`api.go:3088-3089`）；它的选择逻辑也全按"清单所在 FS"判断，
   上传清单没有 FS。新函数明确设置：`ManifestSource` 保持 `""`、`ManifestFileName`
   保持上传文件名、`ManifestProducerWorkerID = 选中的 Split Worker`、`PinnedWorkers`
   不动。`ManifestProducerWorkerID` 必须写：调度器按它取 producer，找不到时
   `ManifestStagingPath` 为空、`manifestLocalAllowed=false`（`scheduler.go:1270-1283`）；
  同 region 恰好能靠共享目录读到文件，跨 region 则直接报 "no cross-region staging
   path"，不会走 SFTP 中转。现有上传路径不设置这个字段。
3. Server **直接构造**扩展后的 `SplitManifest`（不走 `buildManifestSplitRequest`，
   理由见 §2.4）：`fs=""`、`source_fs` 与规划字段留空、`upload_id` 与
   `upload_size`、`entries_per_shard`（§2.4）；`list_type` 取任务的实际类型
   （`file_list` 或 `dir_list`）；`manifest_dir` 填该 region 的 `manifest_dir`
   （为空表示用 `worker_dir`）。
   **不设置 `manifest_path`/`local_manifest_path`**：落盘路径由 Agent 自己算。
4. Agent 先确定本次的版本目录（`<清单根>/sync-tasks/<task>/manifests/<version>`，
   清单根取命令里的 `manifest_dir`，为空则 `worker_dir`，§2.3）。`manifest_dir` 非空时
   只校验根已存在且是目录、不创建根；调用新 RPC 把上传字节拉取后直接写入该目录下的
   切分输入文件并 fsync，校验字节数等于 `upload_size`；随后从该文件执行现有切分。
   这里不经过 `materializeManifestFile`（没有远端源要搬运/链接），`splitManifest`
   开头的 `manifest_path` 非空前置校验要相应放宽：`upload_id` 非空时允许
   `manifest_path` 为空，由 Agent 自己算出输入路径。
5. 切分把 part 写入同一版本目录，通过现有的 `ManifestShardWritten` 事件和
   `reconcileManifestShards` 写分片行；分片只存 part 的绝对路径。
6. 导入结束后 Server 注销 upload source（同时结束仍在进行的拉取流，见 §3），并由
   导入 goroutine 的 `cleanupManifestTemp` 按现有逻辑处理本地临时文件（归档开启时
   交给归档流程，否则直接删除；不承诺保留）。归档（可选的 ManifestStore 上传）与
   导入并行，不参与复制路径。

分片下发**不需要改调度器**：现有逻辑已经覆盖三种情况——同 region 允许本地读并顺带
算出 staging 备选；本地读不到时 Agent 用 staging；跨 region 不允许本地读，必须
staging（`scheduler.go:1270-1300`、`manifest_staging.go:19-36`）。manifest_dir 只是
改变了本地能读到的路径来源，结果与现状等价。

### 2.2 传输：Split Worker 从 Server 拉取

Agent 只作为客户端连接 Server（`AgentControlService` 由 Server 实现），Server→Agent
的控制流有消息大小上限，不适合推送大文件。因此在 `AgentControlService` 上加一条
**服务端流式 RPC**：

```proto
// Agent 作为客户端调用；只服务本次任务的上传。
rpc FetchManifest(FetchManifestRequest) returns (stream FetchManifestResponse);

message FetchManifestRequest {
  string worker_id = 1;
  string agent_epoch = 2;
  string task_id = 3;
  string upload_id = 4;
}
message FetchManifestResponse { bytes data = 1; }
```

- 拉取源是导入 goroutine 打开并持有的 `*os.File` 加长度，**不是路径**。归档完成时
  `removeManifestTemp` 会 unlink 临时文件路径（`manifest_download.go`），已打开的 fd
  仍可读；`FetchManifest` 从 fd 读取（`io.NewSectionReader`/`ReadAt`），绝不按路径
  reopen——`planUploadedManifest` 已经因为同一竞态改成用打开的 fd（`smart_shard.go`
  注释）。
- 只服务本进程：upload source 在内存里。Server 以 active/standby 部署，靠 `/readyz`
  只把 leader 放进 Service endpoints，HTTP 和 gRPC 都落到 leader。为防止请求误入
  standby，`FetchManifest` 入口先做与 `ResultStream` 相同的检查：`s.epoch.Load()==0`
  返回 Unavailable，流中途 epoch 变化也返回 Unavailable（`agentserver/server.go`）；
  然后校验 `worker_id + agent_epoch` 匹配当前会话、upload 属于该 task、该 Worker 正是
  本次 dispatch 的 Split Worker。
- 分块 1MiB，受 Agent 客户端的 `MaxCallRecvMsgSize` 约束；Agent 校验总字节数，失败即
  删除半成品并让切分失败。
- 不做断点续传：失败由重新上传兜底（见 §3）。

`SplitManifest` 新增 `upload_id`、`upload_size` 两个字段；上传模式下
`manifest_path`、`local_manifest_path` 留空，落盘路径由 Agent 自己算（§2.1）。
`SplitManifest.manifest_dir` 在本期启用：填 Split Worker 所在 region 的
`manifest_dir`，Agent 按 §2.3 的落盘规则使用。proto 中声明但未实现的
`SplitManifestStream`（仅 `UnimplementedAgentControlServiceServer` 提供 stub）在
本次 proto 修改中删除，避免留下第二套未使用的切分协议。

### 2.3 manifest_dir 只有一个来源：Server 的 region 配置

`manifest_dir` 是按 region 的配置，存在 Server，由界面/接口维护。Agent 不再读取或
保存这个值；Server 在每次 `SplitManifest` 里通过 `manifest_dir` 下发。

- **存储**：新增表 `region_configs(region_code PRIMARY KEY, manifest_dir TEXT NOT NULL
  DEFAULT '', updated_at TIMESTAMPTZ)`，迁移版本 000072。内置 region
  （`idc`/`volcengine`/`aliyun`/`tencent`）不在 `custom_regions` 里，所以
  用独立表，内置 region 也能配置。Store 增加 `GetRegionManifestDir(code)`、
  `SetRegionManifestDir(code, dir)`、`ListRegionManifestDirs()`，Memory 同步实现。
  **读取错误必须返回给调用方**（不能把数据库故障当成"未配置"，否则会悄悄回退
  `worker_dir`）；选 Worker、生成切分命令、清理对账遇到读错误都直接失败/跳过本轮。
- **API/界面**：`GET /api/regions` 每项带 `manifest_dir`；`PUT /api/regions/{id}`
  接受 `manifest_dir`（允许空；非空必须是绝对路径，否则 400）。自定义 region 同时
  可改 `name`；内置 region 只允许改该字段。区域管理页（`RegionsPage.tsx`）展示和
  编辑这个值；页面提示要求填**挂载点下的子目录**（如
  `/mnt/nas/dataflux-manifests`），不能填挂载点本身，也不能和 `worker_dir` 同路径
  ——未挂载时它们只是本地空目录，"根存在"检查防不住。Worker 页面不再展示
  `manifest_dir`。
- **下发**：所有 `splitManifest`（上传 + 远端清单切分）都用 **Split Worker 所在
  region** 的 `manifest_dir` 填 `SplitManifest.manifest_dir`；该值为空时 Agent 用
  `worker_dir`。list-first、扫描清单和 diff/insight 命令在 `executeDiffCommand`
  统一填同一个根（`BuildListManifest`/`BuildDiffInventory`/`BuildDiffManifest` 的
  `manifest_dir`），调用点不必各自查询。**region 配了目录时，这三类命令的目标
  Worker 也必须带 `manifest_dir_v1`，否则命令直接失败**——老 Agent 会忽略该字段
  写回 `worker_dir`，不能静默接受。读取侧（调度器）不改动（§2.1 末段）。
- **选择 Split Worker**：上传导入需要 `manifest_upload_fetch_v1`（严格判断），region
  取 `Scheduler.TransferPlanRegions(task)`（`scheduler.go:1628`）；返回空表示所有
  plan 匹配任意 Worker（如 S3→S3），此时不限 region。region 配了 `manifest_dir`
  时，Split Worker 还必须带 `manifest_dir_v1`（能识别 `manifest_dir`），否则不选它
  ——老 Agent 会忽略 `manifest_dir` 悄悄写到 `worker_dir`。上传的能力位检查在读取
  上传 body 之前完成（§4）。
- **Agent 落盘规则（关键）**：`manifest_dir` 非空时，**清单根必须已经存在且是目录，
  Agent 不做 MkdirAll**；只对根下面的 `sync-tasks/<task>/manifests/<version>` 建目录。
  某台机器没挂载时，切分立刻失败并报明确错误，不会在本地盘上悄悄建出同名目录、
  把 part 写到别人读不到的地方（因此 `manifest_dir` 必须填挂载点下的子目录，见上）。
  `manifest_dir` 为空时沿用 `worker_dir`（`worker_dir` 由 Agent 启动时校验）。
- **跨版本兼容**：老 Agent 不认识 `manifest_dir`，所以 region 配了 `manifest_dir` 时
  按上面的能力位门控；没配置时不需要该能力位，行为与现状一致。
- **改根后的旧目录**：已有分片存的是绝对路径，照常可读；但对账只扫当前根，改根前
  写在旧根下的目录不会再被自动清理，需要人工清理一次（文档 §5）。
- **Agent 内部调用点**：只有 `splitManifest` 使用命令里的清单根；其余保持不变：
  - 保持 `worker_dir`（本地）：`stagedManifestWorkDirs`（`manifest_staging.go:49`，
    attempt 私有 staging 副本）、`writeSmartShardSelection`（`smart_shard.go:299`）、
    `measure_source_size`（`measure_source_size.go:74`）、`insightTaskWorkDir`
    （`diff_manifest.go:420`）。
  - list-first 与扫描清单（`list_manifest.go:49`、`:336`，经 `BuildListManifest`）
    本期沿用 `worker_dir`，随后续阶段迁移。

### 2.4 容量规划

沿用 Server 侧 `planUploadedManifest`（`internal/api/smart_shard.go`）：导入时对上传
打开的 fd 采样，得到 `entries_per_shard` 并随 `SplitManifest` 下发。

上传导入**不调用** `buildManifestSplitRequest` / `planRemoteManifest` /
`applySplitPlan`。该路径在下发 `SplitManifest` 之前就会失败或重复：

- D 路径：`planRemoteManifest` 用清单路径对 Split Worker 发 `measureSourceSize`
  （`smart_shard.go:763`）。此时 Agent 还没调用 `FetchManifest`，
  `uploaded-manifest.txt` 不存在，测量必然失败。
- C 路径：`applySplitPlan` 把 `source_fs`、`target_bytes_per_shard`、`max_shards`
  填进请求（`smart_shard.go:839-900`），Agent 端 `splitManifest` 见到
  `source_fs` 非空且有这两个参数就执行 `planManifestSplit`
  （`manifest_split.go:73-78`），对源数据再规划一遍，与 Server 侧的
  `planUploadedManifest` 重复。

上传导入因此直接构造 `SplitManifest`，`source_fs` 与规划字段全部留空，只带 Server 侧
对上传 fd 采样算出的 `entries_per_shard`；Agent 侧 smart plan 不触发。

`entries_per_shard` 的取值优先级是：**规划结果 > 任务显式值 > 类型默认**：
- file_list：任务值 `Task.FilesPerShard`（`files_per_shard`）；默认
  `defaultUploadedFilesPerShard = 100_000`（§6），不落到 Agent 的 500,000。
- dir_list：任务值 `Task.DirsPerShard`（`dirs_per_shard`）；默认
  `defaultDirsPerShardManifest = 1000`（`api.go:2229`、`:3494-3497`）。dir_list 每条是
  一个目录前缀，一片就是一批目录树，不能用 file_list 的条数；282 万行按 1000 仍是
  2,828 片，与现状一致。

### 2.5 分片计数与行校验

**进度分母**：file_list 里结尾带 `/` 的行是目录项，rclone 本来就忽略；现有上传路径
只是把它们从 `TotalFiles` 扣掉并记一条 `dirEntryIgnored` 日志（`api.go:3545-3551`、
`:3620-3623`）。这条直接放进共用的 `rclonemodel.FilterManifestLine`（file_list 遇到
以 `/` 结尾的行返回不保留），于是 Server 的规划与上传切分（`filterUploadLine`）和
Agent 的规划与切分（`filterManifestLine`）同时生效，`entries_per_shard`、`Lines` 与
`TotalFiles` 一致，不会分叉。切分按原始行统计被丢弃的目录行数写一条日志（与现有
`dirEntryIgnored` 同类）；不改 proto，`ManifestSplitResult` 不加字段。dir_list 的目录
行不能丢，进度语义保持现状（`Lines` 是目录数，`TotalFiles` 仍按采样）。

**行长度上限**：Server 侧有两个原有的数——`maxManifestLineBytes = 64 KiB`
（`api.go:259`，防二进制文件当清单）和 `maxInlineFilterPathBytesPerLine = 4 KiB`
（`validateTransferPath`，针对要进 JSONB/命令的路径）；Agent 的
`newLargeScanner` 是 16 MiB（`diff_manifest.go:21`）。路径不再进 payload 后 4 KiB 的
理由不存在。`splitManifest` 的规划（`scanManifestSample`）和切分共用同一个读入器
（`manifest_split.go:107-109` 要求两者上限一致），所以给这两处另配一个**共用的、
带 64 KiB 单行上限的 reader**（常量移到 `rclonemodel`），超长行使规划/切分失败并报
行号；**不改 `newLargeScanner` 的 16 MiB 上限**（diff、list、export_attrs 等约 20 个
调用方仍用它）。这个上限也会作用到远端清单（Agent 侧从 16 MiB 收紧到 64 KiB），属于
有意收紧，正常路径行远小于该值。

### 2.6 归档（下载清单）

ManifestStore 配置存在时继续后台归档，只服务"下载清单"。上传接口不再要求归档存储；
没有 ManifestStore 时上传照常，只少下载入口。

## 3. 失败与恢复

| 场景 | 处理 |
|---|---|
| Split Worker 拉取/切分中途失败 | 导入失败，任务记录明确的 last_error；导入 goroutine 的 `cleanupManifestTemp` 在退出时按现有逻辑处理临时文件（未起归档时直接删除），不保留。恢复方式：重新上传（新的 manifest version） |
| Server 主备切换 | 临时文件在 Server 本地盘、upload source 在内存，切换后丢失。`sweepOrphanedManifestImports` 把已 promote（出过分片）的 `ManifestSource==""` 孤儿任务标 failed 并提示重新上传；尚未 promote 的任务保持 importing，等待重新上传 |
| 客户端重传 | 生成新的 manifest version，沿用现有版本化分片重建；旧 version 目录不再被任务引用后，由 §5 的定期对账删除 |
| 任务取消/删除 | 导入 ctx 取消**不会**自动中断 `FetchManifest`（它是 Agent 发起的另一条服务端流，导入 ctx 只影响 Server 等待 `SplitManifest` 的结果）。注销 upload source 时必须由 Server 主动结束仍在进行的拉取流（upload source 持有可取消的 stream ctx），同时用 `cancelManifestOperationWorkers`（`diff_manifest.go:969`）停掉 Agent 上的切分；Agent 删除半成品，分片沿用现有取消语义 |
| 跨 region 分片 | 与远端清单一致：SFTP 中转；producer region 没有覆盖 manifest_dir 的映射时明确报错 |

## 4. 升级（生产当前没有配置 manifest_dir）

代码与配置分开推进，配置未就绪时行为与现在一致。

1. **发代码**（先 Agent，后 Server）
   - Agent 支持 `FetchManifest`，上报 `manifest_upload_fetch_v1` 与
     `manifest_dir_v1`（能识别并校验 `SplitManifest.manifest_dir`）。
   - `manifest_dir` 未配置：清单根仍是 `worker_dir`，清单仍在原来的共享目录，一切照旧
     ——远端清单和上传清单都是如此（§2.3）。**注意**：未配置的 region 下，新的上传
     清单会写进 `worker_dir`（每个版本是 `selection.txt` 副本 + part，两份空间），而
     本期对账只扫配置过的 `manifest_dir`，不会清理 `worker_dir` 下的清单；升级后应
     尽快按 region 配置 `manifest_dir`，旧目录按需人工清理。
   - Server 把上传清单（file_list + dir_list）的导入改为"拉取 + `SplitManifest`"，
     **删除的只是上传导入的内联切分**（`streamManifestToShards`）。以下必须保留：
     调度器按 `shard.Paths`/`shard.Dirs` 下发、`spillKnownFiles`、以及 `doScanFileList`
     处理 `filter_paths` 内联粘贴的逻辑。存量 4.9 万个上传任务的分片仍要能重跑，
     PG 里已有的路径也不会因为这次改动回收。
     **能力位检查放在读取上传 body 之前**：`handleUploadPathsFile` 现在先
     `readPathsFileForm`（`api.go:2369`）把整份文件落盘再做后续判断。region 和
     能力位都不依赖上传内容，所以先按
     `Scheduler.TransferPlanRegions(task)`（`scheduler.go:1628`）确定 region，再选出
     带 `manifest_upload_fetch_v1` 的 Split Worker；没有就返回 4xx/5xx，用户不用传完
     10GB 才收到错误。`TransferPlanRegions` 为空（S3→S3）时不限 region，按现有选择
     顺序取第一台满足能力的在线 Worker（§2.3）。异步导入复用选中的 Worker；它在导入
     前掉线时写 `last_error`，由用户重传。
     **不退回内联**。上传是手动操作，失败的窗口取决于 Agent 滚动升级耗时。
   - **跨 region 的功能收紧**：现在上传用内联路径，复制 Worker 在任意 region 都不需要
     SFTP；换成 manifest_dir 后，复制 Worker 与 Split Worker 不在同一 region 时，
     producer region 必须有覆盖 `manifest_dir` 的 SFTP 映射
     （`ResolveManifestStagingPath`），否则分片报错。这是相对现状的功能收紧，
     上线前必须确认。**S3→S3 类任务**（`TransferPlanRegions` 为空）的复制 Worker
     可以在任意 region：要么给所有可能当选 Split Worker 的 region 配好覆盖
     `manifest_dir` 的 SFTP 映射（硬性要求），要么接受分片因读不到清单而失败。
     调度器对清单分片优先选 producer 所在 region 的 Worker 可以减少跨 region，但
     不能替代映射。
2. **按 region 配置 manifest_dir**：
   - 给该 region 的 Worker 挂载共享存储（同名路径），在**挂载点下**准备一个独立子
     目录（如 `/mnt/nas/dataflux-manifests`），按 worker_dir 同样的 dataflux-work
     GID + setgid 规则准备权限。**不能填挂载点本身，也不能和 `worker_dir` 同一个
     路径**：NAS 未挂载时挂载点（以及 `worker_dir`）只是本地空目录，Agent 的"根
     存在且是目录"检查拦不住，part 会写到本地盘。旧 `worker_dir` 下的历史清单留在
     原处继续可读，之后人工清一次（对账只扫新根）；
   - 在区域管理页（或 `PUT /api/regions/{id}`）填 `manifest_dir`。不需要改 Agent
     配置或重启 Agent，下一次切分即按新值下发；正在执行的任务按分片里的绝对路径
     继续读旧目录，不受影响；
   - 该 region 的 Agent 必须已升级到带 `manifest_dir_v1` 的版本，否则配了目录后
     找不到可用的 Split Worker，导入报明确错误；
   - 启用前先把 manifest_dir 纳入该 region 的 SFTP 映射。
   写 `worker_dir` 的旧清单继续可读（worker_dir 此时仍共享），跨 region 继续走 SFTP。
   **改根注意**：改 `manifest_dir` 之后，旧根下未清理的目录不会再被对账扫描，需要
   人工清理一次（§5）。
3. **worker_dir 本地化**：把 worker_dir 换成本地盘。只改部署，不改代码；分片存的是
   绝对路径。list-first、扫描清单和 diff/insight 产物已通过命令里的 `manifest_dir`
   写入清单根（§11.1/§11.2），不再依赖共享 worker_dir。前置：
   - 所有 region 已配置 `manifest_dir`，且 Worker 已升级到带 `manifest_dir_v1`
     的版本；老 Agent 会忽略 `manifest_dir` 继续写 worker_dir；
   - 存量在 `worker_dir` 下的清单/差异产物仍按绝对路径可读，本地化前确认没有在途
     任务引用，或先人工迁移/清理。

回滚（前提：`worker_dir` 仍保持共享，即尚未做第 3 步）：回滚到旧版本后新任务写回
`worker_dir`；已被新版本写进 `manifest_dir` 的清单对旧/新 Agent 来说都是一串绝对
路径，不需要认识 `manifest_dir` 配置，同 region 可读即可。旧版本 Server 的上传会回到
内联切分，新旧两侧的分片互不冲突。

**回滚与持久化命令**：`agent_commands.payload` 是 protojson（`UseProtoNames`）存储，
旧 Server 读取时 `DiscardUnknown: false`。回滚到不认识 `manifest_dir` 等新字段的
旧版本时，**带非空 `manifest_dir` 的在途/待重试命令（split、list-first、扫描、diff）
会解码失败，该命令报错，需要重新导入或重试**。只要回滚前没有配置过 `manifest_dir`
（字段为空时 protojson 不写这个 key），就不受影响；已配置后回滚请先确认没有在途的
清单/diff 命令。

### 4.1 未配置 manifest_dir 时与 Phase 1（Server 内联切分）的差别

清单根回退到 `worker_dir`，对外语义基本保留，但链路和依赖变了：

| 维度 | Phase 1 | 未配置 manifest_dir |
|---|---|---|
| 切分执行者 | Server | 源 region 的 Agent 拉取后切分 |
| 分片内容 | `shards.paths`/`dirs` 内联 | 只存 part 路径，`paths`/`dirs` 为空 |
| 命令 payload | 内联路径 | 只带 `manifest_path` |
| Agent 依赖 | 上传不需要 Agent | 需要带 `manifest_upload_fetch_v1` 的源 region Agent，否则 503 |
| 跨 region 上传 | 不需要 SFTP | producer region 的 SFTP 映射需覆盖 `worker_dir` |
| file_list 目录行 | 收进分片、计入 `ManifestLines` | 切分时丢弃，`ManifestLines` 等于文件数 |
| 默认每片条数 | 1MiB 内联批量 | file_list 10 万行，dir_list 1000 目录 |
| 进度分母 | `Paths` 扣掉目录行 | `Lines` 即文件数 |
| Worker 磁盘 | 上传清单不落盘 | 每版本 `selection.txt` 完整副本 + parts，且未配置 region 无 GC |
| 能力位 | 无 | 上传要求 `manifest_upload_fetch_v1`（不要求 `manifest_dir_v1`） |

不变的部分：同 region 共享 `worker_dir` 的读取规则、调度器 manifest handoff、跨 region
SFTP 中转、`ManifestProducerWorkerID` 的用途、dir_list 递归语义。

运维差别：必须先升级 Agent 再升级 Server；未配置 manifest_dir 的 region 清单会持续
占用 `worker_dir`（发布后尽快配置，旧目录人工清理）；跨 region 上传前确认 producer
region 的 SFTP 映射覆盖 `worker_dir`。

## 5. 清理

已核实当前没有任何清单目录清理逻辑。manifest_dir 是共享存储，按
`sync-tasks/<task>/manifests/<version>/` 分目录。**删除判据只能是"没有任何任务仍引用
这个版本"**，不能用 mtime + 无活动任务：

- 用户上传的清单是可复用清单（`taskManifestIsReusable` 对 `ManifestSource != "scan"`
  返回 true，`manifest_imports.go:30`）。已完成/已失败的任务重跑只重置分片
  （`doScan` 对可复用清单直接拒绝重扫，`api.go:3696` 附近），单分片重试
  （`handleRetryShard`）也保留原分片；复制时仍按分片里记录的 part 路径读文件。
  几周后重跑读到的是旧 version 目录，按 mtime 清扫会把它们删掉，重跑报
  "manifest not visible"。
- 目录名包含 task ID 和 version，判据可以直接查：`tasks.manifest_version == version`
  且任务存在 → 保留；任务已删除或其 `manifest_version` 已前进 → 可以删。

本期实现：**定期按引用对账**，不建队列表、不做入队/退避/复查那一套。

- 每个配置了 `manifest_dir` 的 region，定时（每天一次）选一台该 region 的在线
  Worker，把 region 配置的根目录随扫描命令下发，列出
  `<root>/sync-tasks/*/manifests/*` 下的 `{task_id, version, path}`。Agent 分批返回
  （条目数约等于任务数 × 版本数，按批上报，避免单个结果过大）。分页只看
  `next_after`，某一页没有版本目录但还有下一页时继续扫描。GC 只处理形如
  `manifest_<数字>` 的版本目录，`manifests/` 下的 `size-probe` 等临时目录不会被删；
  删除版本目录后若 `manifests/` 已空则一并删除，任务目录本身保留，避免与并发的重新
  上传抢删刚建好的任务目录。
- **GC 不处理的范围**：未配置 `manifest_dir` 的 region（`worker_dir` 下的清单）；改根
  前的旧根目录；仍被任务引用的当前版本；`manifests/` 下非 `manifest_<数字>` 的目录
  （如 `size-probe`）；attempt 私有的 staging 副本；Server 本地的上传临时文件（由
  `cleanupManifestTemp` / 启动时的 `ReportOrphanManifestTemps` 负责）。
- **不能把数据库错误当成"任务不存在"**：`GetTaskContext` 把任何错误都折叠成
  `false`（`store/task.go:52-55`），DB 超时/连接池打满时会把所有任务当作不存在，
  删掉仍被引用、可重跑的清单——不可逆的数据丢失。对账改用能区分错误的批量查询：
  Store 新增 `LookupTaskVersions(ctx, ids)`，PG 一条
  `SELECT id, manifest_version FROM tasks WHERE id = ANY($1)` 返回 map，Memory 同步
  实现（不要逐条查询，否则对账本身变成新的全表扫描压力）。
- 每轮：`manifest_version == version` → 保留；查询明确返回没有该任务，或其版本不等于
  `version` → 下发删除命令。**查询返回任何错误时中止本轮，一个目录都不删**，下一轮
  重试。
- 覆盖三种情况：删除任务、重新上传留下的旧版本、切分中途崩溃的半成品。执行者可以是
  该 region 任意在线 Worker（目录共享）；删除失败下一轮对账会重新发现，天然可重试，
  Server 重启也不丢。
- **扫描/删除命令都带根目录，Agent 侧限定范围**：只接受删除
  `<命令给的 root>/sync-tasks/<task_id>/manifests/<version>`。root 必须是绝对路径，
  两段 ID 都用 `validateWorkPathID` 校验；Agent 不再和"本机配置"比对，路径约束就是
  命令里的根 + 固定的相对结构。改根后旧根下的目录不会被扫到，需要人工清理一次。
- **扫描/删除是新命令，带能力位 `manifest_dir_gc_v1`**：老 Agent 不支持，对账时跳过
  未上报该能力的 Worker，不选它们。
- 对正在进行的切分安全：任务的 version 在下发切分**之前**就已推进并持久化（上传导入
  开始时 `DeleteShardsByTask`、远端切分先 `DeleteShardsByTask`/`DeleteShardsIfManifestVersion`
  并 `UpdateTask` 再派发），正在写入的目录一定处于"被引用"状态。
- 不设 mtime 判据。按 mtime 只能做辅助，不能作为删除依据。

## 6. 性能与容量

- 总传输字节数不变：内联方案把路径放进每条下发命令，新方案是上传一次到 Server、
  拉取一次到 Split Worker、每个 part 被读一次；不再有命令 payload 和重试写放大。
- 分片数是取舍，不只是收益。file_list 用 `defaultUploadedFilesPerShard = 100_000`
  （371 万行 ≈ 38 片，单片重跑约 10 万文件）；若落到 Agent 默认的 500,000 行/片，
  371 万行只有 8 片，最多同时用 8 个 shard 槽位，单片失败要重跑约 46 万文件。
  dir_list 沿用 `defaultDirsPerShardManifest = 1000`（`api.go:2229`），与现状一致；
  任务显式值按类型区分：file_list 用 `files_per_shard`，dir_list 用 `dirs_per_shard`。
- 上传链路变长：原来只依赖 Server；现在依赖"Agent 新版本（`FetchManifest`）+ NAS
  挂载 + 跨 region 时的 SFTP 映射"。这是换掉 PG/命令内联路径的代价。
- 拉取与心跳共用同一条 gRPC 连接：同一个 `ClientConn` 的 HTTP/2 连接级流控窗口是共享的，
  上传上限 10GB（`maxManifestUploadBytes = 10 << 30`），Server limits 为 500m CPU
  （`deploy/k8s/03-dataflux.yaml`）。`FetchManifest` 按固定速率（如 64MiB/s）分块发送
  并让出，避免重演 v0.5.2 控制流超时掉线；压测仍确认干扰心跳时再为拉取单独建连接。
- PG 变更：迁移 000072 只增加 `region_configs` 表（region_code、manifest_dir）。新版
  Server 查询该表，`LatestVersion` 与 `RequiredVersion` 都提到 72，未迁移的库会在
  启动时被拦住，不会运行到一半才报错；旧版 Server 的 `RequiredVersion` 是 67，回滚
  可以正常启动（多余的表无害）。清理不需要队列表（§5 按引用对账）。
- NAS 容量 = 各清单版本大小之和；保留最近一个活动版本 + 清理后即可控。

## 7. 上线前确认

- **区域配置入口**：区域管理页/`PUT /api/regions/{id}` 能配置内置和自定义 region 的
  `manifest_dir`；非空必须是绝对路径。
- **挂载与权限**：每个 region 的 Worker 都挂载同一路径；`manifest_dir` 填挂载点下的
  子目录（不能填挂载点本身，也不能与 `worker_dir` 同路径）。目录属于
  dataflux-work 的数值 GID、带 setgid 位，
  Agent 运行用户和独立 rcd 进程的用户/组都能写入和遍历
  （`IndependentRCD` 下目录模式 0770，`work_paths.go:32-34`）。Agent **不会**
  MkdirAll 这个根，缺挂载会在切分时直接失败。
- **Agent 版本**：该 region 的 Agent 必须带 `manifest_dir_v1`，否则配了目录后没有
  可用的 Split Worker。
- 跨 region 场景：producer region 的 SFTP 映射覆盖 manifest_dir。
- 发布顺序：`dataflux-db`（000072）先于 Server；Agent 先于 Server。
- 部署前提：active/standby 下 Service endpoints 只放 leader（`/readyz`），
  `FetchManifest` 依赖这一点。若以后改成多副本同时收流量，upload source 需要挪出
  进程内存或按任务路由到 leader。

## 8. 测试

- 单测：region 配置 API（内置/自定义 region 的读写、绝对路径校验、空值清空）；
  清单根回退（`manifest_dir` 空 → `worker_dir`；非空时必须已存在且是目录，**不创建
  根**，缺挂载直接失败）；上传前能力位检查在读取 body 之前完成（无兼容 Worker 时
  直接失败，不落盘 10GB）；`TransferPlanRegions` 为空时不限 region；region 配了
  `manifest_dir` 时 Split Worker 必须有 `manifest_dir_v1`；
  `FetchManifest` 的会话/任务/upload 校验与 standby 拒绝；Agent 拉取落盘、字节数校验、
  失败清理；import 流程（fake Agent，确认请求不带 `source_fs` 等规划字段、任务
  `ManifestSource` 保持 `""`、`ManifestProducerWorkerID` 已写、未改 `PinnedWorkers`、
  `manifest_dir` 为该 region 的配置）；file_list 的尾随 `/` 行在共用过滤函数里被丢弃，
  规划与切分计数一致、`Lines` 等于文件数；dir_list 的 `entries_per_shard` 优先
  `dirs_per_shard`，否则 1000；规划与切分共用 64 KiB 行上限的 reader、超长行报行号，
  `newLargeScanner` 的 16 MiB 不变；按引用对账：按 region 下发配置的根、被引用版本
  保留、未引用/已删任务/半成品删除、进行中的版本（已推进）不删、删除失败下一轮重新
  发现、删除命令要求路径在命令给的根下、不支持 `manifest_dir_gc_v1` 的 Agent 不参与
  对账；`LookupTaskVersions` 返回错误时本轮一个目录都不删。
- PG 集成测试：`region_configs` 的读写与更新；`LookupTaskVersions` 的批量查询与
  ERR 透传（memory store 单测不能覆盖 PG 列漂移与错误语义）。
- 前端：区域管理页展示/编辑 `manifest_dir`，内置 region 只允许改该字段。
- e2e：e2e Agent 不配置 manifest_dir；每个 region 挂一个共享临时目录并通过
  `PUT /api/regions/{id}` 配置，分别上传 file_list 和 dir_list，断言分片
  `manifest_path` 位于该目录、`paths`/`dirs` 为空、命令 payload 不含路径，复制结果
  与清单一致；跨 region 中转；不再需要 MinIO，CI 无需新增服务。list-first/扫描清单
  （`TestManifestFileRemoteMatrix` 的 list_first、`TestDirListTruncatedListingProducesManifestShards`）
  与同/跨 region diff（`TestDiffManifestWritesUnderRegionManifestDir`、
  `TestDiffManifestCrossRegionWritesUnderRegions`）断言 inventory、part 和差异输出
  位于对应 region 的 manifest_dir。

## 9. 代码位置

| 功能 | 位置 |
|---|---|
| 上传入口 / 导入 goroutine / 上传前能力检查 | `internal/api/api.go` `handleUploadPathsFile`；新增上传导入函数 |
| Worker 选择（只复用这一小段） | `internal/api/api.go` `handleManifestSplitOnWorker` 的选择逻辑 |
| 容量规划 | `internal/api/smart_shard.go` `planUploadedManifest` |
| 分片落库 / 进度分母 | `internal/api/api.go` `HandleManifestShardWritten`、`internal/api/manifest_reconcile.go` `reconcileManifestShards`；file_list 丢弃尾随 `/` 行，`Lines` 即文件数 |
| 行校验 / 过滤 | `internal/rclonemodel.FilterManifestLine`（file_list 丢弃尾随 `/` 行）；`internal/agent/manifest_split.go` 的规划与切分共用 64 KiB 行上限 reader；不改 `newLargeScanner` |
| 新拉取 RPC | `proto/dataflux/agent/v1/agent.proto` `AgentControlService.FetchManifest`；`internal/agentserver/server.go` 实现与校验 |
| Agent 拉取落盘 | `internal/agent/` 新文件（拉取 + fsync + 字节校验） |
| region 配置 | `internal/model/region.go`；新增 `region_configs` store（PG + Memory）；`internal/api/region.go`；迁移 000072；`web/src/pages/RegionsPage.tsx`、`web/src/api/regions.ts`、`web/src/api/types.ts` |
| 清单根下发 | `SplitManifest.manifest_dir`（`internal/api/smart_shard.go` `buildManifestSplitRequest`、`internal/api/manifest_upload.go`）；`internal/agent/work_paths.go`（根必须已存在）、`internal/agent/manifest_split.go` |
| 切分执行 | `internal/agent/manifest_split.go` `splitManifest`；`internal/agent/manifest_transport.go` `materializeManifestFile`（上传模式不经过） |
| 清单清理 | Server 定时对账（每个配置了 manifest_dir 的 region 下发根目录，扫描 `sync-tasks/*/manifests/*`，对比 `tasks.manifest_version`，删除未引用目录）；Agent 扫描/删除命令（带 `manifest_dir_gc_v1` 能力位，路径限定在命令给的根下） |
| insight 产物清理 | 同一轮对账里扫描 `insight-tasks/*`：任务记录不存在即删；终态（completed/failed/canceled）且 `updated_at` 超过 7 天的删；运行中不论多旧都不动。新命令 `ScanInsightTaskDirs`/`DeleteInsightTaskDir` 带独立能力位 `insight_dir_gc_v1`，Server 侧 `internal/api/manifest_gc.go` `reconcileInsightTaskDirs`。整轮对账**默认关闭**，由 `DATAFLUX_SERVER_MANIFEST_DIR_GC=true` 显式开启，每天执行一次 |
| list-first/扫描/diff 清单根 | `BuildListManifest`/`BuildDiffInventory`/`BuildDiffManifest` 的 `manifest_dir`；`internal/api/diff_manifest.go` `executeDiffCommand` 统一下发；`internal/agent/work_paths.go` `manifestTaskWorkDir`/`insightTaskWorkDir`；`internal/agent/list_manifest.go`、`internal/agent/diff_manifest.go` |
| 跨 region 中转 | `internal/api/api.go` `ResolveManifestStagingPath`；`internal/scheduler/scheduler.go` manifest handoff **逻辑不改**，但 `TODO(manifest-visibility)` 注释与 `assumes a shared worker_dir` 日志文案补上 `manifest_dir`；`internal/agent/manifest_staging.go` 报错文案同样补 `manifest_dir` |
| 能力位 | `internal/agentcontract/state.go` `manifest_upload_fetch_v1`、`manifest_dir_v1`、`manifest_dir_gc_v1`、`insight_dir_gc_v1` |

## 10. 与其它方案对比

| 方案 | 问题 |
|---|---|
| Phase 1 内联路径（现状） | PG/命令被路径撑大，分片数受 1MiB 限制 |
| 源端 `.dataflux`（Phase 2） | 只读源不可用、污染用户存储、清理无人负责 |
| 对象存储字节区间（MR 302） | 复制路径硬依赖对象存储与匿名 Range；与 manifest_dir 目标架构不符 |
| 本方案（manifest_dir） | 复用现有清单链路，符合 worker_dir 本地化目标；新增一条拉取 RPC 和 NAS 部署项 |
## 11. 后续阶段

### 11.1 list-first / 扫描清单迁到 manifest_dir（本分支已完成）

- `BuildListManifest` 增加 `manifest_dir`；Agent 用 `manifestTaskWorkDir` 把
  `sync-tasks/<task>/manifests/<version>` 建在命令给的根下（未配置回退 `worker_dir`）。
  `selection.txt`、part 与结果路径都随之迁移。
- `executeDiffCommand` 统一为 `BuildListManifest` 填 region 根，覆盖 list-first 和
  `produceScanManifest` 派发的扫描清单。
- 验收：e2e 断言 list-first（`TestManifestFileRemoteMatrix` 的 list_first 模式）和
  扫描清单（`TestDirListTruncatedListingProducesManifestShards`）的分片
  `manifest_path` 位于 region 的 `manifest_dir`，且 `ManifestProducerWorkerID` 正确。

### 11.2 diff/insight 产物迁出 worker_dir（本分支已完成）

- `BuildDiffInventory` 与 `BuildDiffManifest` 增加 `manifest_dir`；Agent 的
  `insightTaskWorkDir` 把 `<root>/insight-tasks/<job>/<side>` 建在命令给的根下。
  同 region 的处理器仍按共享清单根直接读；跨 region 继续走现有 staging/SFTP。
- `executeDiffCommand` 统一填 region 根；inventory、sorted、part、attrs 与差异输出
  都在清单根下。
- 验收：新增 e2e `TestDiffManifestWritesUnderRegionManifestDir`（同 region）和
  `TestDiffManifestCrossRegionWritesUnderRegions`（跨 region），断言 source/destination
  inventory 与差异输出位于对应 region 的 manifest_dir，且 worker_dir 下没有新目录。
- 清理：`insight-tasks/<job>` 不再无人负责。同一轮 manifest 对账里，Server 用
  `diff_manifest_tasks` 的 status/updated_at 判断——记录不存在即删，终态超过 7 天删，
  运行中不动；新能力位 `insight_dir_gc_v1` 让滚动升级期间的老 Agent 不会被下发
  它们解不出的新命令。`worker_dir` 回退路径不在清理范围内（每台 Agent 各扫各的本地
  目录，本期不做）。
- 因此 `worker_dir` 本地化的代码前置已满足（部署步骤见 §4 第 3 步）。

### 11.3 存量内联路径的回收（可选）

本期只停止上传导入写入 `shards.paths`/`shards.dirs`，不回收存量数据。删除这两列
需要：扫描/内联 `filter_paths` 也迁到 `manifest_dir`，并按保留策略清理或回填
历史上传任务——属于独立的数据迁移工作。
