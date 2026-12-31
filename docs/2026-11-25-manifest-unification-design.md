# file_list 清单链路：两阶段设计

> 日期：2026-11-25（2026-12-09 复核）
> 状态：待评审
> 代码基准：`development` @ `b6552fdf`
> 关联分析：[filelist-task-analysis-and-postmortem.md](filelist-task-analysis-and-postmortem.md)
> 相关设计：[remote-manifest-agent.md](remote-manifest-agent.md)、[manifest-download-design.md](manifest-download-design.md)
> Phase 2 详细设计：[2026-12-09-source-manifest-phase2-design.md](2026-12-09-source-manifest-phase2-design.md)

---

## 0. 背景与结论

### 0.1 事故是怎么发生的（先说人话）

2026-11-25 一个 370 万行的**上传清单文件**任务（`task_1795570445647996176`，
`omd_roam_clips_filelist_round9`）把 worker 打挂了。链路是：

1. 每个分片携带一批路径（`shard.Paths`）；
2. 分片没有标“这些路径都是已确认的文件”，所以 Agent 把每条路径展开成两条 rclone
   IncludeRule（`/p` 和 `/p/**`）；
3. 13,403 条路径/分片 → 26,806 条规则/分片、2.1MB 命令；
4. 这种模式下 rclone 要为**每个源文件**匹配**每条规则**，并且必须遍历整棵源树；
5. 单 worker 6 个并发 job，内存打满，worker 冻结 10–16 分钟被判离线。

### 0.2 术语（后文会反复出现）

| 术语 | 含义 |
|---|---|
| `KnownFiles`（库里的 `known_files`） | 分片上的标记：“`Paths` 里都是已确认的普通文件”。置位后 Agent 不再生成 IncludeRule，而是把路径写成临时 `--files-from-raw` 文件，并跳过全树 diff（`NoTraverse`） |
| IncludeRule | rclone 的路径模式过滤（`/p`、`/p/**`）。支持目录递归，但每条路径一条/两条规则，且需要全树遍历 |
| files-from | rclone 按名字直接读取的路径列表。不做 glob、不遍历源树，但**目录条目不会递归** |

### 0.3 三种清单提供方式、两处风险

界面上“文件路径”清单有三种提供方式，实际执行链路不同：

| 提供方式 | 路径存在哪 | Server 入口 | Agent 侧 | 每片上限 / Phase 1 处理 |
|---|---|---|---|---|
| **直接粘贴清单**（内联 `filter_paths`） | `tasks.filter_paths`（≤5 万条 / 10MB） | `doScanFileList` | 每条路径 2 条 IncludeRule（`/p`、`/p/**`） | **每片 5,000 条**（本次新增）；仍允许目录递归 |
| **上传清单文件**（`paths-file` multipart） | 上传临时文件，流式切分 | `streamManifestToShards` | 分片标 `KnownFiles` → `--files-from-raw` | 无 5,000 上限；受 1MB 命令预算与可选容量规划约束（本次改动） |
| **从远端读取清单**（`paths-file` + `source_fs`） | 源端 Worker 可见的清单文件 | `handleRemoteManifestSplit` → Agent `SplitManifest` | manifest 分片 → files-from | 由 Agent 的 `entriesPerShard` 规划，行为不变 |

两处风险：

| 入口 | 风险 | 本次处理 |
|---|---|---|
| **上传清单文件** | 就是上述事故：未标 `KnownFiles`，每条路径展开成两条 IncludeRule | **标 `KnownFiles`**，改走 files-from（一行字段） |
| **界面/API 粘贴** | 同一形态：5 万短路径可产出约 10 万条规则/片，只是量小还没触发 | 粘贴必须保留目录递归（files-from 做不到），**只能加每片 5,000 条上限**压峰值 |

所以 Phase 1 有两件事：上传清单改 files-from（止血），粘贴加上限（防止同一事故从另一
入口复现）。后者不是“顺手优化”，而是因为粘贴不能改 files-from、只能靠上限兜住。
远端清单本来就以 manifest 分片走 files-from，没有 2N 规则问题，本次不改。

### 0.4 两阶段

以上只消除事故形态，不提供“清单产物可检查、命令 payload 不进 PG、多 producer 统一
落点”这些架构收益；把它们拆到 Phase 2：

| 阶段 | 内容 | 范围 |
|---|---|---|
| **Phase 1（本次）** | 上传清单标 `KnownFiles`；粘贴每片上限；links/min_age 收口；声明行为回退 | Server 两处逻辑；无新协议/迁移/部署 |
| **Phase 2（后续，另行设计）** | 源端清单架构（`StageManifestUpload`、版本目录、跨 producer 统一落点） | 跨 Server/Agent/调度/存储/部署，见 [Phase 2 文档](2026-12-09-source-manifest-phase2-design.md) |

**不做**：粘贴改走 files-from。粘贴需要同时支持文件与目录（`/p/**`），而 files-from
不递归目录。

---

## 1. 为什么“一行字段”能修

事故任务 `task_1795570445647996176`（`omd_roam_clips_filelist_round9`）有 3,712,755 行、
277 分片；`streamManifestToShards`
按 1MB 切分并写 `sh.Paths = batch`，未设 `KnownFiles`，于是走 §0.1 的 IncludeRule 路径。

同仓库已有一套等价机制并在使用：`doScanDirList` 的根散文件分片设置 `KnownFiles: true`，
注释明确“没有它，80k 路径的根分片会让 rclone 对每个源条目匹配每条规则”。
Agent 侧接线完整：`executor.go` 在 `known_files && !links && min_age=="" && dirs==0 &&
files>0` 时 `spillKnownFiles` 写临时 files-from，并置 `NoTraverse: filesFrom != ""`；
`scheduler.go` 用 `singleFile || shard.KnownFiles` 透传（copy 与 move 两条分支都透传）。

因此 Phase 1 不需要新命令或新存储：只要把上传清单的分片标上这个标记，Agent 就会自动
改走 files-from。

---

## 2. Phase 1（本次）

### 2.1 改动

1. `streamManifestToShards` 的 file_list 分支创建分片时设置 `KnownFiles: true`
   （当前对 `dir_list` 写 `sh.Dirs`，不受影响；`landing`/move 同样经
   `singleFile || shard.KnownFiles` 透传，`startMove` 有同一 spill 分支）。
2. **创建/更新时对 file_list 拒绝“新开启” `links` 与 `min_age`（400）**。这不是附带的
   清理：`executor.go` 的 copy/move spill 前置条件是 `KnownFiles && !Links && MinAge==""`，
   scheduler 又无条件透传 `Links`/`MinAge`；不拒绝的话，这类任务分片被标成
   `KnownFiles` 却会回落 IncludeRule，事故原样复现，而文档与测试都显示“已修”。
   `test/e2e/policy_test.go` 已记录今天的这个回落。
   **规则是单向的**：拒绝“关 → 开”，允许“保持不变”和“清空”。历史 28 个 links
   file_list 任务不能因为字段存在就在任何 PATCH 上 400。校验覆盖 create 与 update 两处
   （`openapi.go` 的创建校验与 PATCH 分支）；升级时已在跑的 file_list + links/min_age
   任务继续走旧形态直到结束（drain），不是遗漏。
   **扫描期的单文件改写是例外，明确接受**：`planSingleFileSource` 会把
   all/dir_list 任务改写成 `FilterType=file_list; FilterPaths=[srcFs]`，从而绕过创建/更新
   的 400。这类任务只有一个路径，即使 `min_age`/`links` 让它回落 IncludeRule，代价也只是
   两条规则，不是事故形态。**不在该入口拒绝**（拒绝会把本来能跑的单文件任务变成失败）；
   实施时不要把它当漏洞回头补。
3. 内联粘贴（`doScanFileList`）**每片路径上限 5,000 条**（保留容量规划，见 §2.3）。
4. 界面/文档声明行为回退与能力变化（§2.2）。
5. **覆盖命令与入口**：Phase 1 只覆盖 sync 的 `StartCopy` 与 landing 的 `StartMove`。
   能到达 `streamManifestToShards` 的完整集合是“sync 的上传清单”，以及“带
   `ManifestMode` 的 landing 上传清单”：
   - `openapi.go` 的创建校验允许 sync/landing；insight/warmup 被拒；
   - list-first / diff-precheck 虽然 `ManifestMode: req.ManifestMode || req.ListFirstCopy
     || req.DiffPrecheck` 为真，但 `handleUploadPathsFile` 对它们**本地上传**直接 400
     （“list_first_copy large selections must be read from a remote manifest; local
     uploads cannot be consumed by the source Agent”），只有远端清单入口；
   - insight 的 size probe（`AsyncSize`）走 `includeRules`，不在本路径上。
   现有 409 只检查 `ManifestMode`、不检查任务种类，这是**既有行为**；Phase 1 不改变它，
   但实施时需确认“list-first/diff-precheck 的本地上传被 400”是预期而非漏洞。

不新增：Agent 命令、capability、task 字段、remote 配置、迁移、上传端点、版本目录、
TTL、排除规则。

### 2.2 行为回退（必须让用户看见）

上传清单里的**目录条目**今天会被 `/p/**` 递归复制；Phase 1 后 files-from 只按名字匹配
真实文件，**目录条目静默不复制**。这是用户可见回退，不是内部实现细节：

- 界面提示：“file_list 清单按文件处理，目录条目（以 `/` 结尾或实际为目录）会被忽略；
  需要目录请改用 dir_list”；
- **能力变化（与目录回退同属用户可见）**：file_list 新开启 `links`/`min_age` 会被 400
  拒绝。界面在 file_list 下隐藏这两个控件；`openapi.go` 的 `doc:` 文案写明原因
  （files-from 与 `--min-age` 互斥；`--links` 的 `.rclonelink` 虚拟条目 files-from
  选不中）。已存在且正在跑的任务不受影响（drain 到结束）；
- **Phase 1 没有 manifest 产物，因此不做任务级计数**：上传路径是 Server 侧流式切分，
  只在上传日志行里统计（在现有 `skipped lines outside source root` 之外增加
  `dir_entry_ignored`，以 `/` 结尾的行在 file_list 下是**一定不会被匹配**，不是“疑似”）；
  该日志用 **Warn** 级别（e2e 断言结构化日志文本，级别/格式调整要与 `test/e2e` 同批改）；
  任务详情可见的计数推迟到 Phase 2 的 `metadata.json`；
- 内联粘贴**不受影响**：仍走 IncludeRule，文件+目录混合可复制。

单文件源任务（`singleFile`）不设该字段，由 `scheduler.go` 的
`singleFile || shard.KnownFiles` 决定，行为不变。

### 2.3 内联粘贴的每片上限

- 上限 **5,000 条/片**（对应 10,000 条规则，约为 26,806 事故阈值的 1/2.7）；
- **保留 `planInlineShards`，在其之后 clamp**：`doScanFileList` 中先让规划器可能给出更小
  的片（并行/内存收益），再 `min(batchSize, 5000)`。`planInlineShards` 是
  `if planned > 0`（gate 关闭/测量失败/低于最小文件数时返回 0），不是无条件覆盖；
  - 不跳过规划器：跳过会让 `planInlineShards` 变成死代码（它唯一调用点就是
    `doScanFileList`）；而“测量白做”只在 `planned > 5000` 时才成立。上传路径的容量
    规划是另一条函数 `planUploadedManifest`（path B），与本规划器互不相干，不受影响；
- 与 1MB 内联字节预算共同生效。

**取舍必须写明**：上限只降低**单 job 的峰值内存**（真正打死 worker 的东西），但
IncludeRule 的每个分片都要全树遍历一次，片数从约 4 增到 10，**聚合遍历次数上升约
2.5 倍**。这是有意接受：内联若要走 files-from 才能真正消除 2N，但那会丢掉粘贴的
文件+目录混合能力。

### 2.4 与代码不符的文档修正（Phase 1 一并做）

- 常量名：服务端是 `maxInlineFilterPathLines` / `maxInlineFilterPathBytes`，不是前端
  `INLINE_FILTER_PATH_*`；
- `internal/model/shard.go` 的 `Dirs` 注释“instead of a files-from list, and no diff
  is performed”已过时：`NoTraverse` 现在只在 `FilesFromRaw` 非空时置位，dir_list 的
  IncludeRule 路径仍做 diff；
- 单文件例外表述改为“`scheduler.go` 的 `singleFile || shard.KnownFiles`”，
  `SplitSingleFileSource` 本身不设字段；
- `test/e2e/manifest_test.go` 的注释理由（“file_list 条目可能是目录，server 无法确认”）
  对**上传路径**已不成立，改为“内联粘贴可含目录”；测试断言本身不变（覆盖的是内联）。

### 2.5 测试与验收

- 上传 file_list 分片 `KnownFiles=true`，命令中 **IncludeRule 数为 0**；
- **验收不能只看规则数**：files-from 把“每分片一次全树遍历”换成“每分片 N 次单对象
  请求”。本地挂载是净赢；S3 源则是 3.7M 次 HEAD 换取内存不再塌陷。按 postmortem 的
  Step 8 对照实验（同一 13k 分片跑 `known_files=false/true`，记录 rclone RSS / Dentry /
  耗时）作为 Phase 1 验收项，本地与 S3 各跑一次；
- 目录条目忽略：上传日志含 `dir_entry_ignored` 计数；界面静态提示存在；
- 内联粘贴：5 万短路径与开启 smart sharding 两种输入下每片 ≤5,000 条、规则数 ≤10,000；
- 内联粘贴的文件+目录混合仍可复制；
- `file_list + links/min_age` 创建/更新“新开启”被 400 拒绝；历史任务保持原值或清空仍可
  更新（单向规则），已在跑的继续 drain；
- 上传日志的 `dir_entry_ignored` 用 Warn 级别，e2e 结构化日志断言同批更新；
- **单文件改写例外必须由测试钉住**：构造 `dir_list + min_age`、源端实际是单文件的任务，
  断言它正常跑完、分片只有 2 条 IncludeRule（不是被 400 拒绝）。这条测试的作用是防止
  后人把“file_list 任务带 min_age”当成漏掉的校验补上——那会让单文件任务直接失败；
- `dir_list` 上传、单文件源、`all`、landing/move 行为不变。

**正向收益（一并写进验收）**：`--files-from-raw` 不做 glob 解析，`[`、`*` 这类字面
路径不会再被 IncludeRule 当模式（postmortem 记录的匹配错误），止血同时修掉一类问题。

### 2.6 风险

1. 行为回退（目录条目不再复制）依赖界面/接口提示到位，否则是静默少数据；这是 Phase 1
   的主要风险，需产品确认可接受。
2. 内联分片数上升导致聚合并列遍历增加（§2.3），大迁移期需观察 worker CPU。
3. **`links`/`min_age` 是止血的覆盖缺口**：若不在创建时拒绝，这类 file_list 任务会
   回落 IncludeRule（§2.1 第 2 条），事故形态原样复现；必须与 Phase 1 同批上线。
4. files-from 临时文件仍落 `worker_dir`（`filesFromDir()`），Phase 2 再迁。
5. `planInlineShards` 去留：**保留**（§2.3），不进入删除表；若后续确要跳过，必须同时
   处理 inline 的 `CapacitySharding` 语义并删除死代码。

---

## 3. Phase 2（见独立文档）

Phase 2 的完整设计、前提与已定决策在
[2026-12-09-source-manifest-phase2-design.md](2026-12-09-source-manifest-phase2-design.md)，
本文件不再重复。立项时注意它与 Phase 1 是**同期推进**的硬依赖：Phase 1 未合入时，
Phase 2 的分片仍会回落 IncludeRule，事故形态会复现。

## 4. 关键代码位置（当前 HEAD）

| 功能 | 位置 |
|---|---|
| 上传清单切分（Phase 1 改这里） | `internal/api/api.go` `streamManifestToShards` 的 file_list 分支 |
| `KnownFiles` 传递 | `internal/scheduler/scheduler.go` `singleFile \|\| shard.KnownFiles` |
| 已知正确的现有用法 | `internal/api/api.go` `doScanDirList` 根散文件分片 `KnownFiles: true` |
| Agent files-from 与 NoTraverse | `internal/agent/executor.go` `spillKnownFiles`、`filesFromDir` |
| 内联粘贴切分（Phase 1 加上限） | `internal/api/api.go` `doScanFileList` |
| 内联上限常量 | `internal/api/api.go`：入参上限 `maxInlineFilterPathLines` / `maxInlineFilterPathBytes`；分片上限 `maxInlineFileListPathsPerShard` |
| SplitManifest 死字段 | `gen/dataflux/agent/v1/agent.pb.go` `OutputDir` |
| sha256 所在层级 | `ManifestShardWritten.ShardSha256`；`ManifestShard` 无该字段 |
| split→copy 可见性 TODO | `internal/scheduler/scheduler.go` `TODO(manifest-visibility)` |

行号随代码变动，本节只保留符号名；实现时用 `grep -n` 定位。