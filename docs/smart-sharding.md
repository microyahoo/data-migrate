# 基于容量的智能分片（文件清单模式）

> 状态：设计已确认（任务级默认关闭、显式开启；创建后只读；本期不做用户级权限校验），默认参数（`K`、超时、`T`）待实测校准。本文描述抽样版方案；代码按本文实现后删除本注记。
> 旧版"全量测量 + 分块并发"的实现将被替换，不再以本文之外的描述为准。

文件清单任务（`filter_type=file_list`）默认每片 500,000 个文件。智能分片用**抽样**估计清单的平均文件大小，按每片目标数据量决定每片放多少个文件。

## 符号约定

全文用这些符号描述分片：

| 符号 | 含义 | 来源 / 默认值 |
|---|---|---|
| `N` | 清单里的**文件条目总数**（已按行过滤，空行、注释、源根外的行不算） | 内联取入参长度；上传/远端清单在规划第一遍逐行数出来 |
| `K` | **抽样条数** | 默认 `2048`（`smart_shard_sample_size`）；`N <= K` 时全量纳入，`N > K` 时蓄水池抽样选 `K` 条 |
| `T` | **每片目标数据量** | 默认 `400 GiB`（`smart_shard_target_bytes_per_shard`）；只决定每片放多少个文件，不是硬上限 |
| `mean` | **样本的平均文件大小** | `样本总字节 / 样本条目数`，分母是**全部样本条目**，不是可读条目；缺失、非普通文件、本地目录都按 0 字节计入。A/B/D 的样本若超过 512 KiB 会先 shuffle 截断，分母随之变为截断后的条数 |
| `B` | **估计总容量** | `B = N × mean`，用整数运算外推 |
| `max_shards` | **分片数上限** | 默认 `2000`（`smart_shard_max_shards`）；只约束“每片最少放多少个文件”，不改变 `T` |
| `cv` | 样本的**变异系数** | 样本标准差 / 均值，与 `mean` 同分母；只写日志，用于判断 `K` 是否足够 |

每片文件数的公式只依赖 `T / mean`，`N` 只通过“分片数不超过 `max_shards`”的下限参与：

```
filesPerShard = ceil(N × T / (N × mean)) = ceil(T / mean)
filesPerShard = max(filesPerShard, ceil(N / max_shards))
filesPerShard = min(filesPerShard, N)
```

`max_shards` 默认 `2000`。举例：`N = 6791`、`mean = 15.36 GiB`、`T = 400 GiB` → 每片 `ceil(400 / 15.36) = 27` 个文件，共 `252` 片。

**默认关闭，按任务显式开启**：没有指定 `capacity_sharding=true` 的任务完全保持原来的按条数切分；只有创建时明确开启的任务才进入本文的规划流程。

两个名字要分清：

- `[scheduler] smart_sharding`：**全局功能总闸**，默认开，只用于"功能可用/紧急关闭"；
- `task.capacity_sharding`：**任务级选择开关**，默认 `false`，只有显式开启的任务才使用。

## 目标与范围

| 场景 | 文件数 | 平均大小 | 默认分片数 | 智能分片的目标 |
|---|---|---|---|---|
| **大文件** | **5,000** | **200 GiB** | **1** | 目标约 400 GiB 一片；受 2,000 片上限约束后为每片 3 个文件（约 600 GiB）、1,667 片 |
| 中等清单 | 520 | 2 GiB | 1 | 每片 200 个文件（约 400 GiB），3 片 |
| 小文件 | 4,000,000 | 10 KiB | 8 | 不处理：超过内联入口上限；manifest 可承载，但约 40 GiB 总量在默认 `T` 下本来就算 1 片，会保持默认切分 |

只覆盖 **sync + `file_list`**（包括内联 file_list、本地上传的 file_list 清单、远端 file_list 清单），并且任务必须在创建时显式开启。`dir_list` 清单、扫描生成的清单、list-first 和全量同步都不在范围内（见「后续」）。

不设"总容量门槛"：估计总量小于一片的目标数据量时，公式只算出 1 片，保持默认切分，记 `skipped_single_shard`。因此默认 `T = 400 GiB` 下，总量不足 400 GiB 的任务不会分片；若产品希望更小的任务也并行，应下调 `T`（见「配置」）。

### 已知不解决：大小倾斜

本方案只决定"每片放多少个文件"，**不保证分片之间的字节均衡**。均值再准也救不了下面这种分布：

- 50,000 个文件里有 100 个 1 TiB、其余 1 MiB，且清单按目录排序、大文件挨在一起；
- 算出每片约 200 个文件，这 100 个大文件会连续落进同一片，该片约 100 TiB，其余每片约 200 MiB；
- 效果与今天的按条数切分接近。

抽样和全量测量都有这个局限。真正的均衡需要保留每个文件的大小并做装箱，或至少把连续区间切分改成条带/按字节封 part，属于后续工作（见「后续」）。

## 触发条件

全部满足：

- 全局开关 `[scheduler] smart_sharding` 打开（默认开，只作为"功能可用/紧急关闭"的总闸）；
- **任务在创建时显式设置 `capacity_sharding=true`**（任务默认 `false`，即保持原来的按条数切分）；
- sync 任务，`filter_type=file_list`；
- 不是 list-first；
- 用户没有指定 `files_per_shard`（任何显式值都尊重，包括恰好等于默认值 500,000）；
- 文件数 `N >= 2`。

### 任务级开关 `capacity_sharding`

- Task 新增 `capacity_sharding BOOLEAN NOT NULL DEFAULT FALSE`；与全局配置 `scheduler.smart_sharding` 区分：前者是任务自己的选择，后者是功能总闸；
- 创建 sync 任务时通过 `capacity_sharding: true` 开启；不传或 `false` 时完全走原来的按条数切分；
- 生效条件：`全局 smart_sharding` **且** `task.CapacitySharding`；全局为 `false` 时，即使任务显式开启也不规划；
- 旧任务和未显式开启的任务行为不变——这是功能默认不生效的原因；
- **创建时校验**（`capacity_sharding=true` 时）：
  - `files_per_shard > 0` → 400：两个意图矛盾，不再静默 `skipped_user_override`；
  - `filter_type` 不是 `file_list`（包括 `dir_list` 和全量同步）→ 400；
  - `list_first_copy` / `diff_precheck` → 400；
  - landing / warmup / insight 的创建请求不提供该字段（发送即 422）；
  - `manifest_mode` 的清单类型在上传时才确定，创建时无法完全判断；上传 dir_list 清单时返回 400，运行时仍保留 `unsupported_task_kind` 作为异常数据兜底。
- **创建后不可修改**：`capacity_sharding` 没有 PATCH 写路径。任务可能已经按创建时的设置完成切分，此时修改只会影响未来运行，却会让用户误以为已有分片会变；因此 `updateTaskRequest` 携带该字段一律返回 400，调整请新建任务。
- **权限**：本期只做任务级开关，不新增用户级能力。若产品要求只有特定用户能开启，再增加 `task.capacity_sharding` 能力校验；数据模型不变。
- **开关持久，规划结果不持久**：`capacity_sharding` 作为任务配置会一直保存，cron 每次运行都生效；每片文件数只用于本次运行，不写回任务。

`N` 的来源：

| 清单来源 | `N` 从哪来 | 上限 |
|---|---|---|
| 内联粘贴 `filter_paths` | 入参长度 | API 上限 50,000 行 / 10 MiB |
| 本地上传 TXT | Server 对本地临时文件做两遍扫描：第一遍数行+抽样，第二遍切分 | 无额外上限；上传本身受 `maxManifestUploadBytes` 限制 |
| 远端 TXT | Agent 在 materialize 后的本地文件上数行 | 不设上限；大清单正是该路径要覆盖的场景 |

### 清单来源与存放位置

规划必须知道"谁能读到清单"，这决定了四种路径的走向：

| 清单来源 | 存放位置 | 谁读清单 | 规划路径 |
|---|---|---|---|
| 内联 `filter_paths` | Server 内存 | Server | A |
| 本地上传 TXT | Server 的 `UploadTempDir`（默认 `os.TempDir()`），上限 `maxManifestUploadBytes = 10 GiB` | Server | B |
| 用户提供的远端 TXT | 远端存储（S3/SFTP/本地 remote），或某台 Worker 的本地裸路径 | split Worker：materialize 到 `worker_dir/sync-tasks/<task>/manifests/<version>` | C / D |
| 扫描生成的清单、list-first、diff inventory | 产出的 Worker 自己的 `worker_dir`（`ManifestStorageFS` 已废弃） | 对应 Worker | 不在本功能范围 |
| manifest 分片（parts） | split Worker 的 `worker_dir`，跨 region 时经 SFTP 共享 | 传输 Worker | 与本功能无关；规划只读输入清单，不改变 part 的存放 |

- **远端清单不会搬到 Server**：C 在 split Worker 上本地读；D 由 split Worker 采样、只把 ≤512 KiB 的样本路径交给 Server，再由源可达 Worker stat。
- **本地上传是唯一由控制面读大清单的路径**：B 在 Server 的临时文件上做两遍扫描，上限 10 GiB。这属于控制面磁盘 I/O；如果超大本地上传成为问题，可选的做法是恢复一个规划大小上限，或把上传落到 artifact/Worker 存储——当前按评审结论**不设上限**，先以实测为准。
- 上传临时文件目前导入结束后仍保留（`keepManifestUploadTemp` 的既有 TODO）；规划发生在导入 goroutine 内、文件生命周期之内，不依赖它之后是否被清理。
- 裸路径清单属于"远端 TXT"一行：只有 split Worker 能读它，C/D 之外没有第三条路。

## 容量估计

### 抽样

分片公式只需要**平均文件大小**，不需要精确总量。全量测量要把清单里每个文件都 stat/lsf 一遍（52k 个 S3 对象就是 52k 次元数据请求），耗时随清单增长，还会在创建分片之前阻塞扫描；抽样把成本压到常数。

- 样本量 `K = smart_shard_sample_size`，默认 **2048**；
- `N <= K` 时全部纳入样本；样本是否需要经过命令传递决定了 512 KiB 上限是否适用：A/B 和 D 的 stat 样本要随命令发送，超过时按抽样/截断处理、不再精确；C 的抽样和 stat 都在同一台 Agent 上完成、样本不经过命令，`N <= K` 时结果总是精确的；`N > K` 时抽样；
- 所有入口都使用**蓄水池抽样**，不用等步长：步长可能与清单的周期性结构（例如"每 4 个文件 1 个大文件"）共振，产生系统偏差；蓄水池没有这个问题；
- **内联清单**：`N` 已知，在内存中对入参做蓄水池抽样；种子由 `hash(taskID, ProgressEpoch)` 派生（`ProgressEpoch` 每次运行都会变，正好对应"每次运行重新规划"）；
- **本地上传清单**：Server 对本地临时文件做**两遍**扫描——第一遍统计 `N` 并存蓄水池样本，第二遍切分；上传不会生成 `ManifestVersion`，种子同样用 `hash(taskID, ProgressEpoch)`；第一遍和 `streamManifestToShards` 必须共用同一个行过滤函数，并使用相同的读取方式（现有实现用 `ReadString`，单行不限长；若改用 `Scanner`，必须设置足够大的 buffer，否则超长行会直接报错）；
- **远端清单**：由 Agent 在 materialize 后的本地文件上做同样的"一遍扫描 + 蓄水池抽样"，种子由 `hash(taskID, ManifestVersion)` 派生；与切分共用同一个行过滤函数（见「集成进 SplitManifest」）。

样本总字节数的上限是**独立的 512 KiB 常量**，只适用于必须随命令传递的样本（A/B 的 stat 样本、D 第二步发给源可达 Worker 的样本）；C 路径不适用。它不复用 `inlineBatchBytes()`（后者是切分预算，e2e 会把它压到 4 KiB）：

- 超限时先用固定种子 shuffle，再截断（打乱后的随机子集仍是均匀的）；
- 截断后如果少于 64 条，均值不可靠，记 `failed_measure` 并回退默认切分。不能再靠"更小的 K 重抽"来扩大样本——限制条数的是路径长度，不是 K。

> 512 KiB 的 protojson 膨胀后仍远低于 4 MiB 的命令消息上限；2048 条 × 100 字节的典型样本只有约 200 KiB，实际很少触发截断。

### 均值与健康检查

```
mean = 样本条目字节总和 / 样本条目总数
```

**分母是样本总条目数，不是可读条目数**：不存在的条目、非普通文件在切分时仍然占分片名额，只是不产生数据，所以按 0 字节计入。

目录的语义要看入口：

- **远端清单**的分片走 `--files-from-raw`，目录条目不会递归，按 0 字节计是正确的；
- **内联和本地上传**的分片是内联 `Paths`，rclone 会为目录生成通配规则并拷贝整棵子树，按 0 字节计会低估均值、片数偏少。

**`dirs=` 的可得性**：目录计数只在本地源（`os.Lstat`）时准确；远端源走 `lsf --files-only`，目录和缺失条目都不会出现在输出里，无法区分，日志记 `dirs=unknown`。这不影响安全性：目录多的清单会拉低可读比例，被健康检查拦下，不会算出偏少的片数。

"可读比例 ≥ 50%"只作为健康检查（发现源根配错、路径整体相对化失败等），不参与计算；不足一半则放弃规划、回退默认切分。

样本的变异系数 `cv`（**全部样本条目**大小的标准差 / 均值，与均值同口径）会写进日志，用于事后判断 2048 这个样本量是否足够：

- 常规分布（cv≈3）时，2048 条的均值标准误差约 6.6%，95% 置信区间约 13%；这个估计只在分布不太极端时成立；
- 极端长尾可能漏掉少数超大文件，最坏结果是算成 1 片、退回今天的行为，不会更差；
- 另一个方向：样本抽中少数超大文件时，均值偏高、`files_per_shard` 偏小、片数偏多；这只受 `max_shards` 上限约束，不会失控；
- 需要更稳时可调大 `K`；本地 `Lstat` 的成本仍然很低。

### 分片计算

符号含义见上面的「符号约定」。只看 `N`、估计总容量 `B`、每片目标 `T`：

```
filesPerShard = ceil(N × T / B)                   // 每片约 T 字节
filesPerShard = max(filesPerShard, ceil(N / 2000)) // 分片数不超过 max_shards
filesPerShard = min(filesPerShard, N)
shardCount    = ceil(N / filesPerShard)
```

- 默认 `T = 400 GiB`、`max_shards = 2000`；
- `T = 400 GiB` 是经验值：约等于一条分片在常见吞吐下跑十几分钟，同时不让片数过多。`T` 越大，单片失败重试要重拷的数据越多；建议按实际重试成本校准（见「后续」）；
- `N × T` 用 `big.Int` 计算，不会溢出；
- 公式放在 `agentcontract`，Server 和 Agent 共用一份实现；
- 分片在哪里运行由调度器决定（见 `docs/task-scheduling-limits.md`）；本功能**不修改** `max_shards_per_worker`。

## 四种路径

| # | 场景 | 规划位置 | Agent 命令数 |
|---|---|---|---|
| A | 内联 `filter_paths` | Server 端蓄水池抽样 → `measure_source_size` stat 样本 | 1 |
| B | 本地上传 TXT | Server 端两遍扫描（第一遍抽样）+ `measure_source_size` stat 样本 | 1 |
| C | 远端清单，split Worker 能读到源数据 | 集成进 `SplitManifest`（下载一次，两遍本地读） | 1 |
| D | 远端清单，split Worker 读不到源数据 | split Worker 先 `measure_source_size` **只采样清单**（返回 `N` + 样本路径），再由源可达 Worker stat 样本，最后发 `SplitManifest` | 3（2 次测量 + 1 次切分） |

以上路径只在任务显式开启且全局开关打开时生效。local 源按源 region → 目标 region 选择；只有两个 region 都没有在线 Worker、但其中一个有 v2 Worker 暂时离线时才等待（最多 `smart_shard_measure_timeout`），期间不发测量命令；其他没有候选的情况立即默认切分。D 路径的清单下载/读取失败记 `failed_measure`（`stage=manifest`），只有"完全没有源可达 Worker"才记 `skipped_unreachable_source`。

- "源可达集合"与列举规则一致（在线、健康、未禁用调度、pinned、挂载、区域），通过 `task.SourceFS` 计算。
- **测量 Worker 的区域规则按源远端类型区分**：
  - **local 源**（挂载在 Worker 上，即使开了 SFTP）：按 **源 region → 目标 region** 的顺序选择，绝不使用无关 region（例如既不是源也不是目标的 其他节点）。目标 region 是任务的另一端，部署上两端之间通常有可用链路；跨 region 仍可能较慢，stat 超时会记 `failed_measure` 并回退默认切分。只有源、目标两个 region 都没有在线 Worker、但其中一个还有声明了 `measure_source_size_v2` 的 Worker 时，才最多等 `smart_shard_measure_timeout` 等它重连；被 pinned 排除、调度禁用或已确认缺挂载的 Worker 不算“值得等”。两个 region 都没有合格 Worker 时立即失败，不白等。
  - **网络源**（S3、TOS 等）：任何 region 都能读，按“源 region → 目标 region → 任意 region”软优先，没有候选时立即回退默认切分，不等待。
  - 等待发生在规划路径的调用 context 里：Stop / DELETE / 新的清单导入会 cancel 这个 context，等待立即返回，不会拖到 `smart_shard_measure_timeout` 结束。
- C 的启用条件不是"清单与源在同一远端"，而是 **split Worker 在源可达集合里，并且声明了 `split_manifest_plan`**。例如清单在 S3 桶 A、源在 S3 桶 B，两者是不同远端，但任何 Worker 都能访问 S3，仍然走 C。
- D 的清单采样由 split Worker 完成（它本来就能读清单），只有样本 stat 需要源可达 Worker。两步失败含义不同：采样失败说明清单不可读，直接默认切分、不重试；stat 失败才换源可达 Worker 重试。
- D 要做到只下载一次，不能只靠把文件放到同一个目录：`materializeManifestFile` 只复用调用方显式传入的 `local_path`，不会检查目标 `output` 是否已存在。做法是：Server 先确定 `ManifestVersion`，采样命令携带同一个 version 并把清单落盘到 `worker_dir/sync-tasks/<task>/manifests/<version>/selection.txt`，在结果里返回这个路径；Server 再把它填进 `SplitManifest.local_manifest_path`。`SplitManifest` 调用 `materializeManifestFile` 时会走复用分支（`linkProcessorRawFile` 对同一个文件返回 `existing`），不再下载。采样和切分必须使用同一个 version，并且**必须发给同一台 split Worker**——落盘路径是该 Worker 的本地路径；实现上先选好 selection 再发两条命令，不要在两步之间重新选 Worker。
- 裸路径清单不再特殊处理：split Worker 一定能读到它，按 C 或 D 处理；只有一台源可达 Worker 都没有时才回退。
- A/B 要求源可达 Worker 声明 `measure_source_size_v2`；D 的第一步要求 split Worker 声明它，第二步要求源可达 Worker 声明它。任一缺失按默认切分。

## 容量测量

### Worker 命令 `measure_source_size`

用于内联、本地上传，以及远端清单路径下"采样"和"样本 stat"两个独立步骤。它是 worker 作用域命令，没有 attempt 可挂。命令名和 oneof 字段 33 都不变；新增的字段和语义只下发给声明了 `measure_source_size_v2` 能力的 Agent，旧 v1 Agent 不会收到。

两种模式：

- **stat 模式**：携带 `selection_paths`（内联/上传的样本，或 D 路径从 split Worker 拿到的样本），在**源可达 Worker** 上执行，返回可读条目数、字节数。
- **manifest 采样模式**：携带 `manifest_fs`/`manifest_path`/`manifest_version`，`sample_only=true`，在 **split Worker** 上执行；Agent materialize 清单到 `syncManifestWorkDir(task_id, manifest_version)/selection.txt`，用与切分相同的行过滤函数统计 `N`、蓄水池抽样，**只返回 `N`、样本路径（≤512 KiB）和落盘路径，不 stat**。D 路径用它将"读清单"和"stat 数据"分给两台合适的 Worker，并把落盘路径交给后续 `SplitManifest` 复用。

| 源端 | 实现 |
|---|---|
| 本地绝对路径 | `os.Lstat` 逐条，不启动 rclone |
| 远端（S3、网络挂载） | `rclone lsf --format ps --files-from-raw <样本文件> --no-traverse` |

- 样本路径按源端根相对；远端样本先写成临时文件再交给 `--files-from-raw`，`--no-traverse` 必须开。
- `path;size` 按**最后一个** `;` 切分；没有合法 size 的行不计入。
- 不存在的条目、非普通文件跳过，但按上面的口径计入分母。
- 命令必须用 `commandScopedContext(command)`，让 Server 的超时真正取消 Agent 上的 lstat/lsf；否则超时重试后旧探测仍在跑。
- `smart_shard_measure_timeout`（默认 60s）只用于**一次 backend stat**；下载和逐行读清单按清单大小伸缩，只受命令的 `manifestBuildBudget`（24h）约束。**stat 模式**失败可以换一台源可达 Worker 重试 1 次；**manifest 采样模式**的下载/读取失败说明清单不可读，不重试，直接默认切分。

**清单 fs 与源 fs 必须分开**：

- `MeasureSourceSize.fs` 是**源数据**根；
- `MeasureSourceSize.manifest_fs` 是**清单所在**的 fs；manifest 模式下必填，为空直接报错。新语义已由 `measure_source_size_v2` 隔离，不需要兼容回退，回退反而会在"清单在其他远端"时找错位置；
- materialize 清单时用 `manifest_fs`（`materializeManifestFile` 的第一个参数）；用源 fs 拼清单路径会在"清单在其他远端"时找错地方。

### 集成进 `SplitManifest`

远端清单由 split Worker 处理、且该 Worker 能读到源数据时，规划与切分合并为一条命令：

1. Agent 先把清单 materialize 到本地（现有逻辑，下载一次）；
2. **第一遍**：在本地文件上扫描，应用与切分完全相同的行过滤函数——跳过空行/注释、`rclonemodel.RelativizeFilterPath(source_root, line)`、丢弃根外行、`dir_list` 补尾斜杠——同时统计 `N` 并做蓄水池抽样；然后 stat 样本；
3. 用共用公式算出 `entries_per_shard`；
4. **第二遍**：按算出的值切分，写 part 并上报 `manifest_shard_written`。

约束：

- 第一遍**只读**：不发 `manifest_shard_written`、不写 part，否则 Server 会按默认片大小提前建分片；
- 两遍是两次本地文件读取，不是"共用同一段扫描循环"；共用的是上面的**行过滤函数**；
- 读清单（第一遍）只受命令的 24 小时 context 约束；只有 stat 样本使用独立的子 context，超时取 `smart_shard_measure_timeout`。超时或任何错误都用请求里的默认 `entries_per_shard` 继续切分；
- 请求里始终带默认 `entries_per_shard`，作为规划失败的兜底；
- 相对化规则与切分同源，不会再出现"规划按一种口径数、切分按另一种口径切"的漂移。

**何时启用**：split Worker 同时满足

- 在 `task.SourceFS` 的源可达集合里；
- 声明了 `split_manifest_plan` 能力。

否则不发送规划字段，按默认切分（必要时走 D 路径的独立测量兜底）。

### 协议与兼容

- `SplitManifest` 新增：`source_fs`（该 Worker 视角的源数据根）、`target_bytes_per_shard`、`max_shards`、`sample_size`、`sample_seed`；
- `ManifestSplitResult` 新增：`planned`、`entries_per_shard`、样本统计（sample/readable/bytes/cv）；
- `MeasureSourceSize` 新增：`manifest_fs`、`source_root`、`manifest_version`、`sample_size`、`sample_only`；结果新增 `total_entries`、`sampled_entries`、`sampled_paths`、`materialized_path` 和样本统计（`sample_only` 时只返回 N、样本路径与落盘路径，不 stat）；
- 能力协商：新 Agent 声明 `split_manifest_plan`（C 路径）和 `measure_source_size_v2`（A/B/D 的采样与 stat）；Server 只对声明了对应能力的 Worker 下发规划字段或新语义请求；
- **历史兼容**：`measure_source_size`（oneof 字段 33）曾在 82fcfbf 合入 development、在 0016caf 被 revert，无法确认当时是否部署过。新语义通过**新的能力名 `measure_source_size_v2`** 隔离：即使线上仍有 v1 Agent，它只会声明 `measure_source_size`，不会收到带 `sample_only`/`manifest_fs` 的请求。proto 字段 1–7 与旧版相同，新增字段 8+ 对旧 Agent 是未知字段，按 proto 规则忽略；
- 旧 Agent 不会上报 `planned`；Server 以 `planned=false` 记日志（`planned` 只用于日志，不用于能力判断）；
- 规划公式与抽样统计放在共享包，Server 与 Agent 不各写一份。

## 失败处理

| 阶段 | 失败 | 处理 |
|---|---|---|
| A/B 路径的样本 stat | 命令错误或超时 | 换一台源可达 Worker 重试 1 次；仍失败 → 默认切分 |
| D 路径的清单采样 | split Worker 读不到清单 | 默认切分，`failed_measure`（`stage=manifest`）；不重试 |
| D 路径的样本 stat | 源可达 Worker 错误或超时 | 换一台源可达 Worker 重试 1 次；仍失败 → 默认切分 |
| C 路径的抽样 | 任何错误 / `smart_shard_measure_timeout` 超时 | 用请求里的默认 `entries_per_shard` 继续切分 |
| local 源的源/目标 region 都没有在线 Worker，但其中一个有 v2 Worker 暂时离线 | — | 等待最多 `smart_shard_measure_timeout`；仍没有则默认切分，记 `failed_measure` |
| local 源的源/目标 region 都没有 v2 Worker，或网络源没有任何源可达 v2 Worker | — | 立即默认切分，记 `failed_measure`；完全没有源可达 Worker 时记 `skipped_unreachable_source` |
| 规划结果为 1 片 | — | 保持默认切分，`skipped_single_shard` |

所有失败都只影响"是否使用容量分片"，不影响任务本身：不 panic、不让任务失败、错误不向上传播。

## 日志

**开启了 `capacity_sharding` 的任务**每次运行恰好一条结论日志；未开启的任务默认不打（可降为 debug），否则绝大多数 file_list 任务都会多一条 `skipped_not_opted_in`：

日志是 JSON 结构化的，消息固定为 `smart_shard: sharding decision`，字段如下（示意）：

```json
{"level":"info","msg":"smart_shard: sharding decision","service":"server",
 "task_id":"X","outcome":"planned","source":"inline","list_files":600,
 "sample":600,"readable":600,"dirs_known":true,"dirs":0,
 "sample_bytes":5153960755200,"mean_bytes":8589934592,"cv":0.02,
 "worker_id":"worker-a","target_bytes":429496729600,"max_shards":2000,
 "files_per_shard":50,"shard_count":12,"total_ms":15}
```

- `source`：`inline` / `upload` / `remote_split` / `remote_measure`；
- `dirs` 是样本中目录的条数，仅当 `dirs_known=true` 时输出；内联/本地上传的目录会被递归拷贝，按 0 计会低估均值，这个数字用于事后判断偏差；远端源走 `lsf --files-only` 无法区分目录和缺失条目，记 `dirs_known=false` 并省略 `dirs`；
- 集成路径由 Server 在 `SplitManifest` 返回后按结果里的样本统计打日志；
- 重试时另有一条 `smart_shard: measure attempt failed`（Warn），字段为 `task_id` / `attempt` / `worker_id` / `error`。

| outcome | 含义 |
|---|---|
| `planned` | 采用智能分片 |
| `skipped_not_opted_in` | 任务没有显式开启 `capacity_sharding`（默认不记录） |
| `skipped_below_files` | `N < 2` 或低于 `smart_shard_min_files` |
| `skipped_single_shard` | 估计总容量不足一片，保持默认切分 |
| `skipped_user_override` | 用户指定了 `files_per_shard` |
| `skipped_list_first` | list-first |
| `skipped_unreachable_source` | 没有源可达 Worker，或 split Worker 无法在 D 路径读取清单 |
| `skipped_empty` | 清单为空 |
| `failed_measure` | 抽样/测量失败，附 error 与阶段 |
| `unsupported_task_kind` | 不是 sync + file_list |
| `disabled` | 任务开启了 `capacity_sharding`，但全局总闸 `[scheduler] smart_sharding` 关闭 |

`disabled` 只在上面这种"任务想用、但被总闸关掉"的情况下记录；任务本身没开启时仍记 `skipped_not_opted_in`，且默认不打日志。这样运维能区分"没开这个功能"和"开了但被全局关闭"。

## 与上游机制的关系

- **按字节切分：** 智能分片只决定每片文件数；切分时 `batchPaths` 还会按路径字节再切，所以实际分片数可能多于规划。
- **完成度检查：** `businessExecutionComplete` 原来要求分片数恰好等于 `1+(paths-1)/files_per_shard`，按字节再切后就对不上。改为"不少于这个数、不多于文件数"，单独一个 commit；与本功能无关，是上游本来就存在的问题。
- **任务级并发：** 默认 `max_shards_per_worker=1` 时，片数增加不会让单个 Worker 同时跑更多片；收益主要是跨 Worker 分布更均匀、失败重试粒度更小。需要更高并行度时由用户调整任务级上限。

## 配置

```toml
[scheduler]
# 功能总闸。不写 = 开；写 false = 所有任务（包括显式开启的）都回退按条数切分。
# 默认为开，但任务必须显式开启 capacity_sharding 才会使用。
smart_sharding = true
# 触发下限：少于这个文件数不规划。
smart_shard_min_files = 2
# 每片目标数据量。单位按 1024 进制：K/M/G/T/P 或 KiB/MiB/GiB/TiB/PiB，
# 可以写小数（如 "10.24TiB"）。"GB"/"TB" 会被拒绝，避免 1000/1024 混淆。
smart_shard_target_bytes_per_shard = "400GiB"
# 分片数上限
smart_shard_max_shards = 2000
# 抽样条数（N <= 该值时全部纳入样本）
# 需要随命令发送的样本超过 512 KiB 时会先 shuffle 再截断；C 路径的样本不经过命令，不受此限制。
smart_shard_sample_size = 2048
# 一次抽样/测量尝试的超时；集成路径的抽样阶段也用这个值
smart_shard_measure_timeout = "60s"
```

- 不写或写 0 使用默认值；非法值拒绝启动：负数、无法解析或不为正的容量/超时/样本量。
- **移除** `smart_shard_max_files` 和 `smart_shard_measure_concurrency`：前者的上限由入口决定（内联 50k、本地上传受 `maxManifestUploadBytes` 限制），后者在"一次样本命令"下没有意义。分支尚未合入，无兼容包袱。
- `smart_shard_sample_size` 增大可降低极端分布的估计误差，代价是样本 stat 时间。

## 滚动升级

- `split_manifest_plan` / `measure_source_size_v2` 是新能力。只重建 Server、沿用旧 Agent 时，集成路径不会启用；内联/本地上传需要 `measure_source_size_v2`，旧 Agent 没有，会记 `failed_measure` 并回退。
- D 路径依赖 `MeasureSourceSize.manifest_fs` 和 `sample_only`；旧 Agent 不支持时按默认切分，不影响任务。
- 旧版 `measure_source_size`（v1）即使曾部署，也不会被新 Server 选用于任何智能分片步骤；能力名不同，语义不会互相污染。
- 旧任务的 `capacity_sharding` 默认为 `false`，升级后行为不变；新建任务需要显式开启才会使用。

## 实现要点

- 迁移：`ALTER TABLE tasks ADD COLUMN capacity_sharding BOOLEAN NOT NULL DEFAULT FALSE`（含 down）；
- `internal/model/task.go`：新增 `CapacitySharding bool`；
- `internal/store`：新增列后，下面**每一处**手写列清单都要加 `capacity_sharding`，漏一处对应接口就一直返回 `false`：
  - `CreateTask` 的 INSERT；
  - `GetTask`、`ListTasks`、`ListTasksByOwner`、`ListPublicTasks`、`ListPendingTasks` 各自的 SELECT；
  - `taskSummaryColumns`（`taskLiveSummaryColumns` 和 `GetTaskSummary` 都由它派生，只改这一处）；
  - `UpdateTask` 的整行 UPDATE；
  - `scanTaskFieldsWithCount`（所有读取最后都走这里）；
  - `Memory` store 是整结构体复制（`cloneTask`），无需改；
  - 加一个 PG 往返测试：创建、`GetTask`、列表查询、`UpdateTask` 后，值都保持一致。
- API：`createSyncTaskRequest` 增加 `capacity_sharding` 并在 `buildAndCreateTask` 做创建时校验；`updateTaskRequest` 保留该字段但只用于拒绝（400），`humaUpdateTask` 不写它；任务 JSON 通过 model 自动返回；
- `smartShardSkip`：未开启时返回 `skipped_not_opted_in`（默认不打日志）；C/D 下发规划字段前也要检查任务开关；
- Web（如需要）：创建表单复选框默认不勾选、详情页只读展示、API types、前端测试，并重打包 `cmd/server/static`；
- e2e：现有 smart-shard 用例改为创建时带 `capacity_sharding: true`；新增默认关闭用例（不传字段 → 原按条数切分）。

## 测试

- **单测：**
  - 任务开关：未设置 `capacity_sharding` 的 file_list 任务不规划（默认不记日志）；显式开启才规划；全局 `smart_sharding=false` 压过任务开启，且只有任务已开启时记 `disabled`；
  - PG store 往返：创建、`GetTask`、列表查询、`UpdateTask` 后 `capacity_sharding` 一致（防止漏改某处手写列清单）；
  - 分片公式（目标容量、`max_shards`、`N` 的边界；不考虑倾斜），公式实现放在 `agentcontract`；
  - 抽样：`N <= K` 时全部纳入样本；A/B/D 仅在样本不超过 512 KiB 时精确，C 总是精确（样本不过命令）；蓄水池抽样的均匀性与固定种子可复现；周期性的大文件不会被步长共振（统一使用蓄水池）；
  - 种子来源：内联/本地上传用 `taskID + ProgressEpoch`，远端清单用 `taskID + ManifestVersion`；
  - 均值分母：缺失、非普通文件按 0；目录按入口区分（远端清单 0 正确 / 内联上传低估）；`dirs=` 在本地源记录实际条数、远端源记 unknown；可读比例 <50% 才判定健康检查失败；
  - 样本超 512 KiB 时 shuffle 截断；截断后少于 64 条记 `failed_measure` 并回退（不能靠更小的 K 重抽扩大样本）；
  - 四种路径 A–D 的接入与兜底：A/B 的 stat 重试、D 的"采样(不 stat) + stat"两步及各自失败语义、C 的集成、没有源可达 Worker 时的回退；
  - 本地上传：两遍扫描，第一遍只统计/抽样、不建分片；
  - 集成路径第一遍不发 `manifest_shard_written`；规划失败/超时使用请求默认值继续切分；
  - `sample_only` 返回 N + 样本路径且不 stat；
  - `commandScopedContext`：Server 超时后 Agent 的 lstat/lsf 被取消；
  - 能力协商：没有 `split_manifest_plan` / `measure_source_size_v2` 的 Worker 不会收到规划字段或新语义请求，按默认切分；只声明旧 `measure_source_size` 的 v1 Agent 不会被选中；
  - 配置解析与校验（`"10.24TiB"` 可解析、`"400GB"` 被拒绝）。
- **e2e：**
  - 默认关闭：同样的 file_list 任务不传 `capacity_sharding` 时按原条数切分，没有 `planned` 日志；
  - 稀疏文件构造 600 × 8 GiB = 4.8 TiB，dry_run，且创建时显式 `capacity_sharding=true`：内联、本地上传、远端清单三条入口，断言每片 50 个文件、至少 12 片、覆盖全部文件、不持久化；
  - 少量超大文件（如 100 × 1 TiB）不再被下限挡住，能分成多片；
  - 大量小文件 / 不足一片、用户显式 `files_per_shard` 两种回退；
  - 远端清单 >4 MiB：验证只下载一次（C 路径）且抽样不受 RPC 分块限制；
  - 样本 stat 的失败重试与最终回退（可用可控的 fake worker 或单测覆盖；D 路径的跨 Worker 分工以单测为主）。

## 需要实测

- 2048 条样本的 stat 时间取决于后端：本地 `Lstat` 是毫秒级；S3 和高延迟 SFTP 上 `lsf --files-from-raw --no-traverse` 是否并发、每条多快还不确定。默认 `K=2048` 和 `smart_shard_measure_timeout=60s` 是暂定值，建议先在 S3 和 lakeforge 一类 SFTP 源上各跑一次再定。
- C（以及 D 的本地复用）下"清单只下载一次"的收益，也应在真实远端上确认。

## 后续

1. **扫描清单 / list-first 按字节封 part（优先级最高）**：这两条路径本来就用 `lsf -R` 列举，输出改成 `--format ps` 几乎没有额外成本；Agent 写 part 时累计字节到目标值封口，天然支持大小倾斜，覆盖的正是数据量最大的入口。可把 `PlanFilesPerShard` 之外的"按字节装箱"实现在这一层。
2. **内联清单条带化**：第 `i` 条进第 `i mod S` 片，不需要文件大小就能打散连续的大文件；代价是每个分片的路径分散到更多目录，需要先验证 rclone 对分散 IncludeRule 的目录剪枝效果。
3. **严格按大小装箱**：保留每个文件的大小并做装箱，需要改 `SplitManifest` 的输入形态（每片一个条目列表），是另一个量级的改动。
4. **按重试成本校准 T**：400 GiB 是经验值；分片越大，单片失败重试要重拷的数据越多。等生产数据出来后，用实际重试率和吞吐校准 `T`。