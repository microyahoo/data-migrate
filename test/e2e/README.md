# DataFlux E2E 测试用例文档

本文件描述 `test/e2e` 下的端到端测试：它们按真实用户流程编排
`region → remote → worker → task`，针对真实 HTTP API 和真实数据搬运做断言。

> 维护约定：**新增/修改用例时同步更新本文档**。每个用例一节，写清
> 目的、前置、输入、步骤、期望值。

---

## 1. 如何运行

| 场景 | 命令 |
| --- | --- |
| 本地跑全部 E2E | `make test-local-e2e` |
| 直接跑 | `RUN_E2E=true go test ./test/e2e/... -v` |
| 默认（跳过 E2E） | `go test ./...`（未设 `RUN_E2E` 时自动 `t.Skip`） |
| 只跑单个用例 | `RUN_E2E=true go test ./test/e2e/... -run TestE2ESuite/TestSameRegionCopy -v` |
| 只测比对 helper 本身（不需要 E2E 环境） | `go test ./test/e2e/ -run TestDiffTree -v` |
| 调试时保留临时目录 | `KEEP_E2E_TEMP=true make test-local-e2e` |

> `KEEP_E2E_TEMP` 默认 false：套件跑完会删除 `/tmp/dataflux-test-*`（server/agent
> 日志、二进制、agent 数据）和 `/tmp/e2e-*`（挂载目录）。排查失败用例时设为 `true`，
> 结束后这些目录会保留，路径会打印在测试日志里。手动清理用 `make test-clean`。

**依赖（SetupSuite 会 preflight 检查，缺失直接报全并终止）：**

- PostgreSQL：默认 `postgres://dataflux:dataflux123@localhost:5432/dataflux_test`，
  可用 `DATAFLUX_PG_DSN` 覆盖。
- SFTP 免密：worker 间跨 region 经 SFTP，默认 `root@127.0.0.1` + `~/.ssh/id_rsa`，
  可用 `E2E_SFTP_HOST / E2E_SFTP_USER / E2E_SFTP_PORT / E2E_SFTP_KEY_FILE` 覆盖。
- go 工具链：编译 server/agent 二进制。
- rclone：测试自动下载（与 CI/生产同版本），不依赖机器预装。

---

## 2. 测试拓扑（SetupSuite / setupTopology）

每轮测试开始前，`SetupSuite` 会：

1. **清空业务表**（Reset）：workers/regions/remotes/tasks/shards 等全部 TRUNCATE，
   保证从干净状态开始（这些数据持久化在 PG，不清会累积上一轮残留）。
2. 启动 server。
3. **按真实流程搭拓扑**（setupTopology）：

```
region-a (e2e_region_a)                region-b (e2e_region_b)
  └─ worker-a (e2e-worker-a)             └─ worker-b (e2e-worker-b)
       挂载点 mountA, mountA2                 挂载点 mountB
       remote e2e_fs_a (local+sftp)          remote e2e_fs_b (local+sftp)
       dm_region=e2e_region_a                dm_region=e2e_region_b
```

- 两个 region，各一个 worker，worker 上报对应 region。
- region-a 有**两个挂载点** mountA / mountA2（用于验证同 region 跨挂载点拷贝）。
- 每个 region 一个开启 SFTP 的 local remote；两个 remote 的 `dm_region` 不同，
  这样 `e2e_fs_a:... → e2e_fs_b:...` 的任务才是**真正的跨 region**（经 SFTP），
  而非共用一个 remote 被判成本地直搬。
- 搭完等两个 worker 都 `online` 且 `healthy`。

**供用例引用的字段/常量：**

| 名称 | 含义 |
| --- | --- |
| `s.workerA` / `s.workerB` | 两个 worker 的 ID |
| `s.mountA` / `s.mountA2` | region-a 的两个挂载点绝对路径 |
| `s.mountB` | region-b 的挂载点绝对路径 |
| `remoteA` / `remoteB` | 两个 remote 名（`e2e_fs_a` / `e2e_fs_b`） |
| `regionACode` / `regionBCode` | 两个 region code |

**task 的 fs 写法**：`remoteName:/绝对路径`，例如 `remoteA + ":" + srcDir`。
region 由该 remote 的 `dm_region` 间接决定。

---

## 3. 公共断言 helper（assert_test.go / tasks_test.go）

| helper | 作用 | 期望 |
| --- | --- | --- |
| `writeTree(dir, files)` | 在 dir 下写入 `相对路径→内容` 的文件树（含子目录） | 文件写入成功 |
| `assertTree(dir, files)` | 校验 dir 下每个文件存在且内容逐一匹配 | 每个文件内容 == 期望 |
| `findShardAssignments(taskID)` | 从 server 日志解析该 task **全部**分片分配（按 shard ID 去重、取最新一次） | 至少 1 个分片 |
| `assertAllShardsLocal(taskID)` | 断言**每个**分片 `transfer_mode=direct_local` 且两端都是裸绝对路径 | 全部本地直搬 |
| `assertAllShardsSFTP(taskID)` | 断言**每个**分片 `transfer_mode != direct_local` 且恰有一端是 `remote:path`（经 SFTP） | 全部经 SFTP 桥接 |
| `assertAllShardsPinnedTo(taskID, worker)` | 断言**每个**分片的 worker（日志 + DB 两个来源）都是指定 worker | 全部 pin 到该 worker |
| `assertShardsConsistent(taskID)` | 三方交叉验证：日志分片数 == DB 分片数 == `task.ShardsTotal`，且 DB 中每个分片 `status=succeeded` | 三方一致 + 全部成功 |
| `assertTransferStats(taskID, files)` | 期望文件数 = `len(files)`，期望字节数 = 内容长度之和；同时校验 `task.FilesDone/BytesDone`（finalize 求和）、`task.ShardFilesDone/ShardBytesDone`（reconcile 聚合）、DB 各分片 `files_done/bytes_done` 之和。读到 `completed` 后只取一次、不等待：server finalize 先刷新聚合计数再写终态 | 三个来源都等于期望值 |
| `scanDir(dir)` / `sumSizes(m)` | 实际遍历 dir 下的普通文件，得到 相对路径→大小；求文件数与总字节数（dir 不存在视为空） | — |
| `assertDestMatches(dir, files)` | 遍历 dir 实际落盘结果，经 `diffTree` 与 files 逐项比对：文件数、总字节数、文件集合（不缺不多，不允许符号链接等非普通文件）、每个文件大小、内容逐字节；所有不一致项一次性列出（内容不同时给出首个不同字节偏移和两边 sha256） | 完全匹配，任一项不符即失败 |
| `assertCopied(taskID, dir, files)` | `assertDestMatches`（目标端实际 == 期望）+ `assertTransferStats`（任务汇报 == 期望），两者都通过即三方一致 | 期望 == 目标端实际 == 任务汇报 |
| `assertAbsent(dir, rels...)`（manifest_test.go） | 每个相对路径都不存在 | 清单外条目未被搬运 |
| `waitCompleted(taskID, timeout)`（manifest_test.go） | 等 `completed`，失败时报出 `status`/`last_error`；返回最终 task | 任务完成 |
| `manifestSourceTree()` / `pick(tree, rels...)` | 清单用例共用的 9 文件源树（根散文件 + `d1`/`d2`/`d2/sub`/`d3`）及子集挑选 | — |

> 分片相关断言应在 task 到达终态（`completed`）后调用，此时日志定稿、分片齐全。
>
> **所有搬数据的用例都做三方核对：期望（用例写入）== 目标端实际（遍历落盘）==
> 任务汇报（task/分片计数）**，文件数与字节数都要对上。目标端在用例开始时为空的用
> `assertCopied`；目标端有预置文件或不该落地数据的（skip、dry_run）分别调用
> `assertDestMatches`（目标端全量）和 `assertTransferStats`（只计本次真正传输的文件）。

---

## 4. 用例清单总览

| # | 用例 | 类型 | 一句话 |
| --- | --- | --- | --- |
| 1 | TestServerHealthy | 拓扑 | 两 worker online + healthy |
| 2 | TestSameRegionAndSameMountpointCopy | 数据面 | 同 region 同挂载点拷贝（direct_local） |
| 3 | TestSameRegionCopy | 数据面 | 同 region 跨挂载点拷贝（direct_local） |
| 4 | TestCrossRegionCopy | 数据面 | 跨 region 拷贝（SFTP） |
| 5 | TestMultiFileNestedCopy | 数据面 | 同 region 多文件 + 嵌套目录 |
| 6 | TestMultiFileNestedCopyCrossRegion | 数据面 | 跨 region 多文件 + 嵌套目录（SFTP） |
| 7 | TestTaskListAndGet | API | 列表/查询 |
| 8 | TestCancelTask | API | 取消任务 |
| 9 | TestInsightTask | 特性 | insight 统计文件数 + 字节数 |
| 10 | TestConflictPolicySkip | 特性 | skip 不覆盖已存在文件 |
| 11 | TestPinnedWorkers | 调度 | 分片只分配给指定 worker |
| 12 | TestDryRun | 特性 | 模拟不搬数据 |
| 13 | TestMountPointChangeRejectsStalePath | 校验 | 挂载点变更后旧路径任务被拒（创建 + 重跑） |
| 14 | TestFileListInline | 清单 | 内联 file_list 只搬清单文件 |
| 15 | TestFileListAbsoluteAndDuplicatePaths | 清单 | 绝对/相对/重复/空白条目归一化去重 |
| 16 | TestFileListRejectsPathOutsideSource | 清单 | 源目录外的绝对路径创建即 400 |
| 17 | TestFileListFilesPerShard | 清单 | `files_per_shard` 控制分片数 |
| 18 | TestFileListMissingEntry | 清单 | 清单含不存在条目，任务仍完成 |
| 19 | TestFileListCrossRegion | 清单 | 跨 region file_list（SFTP） |
| 20 | TestDirListInline | 清单 | 内联 dir_list 递归搬清单目录（含子目录） |
| 21 | TestDirListDirsPerShard | 清单 | `dirs_per_shard` 合并目录分片 |
| 22 | TestDirListCrossRegion | 清单 | 跨 region dir_list（SFTP） |
| 23 | TestManifestUploadFileList | 清单 | manifest_mode 上传 file_list 清单 |
| 24 | TestManifestUploadDirList | 清单 | manifest_mode 上传 dir_list 清单 |
| 25 | TestManifestUploadCrossRegion | 清单 | 上传清单 + 跨 region（SFTP） |
| 26 | TestManifestValidation | 清单 | 清单参数校验（400/409/空清单 failed） |
| 27 | TestBinaryPayloadCopy | 数据面 | 同 region 二进制/空文件/MiB 级文件逐字节一致 |
| 28 | TestBinaryPayloadCopyCrossRegion | 数据面 | 跨 region（SFTP）同上 |
| 29 | TestSymlinkSkippedByDefault | 特性 | 默认忽略符号链接，不落地也不计数 |
| 30 | TestSymlinkLinks | 特性 | `links` 本地直搬还原符号链接 |
| 31 | TestSymlinkLinksRejectsCrossRegion | 校验 | 跨 region 设置 links 被 400 拒绝 |
| 32 | TestConflictPolicyOverwrite | 特性 | overwrite 无条件重传覆盖 |
| 33 | TestConflictPolicyNewest | 特性 | newest 只在源端 mtime 更新时覆盖 |
| 34 | TestConflictPolicyChecksum | 特性 | checksum 按内容校验和覆盖 |
| 35 | TestMinAgeDays | 特性 | 只拷贝 mtime 早于 N 天的文件 |
| 36 | TestSymlinkLinksRootOnlySymlinks | 特性 | 源根目录只有链接时仍能生成分片（WithLinks） |
| 37 | TestSymlinkLinksToDirectory | 特性 | 指向目录的链接还原为链接，不展开 |
| 38 | TestSymlinkLinksDirList | 特性 | 显式 dir_list 下链接仍按 `.rclonelink` 匹配并还原 |
| 39 | TestSymlinkLinksReplacesDest | 特性 | 目标端已有同名文件/链接被替换 |
| 40 | TestSymlinkLinksRejectsInsight | 校验 | insight 任务设置 links 被 400 拒绝 |
| 41 | TestSymlinkLinksDanglingDirList | 特性 | links + dir_list 下悬空链接原样还原 |
| 42 | TestSymlinkLinksSkipPolicy | 特性 | links 与 conflict_policy=skip 共存 |
| 43 | TestSymlinkLinksMinAge | 特性 | links 与 min_age_days 共存 |
| 44 | TestSymlinkLinksDeepNesting | 特性 | 6 层深目录里的链接被还原 |
| 45 | TestSymlinkLinksUnicodeNames | 特性 | 中文/空格文件名与链接名原样落地 |
| 46 | TestSymlinkLinksManyShards | 特性 | 多分片下每个链接都还原 |
| 47 | TestSymlinkLinksFileList | 特性 | links + file_list 选中链接（已知缺陷，Skip） |
| 48 | TestSymlinkLinksManifestFileList | 特性 | links + manifest 选中链接（已知缺陷，Skip） |
| 49 | TestTaskDeleteCompleted | 生命周期 | 删除已完成任务，数据保留 |
| 50 | TestTaskDeleteRunning | 生命周期 | 删除运行中任务 |
| 51 | TestTaskDeleteIdempotent | 生命周期 | 重复删除不报 500 |
| 52 | TestTaskDeleteKeepsOtherTasks | 生命周期 | 删除一个任务不影响邻近任务 |
| 53 | TestTaskPatchSchedule | 生命周期 | PATCH 设置 cron，next_run_at 被填充 |
| 54 | TestTaskPatchRejectsInvalidCron | 校验 | 非法 cron → 400 且不落库 |
| 55 | TestTaskPatchPriorityOnCompleted | 校验 | 终态任务改优先级 → 409 |
| 56 | TestTaskScanRerun | 生命周期 | 连续重跑，计数不累加 |
| 57 | TestTaskScanRejectsImporting | 校验 | importing 状态重跑 → 409 |
| 58 | TestTaskStopCompleted | 校验 | 已完成任务 stop → 409 |
| 59 | TestTaskShareToken | 生命周期 | 签发/轮换分享 token 并可读 |
| 60 | TestTaskVisibilityPublish | 生命周期 | 发布/取消发布翻转 is_public |
| 61 | TestTaskVisibilityRejectsInsight | 校验 | insight 任务不可发布 → 400 |
| 62 | TestTaskQueryAndStats | 查询 | 列表过滤与 stats 汇总 |
| 63 | TestShardRetryAfterFailure | 生命周期 | 失败分片修复后重试成功 |
| 64 | TestShardRetryRejectsHealthy | 校验 | 非失败分片重试 → 409 |
| 65 | TestValidateMissingRequired | 校验 | 缺必填字段 → 400 |
| 66 | TestValidateTransfersCheckers | 校验 | transfers/checkers 上下界 |
| 67 | TestValidateManifestCombos | 校验 | manifest_mode 组合约束 |
| 68 | TestValidateDiffPrecheck | 校验 | diff_precheck 依赖约束 |
| 69 | TestValidateScheduleCombos | 校验 | cron/delay_hours 互斥与上限 |
| 70 | TestValidatePinnedWorkers | 校验 | pinned worker 必须存在在线 |
| 71 | TestValidateInlineFilterLimits | 校验 | 内联清单长度/范围限制 |
| 72 | TestValidateLinksCombos | 校验 | links 只允许 direct_local |
| 73 | TestCreateWithoutShardLimitUsesDefaultOne | 调度 | 建单不传分片上限 → 默认 1 |
| 74 | TestPatchShardLimitRejectedAboveRoleCeiling | 校验 | PATCH 超过角色/硬上限 → 400 且不落库 |
| 75 | TestPatchTransfersRejectsOutOfRange | 校验 | PATCH `transfers` 0/65/-1 → 400 |
| 76 | TestPatchTransfersAppliesToSubsequentShards | 调度 | PATCH `transfers` 对新派发分片生效 |
| 77 | TestDefaultLimitSameRegionStaysLocal | 调度 | 默认 limit=1 时同 region 任务只走 direct_local |
| 78 | TestDefaultLimitCrossRegionNeverRemote | 调度 | 默认 limit=1 时跨 region 恰一端 SFTP |
| 79 | TestGlobalCapSameRegionWaitsInsteadOfCrossRegion | 调度 | Worker 达到全局上限时分片等待而非跨 region |
| 80 | TestSameRegionWorkerDrainedWaitsInsteadOfRemote | 调度 | 同 region Worker 被 drain → 等待并提示 region |
| 81 | TestCrossRegionDestinationDrainedUsesSourceLocal | 调度 | 目标 region 不可调度 → 全部 source_local |
| 82 | TestSameRegionTwoWorkersSpreadShards | 调度 | 同 region 两个 Worker 分摊分片 |
| 83 | TestPatchedUncappedTaskRunsShardsConcurrently | 调度 | PATCH 0（uncapped）并发跑分片 |
| 84 | TestScanRootFilesUseFilesFromRaw | 数据面 | 根散文件走 `--files-from-raw`，目录分片不标记 |
| 85 | TestKnownFilesSpillScale | 数据面（opt-in） | 10 万根文件规模化 files-from |
| 86 | TestFsStatProbesPaths | 校验 | 路径探测三态、越界 400、跨 region SFTP 兜底 |
| 87 | TestFsBrowseMissingDirectoryReturns404 | 校验 | 目录浏览器打开不存在目录 → 404 directory_not_found |
| 88 | TestSftpChecksumWithHashcheckDisabled | 特性 | 远端 disable_hashcheck=true 时 checksum 仍真正生效 |
| 89 | TestSftpChecksumWithDestinationSftp | 特性 | 目标端是 SFTP 时也恢复 hash 能力（source_local） |
| 90 | TestSftpChecksumLeavesOtherPoliciesAlone | 特性 | 非 checksum 策略不添加 override、不探测 hash |
| 91 | TestRetryFailedShardsCoversWholeTask | 生命周期 | 一次重试整个任务的失败分片（跨页） |
| 92 | TestS3RemoteChunkSize | 特性 | S3 远端 chunk_size 默认 64Mi、按 Mi 调整、非法拒绝、关闭/重开，且 Worker 实际生效 |
| 93 | TestListFirstFailedRescanRelistsSelection | 清单 | list-first 列举失败 0 分片后修正清单重扫，重新列举并完成拷贝 |
| 94 | TestDiffPrecheckCopiesOnlySourceOnlyFiles | 特性 | diff_precheck 只复制源端独有文件，目标端已有文件保持不变 |
| 95 | TestLandingTaskDefaultPriorityAndS3Copy | 特性 | landing 新建默认低优先级；有 S3 时验证本地 → S3 搬运 |

> **已知 Skip 用例**：47 与 48 当前以 `t.Skip` 标记。它们覆盖"显式清单选中符号链接"，
> 在 `development` 上会静默跳过（任务报 completed 但链接未拷贝）。修复在 `it` 分支的
> 78ecb80，合并后删掉 Skip 即可生效。
>
> **认证环境**：e2e 以 `DATAFLUX_AUTH_DISABLED=true` 运行，所有请求被注入管理员身份，
> 因此"非 owner"场景（share token 被拒绝、public 任务的 read_only、响应里抹掉 token）
> 无法在此环境中验证；这些由 `internal/api` 的单元测试覆盖。
>
> **未覆盖的校验分支**：insight 任务 + `diff_precheck` 期望返回 400
> `diff_precheck requires a sync task`，但 `createInsightTaskRequest` 没有该字段，
> huma 先以 422 拒绝未知属性，服务端这条校验从该入口不可达，属于服务端缺陷。

`TestDiffTree`（assert_diff_test.go）是普通单元测试，不属于 suite：验证 `diffTree` 对
缺文件、多文件、大小不同、同大小内容不同、截断、改名、符号链接、目录不存在都能报出差异，
完全一致时不报。

---

## 5. 用例详情

### 1. TestServerHealthy

- **目的**：验证真实拓扑搭建成功——两个 worker 都在线且健康。
- **前置**：拓扑已搭好。
- **步骤**：`ListWorkers`。
- **期望值**：
  - worker 数量 == 2
  - worker-a / worker-b 都存在，`Status=online`，`HealthState=healthy`
  - region 分别为 `e2e_region_a` / `e2e_region_b`

### 2. TestSameRegionAndSameMountpointCopy

- **目的**：同 region、**同一挂载点内**的本地直搬。
- **输入**：
  - 源 `mountA/same-region-same-mountpoint-src/data.txt`，内容 `"same-region same-mountpoint payload\n"`
  - 目标 `mountA/same-region-same-mountpoint-dst/`
  - 两端都用 `remoteA`
- **步骤**：创建 sync task → 等 `completed`。
- **期望值**：
  - 任务到达 `completed`
  - `assertShardsConsistent`：分片数 日志==DB==ShardsTotal，全部 `succeeded`
  - `assertAllShardsLocal`：每个分片 `direct_local`，两端裸路径
  - 目标 `data.txt` 内容 == 源内容
  - `assertCopied`：目标端实际与汇报均为 1 个文件 / 36 字节

### 3. TestSameRegionCopy

- **目的**：同 region、**两个不同挂载点之间**（mountA→mountA2）的本地直搬。
- **输入**：
  - 源 `mountA/same-region-src/data.txt`，内容 `"same-region payload\n"`
  - 目标 `mountA2/same-region-dst/`
  - 两端都用 `remoteA`（该 remote 覆盖 mountA 和 mountA2）
- **步骤**：创建 sync task → 等 `completed`。
- **期望值**：
  - 任务 `completed`
  - 分片三方一致 + 全 `succeeded`
  - 每个分片 `direct_local`（同 region worker 两个挂载点都能本地访问）
  - 目标文件内容 == 源内容
  - `assertCopied`：目标端实际与汇报均为 1 个文件 / 源内容字节数

### 4. TestCrossRegionCopy

- **目的**：跨 region 搬运必须经 SFTP 桥接，而非本地直搬。
- **输入**：
  - 源 `mountA/cross-region-src/data.txt`（region-a，用 `remoteA`），内容 `"cross-region payload via sftp\n"`
  - 目标 `mountB/cross-region-dst/`（region-b，用 `remoteB`）
- **步骤**：创建 sync task → 等 `completed`。
- **期望值**：
  - 任务 `completed`
  - 分片三方一致 + 全 `succeeded`
  - `assertAllShardsSFTP`：每个分片 `transfer_mode != direct_local`，恰有一端是
    `remote:path`（一端 worker 本地、另一端经 SFTP）
  - 目标文件内容 == 源内容
  - `assertCopied`：目标端实际与汇报均为 1 个文件 / 源内容字节数

### 5. TestMultiFileNestedCopy

- **目的**：同 region 多文件 + 嵌套子目录完整拷贝（验证目录树，非单文件）。
- **输入**（源 `mountA/nested-src/`，目标 `mountA2/nested-dst/`，均用 `remoteA`）：
  | 相对路径 | 内容 |
  | --- | --- |
  | `a.txt` | `"root file a\n"` |
  | `b.txt` | `"root file b\n"` |
  | `sub/c.txt` | `"nested c\n"` |
  | `sub/deep/d.txt` | `"deeply nested d\n"` |
  | `sub/deep/e.json` | `{"k":"v"}` |
- **步骤**：创建 sync task → 等 `completed`。
- **期望值**：
  - 任务 `completed`
  - 分片三方一致 + 全 `succeeded`
  - 每个分片 `direct_local`
  - `assertCopied`：目标下恰好 5 个文件（含两层嵌套）且内容逐一匹配；目标端实际与汇报均为 5 个文件 / 58 字节

### 6. TestMultiFileNestedCopyCrossRegion

- **目的**：跨 region 多文件 + 嵌套目录经 SFTP 完整拷贝（每个分片都要走 SFTP）。
- **输入**：同用例 5 的文件树；源 `mountA/nested-xr-src/`（`remoteA`，region-a），
  目标 `mountB/nested-xr-dst/`（`remoteB`，region-b）。
- **步骤**：创建 sync task → 等 `completed`。
- **期望值**：
  - 任务 `completed`
  - 分片三方一致 + 全 `succeeded`
  - `assertAllShardsSFTP`：**每个**分片都经 SFTP（多文件会切成多个分片，不是只看第一个）
  - `assertCopied`：目标恰好 5 个文件且内容逐一匹配；目标端实际与汇报均为 5 个文件 / 58 字节

### 7. TestTaskListAndGet

- **目的**：task 列表与查询接口。
- **输入**：建 3 个 sync task（`e2e-list-0/1/2`），源同一目录、目标各不同。
- **步骤**：逐个创建 → 每建一个立即 `GetTask` → 最后 `ListTasks`。
- **期望值**：
  - `GetTask` 返回的 `ID` / `Name` / `SourceFS` / `DestinationFS` 与创建时一致
  - `ListTasks` 结果包含全部 3 个创建的 task（按 ID 匹配，found == 3）
  - 3 个任务都等到 `completed`，每个分片三方一致 + 全 `direct_local`；
    各自目标 `listget-dst-{i}` 上 `assertCopied`：1 个文件 / 2 字节

### 8. TestCancelTask

- **目的**：取消任务并到达终态。
- **输入**：源放 20 个文件（`f00.txt`~`f19.txt`），让任务有机会处于运行态。
- **步骤**：创建 task → 立即 `CancelTask`（`POST /api/tasks/{id}/stop`）→ 等终态。
- **期望值**：
  - 停止请求成功
  - 任务最终到达 `canceled`（中间可能短暂 `canceling`）

### 9. TestInsightTask

- **目的**：insight 任务只分析源端、不搬数据，统计文件数与字节数。
- **输入**（源 `mountA/insight-src/`，用 `remoteA`，**无目标端**）：
  | 相对路径 | 内容 | 字节 |
  | --- | --- | --- |
  | `a.txt` | `"aaaa"` | 4 |
  | `b.txt` | `"bbbbbb"` | 6 |
  | `sub/c.txt` | `"cccccccccc"` | 10 |
- **步骤**：创建 insight task → 等 `completed` → `GetInsightRuns` 读运行历史。
- **期望值**：
  - 创建返回 `TaskType=insight`；任务 `completed`；分片三方一致
  - 期望值取自源端实际遍历（`scanDir`），并先用 `assertDestMatches` 核对源端确为写入的 3 个文件
  - 运行历史累计 `FilesDone` == 源端实际文件数（3）
  - 运行历史累计 `BytesDone` == 源端实际字节数（20）

### 10. TestConflictPolicySkip

- **目的**：`conflict_policy=skip` 时，目标已存在的同名文件不被覆盖。
- **输入**：
  - 源 `skip-src/`：`existing.txt="SOURCE content\n"`、`new.txt="brand new\n"`
  - 目标 `skip-dst/` 预置：`existing.txt="DEST original\n"`（内容与源不同）
- **步骤**：创建 sync task（`ConflictPolicy=skip`）→ 等 `completed`。
- **期望值**：
  - 创建返回 `ConflictPolicy=skip`；分片三方一致 + 全 `direct_local`
  - `assertDestMatches`：目标端实际恰好 2 个文件 / 24 字节——`existing.txt` 保持
    `"DEST original\n"`（**未被覆盖**），`new.txt` == `"brand new\n"`
  - `assertTransferStats`：汇报只计 `new.txt`，1 个文件 / 10 字节（被 skip 的文件不计入）

### 11. TestPinnedWorkers

- **目的**：`pinned_workers` 时分片只分配给指定 worker。
- **输入**：多文件 + 子目录（`f0.txt`/`f1.txt`/`sub/f2.txt`/`sub/f3.txt`），
  确保切成多个分片；`PinnedWorkers=[workerA]`。
- **步骤**：创建 sync task → 等 `completed`。
- **期望值**：
  - 创建返回 `PinnedWorkers=[workerA]`；任务 `completed`；分片三方一致 + 全 `direct_local`
  - `assertAllShardsPinnedTo(workerA)`：**每个**分片的 worker（日志 + DB）都是 workerA
  - `assertCopied`：目标端实际与汇报均为 4 个文件 / 40 字节

### 12. TestDryRun

- **目的**：`dry_run` 只模拟不真正搬数据。
- **输入**：源 `dryrun-src/f.txt="should not be copied\n"`；`DryRun=true`。
- **步骤**：创建 sync task → 等 `completed`。
- **期望值**：
  - 创建返回 `DryRun=true`；任务 `completed`；分片三方一致 + 全 `direct_local`
  - `assertDestMatches`：目标端实际 0 个文件 / 0 字节（`f.txt` **不存在**）
  - `assertTransferStats`：1 个文件 / 21 字节——rclone `--dry-run` 照常把预计传输的文件计入 stats，汇报值不是 0

### 13. TestMountPointChangeRejectsStalePath

- **目的**：remote 挂载点变更后，引用旧挂载点路径的任务应被拒（覆盖**创建**和**重跑**两条路径）。
- **前置**：独立专用 remote `e2e_mp_remote`（纯 local，不开 SFTP），初始挂载点 `oldMount`。
- **步骤与期望值**：
  1. 建任务，路径在 `oldMount` 内 → **创建成功**
  2. `UpdateRemote` 把挂载点改成 `newMount`（带重试，sync 进行中会短暂 409）→ 成功
  3. 建任务，源用旧 `oldMount` 路径 → **400 拒绝**，错误含「挂载点」
  4. 建任务，路径在 `newMount` 内 → **创建成功**
  5. 重跑 step 1 的老任务（`POST /api/tasks/{id}/scan`，其路径固化了旧挂载点）→
     **400 拒绝**，错误含「挂载点」

> 说明：挂载点校验目前覆盖**创建**（`buildAndCreateTask`）和**重跑**（`humaScanTask`）
> 两个入口，仅对**绝对路径**生效（相对路径由 remote 的 root/mount 规则解析）。
> 已 running 中的任务改挂载点不在此校验范围内。

### 27. TestBinaryPayloadCopy / 28. TestBinaryPayloadCopyCrossRegion（tasks_test.go）

- **目的**：小文本文件之外，确认二进制和边界大小的文件搬运后也完全一致。
- **输入**（`binaryPayload()`，固定随机种子可复现）：

  | 相对路径 | 内容 | 字节 |
  | --- | --- | --- |
  | `empty.bin` | 空 | 0 |
  | `one.bin` | `\x00` | 1 |
  | `all-bytes.bin` | 0x00–0xFF 全部字节值 | 256 |
  | `no-newline.txt` | 无结尾换行的文本 | 19 |
  | `big/random-1m.bin` | 伪随机 | 1 MiB |
  | `big/random-5m.bin` | 伪随机 | 5 MiB + 3 |

  27：`mountA → mountA2`（`remoteA`）；28：`mountA`（`remoteA`）→ `mountB`（`remoteB`）。
- **期望值**：先 `assertDestMatches(srcDir)` 确认源端写入无误；任务 `completed`；分片三方一致；
  27 全部 `direct_local`、28 全部经 SFTP；`assertCopied`：6 个文件，大小、内容逐字节与期望一致，
  目标端实际与任务汇报的文件数/字节数一致。

### 29–31. 符号链接（symlink_test.go）

`links` 映射到 rclone `--links`，而符号链接的落地形态取决于两端的后端类型
（以下均在 rclone v1.74 验证）。共用源树 `sampleSymlinkTree()`：普通文件 `real.txt`、
`sub/deep.txt`，外加四种符号链接——同目录相对链接 `link-to-real.txt → real.txt`、
跨目录相对链接 `sub/link-up.txt → ../real.txt`、悬空链接 `dangling.txt → does-not-exist`、
指向源目录外的绝对链接 `abs-link.txt`。

- **29. TestSymlinkSkippedByDefault**（`mountA → mountA2`，不设 `links`）：默认忽略
  符号链接。期望：任务 `completed`、`Links=false`、分片三方一致且全部 `direct_local`；
  目标端只有两个普通文件（`assertCopied`，汇报只计这 2 个文件），四种链接在目标端都不存在。
- **30. TestSymlinkLinks**（`mountA → mountA2`，`Links=true`）：两端都是本地时，
  符号链接在目标端被**还原成真正的符号链接**，`readlink` 得到的目标字符串与源端一致（含悬空
  链接和绝对链接）。期望：`Links=true`、分片全部 `direct_local`；`assertDestMatchesExceptLinks`
  核对 2 个普通文件（放行还原出来的符号链接），`assertSymlinksRestored` 核对 4 个链接；汇报计入 6 项，链接按目标字符串计字节。
- **31. TestSymlinkLinksRejectsCrossRegion**（`remoteA` → `remoteB`，`Links=true`）：
  `links` 只支持同 region 文件系统之间的同步，跨 region 任务创建时返回 400。

  用例 30 依赖扫描时带上 local 后端的 `links` 选项：普通的列目录会隐藏符号链接，根目录的链接
  进不了分片；带上后链接显示为 `<name>.rclonelink`，也就是拷贝过滤器要匹配的名字。

### 32–35. 冲突策略与文件年龄过滤（policy_test.go）

冲突策略映射到 rclone：`overwrite=--ignore-times`、`newest=--update`、
`skip=--ignore-existing`（见用例 10）、`checksum=--checksum`。32–34 共用同一布局
（`mountA → mountA2`）：`same.txt` 两端内容相同，`differ.txt` 两端内容不同但大小相同
（源 `SRC1`、目标 `DST1`），`new.txt` 只在源端。

- **32. TestConflictPolicyOverwrite**：两端 mtime 全部对齐。期望：`differ.txt` 被覆盖成
  `SRC1`；三个文件**全部**计入传输（`assertTransferStats` 计 3 个文件），包括内容没变的
  `same.txt`——overwrite 不做 size/mtime 比较。
- **33. TestConflictPolicyNewest**：`differ.txt` 目标端 mtime 比源端新，`same.txt` 源端更新。
  期望：`differ.txt` 保持 `DST1`（目标端更新不动）；只有 `new.txt` 被传输，`same.txt` 不重传。
- **34. TestConflictPolicyChecksum**：两端 mtime 全部对齐，使默认的 size+mtime 比较认为
  `differ.txt` 没变化。期望：`differ.txt` 仍被覆盖成 `SRC1`（按内容校验和判断）；`same.txt`
  内容相同不计入传输，汇报只计 `differ.txt` 和 `new.txt`。
- **35. TestMinAgeDays**（`MinAgeDays=1`）：源端 `old.txt` 的 mtime 设到 3 天前，`fresh.txt`
  保持当前时间。期望：返回的 `MinAgeDays=1`；目标端只有 `old.txt`，汇报只计这 1 个文件。
  rclone `--min-age` 按 **mtime** 过滤，与文件访问时间无关。

### 36–40. links 边界用例（symlink_test.go）

均使用 `links=true` 的同 region 本地直搬（`mountA → mountA2`），复用
`symlinkTree`/`writeSymlinkTree`/`rclonelinkFiles`/`assertSymlinksRestored` 等 helper。

- **36. TestSymlinkLinksRootOnlySymlinks**：源根目录**只有两个链接**（`only-link.txt →
  real-target`、`only-dangling → nowhere`），无普通文件和子目录。期望：`ShardsTotal=1`
  （根散文件分片）、全部 `direct_local`；目标端只有这两个链接、target 原样，无 `.rclonelink`
  残留；汇报 2 项。该用例直接覆盖扫描时的 `WithLinks`：去掉它扫描会得到 0 条目。
- **37. TestSymlinkLinksToDirectory**：`realdir/data.txt`、根 `dir-link → realdir`、
  `nested/sub-link → ../realdir`。期望：`ShardsTotal=3`（realdir/nested 两个目录分片 +
  根散文件分片）；两个链接都还原为链接、未被展开成目录；无 `.rclonelink` 残留；汇报 3 项。
- **38. TestSymlinkLinksDirList**：`filter_type=dir_list`、`filter_paths=[sel]`；`sel` 下有
  `real.txt`、`link → real.txt`、`dir-link → ../shared`，另有清单外的 `shared/`、
  `outside.txt`、`outside-link`。期望：`ShardsTotal=1`；只落地 `sel` 下的 1 个普通文件 +
  2 个还原链接；清单外条目不存在；汇报 3 项。显式 dir_list 不经过 `WithLinks`，用于验证
  `sel/**` 过滤规则能匹配 `.rclonelink` 名字。
- **39. TestSymlinkLinksReplacesDest**：源根目录链接 `link.txt → new-target`、
  `alias.txt → other-target`；目标预置普通文件 `link.txt="stale\n"` 和旧链接
  `alias.txt → old-target`；`conflict_policy=overwrite`。期望：`link.txt` 被替换为指向
  `new-target` 的链接，`alias.txt` 目标更新为 `other-target`；无 `.rclonelink` 残留；汇报 2 项。
- **40. TestSymlinkLinksRejectsInsight**：`TaskType=insight` + `links=true`（无目标端）→
  创建返回 **400**，body 含 `links`。insight 只有 source-local 计划，不属于 direct_local。

### 指定清单用例（14–26，manifest_test.go）

**共用源树** `manifestSourceTree()`，每个用例写到各自的 `<mountA>/<case>-src/`：

| 相对路径 | 内容 |
| --- | --- |
| `root.txt` | `"root file\n"` |
| `a.txt` / `b.txt` | `"file a\n"` / `"file b\n"` |
| `d1/x.txt` / `d1/deep/y.txt` | `"d1 x\n"` / `"d1 deep y\n"` |
| `d2/z.txt` | `"d2 z\n"` |
| `d2/sub/w.txt` / `d2/sub/deep.txt` | `"d2 sub w\n"` / `"d2 sub deep\n"` |
| `d3/v.txt` | `"d3 v\n"` |

源树始终比清单大，数据断言统一用 `assertCopied`：目标端**恰好**是清单选中的文件，
清单外的一个都不出现，并且期望 == 目标端实际 == 任务汇报（文件数/字节数）。同 region 用例目标在 `mountA2`，跨 region 用例目标在 `mountB`。

### 14. TestFileListInline

- **输入**：`filter_type=file_list`，`filter_paths=[a.txt, d1/deep/y.txt, d2/sub/w.txt]`。
- **期望值**：`completed`；返回的 `FilterType=file_list`；分片三方一致 + 全 `direct_local`；
  目标只有这 3 个文件；`root.txt`/`b.txt`/`d1/x.txt`/`d2/z.txt`/`d2/sub/deep.txt`/`d3` 不存在。

### 15. TestFileListAbsoluteAndDuplicatePaths

- **输入**：`filter_paths` 为 `<src>/b.txt`（绝对）、`b.txt`（重复）、`"  d2/z.txt  "`、`""`、`<src>/d3/v.txt`。
- **期望值**：
  - 返回的 `FilterType=file_list`
  - `GetFilterPaths` 读回 server 存下的清单 == `[b.txt, d2/z.txt, d3/v.txt]`
    （绝对路径相对化、去空白、去重、丢空行，保持首次出现顺序）
  - `completed`；`ShardsTotal == 1`；分片三方一致 + 全 `direct_local`
  - 目标恰好 `b.txt`/`d2/z.txt`/`d3/v.txt`；`root.txt`/`a.txt`/`d1`/`d2/sub` 不存在

### 16. TestFileListRejectsPathOutsideSource

- **输入**：`filter_paths=[a.txt, <mountA>/other-dir/x.txt]`（第二条不在源目录下）。
- **期望值**：创建返回 **400**，body 含 `not under the source directory`。

### 17. TestFileListFilesPerShard

- **输入**：5 个文件（`a.txt`/`b.txt`/`root.txt`/`d1/x.txt`/`d3/v.txt`），`files_per_shard=2`。
- **期望值**：`FilterType=file_list`；`ShardsTotal == 3`；分片三方一致 + 全 `direct_local`；
  目标恰好这 5 个文件；`d1/deep`/`d2` 不存在。

### 18. TestFileListMissingEntry

- **输入**：`filter_paths=[a.txt, not-exist.txt, d1/nope/ghost.txt]`（后两条源端不存在）。
- **期望值**：`FilterType=file_list`；任务仍 `completed`；`ShardsTotal == 1`；分片三方一致 + 全 `direct_local`；
  目标只有 `a.txt`；不存在的条目不留下文件或空目录（`not-exist.txt`/`d1` 不存在），
  清单外的 `root.txt`/`b.txt`/`d2`/`d3` 不存在。

### 19. TestFileListCrossRegion

- **输入**：源 `remoteA`（region-a），目标 `remoteB:<mountB>/...`（region-b）；
  `filter_paths=[b.txt, d2/sub/deep.txt, d3/v.txt]`，`files_per_shard=2`。
- **期望值**：`FilterType=file_list`；`ShardsTotal == 2`；分片三方一致；`assertAllShardsSFTP`；
  目标恰好这 3 个文件；`root.txt`/`a.txt`/`d1`/`d2/z.txt`/`d2/sub/w.txt` 不存在。

### 20. TestDirListInline

- **输入**：`filter_type=dir_list`，`filter_paths=[d1, d2/sub]`（含只选子目录）。
- **期望值**：`FilterType=dir_list`；`ShardsTotal == 2`（默认每目录一片）；分片三方一致 + 全 `direct_local`；
  目标恰好 `d1/x.txt`/`d1/deep/y.txt`/`d2/sub/w.txt`/`d2/sub/deep.txt`（递归）；
  `root.txt`/`a.txt`/`d2/z.txt`/`d3` 不存在。

### 21. TestDirListDirsPerShard

- **输入**：`filter_paths=[d1, d2, d3]`，`dirs_per_shard=2`。
- **期望值**：`FilterType=dir_list`；`ShardsTotal == 2`；分片三方一致 + 全 `direct_local`；
  目标恰好三个目录下的 6 个文件；根散文件不存在。

### 22. TestDirListCrossRegion

- **输入**：源 region-a、目标 region-b，`filter_paths=[d1, d3]`。
- **期望值**：`FilterType=dir_list`；`ShardsTotal == 2`；分片三方一致；`assertAllShardsSFTP`；
  目标恰好 `d1/x.txt`/`d1/deep/y.txt`/`d3/v.txt`；`root.txt`/`a.txt`/`b.txt`/`d2` 不存在。

### 23. TestManifestUploadFileList

- **输入**：建任务 `filter_type=file_list` + `manifest_mode=true` + `files_per_shard=2`，然后
  `UploadPathsFile(list_type=file_list, list.txt)`，清单内容：
  ```
  # 注释行会被忽略
  a.txt

  <src>/d1/deep/y.txt          ← 源目录下的绝对路径
  <mountA>/elsewhere/skip.txt  ← 源目录外，跳过
  d2/sub/w.txt
  ```
- **期望值**：
  - 创建返回 `status=importing`、`ManifestMode=true`；上传返回 **202**
  - 任务 `completed`；`FilterType=file_list`；`ManifestLines == 3`；`ManifestFileName == "list.txt"`；`ShardsTotal == 2`
  - 分片三方一致 + 全 `direct_local`；目标恰好 `a.txt`/`d1/deep/y.txt`/`d2/sub/w.txt`；
    清单外的文件和源目录外的 `elsewhere` 都不存在

### 24. TestManifestUploadDirList

- **输入**：`filter_type=dir_list` + `manifest_mode=true`；上传 `dirs.txt`，内容 `d2/sub` 与 `<src>/d3` 两行。
- **期望值**：创建返回 `status=importing`、`ManifestMode=true`；上传 202；`completed`；
  `FilterType=dir_list`；`ManifestLines == 2`；`ManifestFileName == "dirs.txt"`；
  `ShardsTotal == 1`（manifest dir_list 默认每片 1000 个目录）；分片三方一致 + 全 `direct_local`；
  目标恰好 `d2/sub/w.txt`/`d2/sub/deep.txt`/`d3/v.txt`；`root.txt`/`a.txt`/`b.txt`/`d1`/`d2/z.txt` 不存在。

### 25. TestManifestUploadCrossRegion

- **输入**：源 region-a、目标 region-b，`file_list` + `manifest_mode`；上传 `root.txt`、`d1/x.txt`。
- **期望值**：创建返回 `status=importing`；上传 202；`completed`；`FilterType=file_list`；
  `ManifestLines == 2`；`ManifestFileName == "xr.txt"`；`ShardsTotal == 1`；分片三方一致；
  `assertAllShardsSFTP`；目标恰好这 2 个文件；`a.txt`/`b.txt`/`d1/deep`/`d2`/`d3` 不存在。

### 26. TestManifestValidation

- **步骤与期望值**：
  1. `manifest_mode=true` + `filter_paths` → **400**，含 `manifest_mode cannot include filter_paths`
  2. `manifest_mode=true` + `filter_type` 留空（all）→ **400**，含 `manifest_mode requires`
  3. 普通内联 file_list 任务调用 `/paths-file` → **409**（该任务随后照常 `completed`，分片三方一致 + 全 `direct_local`，目标端 `assertCopied`：1 个文件 / 2 字节）
  4. `manifest_mode` 任务上传只有注释和空行的清单 → 202，随后任务 **failed**，`LastError` 含 `manifest is empty`

> 说明：manifest_mode 本地上传的导入是后台异步的，dispatcher 下一轮才捡起分片，
> 用例 23/24 通常要 20–30 秒。

### 88. TestSftpChecksumWithHashcheckDisabled

- **目的**：证明远端带 `disable_hashcheck=true`（文件系统 + SFTP 的内置默认）时，
  `conflict_policy=checksum` 仍能真正做 MD5 比对——scheduler 只给本任务的 SFTP 端点加
  `,disable_hashcheck=false`，而不是让 rclone 静默退化成 size-only。
- **输入**：源 region-a、目标 region-b；两端 `differ.txt` 大小和 mtime 相同、内容不同；
  两端 `same.txt` 内容相同；`conflict_policy=checksum`。
- **期望值**：任务 `completed`；分片三方一致 + `assertAllShardsSFTP`；目标 `differ.txt`
  被替换为源内容（size/mtime 相同，只有 checksum 能发现）；Server 日志的 `src_fs`/`dst_fs`
  里 SFTP 端点含 `,disable_hashcheck=false`；执行 Worker 的 rclone debug 日志含
  `_config:map[CheckSum:true ...]`、`Running remote command: md5sum`、`md5 differ`，
  且不含 `no hashes in common`。

### 89. TestSftpChecksumWithDestinationSftp

- **目的**：覆盖 override 的对称路径——任务钉在源 region 的 Worker 上，本地读、经 SFTP 写，
  需要给**目标端** fs 加 `,disable_hashcheck=false`；只修源端的实现会过 88 但挂在这里。
- **输入**：同 88 的 fixture；`conflict_policy=checksum`；`pinned_workers=[worker-a]`。
- **期望值**：分片 `source_local` 且 worker 为 region-a；`src_fs` 是裸路径、`dst_fs` 含
  `,disable_hashcheck=false`；目标 `differ.txt` 被替换（只传 1 个文件）；rclone 日志同 88
  （`CheckSum:true`、`md5 differ`、无 `no hashes in common`）。

### 90. TestSftpChecksumLeavesOtherPoliciesAlone

- **目的**：override 只服务于显式 checksum；其他策略必须保留 `disable_hashcheck=true`
  的性能默认，否则修复会把所有 sftp 任务都拖慢。
- **输入**：同 88 的 fixture；`conflict_policy=overwrite`。
- **期望值**：任务 `completed`，两个文件都重传（`--ignore-times`）；`src_fs`/`dst_fs` 都
  **不含** `,disable_hashcheck=false`；rclone 日志含 `IgnoreTimes:true`，不含
  `CheckSum:true`、`md5sum`、`no hashes in common`。

### 91. TestRetryFailedShardsCoversWholeTask

- **目的**：详情页旧的「重试失败分片」只遍历当前页的 10 行分片；本用例验证批量接口覆盖整个任务。
- **输入**：12 个文件、`files_per_shard=1` 的 file_list 任务先跑完，再在 PG 里把全部 shard 置为
  failed、任务置为 failed（API 无法制造该状态，等自动重试需数分钟）。
- **期望值**：`POST /api/tasks/{id}/retry-failed-shards` 返回 200 且 `retried_shards=12`；任务重新
  completed，分片三方一致，目标端 12 个文件内容正确，`files_done` 不因重试翻倍。

### 92. TestS3RemoteChunkSize（s3_chunk_size_test.go）

- **目的**：验证 S3 backend 的 `chunk_size` 参数从控制面到 Worker 的端到端行为——默认开启
  `64Mi`、按 Mi 调整、非法值拒绝、可关闭、可重新开启，并证明值真的进了 Worker 的
  `rclone.conf`（而不是只改了数据库记录）。
- **前置**：无需 `E2E_S3_ENDPOINT`：建/改 S3 remote 与配置下发不访问 S3 端点。用例自建
  独立 remote `e2e_s3_chunk_size` 并在结束时删除，不改共享拓扑。
- **输入与步骤**：
  1. 创建 S3 remote（不传 `chunk_size`）→ 存储 params 含 `chunk_size=64Mi`，两个 Worker 的
     `rclone.conf` 该 section 含 `chunk_size = 64Mi`；
  2. 更新为 `200M`（rclone 写法）→ 存储与下发均规范为 `200Mi`；
  3. 分别用 `0` / `4Mi` / `5121Mi` / `64` / `64Gi` / `12.5Mi` / `abc` / `""` 更新 → 均 400；
     存储值与 Worker 配置保持 `200Mi` 不变；
  4. 用 `4Mi` / `5121Mi` / `abc` 创建 → 均 400，且未落库；
  5. 以 `defaults_disabled: ["chunk_size"]` 更新并移除该键 → params 无 `chunk_size`、记录
     `dm_defaults_disabled` 含 `chunk_size`，Worker 的 `rclone.conf` 不再含该键（推送兜底不会
     把它加回）；
  6. 以 `chunk_size=128Mi`、`defaults_disabled: []` 更新 → params 为 `128Mi`、拒绝记录清空，
     Worker 配置恢复 `chunk_size = 128Mi`。
- **期望值**：以上各步全部成立；每次更新后等待远端同步批次及其每个 Worker 结果均为
  `succeeded`。

### 93. TestListFirstFailedRescanRelistsSelection（scan_test.go）

- **目的**：回归 list-first 任务源端列举失败后重扫卡在“扫描中”的问题。失败任务没有
  分片，旧实现会走可复用清单的重置分支，把 0 个分片重置为 pending 并置为 running，
  UI 因 `running + shards_total=0` 一直显示扫描中。
- **输入**：
  - 源目录包含 `d1/a.txt`、`d1/b.txt`、`d2/c.txt`；
  - 选择清单 `dir.txt` 初始只写不存在的目录 `missing-dir`，后续改为 `d1`；
  - 创建 `manifest_mode + list_first_copy` 任务并上传 `dir_list` 选择清单。
- **步骤**：
  1. 上传 `missing-dir` 清单，等待任务 `failed`；断言 `manifest_state=failed`、无分片、
     `last_error` 含 `source listing produced no files`；
  2. 把 `dir.txt` 改写为 `d1`，调用 `POST /api/tasks/{id}/scan`，断言返回 `importing`；
  3. 等待任务 `completed`。
- **期望值**：任务重新列举并换用新的 `manifest_version`；分片三方一致且全部
  `direct_local`；目标端仅落地 `d1/a.txt`、`d1/b.txt`，`d2/c.txt` 不在目标端。

### 94. TestDiffPrecheckCopiesOnlySourceOnlyFiles（diff_precheck_test.go）

- **目的**：覆盖 sync 任务 `diff_precheck`（`conflict_policy=skip`）的完整正向链路：
  先对比源/目标清单，只把源端独有文件拆成分片并拷贝。
- **输入**：
  - 源目录包含 `same.txt`（与目标相同）和 `only-src.txt`；
  - 目标目录预置 `same.txt` 和 `only-dst.txt`；
  - 创建 `diff_precheck=true`、`conflict_policy=skip` 的 sync 任务。
- **步骤**：创建任务 → 等待 `completed`。
- **期望值**：任务保持 `diff_precheck` 且记录内部 `diff_precheck_task_id`；分片三方一致、
  全部 `direct_local`；目标端 `same.txt` / `only-dst.txt` 未被改动并新增 `only-src.txt`；
  汇报传输仅 1 个文件（`only-src.txt`）。

### 95. TestLandingTaskDefaultPriorityAndS3Copy（landing_test.go）

- **目的**：覆盖 landing 任务“省略 priority 时默认低优先级（-1）”的新建契约，并在提供
  `E2E_S3_ENDPOINT` 时跑一次真实的本地文件系统 → S3 搬运。
- **前置**：自建 S3 remote `e2e_s3_landing`（region-a）。建/推 S3 remote 不会访问端点，
  所以没有 MinIO 时控制面部分仍可运行；真实搬运需要 `E2E_S3_ENDPOINT`（以及
  `E2E_S3_ACCESS_KEY` / `E2E_S3_SECRET_KEY`，默认 minioadmin）。
- **输入**：源 `mountA/landing-priority-src/`：`a.txt`、`sub/b.txt`、`sub/deep/c.bin`。
- **步骤与期望值**：
  1. 省略 priority 建 landing 任务（`manifest_mode` + `file_list`，停在 importing，不派发）：
     `TaskType=landing`、`status=importing`、`priority == -1`。
  2. 显式 `priority=0` 建 landing 任务：返回 `priority == 0`（显式值不被类型默认覆盖）。
  3. 省略 priority 建 sync 任务（同样 manifest_mode）：`priority == 0`，证明默认值按类型区分。
  4. 有 `E2E_S3_ENDPOINT` 时：建桶 `<E2E_S3_BUCKET>-landing`，以默认 priority 建
     `landing` 任务把源目录拷到 `s3remote:<bucket>/<run-prefix>`，等 `completed`；
     断言 `priority == -1`、分片三方一致、每个分片 `source_local`（源端本地、目标端 remote）、
     `assertTransferStats` 为 3 个文件 / 30 字节，并逐字节核对 S3 对象内容与文件树一致。
  5. 无 `E2E_S3_ENDPOINT` 时第 4 步跳过，前 3 步仍执行（用于保护默认优先级契约）。

---

## 6. 新增用例指南

1. 在 `test/e2e/` 下合适的文件里加方法（命名 `func (s *E2ETestSuite) TestXxx()`），
   testify suite 会自动发现。按主题归类：
   - `basic_test.go`：基础拷贝（同/跨 region）
   - `tasks_test.go`：多文件/列表/取消等 task 生命周期
   - `features_test.go`：insight / conflict / pinned / dry_run 等特性
   - `mountpoint_test.go`：挂载点校验
   - `manifest_test.go`：指定清单（file_list / dir_list / manifest 上传）
   - `landing_test.go`：landing 新建默认优先级与本地 → S3 搬运（S3 部分需 `E2E_S3_ENDPOINT`）
2. 用拓扑已有的 `remoteA/remoteB` + `mountA/mountA2/mountB`，**不要**改动共享拓扑；
   需要独立 remote 时自建（参考用例 13），用完清理。
3. 文件内容用 `writeTree`，目标校验用 `assertCopied`（期望 == 目标端实际 == 任务汇报）；分片相关断言在 task
   `completed` 后调用。
4. 搬数据的用例统一覆盖这份清单（缺项需在注释里写明原因）：
   - 创建返回值：本用例关心的请求字段（`FilterType`/`ConflictPolicy`/`PinnedWorkers`/`DryRun`/`ManifestMode`/`status`）
   - 等 `completed`；分片数可确定时断言 `ShardsTotal`
   - `assertShardsConsistent`
   - `assertAllShardsLocal` 或 `assertAllShardsSFTP`
   - `assertCopied`（或 `assertDestMatches` + `assertTransferStats`）
   - 只选了部分源数据时，用 `assertAbsent` 列出未选中的文件/目录
5. **同步在本文档第 4、5 节补上该用例**（目的/输入/步骤/期望值）。

**用例骨架模板：**

```go
// TestXxx <一句话目的>
func (s *E2ETestSuite) TestXxx() {
    ctx := context.Background()

    // 1. 准备输入
    srcDir := filepath.Join(s.mountA, "xxx-src")
    dstDir := filepath.Join(s.mountA2, "xxx-dst")
    files := map[string]string{"a.txt": "content\n"}
    s.writeTree(srcDir, files)

    // 2. 创建任务
    task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
        Name:          "e2e-xxx",
        SourceFS:      remoteA + ":" + srcDir,
        DestinationFS: remoteA + ":" + dstDir,
        // ConflictPolicy / PinnedWorkers / DryRun / TaskType 按需
    })
    s.Require().NoError(err, "create task")

    // 3. 等终态
    s.Require().NoError(
        s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 2*time.Minute),
        "task should complete")

    // 4. 断言：分片 + 数据
    s.assertShardsConsistent(task.ID)
    s.assertAllShardsLocal(task.ID) // 或 assertAllShardsSFTP
    s.assertCopied(task.ID, dstDir, files)
}
```

**可用的 client 方法**（`test/framework/clients`）：

| 方法 | 用途 |
| --- | --- |
| `CreateTask(ctx, CreateTaskRequest)` | 建任务（返回 `*model.Task`） |
| `CreateTaskExpectError(ctx, req)` | 建任务期望失败，返回 `(status, body)` |
| `UploadPathsFile(ctx, id, listType, fileName, content)` | manifest_mode 任务上传清单（`/paths-file`），返回 `(status, body)`，成功为 202 |
| `GetFilterPaths(ctx, id)` | 读取 server 归一化后存下的内联清单（`/filter-paths?all=1`） |
| `GetTask` / `ListTasks` | 查询 |
| `CancelTask(ctx, id)` | 停止（`/stop`） |
| `ScanTask(ctx, id)` / `ScanTaskExpectError` | 重跑（`/scan`） |
| `CreateRegion(ctx, code, name)` | 建 region |
| `DeleteTask(ctx, id)` | 删除任务（异步；返回 202/204/404） |
| `StopTask(ctx, id)` | 停止任务，返回 `(status, body)` 以便断言 409 |
| `PatchTask(ctx, id, patch)` | 局部更新（schedule/priority/…） |
| `ShareTask(ctx, id)` | 签发只读分享 token |
| `GetTaskWithShare(ctx, id, token)` | 带 token 读任务，返回 `(*model.Task, status, err)` |
| `SetTaskVisibility(ctx, id, isPublic)` | 发布/取消发布 |
| `TaskStats(ctx)` | 任务汇总 `total`/`active`/`by_type` |
| `ListTaskShards(ctx, id, query)` | 分页读分片 |
| `RetryShard(ctx, shardID)` | 重试失败分片 |
| `CreateRemote(ctx, CreateRemoteRequest)` / `UpdateRemote` | 建/改 remote |
| `CreateRemoteExpectError` / `UpdateRemoteExpectError` | 建/改 remote 期望失败，返回 `(status, body)` |
| `GetRemote` / `ListRemotes` / `DeleteRemote` | 读单个/列表/删除 remote（`CreateRemoteRequest.DefaultsDisabled` 可显式传空数组清空拒绝记录） |
| `GetInsightRuns(ctx, id)` | insight 运行历史 |
| `ListWorkers` / `GetWorker` | worker 查询 |
| `WaitForTaskStatus` / `WaitForWorkerOnline` / `WaitForWorkerHealthy` / `WaitForWorkerSchedulable` | 等待条件 |

`CreateTaskRequest` 字段：`TaskType`（空=sync；可选 `landing`/`warmup`/`insight`）、
`Name`、`SourceFS`、`DestinationFS`、`ConflictPolicy`（`overwrite`/`skip`/`newest`/`checksum`）、
`PinnedWorkers`、`DryRun`、`Links`、`MinAgeDays`、`FilterType`（`all`/`file_list`/`dir_list`）、`FilterPaths`、
`FilesPerShard`、`DirsPerShard`、`ManifestMode`、`Schedule`、`DelayHours`、`Transfers`、
`Checkers`、`MaxShardsPerWorker`、`DiffPrecheck`、`Priority`（`*int`：nil 省略字段，由服务端按
类型取默认值；非 nil 时原样发送，包括 0）。


### 41–48. links 补全（symlink_test.go）

均使用 `links=true` 的同 region 本地直搬（`mountA1 → mountA2`）。

- **41. TestSymlinkLinksDanglingDirList**：`dir_list=[sel]`，`sel/` 下有普通文件、指向文件的
  链接、以及**悬空链接**（目标不存在）。期望：任务完成；1 个分片、全部 direct_local；
  悬空链接仍被还原成链接且 target 字符串原样；无 `.rclonelink` 残留；清单外文件不落地。
- **42. TestSymlinkLinksSkipPolicy**：`conflict_policy=skip`，目标端预置同名普通文件。
  期望：只有链接被传输（`FilesDone=1`）；`real.txt` 保持目标端旧内容（`stale\n`）；
  无 `.rclonelink` 残留。
- **43. TestSymlinkLinksMinAge**：`min_age_days=1`，源端普通文件 mtime 设为 3 天前。
  期望：任务完成；汇报的文件数与目标端实际一致（**不断言**具体过滤结果，因为 min-age 与
  链接 mtime 的交互随 rclone 版本可能变化）。
- **44. TestSymlinkLinksDeepNesting**：`a/b/c/d/e/f.txt` + `a/b/c/d/link → e/f.txt`。
  期望：1 个分片；深层链接被还原；汇报 2 项。
- **45. TestSymlinkLinksUnicodeNames**：`中文 文件.txt` 与链接 `链接 文件`。
  期望：`FilesDone=2`；两个名字原样落地；链接目标正确。
- **46. TestSymlinkLinksManyShards**：3 个子目录 + `dirs_per_shard=1`。
  期望：`ShardsTotal=3`；分片三方一致；每个目录的链接都还原；汇报 6 项。
- **47. TestSymlinkLinksFileList**：`file_list=[real.txt, link.txt]`。**当前 Skip**。
- **48. TestSymlinkLinksManifestFileList**：`manifest_mode` 上传含链接行的清单。**当前 Skip**。

### 49–64. 任务生命周期（lifecycle_test.go）

- **49. TestTaskDeleteCompleted**：删除已完成任务 → 202/204；轮询到 `GET` 404；
  **已传输的数据仍在目标端**（删除任务不动数据）。
- **50. TestTaskDeleteRunning**：20 个 100KB 文件的任务，**等到 `running` 后**再删除 →
  请求被接受；60 秒内任务消失。先等 running 是为了真正测到在途取消；若传输在删除前
  就完成，用例会显式失败而不是静默通过。
- **51. TestTaskDeleteIdempotent**：连续删除两次：第一次 2xx，第二次 404，不得 500。
- **52. TestTaskDeleteKeepsOtherTasks**：两个任务共用源目录，删掉第一个后第二个仍可读且数据在。
- **53. TestTaskPatchSchedule**：已完成任务 PATCH `{"schedule":"*/5 * * * *"}` → 200；
  `schedule` 与 `next_run_at` 都被写入。
- **54. TestTaskPatchRejectsInvalidCron**：PATCH 非法 cron → 400 且 body 含 `invalid schedule`；
  被拒绝的 PATCH 不落库。
- **55. TestTaskPatchPriorityOnCompleted**：已完成任务改 priority → 409，含 `cannot change priority`。
- **56. TestTaskScanRerun**：已完成任务连续重跑两轮，每轮 200；`FilesDone` 每轮都等于本次
  文件数（**不累加**），`ShardsTotal` 不增长。非清单任务的重跑会先删掉旧分片再重新扫描。
- **57. TestTaskScanRejectsImporting**：manifest 任务停在 `importing` 时重跑 → 409。
  注意 `pending` 状态重跑是**幂等 200**，不能用来构造该拒绝路径。
- **58. TestTaskStopCompleted**：对已完成任务 stop → 409，含 `already completed`。
- **59. TestTaskShareToken**：`POST /share` 返回 43 字符 URL-safe base64 token；带 token 能读到
  任务；再次签发会轮换 token。**不**断言错误 token 被拒绝（auth 关闭时调用者是 admin）。
- **60. TestTaskVisibilityPublish**：`PUT /visibility` 设 true/false 均 200，`is_public` 相应翻转。
- **61. TestTaskVisibilityRejectsInsight**：insight 任务 publish → 400。
- **62. TestTaskQueryAndStats**：`GET /api/tasks?status=...` 只返回匹配状态；`/api/tasks/stats`
  的 `total`/`by_type.sync`/`active` 与已建任务对得上。
- **63. TestShardRetryAfterFailure**：目标端预置与源文件同名的目录制造确定性失败 → 任务 `failed`；
  删掉冲突后 `POST /api/shards/{id}/retry` → 200 pending；最终 `completed`，`FilesDone=1`（不翻倍）。
- **64. TestShardRetryRejectsHealthy**：对已 succeeded 的分片重试 → 409。

### 65–76. 请求校验与任务调参（validation_test.go / shard_concurrency_test.go）

全部断言具体状态码与 body 片段；失败路径用 `CreateTaskExpectError`（与 `CreateTask`
共用同一份 body 构造）。

- **65. TestValidateMissingRequired**：缺 `name` / `source_fs` / sync 的 `destination_fs` → 均 400。
- **66. TestValidateTransfersCheckers**：`transfers` 65/-1、`checkers` 257/-1 → 400；
  边界值 64 与 1 → 201（接受）。
- **67. TestValidateManifestCombos**：manifest + filter_paths、manifest + filter_type=all、
  manifest + insight → 均 400，文案分别含 `cannot include filter_paths` / `manifest_mode requires`。
- **68. TestValidateDiffPrecheck**：diff_precheck 未配 `conflict_policy=skip` → 400。
  （insight + diff_precheck 不可验证，见上方"未覆盖的校验分支"。）
- **69. TestValidateScheduleCombos**：schedule + delay_hours → 400 `mutually exclusive`；
  delay_hours=200 → 400 `cannot exceed 168`；manifest 任务带 cron → 400 `schedule is not supported`。
- **70. TestValidatePinnedWorkers**：未知 worker ID、空 ID → 409；pin 到传输方案之外的 region
  → 400（文案含 `传输方案要求的区域` 和具体的 `e2e_region_a`；同 region 文件系统任务只生成
  `direct_local`，别的 region 的 pin 无方案可执行）；真实 worker 可 pin 且分片落在其上。
- **71. TestValidateInlineFilterLimits**：单条路径 > 4096 字节 → 400 `invalid path` / `exceeds 4096 bytes`；
  路径在源目录外 → 400 `not under the source directory`。
- **72. TestValidateLinksCombos**：links + 跨 region → 400；links + insight → 400；文案均含 `links`。
- **73. TestCreateWithoutShardLimitUsesDefaultOne**：建单不传 `max_shards_per_worker`
  → 落库 **1**（不再是「不限制」）。改这条之前的行为是无上限，单个任务可以占满 Worker。
- **74. TestPatchShardLimitRejectedAboveRoleCeiling**：PATCH `max_shards_per_worker=100001`
  → **400**，文案含 `exceeds the maximum`；**被拒后任务上的值不变**（失败请求不得半应用）。
  e2e 关闭认证，调用方是管理员，因此命中的是硬上限 100000。
- **75. TestPatchTransfersRejectsOutOfRange**：PATCH `transfers` 为 `0` / `65` / `-1`
  → **400**，文案含 `transfers must be between 1 and 64`。
  注意与创建侧不同：创建时 `transfers=0` 是合法的（等于交给 rclone 默认），PATCH 不接受 0。
- **76. TestPatchTransfersAppliesToSubsequentShards**：两文件两分片（`files_per_shard=1`、
  每 Worker 限 1 片），创建后 PATCH `transfers=9`，等任务完成后断言：
  1. 任务上的 `transfers` 变成 9；
  2. **Agent 日志里出现 `transfers=9`** —— 证明新值真的进了 rclone 参数，
     而不只是改了一行数据库记录。

  调度器在**派发时**从 task 读 `transfers`（不是分片创建时的快照），所以这个改动只影响
  之后派发的分片，正在跑的分片用旧值跑完。用例不去断言 `checkers`：它只在部署配置了
  `checkers_ratio` 时才由 `transfers × ratio` 推导，而 e2e 没有配这一项。

### 77–87. 调度等待、known_files 与路径探测（shard_concurrency_test.go / known_files_spill_test.go / fs_stat_test.go）

调度类用例用 `shard_attempts` 的 `started_at/finished_at` 核对并发，不依赖"跑得快不快"。
同 region 文件系统对（两端都开 SFTP）现在只有 `direct_local`：任何情况下都不会退化成
SFTP→SFTP，没有本 region 的可用 Worker 时等待。

- **77. TestDefaultLimitSameRegionStaysLocal**：同 region 任务、默认 `max_shards_per_worker=1`、
  4 个分片。断言每片 `direct_local`（`assertAllShardsLocal`），且同一 Worker 不并发跑同任务
  分片（`assertNoConcurrentShardsPerWorker`），目标文件一致。
- **78. TestDefaultLimitCrossRegionNeverRemote**：跨 region + 默认 limit=1。分片可在 A/B 任一
  region，但每片**恰有一端**是 `remote:path`（`assertAllShardsSFTP`），不会出现对端也是
  remote 的 SFTP→SFTP 拷贝；同样不并发。
- **79. TestGlobalCapSameRegionWaitsInsteadOfCrossRegion**：region-a 单 Worker 达到全局上限
  （e2e server 默认 `scheduler.max_shards_per_worker=8`）。9 个分片、4 MiB、`bw_limit=512k`
  让作业约 8s，足够填满 8 个槽位；用例从 `shard_attempts` 断言**最大并发恰好 8**（证明
  Worker 真的满过，而不是机器快导致空测），第 9 片只能等待；所有分片仍为 `direct_local`。
- **80. TestSameRegionWorkerDrainedWaitsInsteadOfRemote**：通过
  `POST /api/workers/{id}/scheduling` 把 region-a 的 Worker 置为 scheduling-disabled，用显式
  `file_list`（建单不需要列举 Worker）创建同 region 任务。10s 内断言没有任何分片被分配、
  任务既未完成也未失败；pending 分片的 `last_error` 是
  `等待调度：waiting for a worker in e2e_region_a`（面向用户的等待提示，不是配置错误）。
  恢复调度后任务完成，所有分片 `direct_local` 且落在该 Worker。
- **81. TestCrossRegionDestinationDrainedUsesSourceLocal**：drain region-b 后跑跨 region 任务。
  `destination_local` 没有候选，所有分片以 `source_local` 在 worker-a 执行（源端本地路径、
  目标端 `remote:path`），不会退化为 remote→remote。
- **82. TestSameRegionTwoWorkersSpreadShards**：套件拓扑每个 region 只有 1 个 Worker，这里临时
  在 region-a 再起 `e2e-worker-a2`。6 个分片、limit=1，断言两个 region-a Worker 都分到分片且
  全部 `direct_local`。Cleanup 停掉额外 Agent 并等它变为 offline，避免影响后续用例。
- **83. TestPatchedUncappedTaskRunsShardsConcurrently**：覆盖 uncapped（stored 0）路径——API
  只能通过 PATCH `max_shards_per_worker=0` 产生该值（历史任务同值）。创建时先 drain region-a
  的 Worker，PATCH 后再恢复，保证 patch 先于派发；4 个分片、2 MiB、`bw_limit=1M` 使 attempt
  区间重叠，断言最大并发 > 1（真正的"无任务级上限"），且全部 `direct_local`、落库值为 0。
- **84. TestScanRootFilesUseFilesFromRaw**：混合根（6 个根文件 + 2 个目录）。扫描产生的根文件
  分片 `known_files=true`、目录分片 `false`；Agent 日志出现 `files-from spill`（实际走
  `--files-from-raw`）；目标端逐字节一致。
- **85. TestKnownFilesSpillScale**（opt-in）：10 万个根文件 + 1 个目录，验证生产规模的
  files-from 路径。默认跳过，运行方式：

  ```bash
  RUN_E2E=true RUN_KNOWN_FILES_SCALE=true \
  E2E_MAX_TOP_LEVEL_ENTRIES=200000 E2E_INLINE_BATCH_BYTES=1048576 \
  go test ./test/e2e -run 'TestE2ESuite/TestKnownFilesSpillScale' -v
  ```

- **86. TestFsStatProbesPaths**（fs_stat_test.go）：走真实 API + Agent 验证创建表单的路径探测
  `/api/fs/stat`。
  - 同 region 文件系统远端的三态：目录 → `exists=true, is_dir=true`；文件 →
    `exists=true, is_dir=false`；不存在 → `exists=false` 且不返回 `is_dir`。
  - 挂载点之外的路径（`remote:/etc/passwd`）→ 400。
  - 跨 region SFTP：把 region-b 的 Worker 置为 scheduling-disabled 后，SFTP-enabled 的 remote
    由 region-a 的 Worker 经 `remote:` 形式探测，目录仍应返回 `is_dir=true`。

  这个用例抓到一个真实链路问题：经 Agent 返回的 rclone 错误是包装后的字符串
  （`... status=404 body={...}`），`isDirectoryNotFoundErr` 原先只识别 `*HTTPError`，导致
  不存在的路径在真实链路上变成 502 而不是 `exists=false`。现在两种形态都能识别。

- **87. TestFsBrowseMissingDirectoryReturns404**（fs_stat_test.go）：目录浏览器在真实 Agent
  链路上打开不存在的目录。rclone lsf 把 `directory not found` 打到 stderr，Agent 再包成
  字符串错误；只按 `*HTTPError` 类型匹配会变成 502。现在 `isDirectoryNotFoundErr` 同时识别
  类型和包装后的文本，接口返回 404 + `code: directory_not_found`。

- **88. TestSingleFileFsInfoFailureFallsBackToConfirm**（single_file_fault_injection_test.go）：
  生产故障形态的确定性复现。扫描时
  `operations/fsinfo` 对源路径瞬时失败，`lsf` 仍成功并打印文件自己的名字。扫描必须用
  `operations/stat` 确认这个歧义单条目，把任务改写成 `file_list` 单分片；断言分片是
  `files[0-0]` + 完整源路径，且 Agent 日志确实出现过注入的 fsinfo 失败。
- **89. TestSingleFileConfirmFailureFailsScan**：fsinfo 和确认用的 `operations/stat` 都失败
  时，扫描必须在**规划分片之前**失败：任务 `failed`、0 分片、`last_error` 含
  `confirm source ... type:`；不能建出 dir_list 根散文件分片再让 rclone 去撞
  `is a file not a directory`。
上述 88-89 用一个故障注入 shim（`test/e2e/faultinject/rclone_flaky`）作为 Agent 的
`--rclone-binary`：它把真实 rclone 起在 RC 端口 +1000，并透明代理原端口；按环境变量让前
N 次 `operations/fsinfo` / `operations/stat` 返回 500（非 `is a file not a directory`），
其余调用（`version`、`lsf`、拷贝）原样透传。环境变量：

- `DATAFLUX_E2E_RCLONE_REAL`：真实 rclone 路径（必需，测试自动填）
- `DATAFLUX_E2E_RCLONE_FAIL_FSINFO`：要失败的 fsinfo 次数
- `DATAFLUX_E2E_RCLONE_FAIL_STAT`：要失败的 stat 次数
- `DATAFLUX_E2E_RCLONE_FAIL_CONTAINS`：只对 fs/remote 包含该子串的调用注入

### 复现修复前的错误规划

`test/e2e/single_file_misplan_repro.sh --ref <fix 之前的 commit>` 会在临时 worktree 里用
旧 commit 构建 server/agent，复制当前这套注入设施后运行同一用例。对旧代码来说，"复现成功"
的判据是测试失败并打印 `status=failed last_error="is a file not a directory"`：

```bash
test/e2e/single_file_misplan_repro.sh --ref 689be0d
# 或显式指定一个一次性的数据库
test/e2e/single_file_misplan_repro.sh --ref 689be0d \
  --dsn 'postgresql://dataflux:dataflux123@127.0.0.1:5432/dataflux_e2e_repro?sslmode=disable'
```

脚本默认通过本地 `dataflux-postgres` 容器创建并删除一次性库；`--keep` 保留 worktree 和日志。
