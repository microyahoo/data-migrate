# 数据搬运任务源范围校验计划

## 目标

远端通常配置为整个集群的根目录。禁止在**未选择子目录**且**筛选方式为 `all`** 时创建数据搬运任务
（sync / landing / warmup），避免用户误把整个集群（或整个桶）拷到另一个地方。

校验以前端拦截为主、后端复核为准。后端必须独立执行同样的判断，不能只依赖页面禁用按钮。

本文为开发计划，暂不修改功能代码。

## 规则

约束搬运数据的 **sync / landing / warmup** 三类任务：landing（本地 → S3）和
warmup（S3 → 本地）同样搬运数据，源端选「整机根 / 挂载点根 / 整个桶」时是同一类
误操作，且方向固定（`taskRemoteTypes` 已锁死源端类型），没有「用户故意整体搬运」的
例外场景。insight 只统计源端规模、不搬数据，不受限。

对**源端**（`source_fs`）判断，满足以下全部条件时拒绝创建：

1. 筛选方式为 `all`，**且**
2. 源端没有选择子目录，**且**
3. 该远端是「根形态」——判定依据是**挂载点为空**，或**路径部分为空**

一旦用户选了任何子目录、子文件，或把筛选方式改成 `file_list` / `dir_list`，即放行。

## 什么算「没有子目录」

`source_fs` 形如 `remote:path`，按路径部分 `path` 判断。以下都算**没有子目录**：

| `source_fs` | `path` | 判定 |
|---|---|---|
| `test:` | 空 | 无子目录 |
| `test:/` | `/` | 无子目录 |
| `test:/.` | `/.` | 无子目录 |
| `test://` | `//` | 无子目录（规范化后） |
| `test:/mnt/sharedfs02` | `/mnt/sharedfs02` | **等于挂载点时**算无子目录 |
| `test:/mnt/sharedfs02/data` | `/mnt/sharedfs02/data` | 有子目录，放行 |

判定实现为一个函数：把 `path` 规范化（去尾部 `/`、消解 `.` 和 `..`），
若结果为空或 `/`，或**等于该远端的某个挂载点**，则视为「没有子目录」。

### 没有挂载点时：看远端有没有一个「可被整体拷走的根」

判定按 `type` 与配置分四种情况：

| 远端 | 空路径的含义 | 结论 |
|---|---|---|
| **`local`**，无挂载点无 root | `ResolveTaskPath` 展开成真实的 `/` | **拒绝**（整机拷贝） |
| 配了 `root`（对象存储是桶名，文件系统是普通目录） | 落在该根上 | **拒绝** |
| **`s3`**，既无挂载点也无 `root` | 远端根是整个服务，列出的是**所有桶** | **拒绝**（比单个桶还大） |
| 其它仅按路径寻址的网络远端（如 `sftp`） | 没有「可整体拷走的根」概念 | 放行，交后续校验报路径不存在 |

> 对象存储按 `bucket[/prefix]` 寻址，桶名就在**路径首段**，不在
> `params.root` 里。实测 `store:`（s3，无 root）的 `list-dirs` 直接返回该远端的全部桶
> （`pkg-bucket`、`test`、`tools`…），而 `store:pkg-bucket/` 就是整个桶；该形态曾放过一个
> 真实任务（源端 `store:pkg-bucket/`，8 个分片覆盖整桶）。因此按 `BucketAddressed()`
> 识别：空路径 → `RootService`，只有桶名 → `RootBucket`，两者都拒绝。

除空路径外，`path` 恰好等于 `params.root` 同样算根。

**桶判定先于 `params.root`**：对象存储上桶名就是路径首段，求值顺序上先做桶判定，
再做 root 比较。实际效果取决于 root 配置：

- 没配 root：单个首段就是整个桶 → 拒绝（`RootBucket`）；
- root 是桶名（如 `cfs-x`）：路径等于 root 时首段恰好是桶名，两个判定同义；
- root 是桶内前缀（如 `cfs-x/data`）：`ResolveTaskPath` 会把相对路径拼到 root 下，
  写另一个桶名（如 `other-bucket`）实际解析成 `cfs-x/data/other-bucket`——它是桶内
  前缀下的子路径，**不算根，放行**；写 `cfs-x/data` 本身才命中「配置的根目录」。

**挂载点先于 `params.root`**：文件系统远端常常把两者配成同一个值（测试夹具
`createLocalRemote` 即如此），先问 `root` 会把「挂载点根目录」误报成「配置的根目录」。

**所有「没有子目录」的写法等价**：`""`、`"/"`、`"//"`、`"."`、`"/."` 由同一个
`IsRootOnlyPath` 归一化，结论必须一致。比较桶名时两侧都消解 `.` 段，否则
`bucket/.` 会绕过检查。

### 路径别名

远端可能配置了前缀别名（`params.dm_path_display` / `dm_path_actual`）。用户填写的
`source_fs` 是 **display 形态**，真实路径是 **actual 形态**。

**判定必须在 actual 形态上做**，否则 `/mnt/public-data/`（display）与
`/mnt/public-data-a1/`（actual，恰好是挂载点）会被判成「有子目录」而错误放行。

这一点**已经天然满足**：`buildAndCreateTask` 在一切校验之前就调用了
`s.aliasFSIn` 做入口替换（`openapi.go` 第 860-861 行，紧邻 `validateRemoteFS` 之前）。
新校验只要挂在它之后，拿到的就是真实形态，**不需要再调一次 `aliasFSIn`**。

## 实现

### 后端（`internal/api/`）

**新增一个校验函数**，放在 `validateFSMountPoint` 旁边：

```go
// validateSyncSourceScope rejects a data-moving task (sync/landing/warmup) whose
// source is the remote's own root while the filter is "all", which would copy an
// entire cluster. Insight only measures the source and stays out of scope.
//
// The check runs on the actual path (see aliasFSIn): a display prefix that maps
// onto a mount point must be recognised as the root, not as a subdirectory.
func (s *Server) validateSyncSourceScope(taskType string, filterType model.FilterType, sourceFS string) error
```

要点：

1. 只对 `taskType ∈ {sync, landing, warmup}` 且 `filterType == all` 生效；
2. 入参已是 actual 形态，函数内**不再调用** `aliasFSIn`；
3. 无 remote 前缀（bare 本地路径）时，只有路径为 `/` 才拒绝；
4. 取 remote，用 `ResolveTaskPath` 展开相对路径；
5. 规范化后为空、`/`、或等于任一挂载点 → 拒绝。

**调用点只有一个**：`internal/api/openapi.go` 的 `buildAndCreateTask`，紧挨现有的
`s.validateRemoteFS(user, req.SourceFS)`（第 868 行）。

编辑与重跑都不需要加：

- `humaUpdateTask`（第 1264 行）的 `updateTaskRequest` **不含** `source_fs` / `filter_type`，
  这两个字段创建后不可修改，不存在「编辑绕过」；
- `humaScanTask`（第 1401 行，第 1415 行属它）只是重扫已有任务，不改变源范围语义。

创建时挡住即已闭环。

**错误响应**：走既有的 `badRequest(msg)`，返回 400，body 只有一个 `error` 字符串
（`apiError` 只有一个 `Message` 字段，没有 `detail` 对象）。

文案先说「选中的是什么」，再说「为什么不行、该怎么办」。五种根对应五种说法，
因为它们要排查的方向完全不同：

| 场景 | 文案前半句 |
|---|---|
| 宿主机 `/` | `源端是远端 "x" 所在主机的文件系统根目录` |
| 挂载点本身 | `源端是远端 "x" 的挂载点根目录 "/tmp" 本身` |
| 整个桶 | `源端是远端 "x" 上的整个存储桶 "pkg-bucket"` |
| 整个服务（无 `root`、无桶） | `源端是远端 "x" 能看到的全部存储桶（未指定桶和子目录）` |
| `params.root` 本身 | `源端是远端 "x" 配置的根目录 "cfs-x/data" 本身`（root 是桶名时被上面的整桶说法截住，轮不到这里） |

```json
{"error": "源端是远端 \"store\" 上的整个存储桶 \"pkg-bucket\"。这会把整个集群复制到目标端，而非某个数据集。请在其下选择子目录，或在「筛选」中改用清单（file_list / dir_list）"}
```

前端 `syncSourceScopeError` 必须与上表逐字对齐：同一类错误不该因为在前端拦下还是
后端拦下而换一种说法。配置了 `dm_path_display` 的远端前端解析不了别名，只在后端报错，
两处不一致时用户会看到两种措辞。

诊断信息（解析后的真实路径、命中的挂载点）写服务端日志，不放进响应体。

### 前端（`web/src/pages/TaskCreatePage.tsx`）

在提交前的 `validateSection` 中增加一条，与后端同语义。前端拦截目前只对 sync
生效（landing/warmup 页面未接入 `syncSourceScopeError`）；后端对三类任务统一
拦截，是权威判定——landing/warmup 的根源端会在提交时收到 400 及同样文案，
而不是被页面挡住。

前端能直接拿到判断所需数据：

```ts
// web/src/api/types.ts
export interface Remote {
  name: string
  type: string
  params: Record<string, string>   // params.root, params.dm_path_display/actual
  mount_points?: string[]
}
```

判定：

```
filterType === 'all'
  && 解析出的 path 为空（或规范化后为 '/'）
  && (mount_points 为空 或 path 等于某个 mount_point)
  → 阻断提交，提示「请选择源子目录，或改用清单模式」
```

**只拦源端**，目的端保持现状（用户往哪写是他们自己的选择）。

**需要校验的时机**：切换远端、清空路径、切换筛选方式、从草稿恢复。

### 不需要改动的部分

| 项 | 理由 |
|---|---|
| 两阶段清单创建流程 | 本计划只管 `all` 模式，清单模式已有条目校验 |
| 清单上传接口 | 同上 |
| `scheduler` 派发逻辑 | 创建时已挡住，无需运行期复核 |
| 历史任务 | 不删除；源范围创建后不可改，存量任务保持原状 |

## 验收与测试

| 场景 | 期望 |
|---|---|
| `test:` + `all` | 400，不落任务 |
| `test:/` + `all` | 400 |
| `test:/.` + `all` | 400 |
| `test:/mnt/sharedfs02`（恰为挂载点）+ `all` | 400 |
| `test:/mnt/sharedfs02/data` + `all` | **201 创建成功** |
| `test:/mnt/public-data/`（display，映射到挂载点 actual）+ `all` | **400**（别名场景） |
| `test:/mnt/public-data/sub/`（display 下的子目录）+ `all` | 201 |
| `test:` + `file_list`（非空清单） | 201 |
| 无挂载点、**无 root** 的 s3 远端 `s3:` + `all` | **400**（整个服务 = 全部桶） |
| 无挂载点、**无 root** 的 s3 远端 `s3:/`、`s3://` + `all` | 400（同上） |
| 无挂载点、**无 root** 的 s3 远端 `s3:bucket`、`s3:bucket/`、`s3:bucket/.` + `all` | **400**（整个桶） |
| 无挂载点、**无 root** 的 s3 远端 `s3:bucket/path` + `all` | 201 |
| **`local` 远端无挂载点无 root** `local:` / `local:/` / `local://` + `all` | **400**（会展开成 `/`） |
| 有 `root` 的 s3 远端 `s3:bucket`（等于 root）+ `all` | 400 |
| 有 `root` 的 s3 远端 `s3:bucket/.`、`s3:bucket//` + `all` | 400（等价写法） |
| 有 `root` 的 s3 远端 `s3:bucket/prefix` + `all` | 201 |
| 有 `root`（桶内前缀）的 s3 远端，写另一个桶名 `s3:other-bucket` + `all` | 201（拼到 root 下成桶内前缀） |
| 无桶概念的网络远端（`sftp`）`sftp:data` + `all` | 201（该类型不按桶寻址） |
| insight + `all` | 无变化 |
| landing / warmup + `all`，源端为根形态 | 400（与 sync 同规则） |

另需：前端表单单测覆盖上述源端场景；一次「创建成功」的集成验证确认正常任务不受影响。

## 与旧方案的区别

先前一份计划提出把清单创建改成「预验证 + 暂存引用」的两阶段协议，需要改 proto、
改数据库、前端重写，并停用现有接口。本计划**放弃那条路**，理由：

- 本次要解决的问题是「`all` 模式选中了整个集群」，与清单内容无关；
- 清单模式本身已有条目校验，空清单不会产生有效分片；
- 分层改造代价与收益不匹配。

如果后续确实需要「空清单不允许创建任务」的严格语义，应作为独立需求另议。
