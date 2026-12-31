# Remote Prefix Alias（远端路径前缀别名）设计文档与开发计划

> 状态：**已实现**。核心约定：
>
> 1. **不新增数据库字段**：别名配置存在 `remotes.params`，键用 `dm_` 前缀
>    （`dm_path_display` / `dm_path_actual`），与既有 `dm_region` 同一命名空间；
> 2. **不做任何 schema 变更**：`remotes` / `tasks` / `diff_manifest_tasks` 均不加列，无新迁移；
> 3. **入口与出口覆盖所有普通用户可见接口**，明确包含创建同步任务时用到的
>    `GET /api/fs/list-dirs`、`GET /api/fs/list-files`、`GET /api/fs/stat`，
>    以及路径可用性校验（`validateFSMountPoint` 先转换再校验）；
> 4. **来源标记不落库**：出口按「当前配置 + 落库 actual 路径」还原，
>    以 actual 形态透传创建的任务同样会显示 display 形态；该语义差异后续单独确认。
>
> 相关文档：远端访问控制见 [`remote-access-control.md`](remote-access-control.md)（其第 9 节
> 的 path alias 即本文）；远端配置同步见 [`remote-config-sync.md`](remote-config-sync.md)。
> 本文依赖「`dm_path_*` 存在 `remotes.params`」这一前提；该前提本身的已知问题与拆分方案见
> [`remote-params-control-plane-split.md`](remote-params-control-plane-split.md)。

---

## 0. 决策记录（已与需求方确认）

| # | 决策点 | 结论 |
|---|---|---|
| D1 | 映射方向 | 用户引用 display 形态 → 内部actual 形态。**内部业务保持远端真实配置执行**；入口替换、出口还原。 |
| D2 | 替换规则 | **按路径段边界**的前缀替换：`remote:<path>` 中 `:` 之后的路径若命中 `dm_path_display`（恰好相等，或其后紧跟 `/`），把这一段替换为 `dm_path_actual`，其余部分原样保留；反向同理。按段判断而非纯字符前缀，避免 `/data` 误伤 `/data-backup`。 |
| D3 | 支持范围 | **所有类型的远端**（local 文件系统、s3 对象存储等）统一支持；未配置别名的远端行为与现状完全一致。 |
| D4 | 入口未命中处理 | **直接透传，不拒绝**：未命中 display 前缀的路径原样进入既有逻辑。local 远端由**既有挂载点校验**（`validateFSMountPoint`）拒绝不在任何挂载点内的路径；s3 等网络远端维持现状透传。替换是纯函数，不产生 400。 |
| D5 | local 多挂载点校验 | 配置别名时，`dm_path_actual` 规范化（去尾部 `/`）后必须是该 local 远端**每个挂载点的字符串前缀**：挂载点 `/mnt/path1`、`/mnt/path2` 可配 `/mnt/`、`/mn`、`/`；允许等于某个挂载点本身。 |
| D6 | 出口范围 | **所有普通用户可见的、携带数据路径的接口**都做 actual→display 还原：任务列表/详情/SSE/创建与更新响应/分享视图、分片全路径、数据洞察 CSV 导出、洞察与差异清单视图、远端配置回显。相对路径与自由文本日志明确不转换（见 §5.5）。 |
| D7 | 存量任务 | 存量任务落库路径（actual 形态）不变；重跑（scan）直接按actual 路径校验执行，不涉及 别名转换。 |
| D8 | display 前缀格式 | 任意非空字符串（允许含 `/`，如 `/mnt/public-data/`、`/sharedfs/`）；不能含 `:`、不能含首尾之外的空格。 |
| D9 | 配置存储（本轮修订） | 配置写入 `remotes.params`：`dm_path_display`（展示/输入前缀）、`dm_path_actual`（存储实际前缀）。**不新增任何数据库字段、不新增迁移**；沿用 `dm_` 前缀 = 控制面元数据（不推送到 Worker 的 rclone 配置）。 |
| D10 | 还原条件（本轮修订） | 因不落库来源标记，出口按**当前配置**还原：actual 路径落在 `dm_path_actual` 下即显示 display 形态。透传创建的存量任务只要actual 路径在 `dm_path_actual` 下也会被还原；该行为作为已知取舍接受，后续如需要「只还原 别名入口创建的任务」再单独确认存储方案。 |

---

## 1. 背景与目标

### 1.1 背景（真实业务场景）

同一套存储在不同业务方眼中存在不同的路径前缀；dataflux 内部必须按远端**真实配置**执行，但用户/前端希望按
「业务可见前缀」引用路径。两个真实场景：

**场景 A：阿里云 CPFS（文件系统 / local 远端）**

- 远端 `阿里云cpfs-alias`，挂载点：
  `/mnt/public-data-a1/shared/public`、`/mnt/public-data-a1/user`、`/mnt/public-data-a1`
- 配置（写入该远端的 `params`）：

  ```json
  {
    "dm_region": "aliyun",
    "dm_path_display": "/mnt/public-data/",
    "dm_path_actual": "/mnt/public-data-a1/"
  }
  ```

- 业务请求 `/mnt/public-data/shared/public/xxx` → 替换为 `/mnt/public-data-a1/shared/public/xxx` 再执行；
  业务请求非挂载点内的前缀时，按**既有逻辑**（`validateFSMountPoint` → `TaskPathWithinMountPoints`）拒绝拷贝。

**场景 B：腾讯云 COS（S3 / 对象存储远端）**

- 远端 `腾讯云s3`，`type=s3`，`params` 仅 `{"dm_region": "tencent"}`（桶名直接在路径里，与现状一致）；
- 配置后：

  ```json
  {
    "dm_region": "tencent",
    "dm_path_display": "/sharedfs/",
    "dm_path_actual": "cfs-volume-a/"
  }
  ```

- 业务请求 `/sharedfs/xxx` → 替换为 `cfs-volume-a/xxx` 再执行；
  业务请求非 `/sharedfs/` 前缀时**直接透传**（维持现状行为）。

### 1.2 目标

1. 远端（任意类型）可在 `params` 中配置一对 `dm_path_display` → `dm_path_actual`；`list remote` / `get remote`
   返回这两个键（管理员看到完整 params，普通用户只看到 `dm_*` 子集）；
2. 用户以 display 形态创建任务、浏览目录、上传清单来源时，服务端统一替换为actual 形态后执行业务；
   未命中 display 前缀的路径原样透传（D4）；
3. **所有普通用户可见的路径出口**统一还原为 display 形态展示（D6）；复制任务回填 display 形态后重新提交幂等；
4. 未配置别名的远端、存量任务、重跑任务、调度与 Worker 下发行为**完全不变**；
5. **不新增数据库字段**：配置只存在 `remotes.params`，无迁移。

### 1.3 非目标（本期明确不做）

- **多条映射**：每个远端一对 display ↔ actual 前缀；需要多前缀时拆分远端。
- **裸本地路径（不带远端名）映射**：路径别名只作用于 `remote:path` 形态。
- **新增路径合法性校验**：local 远端继续复用既有挂载点校验（D4）。
- **远端配置之外的任何推断**：不为存量远端自动生成别名，需要管理员手工配置。
- **自由文本内的路径改写**：rclone 分片日志、错误详情等自由文本不做替换（§5.5）。
- **来源标记持久化**：任务表不动；「只有 别名入口创建的任务才还原」暂不实现（D10，后续单独确认）。

---

## 2. 配置模型：`remotes.params.dm_*`

### 2.1 键与语义

复用远端已有的 `params`（`map[string]string`，PG 中是 TEXT 存储的 JSON），新增两个可选键：

| 键 | 含义 | 示例 |
|---|---|---|
| `dm_path_display` | **展示/输入**前缀：用户看到并填写的路径前缀 | `/mnt/public-data/` |
| `dm_path_actual` | **实际**前缀：存储真实位置，仅内部执行使用 | `/mnt/public-data-a1/`、`cfs-volume-a/` |

**强烈建议两者都以 `/` 结尾**（目录型前缀）：

- 语义明确：一眼看出这是「目录前缀」，不是某个具体文件或桶名；
- 边界清楚：`/data/` 只匹配 `/data` 与 `/data/...`，不会吞掉兄弟路径 `/data-backup/...`；
- 与挂载点风格一致：local 远端的挂载点本身就以 `/` 结尾。

省略结尾的 `/` 目前仍可工作，服务端**不做强制校验**（改成强制会拒掉存量远端，且对外部
自动化是破坏性变更，需要单独的提交）。

> **尾斜杠约定与已知坏形态（TODO）**
>
> 只有当 `dm_path_actual` 带 `/`、而调用方传入的**实际根路径不带** `/` 时会出问题：
> 例如配置 `dm_path_display="/alias/"`、`dm_path_actual="/tmp/data/"`，任务写
> `source_fs="remote:/tmp/data"`。此时 `RestorePathAlias` 逐字符匹配失败，
> `displayPathForResolved` 返回空，Agent 拿不到 display 前缀，清单里所有**显示形态**的
> 绝对路径（`/alias/x`）都会被判 `outside_root`——文件其实是存在的。
>
> 不触发的组合：两端都不带 `/`；两端都带 `/`；display 带 `/` 而 actual 不带 `/`
> （还原只比对 actual）。也就是说，配置与调用方「风格一致」时永远安全。
>
> 后续若改成强制，需要：创建/更新校验 + 存量远端迁移说明 + 前端同步，
> 单独一个 commit（见 `internal/api/aliased.go` 的 `TODO(alias-trailing-slash)`）。

命名上刻意避开 `alias`/`prefix` 组合：两者都容易被读成「前缀」，而这里要区分的是
「给用户看的」与「实际存的」。也避免 `path_prefix` 与本仓库既有 `shard.path_prefix`
（分片相对路径）撞名。

- **同现才生效**：两个键都存在且非空、且不相等时视为开启；缺失/为空视为未配置（行为与现状一致）。
- 值与 `dm_region` 同级，都是**字符串**，因此不需要任何 schema 变更。
- 未配置别名的远端：`dm_path_display` / `dm_path_actual` 不出现，与历史行为逐字节一致。

### 2.2 校验（创建 / 更新远端时）

在 `handleCreateRemote` / `handleUpdateRemote` 的既有 `validateRemote` 流程内校验，失败统一 400：

1. **同现**：两个键同时缺失/为空，或同时非空；只给一个 → 400；
2. 两个值 `TrimSpace` 后都不含 `:`、不含空白字符（s3 桶前缀如 `cfs-volume-a/` 合法）；
3. **`dm_path_display != dm_path_actual`**（恒等映射无意义 → 400）；
   且 `dm_path_actual` 不能以 `dm_path_display` 开头（否则 actual 形态会被再次替换）；
4. **local 远端**：`dm_path_actual` 必须是绝对路径，且规范化（去尾部 `/`，`/` 保持）后是
   **每个非空挂载点**的字符串前缀（D5）；
5. **s3 等其它远端**：`dm_path_actual` 不要求以 `/` 开头；
6. 校验通过后把 `TrimSpace` 后的值写回 params（存储即规范值）。

> 尾斜杠风格不一致（如 `display="/bucket/"`、`actual="bucket"`）**不会被拒绝**：
> 拼接时统一按 `aliasJoin` 归一（`/bucket/-x` → `bucket/-x`），段边界不会丢失，
> 出口也能正确还原。只是这种写法阅读起来较难核对，文档与表单都建议保持一致。

### 2.3 与 `dm_region` 的统一约定

`dm_` 前缀在本仓库已有明确约定，别名配置沿用同一套规则：

| 约定 | 现状（`dm_region`） | 别名配置沿用后 |
|---|---|---|
| 含义 | 控制面调度元数据，非 rclone 连接参数 | 控制面路由元数据，非 rclone 参数 |
| 推送 Worker | `remoteRCParams` 在生成 rclone 配置前删除 | `remoteRCParams` 统一剥离所有 `dm_` 前缀键（不再逐个列举） |
| 配置哈希 | 哈希基于剥离后的 rclone 参数 | 改 别名配置**不会**触发 Worker 配置重推（无意义推送消失） |
| 非管理员可见 | `remoteForViewerCtx` 只保留 `dm_region` | 改为保留**全部 `dm_` 前缀键**（前端选择器需要 alias 才能展示 display 形态） |
| 必填 | `dm_region` 必填 | alias 两键均可选 |

> 结论：`dm_` 前缀仍是「控制面元数据」的统一标记；本特性只是新增两个键，
> 不改变 `params` 的存储结构，也不改变 Worker 侧的 rclone 配置形态。

### 2.4 更新语义

远端更新沿用既有 `params` 语义：**请求里带了 `params` 就整体替换**（`handleUpdateRemote` 现状）。
因此：

- 想保留别名：请求 params 里继续带上两个键；
- 想清除别名：请求 params 里不带这两个键（或置空字符串）；
- 只改 `mount_points` / `allowed_users` 而不传 `params`：沿用原值（与现状一致）。

前端表单始终提交当前编辑的完整 params，不会意外丢键。

---

## 3. 核心语义：入口替换 → 真实执行 → 出口还原

### 3.1 替换规则

远端 `R` 在 params 中配置 `dm_path_display = A`、`dm_path_actual = P`。命中的判定与拼接分两步：

1. **命中判定按路径段边界**（`aliasPrefixMatch`）：路径恰好等于 `A`，或 `A` 之后紧跟 `/`。
   这样 `A=/data` 不会误伤 `/data-backup`；`A=/data/`（带尾斜杠）行为相同。
   路径以 `A/` 形式（省略了 `A` 自己的尾斜杠）出现时也识别为别名根。
2. **拼接按 `aliasJoin` 归一**：`P` 与 `tail` 之间恰好保留一个 `/`，与 `P` 自身带不带尾斜杠无关。
   因此 `P="bucket"` 与 `P="bucket/"` 对 `/bucket/-x` 都得到 `bucket/-x`，不会拼成 `bucket-x`
   而丢掉段边界。

未命中 → 原样透传（D4）。

**场景 A（local）**：`A=/mnt/public-data/`，`P=/mnt/public-data-a1/`

| 输入 `R:path`（入口） | 落库/内部 `R:path` | 出口展示 |
|---|---|---|
| `阿里云cpfs-alias:/mnt/public-data/shared/public/a` | `阿里云cpfs-alias:/mnt/public-data-a1/shared/public/a` | `阿里云cpfs-alias:/mnt/public-data/shared/public/a` |
| `阿里云cpfs-alias:/mnt/public-data/`（别名根） | `/mnt/public-data-a1/`（等于挂载点 `/mnt/public-data-a1`，校验通过） | `/mnt/public-data/` |
| `阿里云cpfs-alias:/mnt/public-data-a1/user`（actual 形态） | 透传 → 在挂载点内，校验通过 | `/mnt/public-data/user`（在 `P` 下 → 还原） |
| `阿里云cpfs-alias:/mnt/other/...`（非挂载点） | 透传 → **不在任何挂载点内，既有校验拒绝（400）** | — |

**场景 B（s3）**：`A=/sharedfs/`，`P=cfs-volume-a/`

| 输入 `R:path`（入口） | 落库/内部 `R:path` | 出口展示 |
|---|---|---|
| `腾讯云s3:/sharedfs/a/b` | `腾讯云s3:cfs-volume-a/a/b` | `腾讯云s3:/sharedfs/a/b` |
| `腾讯云s3:/sharedfs/`（别名根） | `腾讯云s3:cfs-volume-a/` | `腾讯云s3:/sharedfs/` |
| `腾讯云s3:`（空路径 → 别名根） | `腾讯云s3:cfs-volume-a/` | `腾讯云s3:/sharedfs/` |
| `腾讯云s3:cfs-volume-a/x`（actual 形态） | 透传 | `腾讯云s3:/sharedfs/x` |
| `腾讯云s3:other-bucket/z`（非 display 前缀） | **透传（D4）** | `腾讯云s3:other-bucket/z`（原样） |
| `腾讯云s3:/sharedfs-x/a`（同名兄弟前缀） | **透传（按段不匹配）** | 原样 |

- `A` 允许含 `/`；`A == P` 视为无意义配置，保存远端时拒绝；
- **按段匹配**：`A=/sharedfs`（不带尾 `/`）同样不会匹配 `/sharedfs-x`，
  因为 `A` 之后必须紧跟 `/` 或结束；`A=/sharedfs/`（带尾 `/`）行为相同。
  两种写法都正确，**建议带尾部 `/`** —— 语义更明确，也更容易与挂载点风格对齐；
- 空路径（`R:`）在启用别名的远端上解释为别名根：先替换为 `P` 再执行业务（目录选择器根语义）。

### 3.2 入口/出口总览

```
用户/前端                           dataflux 内部                        UI 展示
R:/sharedfs/a ─入口替换→ R:cfs-volume-a/a ─现有业务→ 结果 ─出口还原→ R:/sharedfs/a
```

- **入口**：任务创建（含复制再提交）、paths-file 清单来源、远端目录浏览（list-dirs/list-files/stat）。
  先做 alias 替换（纯函数），再调用既有 `validateRemoteAccess` / `validateFSMountPoint` / `ResolveFs` / 调度逻辑。
- **内部**：任务 `source_fs/destination_fs/manifest_source`、shard 命令、调度器、Worker、rclone 全链路
  **只见actual 形态**；`ResolveFs`/`RewriteCopyFsForRegion`/scheduler `describeFsSide` **零改动**。
- **出口**：所有普通用户可见且携带数据路径的响应（§5），统一把actual 形态还原为 display 形态。

### 3.3 幂等性

- 入库值恒为actual 形态；出口还原后的 display 形态再经入口替换，得到与入库值相同的actual 形态（round-trip 恒等）；
- 入口替换对未配置 alias 的远端、未命中前缀的路径是恒等函数（原样返回）。

---

## 4. 入口清单（覆盖普通用户可见接口）

### 4.1 任务创建（sync / landing / warmup / insight，含复制再提交）

`buildAndCreateTask`（`internal/api/openapi.go`）在**一切校验之前**：

1. 对 `source_fs` / `destination_fs` 做 alias 替换（纯替换，未命中原样）；
2. `filter_paths`：把命中源远端 display 前缀的**绝对行**转成actual 形态，再交给
   `normalizeInlineFilterPaths` 以真实源根相对化；相对行/其它远端行原样。

随后按现状执行 `validateRemoteAccess` → `validateFSMountPoint` → 类型检查 → `ResolveFs`/调度，
因此访问控制与挂载点校验都作用于**替换后的actual 形态**。

> **路径可用性校验的单一入口**：`validateFSMountPoint` 自身在做挂载点判断前也会调用一次
> 别名入口替换。这样即使某个调用方忘了提前转换（包括未来新增的校验），
> 「路径是否可用」的判断也永远基于actual 形态，不会误报
> `路径 "..." 不在远端 "..." 的任何挂载点内`。为避免actual 形态被二次替换，配置校验要求
> `dm_path_actual` 不能以 `dm_path_display` 开头。

复制任务：`GET /api/tasks/{id}` 已返回 display 形态（§5.1），前端原样回填并重新提交，入口替换幂等；
无需前端特殊处理。

### 4.2 清单来源上传（paths-file）

`handleUploadPathsFile`（`internal/api/api.go`）：`form.source_fs` 命中 alias 时先替换为actual 形态，
再做 `validateRemoteAccess` 与 remote split；本地文件上传不涉及远端路径。

### 4.3 远端目录浏览（创建同步任务时的目录/文件选择）

这是本版明确要求覆盖的部分。三个端点的入参形态不同，规则必须写清：

| 端点 | 入参 | 处理 |
|---|---|---|
| `GET /api/fs/list-dirs` | `fs`（必填）、`remote`（可选子路径）、`region` | `remote` **非空**时只替换 `remote`（display → actual）；`remote` 为空时替换 `fs` 的路径部分，其中 `fs = name:`（空路径）在已配置别名的远端上视为别名根，替换为 `dm_path_actual`；其余透传 |
| `GET /api/fs/list-files` | 同上 + `search` | 同上 |
| `GET /api/fs/stat` | `fs`（可能是完整 `name:path`，也可能 `name:` + `remote`） | 别名替换规则同上：`remote` 非空 → 只替换 `remote`；`remote` 为空 → 对 `fs` 的路径部分替换（含空路径 → 别名根）。**仅 bucket 后端保留 `remote` 的尾斜杠** |

> **为什么二者互斥**：rclone 的 `fs` 与 `remote` 是「根 + 相对子路径」的关系。
> 前端目录浏览器固定发 `fs=name:`、`remote=<当前目录>`；路径存在校验（`checkPath`）则把完整
> 路径放在 `fs` 里、`remote` 传空。两个位置不能同时替换，否则会把前缀拼两次。

补充说明：

- **响应不变**：三个端点返回的目录名/文件名是**相对名**，不带远端前缀，因此出口无需转换。
- **尾斜杠语义（list 与 stat 不同）**：
  - list-dirs / list-files 的 `aliasFSBrowse` 会去掉 `remote` 的尾斜杠。rclone 的
    `operations/list` 在 Ceph/S3 这类 bucket 后端收到带 `/` 的 `remote` 时，会把该前缀
    当成不存在的对象而返回空列表；目录浏览器发出的别名形态天然带尾斜杠，所以这里统一去掉。
  - `GET /api/fs/stat` 走 `aliasFSStat`，只对 bucket 后端保留 `remote` 的尾斜杠。bucket
    后端的 `operations/stat` 用尾斜杠区分「同名对象」与「同名前缀目录」：
    `fs=remote:&remote=dir/` 是目录，`fs=remote:&remote=dir` 是同名对象。若在这里也剪掉
    尾斜杠，split 形态就会与完整路径形态对同一目标给出相反的 `is_dir`。
    非 bucket 后端没有这种歧义，`aliasFSStat` 与 `aliasFSBrowse` 一样裁掉 `remote` 的
    尾斜杠：split 形态 `fs=nas:&remote=/data/file.txt/` 在改造前就裁成 `/data/file.txt`
    并报文件存在；若保留 `/`，`localStatPathForWorker` 会把 `file.txt/` 交给
    `os.Lstat`，POSIX 返回 ENOTDIR，Agent 归为 UNKNOWN，接口变成 502。
    裁剪只作用于 `remote`，不改写完整路径形态的 `fs`：`fs=nas:/data/file.txt/` 不走
    `remote`，改造前同样在 POSIX `lstat` 报 ENOTDIR、接口 502；普通文件选择不会为
    local/sftp 补尾斜杠，本次不为它放宽 POSIX 语义（S3 的完整路径目录形态仍保留尾斜杠）。
  - list 端点的同名冲突兜底在 Server 的 `listTopLevelForBrowse`：仅当目标 bucket 远端
    返回 `is a file not a directory`，或未带 `/` 的列表只有一条与路径叶子同名的记录时，
    给 `remote`（或根）补 `/` 重试一次。重试有内容就返回该结果；重试为空或重试本身失败时
    保留原始结果（原始错误或单条记录列表），不会把文件当成空目录，也不会让重试的无关
    错误覆盖原始错误。
- 前端交互：启用别名的远端在目录选择器里以 display 形态展示（挂载点、根路径、选择结果），
  提交给上述端点的是 display 形态，服务端替换后交给 rclone。
- **S3 目录选择携带尾斜杠**：远端类型为 `s3` 时，目录选择器选中的目录会在最终路径末尾补
  `/`，让后续 stat 与任务 `source_fs` 都按「前缀目录」解释；同名对象与前缀目录并存时，
  不补 `/` 会解析到对象。
- `checkPath`（创建任务时的路径存在性检测）走 `GET /api/fs/stat`，因此自动获得同样处理。
- 访问控制与区域校验顺序不变：先替换、再 `validateRemoteAccess`、再调度。

示例（场景 A）：

| 请求 | 服务端实际执行 |
|---|---|
| `fs=阿里云cpfs-alias:`（无 `remote`） | 列 `/mnt/public-data-a1/`（别名根 = actual 前缀根） |
| `fs=阿里云cpfs-alias:`、`remote=/mnt/public-data/user/x` | 列 `/mnt/public-data-a1/user/x` |
| `fs=阿里云cpfs-alias:/mnt/public-data/user/x`（`remote` 为空） | 同上（整体替换后按其路径列） |
| `fs=阿里云cpfs-alias:/mnt/other` | 透传，由 rclone/既有逻辑处理（不额外拒绝） |

### 4.4 重跑 / 编辑 / 删除

- **重跑（scan）**：读库得到的actual 形态直接走挂载点校验与 scan，**不做 别名转换**（D7）。
- **编辑（PATCH）**：只改 schedule/priority 等，不含 fs 字段，无需转换。
- **删除/停止/公开/分享**：不涉及路径。

### 4.5 管理员接口（非普通用户，但保持同一套规则）

- `POST /api/insight/manifests`（数据洞察清单创建）：对 `source_fs` / `destination_fs` / `manifest_fs`
  先替换再校验与调度；
- `POST /api/admin/diff-manifests`：同上（管理员调试入口）。

> 这些接口当前仅管理员可用。统一处理不会改变管理员行为，也避免后续向普通用户开放时出现不一致。

---

## 5. 出口清单（覆盖普通用户可见接口）

### 5.1 任务视图（list / get / SSE / 创建与更新响应 / 分享）

统一在**视图副本**上还原，绝不落库、绝不触碰执行对象：

| 接口 | 视图构造点 | 还原字段 |
|---|---|---|
| `GET /api/tasks`（含公开任务、分享可见任务） | `stripFilterPaths` → `taskEventView` | `source_fs` / `destination_fs` / `manifest_source` |
| `GET /api/tasks/{id}`（详情、复制预填） | `taskDetail` → `taskDetailView` | 同上（含详情里的 filter_paths 头部，见 §5.5） |
| `POST /api/tasks/sync·landing·warmup·insight`（创建响应） | `stripFilterPaths` | 同上 |
| `PATCH /api/tasks/{id}`（更新响应） | `stripFilterPaths` | 同上 |
| SSE `task_updated`（列表/详情/分享页同源） | `stripFilterPaths` | 同上 |

还原规则（`RestorePathAlias`）：`p` 为空 ← 原样；`p` 以 alias 开头 ← 原样（幂等）；
`p` 以 actual 前缀开头 ← `display + tail`；否则原样。

### 5.2 任务分片列表

`GET /api/tasks/{id}/shards`（含分享链接访问）返回的 `shardView` 含两个**完整路径**字段：

- `full_path`：源端完整路径（由 `task.source_fs + shard.path_prefix` 解析得到）；
- `dest_full_path`：目标端完整路径。

处理方式：先把 `task.source_fs/destination_fs + path_prefix` 拼接成actual 形态，
还原成 display 形态后再交给既有 `ResolveFs` 解析为展示值。**执行/调度不使用这些字段**，只用于展示。

### 5.3 数据洞察 / 差异清单视图

| 接口 | 还原字段 |
|---|---|
| `GET /api/insight/tasks`、`GET /api/insight/tasks/{id}` | `source_fs` / `destination_fs` / `manifest_fs` |
| `GET /api/insight/manifests`、`GET /api/insight/manifests/{id}` | `source_fs` / `destination_fs` / `manifest_fs` |
| `GET /api/admin/diff-manifests`、`/{id}` | 同上（管理员调试视图） |

> 当前洞察接口的数据仅管理员可见（非管理员列表为空），仍统一处理以保持口径一致。

### 5.4 数据洞察 CSV 导出

`GET /api/tasks/{id}/insight/export.csv`：每行 `path` 列由
`task.source_fs + snapshot.path_prefix` 拼出完整路径（与 §5.2 同一计算），同样先还原为 display 形态再输出。

### 5.5 明确**不**还原的接口（相对路径 / 自由文本）

以下接口的字段本身不含远端前缀，或属于自由文本，替换会引入错误，因此**保持原样**：

| 接口 | 原因 |
|---|---|
| `GET /api/tasks/{id}/filter-paths` | 条目已相对化到源根（`sub/a.txt`），不含远端前缀；alias 只改变源根前缀，相对部分相同，无需转换 |
| `GET /api/tasks/{id}` 内的 `filter_paths` | 同上（入口已相对化） |
| `GET /api/tasks/{id}/insight/history` | `path_prefix` 是快照相对路径（相对源根），不含远端名 |
| `GET /api/tasks/{id}/errors`、`GET /api/shards/{id}/logs` | rclone/错误自由文本，含真实挂载路径；替换文本内容风险高且无稳定结构，保持原样 |
| `GET /api/tasks/{id}/shards` 的 `path` 查询参数 | 过滤的是分片的**相对路径**前缀（`shard.path_prefix`），不是完整 fs 形态，故不转换（该接口的返回字段按 §5.2 还原） |
| `GET /api/tasks/stats`、`GET /api/workers*`、`GET /api/regions` | 不含数据路径（只有区域码/计数） |

### 5.6 远端配置回显

- 管理员：`GET /api/remotes`、`GET /api/remotes/{id}` 返回完整 `params`（含两个 `dm_path_*` 键）；
- 普通用户：`remoteForViewerCtx` 只保留 `dm_` 前缀键（现改为保留全部 `dm_*`，不再只保 `dm_region`），
  因此选择器能读到 别名配置；其余连接参数继续剥除。

---

## 6. 数据模型与迁移：无变更

### 6.1 无新字段

- `remotes` 不加列：配置在既有 `params` TEXT(JSON) 里；
- `tasks` / `diff_manifest_tasks` 不加列：不做来源标记（D10）；
- `migrations.LatestVersion` / `RequiredVersion` 保持现状（37），不新增迁移文件。

### 6.2 store 层

配置只存在 `remotes.params`（既有 TEXT/JSON 列），因此 **store 层无需改动**：

- `internal/store/remote.go`：`params` 的读写已覆盖新键，`remoteColumns` 不变；
- `internal/store/task.go` / `diff_manifest.go`：不做来源标记，无列读写；
- `internal/model/remote.go`：不加结构体字段；配置在 `remote_alias.go` 里通过 `Params` 读取（§7.1）；
- Memory store 同样无需改动（`MustDeepCopy` 整体拷贝 params）。

`internal/store/remote_prefix_alias_test.go` 只加一条回归：带 `dm_*` 键的 params 在
PG / Memory 上创建、按 ID/名称读取、列表、整体替换后都能无损往返。

---

## 7. 服务端实现要点

### 7.1 模型层：从 params 解析配置

`internal/model/remote_alias.go`（唯一配置读取与纯转换处）：

```go
// 控制面元数据键（dm_ 前缀，不推送到 Worker 的 rclone 配置）
const (
    PathDisplayParamKey = "dm_path_display" // 用户可见/输入的展示前缀
    PathActualParamKey  = "dm_path_actual"  // 存储真实的实际前缀
)

// PathAliasEnabled 返回该远端是否启用了路径别名：
// 两个键都存在且非空、且不相等。
func (r *Remote) PathAliasEnabled() bool

// PathDisplayValue / PathActualValue 读取并 Trim（供校验与前端展示复用）
func (r *Remote) PathDisplayValue() string
func (r *Remote) PathActualValue() string

// ApplyPathAlias 入口替换（纯函数）：p 为空 → (actual, true)（别名根）；
// p 以 display 开头 → (actual + tail, true)；否则 (p, false)。
func (r *Remote) ApplyPathAlias(p string) (string, bool)

// RestorePathAlias 出口还原：p 为空或以 display 开头 → 原样；
// p 以 actual 开头 → display + tail；否则原样。
func (r *Remote) RestorePathAlias(p string) string

// ValidatePathActualWithinMountPoints local 远端挂载点公共前缀校验（D5）
func (r *Remote) ValidatePathActualWithinMountPoints() bool
```

要点：所有读取都走 `Params`，**不新增结构体字段**；`Params` 为 nil 时视为未配置。

### 7.2 api 层入口函数（`internal/api/aliased.go`）

```go
// aliasFsIn 解析 remote 名并从 params 读配置；未配置/未命中原样返回。
func (s *Server) aliasFsIn(fs string) (path string, remote *model.Remote, changed bool)
func (s *Server) aliasFsInSimple(fs string) string
func (s *Server) aliasFsFieldsIn(fs ...*string)

// 浏览端点专用：按「remote 非空只替换 remote，否则替换 fs 路径部分」的互斥规则
// 归一化两个位置（空路径在已配置 alias 的远端上视为 别名根）。
func (s *Server) aliasFsBrowse(fs, remote string) (string, string)

// 内联 filter_paths：把命中源远端 display 前缀的绝对行换成actual 形态
func (s *Server) aliasFilterPathsIn(sourceFS string, paths []string) []string

// 出口还原（视图副本）
func (s *Server) aliasTaskView(task *model.Task)
func (s *Server) aliasDiffManifestView(t *model.DiffManifestTask) *model.DiffManifestTask
func (s *Server) aliasFsOut(fs string) string
func (s *Server) aliasResolvedPath(fs, prefix string) string // 供分片全路径/CSV 使用
```

### 7.3 出口接线点（只改视图副本）

| 位置 | 覆盖出口 |
|---|---|
| `stripFilterPaths` | 任务列表、SSE、创建/更新响应、`taskViewForUserWithCatalog`、分享视图 |
| `taskDetail` | `GET /api/tasks/{id}`、复制预填 |
| `insightViewFromTask` / `manifestView` | 洞察任务列表/详情、洞察清单列表/详情、差异清单视图 |
| `humaListShards`（`full_path` / `dest_full_path`） | 分片列表 |
| `handleExportInsightCSV` | CSV 每一行的 `path` |
| `remoteForViewerCtx` | 普通用户可见的远端配置（保留 `dm_*`） |

`shardFullPath` / `shardDestFullPath` 增加一个「先还原、再 ResolveFs」的重载，仅供展示路径使用；
调度/下发路径仍走原函数，避免执行侧受展示逻辑影响。

### 7.4 参数剥离与可见性

- `remoteRCParams`：由「逐个删除 `dm_region/local_root/dm_key_file`」改为
  「删除全部 `dm_` 前缀键 + `local_root` + `dm_key_file`」，
  保证 别名配置不会进入 Worker 的 rclone 配置，也不会改变 `ConfigHash`；
- `remoteForViewerCtx`：非管理员保留**所有 `dm_` 前缀键**（`dm_region` + 两个 别名键），
  其余 params 继续剥除；
- `business_metrics.go` 里的远端快照目前只取 `dm_region/sftp_enabled/root`，与执行无关，
  本版不新增 alias 字段（如需展示再单独加）。

### 7.5 前端调用约定（与 §4.3 对应）

- 目录选择器对 启用别名的远端展示 display 形态（根路径 = `dm_path_display`；挂载点 =
  `dm_path_display + mount[len(dm_path_actual):]`）；
- 浏览请求：`fs=<name>:`、`remote=<display 形态路径>`；`checkPath` 用完整 `fs=<name>:<alias 路径>`；
- 任务创建提交的就是 display 形态，服务端替换。

---

## 8. 前端改动（`web/`）

### 8.1 类型与 API

- `Remote` 类型无需新增字段（`params` 已是 `Record<string,string>`）；
- `remotes.ts` 的 create/update body 不变（params 里带 `dm_path_display`/`dm_path_actual`）；
- 新增小工具：从 `remote.params` 读取 别名配置（`dm_path_display` / `dm_path_actual`）。

### 8.2 远端表单 `RemoteFormPage.tsx`

- 在「区域」之后、类型专属配置之前加「路径别名（Prefix Alias）」区块，两个输入框直接写
  `params.dm_path_display` / `params.dm_path_actual`；
- 文案：`remote:<dm_path_display>/子路径` 提交后按 `dm_path_actual` 执行，其余路径透传；留空关闭；
  两值须同时填写、不能相同，且 actual 不能以 display 开头；文件系统远端要求 actual
  是所有挂载点的公共前缀（如 `/mnt/`）；
- 提交时与 params 一起提交（清空即不带这两个键）。

### 8.3 远端列表 `RemotesPage.tsx`

- 新增「路径别名」列：`params.dm_path_display` 为空显示 `—`，否则 `alias → prefix`（超长截断 + title）。

### 8.4 路径选择与浏览 `RemotePathPicker.tsx`（+ `FileBrowser.tsx`）

- 无挂载点远端（s3 等）：配置 alias 时浏览器起始路径从 `""` 改为 `dm_path_display`；
- local 远端：挂载点下拉展示 display 形态（`dm_path_display + mount[len(dm_path_actual):]`），
  提交 `remote:<alias>/挂载点/子路径`；
- 粘贴识别：同时接受 display 形态与actual 形态的挂载点/路径前缀；
- 其余逻辑不变（`checkPath` 仍走 `/api/fs/stat`，服务端负责替换）。

### 8.5 任务创建/详情/列表页

- 复制预填用 `getTask` 返回的 display 形态，直接回填；重新提交走入口替换幂等；
- 详情/列表字段文本由后端还原，页面零改动；
- 分片列表/CSV 导出由后端还原，页面零改动。

---

## 9. 测试计划

| 层 | 用例 |
|---|---|
| model | `ApplyPathAlias` / `RestorePathAlias` 全表（空路径、别名根尾 `/`、tail 逐字符、未命中透传）；`PathAliasEnabled` 同现/异或/恒等；从 params 读取（缺失/空串/合法）；round-trip 幂等。 |
| store | **不新增用例**：无列读写变化；补一条回归——params 更新后 别名键随 `params` 整体替换（PG + Memory）。 |
| api（入口） | 场景 A/B 全表；`fs` 浏览两种互斥形态（`remote` 子路径 / 完整 `fs` 路径）；`validateFSMountPoint` 对 display 形态放行、对非挂载点仍 400（含 local 远端创建任务全流程）；paths-file `source_fs`；创建任务（4 种类型）；复制再提交幂等；未配置 启用别名的远端逐字透传（回归）。 |
| api（出口） | list/get/SSE/创建更新响应/分享视图；`shards` 的 `full_path`/`dest_full_path`；CSV 导出每行 `path`；洞察/差异清单视图；明确不还原的接口（filter-paths、insight history、errors/logs）保持原样。 |
| api（配置） | params 中 alias 的校验全表（同现、含 `:`、含空白、相等、local 前缀规则）；普通用户 `GET /api/remotes` 保留 `dm_*`、其余参数剥除；`remoteRCParams` 剥离全部 `dm_` 键且不进入 ConfigHash。 |
| 集成 | memory store 全流程：管理员配 alias → 创建任务（display 形态）→ 落库actual 形态 → 调度分片 `Fs` 为actual 形态 → 视图还原 display 形态 → scan 重跑actual 路径不受影响。 |
| 前端（vitest） | 表单区块显示/校验/清空提交（写入 params）；列表列三种渲染；选择器 别名根浏览与挂载点显示替换。 |
| 全量 | `go test ./...`、`go vet ./...`、`web: npm run build` + `vitest`。 |

---

## 10. 升级与兼容性

- **零 schema 变更**：不需要迁移，`LatestVersion` / `RequiredVersion` 保持 37；
- 存量远端 `params` 里没有这两个键 → 行为与现状完全一致（全部转换函数恒等）；
- 存量任务落库为 actual 形态，重跑不受影响（D7）；启用别名后其视图会按当前配置还原（D10）；
- **启用别名不破坏任何存量调用方**：actual 形态与其它前缀的路径照常透传（D4）；
- API 响应没有新增字段：配置通过既有 `params` 暴露（管理员全量、普通用户 `dm_*` 子集）；
- 前端无需数据迁移：表单/列表直接读写 params 键。

---

## 11. 落地提交与文件地图

按「转换原语 → 接口接线 → 前端 → 文档」切成四个可独立阅读的提交：

1. `feat(remote-alias): add path alias conversion primitives`
   - `internal/model/remote_alias.go`：配置读取（`PathDisplayParamKey` / `PathActualParamKey`）、
     段边界匹配（`aliasPrefixMatch`）、归一拼接（`aliasJoin`）、`ApplyPathAlias` /
     `RestorePathAlias`、`ValidatePathActualWithinMountPoints`；
   - `internal/api/aliased.go`：唯一应用转换的地方（入口 `aliasFSIn` / `aliasFSBrowse` /
     `aliasFilterPathsIn`、出口 `aliasFSOut` / `aliasTaskView` / `aliasDiffManifestView` /
     `aliasResolvedDisplay`），以及配置校验 `validateRemoteAliasParams`；
   - `internal/model/remote_alias_test.go`：转换全表，含对象存储形态与尾斜杠矩阵。
2. `feat(api): rewrite paths at every user-visible entry and exit`
   - 入口：`buildAndCreateTask`（`internal/api/openapi.go`）、`handleUploadPathsFile`、
     `handleFsListDirs` / `handleFsListFiles`（`internal/api/api.go`）、
     `humaFsStat`、`createDiffManifestTask`（`internal/api/diff_manifest.go`）；
   - 出口：`stripFilterPaths` / `taskDetail`（`internal/api/error_history.go`）、
     `insightViewFromTask` / `manifestView`（`internal/api/insight_tasks.go`）、
     分片全路径（`shardFullPath` / `shardDestFullPath`）、CSV 导出（`internal/api/insight_export.go`）、
     差异清单视图（`internal/api/diff_manifest.go`）；
   - 配置：`validateRemote`、`remoteRCParams` 剥离全部 `dm_`、`remoteForViewerCtx` 保留 `dm_*`
     （均在 `internal/api/api.go`）；
   - `internal/store/remote_prefix_alias_test.go`：params 在 PG / Memory 上无损往返。
3. `feat(web): configure and browse remote path alias from params`
   `web/src/pages/RemoteFormPage.tsx` / `RemotesPage.tsx` /
   `web/src/components/shared/RemotePathPicker.tsx` 及其测试。
4. `docs(remote-alias): document the params-based alias design`（本文 + README +
   `remote-access-control.md` 的引用）。

**维护入口**（改这块逻辑时只需动一处）：

| 要改的东西 | 改哪里 |
|---|---|
| 命中判定 / 拼接规则 / 出口还原 | `internal/model/remote_alias.go`（纯函数） |
| 新增一个入口或出口 | `internal/api/aliased.go` 里已有的 helper，调用即可 |
| 配置项校验 | `internal/api/aliased.go` 的 `validateRemoteAliasParams` |
| 「路径是否可用」的判断 | 统一经 `validateRemoteFS`（`internal/api/api.go`），它组合访问控制与挂载点约束 |

---

## 12. 验收清单

| 操作 | 预期 |
|---|---|
| `GET /api/remotes`（管理员） | `params` 含 `dm_path_display`/`dm_path_actual`；列表出现「路径别名」列 |
| `GET /api/remotes`（普通用户） | 只返回 `dm_*` 键，凭据不泄露，alias 可见 |
| 阿里云 CPFS：创建任务选 `/mnt/public-data/shared/public/a` | 落库 `阿里云cpfs-alias:/mnt/public-data-a1/shared/public/a`，执行与现状一致 |
| 阿里云 CPFS：提交 `/mnt/other/...` | 既有挂载点校验 400（非新规则） |
| 腾讯云 S3：创建任务选 `/sharedfs/a/b` | 落库 `腾讯云s3:cfs-volume-a/a/b` |
| 腾讯云 S3：提交 `other-bucket/z` | 透传落库，执行与现状一致 |
| `GET /api/fs/list-dirs?fs=腾讯云s3:` | 返回真实桶前缀根（别名根）下的子目录 |
| `GET /api/fs/list-files?fs=腾讯云s3:&remote=/sharedfs/a` | 按 `cfs-volume-a/a` 列出 |
| `GET /api/fs/stat?fs=腾讯云s3:/sharedfs/a/b.txt` | 按 `cfs-volume-a/a/b.txt` 探测 |
| `GET /api/tasks/{id}`、列表、SSE、分享视图 | actual 路径还原为 display 形态 |
| `GET /api/tasks/{id}/shards` | `full_path`/`dest_full_path` 还原为 display 形态 |
| `GET /api/tasks/{id}/insight/export.csv` | 路径列还原为 display 形态 |
| `GET /api/tasks/{id}/filter-paths`、`/insight/history` | 相对路径，保持原样 |
| 复制该任务再提交 | 幂等：仍落库actual 形态 |
| 调度分片 / Worker | 收到actual 路径，S3 / local 均按真实配置执行 |
| 修改 别名配置后 | 不触发 Worker 配置重推（hash 不含 `dm_*`），视图按新配置还原 |
| 重跑存量任务 / 未配置 启用别名的远端 | 行为与现状一致 |

---

## 13. 已知风险与注意

| 风险/注意 | 说明 | 缓解 |
|---|---|---|
| 纯字符串前缀误匹配 | `A=/mnt/public-data`（不带尾 `/`）会匹配 `/mnt/public-data-x/...` | 按需求方「完全字符串替换」执行；文档与表单文案强调目录型前缀带尾 `/`。 |
| 误敲前缀静默透传（s3） | 拼错的 display 前缀路径会透传执行，可能指向不存在的桶 | 按 D4 执行，属预期；local 远端由既有挂载点校验兜底。 |
| 视图还原污染执行 | 出口还原若误改 store/调度对象，会破坏真实执行 | 只改视图副本；执行链路零改动；分片/CSV 使用独立的展示函数。 |
| 透传任务回显（D10） | 以actual 形态创建的任务只要在 `dm_path_actual` 下也会显示 display 形态 | 本版不落库来源标记（不新增字段）；如确需区分，后续单独确认存储方案。 |
| 空路径语义 | `remote:` 在 启用别名的远端被解释为 别名根（替换为actual 前缀） | 与目录选择器根语义一致，文档固定。 |
| local 片段级前缀 | D5 允许 `/mn` 这类前缀，替换后需逐字符拼接 | 严格按「`P + tail`」拼接（不做段落归一），非法结果由既有挂载点校验拦截。 |
| `dm_` 前缀冲突 | 未来若有人配置以 `dm_` 开头的真实 rclone 参数会被剥离 | `dm_` 已是控制面保留前缀（`dm_region` 先例），文档与表单校验中复用该约定。 |
| 配置改动后的展示漂移 | 管理员改 `dm_path_actual` 后，旧任务actual 路径不在新前缀下则不还原 | `RestorePathAlias` 原样保留actual 形态；文档注明。 |
| 自由文本不还原 | 分片日志/错误详情仍显示actual 路径 | 明确列为非目标（§5.5）；排障时可对照 别名配置。 |

---

## 14. Review 点（本版结论）

1. **配置存储**：写入 `remotes.params` 的 `dm_path_display` / `dm_path_actual`，**不新增字段、不做迁移**。
2. **入口/出口范围**：覆盖全部普通用户可见接口，含 `list-dirs` / `list-files` / `stat`（§4.3）、
   分片全路径（§5.2）、CSV 导出（§5.4）。
3. **来源标记**：不落库；出口按当前配置「尽力还原」，透传任务同样会还原——**待后续单独确认**是否
   需要引入严格来源标记（若需要，再讨论不新增字段的可行存储方式）。
4. **D5 公共前缀校验**：允许 `/mn`、`/` 这类片段/根级前缀，且允许规范化后等于某个挂载点本身。
5. **别名根（空路径）**：在 fs 浏览端点解释为 `dm_path_actual` 根；前端浏览器起始路径为 `dm_path_display`。
