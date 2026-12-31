# 远端访问控制（Remote Access Control）

本文是远端 Remote 按认证用户做访问控制的设计文档：说明哪些用户可以看到 / 使用哪些远端，
后端如何过滤与校验，前端如何配置白名单。实现前需先 review 本文；实现时按文末顺序执行。

> 相关的远端配置同步机制见 [`remote-config-sync.md`](remote-config-sync.md)；
> 认证体系（IAM 用户名、管理员判定、匿名开发环境）见 [`iam-integration.md`](iam-integration.md)。

---

## 1. 背景与目标

部分存储远端只面向特定业务用户开放（如某些 S3 远端只给具体业务线使用、部分文件存储集群），
不应展示给全部登录用户。需要：

- 在远端上配置「认证用户」白名单，方便新增 / 减少；
- 限制只对**非管理员**生效，管理员始终可见、可使用全部远端；
- 按 **IAM 用户名**（`auth.User.Username`）匹配白名单；
- 过滤后，`GET /api/remotes` 与 `GET /api/remotes/{id}` 的返回随认证用户而定；
- 任务创建、远端浏览（fs list / stat）与远端清单来源同样校验，避免绕过 UI 直接引用无权远端。

**非目标（本文不涉及）**：远端 path alias（同一存储同时具备 S3 与文件存储两种协议，
调用方传文件存储路径时由 dataflux remote 做一次路径映射）。该需求与本文正交，
设计与实施计划见 [`remote-prefix-alias.md`](remote-prefix-alias.md)。

## 2. 权限规则

远端新增字段 `allowed_users: []string`（空 = 全员可用）。对某个请求用户 `u`：

| 场景 | 可见 / 可用 |
|---|---|
| `u` 是管理员（`IsAdmin == true`，含匿名开发环境的 `anonymousAdmin`） | ✅ 全部远端 |
| `allowed_users` 为空 | ✅ 全部登录用户可用 |
| `allowed_users` 包含 `u.Username` | ✅ 仅白名单用户可用 |
| `allowed_users` 不包含 `u.Username`（非管理员） | ❌ 不可见（list 过滤掉，get / 使用类接口返回 403） |

匹配依据选 **Username 而非 Subject（`iam:<sub>`）**：Username 可读、与表单输入一致，
便于运维手工维护白名单；代价是用户改名后需同步更新白名单。Subject 稳定但不可读，
不适合「方便新增 / 减少」的手工维护模式。

大小写规范化：IAM 解析时已把 Username 转小写（`internal/auth/iam.go` `strings.ToLower`），
因此白名单在**写入时统一 ToLower**，匹配时两侧都转小写再比较，避免 `Alice`
这类大小写配不上。

## 3. 数据模型与迁移

### 3.1 模型

`internal/model/remote.go`：

```go
// AllowedUsers 限制可使用该远端的认证用户名（IAM 登录名，已 ToLower 规范化）。
// 空表示全部认证用户可用；仅对非管理员生效，管理员不受限制。
// 不带 omitempty：管理员视角空白名单序列化为 []，与非管理员被剥掉后的 null 区分。
AllowedUsers []string `json:"allowed_users"`
```

### 3.2 迁移

新增 `migrations/000037_remote_allowed_users.up.sql`：

```sql
ALTER TABLE remotes ADD COLUMN IF NOT EXISTS allowed_users TEXT NOT NULL DEFAULT '[]';
```

`migrations/000037_remote_allowed_users.down.sql`：

```sql
ALTER TABLE remotes DROP COLUMN IF EXISTS allowed_users;
```

JSON 文本列，与 `mount_points` 同惯例。

## 4. 存储层

`internal/store/remote.go`（PG 与 Memory 同步）：

- `scanRemote`、`CreateRemote`、`UpdateRemote`、`GetRemote`、`ListRemotes` 读写 `allowed_users`；
- `UpdateRemote` 语义与其他数组字段（`mount_points`）一致：
  - 请求 `allowed_users` 为 `nil`（未传）→ **保留原值**；
  - 请求传 `[]`（显式清空）→ 清空白名单（远端回到全员可用）。

## 5. API 层

### 5.1 请求字段与规范化

`internal/api/api.go` 的 `remoteRequest` 增加：

```go
AllowedUsers []string `json:"allowed_users"`
```

创建 / 更新共用同一 normalize 逻辑：trim → `ToLower` → 去掉空串 → 去重（保持首次出现顺序）；
用户名内部含空白字符（如 `"a b"`）视为非法，返回 400。

### 5.2 可见性判定（fail-closed）

```go
// remoteVisibleTo 判定一个远端对当前用户是否可见：管理员不受限；
// 未配置白名单全员可用；否则按 IAM 用户名（小写）精确匹配。
// nil 用户一律拒绝（fail-closed）：鉴权开启时不应出现 nil 用户，
// 一旦出现宁可拒绝也不放行；匿名开发环境走 anonymousAdmin 的 IsAdmin 分支。
func remoteVisibleTo(u *auth.User, r *model.Remote) bool {
    if u == nil { return false }
    if u.IsAdmin { return true }
    if len(r.AllowedUsers) == 0 { return true }
    return slices.Contains(r.AllowedUsers, strings.ToLower(u.Username))
}
```

### 5.3 列表 / 详情接口

- `humaListRemotes`（`internal/api/openapi.go`）：改为 `Store.ListRemotes()` 全量 →
  按 `remoteVisibleTo` 过滤 → 内存分页。`total` 为**过滤后**的总数，分页正确；
  远端是小集合（管理员级配置量），内存过滤最简单可靠。
- `humaGetRemote`：远端不存在返回 404；存在但当前用户无权访问返回 **403**，
  错误信息带远端名（如 `无权访问远端 "xxx"`）。
- `remoteForViewerCtx`：非管理员分支在原有「仅保留 `dm_region`、去掉 `sync`」之外，
  额外剥掉 `allowed_users` 字段（`out.AllowedUsers = nil`），保持非管理员响应简洁。
  管理员仍拿到完整字段（含白名单，供管理页展示）。
- 防探测取舍见第 9 节「已知问题与后续」：当前统一用 403，不隐藏远端存在性。

### 5.4 删除死代码

`handleListRemotes` / `handleGetRemote`（`internal/api/api.go`）实际未挂路由
（GET 走 huma），连同仅其使用的 `remoteForViewer` 包装函数一并删除（已 grep 确认
`remoteForViewer` 只被这两个死 handler 引用，无测试引用）；
`remoteForViewerCtx` 与 `remoteListResponse` 保留。`Store.ListRemotesPage`
仍被 `ListRemotes` 内部使用，保留。

### 5.5 创建 / 更新远端

`handleCreateRemote` / `handleUpdateRemote` 本就要求管理员（`requireAdmin`），
因此**白名单只能由管理员配置**，符合「限制只针对非管理员」的设定。
两个 handler 在构造 / 更新 `Remote` 时带上 normalize 后的 `AllowedUsers`。

### 5.6 用户目录接口（白名单补全）

新增 `GET /api/users`（`internal/api/users.go`，管理员专用，`requireAdmin`）：

- 数据源为**任务表的创建者**（`Store.ListTaskOwners`，见
  `internal/store/task_query.go` 的 PG / Memory 两个实现），与任务列表
  「创建者」筛选同一来源：`SELECT owner, MAX(owner_display_name), COUNT(*)
  FROM tasks WHERE owner <> '' GROUP BY owner`，走 `tasks_owner_idx`。
- 选它而非会话目录的原因：会话只覆盖「此刻在线」的人，重启/多副本/退出后
  即丢失；任务表天然是「谁创建过工作」的持久记录，覆盖全量历史创建者。
- 映射规则（`taskOwnersToUsers`）：legacy 行的 `owner` 本身就是用户名，直接
  采用；IAM 行的 `owner` 是 `iam:<sub>` 这类不可读主键，改用任务的
  `owner_display_name`（与「创建者」筛选展示的值一致）作为用户名候选，缺失
  显示名的 IAM 行不下发（否则会把不可读主键当用户名）。用户名统一 ToLower、
  去重、按用户名排序。
- 支持 `?q=` 包含过滤（用户名 + 显示名），供前端输入即筛。
- 这个「创建过任务」的目录同时充当存在性校验的来源（见 8.2 节），语义是
  「从未创建过任务」，而非「IAM 上一定不存在」。

## 6. 任务创建时校验

在 `buildAndCreateTask`（`internal/api/openapi.go`）的既有挂载点校验旁增加
远端访问校验，覆盖 sync / landing / warmup / insight 四个创建端点。
「复制任务」也走同一创建链路：`web/src/pages/TasksPage.tsx` 复制按钮跳转
`#/tasks/new?copy=<id>`（insight 为 `/insight/new?copy=`），TaskCreatePage 回填
表单后仍提交同一 `POST /api/tasks/{type}` → `buildAndCreateTask`；insight 清单复制
走 `handleCreateInsightManifest`（`internal/api/diff_manifest.go`），同样被下文覆盖。

```go
// validateRemoteAccess 校验用户是否有权使用 fs 引用的远端。
// bare 本地路径（无 remote 前缀）不在此拦截；未知 remote 名按现状透传
// （见下方 TODO，后续统一处理防探测问题）。
func (s *Server) validateRemoteAccess(user *auth.User, fs string) error {
    colon := strings.Index(fs, ":")
    if colon <= 0 { return nil }
    remote, ok := s.Store.GetRemoteByName(fs[:colon])
    if !ok { return nil } // TODO(remote-access): 未知 remote 名透传，与受限远端 403 存在差异，可探测远端是否存在；后续统一策略
    if !remoteVisibleTo(user, remote) {
        return fmt.Errorf("无权使用远端 %q，该远端仅对指定用户开放", fs[:colon])
    }
    return nil
}
```

- 对 `SourceFS`、`DestinationFS`（洞察任务仅源端）各校验一次；拒绝返回 **403**。
- insight 清单创建（export / diff，`handleCreateInsightManifest`，
  `internal/api/diff_manifest.go:44`）对 `source_fs` / `destination_fs` / `manifest_fs` 同样校验。
- **存量任务、重跑、调度与 Worker 远端下发不受影响**：调度器与配置下发走
  `Store` 直读，不经 HTTP 过滤，已创建的任务照常执行。

## 7. 其他使用类接口校验（403）

### 7.1 远端浏览接口 `/api/fs/*`

`GET /api/fs/list-dirs`（`internal/api/api.go:4737`）、`GET /api/fs/list-files`
（api.go:4789）、`GET /api/fs/stat`（api.go:4879）接受任意 `fs` 查询参数直接调度
Worker 列举 / stat，当前只要求登录即可调用，会泄露受限远端的目录、文件名与元信息。
三个 handler 在解析 `fs` 后、调度 Worker 前统一加一道：

```go
// 非管理员无权浏览受限远端；bare 路径与未知 remote 名透传（同第 6 节 TODO）。
if err := s.validateRemoteAccess(user, fs); err != nil {
    writeError(w, http.StatusForbidden, err)
    return
}
```

### 7.2 远端清单来源 `POST /api/tasks/{id}/paths-file`

`handleUploadPathsFile`（api.go:1740）的 `source_fs` 表单字段会把任意远端路径设为
任务的清单来源（走 `handleRemoteManifestSplit` → Worker 读取）。`loadOwnedTask`
已返回 user（当前被 `_` 丢弃），改接住；`form.sourceFS != ""` 时先
`validateRemoteAccess(user, form.sourceFS)`，拒绝返回 **403**。list-first copy 与
diff precheck 走同一路径，一个检查全盖住。

## 8. 前端改动

### 8.1 类型与 API

- `web/src/api/types.ts`：`Remote` 增加 `allowed_users?: string[]`；
- `web/src/api/remotes.ts`：`createRemote` / `updateRemote` 的 body 增加
  `allowed_users?: string[]`。

### 8.2 远端表单（`web/src/pages/RemoteFormPage.tsx`）

「认证用户」区块在**创建 / 修改 / 复制三种模式下统一**为与文件系统「挂载点」
完全同风格的逐行编辑：每个用户名一个输入框，框后「删除」按钮（仅剩一个时删除
变为清空），底部虚线「+」按钮追加一行；编辑/复制时回填 `remote.allowed_users`。
每行输入框带动态下拉自动补全（`UserRow`）：

- **数据源**：`GET /api/users`（管理员专用，见 5.6 节）返回**创建过任务的用户**
  目录（`{username, display_name}`，与任务列表「创建者」筛选同源），
  React Query `['users']` 缓存 + 60s staleTime，所有行共享一次请求；
- **输入即筛**：按键时按前缀在目录中匹配，下拉显示前 8 个候选项（用户名 +
  显示名）；支持 ↑/↓ 移动、回车选择、Esc 关闭；选中后自动完成存在性校验。
  目录不可用（403/网络错误）时仍可自由输入，仅无下拉；
- **存在性校验**：失焦或选中候选项时，把用户名与目录精确比较；不在「创建过
  任务」目录里的行实时显示黄色警告图标（`WarningIcon`，aria-label
  「暂无登录记录，可能不存在」）并弹 warn 提示，不用文字角标以免歧义。
  **管理员操作只给警告、不阻塞**
  （提交时汇总弹一条 `以下认证用户没有登录记录，可能不存在：…` 后照常调用后端
  保存）。行内容编辑后重新进入未校验状态，目录加载完成后自动补校验（覆盖
  编辑/复制回填的场景）。
- **重复用户名**：同一用户名在第二行及以后出现时（trim + ToLower 后比较），
  该行同样显示黄色警告图标（aria-label「用户名重复」），提交时弹一条
  「已自动去重（保留首次出现）」。同样**只提醒不阻止**：`normalizeAllowedUsers`
  在提交前按首次出现去重，后端 `normalizeAllowedUsers` 亦去重，两层一致。

说明文案：「留空表示全部认证用户可用；仅对非管理员生效，管理员不受限制。」
提交 body 带上 `allowed_users`（每行 trim、ToLower、去空、去重）；编辑时始终
显式传当前值（清空即传 `[]`，与后端「`[]` 清空白名单」语义对应）。

> 存在性校验基于「创建过任务的用户」目录，语义是「从未创建过任务」而非
> 「IAM 一定不存在」：没有创建过任务（或 IAM 行缺 display_name）的用户不会
> 出现在目录里。提示文案因此不写成绝对的用户不存在。后续 iam 若提供用户
> 目录接口（skill 参考内暂无），可在 handleListUsers / `web/src/api/users.ts`
> 替换数据源而不改 UI 契约。

### 8.3 远端列表（`web/src/pages/RemotesPage.tsx`）

表格新增「认证用户」列：

| 数据 | 展示 |
|---|---|
| `allowed_users` 为空（管理员视角，全员可用） | `全部用户` |
| 有值（管理员视角） | 用户名以顿号连接，超长截断 + `title` 悬浮完整内容 |
| 字段缺失（非管理员视角，被剥掉） | `—` |

### 8.4 任务创建页

`RemotePathPicker` 无需改动：远端列表被过滤后，非管理员只能选到自己有权使用的远端。

## 9. 已知问题与后续工作

- **防探测（本期明确不做）**：无权访问统一返回 403 且错误信息带远端名，会暴露
  「该远端存在且受限」；同时未知 remote 名仍透传，与受限远端 403 存在差异，可据此
  探测远端是否存在。实现时在 `validateRemoteAccess`、`humaGetRemote` 与 fs 三个
  handler 处写 `TODO(remote-access)` 注释说明该取舍，留待后续统一策略（如未知
  remote 名同样拒绝、错误信息去远端名等）。
- **公开任务的端点是服务端解析的**：任务视图（列表与详情）额外带
  `source_remote` / `destination_remote`（`{name, type, region}`），由服务端
  对**整张 remote 表**解析，**故意绕过** `remoteVisibleTo`。理由：读取一个已公开
  的任务，与被允许*使用*它引用的远端是两件事；后者由白名单决定，前者只关乎任务
  描述的可读性。该摘要只含 name/type/region，不含凭据与 `allowed_users`，与
  `remoteForViewerCtx` 已对非管理员暴露的控制面字段同级。若无此字段，非白名单
  用户看公开任务时源端/目标端会退化成 `—`（前端曾靠 `listRemotes` 反查，而那份
  列表对他们是过滤后的）。
- **用户名改名**：白名单按 Username 匹配，用户改名后需管理员同步更新远端白名单
  （见第 2 节取舍说明）。
- **path alias**：S3 ↔ 文件存储双协议的路径前缀映射，**已实现**，见
  [`remote-prefix-alias.md`](remote-prefix-alias.md)（配置存 `remotes.params` 的
  `dm_path_display` / `dm_path_actual`，不新增数据库字段）。

## 10. 测试计划

- **store（PG + Memory）**：`allowed_users` 持久化 / 读取 round-trip；
  update 未传保留原值、传 `[]` 清空。
- **api**：
  - 管理员：list 全量可见；get 任意远端成功；响应含 `allowed_users`；
  - 非管理员：list 仅含「白名单空 + 含自己」的远端，total 与分页正确；
    get 无权远端 → 403；响应不含 `allowed_users` 字段；
  - create / update：保存与清空白名单；normalize 去空去重、ToLower；含空白用户名 → 400；
  - 任务创建：非管理员引用受限远端 → 403；白名单内用户 / 不受限远端 / 管理员
    → 放行；bare 路径与未知 remote 名透传；
  - `/api/fs/list-dirs`、`/api/fs/list-files`、`/api/fs/stat`：非管理员访问受限远端 → 403；
  - paths-file `source_fs` 引用受限远端 → 403；受权远端 → 放行；
  - 白名单大小写不一致（如存 `alice`，IAM 侧解析后为小写）能正常匹配；
  - `remoteVisibleTo(nil, …) == false`（fail-closed）。
- **前端**：编辑 / 创建模式认证用户行增删与回填；输入即筛下拉（前缀匹配、
  仅 8 条、↑↓/回车/Esc）；失焦 / 选中 / 目录加载完成后的存在性校验与行内警告
  图标；不存在的用户名提交只给 warning、不拦截；重复用户名显示警告图标且提交
  时去重；目录不可用时仍可输入；列表「认证用户」列三种形态渲染。
- **迁移**：沿用 `migrations_test.go` 惯例。

## 11. 实施顺序与提交拆分

1. migration + model + store（含 store 测试）；
2. api：`remoteVisibleTo`、list / get 过滤（403）、任务创建与 fs / paths-file
   校验、删除死代码、TODO 注释、`GET /api/users` 用户目录（含 api 测试）；
3. 前端：认证用户逐行编辑 + 动态下拉补全 + 存在性校验 + 列表列（含前端测试）；
4. 全量验证：`go test ./...`、`npm run build`、`vitest`；本地起服务用
   admin / 受限用户 / 白名单用户三种身份手动核对 list / get / 创建任务 / 远端浏览；
5. 提交（英文 conventional 风格）：
   - `feat(api): restrict remote visibility and usage by allowed users`
     （含 migration / model / store / api / 测试）
   - `feat(web): manage remote allowed users in form and list`
   - 可选：README 文档索引补充本文链接。

## 12. 内部归档远端 `dm-manifest-archive`

数据洞察导出清单的属性 TSV 需要归档到对象存储，供用户下载。为此 Server 会在
`applyRemoteSnapshotToAgent` 里往配置快照**额外注入**一条 rclone `s3` 远端：

```go
const internalArchiveRemoteName = "dm-manifest-archive"
```

### 它是什么

| 项 | 值 |
|---|---|
| 类型 | rclone `s3` |
| 来源 | `cmd/server/main.go` 用**同一份** `ManifestStoreConfig` 构造（endpoint / region / AK / SK / force_path_style） |
| 可见性 | **不在 `Store.ListRemotes()` 里**，因此任何用户 API 都无法读写它 |
| 用途 | Worker 用 `CopyFile` 把 `source-files.attrs.tsv`（以及 `source-files.issues.tsv`）直推到桶里 |
| 构造 | `api.InternalArchiveRemote(manifestCfg)`；未配置桶时返回 nil，不会注入 |
| 下发 | `applyRemoteSnapshotToAgent` 在排序后的用户远端**之后**追加，保证配置版本哈希稳定 |

bucket 只出现在 `destination_remote` 的**路径首段**：rclone 的 s3 后端没有
bucket 参数（`internal/rclonemodel/remote_params.go` 的 s3 白名单只有
endpoint/region/acl），所以 remote 本身只配到 endpoint 一级，不会叠加成
`bucket/bucket/key`。

### 安全面变化

这是本功能**唯一**扩大攻击面的地方，必须明确记录：

1. **对象存储凭据会下发到每一台 Worker。** 任何能读 Worker 上
   `rclone.conf` 的人都能拿到 AK/SK。这与既有「s3 类型远端本就会把凭据推给
   Worker」的攻击面同级，但**范围从「配置了 s3 远端的 Worker」扩大到「所有
   Worker」**。
2. **它不可被任何用户经 API 读写。** 因为它不在 `Store.ListRemotes()` 里，
   `GET/POST/PUT/DELETE /api/remotes*` 都看不到它，`validateRemoteFS` 也不会
   放行以它为前缀的任务路径。
3. **首次启用会触发一次全量 config 推送。** 追加项改变了
   `remote_config_version` 的 sha256（`applyRemoteSnapshotToAgent` 用
   `proto.MarshalOptions{Deterministic: true}` 对整个快照做哈希），所有
   Worker 会重新同步一次配置。这是可接受的（只在启用时发生一次），但上线
   窗口内要预期。

### 未配置对象存储时

`ManifestStore == nil` 时不注入远端、不归档，`attrs-file` 接口返回 404，
详情页只展示 Worker 侧路径。行为与引入该功能之前完全一致。

### 本地验证归档（临时 S3）

下载走的是「302 到公开对象 URL」，所以本地 mock 必须允许匿名读：

```bash
# rclone 自带 S3 服务端，无需额外依赖
rclone serve s3 --addr 0.0.0.0:9000 /tmp/dataflux-s3        # 不传 --auth-key

DATAFLUX_MANIFEST_S3_ENDPOINT=http://<本机 LAN IP>:9000 \
DATAFLUX_MANIFEST_S3_BUCKET=dataflux-manifests \
DATAFLUX_MANIFEST_S3_ACCESS_KEY=any DATAFLUX_MANIFEST_S3_SECRET_KEY=any \
DATAFLUX_MANIFEST_S3_PREFIX=dataflux/manifests \
DATAFLUX_MANIFEST_S3_PUBLIC_BASE_URL=http://<本机 LAN IP>:9000/dataflux-manifests \
DATAFLUX_MANIFEST_S3_ACL= \
  ./deploy/local/up.sh
```

两个坑：

1. **`PUBLIC_BASE_URL` 必须带桶名**。`manifeststore.ObjectURL` 只做 `base + "/" + key`，
   而 object key 不含桶，所以少了桶名会 404 `The specified bucket does not exist`。
   生产上这个值就是 CDN/网关上的桶前缀。
2. **`--auth-key` 会让匿名 GET 被拒**（400）。rclone 的 S3 服务端在配置了 auth-key 后
   只接受签名请求，而下载是匿名的。生产用 Ceph RGW 的 `public-read` ACL；
   本地要么不开 auth-key，要么把 `ACL` 打开并确认服务端支持。

Endpoint 必须是 Worker 能访问的地址（容器/远端主机视角），`127.0.0.1` 只对本机有效。
