# DataFlux IAM 认证鉴权接入说明

本文说明 DataFlux 如何接入企业 IAM，包括 OAuth/OIDC 登录、IAM ABAC 鉴权、资源类型和动作注册、角色及策略配置，以及免认证部署方式。

DataFlux 只支持 IAM OAuth/OIDC 浏览器登录，并由 IAM ABAC 对每个业务 API 进行权限判断。DataFlux 不接收企业账号密码，不直接访问 LDAP，也不维护本地用户和静态管理员名单。

## 1. 环境信息

IAM 地址、租户名称、租户 ID 和 OAuth Client 凭证均由部署环境提供。下表使用示例占位值，请替换为实际环境的值：

| 配置项 | 示例值 |
| --- | --- |
| IAM OIDC Issuer | `https://iam.example.com/iam` |
| 租户名称 | `example` |
| 租户 ID | `<tenant-id>` |
| IAM 管理平台 | `https://iam.example.com` |

不同部署环境应使用各自独立的 IAM Client 和租户配置，不要混用。

## 2. OAuth Client 注册

每个环境应单独注册一个 Confidential OAuth Client。需要向 IAM 管理员提供：

| 字段 | 内容 |
| --- | --- |
| Client 名称 | `dataflux` |
| Client 类型 | Confidential Client |
| Grant Type | Authorization Code、Refresh Token |
| Redirect URI | `https://<dataflux-domain>/api/auth/iam/callback` |
| Post Logout Redirect URI | `https://<dataflux-domain>/login` |
| Scope | `openid profile email` |

Redirect URI 和 Post Logout Redirect URI 必须与部署地址完全一致，包括协议、域名、路径和端口。

IAM 管理员返回的 `clientId` 和 `clientSecret` 属于环境级凭据。`clientSecret` 必须存放在 Kubernetes Secret 或其他密钥管理系统中，不得提交到 Git。

## 3. 服务端配置

示例配置：

```text
DATAFLUX_AUTH_DISABLED=false
DATAFLUX_AUTH_COOKIE_SECURE=true
DATAFLUX_IAM_ISSUER=https://iam.example.com/iam
DATAFLUX_IAM_CLIENT_ID=<iam-client-id>
DATAFLUX_IAM_CLIENT_SECRET=<iam-client-secret>
DATAFLUX_IAM_REDIRECT_URL=https://<dataflux-domain>/api/auth/iam/callback
DATAFLUX_IAM_POST_LOGOUT_REDIRECT_URL=https://<dataflux-domain>/login
DATAFLUX_IAM_TENANT_NAME=example
DATAFLUX_IAM_TENANT_ID=<tenant-id>
DATAFLUX_IAM_SCOPES=openid profile email
DATAFLUX_IAM_RESOURCE_SERVICE=dataflux
DATAFLUX_IAM_RESOURCE_REGION=*
DATAFLUX_IAM_HTTP_TIMEOUT_SECONDS=3
DATAFLUX_IAM_AUTHORIZATION_CACHE_SECONDS=300
DATAFLUX_IAM_TOKEN_ISSUER=iam
DATAFLUX_IAM_BEARER_AUTH_ENABLED=true
DATAFLUX_IAM_JWKS_CACHE_SECONDS=1800
DATAFLUX_IAM_INTROSPECTION_CACHE_SECONDS=120
# LDAP 登录 Token 默认可用（BEARER_AUDIENCES 默认 ldap），见第 12 节
```

未设置时，`DATAFLUX_IAM_BEARER_AUTH_ENABLED` 默认 `true`，`DATAFLUX_IAM_BEARER_AUDIENCES` 默认 `ldap`。`DATAFLUX_IAM_TENANT_ID` 没有默认值，必须由部署环境配置。

推荐部署方式下：

1. 浏览器访问 DataFlux 时自动跳转到 IAM 登录。
2. IAM 回调 DataFlux 后，由 DataFlux 创建本地 Session Cookie。
3. 每个业务 API 都使用当前 IAM Access Token 调用 IAM 鉴权接口。
4. IAM 返回 `allowed=false` 时，DataFlux 返回 HTTP 403。
5. IAM 不可用或响应无法解析时，DataFlux 默认拒绝访问，不降级放行。

DataFlux 同时支持 `Authorization: Bearer <token>`。JWT Token 会校验 RS256 签名、`kid`、`exp`、Issuer、Audience 和租户；`pat_` Token 通过 IAM Introspection 接口校验。API 客户端用 LDAP 账号获取 Token 的方式见第 12 节。

## 4. IAM 资源类型注册

### 4.1 资源路径规则

IAM 的资源路径支持以下形式：

```text
*
users/{userId}
users/*
projects/{project_id}/resources/*
```

含义如下：

- `*`：匹配该资源类型下的全部资源和集合操作。
- `{variable}`：匹配一个动态路径段，例如 `{taskId}`。
- `prefix/*`：匹配指定前缀下的全部资源。
- 多层路径使用 `/` 分隔，变量名使用 `{}` 包裹。

DataFlux 当前的资源 ID 都是单层路径；同时，创建、列表和批量查询等集合操作会使用 `*`。因此资源类型注册统一使用 `*`，具体资源权限仍可在权限策略中按 ID 收窄。

### 4.2 需要注册的资源类型

在 IAM 管理平台的“资源管理”中注册以下 10 个资源类型：

| 服务名 | 资源类型 | 资源路径 | 说明 | 实际资源示例 |
| --- | --- | --- | --- | --- |
| `dataflux` | `dataflux` | `*` | DataFlux 应用级资源 | `dataflux/*` |
| `dataflux` | `dataflux_task` | `*` | 数据同步任务 | `dataflux_task/<taskId>` |
| `dataflux` | `dataflux_landing` | `*` | 数据归档任务 | `dataflux_landing/<taskId>` |
| `dataflux` | `dataflux_warmup` | `*` | 数据预热任务 | `dataflux_warmup/<taskId>` |
| `dataflux` | `dataflux_insight` | `*` | 数据洞察任务及历史快照 | `dataflux_insight/<taskId>` |
| `dataflux` | `dataflux_shard` | `*` | 任务分片及分片执行状态 | `dataflux_shard/<shardId>` |
| `dataflux` | `dataflux_worker` | `*` | Worker 注册、查询和调度资源 | `dataflux_worker/<workerId>` |
| `dataflux` | `dataflux_remote` | `*` | Rclone Remote 及远端目录资源 | `dataflux_remote/<remoteId>` |
| `dataflux` | `dataflux_conflict` | `*` | 同步冲突资源 | `dataflux_conflict/<conflictId>` |
| `dataflux` | `dataflux_event` | `*` | 事件流资源 | `dataflux_event/stream` |

资源类型必须使用小写字母、数字和下划线。服务名固定为 `dataflux`，不要把环境名、租户名或个人用户名写入资源类型。

## 5. IAM 资源动作注册

Action 格式为：

```text
资源类型:PascalCase动作名
```

在 IAM 管理平台的“资源动作”中注册以下动作，并关联对应资源类型。

### 5.1 应用级动作

| 资源类型 | Action | 说明 |
| --- | --- | --- |
| `dataflux` | `dataflux:Admin` | DataFlux 超级管理员，可执行全部操作 |

### 5.2 Task 动作（数据同步）

| 资源类型 | Action | 说明 | 对应 API |
| --- | --- | --- | --- |
| `dataflux_task` | `dataflux_task:Create` | 创建同步任务 | `POST /api/tasks` |
| `dataflux_task` | `dataflux_task:List` | 查看同步任务列表 | `GET /api/tasks` |
| `dataflux_task` | `dataflux_task:Read` | 查看任务、任务分片和任务冲突 | `GET /api/tasks/{id}` 等 |
| `dataflux_task` | `dataflux_task:Update` | 修改任务或上传路径文件 | `PATCH /api/tasks/{id}` 等 |
| `dataflux_task` | `dataflux_task:Delete` | 删除任务 | `DELETE /api/tasks/{id}` |
| `dataflux_task` | `dataflux_task:Execute` | 扫描、启动或停止任务 | `POST /api/tasks/{id}/scan` 等 |

#### 5.2.1 任务创建者的重试/停止：IAM 动作 + 所有权

重试/停止类接口仍由 IAM Guard 校验动作，IAM 通过后 handler 再校验任务所有者。两层缺一不可：

| 操作 | API | IAM 动作 | 所有权 |
| --- | --- | --- | --- |
| 重跑/停止任务 | `POST /api/tasks/{id}/scan`、`/stop` | `dataflux_task:Execute` | owner 或 admin |
| 重试全部失败分片 | `POST /api/tasks/{id}/retry-failed-shards` | `dataflux_task:Execute` | owner 或 admin |
| 重试单个分片 | `POST /api/shards/{id}/retry` | `dataflux_shard:Retry` + 父任务类型的 `Create`（`dataflux_task:Create` / `dataflux_landing:Create` / `dataflux_warmup:Create` / `dataflux_insight:Create`，资源为该父任务 `<type>/<taskId>`） | owner 或 admin |

重试单个分片会重新执行父任务已创建的工作，因此除了路由上的 `dataflux_shard:Retry`，
handler 还会按父任务的存储类型再次向 IAM 校验其 `Create` 动作；任一未通过即 403，
IAM 不可用时 fail-closed 返回 503，且不会改动分片状态。管理员仍绕过这两项检查。
因此要让普通用户能重试自己的失败任务/分片，不需要改代码，只需要在 `DataFluxUser`
角色策略里同时授予这些 Action（资源仍是通配；`dataflux_task:Create` 对同步任务通常已随创建能力授予）：

```json
{
  "Effect": "Allow",
  "Action": ["dataflux_task:Execute"],
  "Resource": ["urn:dataflux:*:dataflux_task/*"]
},
{
  "Effect": "Allow",
  "Action": ["dataflux_shard:Retry"],
  "Resource": ["urn:dataflux:*:dataflux_shard/*"]
},
{
  "Effect": "Allow",
  "Action": ["dataflux_task:Create"],
  "Resource": ["urn:dataflux:*:dataflux_task/*"]
}
```

效果：IAM 决定「能不能用这个功能」，所有权决定「能操作哪个任务」。非 owner 即使有动作
也会返回 404（不是 403），无法借接口探测任务是否存在；没有动作的用户在 Guard 层得到 403，
控制台对应按钮（`/api/auth/me` 的 `task.execute` / `shard.retry`）也不会显示。

重试接口还会拒绝 canceled / canceling / deleting 任务，以及 scan manifest 已回退、
需要重新扫描的任务。

### 5.3 Landing 动作（数据归档）

| 资源类型 | Action | 说明 | 对应 API |
| --- | --- | --- | --- |
| `dataflux_landing` | `dataflux_landing:Create` | 创建归档任务（含单分片重试时的父任务校验） | `POST /api/tasks/landing`；`POST /api/shards/{id}/retry` 的父任务为 landing 时也校验它 |
| `dataflux_landing` | `dataflux_landing:List` | 进入归档任务页（菜单能力） | `GET /api/auth/me` 的 `landing.list`；`GET /api/tasks?task_type=landing` 本身是 task-scoped 读 |
| `dataflux_landing` | `dataflux_landing:Read` | 查看归档任务详情（菜单/能力） | `GET /api/auth/me` 的 `landing.read`；`GET /api/tasks/{id}` 等读接口由所有权/公开状态决定 |
| `dataflux_landing` | `dataflux_landing:Delete` | 删除归档任务 | `DELETE /api/tasks/{id}`（按存储的 task_type 识别为 landing 后映射） |
| `dataflux_landing` | `dataflux_landing:Execute` | 扫描、启动、停止或重试失败分片 | `POST /api/tasks/{id}/scan`、`/stop`、`/retry-failed-shards`（landing） |
| `dataflux_landing` | `dataflux_landing:Update` | 修改归档任务配置、上传/重新上传路径清单或生成分享链接（可选） | `PATCH /api/tasks/{id}`、`POST /api/tasks/{id}/paths-file`、`POST /api/tasks/{id}/share` 等（landing） |

数据归档采用和同步任务相同的划分：**读按所有权/公开可见性、写由 IAM、菜单走能力**。

| 操作 | 鉴权方式 |
|---|---|
| `GET /api/tasks?task_type=landing`、`GET /api/tasks/{id}` 及其分片/错误/日志等读接口 | 不查 IAM；store 按 owner 过滤，非 owner 只能读 `is_public=true` 的任务或持有效分享凭据。`landing.list` / `landing.read` 能力来自 `/api/auth/me` 的 IAM 批查询，用于控制归档菜单/页面入口 |
| `POST /api/tasks/landing`（含 `is_public=true`） | IAM `dataflux_landing:Create` on `dataflux_landing/*`；不再有 `user.IsAdmin` 硬限制 |
| `POST /api/tasks/{id}/paths-file`（landing 清单模式，首次上传或重新上传） | IAM `dataflux_landing:Update` on `dataflux_landing/<taskId>` + 所有权，与同步任务一致；仅持五动作角色（无 `Update`）时返回 403，不能上传清单文件，但仍可直接粘贴清单创建 |
| `DELETE /api/tasks/{id}` | IAM `dataflux_landing:Delete` on `dataflux_landing/<taskId>`，通过后 handler 再校验所有权 |
| `POST /api/tasks/{id}/scan`、`/stop`、`/retry-failed-shards` | IAM `dataflux_landing:Execute` on `dataflux_landing/<taskId>` + 所有权 |
| `POST /api/shards/{id}/retry`（分片属于 landing 任务） | 路由校验 `dataflux_shard:Retry`；handler 在所有权通过后再校验父任务的 IAM `dataflux_landing:Create`（on `dataflux_landing/<taskId>`），两者缺一不可；未授予 `Create` 返回 403，IAM 故障返回 503 |
| `PUT /api/tasks/{id}/visibility` | 不查 IAM，仅所有者（管理员不能替其他所有者公开/取消公开），与同步任务一致 |
| `PATCH /api/tasks/{id}`、`POST /api/tasks/{id}/share`、`POST /api/tasks/{id}/paths-file` 等修改 | IAM `dataflux_landing:Update` on `dataflux_landing/<taskId>` + 所有权（可选动作；未授予时返回 403，不影响创建、公开、执行、删除） |

`DELETE`/`PATCH`/`scan` 等 URL 只带任务 ID，不含任务类型；Guard 会按存储的 `task_type` 判断是否 landing，再把 `dataflux_task:*` 的写动作改写为 `dataflux_landing:*`。查询失败时 fail-closed（503），不会回退到 `dataflux_task:*`。
`PATCH` 中修改 `transfers`（并发传输数）与 `max_shards_per_worker`（每 Worker 分片上限）对 landing 同样可用，均校验 `dataflux_landing:Update`。

普通用户只需 `dataflux_landing:Read` + `dataflux_landing:List` 即可进入归档页并只读查看公开（或自己创建）的归档任务。若要让某类用户创建归档任务，再授予 `dataflux_landing:Create`；需要删除/重跑/停止则同时授予 `Delete` / `Execute`（见 7.2.1）。

### 5.4 Warmup 动作（数据预热）

| 资源类型 | Action | 说明 | 对应 API |
| --- | --- | --- | --- |
| `dataflux_warmup` | `dataflux_warmup:Create` | 创建预热任务 | `POST /api/tasks?task_type=warmup` |
| `dataflux_warmup` | `dataflux_warmup:List` | 查看预热任务列表 | `GET /api/tasks?task_type=warmup` |
| `dataflux_warmup` | `dataflux_warmup:Read` | 查看预热任务详情 | `GET /api/tasks/{id}`（仅 warmup 类型） |
| `dataflux_warmup` | `dataflux_warmup:Delete` | 删除预热任务 | `DELETE /api/tasks/{id}`（仅 warmup 类型） |
| `dataflux_warmup` | `dataflux_warmup:Execute` | 扫描、启动或停止预热任务 | `POST /api/tasks/{id}/scan` 等（仅 warmup 类型） |

### 5.5 Insight 动作

| 资源类型 | Action | 说明 | 对应 API |
| --- | --- | --- | --- |
| `dataflux_insight` | `dataflux_insight:Create` | 创建洞察任务 | `POST /api/tasks?task_type=insight` |
| `dataflux_insight` | `dataflux_insight:List` | 查看洞察任务列表 | `GET /api/tasks?task_type=insight` |
| `dataflux_insight` | `dataflux_insight:Read` | 查看洞察任务详情、历史快照和目录统计 CSV | `GET /api/tasks/{id}/insight/history`、`GET /api/tasks/{id}/insight/export.csv` |
| `dataflux_insight` | `dataflux_insight:Delete` | 删除洞察任务 | `DELETE /api/tasks/{id}`（仅 insight 类型） |
| `dataflux_insight` | `dataflux_insight:Execute` | 扫描、启动或停止洞察任务 | `POST /api/tasks/{id}/scan` 等（仅 insight 类型） |

### 5.6 Shard 动作

| 资源类型 | Action | 说明 | 对应 API |
| --- | --- | --- | --- |
| `dataflux_shard` | `dataflux_shard:Read` | 查看单个或批量分片进度 | `GET /api/shards/{id}/progress` 等 |
| `dataflux_shard` | `dataflux_shard:Retry` | 重试单个失败分片（配置后普通用户可重试自己的任务） | `POST /api/shards/{id}/retry` |
| `dataflux` | `dataflux:Admin` | 处置结果丢失的独立 rcd 分配 | `POST /api/shards/{id}/resolve-rcd-assignment` |

### 5.7 Worker 动作

| 资源类型 | Action | 说明 | 对应 API |
| --- | --- | --- | --- |
| `dataflux_worker` | `dataflux_worker:Read` | 查看 Worker | `GET /api/workers` |
| `dataflux_worker` | `dataflux_worker:Update` | 修改 Worker 调度状态 | `POST /api/workers/{id}/scheduling` |
| `dataflux_worker` | `dataflux_worker:Delete` | 删除 Worker | `DELETE /api/workers/{id}` |

Worker 由 Agent gRPC 连接动态登记，不暴露 HTTP 注册或心跳接口。HTTP Worker 管理操作全部需要 IAM 鉴权。

### 5.8 Remote 动作

| 资源类型 | Action | 说明 | 对应 API |
| --- | --- | --- | --- |
| `dataflux_remote` | `dataflux_remote:Create` | 创建 Remote | `POST /api/remotes` |
| `dataflux_remote` | `dataflux_remote:Read` | 查看 Remote | `GET /api/remotes`、`GET /api/remotes/{id}` |
| `dataflux_remote` | `dataflux_remote:Browse` | 浏览远端目录 | `GET /api/fs/list-dirs` |
| `dataflux_remote` | `dataflux_remote:Update` | 修改 Remote | `PUT /api/remotes/{id}` |
| `dataflux_remote` | `dataflux_remote:Delete` | 删除 Remote | `DELETE /api/remotes/{id}` |

### 5.9 Conflict 动作

| 资源类型 | Action | 说明 | 对应 API |
| --- | --- | --- | --- |
| `dataflux_conflict` | `dataflux_conflict:List` | 查看冲突列表 | `GET /api/conflicts` |
| `dataflux_conflict` | `dataflux_conflict:Resolve` | 处理冲突 | `POST /api/conflicts/{id}/resolve` |

### 5.10 Event 动作

| 资源类型 | Action | 说明 | 对应 API |
| --- | --- | --- | --- |
| `dataflux_event` | `dataflux_event:Read` | 订阅 DataFlux 事件流 | `GET /api/events` |

## 6. URN 和策略资源范围

按照 IAM 接入文档，URN 格式为：

```text
urn:服务名:区域:资源类型/资源路径
```

DataFlux 示例：

```text
urn:dataflux:*:dataflux/*
urn:dataflux:*:dataflux_task/7a882ea4-95b4-4dde-9919-7f616e27f99a
urn:dataflux:*:dataflux_landing/*
urn:dataflux:*:dataflux_warmup/*
urn:dataflux:*:dataflux_insight/*
urn:dataflux:*:dataflux_worker/worker-node-01
urn:dataflux:*:dataflux_event/stream
```

权限策略可以使用通配符：

```text
urn:dataflux:*:dataflux/*
urn:dataflux:*:dataflux_task/*
urn:dataflux:*:dataflux_landing/*
urn:dataflux:*:dataflux_warmup/*
urn:dataflux:*:dataflux_insight/*
urn:dataflux:*:dataflux_worker/*
urn:dataflux:*:dataflux_event/stream
```

租户通过 IAM Token 和 `x-tenant-name: example` 请求头识别，不属于 URN 的组成部分。部署环境需按 IAM 管理平台的实际配置填写租户 ID，用于 IAM 端点的租户上下文。若 IAM 管理平台生成的 URN 模板与本文不同，应以平台实际生成值为准，并同步修改 DataFlux 的 URN 构造逻辑和策略，保证二者逐字匹配。

## 7. 角色和权限策略

### 7.1 DataFluxAdmin

管理员角色只需要一个应用级 Action：

```json
{
  "Version": "1",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["dataflux:Admin"],
      "Resource": ["urn:dataflux:*:dataflux/*"]
    }
  ]
}
```

配置步骤：

1. 创建权限策略 `DataFluxAdminPolicy`。
2. 将上面的 `dataflux:Admin` 和资源范围配置到策略中。
3. 创建角色 `DataFluxAdmin`。
4. 将 `DataFluxAdminPolicy` 绑定到 `DataFluxAdmin` 角色。
5. 将需要管理 DataFlux 的用户或用户组分配到该角色。

DataFlux 在每次请求前先检查 `dataflux:Admin`。通过后会将当前请求视为管理员请求，不再逐项检查其他 Action。不要在 DataFlux 配置文件中写个人用户名。

### 7.1.1 数据洞察的权限模型：和普通任务一致

数据洞察（`dataflux_insight_*`）采用和 `dataflux_task_*` 相同的划分：**读按所有权、
写由 IAM、菜单走能力**。

| 操作 | 鉴权方式 |
|---|---|
| `GET /api/insight/tasks`、`/tasks/{id}`、`/tasks/{id}/selection` | 不查 IAM；store 按 owner 过滤，handler 再校验 owner（公开任务可读） |
| `GET /api/insight/manifests/{id}/attrs-file`、`/issues-file` | 同上（owner 或 public） |
| `POST /api/insight/manifests` | IAM `dataflux_insight:Create` on `dataflux_insight/*` |
| `POST /api/insight/manifests/{id}/cancel` | IAM `dataflux_insight:Execute` on `dataflux_insight/<id>` |
| `DELETE /api/insight/manifests/{id}` | IAM `dataflux_insight:Delete` on `dataflux_insight/<id>` |
| `POST /api/tasks/insight`（容量洞察） | IAM `dataflux_insight:Create` |
| 菜单「数据洞察」 | `/api/auth/me` 的 `insight.list`，同样来自 IAM 批查询 |

因此普通用户角色必须授予 `dataflux_insight` 的 List / Create / Read / Delete /
Execute（见 7.2 的 `DataFluxUser` 示例）。漏掉任何一个的具体表现：

- 缺 `List`：侧边栏没有「数据洞察」；
- 缺 `Create`：能看列表，创建返回 403；
- 缺 `Delete` / `Execute`：删除、取消按钮不显示，直接调 API 也是 403。

写操作的资源 ID 是具体任务，和 `dataflux_task/<id>` 一样依赖策略里的通配
（`urn:dataflux:*:dataflux_insight/*`）。

> 容量洞察的重跑/停止（`POST /api/tasks/{id}/scan|stop`、`retry`）仍然映射到
> `dataflux_task:Execute`，不在 `dataflux_insight:*` 范围内——这是既有行为。

### 7.2 DataFluxUser

普通用户建议拥有任务管理、数据归档、数据预热、数据洞察、分片读取、冲突处理、目录浏览和事件读取权限：

```json
{
  "Version": "1",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "dataflux_task:Create",
        "dataflux_task:List",
        "dataflux_task:Read",
        "dataflux_task:Update",
        "dataflux_task:Delete",
        "dataflux_task:Execute"
      ],
      "Resource": ["urn:dataflux:*:dataflux_task/*"]
    },
    {
      "Effect": "Allow",
      "Action": [
        "dataflux_landing:List",
        "dataflux_landing:Read"
      ],
      "Resource": ["urn:dataflux:*:dataflux_landing/*"]
    },
    {
      "Effect": "Allow",
      "Action": [
        "dataflux_warmup:Create",
        "dataflux_warmup:List",
        "dataflux_warmup:Read",
        "dataflux_warmup:Delete",
        "dataflux_warmup:Execute"
      ],
      "Resource": ["urn:dataflux:*:dataflux_warmup/*"]
    },
    {
      "Effect": "Allow",
      "Action": [
        "dataflux_insight:Create",
        "dataflux_insight:List",
        "dataflux_insight:Read",
        "dataflux_insight:Delete",
        "dataflux_insight:Execute"
      ],
      "Resource": ["urn:dataflux:*:dataflux_insight/*"]
    },
    {
      "Effect": "Allow",
      "Action": ["dataflux_shard:Read", "dataflux_shard:Retry"],
      "Resource": ["urn:dataflux:*:dataflux_shard/*"]
    },
    {
      "Effect": "Allow",
      "Action": [
        "dataflux_conflict:List",
        "dataflux_conflict:Resolve"
      ],
      "Resource": ["urn:dataflux:*:dataflux_conflict/*"]
    },
    {
      "Effect": "Allow",
      "Action": [
        "dataflux_remote:Read",
        "dataflux_remote:Browse"
      ],
      "Resource": ["urn:dataflux:*:dataflux_remote/*"]
    },
    {
      "Effect": "Allow",
      "Action": ["dataflux_worker:Read"],
      "Resource": ["urn:dataflux:*:dataflux_worker/*"]
    },
    {
      "Effect": "Allow",
      "Action": ["dataflux_event:Read"],
      "Resource": ["urn:dataflux:*:dataflux_event/stream"]
    }
  ]
}
```

DataFlux 还会在 IAM 允许后检查任务所有者，因此普通用户不能仅凭 `dataflux_task/*` 操作其他用户的任务；重试/停止同样先过 IAM 动作、再过所有权（见 5.2.1）。

普通用户授予 `dataflux_remote:Read` 和 `dataflux_worker:Read` 是因为创建任务时需要在表单中选择远端和 Worker。这两个 API 权限仅用于读取数据以填充下拉选择器，不会开放任何写操作。前端导航栏的 Worker 和远端管理页面由独立的 UI 能力（`worker.manage`、`remote.manage`）控制，它们检查 `dataflux:Admin` 权限，因此普通用户看不到管理入口。

`DataFluxUser` 的归档权限只有 `Read` + `List`：侧边栏能看到「数据归档」，进入后只能看到自己创建的以及别人公开（`is_public=true`）的归档任务，不能创建、删除、重跑或停止。需要创建/管理归档任务的账号请使用 7.2.1 的独立策略，不要直接扩大普通用户角色。

普通用户默认不具有以下权限：

- Worker 注册、修改和删除。
- Remote 创建、修改和删除。
- 失败分片重试。如需让普通用户重试自己的失败分片，在角色策略中同时加入 `dataflux_shard:Retry` 与父任务类型的 `Create`（同步/landing/warmup/insight 分别为 `dataflux_task:Create` / `dataflux_landing:Create` / `dataflux_warmup:Create` / `dataflux_insight:Create`；见 5.2.1）；两者缺一时单分片重试按钮不显示，批量“重试失败分片”仍需 `Execute`。
- 应用级管理员权限。
- 创建、删除、重跑、停止或修改归档任务（默认只有 `dataflux_landing:Read/List`）。

如需开放这些能力，应创建独立的 Operator 或 Worker 策略，不要直接扩大所有普通用户权限。

### 7.2.1 归档任务创建/管理用户（OpenAPI 用户）

如果某类用户（例如通过 OpenAPI 调用 DataFlux 的用户）需要创建归档任务，并在创建时用 `is_public=true` 把任务公开给普通用户只读查看，同时具备删除和执行能力，给该账号配置如下策略即可：

```json
{
  "Effect": "Allow",
  "Action": [
    "dataflux_landing:Create",
    "dataflux_landing:Read",
    "dataflux_landing:List",
    "dataflux_landing:Delete",
    "dataflux_landing:Execute"
  ],
  "Resource": ["urn:dataflux:*:dataflux_landing/*"]
}
```

配合该策略：

- 能进入归档页（`List`/`Read` 能力），并创建普通或公开的归档任务（`Create`）；清单内容可直接粘贴（内联，无需额外权限）。`POST /api/tasks/{id}/paths-file` 上传或重新上传清单文件是修改已有任务，校验 `dataflux_landing:Update`，不包含在该五动作策略内。
- 创建的任务默认只有创建者可见；请求中设置 `is_public=true`（或之后由所有者调用 `PUT /api/tasks/{id}/visibility`）后，普通用户即可在归档列表/详情中只读查看。
- 对自己创建的任务可以删除（`Delete`）、重跑/停止/批量重试失败分片（`Execute`）；单分片重试还需额外授予路由权限 `dataflux_shard:Retry`（**不包含在上面五个动作里，需单独加到策略中**）以及父任务的 `dataflux_landing:Create`（上面已包含）；对其他人的任务仍受所有权限制（404）。
- 不包含 `dataflux_landing:Update`：修改任务配置（优先级、定时、并发传输数 `transfers`、每 Worker 分片上限 `max_shards_per_worker` 等）、上传/重新上传清单文件或生成分享链接时若需要这些操作，再单独授予 `dataflux_landing:Update`；公开/取消公开（`visibility`）与同步任务一样仅校验所有者，不需要 `Update`。

> 区域默认归档目标端由管理员配置，归档远端通常通过 `allowed_users` 限制为只有管理员可直接使用。创建时**省略** `destination_fs` 的情况下，服务端解析管理员配置的默认目标端并写入任务的 `destination_fs`（`<remote>:<bucket>/<源端区域>/<task_id>`），创建时只校验归档路径的挂载点约束，不要求创建者在归档远端的 `allowed_users` 白名单内（创建资格由 `dataflux_landing:Create` 决定）；创建时**显式填写**目标端（包括手动填写默认归档远端）仍要通过完整的 `validateRemoteFS`（远端白名单 + 挂载点）校验，无权时返回 403 且不会回退到默认目标端。**重跑不做默认目标端豁免**：landing 是 move 语义（会删除源端数据），重跑实际会删除的文件可能与首次执行完全不同，因此无论任务最初如何创建、绑定是否仍是当前默认目标，重跑都要求当前操作者对任务的 `destination_fs` 通过完整的 `validateRemoteFS`，归档远端 `allowed_users` 不包含该用户时返回 403。`destination_from_default` 不落库，只是任务详情/列表响应按当前绑定实时计算出的展示提示（前端默认隐藏默认解析出的归档地址，点击后才展示），不参与任何权限判断。重跑时的目标远端校验仅适用于显式重跑（`POST /api/tasks/{id}/scan`）：按分片重试（`POST /api/shards/{id}/retry`、`POST /api/tasks/{id}/retry-failed-shards`）与定时触发属于有意取舍，不重新校验目标远端的 `allowed_users`，只沿用创建者对该任务的执行/重试授权。
>
> 可作为默认目标端的只能是未配置 `root`、且未启用路径别名（`dm_path_display` / `dm_path_actual`）的 `s3` 远端：绑定/切换时拒绝；已绑定为默认目标的远端在编辑时也不能添加 `root` 或别名，需先清除绑定。若存量绑定因此失效，创建时不会使用它。`GET /api/regions` 对所有已登录用户返回非敏感布尔 `has_landing_target`（该区域是否存在可用默认目标），`landing_target` 的远端/桶详情仍仅管理员可见；前端据此决定目标端能否留空，默认来源任务的目标端默认隐藏，需点击后才展示。

### 7.3 未分配角色的用户

IAM 使用默认拒绝策略。用户即使能完成 SSO 登录，只要没有绑定任何匹配的角色或策略，所有 DataFlux 业务 API 都会返回 HTTP 403，不会自动获得数据同步、归档、预热、洞察或冲突处理权限。

## 8. 鉴权请求和缓存

DataFlux 调用：

```http
POST /iam/authorization/authorize
Authorization: Bearer <access-token>
Content-Type: application/json
x-tenant-name: example
```

请求体示例：

```json
{
  "action": "dataflux_task:Read",
  "resource": "urn:dataflux:*:dataflux_task/7a882ea4-95b4-4dde-9919-7f616e27f99a"
}
```

处理规则：

- `allowed=true` 且 `decision=Allow`：允许请求。
- `allowed=false`、`decision=Deny` 或 `NotApplicable`：返回 HTTP 403。
- 鉴权服务不可用或响应无效：拒绝请求。
- 鉴权结果默认缓存 300 秒，缓存键为用户 Subject、Action 和 Resource。
- 用户退出登录时清理该用户的本地鉴权缓存。
- 修改 IAM 角色或策略后，最长需要等待缓存 TTL；也可以退出后重新登录立即清理当前用户缓存。

## 9. 验证清单

完成 IAM 配置和 DataFlux 部署后，按以下顺序验证：

1. 未登录访问 DataFlux，确认自动跳转到 IAM。
2. 完成登录，确认能够回调到 DataFlux 首页。
3. 未绑定角色的测试账号访问业务 API，确认返回 HTTP 403。
4. 为测试账号绑定 `DataFluxUser`，退出并重新登录。
5. 确认普通用户只能看到和操作自己的任务，不能管理 Worker 和 Remote。
6. 为管理员账号绑定 `DataFluxAdmin`，退出并重新登录。
7. 调用 `GET /api/auth/me`，确认返回 `"is_admin": true`。
8. 检查服务日志，确认没有持续出现同一 Action 和 Resource 的拒绝日志。

## 10. 免认证部署

仅在受信任且网络完全隔离的环境中，可以显式关闭认证和鉴权：

```text
DATAFLUX_AUTH_DISABLED=true
```

或：

```toml
[auth]
disabled = true
```

该模式下所有请求都以匿名管理员身份执行。开启免认证模式时不能同时配置 IAM。生产环境不建议使用。

## 11. 当前实现注意事项

当前分支的 IAM URN 构造和本文目标格式仍需保持一致。修改资源类型或资源路径后，必须同时更新以下内容：

- DataFlux 服务端的 URN 构造逻辑。
- IAM 中注册的资源类型和资源路径。
- IAM 权限策略中的 Resource。
- 单元测试中的期望 URN。
- Kubernetes 部署中的 IAM 环境和租户配置。

任何一处不一致都会造成 IAM 返回默认拒绝，即用户可以完成登录，但业务 API 持续返回 HTTP 403。

## 12. API 客户端使用 LDAP Token（Bearer）

### 12.1 目标

API 客户端（脚本、其他服务、Swagger 调试）用 LDAP 账号直接拿到 IAM Token，再用这个 Token 调用 DataFlux。同时保证：用这种方式**不能绕过 IAM 中配置的接口权限**。例如修改 Remote 只有 `DataFluxAdmin` 能做，普通用户的 LDAP Token 调用会返回 HTTP 403。

### 12.2 认证和鉴权分两步

| 步骤 | 回答的问题 | 由谁决定 | LDAP Token 是否有特殊处理 |
|------|-----------|---------|------------------------|
| 认证 | 这个请求是谁发的 | DataFlux 本地校验 JWT | 有：额外信任 `ldap` 这个 Audience |
| 鉴权 | 这个人能不能调这个接口 | IAM `/authorization/authorize` | 没有：和网页登录走完全相同的逻辑 |

放开的只有第一步。Token 里只有用户身份（`sub`、`username`），不带任何权限；每个业务 API 仍然由 DataFlux 拿这张 Token 去问 IAM，IAM 按该用户绑定的策略回答。

### 12.3 为什么需要额外信任 Audience

网页登录时，浏览器跳转到 IAM 授权页，URL 中带的是 DataFlux 自己的 `client_id`，DataFlux 再用自己的 `client_secret` 换取 Token，然后只在服务端 Session 中使用。

`POST /api/tokens` 调用的是 iam `POST /auth/login`（LDAP 登录），签出来的 Token 的 `aud` 是 `ldap`，不是 DataFlux 的 `client_id`。按 OAuth 规范，其他客户端的 Token 会被拒绝（返回 401，日志 `unexpected JWT audience`），因此 DataFlux 内置信任 `ldap`。

### 12.4 配置

以下是内置默认值，不配置即生效：

| 环境变量 | 默认值 | 关闭或修改 |
|---------|-------|-----------|
| `DATAFLUX_IAM_BEARER_AUTH_ENABLED` | `true` | `false` 关闭所有 Bearer 认证（JWT 和 PAT），只保留网页 Session |
| `DATAFLUX_IAM_BEARER_AUDIENCES` | `ldap` | 设为空字符串只关闭 LDAP Token，保留签给 DataFlux 的 JWT 和 PAT；多个值用逗号分隔 |
| `DATAFLUX_IAM_TENANT_ID` | 无，必填 | 由部署环境配置。LDAP Token 的 `tenant_id` 必须与之一致 |
| `DATAFLUX_IAM_PROVIDER_CODE` | `ldap` | `/api/tokens` 使用的登录 Provider |

配置文件（`[auth.iam]` 的 `bearer_auth_enabled`、`bearer_audiences`、`tenant_id`）同样可以覆盖默认值，环境变量优先于配置文件。

关闭示例：

```text
DATAFLUX_IAM_BEARER_AUDIENCES=          # 不接受 LDAP Token
DATAFLUX_IAM_BEARER_AUTH_ENABLED=false  # 不接受任何 Bearer Token
```

关闭 LDAP Token 后，`/api/tokens` 返回 HTTP 502 并提示检查配置；直接携带 LDAP Token 调用 API 返回 401。

### 12.5 Token 校验规则

每个 Bearer JWT 请求都会校验：

1. RS256 签名，公钥来自 IAM JWKS。
2. `exp` 未过期。
3. `iss` 等于 `DATAFLUX_IAM_TOKEN_ISSUER`（默认 `iam`）。
4. `aud` 包含 DataFlux 的 `client_id`，或包含 `DATAFLUX_IAM_BEARER_AUDIENCES` 中的某一项。
5. 租户：
   - Token 带 `tenant_id` 时，必须等于 `DATAFLUX_IAM_TENANT_ID`。
   - 通过白名单 Audience 接受的 Token **必须**带 `tenant_id`，并且与 `DATAFLUX_IAM_TENANT_ID` 一致。白名单 Token 不是专门签给 DataFlux 的，这一条确保只接受本租户的 Token。

任一项不满足返回 HTTP 401。

### 12.6 鉴权：为什么无法绕过

认证通过后，请求和网页登录的请求走同一段鉴权逻辑（`internal/auth/middleware.go` 的 `authorizeRequest`）：

- 未在权限表中登记的 `/api/*` 接口直接返回 403，新增接口不会因为漏配而放行。
- 已登记的接口由 DataFlux 携带该 Token 调用 IAM 鉴权接口，`allowed=false` 返回 403。
- IAM 不可用或响应异常时返回 503，不降级放行。
- 管理员身份（`dataflux:Admin`）同样由 IAM 判定，客户端无法伪造。
- Remote、Worker、Region 的写接口在 handler 中还会再检查一次管理员身份。
- 普通用户只能看到和操作自己的任务。

以 Remote 为例：

| 请求 | IAM Action | 普通用户 | DataFluxAdmin |
|------|-----------|---------|---------------|
| `POST /api/remotes` | `dataflux_remote:Create` | 403 | 允许 |
| `PUT /api/remotes/{id}` | `dataflux_remote:Update` | 403 | 允许 |
| `DELETE /api/remotes/{id}` | `dataflux_remote:Delete` | 403 | 允许 |
| `GET /api/remotes` | 无（登录即可） | 允许，凭据字段被隐藏 | 允许 |

`GET` workers、remotes、regions 和 `/api/fs/list-*` 是为任务创建表单设计的只读接口，任何已登录用户都能访问，网页登录也一样。LDAP Token 没有扩大这部分访问范围。

### 12.7 使用方式

```bash
BASE=https://dataflux.example.com

# 1. 获取 Token（返回 iam 原始 access_token / refresh_token / expires_in）
TOKEN=$(curl -sS -X POST "$BASE/api/tokens" \
  -H 'Content-Type: application/json' \
  -d '{"username":"<ldap-user>","password":"<ldap-password>"}' | jq -r .access_token)

# 2. 调用 API
curl -sS -X POST "$BASE/api/tasks/sync" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d '{...}'
```

也可以直接调用 iam `POST /iam/auth/login` 获取 Token，效果相同。Swagger 文档 `/api/docs` 中可以把 Token 填到 `bearerAuth`。

### 12.8 风险和注意事项

- **认证范围变宽**：任何系统通过 `ldap` 登录拿到的本租户 Token 都能用于 DataFlux。Token 泄露时，持有者可以以该用户的权限调用 DataFlux；权限仍然受 IAM 策略限制。
- **无法在 DataFlux 侧吊销**：DataFlux 不保存这类 Token，`POST /api/auth/logout` 对它无效，Token 在 `expires_in` 到期前一直有效（当前约 7 天）。如需提前失效，需要在 IAM 侧吊销或修改密码。
- **权限变更延迟**：鉴权结果缓存 `DATAFLUX_IAM_AUTHORIZATION_CACHE_SECONDS`（默认 300 秒），撤销权限后最长 5 分钟生效。
- **刷新**：DataFlux 不会自动刷新 LDAP Token。过期后重新调用 `/api/tokens`，或使用返回的 `refresh_token` 调 iam `/auth/token/refresh`。
- **暴力破解**：`/api/tokens` 无需登录，可被用来尝试密码，可能触发 LDAP 账号锁定。建议在网关层限流。
- **任务归属**：任务 Owner 为 `iam:<sub>`。上线前需要确认 LDAP Token 中的 `sub` 与网页登录 userinfo 返回的 `sub` 一致，否则 API 创建的任务在网页上不可见。
- **默认开启**：未显式配置的部署都会接受 LDAP Token。不需要此能力的环境设置 `DATAFLUX_IAM_BEARER_AUDIENCES=`（空字符串），行为与接入前一致。
- **租户由环境配置**：`DATAFLUX_IAM_TENANT_ID` 没有默认值，未配置时服务启动失败（`tenant_id is required`），不会使用错误的租户。

### 12.9 验证清单

1. 设置 `DATAFLUX_IAM_BEARER_AUDIENCES=` 后，`/api/tokens` 返回 502；直接使用 LDAP Token 调用 API 返回 401。恢复默认后两者正常。
2. 配置后，普通用户 Token 调用 `PUT /api/remotes/{id}` 返回 403。
3. 管理员 Token 调用同一接口成功。
4. 普通用户 Token 调用已授权的接口（如 `POST /api/tasks/sync`）成功。
5. 用 `tenant_id` 不一致的 Token 调用返回 401。
6. 用 API 创建一个任务，网页登录同一账号，确认能看到并操作该任务。
7. 服务日志中不再出现 `unexpected JWT audience`。
