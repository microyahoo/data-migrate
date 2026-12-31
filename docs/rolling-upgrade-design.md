# DataFlux 滚动升级 — 设计

日期：2026-11-23
状态：待评审

本文说明如何把控制面从当前的 `Recreate` 发布演进为 `RollingUpdate`，并明确发布、主备切换和 Agent 升级时**正在运行的任务**会经历什么。当前 Agent 数据面的容错机制、协议状态机和持久化边界分别见
[`agent-data-plane.md`](agent-data-plane.md)、[`adr/0002-agent-protocol-and-state-machines.md`](adr/0002-agent-protocol-and-state-machines.md)
和 [`adr/0003-persistence-boundaries.md`](adr/0003-persistence-boundaries.md)。

## 1. 背景

控制面当前是 PostgreSQL lease 选主的 active/standby 部署（ADR 0004）：

- 所有 Server 副本竞争 `dataflux-server-primary` lease，只有 holder 启动 Scheduler、Agent 下发、metrics 和后台循环。
- `/readyz` 与普通 HTTP 流量都由 lease 决定：standby 返回 503，且 readiness 不通过。
- 因此 Deployment 使用 `strategy.type: Recreate`：先删旧 Pod 释放 lease，再创建新 Pod。标准 RollingUpdate 会因为"新 Pod 永远等不到 Ready"而死锁。

Agent 侧已经是滚动升级：Kubernetes 中是 DaemonSet `RollingUpdate` + `maxUnavailable: 1`，裸金属是重装脚本 + `systemctl restart`。

数据库已经为混合版本发布做了准备：迁移由独立的 `dataflux-db` Job 执行，Server 启动只校验 schema 版本不低于本二进制要求，允许 expand-compatible 的新 schema 与新旧 Server 短暂共存（`migrations/migrations.go:138-159`）。

## 2. 目标与非目标

目标：

- Phase 2 完成首次上线后，控制面 Deployment 支持 `RollingUpdate`，发布期间读类 API 不返回 503。
- Server 发布、主备切换期间，Agent 上正在运行的 rclone 任务不中断，不产生重复执行。
- Agent 滚动升级只影响单节点正在运行的分片，并能自动、可预期地恢复。
- 保留镜像回滚能力，迁移保持 expand-only。

非目标：

- 不做 rclone 任务的跨节点无损迁移；任务仍然绑定在某个 Worker 上。
- 不做 Agent 不停机升级。Agent 进程或 rclone 代际变化必然会打断在跑 job，本设计只把影响限制在单节点并缩短窗口。
- 不放弃单主调度模型。lease 仍然是唯一的调度权威，不允许两个副本同时下发命令。
- 本设计不包含 Phase 3（API/Controller 拆分、本地操作持久化）的实现。

## 3. 术语

| 术语 | 含义 |
|---|---|
| primary / leader | 持有 `dataflux-server-primary` lease 的 Server 副本 |
| standby | 未持 lease 的 Server 副本 |
| epoch | lease 的代际序号。命令、attempt、shard 都带 `scheduler_epoch` 栅栏 |
| L0 路由 | 只读写 DB/Redis 或只触发 `RequestDispatch` 的 API，任意副本可执行 |
| L1 路由 | 依赖 leader 进程内状态或需要 lease 才能向 Agent 下发命令的 API |
| L2 | Agent gRPC 控制流，仅 leader 接受 |
| 在跑任务 | 已被 Agent 执行、rclone job 尚未结束的 shard attempt |

## 4. 现状与约束

### 4.1 为什么当前不能 RollingUpdate

Kubernetes Deployment 的 RollingUpdate 默认语义是：先创建新 Pod，等它 Ready 后再删除旧 Pod。当前 readiness 与 leader lease 绑定：

- `/readyz` 在非 leader 上返回 503（`internal/api/api.go:774-781`）。
- 普通 HTTP 经过 `primaryOnly` 中间件，非 leader 一律 503（`cmd/server/main.go:561,646-660`）。
- Agent gRPC 在 standby 上返回 `Unavailable: Server is standby`（`internal/agentserver/server.go:437,542,789`）。

新 Pod 只能以 standby 身份启动，永远无法在旧 Pod 退出前变成 Ready，rollout 死锁。改为 `maxSurge: 0` 也不能解决：2 副本删掉一个后，新 Pod 仍然不会 Ready，rollout 无法继续推进。ADR 0004 因此明确 standby 故意不 Ready，并改用 Recreate。

### 4.2 控制面的进程内状态

以下能力不是纯 DB/Redis 状态，不能直接在 standby 上执行：

- **本地清单导入**：`Server.manifestImports` 保存运行中的 goroutine、临时文件路径和参与的 Worker；leader 丢失时会被主动标记失败（`internal/api/api.go:358-400`）。
- **清单归档上传**：`manifestUploads` 保存上传 goroutine 和本地临时文件；lease 丢失时同样会被取消并标记失败（`internal/api/manifest_download.go:327-383`）。
- **insight / diff manifest 任务**：创建时把 goroutine 放进 `manifestImports`，随后通过 Agent 下发 list 命令（`internal/api/diff_manifest.go:166-178`）。
- **任务取消/删除**：`StopTask` 通过 `stopAttemptViaAgent` 创建 Agent stop 命令，需要有效的 dispatch lease（`internal/scheduler/scheduler.go:1649-1680`）。
- **Agent 下发与 metrics**：只在 `OnBecomeLead` 中启动（`cmd/server/main.go:470-505`）。

### 4.3 数据面已有的容错

本设计大量复用现有机制，不需要重新发明：

- Agent 命令先落 SQLite 再 ACK；durable event 落 outbox 后上行，Server 按连续序号 ACK。
- Agent 重连时先发 snapshot，Server 用 `assignment_version` 和 `scheduler_epoch` 对账，只接受非终态 attempt 的合法状态迁移（`internal/store/agent_uow_pg.go:1201-1310`）。
- Worker 断线时，Server 把其 `assigned/dispatched/running` shard 标为 `unknown`（`internal/agentserver/server.go:369-397`、`internal/store/shard.go:419-448`）。
- Agent 在控制流断开后**继续运行 rclone job**；新 leader 的 `runUnknownShardRecovery` 给 5 分钟重连认领宽限期，期内不会重试，避免一次短暂断线变成重复拷贝（`internal/scheduler/scheduler.go:2164-2245`）。
- SSE 通过 Redis Pub/Sub 跨副本广播（`internal/api/hub.go`）；`RequestDispatch` 已经支持"HTTP 请求落在 standby"时用 Redis 唤醒 primary（`internal/scheduler/scheduler.go:370-400`）。
- shard 手工重试等处理器已经注明可以在任意副本执行（`internal/api/api.go:1904-1907`）。

### 4.4 兼容性基础

- 迁移失败会阻止部署；Server 启动只做 `version >= RequiredVersion` 校验，允许旧二进制在新 schema 上运行。
- 最新迁移（000044-000057）都是加列、加索引等 expand-compatible 变更；更早的 `DROP`/`RENAME` 不影响本次从 57 起的升级路径。
- 协议通过 `ServerHello` 协商 capabilities，Server/Agent 新旧版本可以共存；但两侧 `max_envelope_bytes` 必须兼容（`docs/worker-agent-guide.md:236`）。

## 5. 设计决策

| 决策点 | 结论 |
|---|---|
| 发布路线 | Phase 1 蓝绿预拉起立即可用；Phase 2 解耦 readiness 后切 RollingUpdate |
| readiness | `/readyz` = 进程 + DB/schema 可用，不再检查 lease；新增 leader 查询端点 |
| L1 路由策略 | **默认转发给 leader**，只有显式 allowlist 中的 L0 路由在本地执行（fail-safe） |
| leader 地址 | lease 表增加 `advertised_addr`，由 leader 在 acquire/renew 时写入 |
| gRPC | 保持 leader-only；standby 拒绝后 Agent 按现有退避重连 |
| Agent 升级 | `maxUnavailable: 1` + preStop bounded drain-wait（默认 120s），`terminationGracePeriodSeconds: 180` |
| Phase 3 | 只作为演进方向，不进入本次实施计划 |
| 迁移纪律 | expand-only；首次 Phase 2 发布与回滚仍用 Recreate/蓝绿（见 8.9） |

表中的 Agent drain 等待时间、`maxUnavailable` 取值等属于可调参数，默认值见各节；调整不会改变架构。

## 6. 总体架构

```text
                    ┌─────────────────────────────┐
                    │  Service dataflux:8080/9090 │
                    └──────────────┬──────────────┘
                                   │
              ┌────────────────────┴────────────────────┐
              ▼                                         ▼
     ┌─────────────────┐                       ┌─────────────────┐
     │ Server (leader) │                       │ Server (standby)│
     │ ready = true    │                       │ ready = true    │
     │ Scheduler       │                       │ L0 本地执行      │
     │ Agent gRPC      │◀── L1 反向代理 ───────│ L1 转发          │
     │ manifest 导入   │                       │ L2 拒绝/重连     │
     └────────┬────────┘                       └─────────────────┘
              │ PostgreSQL lease + 业务表；Redis SSE / wake
              ▼
      Agent (数据面，rclone job 在本地持续运行)
```

| 阶段 | 内容 | 发布方式 | 代码量 |
|---|---|---|---|
| Phase 1 | 蓝绿预拉起，预热新 Pod 后再切 lease | 两个 Deployment / 脚本 | 无 |
| Phase 2 | readiness 解耦 + 任意副本 API + L1 转发 | 首次 Recreate，之后 RollingUpdate | 中等 |
| Phase 3 | API/Controller 拆分或本地操作持久化 | — | 大，另立计划 |

## 7. Phase 1：蓝绿预拉起

不修改 Go 代码，只调整发布流程和 `deploy/deploy.sh` / runbook。

### 7.1 步骤

1. 执行 `dataflux-db` Job，确认 schema 到最新且无 dirty。
2. 用新镜像 apply 一个**不同名字的 Deployment**（例如 `dataflux-next`），标签仍为 `app: dataflux`，replicas 先设 1。新 Pod 以 standby 身份启动，不 Ready、不进 Service endpoints，但镜像已拉取、进程已完成初始化。
3. 等待新 Pod `Running`。
4. 删除旧 Deployment。旧 Pod 收到 SIGTERM 后：
   - readiness 立即返回 503，K8s 开始摘除 endpoint；
   - `leader.Elector` 在 ctx 取消后主动 release lease（`internal/leader/elector.go` 的 `release`），不需要等 25s drain 结束；
   - 新 Pod 在 `RetryEvery=1s` 内抢到 lease 并变为 Ready。
5. 将新 Deployment 扩到 2 副本。
6. 旧 ReplicaSet 保留一段时间，用于快速回滚。

### 7.2 约束

- 预热阶段会同时存在 3 个 Pod；`podAntiAffinity` 要求不同节点，节点不足时新 Deployment 只能先设 1 副本。
- `imagePullPolicy` 建议改为 `IfNotPresent` 并使用不可变 tag，避免预热失效。
- 空窗从"删 Pod + 拉镜像 + 启动"缩短为"lease 交接 1~2s"，但**仍未消除**。

### 7.3 对在跑任务的影响

与当前 Recreate 相同：rclone 继续运行，Agent 重连，shard 进入 `unknown` 后由 snapshot 认领。详见第 10 节。

## 8. Phase 2：readiness 解耦与任意副本 API

### 8.1 readiness 语义

- `GET /healthz`：进程存活，保持现状。
- `GET /readyz`：进程正常、不在 shutdown、DB 可连接且 schema 校验通过。DB 校验结果可以在进程内缓存数秒，避免每 2 秒探针都打一次数据库。
- 新增 `GET /api/cluster/leader`：返回 `{is_primary, owner, epoch, advertised_addr}`，供运维和转发排障使用。该端点不参与 Service 健康判断。
- 启动流程不变：所有副本都监听 HTTP/gRPC；只有 lease holder 运行 leader-only 循环。

### 8.2 leader-only 职责清单

以下能力继续只在 `OnBecomeLead` 启动，`OnLoseLead` 停止：

- Scheduler 后台循环（`sch.RunBackground`）、pending dispatch、unknown shard recovery；
- Agent 控制流投递与 liveness（`agentControl.ActivateLease/RunDelivery/RunLiveness`）；
- worker/business metrics 采集（`srv.StartMetrics`、`srv.StartBusinessMetrics`）；
- 本地清单导入、清单归档上传、insight/diff manifest 的异步执行；
- 所有需要向 Agent 下发命令的操作（`StopTask`、scan 后的 dispatch 等）。

### 8.3 路由分级与 allowlist

实现一个 fail-safe 的中间件：

1. 按 `method + path pattern` 查路由策略表；
2. 命中 `local`：本地执行；
3. 命中 `leader` 或**未登记**：若本副本是 leader，本地执行；否则转发给 leader；
4. 无 leader 或转发失败：返回 `503` + `Retry-After`。

未登记路由默认转发，新增接口不会因为忘记登记而在 standby 上错误执行。初始分类：

| 策略 | 路由示例 | 依据 |
|---|---|---|
| **local** | `/healthz`、`/readyz`、`/api/cluster/leader`、静态资源、`/login`、`/openapi.json`、`/api/docs` | 无状态 |
| **local** | 任务/分片/Worker/Region/Pool/Remote/User 的 GET | 只读 DB |
| **local** | 创建任务、`POST /api/shards/{id}/retry`、`POST /api/shards/progress`、region/pool/remote/user 写操作、SSE `/api/events` | DB/Redis 写入；`RequestDispatch` 已有 Redis 唤醒 |
| **leader（初始）** | 未在上表列出的 GET（含 `/api/admin/monitoring`） | 先转发，审计确认后再降为 local |
| **leader** | 任务取消/删除：`POST /api/tasks/{id}/cancel`、`DELETE /api/tasks/{id}` 等 `StopTask` 入口 | `StopTask` 需要 dispatch lease 创建 stop 命令 |
| **leader** | `POST /api/tasks/{id}/paths-file`、manifest 上传/重新上传 | 进程内临时文件、导入 goroutine、归档上传 |
| **leader** | `POST /api/insight/manifests`、`POST /api/admin/diff-manifests` | 进程内 goroutine 通过 Agent 执行 list/sort |
| **leader** | scan / 重新扫描等会创建分片并触发的路由（审计后逐条确认） | 依赖调度器和 Agent 下发 |
| **L2** | Agent control/result/split-manifest gRPC | 会话、命令投递和 lease 强绑定 |

审计完成后，把确认安全的只读路由逐步移入 local；转发本身不影响正确性，只增加一跳延迟。

### 8.4 leader 发现

新增迁移（expand-only）：

```sql
ALTER TABLE scheduler_leases
    ADD COLUMN IF NOT EXISTS advertised_addr TEXT NOT NULL DEFAULT '';
```

- `leader.Elector` 的 `AcquireOrRenewLeaseParams` 增加 `AdvertisedAddr`，由 `cmd/server` 从 Downward API 注入的 `POD_IP` 或 headless pod DNS 得到；每次 acquire/renew 写入当前值。
- standby 需要一个读取当前 lease 的接口（例如 `store.LeaseInspector.CurrentLease(ctx, key)`），返回 `owner/epoch/advertised_addr/expires_at`。elector 在 standby 的 `RetryEvery` 循环中顺带刷新，缓存为原子值。
- lease 过期或地址为空时，standby 不得猜测 leader；直接 503，等下一轮刷新。

### 8.5 转发代理

- 使用 `httputil.ReverseProxy`，请求体流式转发，不整体缓冲；本地上传可达数百 MB。
- 保留 `Authorization`，追加：
  - `X-DataFlux-Forwarded-By: <self-pod>`
  - `X-DataFlux-Scheduler-Epoch: <lease epoch>`
- 目标端校验 epoch 等于自己的当前 epoch，否则返回 503，避免旧 leader 在失去 lease 后继续执行 L1 操作。
- 带 `X-DataFlux-Forwarded-By` 的请求不再二次转发，直接 503，防止环路。
- 小体积、幂等的 L1 请求（无 body 或 JSON 小 body）可以在 leader 切换后重试一次；上传类不自动重试。
- 转发失败统一 `503` + `Retry-After: 1`，由前端或调用方重试。
- 只允许同一命名空间内 `app: dataflux` 的 Pod 之间转发；生产环境建议配合 NetworkPolicy。

### 8.6 Agent gRPC

Phase 2 不改变 gRPC 的 leader-only 语义：

- standby 进入 endpoints 后，Agent 可能连上 standby，收到 `Unavailable: Server is standby`，按现有退避（1s 起、上限 10s）重连。
- 已建立的 HTTP/2 长连接会粘在 leader；只有发布或切主时重连，因此抖动只发生在建连阶段。
- 断线期间 Agent 继续运行 rclone，durable event 在本地缓冲，重连后 replay。
- 若实测重连抖动不可接受，后续可以在 `ServerHello` 中返回 primary 地址作为 hint，或拆出独立 gRPC gateway；不纳入本次必做项。

### 8.7 关停与 lease 交接

SIGTERM 后的顺序：

1. `/healthz`、`/readyz` 返回 503，K8s 摘除 endpoint。
2. elector 停止续租并主动 release；新 leader 在 1s 内接管。
3. 旧 Pod 进入 HTTP drain：停止接受新连接，只处理在途请求；在途请求如果依赖 leader 状态会失败，由客户端重试。
4. Agent 流关闭，Agent 重连新 leader；shard 进入 unknown 并由 snapshot 认领。
5. 进程退出。

新 leader 在 1s 内接管意味着流量会很快转到新 Pod；旧 Pod 的在途 SSE 连接可以继续到 drain 超时，前端断线后重连到任意副本（SSE 已走 Redis）。如果旧 Pod 只是**续租失败**而没有收到 SIGTERM，它不会退出，而是降级为 standby：L0 本地执行，L1 转发给新 leader。

### 8.8 Deployment 配置

```yaml
spec:
  replicas: 2
  strategy:
    type: RollingUpdate
    rollingUpdate:
      maxSurge: 1
      maxUnavailable: 0
```

- `maxSurge=1, maxUnavailable=0` 需要 3 个可调度节点（2 副本 + 1 surge）。
- 只有 2 个节点时改为 `maxUnavailable: 1`：短暂只有一个 API 副本，但仍然可用。
- 建议增加 `PodDisruptionBudget`：`minAvailable: 1`。
- 保留 `podAntiAffinity` 和 `terminationGracePeriodSeconds`；preStop 继续 `kill -TERM 1; sleep 5`。

### 8.9 首次上线与回滚的引导约束

`advertised_addr` 只有 Phase 2 的 leader 才会写。首次从旧版本升级到 Phase 2 时：

1. **第一次 Phase 2 发布仍使用 Recreate 或 Phase 1 蓝绿**。这样旧 leader 退出后，新 Pod 成为 leader 并写入地址；第二个新副本起来后才能正确转发。
2. 确认所有副本都是 Phase 2 二进制、lease 中地址非空后，再把 Deployment 策略改为 RollingUpdate。
3. 回滚到 Phase 2 之前的镜像时，同样使用 Recreate/蓝绿：旧二进制的 standby 不 Ready，RollingUpdate 会重新死锁。

这条引导约束必须写进发布 runbook，不能把"改策略"和"升级镜像"放在同一次 apply 中。

## 9. Phase 3：演进方向（不在本次范围）

两种可选终态：

1. **API / Controller 拆分**：无状态 API Deployment 处理 L0 请求，单例 Controller 承载 Scheduler、Agent gRPC、manifest 操作。API 可以自由滚动，Controller 用 lease + Recreate/蓝绿。
2. **本地操作持久化**：把清单上传、insight/diff manifest 改成 DB 任务行 + leader worker，对象先落对象存储，从而删除 L1 转发。

触发条件：L1 转发成为瓶颈、需要 API 完全无 leader 概念、或对象存储成为本地上传的强制依赖。另立设计文档和计划。

## 10. 正在运行的任务

### 10.1 执行模型与栅栏

- Server 向 Agent 下发命令（`StartCopy` 等），Agent 把命令写入 SQLite 后 ACK，再用 rclone rcd 执行；rclone job 在 Worker 本地运行。
- 命令、attempt、shard 都带 `scheduler_epoch` 和 `assignment_version`；Agent 不接受旧代际命令，Server 不接受旧代际事件。
- Agent 的 durable event 先落 SQLite outbox，再按连续序号上行；断线期间不丢事件。
- 重连时 Agent 先发 snapshot，Server 只对非终态 attempt 做合法状态迁移。

### 10.2 Server 滚动/主备切换时序

1. 旧 leader 停止续租并 release，`OnLoseLead` 停止调度循环并关闭 Agent 流。
2. Server 把断开的 Worker 标为 disconnected，并把其 `assigned/dispatched/running` shard 标为 `unknown`。流正常关闭时立即发生；进程被硬杀时由新 leader 的 liveness 扫描在约 3 个心跳（45s）后发现。
3. Agent 上的 rclone job **继续运行**；Agent 以退避重连新 leader。
4. 新 leader 恢复所有非终态命令：`pending`、`sent`、`acked`、`executing`、`unknown`。重投保留原 command ID 和栅栏字段（ADR 0004）。
5. 新 leader 的 unknown shard recovery 每 10s 扫描一次；5 分钟内等待 Agent 重连并认领，不做重试。
6. Agent snapshot 到达后，Server 按 `assignment_version`/`scheduler_epoch` 把 attempt 和 shard 恢复为 running，进度继续累计。
7. 超过 5 分钟仍未认领，才把 shard 交给 `failOrRetryShard` 重新排队。

这保证了"控制面短暂不可用"不会变成"任务重跑"。

### 10.3 重复执行的边界

- 正常断线/重连、lease 切换、Server 滚动：依靠 command ID、epoch 栅栏和 5 分钟认领窗口，不会启动第二个 rclone job。
- Worker 长时间网络分区但 rclone 仍在写、且超过 5 分钟未重连：新 leader 会重试该 shard，此时旧 job 理论上仍可能存活，存在重复写的窗口。这是当前数据面模型的已知限制，本设计不引入更强的 exactly-once 保证。
- 重复写的代价取决于同名冲突策略：`跳过同名` 映射为 `--ignore-existing`；`覆盖同名` 映射为 `--ignore-times`，会无条件重写（`internal/scheduler/scheduler.go:1041-1056`）。

### 10.4 Agent 滚动升级

当前行为：

- DaemonSet `maxUnavailable: 1`；preStop 调 `POST /drain` 停止接受新任务，30s 后 SIGTERM。
- SIGTERM 后 Agent 取消 ctx、supervisor 停止 rclone；新进程生成新的 `rclone_instance_id`。
- 新 Agent 启动时 `Recover` 发现旧代际 attempt，标记为 `interrupted` 并上报（`internal/agent/executor.go:637-676`），Server 随即重试该 shard。

本设计的改动：

- `POST /drain?wait=<seconds>`：设置 draining 后，等待当前活跃 attempt 结束或超时；返回 `{draining, active_attempts, waited_seconds}`。不带 `wait` 时保持现有立即返回语义。
- Kubernetes preStop 改为等待式 drain，`terminationGracePeriodSeconds` 调到 180，给 drain 和 rclone 收尾留时间：

  ```yaml
  lifecycle:
    preStop:
      exec:
        command:
          - /bin/sh
          - -c
          - "wget -qO- --post-data='' 'http://127.0.0.1:9081/drain?wait=120' >/dev/null || true"
  terminationGracePeriodSeconds: 180
  ```
- 不做无限等待：大任务可能运行数小时，必须在有界时间内让 Pod 退出。超时后仍由 shard 级重试恢复。
- 裸金属部署在 runbook 中增加"先调用 drain，再 `systemctl restart`"；后续可把 drain 放进 systemd `ExecStop`。

影响：被重启节点上的在跑分片会 `interrupted` 后重试，其他节点不受影响；短任务可以在 drain 窗口内自然完成。

### 10.5 清单导入与上传

- 本地清单导入和归档上传是 leader 进程内状态。Phase 2 中这些路由属于 L1，会转发给 leader，因此**正常滚动发布不会打断它们**。
- 只有在真正的主备故障（旧 leader 未完成交接就退出）时，它们才会被标记失败，用户需要重新上传。
- 远程清单有持久化来源，由下一个 primary 的 dispatcher 恢复。

### 10.6 数据库迁移

- migrate Job 在 Server 之前完成；迁移期间 Agent 继续执行本地 job，不受影响。
- 迁移必须 expand-only：先加列/表/索引并带默认值；删除列、改列类型、`RENAME` 留到后续版本。
- `CREATE INDEX CONCURRENTLY` 的迁移可能耗时较长，发布窗口要预留；迁移完成前不启动 Server。
- Server 启动只做 `version >= RequiredVersion` 校验；回滚镜像时必须保证旧二进制能读新 schema。

### 10.7 失败矩阵

| 场景 | 在跑任务 | 新任务/调度 | 用户可见影响 |
|---|---|---|---|
| Server RollingUpdate | 继续；snapshot 认领 | 新 leader 接管后继续 | 读 API 无感；L1 可能短暂 503 |
| 主备切换（kill leader） | 继续；5 分钟内认领 | 暂停后恢复 | 进度短暂停更 |
| 超过 5 分钟未重连 | 该 shard 重试 | — | 可能重复写（正常路径不会双跑） |
| Agent 单节点滚动 | 该节点分片 interrupted → 重试 | 其他节点正常 | 少量进度回退 |
| 本地清单导入中真正故障转移 | 被标 failed | — | 需要重新上传 |
| 远程清单导入中故障转移 | 下一个 primary 恢复 | — | 无感 |
| 迁移耗时 | 继续 | Server 不起 | 发布等待 |
| 转发目标失联 | 继续 | 短暂暂停 | L1 503 + Retry-After |

## 11. 数据模型与接口变更

| 变更 | 说明 |
|---|---|
| `scheduler_leases.advertised_addr` | 新列，`TEXT NOT NULL DEFAULT ''`；旧二进制忽略，新二进制写入 |
| `AcquireOrRenewLeaseParams` / `SchedulerLease` | 增加 `AdvertisedAddr` |
| `LeaseInspector`（新接口） | standby 读取当前 holder 的 owner/epoch/address/expiry |
| 路由策略表 | `method + path pattern -> local/leader`，未登记默认 leader |
| 转发中间件 | epoch 校验、环路防护、流式转发 |
| `POST /drain?wait=` | Agent 本地 admin，可选等待活跃 attempt |
| `GET /api/cluster/leader` | 运维/排障端点 |

迁移编号从 000058 开始，沿用现有 golang-migrate 的 up/down 文件约定。

## 12. 可观测性

新增指标：

- `dataflux_server_is_primary`（gauge）、`dataflux_server_lease_epoch`（gauge）。
- `dataflux_server_ready`（gauge，`/readyz` 结果）。
- `dataflux_forwarded_requests_total{route,result}`、`dataflux_forward_latency_seconds`。
- `dataflux_unknown_shards`（gauge）、`dataflux_command_redeliveries_total`。
- Agent 侧：`dataflux_agent_drain_wait_seconds`、`dataflux_agent_interrupted_attempts_total`。

建议告警：

- 连续 `2 * lease TTL` 无 primary。
- Ready 端点数为 0。
- L1 转发 5xx 比例超过阈值。
- unknown shard 数量持续上升或超过 5 分钟仍未恢复。
- Agent 升级期间 interrupted 数量异常升高。

## 13. 测试与验收

### 13.1 单元测试

- 路由策略表：已知路由分类正确；未登记路由默认 leader；路径参数匹配。
- 转发中间件：epoch 不匹配拒绝；带转发头拒绝；授权头透传；目标为自身时拒绝。
- `/readyz`：shutdown、DB 失败、schema 不满足时返回 503；standby 返回 200。
- elector：advertised_addr 写入；standby 读取缓存；lease 过期后不再返回旧地址。

### 13.2 集成测试

- lease 表迁移后旧二进制仍可读写；新 leader 写入地址；standby 能读到。
- 转发代理对大 body 的流式转发（使用 `httptest` 模拟 100MB 级上传）。
- leader 在转发请求中途退出：standby 返回 503，不产生环路。
- Agent drain wait：有活跃 attempt 时阻塞、超时返回、无活跃 attempt 时立即返回。

### 13.3 e2e

- **Server 滚动期间长任务**：启动一个持续数十秒以上的 copy，滚动 Server；任务最终成功，进度单调，rclone job 没有被重启。
- **滚动中 kill leader**：确认 Agent 重连新 leader、snapshot 认领、shard 不重试。
- **standby 读 API**：直接请求 standby Pod IP，读接口 200；L1 接口成功转发。
- **Agent 滚动升级**：被重启节点的分片 interrupted 后重试成功，其他节点不受影响。
- **本地上传中转**：上传期间触发 leader 切换，验证请求 503 后可重试，不出现半写状态。
- **迁移兼容**：旧 Server 二进制在新 schema 上启动、读写正常。

### 13.4 发布演练 checklist

1. 确认没有 `importing` 状态的本地清单任务。
2. 执行 migrate，确认 `schema_migrations` clean。
3. 首次 Phase 2：Recreate/蓝绿；之后 RollingUpdate。
4. 观察 Lease 切换、`/readyz`、L1 转发失败率、unknown shard 数量。
5. 确认至少一个新副本成为 primary，且 Service 始终有 Ready endpoint。
6. 回滚路径：保留旧镜像 tag；确认旧二进制能读当前 schema。

## 14. 实施顺序

1. **迁移与 store**：新增 `advertised_addr`、`LeaseInspector`、elector 写入/读取和测试。
2. **readiness 与 leader 端点**：解耦 `/readyz`；新增 `/api/cluster/leader`；保持 leader-only 循环不变。
3. **路由策略与转发**：策略表、中间件、反向代理、epoch 校验、环路防护、单元/集成测试。
4. **首次上线**：用 Recreate/蓝绿发布 Phase 2；验证地址写入和转发。
5. **切换 RollingUpdate**：更新 Deployment 清单，做 e2e 滚动演练。
6. **Agent drain wait**：admin 端点、preStop、grace period、裸机 runbook。
7. **可观测性与告警**：指标、面板、告警规则。
8. **文档**：发布 runbook、回滚步骤、故障处置。

Phase 3 另立设计文档。

## 15. 风险与回滚

| 风险 | 缓解 |
|---|---|
| 转发环路或旧 leader 执行 L1 | 转发头 + epoch 校验 + 目标必须来自当前 lease |
| lease 中地址过期 | 每次 renew 更新；连接失败返回 503，短路缓存后重查 |
| 上传带宽翻倍 | 只影响控制面少量大请求；Phase 3 改直传对象存储 |
| Agent gRPC 重连抖动 | 建连阶段短抖；需要时增加 primary hint |
| 首次升级/回滚死锁 | 强制使用 Recreate/蓝绿，见 8.9 |
| 2 节点集群无法 maxSurge | 使用 `maxUnavailable: 1`，保留至少 1 个 Ready |
| 迁移不可回退 | expand-only + 旧二进制兼容测试 |

回滚步骤：

1. 回滚 Server 镜像到上一版本；使用 Recreate/蓝绿，不要滚动。
2. 确认 schema 仍满足旧二进制的 `RequiredVersion`；不需要 down migration。
3. Agent 回滚使用 `DATAFLUX_AGENT_VERSION=<版本>` 重装，状态目录保留。
4. 若转发机制本身出问题，把 Deployment 临时缩到单副本并恢复 `Recreate`，作为止血手段；不要让 L1 路由在 standby 上本地执行。

## 16. 备选方案

| 方案 | 结论 | 原因 |
|---|---|---|
| 只做蓝绿，不改 readiness | 作为 Phase 1 保留 | 空窗仍存在，不能称为滚动升级 |
| `maxSurge: 0` + Recreate | 拒绝 | 2 副本仍会卡在 rollout，且可能导致 lease 抖动 |
| 让 standby Ready 但只服务读，L1 全部拒绝 | 拒绝 | 取消/上传在发布期间不可用，体验差 |
| 独立 leader-aware gRPC Service | 暂缓 | Pod 级 readiness 无法按端口区分；当前 Agent 重试已可接受 |
| API/Controller 拆分 | Phase 3 | 改动大，收益是去掉转发和 L1 限制 |
| 本地操作改持久化 job | Phase 3 | 方向正确，但需要任务模型和对象存储改造 |

## 17. 可调整项

以下参数已给出默认值，后续可单独调整，不影响架构：

| 参数 | 默认值 | 调整影响 |
|---|---|---|
| Agent drain wait | 120s | 越大，短任务越容易自然完成；Pod 退出越慢 |
| Agent `terminationGracePeriodSeconds` | 180s | 必须大于 drain wait |
| Server `maxSurge` | 1 | 需要额外节点；节点不足时改用 `maxUnavailable: 1` |
| 转发小请求重试 | 1 次 | 仅限幂等、小 body 请求 |
| unknown shard 认领宽限 | 5 分钟（沿用现有常量） | 越大越不容易重复写，但故障恢复更慢 |
| unknown shard 认领宽限 | 5 分钟（沿用现有常量） | 越大越不容易重复写，但故障恢复更慢 |