# DataFlux

数据流动管理平台——基于 [rclone](https://rclone.org/) 的分布式数据同步控制平面。支持在任意两个 rclone remote（对象存储、文件系统、SFTP 等）之间进行**双向/单向同步**，提供任务管理、分片调度、冲突处理、实时进度监控等能力，可单点部署或以 Kubernetes 主备方式部署。

控制平面与执行节点完全解耦：

- **Server** 使用 PostgreSQL Lease 以主备模式运行，持有 Lease 的主 Pod 才对外 Ready 并接受 Agent 连接。
- **dmctl** 是独立构建的 HTTP 客户端，可通过 `make dmctl-build` 构建，并使用 `dmctl --help` 查看命令。
- **Worker Agent** 主动连接当前主节点，任务、文件操作、进度、错误和 remote 配置均通过持久化 Agent 命令与事件传递；Server 不直接访问 rclone RC。
- **Agent 数据面**的上下行消息、持久化命令 / 事件 / 结果，以及 rclone 管理方式见 [`docs/agent-data-plane.md`](docs/agent-data-plane.md)。
- **指标采集**的配置、后台快照、主备生命周期和当前实现范围见 [`docs/metrics.md`](docs/metrics.md)。
- **告警规则**的项目、阈值和通知语义见 [`docs/alerting.md`](docs/alerting.md)，完整 PromQL 与校验见 [`deploy/monitoring/alerts/`](deploy/monitoring/alerts/README.md)。
- **Grafana 仪表盘**的 JSON 导入文件、Provisioning 与验证说明见 [`deploy/monitoring/grafana/README.md`](deploy/monitoring/grafana/README.md)。

提交前运行完整门禁：

```bash
make tools
make agent-control-check
```

真实 rclone 基线固定使用 `v1.74.4`，验证 `attempt_id` group 能通过 `job/list` 和 `job/status` 唯一关联异步 Job。

---

## 功能特性

| 功能 | 说明 |
|---|---|
| 多 Remote 同步 | 支持所有 rclone remote 类型（S3、OSS、GCS、本地、SFTP 等）|
| 双向 / 单向 | 双向同步自动检测冲突，单向同步支持源端→目标端或反向 |
| 文件/目录筛选 | 可指定文件列表或目录列表，只同步指定路径 |
| 单文件同步 | 源端可指向单个文件：浏览框里文件与目录都可直接选择，派发时折叠为父目录 + 单文件清单 |
| 分片并行调度 | 按路径前缀分片，多 Worker 并行执行，自动重试 |
| 冲突处理 | 双端同时变更时挂起等待人工决策（覆盖A/B或跳过）|
| 传输限速 | 支持 BWLimit（K/M/G）、并发数（Transfers）按任务配置 |
| 实时进度 | Agent 采集 rclone 进度并持久化上报速度、字节数与文件数 |
| Worker 健康 | Agent gRPC 连接和健康事件驱动状态，失联自动禁止调度 |
| 任务停止 | 运行中任务可随时停止：中止在途 rclone 传输、不再派发新分片 |
| 级联删除 | 删除任务自动中止并清理其分片与冲突记录；孤儿数据后台定期清扫 |
| Worker 禁调度 | Drain 节点不再派发新分片与列举请求，在途分片跑完，便于平滑下线 |
| Remote 统一下发 | 版本化 remote 清单经 Agent 校验、幂等应用，更新期间临时禁止调度 |
| 负载均衡 | 最少连接 + 全局轮询打破平局，可配置单 Worker 最大分片数 |
| 主备控制平面 | PostgreSQL Lease 选主，只有主 Pod Ready 并接受 Agent 连接 |
| 任务恢复 | Agent SQLite 和快照在断线、重连、切主后恢复任务真实状态 |
| Web 控制台 | 内嵌前端，任务/Worker/远端/冲突一站式管理，支持全选与批量删除 |

---

## 架构概览

```
┌──────────────────────────────────────────────────────────┐
│                   DataFlux Control Plane                  │
│                                                          │
│   HTTP API ──► Scheduler ──► durable command outbox      │
│       │             │                 │                  │
│   Web UI        PostgreSQL ◄──── Agent gRPC              │
│                                      │                   │
│                              Agent ──► rclone rcd         │
└──────────────────────────────────────────────────────────┘
```

- **控制平面**：Go 编写，单二进制，内嵌前端
- **存储层**：PostgreSQL 持久化元数据；Redis 存基线快照 + 分布式锁
- **执行层**：Worker Agent 监督共享 rclone rcd，通过主动 gRPC 连接接收任务并上报状态

---

## 快速开始

在仓库根目录按需选择一条命令。三个入口相互独立。

| 用途 | 命令 | 前置条件 |
|---|---|---|
| 编译 | `make build` | Go 1.25+、Node.js 22.12+、npm |
| 本地部署 | `make local` | Go 1.25+、Docker Compose，前端有改动时可用 npm 或 Docker 构建 |
| Kubernetes 部署 | `make k8s` | kubectl、已配置的集群、镜像和 `deploy/.env` |

运行 `make help` 查看命令列表。用 `make help <命令>` 查看参数、默认值和示例，查询时不会执行编译或部署。

```bash
make help build
make help local
make help k8s
make help agent-release
```

### 1. 编译

```bash
make build
```

前端资源会嵌入 Server。生成的程序为根目录下的 `dataflux-server`、`dataflux-agent`、`dataflux-db` 和 `dist/dmctl/local/dmctl`。只编译后端可用 `make build-server` 复用已有前端资源。

### 2. 本地部署

```bash
make local              # 启动 PostgreSQL、Redis、VictoriaMetrics，执行迁移并启动 Server
make local MONITORING=0 # 不启动本地监控
make local AGENT=1      # 需要执行迁移任务时选这条，另需 rclone v1.74.4
make local-down         # 停止服务，保留数据
```

访问 [本地控制台](http://127.0.0.1:8080)。`make local` 默认在所有网卡监听 HTTP 和 Agent gRPC。可追加 `PORT=18080` 修改 HTTP 端口，或追加 `S3=1` 启动 MinIO。详见[本地开发指南](docs/local-development.md)。

默认启用[服务监控](http://127.0.0.1:8080/#/monitoring/server)、节点和任务历史。VictoriaMetrics 每 30 秒抓取一次，保留 7 天，查询端口仅绑定 `127.0.0.1:8428`。首次启动请等待至少两个采样周期。

本地模式关闭 IAM，请仅允许可信网络访问。仅限本机时运行 `make local BIND_IP=127.0.0.1 GRPC_BIND_IP=127.0.0.1`。

原命令 `./deploy/deploy.sh --mode=local --port=443` 仍可用，默认监听所有网卡。对应的 Make 命令是 `make local PORT=443`。两者均提供 HTTP，端口 443 不会自动启用 HTTPS。详见[脚本与 Make 命令对照](docs/deployment-scripts.md#脚本与-make-命令对照)。

### 3. Kubernetes 部署

首次运行 `make k8s` 会在缺少配置时生成 `deploy/.env` 并停止。填写镜像地址和版本、PostgreSQL、Redis、IAM、rclone 凭证及节点列表。确认当前 kubectl 上下文后再执行。

Kubernetes 默认只提供指标端点。如需服务、节点和任务历史，请在部署前按 [Kubernetes 监控配置](docs/deployment-scripts.md#kubernetes-监控配置) 接入已有 VictoriaMetrics，并配置逐 Pod 抓取。原生面板无需 Grafana。

```bash
kubectl config current-context
make k8s                # 默认部署已发布的镜像
make k8s BUILD=1        # 如需本地构建并推送镜像，改用此命令
```

集群需有可用的 PostgreSQL、Redis 和 IAM，以及至少两个可调度 Server 的节点。详见[部署参数](docs/deployment-scripts.md)。

---

## 配置

配置优先级（高→低）：**命令行 Flag > 环境变量 > dataflux.toml > 内置默认值**

### dataflux.toml

```toml
[server]
addr = ":8080"

[postgres]
dsn = "postgres://dataflux:pass@localhost:5432/dataflux?sslmode=disable"

[redis]
addr     = "localhost:6379"
password = ""
db       = 0
```

可参考 [`dataflux.toml.example`](dataflux.toml.example) 获取完整示例。
清单分片和差异清单按任务 ID 存入 Agent 的 `worker_dir`。多 Worker
部署时，参与同一任务的 Agent 应把该配置指向同一绝对路径的共享
NFS/PVC；目录结构和排障命令见
[`docs/worker-directory.md`](docs/worker-directory.md)。浏览器上传的
清单只在 Server 本地临时目录中落盘一次；导入结束后暂不删除，只打印日志。

### 环境变量

| 变量 | 说明 |
|---|---|
| `DATAFLUX_SERVER_ADDR` | 监听地址，默认 `:8080` |
| `DATAFLUX_SERVER_UPLOAD_TEMP_DIR` | 浏览器上传清单的临时目录，默认系统临时目录（`$TMPDIR` 或 `/tmp`）；只读容器中指向可写挂载 |
| `DATAFLUX_VERSION` | 左上角显示的部署版本；容器部署时使用镜像 tag |
| `DATAFLUX_PG_DSN` | PostgreSQL DSN |
| `DATAFLUX_REDIS_ADDR` | Redis 地址，如 `localhost:6379` |
| `DATAFLUX_REDIS_PASS` | Redis 密码 |
| `DATAFLUX_AUTH_DISABLED` | 显式关闭认证鉴权；仅限可信开发环境 |
| `DATAFLUX_IAM_ISSUER` | IAM OIDC Issuer |
| `DATAFLUX_IAM_CLIENT_ID` | IAM OAuth Client ID |
| `DATAFLUX_IAM_CLIENT_SECRET` | IAM OAuth Client Secret |
| `DATAFLUX_IAM_REDIRECT_URL` | IAM OAuth 回调地址 |
| `DATAFLUX_MANIFEST_S3_BUCKET` | 本地上传清单的归档 bucket；为空则清单下载功能关闭 |
| `DATAFLUX_MANIFEST_S3_ENDPOINT` | S3 兼容 endpoint；AWS S3 可留空，MinIO/Ceph 等需填 |
| `DATAFLUX_MANIFEST_S3_PUBLIC_BASE_URL` | 浏览器下载的公共域名/CDN；bucket 非空时必填 |
| `DATAFLUX_MANIFEST_S3_ACCESS_KEY` / `SECRET_KEY` | 静态凭证；两者都留空时走 SDK 默认凭证链（IRSA/节点角色） |
| 其余 `DATAFLUX_MANIFEST_S3_*` | `REGION`、`PREFIX`、`ACL`、`FORCE_PATH_STYLE`，见 [`docs/manifest-download-design.md`](docs/manifest-download-design.md) 第 9 节 |

### 命令行 Flag

```bash
./dataflux-server \
  --config     dataflux.toml   # 配置文件路径（默认 dataflux.toml）
  --pg-dsn     "postgres://..."
  --redis-addr "localhost:6379"
```

### 日志

所有进程使用统一的 `internal/logging`（zap）输出结构化日志：

- 默认 JSON 到 stderr，根字段 `service`、`version`，每条带 `level` 与 `caller`；
  HTTP/DB 链路自动带 `request_id`、`task_id`、`shard_id`。
- Server：`--log-format json|console`、`--debug`、`DATAFLUX_LOG_LEVEL`、
  `DATAFLUX_LOG_FORMAT`（环境变量优先于 flag）。
- Agent：`agent.log_level`、`agent.log_format`（TOML），或
  `DATAFLUX_LOG_LEVEL`、`DATAFLUX_LOG_FORMAT`（环境变量优先）。
- migrate：`DATAFLUX_LOG_LEVEL`、`DATAFLUX_LOG_FORMAT`。
- 错误文本经 `errtext.Redact` 脱敏；database/auth/http/collection 链路只记录
  分类字段（`error_type`、`sqlstate`、`error_kind`），不记录底层错误原文。
- 运行时调整级别（内存生效，重启回落到上面的启动配置；只接受
  `debug|info|warn|error`）：
  - Server：管理员 `dmctl log-level show` / `dmctl log-level set --level debug --yes`，
    或直接 `GET/PUT /api/admin/log-level`（PUT body `{"level":"debug"}`）；
    active/standby 下只有 primary 的 HTTP 入口可用。
  - dmctl 的 `local` 环境默认指向 `http://127.0.0.1:8080`，可用
    `DMCTL_LOCAL_SERVER` 覆盖（防止误指向 prod，不是安全边界）；仅显式 `--token` 认证，
    不会发送缓存会话或 `DMCTL_USERNAME`/`DMCTL_PASSWORD`。
  - Agent：本地 admin（默认 `127.0.0.1:9081`）`GET/PUT /log-level`。
- `make lint-logs` 禁止在 `internal/logging` 之外 import stdlib `log`，禁止
  `logf` 回调。

---

## 部署

详见[任务传输限速](docs/task-bandwidth.md)。

### 本地单点（开发 / 测试）

```bash
./deploy/deploy.sh --mode=local
# 同时启动 MinIO，本地即可使用清单文件下载
./deploy/deploy.sh --mode=local --s3
```

PostgreSQL + Redis 运行在 Docker 容器中，Server 和 Worker Agent 以原生进程运行。
本地模式始终设置 `DATAFLUX_AUTH_DISABLED=true`，不会启用 IAM；
默认不启动本地 Agent。Worker 由 Agent gRPC 连接动态登记，不需要在管理页面注册；
需要脚本同时启动一个默认 Worker 时使用 `--agent`。

`--s3` 会额外启动 MinIO（API `9000`、Console `9001`），创建
`dataflux-manifests` 桶并开启匿名只读；公共下载地址默认使用主机主 IP。
已有外部 S3（包括 Ceph RGW）时不要加 `--s3`：把 `MANIFEST_S3_*` 写进
`deploy/.env`，`deploy.sh --mode=local` 会自动读取并只把这一组变量传给
Server。也可以直接导出 `DATAFLUX_MANIFEST_S3_*`；完整说明见
[`docs/local-development.md`](docs/local-development.md)。

### Kubernetes（生产）

主备 Deployment + DaemonSet，两个 Server Pod 节点互斥，PostgreSQL Lease
保证任意时刻只有一个 Pod 提供服务：

```bash
# 可提前生成配置文件，保留已有配置
test -f deploy/.env || (umask 077 && cp deploy/.env.example deploy/.env)
vim deploy/.env
make k8s
```

`deploy/.env` 是 Bash 配置文件，连接串等含特殊字符的值请加单引号。设置 `RCLONE_NODES=worker-a,worker-b` 可自动标记节点；留空则使用已具备 `dataflux.io/rclone=true` 标签的节点。使用独立的 `IMAGE_TAG` 发布新版本，确保工作负载更新。自定义命名空间时请同时核对外部 PostgreSQL 和 Redis 的 DNS 地址。

容器部署使用三个独立镜像：`server`、`migrate` 和 `agent`。默认执行
`make image-and-push` 会构建并推送全部镜像；也可以使用
`make image-and-push-server`、`make image-and-push-migrate` 或
`make image-and-push-agent` 单独处理某个组件。

**K8s 架构：**

```
Deployment: dataflux × 2  （podAntiAffinity 保证分布在不同节点）
DaemonSet:  rclone-worker  （仅在 dataflux.io/rclone=true 的节点运行）
```

Agent 主动连接稳定的 Service gRPC 地址。只有取得 PostgreSQL Lease 的主 Pod 通过 `/readyz`，因此 Service 只把 HTTP 和 gRPC 流量发送给主 Pod；切主期间 Agent 自动重连并补发本地持久化事件。

停止：
```bash
./deploy/down.sh --mode=k8s --namespace=dataflux-test          # 保留 namespace
./deploy/down.sh --mode=k8s --namespace=dataflux-test --purge  # 删除 namespace
```

---

## Worker Agent 配置

生产环境由 `dataflux-agent` 启动并监督 rclone rcd：

```bash
DATAFLUX_SERVER_GRPC_ADDR=dataflux.dataflux.svc.cluster.local:9090 \
DATAFLUX_WORKER_ID=worker-1 \
DATAFLUX_AGENT_STATE_DIR=/var/lib/dataflux-agent \
RC_USER=dataflux RC_PASS=your-password \
dataflux-agent
```

Agent SQLite 目录必须持久化。Kubernetes DaemonSet 默认将 `/var/lib/dataflux-agent` 挂载到节点 hostPath；删除该目录会丢失断线期间待补发事件和本地任务恢复信息。remote 只在控制台维护，Server 下发完整版本化清单，Agent 校验后幂等应用。

Agent 与 Server 之间的上下行消息、持久化命令 / 事件 / 结果，以及 rclone
管理方式统一记录在
[`docs/agent-data-plane.md`](docs/agent-data-plane.md)，后续扩展 Agent 功能前先
查阅该文档并同步更新。

### 裸金属 / 虚拟机

完整的安装、升级、排障和日常开发说明见
[`docs/worker-agent-guide.md`](docs/worker-agent-guide.md)。

Linux AMD64 安装包同时包含固定版本的 rclone。默认配置使用
`https://dataflux.example.com`，TLS 在入口终止，Agent 使用系统 CA
校验证书：

```bash
curl -fsSL https://downloads.example.com/dataflux-agent/agent/install-agent.sh | \
  sudo env DATAFLUX_REGION=idc bash
```

安装器会写入完整默认配置、启用服务并等待 Agent 成功连接 Server。卸载命令及完整配置示例见
[`docs/worker-agent-guide.md`](docs/worker-agent-guide.md)。

Server 环境必须先启用 `deploy/k8s/optional/05-agent-grpc-ingress.yaml`
等价的同域名 h2c 路由；在该入口发布前，服务会持续重连且 `/readyz` 返回 503。

新装裸金属 Worker 默认启用独立的 `dataflux-agent.service` 和 `dataflux-rcd.service`。
Agent 使用 `/etc/dataflux/agent.toml` 和 `/var/lib/dataflux-agent`，
日志由 journald 收集。独立 rcd 的日志写入 `/var/log/dataflux-rcd/rclone.log`。

裸机 TOML 与 Kubernetes 环境变量可以并存，配置优先级为显式启动参数、
环境变量、TOML、默认值。`/healthz` 表示 Agent 进程正常，`/readyz` 仅在
Agent 已完成 Server 握手时返回成功。

---

## API 参考

所有接口均返回 `application/json`。

### 健康检查

```
GET /healthz
→ {"status":"ok"}

GET /readyz
→ 主 Pod: {"status":"ready"}；备 Pod: HTTP 503
```

### 任务管理

| 方法 | 路径 | 说明 |
|---|---|---|
| `POST` | `/api/tasks` | 创建任务 |
| `GET` | `/api/tasks` | 列出自己的任务和其他用户公开的任务；管理员可查看所有任务 |
| `GET` | `/api/tasks/{id}` | 获取任务详情 |
| `PUT` | `/api/tasks/{id}/visibility` | 所有者公开或取消公开任务，请求体为 `{"is_public":true}` 或 `{"is_public":false}` |
| `POST` | `/api/tasks/{id}/scan` | 触发扫描并调度分片 |
| `POST` | `/api/tasks/{id}/stop` | 停止任务：中止在途传输，任务标记为已取消 |
| `DELETE` | `/api/tasks/{id}` | 删除任务：级联中止并清理其分片与冲突记录 |
| `GET` | `/api/tasks/{id}/shards` | 列出任务的所有分片 |
| `GET` | `/api/tasks/{id}/insight/export.csv` | 下载数据洞察最新一轮目录统计 CSV |
| `GET` | `/api/insight/manifests/{id}/attrs-file` | 下载导出清单的属性 TSV（鉴权后 302 到对象存储） |
| `GET` | `/api/tasks/{id}/conflicts` | 列出任务的待处理冲突 |

任务默认私有。所有者可在详情页点击“公开任务”，让所有其他已登录用户在对应任务列表中看到该任务，并只读查看进度、详情、分片和日志。同步和归档任务支持公开（创建时可通过 `is_public` 指定，之后可由所有者切换）；公开不授予重跑、重试、停止、编辑、删除或生成分享链接的权限，管理员仍保留既有管理权限，但不能替其他所有者公开或取消公开任务。

公开状态和分享链接互相独立：取消公开后，其他用户不能再通过列表或普通详情地址读取该任务，但已有分享链接仍然有效。列表和公开访客的详情响应不会包含分享 token；响应中的 `read_only` 表示当前用户是否只能读取该任务。导出和差异清单洞察任务遵守相同的公开规则，内部预检查任务不能公开。

公开状态接口必须显式传入布尔值 `is_public`；空请求、缺少该字段或传入 `null` 均返回 HTTP 400，不改变已有公开状态。

### 导出清单属性（`export_attrs` / `export_hash`）

`POST /api/insight/manifests` 在 `mode=export` 时可附带属性列：

```json
{ "mode": "export", "source_fs": "vepfs:data/", "list_type": "all_files",
  "export_attrs": ["Type","Size","AccessTime","ChangeTime","ModifyTime"],
  "export_hash": "md5sum" }
```

- 候选清单来源二选一：`manifest_fs`（远端 TXT）或 `selection_paths`（粘贴，
  内联下发）。两者互斥，同时传 400；`all_files` 不接受 `selection_paths`。
  粘贴上限 200,000 行 / 4 MiB。
- 白名单：`Path` / `Type` / `Size` / `ModifyTime` / `AccessTime` / `ChangeTime`。
  `Path` 恒选；`Name` 与 `CreationTime` 不在白名单（`Path` 已含文件名，
  三套生产存储都不提供 `STATX_BTIME`）。
- `export_hash` 是**枚举**而非 bool：`""`（默认）= 关闭、不读文件内容，
  `"md5sum"` = 算 MD5。用枚举是为后续换算法（sha256/crc64）留协议位。
- **仅支持 `local` 类型远端**，且需要源端同地域 Worker 本地挂载。纯 S3 源
  或跨 region 只有 SFTP 可达时，创建即 400。
- 老 Agent 没有 `export_attrs` 能力时创建返回 503（**硬门禁**，不是「少个
  功能」）。
- 产物：`source-files.attrs.tsv`（带表头）+ `source-files.attrs.meta.json`。
  无属性且无 hash 时走直通，`output_path` 直接指向 `inventory.raw.txt`。
- 配置了对象存储时额外提供下载链接；归档失败不影响任务终态。

详见 [`docs/diff-manifest.md`](docs/diff-manifest.md) 的「Export Attributes」一节。

**创建任务示例：**

```bash
curl -X POST http://localhost:8080/api/tasks \
  -H 'Content-Type: application/json' \
  -d '{
    "name":         "prod-sync",
    "source_fs":    "s3:my-bucket/data",
    "destination_fs":    "oss:backup-bucket/data",
    "direction":    "bidirectional",
    "bw_limit":     "100M",
    "transfers":    8,
    "filter_type":  "dir_list",
    "filter_paths": ["users/", "logs/2024/"]
  }'
```

**filter_type 取值：**

| 值 | 说明 |
|---|---|
| `all` | 同步所有文件（默认）|
| `file_list` | 只同步 `filter_paths` 中列出的精确文件路径 |
| `dir_list` | 只同步 `filter_paths` 中列出的目录下的所有文件 |

### Worker 管理

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/api/workers` | 列出所有 Worker |
| `GET` | `/api/regions` | 列出当前已知调度区域（remote `dm_region` + Worker `region`）|
| `POST` | `/api/workers/{id}/scheduling` | 启用/禁止调度，Body: `{"disabled": true}` |
| `DELETE` | `/api/workers/{id}` | 删除 Worker（在线且有活跃分片的受保护）|

### 远端管理

| 方法 | 路径 | 说明 |
|---|---|---|
| `POST` | `/api/remotes` | 创建远端（rclone 配置自动推送到所有在线 Worker）|
| `GET` | `/api/remotes` | 列出所有远端 |
| `PUT` | `/api/remotes/{id}` | 更新远端（同步推送到 Worker）|
| `DELETE` | `/api/remotes/{id}` | 删除远端（同步从 Worker 移除配置）|

控制面将完整 remote 清单作为版本化 Agent 命令下发。Agent 校验内容哈希并幂等应用；新 Agent 连接时会自动接收当前清单。

#### 远端路径前缀别名（params 中的 dm_path_display / dm_path_actual）

管理员可为任意类型的远端在 `params` 中配置一对「前端可见前缀 → 真实前缀」映射（与 `dm_region`
同为 `dm_` 前缀的控制面元数据，不写入 Worker 的 rclone 配置，也不需要数据库迁移）：

```json
{ "dm_region": "aliyun", "dm_path_display": "/mnt/public-data/", "dm_path_actual": "/mnt/public-data-a1/" }
```

任务创建、清单来源、数据洞察清单与目录浏览（list-dirs / list-files / stat）入口把命中
`dm_path_display` 的路径整体替换为 `dm_path_actual` 后执行，未命中的路径原样透传；列表、详情、
SSE、分片全路径与洞察 CSV 等普通用户可见出口按当前配置把真实前缀还原为 alias 形态展示。
设计细节与验收清单见 [`docs/remote-prefix-alias.md`](docs/remote-prefix-alias.md)。

#### Remote 区域配置 (dm_region)

在 remote 的 `params` 中添加 `dm_region` 字段，指定该 remote 所在的调度区域。可选值为下面 4 个内置区域，或通过 `POST /api/regions` 创建的自定义区域；`GET /api/regions` 可列出当前已知区域。

**内置区域（Built-in Regions）：**

| 区域代码 | 区域名称 | 说明 |
|---|---|---|
| `idc` | 自建 IDC | 自建 IDC 机房 |
| `volcengine` | 火山云 | 火山引擎云服务 |
| `aliyun` | 阿里云 | 阿里云服务 |
| `tencent` | 腾讯云 | 腾讯云服务 |

**使用示例：**

```json
{
  "name": "深圳万国",
  "type": "local",
  "params": {
    "dm_region": "idc"
  },
  "mount_points": ["/mnt/sharedfs/share", "/mnt/sharedfs/private"]
}
```

区域对调度的约束取决于 remote 类型：

| remote 类型 | 区域约束 |
|---|---|
| 纯 `local`（数据在 Worker 本机挂载上）| 强制：只能由该区域内的 Worker 访问，区域内没有可用 Worker 时失败 |
| `s3` 等网络后端，或启用 SFTP 的 `local` | 软偏好：优先选同区域 Worker，没有时回退到其他区域 |

浏览接口（`/api/fs/list-dirs`、`/api/fs/list-files`、`/api/fs/stat`）必须传 `region`，且 remote 配置了 `dm_region` 时两者必须一致，否则返回 400。创建任务时，如果通过 `pinned_workers` 指定了 Worker，纯 `local` remote 要求该 Worker 与 remote 在同一区域（存在同区域 SFTP 等价路径时除外）。

**区域默认归档目标端（仅管理员）：**

每个源端区域可配置一个默认 landing 目标端（一个 `s3` 远端 + 一个归档桶）；同一远端和桶可绑定多个源端区域。

| 方法 | 路径 | 说明 |
|---|---|---|
| `PUT` | `/api/regions/{code}/landing-target` | 设置/切换默认目标端，Body: `{"remote_id":"remote_xxx","bucket":"cfs-archive"}`；`bucket` 可省略以复用远端已有桶 |
| `DELETE` | `/api/regions/{code}/landing-target` | 清除默认目标端（保留远端上的桶配置）|

配置保存在目标远端 `params` 的 `dm_landing_bucket` / `dm_landing_source_regions`（控制面元数据，不下发 Worker）。`GET /api/regions` 对所有已登录用户返回 `has_landing_target`（该区域是否有可用的默认目标），仅对管理员返回含远端/桶名的 `landing_target`；控制台对“默认解析的归档目标端”默认隐藏具体地址，用户点击查看后才显示。可作为默认目标端的只能是**未配置 `root`、且未启用路径别名（`dm_path_display` / `dm_path_actual`）**的 `s3` 远端：绑定/切换时拒绝，已绑定远端编辑时也不能添加 `root` 或别名（需先清除绑定）。创建 landing 任务时可省略 `destination_fs`，服务端会解析为 `<remote>:<bucket>/<源端区域>/<task_id>` 并作为任务的 `destination_fs` 持久化；创建时只校验归档路径的挂载点，不受归档远端 `allowed_users` 限制（显式填写目标端仍走完整白名单校验）。**重跑不做任何豁免**：landing 是 move 语义会删除源端数据，重跑可能删除与首次不同的文件，因此无论任务最初是否省略目标端、当前绑定是否仍是默认目标，重跑都要求当前操作者对 `destination_fs` 通过完整的 `validateRemoteFS`（归档远端 `allowed_users` + 挂载点），无权时返回 403。`destination_from_default` 不是持久化字段，只是任务详情/列表响应按当前绑定实时计算出的展示提示，用于前端默认隐藏默认解析出的归档地址。landing 源端不限制远端类型，目标端仍须为 `s3`。

landing 任务本身不再要求管理员：创建由 IAM `dataflux_landing:Create` 授权，删除/重跑/停止由 `dataflux_landing:Delete` / `Execute` 授权，修改任务配置（含并发传输数 `transfers` 与每 Worker 分片上限 `max_shards_per_worker`）及上传/重新上传路径清单由 `dataflux_landing:Update` 授权；读列表和详情按所有权或 `is_public` 公开状态决定，普通用户只需 `dataflux_landing:Read/List` 即可只读查看公开的 landing 任务。创建时省略 `destination_fs` 可以直接使用管理员配置的区域默认目标端（归档远端可用 `allowed_users` 仅对管理员开放，此时普通创建者省略目标端仍可创建）；显式填写目标端则仍须通过远端 `allowed_users` 白名单校验。重跑不做默认目标端豁免，须按当前操作者校验目标远端访问，无权时返回 403。单分片重试除 `dataflux_shard:Retry` 外还要求父任务类型的 `Create` 动作。按分片重试（单分片/批量失败分片）与定时触发不会重新校验目标远端的 `allowed_users`，这是有意取舍，详见 [IAM 接入说明](docs/iam-integration.md) 的 5.3 与 7.2.1。

### 任务状态

任务在其生命周期中会经历以下状态：

| 状态 | 说明 |
|---|---|
| `pending` | 已创建，等待调度 |
| `importing` | 正在上传或拆分大型清单文件，此阶段不会执行任何分片 |
| `running` | 正在执行，至少有一个分片在运行或等待执行 |
| `canceling` | 收到停止请求，正在等待所有活跃分片报告终止结果 |
| `completed` | 所有分片成功完成 |
| `failed` | 至少有一个分片失败 |
| `canceled` | 已取消，所有分片均已终止且至少有一个分片确认被取消 |
| `deleting` | 删除中的墓碑状态，活跃任务正在被停止，执行历史在清理前仍可访问 |

`completed`、`failed`、`canceled` 为终态。对已处于 `completed`、`failed`、`canceled`、`deleting` 的任务调用停止接口会返回 409。


### 分片进度

```
GET /api/shards/{id}/progress
→ {"bytes_done":..., "bytes_total":..., "speed":..., "eta":...}
```

### 冲突处理

```
GET  /api/conflicts                           # 列出所有待处理冲突
POST /api/conflicts/{id}/resolve              # 处理冲突
     Body: {"resolution": "overwrite_with_a"|"overwrite_with_b"|"skip", "actor": "username"}
```

---

## 项目结构

```
.
├── cmd/server/
│   ├── main.go          # 入口：配置加载、依赖注入、HTTP 启动
│   └── static/          # 内嵌前端（go:embed）
├── internal/
│   ├── api/             # HTTP 路由与处理器
│   ├── agentserver/     # Agent gRPC 接入、持久化命令投递、ACK 与结果接收
│   ├── agent/           # Worker Agent 控制客户端、执行器、rclone 监督
│   ├── agentstate/      # Agent SQLite 持久化状态
│   ├── agentcontract/   # Agent / Server / Shard 状态机与迁移契约
│   ├── agentconfig/     # Agent 配置加载
│   ├── baseline/        # Baseline 存储接口（Memory / Redis）
│   ├── config/          # TOML 配置 + 环境变量加载
│   ├── diff/            # 文件差异计算
│   ├── leader/          # PostgreSQL Lease 主备选举
│   ├── model/           # 领域模型（Task / Shard / Worker / Conflict）
│   ├── scheduler/       # 分片调度器（最少连接 + 轮询）
│   └── store/           # Store 接口（Memory / PostgreSQL）
├── proto/dataflux/agent/v1/ # Agent gRPC 协议
├── gen/dataflux/agent/v1/   # 生成的协议代码
├── migrations/              # PostgreSQL 版本化迁移
├── deploy/
│   ├── deploy.sh        # 统一部署脚本（自动探测 local / k8s 模式）
│   ├── down.sh          # 统一停止脚本
│   ├── local/           # 本地部署辅助脚本
│   ├── k8s/             # Kubernetes 清单
│   └── .env.example     # K8s 模式密钥配置模板
├── docker-compose.yml   # 本地开发依赖（PostgreSQL + Redis）
├── Dockerfile           # 多阶段构建
└── dataflux.toml.example
```

---

## 开发

```bash
# 编译
go build -o dataflux-server ./cmd/server

# 仅启动依赖（PG + Redis），本地 go run 开发
docker compose up -d postgres redis
DATAFLUX_PG_DSN='postgres://dataflux:dataflux123@127.0.0.1:5432/dataflux?sslmode=disable' \
  go run ./cmd/migrate
go run ./cmd/server

# 测试
go test ./...
```

Server 启动时只校验 PostgreSQL schema 版本，不再自动建表。Kubernetes
部署会先运行 `deploy/k8s/03-migrate.yaml`，迁移成功后才更新两个主备
Server Pod。`/healthz` 只用于存活检查；只有持有 PostgreSQL Lease 的主
Pod 才会启动调度和后台任务并通过 `/readyz`。

---

## 依赖

| 依赖 | 用途 |
|---|---|
| [pgx/v5](https://github.com/jackc/pgx) | PostgreSQL 驱动 + 连接池 |
| [golang-migrate](https://github.com/golang-migrate/migrate) | PostgreSQL 版本化迁移与迁移锁 |
| [go-redis/v9](https://github.com/redis/go-redis) | Redis 客户端 |
| [BurntSushi/toml](https://github.com/BurntSushi/toml) | TOML 配置解析 |

---

## License

MIT
