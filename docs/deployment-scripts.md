# DataFlux 部署脚本使用手册

本文覆盖仓库中的全部 Shell 脚本。日常操作优先使用顶层入口或对应的
Makefile 任务；标记为“内部脚本”的文件通常不需要直接执行。

运行 `make help` 查看命令列表。用 `make help <命令>` 查看参数、默认值和示例，查询时不会执行编译或部署。

```bash
make help build
make help local
make help k8s
make help agent-release
```

## 脚本与 Make 命令对照

| 操作 | 脚本入口 | Make 快捷命令 |
|---|---|---|
| 编译前端及四个程序 | — | `make build` |
| 仅编译 Server，复用静态资源 | — | `make build-server` |
| 本地启动 | `./deploy/deploy.sh --mode=local` | `make local` |
| 指定 HTTP 端口 | `./deploy/deploy.sh --mode=local --port=443` | `make local PORT=443` |
| 关闭本地监控 | `MONITORING=0 ./deploy/deploy.sh --mode=local` | `make local MONITORING=0` |
| 同时启动 Worker | `./deploy/deploy.sh --mode=local --agent` | `make local AGENT=1` |
| 同时启动 Worker 和 MinIO | `./deploy/deploy.sh --mode=local --agent --s3` | `make local AGENT=1 S3=1` |
| 停止本地服务并保留数据 | `./deploy/down.sh --mode=local` | `make local-down` |
| 按配置部署到 Kubernetes | `./deploy/deploy.sh --mode=k8s` | `make k8s` |
| 构建并推送镜像后部署 | `./deploy/deploy.sh --mode=k8s --build` | `make k8s BUILD=1` |

**本地入口的默认值有差异。** `make local` 直接调用 `deploy/local/up.sh`，HTTP 和 gRPC 默认监听所有网卡，且不读取 `deploy/.env`。统一脚本 `deploy/deploy.sh --mode=local` 默认监听所有网卡，并读取该文件中的清单存储配置。两种方式都关闭 IAM。

本地模式关闭 IAM，请仅允许可信网络访问。仅限本机时运行 `make local BIND_IP=127.0.0.1 GRPC_BIND_IP=127.0.0.1`。 远程 Agent 使用 Server 的实际内网 IP，例如 `DATAFLUX_SERVER_GRPC_ADDR=http://10.9.8.72:9090`。

端口参数只改变 HTTP 监听端口。443 仍使用明文 HTTP，部分系统还需要低端口绑定权限。要使用 HTTPS，请参考[本地端口和 HTTPS](local-development.md#本地端口和-https)。

## 1. 本地开发

本地模式默认使用 Docker Compose 运行 PostgreSQL、Redis 和 VictoriaMetrics，Server 与可选的 Agent
使用本机二进制。默认运行数据写入绝对路径 `/tmp/dataflux-local`，不会写入代码仓。

内置监控每 30 秒抓取一次，保留 7 天。端口设置和外部数据源见[本地监控](local-development.md#本地监控)。

### `deploy/local/up.sh`

启动本地依赖并执行 migrate，然后构建、启动 Server。默认不启动 Agent。

```bash
./deploy/local/up.sh
./deploy/local/up.sh --agent
./deploy/local/up.sh --s3
./deploy/local/up.sh --addr=0.0.0.0 --port=18080
./deploy/local/up.sh --grpc-port=19090
./deploy/local/up.sh --agent --agent-admin-port=19081 --rclone-port=15572
```

支持的参数：

| 参数 | 作用 |
|---|---|
| `--agent` | 额外启动一个 ID 为 `local-worker` 的 Agent |
| `--s3` | 启动 MinIO 并启用清单文件下载；已有外部 S3 时改用 `DATAFLUX_MANIFEST_S3_*` 环境变量，不要加此参数 |
| `--no-s3` | 明确不启动 MinIO |
| `--addr=<IP>` | Server HTTP 监听地址；默认监听全部网卡 |
| `--port=<端口>` | Server HTTP 端口，默认 `8080` |
| `--grpc-port=<端口>` | Server 的 Agent gRPC 端口，默认 `9090` |
| `--agent-admin-port=<端口>` | Agent 管理端口，默认 `9081` |
| `--rclone-port=<端口>` | rclone RC 端口，默认 `5572` |
| `--rclone-user=<用户>` | 本地 rclone RC 用户名 |
| `--rclone-pass=<密码>` | 本地 rclone RC 密码 |
| `--no-agent` | 明确不启动 Agent |

常用环境变量：

```bash
DATAFLUX_LOCAL_STATE_DIR=/var/tmp/dataflux-dev  # 必须是非根目录绝对路径
DATAFLUX_AGENT_REGION=idc
GRPC_PORT=19090
RCLONE_BINARY=/absolute/path/to/rclone
MINIO_API_PORT=9000                             # --s3 时的 MinIO API 端口
MINIO_CONSOLE_PORT=9001                         # --s3 时的 MinIO Console 端口
MANIFEST_S3_BUCKET=dataflux-manifests           # --s3 时创建的桶名
MANIFEST_S3_PUBLIC_BASE_URL=http://...          # --s3 时覆盖公共下载前缀
MINIO_IMAGE=...                                 # 内部镜像仓库覆盖
MINIO_MC_IMAGE=...
```

脚本可以重复执行。再次执行时只会停止 PID 文件所记录且可执行文件匹配的旧实例，
不会自动杀死占用端口的其他进程。

### `deploy/local/down.sh`

优雅停止脚本启动的 Agent 和 Server，再停止 PostgreSQL、Redis、VictoriaMetrics 和可选的 MinIO 容器。保留
Docker 数据卷以及 `/tmp/dataflux-local` 中的 SQLite、配置和日志。MinIO 未启动时
停止它也是无操作；重新启用清单下载时用 `./deploy/local/up.sh --s3`。

```bash
./deploy/local/down.sh
DATAFLUX_LOCAL_STATE_DIR=/var/tmp/dataflux-dev ./deploy/local/down.sh
```

自定义运行目录时必须与启动命令使用相同的 `DATAFLUX_LOCAL_STATE_DIR`。停止命令
支持重复执行。

### `deploy/local/reset.sh`

停止本地进程，删除本地 Agent 状态和 Docker Compose 数据卷，恢复全新环境。
该操作不可恢复，脚本会要求交互确认。

```bash
./deploy/local/reset.sh
DATAFLUX_LOCAL_STATE_DIR=/var/tmp/dataflux-dev ./deploy/local/reset.sh
```

### `deploy/local/process.sh`

内部公共函数库，供 `up.sh`、`down.sh` 和 `reset.sh` source。不要直接执行。
它负责校验 PID 对应的可执行文件、等待优雅退出以及检测端口冲突。

## 2. 统一入口

### `deploy/deploy.sh`

默认使用 local 模式，不探测集群。只有 `--mode=k8s` 会部署到当前 kubectl 上下文。显式传入的命名空间、镜像标签和节点列表优先于配置文件。

```bash
./deploy/deploy.sh --mode=local
./deploy/deploy.sh --mode=local --s3
./deploy/deploy.sh --mode=local --agent --addr=0.0.0.0
./deploy/deploy.sh --mode=local --agent --grpc-port=19090

./deploy/deploy.sh --mode=k8s
./deploy/deploy.sh --mode=k8s --namespace=dataflux-test
./deploy/deploy.sh --mode=k8s --build --tag=<镜像标签>
./deploy/deploy.sh --mode=k8s --nodes=node-a,node-b
```

local 模式直接调用 `deploy/local/up.sh`，除 `--mode=local` 外的参数都会原样转发，
因此支持 `up.sh` 的全部当前及后续参数。K8s 模式使用 `--build`、`--tag`、
`--namespace` 和 `--nodes`，并要求先配置 `deploy/.env`。

首次运行 `make k8s` 会在配置缺失时生成仅当前用户可读写的 `deploy/.env` 并退出。替换示例地址和所有 CHANGEME 后重试。IAM 客户端凭证写入 Secret，其他 IAM 参数由 `dataflux-iam` ConfigMap 注入，未设置的参数沿用 `02-configmap.yaml` 中的 TOML 配置。修改环境变量后需更新镜像标签或重启对应 Pod 才能生效。

清单文件下载的配置也统一写在 `deploy/.env`：`MANIFEST_S3_*` 中的非密钥项由
`deploy.sh` 生成 ConfigMap `dataflux-manifest-s3`，`MANIFEST_S3_ACCESS_KEY` /
`MANIFEST_S3_SECRET_KEY` 写入 Secret `dataflux-secrets`；`MANIFEST_S3_BUCKET`
留空即关闭。`--mode=local` 也会读取同一段 `MANIFEST_S3_*` 并映射成
`DATAFLUX_MANIFEST_S3_*`，但不会传递 `.env` 里的 IAM/PG/Redis 配置。使用 Helm values 管理部署时，应以 Helm values 为准，不使用这里的示例清单直接
覆盖线上部署；新增的 ConfigMap/Secret 字段也需要同步到 Helm values。

迁移 Job 不设置执行硬截止时间，失败后不自动重试。`deploy/.env` 中的
`MIGRATION_WAIT_TIMEOUT_SECONDS` 控制部署脚本等待迁移的秒数，默认 3600，
必须为正整数。等待超时或失败只阻止 Server/Agent 更新，保留原 Job；
不要通过重启或删除仍在运行的 Job 结束等待，否则可能中断并发建索引。
脚本每 2 秒同时检查 `Complete` 和 `Failed`，发现 `Failed=True` 后立即
打印日志并退出，不会继续等满总时限；每次状态请求和轮询间隔受剩余时限约束。

重跑脚本只会删除已成功完成的旧迁移 Job，然后用本次镜像重新检查并迁移，
不会把旧镜像的成功当成本次 schema 已就绪。对于未完成、失败或正在删除的
Job，脚本停止并打印诊断命令。等待超时后先检查状态和日志；仍在运行时，
可以观察状态，看到 `Complete=True` 后按 Ctrl+C 结束观察，再重跑部署。
Ctrl+C 仅停止客户端观察，不停止 Job：

```bash
kubectl get job dataflux-db --namespace=dataflux -o yaml
kubectl logs job/dataflux-db --namespace=dataflux --all-containers=true
kubectl get job dataflux-db --namespace=dataflux --watch -o yaml
./deploy/deploy.sh --mode=k8s
```

Job 若已失败，先按 [数据库索引审查](database-index-review.md) 检查并恢复
dirty migration 和无效索引，确认没有仍在执行的构建，才手动删除失败 Job
并重新部署。Helm 或其他发布系统也需单独核对迁移 Job 的执行期限及发布
等待期限；仓库示例的修复不代表线上配置已同步生效。

### Kubernetes 监控配置

`make k8s` 创建指标 Service，VictoriaMetrics 和抓取规则由集群管理员提供。历史面板默认关闭。启用后，采集器逐个抓取 Server Pod 的指标并写入 VictoriaMetrics。打开面板时，浏览器通过 DataFlux Server 查询历史数据。节点在线状态和任务实时进度不依赖 VictoriaMetrics。

**1. 配置 Server。** 编辑 [02-configmap.yaml](../deploy/k8s/02-configmap.yaml) 中的 `dataflux.toml`。将 `public_url` 加到已有的 `[server]` 段，保留原有监听配置。合并下列其余配置，保持 YAML 中的缩进，避免重复声明 TOML 段。

```toml
[server]
public_url = "https://dataflux.example.com"

[observability]
worker_enabled = true
business_enabled = true

[monitoring]
query_url = "https://vm.example.com/select/0/prometheus"
query_cluster = "production"
scrape_interval_seconds = 30
server_enabled = true
task_enabled = true
```

- `public_url` 填用户访问控制台的地址。开启任务业务采集时必填。
- `query_url` 填 Server 可访问的 VictoriaMetrics 租户查询根地址。远端必须使用 HTTPS，不附加 `/api/v1/query`、凭据或查询参数。
- `query_cluster` 精确匹配采集数据的 `cluster` 标签。示例中的 `production` 可替换。留空只匹配标签为空或缺失的序列。
- `scrape_interval_seconds` 支持 30 或 60 秒，须与抓取周期一致。数据保留时间由 VictoriaMetrics 管理。
- 原生面板无需设置 `monitoring.enabled`。该开关用于 [Grafana 内嵌](monitoring-embedding.md)。

**2. 配置采集。** 在采集器中选择 `dataflux` 命名空间下带有 `app=dataflux,component=metrics` 标签的 Service。通过 Endpoints 或 EndpointSlice 发现主备 Pod，分别抓取 `metrics` 端口的 `/metrics`（TCP 9091）。保留备用 Pod，即使它未就绪。只允许可信采集器访问此端口。

确保写入的序列包含 `namespace="dataflux"`、`job="dataflux-metrics"`、匹配的 `cluster` 和各自的 `pod`、`instance` 标签。容器资源面板还依赖集群指标，详见[指标与采集要求](metrics.md)。

**3. 部署并验证。** 运行 `make k8s`。如果只更新了 ConfigMap 且 Pod 未重新创建，请按发布流程滚动重启 Server 以加载配置。至少等待两个采样周期，然后在 VictoriaMetrics 查询以下表达式，替换示例集群名。

```promql
up{namespace="dataflux",job="dataflux-metrics",cluster="production"}
```

默认双副本部署应看到两个不同的 Pod，且值均为 1。用管理员账号打开 `/#/monitoring/server` 查看趋势。如果抓取成功但面板为空，先核对查询租户和标签，再检查 Server 日志中的查询错误。

### `deploy/down.sh`

停止 local 环境，或删除仓库示例 K8s 资源：

```bash
./deploy/down.sh
./deploy/down.sh --mode=local
./deploy/down.sh --mode=k8s --namespace=dataflux-test
./deploy/down.sh --mode=k8s --namespace=dataflux-test --purge
./deploy/down.sh --mode=k8s --namespace=dataflux-test --clear-node-labels
```

不带参数时固定进入 local 模式，不再根据当前 `kubectl` context 自动选择。K8s
模式必须同时显式指定 `--mode=k8s` 和 `--namespace=<名称>`，会删除指定 namespace
中的工作负载、Service、ConfigMap 和 Secret。`--purge` 还会删除整个 namespace，
包括其中的 PVC 和其他资源。

节点标签属于集群级资源，可能同时被其他 namespace 使用，因此默认不会删除。
确认集群中没有其他 DataFlux 部署依赖这些标签时，才使用 `--clear-node-labels`
清理所有 `dataflux.io/rclone=true` 标签。

## 3. 裸金属 Agent

### `deploy/baremetal/install-agent.sh`

面向 Linux AMD64 主机的一键安装脚本。`DATAFLUX_REGION` 必填；默认安装 latest，
并启动独立的 `dataflux-agent.service` 和 `dataflux-rcd.service`。

```bash
curl -fsSL https://downloads.example.com/dataflux-agent/agent/install-agent.sh | \
  sudo env DATAFLUX_REGION=idc bash
```

常用覆盖项：

```bash
DATAFLUX_SERVER_GRPC_ADDR=https://dataflux.example.com
DATAFLUX_REGION=idc
DATAFLUX_WORKER_ID=worker-shenzhen-01
DATAFLUX_NODE_UID=asset-0001
DATAFLUX_AGENT_VERSION=<版本号>
```

双服务节点再次运行安装脚本时，仅升级 Agent 二进制并重启 Agent。已有 TOML、SQLite 和 rcd 继续使用，升级期间可保留活动传输。[Agent 升级说明](worker-agent-guide.md#27-升级与指定版本)

多台 Worker 共用 NFS 工作目录时，在每台主机设置相同的 `DATAFLUX_AGENT_WORK_GID`。预建目录须使用该数字 GID、设置 setgid 位，并允许 Agent 和 rcd 写入与遍历。新建的本地工作目录可省略该变量，由系统分配组 GID。工作目录应与 Agent 私有状态、rcd 配置和日志目录分开。
无法访问 Webfile 的主机可改用 `DATAFLUX_AGENT_ARCHIVE` 指向预先拷贝到本机的
发布归档进行离线安装，详见
[`worker-agent-guide.md`](worker-agent-guide.md) 的“离线部署”一节。

### `deploy/baremetal/download-agent-offline.sh`

在有网络的机器上下载离线部署所需文件，默认自动解析 Webfile `latest/VERSION`，
把 `install-agent.sh`、`uninstall-agent.sh`、归档和 SHA-256 文件写入
`dataflux-agent-offline/`：

```bash
curl -fsSLO https://downloads.example.com/dataflux-agent/agent/download-agent-offline.sh
chmod +x download-agent-offline.sh
./download-agent-offline.sh
# 也可直接从仓库运行
./deploy/baremetal/download-agent-offline.sh
DATAFLUX_AGENT_VERSION=v0.1.2 ./deploy/baremetal/download-agent-offline.sh
DATAFLUX_AGENT_DOWNLOAD_DIR=/tmp/agent-offline ./deploy/baremetal/download-agent-offline.sh
```

把输出目录整体拷贝到离线主机后，使用 `install-agent.sh` 的
`DATAFLUX_AGENT_ARCHIVE` 参数完成安装；卸载时直接运行同目录的
`uninstall-agent.sh`，无需访问 Webfile。

### `deploy/baremetal/start-agent.sh`

安装到 `/usr/local/sbin/dataflux-agent-start` 的 systemd 启动辅助脚本。它会重启或
启用服务，并等待 `/healthz` 和 `/readyz`。

```bash
sudo /usr/local/sbin/dataflux-agent-start
```

可通过 `DATAFLUX_AGENT_HEALTH_TIMEOUT_SECONDS`、
`DATAFLUX_AGENT_READY_TIMEOUT_SECONDS` 和 `DATAFLUX_AGENT_ADMIN_URL` 调整等待行为。

### `deploy/baremetal/uninstall-agent.sh`

先在 Server 禁用 Worker 调度，等待活动分片、待核验分配和清单操作排空。脚本检查本地账本，停止 Agent 后再次检查，然后停止 rcd。普通卸载会移除程序、systemd unit 和服务配置，保留 SQLite、rclone remote 配置、日志和工作目录。

```bash
curl -fsSL https://downloads.example.com/dataflux-agent/agent/uninstall-agent.sh | sudo bash
```

确认无需恢复本地文件后，可使用 `DATAFLUX_AGENT_PURGE=1` 彻底清理：

```bash
curl -fsSL https://downloads.example.com/dataflux-agent/agent/uninstall-agent.sh | \
  sudo env DATAFLUX_AGENT_PURGE=1 bash
```

独立双服务支持 `DATAFLUX_AGENT_PURGE=1`，可对尚未卸载的 `ready` 安装执行排空卸载后清理，也可对已普通卸载的 `uninstalled` 安装再次执行清理。清理前会校验 `/etc/dataflux/independent-install/ledger.sha256`，随后删除 SQLite 状态目录、rclone 配置和日志文件（父目录为空时删除）、工作目录、安装记录。工作目录位于 NFS/CIFS/FUSE 等共享文件系统，或状态目录/工作目录包含挂载点时，脚本会拒绝清理，请使用普通卸载后手动处理。

### 双服务卸载后重装

普通卸载会在 `/etc/dataflux/independent-install` 保留配置和账本校验文件。保持 Worker 禁用调度，重新执行安装命令，确认两项服务就绪后再恢复调度。

安装在运行中的双服务节点上时，默认仅升级 Agent，SQLite schema 必须与目标 Agent 严格一致。要同时替换包中的 rclone，先禁用 Worker 调度并暂停给它发起新的清单操作，再传入 `DATAFLUX_AGENT_UPGRADE_RCLONE=1`。脚本依次停止 Agent 和 rcd，并等新服务就绪。Agent 重连后会将中断的分片标为失败，管理员可恢复调度并手动重试。升级失败会尝试重启最后一次通过就绪检查的版本。中断后用相同命令重跑，回滚文件保留到服务就绪。涉及 SQLite schema 迁移时，先使用原版本完成排空卸载，再用目标版本重装。

### `deploy/baremetal/package-agent.sh`

内部打包脚本。日常使用 Makefile 入口：

```bash
make agent-release
make agent-release VERSION=v0.8.0
```

产物位于 `dist/agent/<version>/`。可用 `RCLONE_BINARY` 复用本地 rclone，或用
`OUTPUT_DIR`、`CACHE_DIR`、`DATAFLUX_RCLONE_VERSION` 覆盖构建参数。

### `deploy/baremetal/publish-agent.sh`

Webfile 发布脚本。要求已登录 Webfile、具备 namespace 权限且 Git 工作区
干净。日常使用：

```bash
make agent-publish
make agent-publish VERSION=v0.8.0
make agent-publish WEBFILE_NAMESPACE=dataflux-agent
```

脚本最后才更新 `latest/VERSION`。`ALLOW_DIRTY=1` 仅用于临时验证，不应正式发布。

### `deploy/baremetal/test-install.sh`

在 Linux AMD64 临时目录中验证打包、安装前检查、双服务重装、重复卸载、彻底卸载和
校验和失败路径，不会修改宿主机 systemd：

```bash
./deploy/baremetal/test-install.sh
```

## 4. CI 和破坏性测试

### `deploy/ci/install-rclone.sh`

内部 CI 工具，下载并校验固定版本 rclone。通常执行 `make rclone-tool`，无需直接
调用：

```bash
make rclone-tool
RCLONE_VERSION=1.74.4 RCLONE_OUTPUT=/tmp/rclone ./deploy/ci/install-rclone.sh
```

解压依赖 `unzip` 或 Python 3 的 `zipfile` 模块。

### `test/e2e/k8s_agent_failover.sh`

主动删除当前主 Server Pod，验证备 Pod 接管、Service Endpoint 收敛、Agent 重连，
以及 Agent Pod 没有重启。该测试会中断集群服务，只能在测试环境执行：

```bash
DATAFLUX_E2E_ALLOW_DISRUPTION=1 \
DATAFLUX_E2E_NAMESPACE=dataflux-test \
  ./test/e2e/k8s_agent_failover.sh
```

也可以通过 Makefile 执行，但仍必须显式允许中断：

```bash
DATAFLUX_E2E_ALLOW_DISRUPTION=1 DATAFLUX_E2E_NAMESPACE=dataflux-test \
  make e2e-k8s-failover
```

可通过
`DATAFLUX_E2E_SERVER_SELECTOR`、`DATAFLUX_E2E_AGENT_SELECTOR`、
`DATAFLUX_E2E_AGENT_CONTAINER` 和 `DATAFLUX_E2E_FAILOVER_MAX_SECONDS` 适配部署。

## 5. 快速选择

| 目标 | 推荐命令 |
|---|---|
| 只启动本地 Server | `./deploy/local/up.sh` |
| 本地 Server 加一个 Worker | `./deploy/local/up.sh --agent` |
| 停止并保留本地数据 | `./deploy/local/down.sh` |
| 清空本地环境 | `./deploy/local/reset.sh` |
| 安装裸金属 Worker | `install-agent.sh` 的 curl 命令 |
| 卸载并保留 Worker 状态 | `uninstall-agent.sh` 的 curl 命令 |
| 卸载并清理 Worker 本地状态 | `uninstall-agent.sh` 的 curl 命令 + `DATAFLUX_AGENT_PURGE=1` |
| 构建裸金属包 | `make agent-release` |
| 发布裸金属包 | `make agent-publish` |
| 构建推送三个容器镜像 | `make image-and-push` |
