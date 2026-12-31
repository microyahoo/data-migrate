# DataFlux 本地 Server 与 Worker 测试指南

本文说明在开发机上启动 DataFlux Server，以及向本地 Server 添加一个或多个
Worker Agent。Worker 不需要在页面或 API 中预先创建；Agent 与 Server 完成 gRPC
握手后会自动注册，并出现在控制台的 Worker 列表中。

全部部署脚本的参数、内部辅助脚本和破坏性操作说明参见
[`deployment-scripts.md`](deployment-scripts.md)。

## 1. 前置条件

- Go 1.25 或更高版本。
- Docker 和 Docker Compose，且 Docker daemon 已启动。内置监控使用 `host-gateway`，需要 Docker Engine 20.10+ 和可用的本机端口 `8428`。
- rclone v1.74.4。只启动 Server 时不要求安装 rclone。
- 本机的 `5432`、`6379`、`8080`、`9090` 和 `9091` 端口未被其他服务占用；启动
  Worker 时还需要空闲的 Agent Admin 端口（默认 `9081`）和 rclone RC 端口
  （默认 `5572`）。使用 `--s3` 时还需要 `9000`（MinIO API）和 `9001`
  （MinIO Console）。

检查依赖：

```bash
go version
docker version
docker compose version
rclone version
```

启动前检查端口是否被占用：

```bash
ss -lntp | grep -E ':5432|:6379|:8080|:9090|:9081|:5572'
```

PostgreSQL 和 Redis 已由本项目的 Docker Compose 启动时，`5432/6379` 处于监听
状态是正常的。若本机已经运行其他 DataFlux Agent，不要停止或复用它的
`9081/5572`；为新 Worker 指定其他 Admin 和 rclone RC 端口。

## 2. 启动 Server

在仓库根目录执行以下命令。默认 HTTP 和 gRPC 监听所有网卡。

```bash
make local
# 需要本地 Worker 时可用 make local AGENT=1
# 停止服务并保留数据用 make local-down
```

需要读取 `deploy/.env` 中的外部清单存储配置时可使用以下入口。该脚本默认监听所有网卡，建议显式传入地址。

```bash
GRPC_BIND_IP=127.0.0.1 ./deploy/deploy.sh --mode=local --addr=127.0.0.1
```

脚本会完成以下操作：

1. 通过 Docker Compose 启动 PostgreSQL、Redis 和 VictoriaMetrics。
2. 构建并执行数据库 migrate。
3. 构建并启动 Server，HTTP 监听 `8080`，Agent gRPC 监听 `9090`，独立指标 HTTP 监听 `9091`。内置监控使用 `METRICS_PORT` 指定指标端口，需允许 Docker 网桥访问；抓取地址为 `http://127.0.0.1:9091/metrics`，业务端口不再提供指标。

默认不会启动本地 Agent。需要添加 Worker 时，按第 3 节在另一个终端中启动。

本地模式始终关闭 IAM，以匿名管理员身份运行，不读取项目 `.env` 或
`dataflux.toml` 中的 IAM 配置。该行为只适用于可信的本地开发环境。

### 本地监控

```bash
make local PORT=443                       # 默认开启服务、节点和任务监控
make local PORT=443 MONITORING=0          # 停止内置 VictoriaMetrics，关闭面板
make local VM_PORT=18428 METRICS_PORT=19091
make help local
```

使用 `PORT=443` 时浏览器打开 `http://<Server IP>:443/#/monitoring/server`，默认端口为 8080。服务和节点监控仅管理员可见，任务历史沿用任务查看权限。内置监控不依赖 Grafana。VictoriaMetrics 每 30 秒采集一次，进程 CPU 使用核数和常驻内存来自 Server 进程，容器限额和 cAdvisor 网络面板仅适用于 Kubernetes。首次启动通常需等 1～2 分钟，任务和节点历史需有对应的活动数据。

`VM_IMAGE` 可覆盖镜像，`VM_PORT` 默认 8428，仅监听本机回环地址。容器通过 `host.docker.internal` 抓取宿主机 `/metrics`，默认端口 9091，请限制访问来源。`make local-down` 保留监控卷，默认保留最近 7 天样本。`deploy/local/reset.sh` 会同时删除监控和业务数据。

传入 `DATAFLUX_LOCAL_CONFIG`、`--config` 或 `DATAFLUX_MONITORING_QUERY_URL` 时默认使用外部配置，等同于 `MONITORING=external`。需要覆盖自定义配置并启动内置监控时显式指定 `MONITORING=1`。`MONITORING=0` 关闭监控查询和面板，独立指标端点仍可用。

排查时在宿主机查看 `curl http://127.0.0.1:8428/targets`，确认 `dataflux-metrics` 状态为 `up`。再查看 `/api/admin/monitoring` 的 `server_panels`、`worker_panels` 和 `task_enabled`。`enabled` 只代表 Grafana 嵌入开关。调整配置后重启 Server 并刷新浏览器。

### 本地端口和 HTTPS

以下命令任选一条，默认都使用 HTTP。两者不能同时占用同一地址的 443 端口。

```bash
make local PORT=443                          # HTTP 和 gRPC 默认监听所有网卡
./deploy/deploy.sh --mode=local --port=443   # HTTP 和 gRPC 默认监听所有网卡
```

在本机访问 `http://127.0.0.1:443`，注意保留 `http://`。如果系统限制普通用户绑定 443，可改用 `make local PORT=18080`。需要 HTTPS 时，建议让反向代理在 443 端口配置 TLS 证书并转发到 `http://127.0.0.1:8080`。本地模式关闭 IAM，请勿将控制台直接暴露到不可信网络。

### 指定监听地址

Server 可以绑定全部网卡或指定的非回环地址：

```bash
# 明确监听所有 IPv4 网卡
./deploy/local/up.sh --addr=0.0.0.0

# 监听开发机的指定地址
./deploy/local/up.sh --addr=192.168.1.10

# 同时修改 HTTP 端口
./deploy/local/up.sh --addr=0.0.0.0 --port=18080

# 同时修改 Agent gRPC 端口
./deploy/local/up.sh --addr=0.0.0.0 --port=18080 --grpc-port=19090
```

`--addr` 只控制 Server HTTP 和控制台的监听地址；`--grpc-port` 控制 Agent gRPC
监听端口，默认是 `9090`。也可以通过 `GRPC_PORT=19090` 环境变量设置 gRPC
端口，命令行参数优先。通过 `GRPC_BIND_IP` 指定 gRPC 监听地址。
`0.0.0.0` 是监听地址，浏览器应使用 `http://127.0.0.1:8080` 或开发机的实际
IP 访问。使用非回环地址时，需要确认主机防火墙允许访问相应端口。

启动后访问：

```text
控制台:       http://127.0.0.1:8080
Server HTTP:  0.0.0.0:8080
Agent gRPC:   0.0.0.0:9090
```

检查状态和日志：

```bash
curl -i http://127.0.0.1:8080/healthz
curl -i http://127.0.0.1:8080/readyz
tail -f /tmp/dataflux-local/dataflux-server.log
```

Server `/readyz` 返回 200 表示当前本地实例已取得主节点 Lease。

### 清单文件下载（MinIO）

本地上传的清单文件可以选择归档到 S3 兼容存储，任务详情页随后提供下载入口。
本地开发用 `--s3` 启动内置 MinIO 即可：

```bash
./deploy/local/up.sh --s3
# 等价入口
./deploy/deploy.sh --mode=local --s3
```

脚本会启动 MinIO、创建 `dataflux-manifests` 桶并开启匿名只读，然后把以下
默认值注入 Server：

```text
MinIO API:     http://127.0.0.1:9000
MinIO Console: http://127.0.0.1:9001  (minioadmin / minioadmin)
下载前缀:      http://127.0.0.1:9000/dataflux-manifests
```

MinIO 不支持对象 ACL，因此本地固定 `DATAFLUX_MANIFEST_S3_ACL=`（空串），
公共读由桶的匿名下载策略提供，只适合本机开发。公共下载前缀默认使用主机的
主网卡 IP（例如 `http://192.168.1.10:9000/dataflux-manifests`），这样从其他机器
访问页面时下载地址也能用；如果主机有多张网卡或自动识别的 IP 不对，可以覆盖：

```bash
MANIFEST_S3_PUBLIC_BASE_URL=http://192.168.1.10:9000/dataflux-manifests \
  ./deploy/local/up.sh --s3
```

已有外部 S3/MinIO 时不要加 `--s3`，直接导出完整变量后再启动：

```bash
export DATAFLUX_MANIFEST_S3_ENDPOINT=https://s3.example.internal
export DATAFLUX_MANIFEST_S3_BUCKET=dataflux-manifests
export DATAFLUX_MANIFEST_S3_PUBLIC_BASE_URL=https://cdn.example.com/dataflux-manifests
export DATAFLUX_MANIFEST_S3_ACCESS_KEY=...
export DATAFLUX_MANIFEST_S3_SECRET_KEY=...
./deploy/local/up.sh
```

也可以把下面这组写进 `deploy/.env`（该文件已被 gitignore）：

```bash
MANIFEST_S3_ENDPOINT=https://s3.example.internal
MANIFEST_S3_REGION=us-east-1
MANIFEST_S3_BUCKET=dataflux-manifests
MANIFEST_S3_PREFIX=dataflux/manifests
MANIFEST_S3_PUBLIC_BASE_URL=https://cdn.example.com/dataflux-manifests
MANIFEST_S3_ACCESS_KEY=...
MANIFEST_S3_SECRET_KEY=...
MANIFEST_S3_ACL=
MANIFEST_S3_FORCE_PATH_STYLE=true
```

`./deploy/deploy.sh --mode=local` 会自动读取 `deploy/.env` 里的
`MANIFEST_S3_*` 并映射成 `DATAFLUX_MANIFEST_S3_*`；本地模式不会读取或传递
其中的 IAM、PG、Redis 配置。

`--s3` 与已导出的 `DATAFLUX_MANIFEST_S3_*` 不能同时使用，脚本会直接报错。
`MINIO_API_PORT` / `MINIO_CONSOLE_PORT` 可修改端口。镜像默认使用 Docker Hub 官方 `minio/minio` 与 `minio/mc`；
也可用 `MINIO_IMAGE` / `MINIO_MC_IMAGE` 覆盖。注意 2021 年以前的 mc
缺少 `alias set`，2021 年以前的 server 不支持 `--console-address`。

## 3. 只启动 Server，再手动添加 Worker

先按第 2 节启动 Server，然后在另一个终端中启动 Worker。以下命令会把 SQLite
状态、rclone 配置和日志都放在 `/tmp/dataflux-worker-01`：

```bash
mkdir -p /tmp/dataflux-worker-01/logs/rclone
```

仓库的 `.tools/rclone` 存在时优先使用该固定版本；否则使用 `PATH` 中的 rclone：

```bash
RCLONE_BINARY="$(pwd)/.tools/rclone"
[[ -x "${RCLONE_BINARY}" ]] || RCLONE_BINARY="$(command -v rclone)"

go run ./cmd/agent \
  --config /dev/null \
  --server http://127.0.0.1:9090 \
  --worker-id local-worker-01 \
  --node-uid local-node-01 \
  --region idc \
  --state /tmp/dataflux-worker-01/agent.db \
  --admin-addr 127.0.0.1:9081 \
  --rclone-binary "${RCLONE_BINARY}" \
  --rc-addr 127.0.0.1:5572 \
  --rclone-config /tmp/dataflux-worker-01/rclone.conf \
  --rclone-log /tmp/dataflux-worker-01/logs/rclone/rclone.log
```

如果默认端口已被另一个本地 Agent 占用，例如可改为：

```bash
# 在上面的启动命令中替换这两项
--admin-addr 127.0.0.1:19081 \
--rc-addr 127.0.0.1:15572
```

`worker-id` 是 Server 中的 Worker 身份，`node-uid` 是节点身份。本地多实例测试时，
每个 Worker 必须使用不同的 `worker-id` 和 `node-uid`。`region` 必须是 Server 已知
区域；内置区域包括 `idc`、`volcengine`、`aliyun` 和 `tencent`。

Agent 默认以前台进程运行，按 `Ctrl+C` 停止。它启动成功后会自动注册，无需调用
Worker 创建接口。

需要快速联调时，也可以显式要求脚本启动一个默认 Worker：

```bash
./deploy/local/up.sh --agent
```

该 Worker 的 ID 为 `local-worker`，区域默认为 `idc`。可以通过环境变量
覆盖区域：

```bash
DATAFLUX_AGENT_REGION=volcengine ./deploy/local/up.sh --agent
```

默认 Agent Admin/rclone RC 端口被占用时，可以同时覆盖：

```bash
./deploy/local/up.sh --agent --agent-admin-port=19081 --rclone-port=15572
```

需要修改 Server 的 Agent gRPC 端口时，脚本启动的默认 Worker 会自动连接同一
端口，无需再单独配置 Agent：

```bash
./deploy/local/up.sh --agent --grpc-port=19090
```

## 4. 添加第二个本地 Worker

同一台开发机可以启动多个 Agent，但每个实例必须使用独立的身份、SQLite 文件、
Admin 端口、rclone RC 端口、rclone 配置和日志。例如：

```bash
mkdir -p /tmp/dataflux-worker-02/logs/rclone

RCLONE_BINARY="$(pwd)/.tools/rclone"
[[ -x "${RCLONE_BINARY}" ]] || RCLONE_BINARY="$(command -v rclone)"

go run ./cmd/agent \
  --config /dev/null \
  --server http://127.0.0.1:9090 \
  --worker-id local-worker-02 \
  --node-uid local-node-02 \
  --region idc \
  --state /tmp/dataflux-worker-02/agent.db \
  --admin-addr 127.0.0.1:9082 \
  --rclone-binary "${RCLONE_BINARY}" \
  --rc-addr 127.0.0.1:5573 \
  --rclone-config /tmp/dataflux-worker-02/rclone.conf \
  --rclone-log /tmp/dataflux-worker-02/logs/rclone/rclone.log
```

检查第二个 Worker：

```bash
curl -i http://127.0.0.1:9082/readyz
curl -s http://127.0.0.1:8080/api/workers
```

不要让两个 Agent 共用 SQLite 状态库或同一个 rclone RC 端口。若复用
`worker-id`，后连接实例会被视为同一 Worker 的新连接，而不是新增 Worker。

## 5. 完全手动启动，便于调试 Server

需要在终端直接观察 Server 日志或附加调试器时，可以不用一键脚本。

先启动依赖并执行迁移：

```bash
docker compose up -d postgres redis

DATAFLUX_PG_DSN='postgres://dataflux:dataflux123@127.0.0.1:5432/dataflux?sslmode=disable&pool_max_conns=10' \
  go run ./cmd/migrate
```

再以前台进程启动 Server：

```bash
DATAFLUX_AUTH_DISABLED=true \
DATAFLUX_PG_DSN='postgres://dataflux:dataflux123@127.0.0.1:5432/dataflux?sslmode=disable&pool_max_conns=10' \
DATAFLUX_REDIS_ADDR=127.0.0.1:6379 \
DATAFLUX_SERVER_ADDR=:8080 \
DATAFLUX_SERVER_GRPC_ADDR=:9090 \
  go run ./cmd/server --config /dev/null
```

`--config /dev/null` 用于避免当前目录中的 `dataflux.toml` 影响本地测试，
`DATAFLUX_AUTH_DISABLED=true` 明确关闭 IAM。Server 就绪后，使用第 3 节命令添加
Worker。

## 6. 停止与重置

停止一键脚本启动的 Server、Agent、PostgreSQL、Redis 和 MinIO，同时保留数据：

```bash
./deploy/local/down.sh
```

停止脚本可以重复执行。它会先停止脚本托管的 Worker Agent，再优雅停止 Server，
最后停止 PostgreSQL、Redis 和 MinIO 容器；数据卷、Agent SQLite、rclone 配置和
日志都会保留在仓库外的绝对路径 `/tmp/dataflux-local`。PID 文件过期或被系统
复用时，脚本会核对进程身份，不会终止无关进程。重新启动并继续使用清单下载
时加 `--s3`。

需要修改本地运行目录时，必须传入绝对路径，并在启动、停止和重置时使用同一个值：

```bash
DATAFLUX_LOCAL_STATE_DIR=/var/tmp/dataflux-dev ./deploy/local/up.sh
DATAFLUX_LOCAL_STATE_DIR=/var/tmp/dataflux-dev ./deploy/local/down.sh
```

Server 启动脚本同样支持重复执行：

```bash
./deploy/local/up.sh
./deploy/local/up.sh
```

第二次执行会优雅停止前一个脚本托管的 Server，等待 HTTP `8080` 和 Agent gRPC
`9090` 端口（或 `--port`、`--grpc-port` 指定的端口）释放，然后启动新实例。
若端口属于其他进程，脚本会报错退出，不会自动终止该进程。

手动前台启动的 Agent 需要在对应终端按 `Ctrl+C` 停止。

删除本地 PostgreSQL、MinIO 数据卷及一键启动 Agent 的 SQLite 状态，恢复到全新环境：

```bash
./deploy/local/reset.sh
```

`reset.sh` 是破坏性操作，会要求交互确认。手动 Worker 使用的
`/tmp/dataflux-worker-*` 不由该脚本管理，需要确认无用后自行清理。

## 7. 常见问题

### Server 启动时报 IAM 配置错误

请使用 `./deploy/local/up.sh`，或按第 5 节显式传入
`DATAFLUX_AUTH_DISABLED=true` 和 `--config /dev/null`。本地测试不应配置 IAM。

### Agent 已启动但 `/readyz` 返回 503

检查 Agent 日志中的 gRPC 连接错误，并确认 Server 的 gRPC 端口（默认 `9090`）
正常监听：

```bash
ss -lntp | grep -E ':8080|:9090|:5572|:9081'
curl -i http://127.0.0.1:8080/readyz
```

### Worker 出现但被禁止调度

确认 `--region` 与控制台中的区域代码完全一致。未知区域的 Agent 可以连接，但
Server 会将其保持为禁止调度状态。

### rclone 无法启动

确认 `rclone version` 为 v1.74.4，并检查传给 `--rclone-binary` 的路径是否可执行。
Agent 管理的 rclone 详细日志位于对应的 `--rclone-log` 路径。

### 迁移报 `Dirty database version N`（rebase 后改了迁移编号）

`up.sh` 在迁移步骤失败，`schema_migrations` 停在 `version=N, dirty=true`。常见于
分支自己的迁移在 rebase 后改了编号：本地库按旧编号执行过（例如旧的
`000059_diff_manifest_export_attrs`），而 rebase 后同一个数字对应了另一个迁移
（新的 `000059_independent_rcd_assignments`）。迁移器只保存数字版本，无法区分
"同号不同结构"，于是会从一个从未执行过的迁移开始重跑，失败后把版本标成 dirty。

只对本地开发库操作：

```bash
# 1. 先备份
docker exec dataflux-postgres pg_dump -U dataflux -d dataflux > /tmp/dataflux-before-repair.sql

# 2. 核对库里实际有哪些对象，不要凭报错猜
docker exec dataflux-postgres psql -U dataflux -d dataflux \
  -c "select column_name from information_schema.columns where table_name='diff_manifest_tasks' and column_name like 'attrs%';" \
  -c "select to_regclass('independent_rcd_assignments');"

# 3. 回退到两套迁移定义一致的最后一个版本（本例是 58），并清 dirty
docker exec dataflux-postgres psql -U dataflux -d dataflux \
  -c "update schema_migrations set version=58, dirty=false;"

# 4. 用当前代码的迁移器补齐，并确认最终干净
DATAFLUX_PG_DSN='postgres://dataflux:dataflux123@127.0.0.1:5432/dataflux?sslmode=disable' \
  /tmp/dataflux-db
docker exec dataflux-postgres psql -U dataflux -d dataflux \
  -c "select version, dirty from schema_migrations;"
```

第 2 步不能省：只有确认回退版本之前的结构确实都已存在，重跑才是安全的。已经执行过
旧编号的共享库或生产库不能套用这套步骤，必须先核对实际对象再制定专门的升级方案，
参见 [database-index-review.md](database-index-review.md) 与
[observation-events.md](observation-events.md)。

### 不要用 `DATAFLUX_TEST_PG_DSN` 指向开发库 `dataflux`

一批 `*_Postgres` 集成测试会**清表**：它们直接 `DELETE FROM tasks` / `TRUNCATE`，
还有的会跑 `dbmigrations.Up`。把 `DATAFLUX_TEST_PG_DSN` 指到 `deploy/local/up.sh`
用的那个库（`dataflux`），跑一次测试就会把本地任务、分片、Worker 全删掉。

```bash
# 错：这就是开发库
export DATAFLUX_TEST_PG_DSN='postgres://dataflux:dataflux123@127.0.0.1:5432/dataflux?sslmode=disable'

# 对：单独的测试库
docker exec dataflux-postgres psql -U dataflux -d postgres -c 'CREATE DATABASE dataflux_test'
export DATAFLUX_TEST_PG_DSN='postgres://dataflux:dataflux123@127.0.0.1:5432/dataflux_test?sslmode=disable'
```

同一个 PG 上还有 `dataflux_server_test` / `dataflux_e2e` / `dataflux_agent_control_test` 等
按用途分开的库，沿用即可（见 `docs/agent-command-outcome-race.md`）。

另外：**多个包并行跑同一个测试库会互相污染**。`go test ./internal/...` 会同时启动多个测试
二进制，它们共用一个库，会出现死锁、`no rows in result set`、甚至某包跑满超时；
**逐个包跑**（`go test ./internal/api/ ...`）才是稳定的。

误删之后的恢复路径：本地库没有自动备份，只能靠事先的 `pg_dump`。
定期做一份（`deploy/local/reset.sh` 之前尤其要做）：

```bash
docker exec dataflux-postgres pg_dump -U dataflux -d dataflux > /tmp/dataflux-db-$(date +%Y%m%d-%H%M%S).sql
```
