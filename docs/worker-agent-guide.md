# DataFlux Worker Agent 部署与开发指南

本文说明如何在裸金属服务器或虚拟机上部署 DataFlux Worker Agent，以及开发者如何在本地构建、测试和发布 Agent。当前发布包仅支持 Linux AMD64，并固定携带 rclone `v1.74.4`。

Agent 的**上行数据 / 下行数据 / rclone 管理模型**以及“后续新增 Agent
功能时需要更新哪些文件”见
[`agent-data-plane.md`](agent-data-plane.md)；本文件聚焦部署和开发。

仓库内全部部署和测试脚本的统一索引参见
[`deployment-scripts.md`](deployment-scripts.md)。

## 1. 运行结构

默认安装的裸金属 Worker 由两个进程组成：

- `dataflux-agent`：主动连接 DataFlux Server，接收任务和配置，持久化本地状态，并通过 RC 调度作业。
- `rclone rcd`：由独立的 systemd 服务拉起和监督，实际执行文件扫描与传输。

Agent 以 systemd 服务运行。默认使用以下路径：

| 路径 | 用途 |
|---|---|
| `/usr/local/bin/dataflux-agent` | Agent 二进制 |
| `/usr/local/lib/dataflux-agent/rclone` | 固定版本的 rclone 二进制 |
| `/usr/local/sbin/dataflux-agent-start` | 启动并等待健康、就绪的辅助脚本 |
| `/etc/dataflux/agent.toml` | Agent 配置文件 |
| `/var/lib/dataflux-agent/agent.db` | Agent SQLite 状态库 |
| `/var/lib/dataflux-rcd/rclone.conf` | rclone remote 配置 |
| `/var/log/dataflux-rcd/` | rclone 日志目录 |
| `/etc/systemd/system/dataflux-agent.service` | systemd unit |

`/var/lib/dataflux-agent` 必须使用持久化磁盘。删除该目录会丢失断线期间尚未上报的事件和本地任务恢复信息。

Linux 裸金属 Worker 使用独立 rcd。先执行 `dataflux-db up` 并启动 Server，再安装 Worker。安装器先查询主 Server 的能力，再创建 `dataflux-agent.service` 和 `dataflux-rcd.service`。Agent 与 rcd 均以 root 运行：Agent 需要执行远程升级，rcd 需要访问本地挂载目录；数据目录继续使用 `dataflux-work` 组管理。新装的默认共享工作目录为 `/var/lib/dataflux-work`，rcd 配置为 `/var/lib/dataflux-rcd/rclone.conf`。

同区域本地到本地（`direct_local`）传输需要保留源文件的属主和权限。独立 Agent 根据实际 rcd 进程的权限上报 `local_ownership_v1`；当前 rcd 以 root 运行，具备本地属主和权限保留能力。rcd 默认以 `0022` 创建普通传输目标，共享工作目录由安装器单独设置为 `2770`。

独立模式下，单独重启 Agent 会重连原 rcd。保留原 Agent SQLite 和工作目录后，Agent 可接管在运行的 Copy、Move、Size，或补报 rcd 留存的终态。已结束的作业失败、已知作业从 rcd 中消失或其 rcd 换代时，分片走普通失败处理，按配置自动退避重试，用户也可以在前端重试失败分片。Move 重试会继续处理源端剩余文件。单独设置 `supervise=false` 会继续使用原有外部 rcd 模式。独立安装的 RC 作业结果默认保留 1 小时，安装时可通过 `RCLONE_RC_JOB_EXPIRE_DURATION` 调整。该值是 rcd 完成作业后的保留期。

在 `GET /api/tasks/{id}/shards?status=unknown&page=1&size=50` 中分页查看状态为 `unknown` 的分片。`rcd_assignment_held: true` 表示原分配还占用 Worker 配额，等待同一作业恢复或人工核验。分片详情也返回该字段。只有 `rcd_resolution_eligible: true` 的分片可以提交人工处置。Agent 完成作业发现却找不到原 group 时，会记录带 Worker 和 attempt ID 的日志。连续查询未命中仍可能遇到尚未登记的在途提交，所以 Server 保留保护。

上线验收时，用管理员账号打开任务详情、展开待核验分片，检查 Worker 配额占用状态及「核验并处置」入口。使用验收分片提交现场证据，确认原分配释放；普通用户和分享页面只展示状态。

处置前先核实原分片及其清单暂存等辅助作业已停止写入，且在途命令无法再次启动。用管理员账号在分片详情提交 `execution_fence` 和现场证据。核实实际 Copy 或 Move 已完成时，可以选择 `succeeded` 并填入核实后的文件和字节数。

处置接口仅在任务已取消、正在取消或删除，或已回滚清单时接受 `canceled`。提交处置前应先完成原 rcd 作业的停止。若已核实原 SQLite 永久丢失且无法再补报，可在请求中设置 `state_store_lost: true`，并将账本丢失及执行隔离证据一并填入 `execution_fence`。

处置丢失的结果后，Server 关闭原启动和停止命令并释放 Worker 配额。Server 用原 attempt 上的处置记录核对迟到结果，回执只用于清理 Agent 的待上报队列。原 attempt 已清理时，Server 仍可根据 Worker 和 SQLite 身份确认该结果。实际执行结果随 attempt 历史一起保留。历史清理后的确认只清除 Agent 的待上报结果。

清单取消会沿用原 Worker 和 SQLite 上正在执行的取消命令。已成功的回执覆盖该账本上最后一次生产者命令时，重试取消也可沿用回执。若清单暂存的 CopyFile 启动结果不明，Agent 会在原 rcd 中按 group 复查。提交请求结束后，两次相隔至少一分钟的完整查询均未找到作业时，该步骤按失败收尾，分片可重试，等待中的清单取消也能继续。复查期间发现仍在执行的作业时，Agent 会停止该组并确认结果。

Server 监控的 **rclone 恢复** 面板展示最早待核验分配的年龄。超过 15 分钟并持续 5 分钟时触发告警。

在开发环境以一次性 PostgreSQL 为目标，设置 `DATAFLUX_TEST_PG_DSN`，准备发布版本的 rclone 后运行 `make test-independent-rcd`。该目标构建 Agent 并使用真实 rcd 和调度事务验证重启。systemd MainPID 查询由测试替代，双 unit 在目标机器上单独验收。

## 2. 裸金属部署

### 2.1 前置条件

- Linux AMD64 主机，使用 systemd。
- 能访问 `https://downloads.example.com` 和 DataFlux Server。
- 已安装 `curl`、`tar`、`sha256sum` 和 `systemctl`。
- 主机系统时间准确，并安装了可验证 Server HTTPS 证书的系统 CA。

### 2.2 一键安装

默认 Server 地址为 `https://dataflux.example.com`。区域（region）没有默认值，必须在安装命令中显式指定，否则安装器会直接报错退出：

```bash
curl -fsSL https://downloads.example.com/dataflux-agent/agent/install-agent.sh | sudo env DATAFLUX_REGION=idc bash
```

区域必须是 Server 已知的区域标识（内置：`idc` / `volcengine` / `aliyun` / `tencent`，或控制台创建的自定义区域）。它决定这台 Worker 能服务哪些区域的存储，上报未知区域时 Worker 可连接 Server 但会被强制禁止调度。

需要指定身份或 Server 地址时，同样通过环境变量传入：

```bash
curl -fsSL https://downloads.example.com/dataflux-agent/agent/install-agent.sh | sudo env \
  DATAFLUX_SERVER_GRPC_ADDR=https://dataflux.example.com \
  DATAFLUX_REGION=idc \
  DATAFLUX_WORKER_ID=worker-shenzhen-01 \
  DATAFLUX_NODE_UID=server-asset-0001 \
  bash
```

`worker_id` 用于控制台展示和任务调度，应该便于管理员识别；`node_uid` 应在重装 Agent 后保持不变，不能在多台主机间复用。

### 2.3 离线部署

如果目标主机无法访问 Webfile，可以在有网络的机器上先获取发布包，再拷贝到
目标主机离线安装。离线部署只是免去从 Webfile 下载安装包，安装器检查能力和 Agent 建连时都需要
能访问 DataFlux Server（默认 `https://dataflux.example.com`）。

**准备离线包**

方式一：用仓库中的离线下载脚本自动完成。先获取该脚本（也可从 Git 仓库
`deploy/baremetal/download-agent-offline.sh` 直接取用），然后在有网络且能访问
Webfile 的机器上执行：

```bash
curl -fsSLO https://downloads.example.com/dataflux-agent/agent/download-agent-offline.sh
chmod +x download-agent-offline.sh
# 自动下载最新版本（也可用 DATAFLUX_AGENT_VERSION=<版本号> 固定版本）
./download-agent-offline.sh
# 产物写入 dataflux-agent-offline/：
#   install-agent.sh
#   uninstall-agent.sh
#   dataflux-agent-linux-amd64.tar.gz
#   dataflux-agent-linux-amd64.tar.gz.sha256
```

脚本内部会读取 Webfile 的 `latest/VERSION` 自动解析最新版本；如需固定版本，
设置 `DATAFLUX_AGENT_VERSION`。也可以手动下载同样的四个文件：

```bash
mkdir -p dataflux-agent-offline
cd dataflux-agent-offline
curl -fsSLO https://downloads.example.com/dataflux-agent/agent/install-agent.sh
curl -fsSLO https://downloads.example.com/dataflux-agent/agent/uninstall-agent.sh
curl -fsSLO "https://downloads.example.com/dataflux-agent/agent/releases/$(curl -fsS https://downloads.example.com/dataflux-agent/agent/latest/VERSION)/dataflux-agent-linux-amd64.tar.gz"
curl -fsSLO "https://downloads.example.com/dataflux-agent/agent/releases/$(curl -fsS https://downloads.example.com/dataflux-agent/agent/latest/VERSION)/dataflux-agent-linux-amd64.tar.gz.sha256"
```

方式二：在仓库内构建发布包。产物同样包含归档与校验和文件，再把
`install-agent.sh` 一并拷贝到目标主机：

```bash
make agent-release VERSION=<版本号>
# 产物位于 dist/agent/<版本号>/：
#   dataflux-agent-linux-amd64.tar.gz
#   dataflux-agent-linux-amd64.tar.gz.sha256
cp deploy/baremetal/install-agent.sh dist/agent/<版本号>/
```

**执行离线安装**

在目标主机上运行拷贝过来的 `install-agent.sh`，通过 `DATAFLUX_AGENT_ARCHIVE`
指向本地归档。默认独立模式需要配套校验和文件，安装器会自动查找归档同目录下的
`<archive>.sha256`：

```bash
sudo env \
  DATAFLUX_AGENT_ARCHIVE=/path/to/dataflux-agent-linux-amd64.tar.gz \
  DATAFLUX_SERVER_GRPC_ADDR=https://dataflux.example.com \
  DATAFLUX_REGION=idc \
  DATAFLUX_WORKER_ID=worker-shenzhen-01 \
  bash ./install-agent.sh
```

可额外设置 `DATAFLUX_AGENT_CHECKSUM=/path/to/dataflux-agent-linux-amd64.tar.gz.sha256`
显式指定校验和文件；`DATAFLUX_AGENT_VERSION` 可选，缺省时仅作为展示用途写为
`offline`，不影响安装。归档会被校验 SHA-256，校验失败时安装直接中止，不会写入文件。

独立安装需要 systemd、`bash`、`curl`、`tar`、`sha256sum`、`install`、`openssl`、`flock`、`runuser` 和系统用户管理工具。
离线安装时不再访问 Webfile，但 `curl` 仍用于后续诊断，建议保留。

离线包同样包含 `uninstall-agent.sh`。卸载命令如下：

```bash
sudo bash ./uninstall-agent.sh
# 在排空后连同本地状态、配置和日志一起清除
sudo env DATAFLUX_AGENT_PURGE=1 bash ./uninstall-agent.sh
```

### 2.4 卸载

双服务节点先禁用 Worker 调度，等待活动分片、待核验分配和清单操作排空。普通卸载可停止并移除服务、二进制和服务配置，保留 SQLite、rclone remote 配置、日志和工作目录；脚本会在停止 Agent 前后检查本地账本。

```bash
curl -fsSL https://downloads.example.com/dataflux-agent/agent/uninstall-agent.sh | sudo bash
```

如需连同本地数据一起清理，使用 `DATAFLUX_AGENT_PURGE=1`。独立双服务会先按排空流程停服并校验保留的账本，随后删除状态目录（含 SQLite 和默认 attempt 日志）、工作目录、rclone 配置/日志文件（父目录为空时删除）、`independent-install` 记录。状态目录或子目录包含挂载点时脚本会拒绝清理；工作目录位于 NFS/CIFS/FUSE 等共享文件系统时也会拒绝清理，请使用普通卸载后手动确认处理。

```bash
curl -fsSL https://downloads.example.com/dataflux-agent/agent/uninstall-agent.sh | sudo env DATAFLUX_AGENT_PURGE=1 bash
```

### 2.5 检查运行状态

```bash
systemctl status dataflux-agent dataflux-rcd
curl -i http://127.0.0.1:9081/healthz
curl -i http://127.0.0.1:9081/readyz
journalctl -u dataflux-agent -f
```

- `/healthz` 返回 200：Agent 进程及本地组件正常。
- `/readyz` 返回 200：Agent 已经与当前 Server 主节点完成握手，可以接收命令。
- `/readyz` 返回 503：Agent 尚未连接 Server。常见原因是网络、证书、gRPC 路由或 Server 切主。

同域名 gRPC 入口由 `deploy/k8s/optional/05-agent-grpc-ingress.yaml` 描述。入口的实际发布属于独立部署变更；入口未配置时，Agent 会持续退避重连，健康检查仍可用但不会就绪。

### 2.6 配置项

以下示例列出 Agent 常用配置。独立安装时安装器生成 RC 凭据，Agent 配置文件属主和权限为 `root:dataflux-work 0640`。

```toml
[agent]
server_addr = "https://dataflux.example.com" # Server 的 gRPC 地址
worker_id = "worker-hostname"                       # 控制台展示与调度使用的 Worker ID
node_uid = "machine-id"                             # 重装后保持不变的节点标识
region = "idc"                             # 必填：部署区域，必须与 Server 已知区域一致
advertised_ip = ""                                   # 可选：向 Server 上报的本机/Pod IP，默认空则回退到连接对端 IP
state_dir = "/var/lib/dataflux-agent"               # Agent 私有 SQLite 与日志目录
worker_dir = "/var/lib/dataflux-work"         # 任务清单、分片和差异结果；跨 Worker 时使用同一绝对路径的共享 NFS
attempt_log_dir = "/var/lib/dataflux-agent/logs/attempts" # 分片 Attempt 的本地结构化执行日志
attempt_log_max_bytes = 1048576                      # 单 Attempt 最多 1 MiB
attempt_log_retention_days = 7                        # 终态日志保留天数
attempt_logs_max_bytes = 536870912                    # 当前 Worker 日志总上限 512 MiB
admin_addr = "127.0.0.1:9081"                       # 仅供本机健康检查的 HTTP 地址
max_envelope_bytes = 4194304                        # Server→Agent 消息的接收上限，必须 >= Server 的 server.max_envelope_bytes
version = "dev"                                      # 默认由已安装二进制填充发布版本；仅调试时覆盖

[rclone]
binary = "/usr/local/lib/dataflux-agent/rclone"     # rclone 二进制路径
rc_addr = "127.0.0.1:5572"                          # 本机 rclone RCD 地址
rc_user = "dataflux"                                # 本机 RCD 用户名
rc_password = "<安装器生成>"                          # 两个服务共用的 RC 密码
config_file = "/var/lib/dataflux-rcd/rclone.conf" # Server 下发的 remote 配置文件
log_file = "/var/log/dataflux-rcd/rclone.log"
independent = true
supervise = false
```

编辑 `/etc/dataflux/agent.toml` 后重启：

```bash
sudo editor /etc/dataflux/agent.toml
sudo systemctl restart dataflux-agent
```

配置优先级从高到低为：命令行参数、环境变量、TOML 配置文件、内置默认值。`region` 无默认值，缺失或格式非法时 Agent 拒绝启动。systemd 默认以 `dataflux-agent --config /etc/dataflux/agent.toml` 启动。

`advertised_ip` 对应命令行参数 `--advertised-ip`、环境变量 `DATAFLUX_AGENT_ADVERTISED_IP`、TOML 配置 `agent.advertised_ip`。设置后 Agent 会在 `WorkerHello` 中把这个 IP 上报给 Server，用于 Worker 列表的 IP 展示；未设置时 Server 回退为观察到的连接对端地址，经过 NAT/代理/Service 转发时可能不是 Agent 自身的 Pod IP。

裸金属安装器接受以下部署参数。Agent 的运行时环境变量需写入服务环境或改用相应 TOML 配置。

- `DATAFLUX_SERVER_GRPC_ADDR`
- `DATAFLUX_WORKER_ID` / `DATAFLUX_NODE_UID` / `DATAFLUX_REGION`
- `DATAFLUX_AGENT_ADVERTISED_IP`
- `DATAFLUX_AGENT_ADMIN_ADDR`
- 运行时 `DATAFLUX_AGENT_MAX_ENVELOPE_BYTES`（`max_envelope_bytes`）；Server 调大 `server.max_envelope_bytes` 时，所有 Agent 必须同步调大到不小于该值
- `DATAFLUX_AGENT_STATE_DIR`（`state_dir`）
- `DATAFLUX_AGENT_WORKER_DIR`（`worker_dir`）；多 Worker 任务要求所有 Agent 使用同一共享目录和绝对路径
- 运行时 `DATAFLUX_AGENT_ATTEMPT_LOG_DIR`、`DATAFLUX_AGENT_ATTEMPT_LOG_MAX_BYTES`、`DATAFLUX_AGENT_ATTEMPT_LOG_RETENTION_DAYS`、`DATAFLUX_AGENT_ATTEMPT_LOGS_MAX_BYTES`
- `DATAFLUX_AGENT_STAGED_MANIFEST_GC`：默认关闭；设为 `true` 后，每小时清理 `worker_dir` 下超过 attempt 日志保留期（默认 7 天）的 `sync-tasks/*/staged-manifests` 副本
- `RCLONE_BINARY` / `RCLONE_RC_ADDR` / `RCLONE_CONFIG_FILE` / `RCLONE_LOG_FILE`
- 安装器使用固定的 `RCLONE_BINARY` 路径并生成 RC 凭据。

### 2.7 升级与指定版本

升级前请确认两侧的消息上限一致：Server 的 `server.max_envelope_bytes`（环境变量 `DATAFLUX_SERVER_MAX_ENVELOPE_BYTES`）不能大于 Agent 的 `max_envelope_bytes`。Server 在 `ServerHello` 里宣告自己的值；Agent 启动时若发现自己的接收上限更小，会打印一条告警，之后超过该值的命令会被 Agent 本地拒绝并断开会话。

升级到本版本后，升级前已经写入数据库的超大 inline 分片不会被自动重新切分。这类分片的 `StartCopy` 命令会因为超过传输上限而无法下发：Server 会把命令、attempt 和 shard 一并标记为失败并释放 Worker 并发槽位，调度器按正常重试策略重跑；每次重试都会重建同一条超大命令，因此最终会达到重试上限并让任务失败，而不是一直卡在 `assigned`。如果 attempt 处于 `starting`/`running`/`stopping`/`unknown`（说明 Agent 已收到命令、可能正在执行或核对），Server 只关闭命令，不打断 attempt，也不释放它的槽位；如果任务正在取消、attempt 处于 `cancel_requested` 但从未开始，则 attempt 和 shard 会标记为 `canceled`，任务仍按取消收尾。

- 非 manifest 的内联清单任务（创建时直接传 `filter_paths`）可以调用 `POST /api/tasks/{id}/scan` 重新扫描；新逻辑会按编码字节预算重新切分分片。
- manifest 模式的任务调用 scan 只会把现有分片重置为 pending，不会重新切分；需要重建任务才能按新预算分片。

独立 rcd 裸机 Agent 启动后读取发布源的 `latest/VERSION`，随后默认每 10 分钟检查一次。可用 `[agent].artifact_base_url` 和 `[agent].upgrade_check_interval`（如 `"5m"`）配置发布源和检查间隔，环境变量 `DATAFLUX_AGENT_ARTIFACT_BASE_URL` 和 `DATAFLUX_AGENT_UPGRADE_CHECK_INTERVAL` 优先。Agent 管理端的 `/metrics` 提供探测失败累计次数 `dataflux_agent_release_check_failures_total`。最近一次成功探测超过两个检查周期后，在线 Agent 清空上报值。

在线 Worker 的当前 Agent 版本与 `latest/VERSION` 均已获取且字符串不同时，列表会在 Worker ID 左上角显示红点。鼠标悬停在 Worker ID 上或用 Tab 键聚焦该链接，即可查看目标版本，以及该节点支持远程升级还是需要执行安装命令。点击顶部「可升级」可筛选这些 Worker；管理员可在支持远程升级的 Worker 操作列点击「Agent升级」。提交哈希、补丁标签和预发布标签都按此规则比较。发布源回退到旧版本也会提示。Kubernetes 容器 Worker 不探测发布源，详情显示「未获取」。

管理员可在 Worker 详情点击「升级 Agent」，确认界面显示的目标版本。支持此操作的节点使用独立 rcd、HTTPS 控制连接和 HTTPS 发布源，Agent 以 root 运行，且已通过一键安装器安装本版升级工具。管理员自设的高优先级 systemd 覆盖配置仍然生效。

如需更新发布包内的 rclone，在单台 Worker 详情先点击「禁止调度」，暂停新的清单操作，再点击「升级 Agent 和 rclone」。核对发布版本后确认升级。即使 Agent 已升级到该发布版，也可以补升 rclone。服务重启会中断正在执行的分片，Agent 重连后这些分片会标为失败。控制台收到本次联合升级的终态回执后可恢复调度，并手动重试失败的分片。尚未投递且已过期的升级请求不会阻止恢复调度。旧 Agent 需要先完成一次仅 Agent 升级才能使用此入口。

管理员也可以在 Worker 列表勾选节点，点击「批量升级 Agent」。确认框逐台列出目标版本。每批最多 100 台，默认逐台升级，可将单批最大并发设为 1 至 10。批次提交后可保存当前页面链接，关闭浏览器或主 Server 切换后仍会继续。批次只更换 Agent，独立 rcd 上的传输会继续。

排队节点获得名额后才开始计算 30 分钟投递时限。期间离线、更换账本或发布版本变化的节点会被跳过。已投递的请求超过时限后，如果 Worker 换了节点或 SQLite 账本，Server 会自动放行本批下一台。原安装仅断连时仍保留名额。管理员核实节点后可在批次结果点击「释放名额」。释放后旧升级可能仍在执行，迟到的回执会更新原记录。可从任一排队节点的详情打开批次，点击「撤回排队节点」释放尚未获得名额的节点。已获得名额的请求会继续执行。失败、回滚或跳过的节点可以从批次结果进入详情，核对最新版本并单独重试。

Server 按 Worker、节点和 SQLite 账本绑定请求。目标版本需要支持远程升级回执。更换 Agent 二进制前，安装器会校验发布包 SHA-256、目标版本和本机 SQLite 兼容性。Agent 就绪后，安装器在同一把安装锁内从已校验的发布包更新升级工具，供下次升级使用。详情展示最近一次升级结果，包括已回滚和中断。投递后超过 30 分钟仍无结果时显示「结果待确认」，原节点返回回执后会自动更新。独立裸机没有上报升级能力时，可在 Agent 启动日志中查看 `remote Agent upgrade disabled` 的原因。管理员可在节点用 `journalctl -u dataflux-agent-upgrade-<请求 UUID>` 查看该次操作，也可用 `sudo /usr/local/sbin/dataflux-agent-upgrade status <请求 UUID>` 查询本机回执。升级目标由发布源决定，发布源可以指向旧版。

已安装的裸金属双服务 Worker 可用同一安装脚本升级 Agent。安装器读取现有 TOML，检查 Server 能力和 SQLite schema，替换 Agent 二进制并仅重启 `dataflux-agent.service`。rcd 继续运行，活动传输无需排空。启动失败时安装器恢复上一个通过就绪检查的版本。升级中断后可用相同命令重跑，回滚文件保留到服务恢复就绪。

```bash
curl -fsSL https://downloads.example.com/dataflux-agent/agent/install-agent.sh | sudo bash
```

可用 `DATAFLUX_AGENT_VERSION` 或带校验文件的 `DATAFLUX_AGENT_ARCHIVE` 选择发布包。要同时升级包内的 rclone，先禁用该 Worker 的调度，升级期间暂停给它发起新的清单操作。执行下列命令会停止两个服务并替换二进制。Agent 重连后会将受影响的分片标为失败。两项服务恢复就绪后可恢复调度，并手动重试失败的分片。

```bash
curl -fsSL https://downloads.example.com/dataflux-agent/agent/install-agent.sh | sudo env DATAFLUX_AGENT_UPGRADE_RCLONE=1 bash
```

双服务卸载会保存原配置和账本。用同一安装命令可恢复原 Worker。

### 2.8 常见排障

先收集以下信息：

```bash
systemctl --no-pager --full status dataflux-agent
journalctl --no-pager -u dataflux-agent -n 200
curl -i http://127.0.0.1:9081/healthz
curl -i http://127.0.0.1:9081/readyz
tail -n 200 /var/lib/dataflux-agent/logs/rclone/rclone.log
```

如果 Agent 健康但不就绪，重点检查 Server 域名解析、HTTPS 证书链和同域名 gRPC 路由。不要通过删除 `agent.db` 处理连接问题；该文件包含命令幂等和事件补发状态。

控制台 Worker 列表显示“区域缺失（Agent 未配置 region）”或“区域未识别（Server 无此区域）”：前者是 Agent 版本过旧或 `agent.region` 被清空，升级 Agent 或补写配置后重启；后者是配置的区域在 Server 中不存在，请与控制台区域列表核对后修正 `agent.toml` 中的 `region`，或先在控制台创建对应区域。修改 Agent 配置后需重启 Agent。若只在控制台补建了同名区域，Server 会在下一次健康心跳时重新校验，无需重启 Agent。实际健康状态以 Agent 上报为准，手动禁用的调度仍保持禁用。

## 3. 日常开发

### 3.1 开发环境

推荐安装：

- Go `1.25.x`
- Docker 与 Docker Compose
- rclone `v1.74.4`，用于真实 rclone PoC
- `curl`、`unzip`、`sha256sum`，用于裸金属包构建
- `webfile` CLI，只有发布产物时需要

如果系统 `PATH` 中不是 rclone `v1.74.4`，打包脚本会自动下载并校验官方 Linux AMD64 包；也可以通过 `RCLONE_BINARY=/path/to/rclone` 显式指定。

### 3.2 启动本地依赖和服务

启动 PostgreSQL、Redis 和 Server（默认不启动 Agent）：

```bash
./deploy/deploy.sh --mode=local
```

需要脚本额外启动一个默认 Agent 时使用 `--agent`。

本地模式始终关闭 IAM。需要分别调试 Server 和 Agent，或者在一个 Server 下添加
多个本地 Worker 时，参见
[`docs/local-development.md`](local-development.md)。

Agent 的命令行参数可以覆盖环境变量和 TOML，适合临时调试。不要把本地密码、Token 或包含凭据的配置提交到仓库。

### 3.3 构建与测试

常用命令：

```bash
make agent          # 构建当前平台的 dataflux-agent
make agent-release  # 构建 Linux AMD64 裸金属发布包
make test           # 运行全部 Go 测试
make lint           # 运行 go vet
make proto-check    # 检查 protobuf 及生成代码
```

真实 rclone PoC 要求 `PATH` 中的版本严格为 `v1.74.4`：

```bash
make poc-rclone
```

安装器可以在临时根目录中测试，不会修改宿主机：

```bash
./deploy/baremetal/test-install.sh
```

完整提交门禁：

```bash
make proto-check
go test ./...
go vet ./...
bash -n deploy/baremetal/*.sh
./deploy/baremetal/test-install.sh
```

### 3.4 发布到 Webfile

首次使用先安装并登录 Webfile CLI，确认自己对 `dataflux-agent` namespace 有写权限。发布目标固定为：

```text
dataflux-agent:/agent/releases/<version>/
dataflux-agent:/agent/latest/VERSION
dataflux-agent:/agent/install-agent.sh
dataflux-agent:/agent/uninstall-agent.sh
```

提交代码并保持工作区干净后执行：

```bash
make agent-publish
```

版本默认取 HEAD 的 Git tag；没有 tag 时取 12 位 commit ID。发布脚本会完成以下检查后再更新 `latest/VERSION`：

1. 下载并校验官方 rclone `v1.74.4`。
2. 构建 Agent 和发布归档，生成归档 SHA256。
3. 解包验证 Agent、rclone 版本和归档完整性。
4. 上传版本化归档、校验文件、安装与卸载脚本、启动脚本、systemd unit 和 TOML 示例。
5. 最后更新 `latest/VERSION`，避免安装器读取到未完整上传的版本。

Webfile 操作遇到临时网络错误时默认重试 3 次，可通过 `WEBFILE_RETRIES` 调整为 1 到 10 次。

需要发布显式版本或其他 namespace 时：

```bash
make agent-publish VERSION=v0.8.0
make agent-publish WEBFILE_NAMESPACE=my-test-namespace
```

脚本默认拒绝脏工作区。仅在临时验证中确有需要时可以设置 `ALLOW_DIRTY=1`；正式发布不应使用该选项。
