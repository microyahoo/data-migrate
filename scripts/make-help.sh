#!/usr/bin/env bash
set -eu

topic=$1
case "$topic" in
  build|build-server|frontend|agent|migrate|dmctl-build|agent-release|agent-publish|local|local-down|k8s|image|test) ;;
  *) printf '没有 %s 的参数帮助，请运行 make help 查看支持的命令。\n' "$topic" >&2; exit 2 ;;
esac
printf '用法  make %s [参数名=值 ...]\n\n' "$topic"

case "$topic" in
  build) echo '编译前端并嵌入 Server，同时生成 dataflux-agent、dataflux-db 和 dist/dmctl/local/dmctl。' ;;
  build-server) echo '仅编译 Server，复用 cmd/server/static 中的前端资源。' ;;
  frontend) echo '运行 npm ci 和 npm run build:embed，输出到 cmd/server/static。无专用参数。' ;;
  agent) echo '编译当前平台的 dataflux-agent。Linux 离线包请用 make agent-release。' ;;
  migrate) echo '编译数据库工具 dataflux-db，不执行数据库迁移。' ;;
  dmctl-build) echo '编译当前平台的 dist/dmctl/local/dmctl。' ;;
  agent-release) echo '生成 Linux AMD64 裸金属 Agent 离线包和 SHA-256 校验文件。' ;;
  agent-publish) echo '生成裸金属 Agent 离线包并发布到 Webfile。' ;;
  image) echo '构建 Server、迁移工具和 Agent 镜像。' ;;
  test) echo '运行 Go 测试。' ;;
  local-down) echo '停止本地服务并保留数据。无专用参数。' ;;
  local)
    cat <<'TXT'
本地模式关闭 IAM，HTTP 和 gRPC 默认监听所有网卡。请限制可信网络访问。

  PORT=8080                HTTP 端口，设置为 443 不会自动启用 TLS
  BIND_IP=0.0.0.0        HTTP 监听地址
  GRPC_BIND_IP=0.0.0.0   Agent gRPC 监听地址，远程 Worker 可指定 Server 内网 IP
  GRPC_PORT=9090           Agent gRPC 端口
  AGENT=0                  设为 1 或 true 启动 Worker
  DATAFLUX_AGENT_REGION=idc  Worker 所属区域
  AGENT_ADMIN_PORT=9081    Agent 管理端口
  RCLONE_PORT=5572         rclone 控制端口
  RCLONE_BINARY            指定 rclone 可执行文件，可省略
  MONITORING=1             启动本地监控，0 关闭，external 使用自定义监控配置
  VM_PORT=8428             VictoriaMetrics 本机查询端口
  METRICS_PORT=9091        Server 指标端口（容器需要访问）
  VM_IMAGE                 覆盖 VictoriaMetrics 镜像
  S3=0                     设为 1 或 true 启动 MinIO
  MINIO_API_PORT=9000      MinIO API 端口
  MINIO_CONSOLE_PORT=9001  MinIO 控制台端口
  MANIFEST_S3_BUCKET=dataflux-manifests  清单存储桶
  SKIP_FRONTEND=false      设为 true 复用已有前端资源
  FRONTEND_DOCKER=false    设为 true 使用 Docker 构建前端
  DATAFLUX_LOCAL_CONFIG    自定义 Server TOML 路径，默认自动生成

示例
  make local PORT=443
  make local BIND_IP=127.0.0.1 GRPC_BIND_IP=127.0.0.1
  make local AGENT=1 S3=1
  make local-down
TXT
    exit 0 ;;
  k8s)
    cat <<'TXT'
部署到当前 kubectl 上下文。首次运行时若缺少 deploy/.env，会生成模板并退出。

命令行参数
  BUILD=1                  构建并推送镜像后部署，省略时沿用 deploy/.env 的 BUILD
  KUBECONFIG               指定 kubectl 配置文件，默认沿用当前配置

在 deploy/.env 中配置
  NAMESPACE=dataflux       Kubernetes 命名空间
  IMAGE_PREFIX             镜像仓库前缀
  IMAGE_TAG=latest         镜像标签
  RCLONE_NODES             Worker 节点，默认手动标记
  MIGRATION_WAIT_TIMEOUT_SECONDS=3600  数据库迁移等待秒数
  数据库、Redis、IAM 和对象存储配置见 deploy/.env.example

示例
  make k8s
  make k8s BUILD=1
TXT
    exit 0 ;;
esac

case "$topic" in
  build|build-server|agent|migrate|dmctl-build|test) echo '  GO=go                    Go 命令或可执行文件路径' ;;
esac
case "$topic" in
  build|build-server) echo '  BINARY=dataflux-server   Server 输出路径' ;;
esac
case "$topic" in
  build|agent|dmctl-build|agent-release|agent-publish|image)
    echo '  VERSION                  默认取当前 Git 标签或 12 位提交 ID，有未提交改动时追加 -dirty' ;;
esac
case "$topic" in
  agent-release|agent-publish)
    echo '  RCLONE_VERSION=1.74.4    打包的 rclone 版本'
    echo '  RCLONE_BINARY            本地 rclone 文件，默认自动获取'
    echo '  OUTPUT_DIR               输出目录，默认 dist/agent/<VERSION>'
    echo '  CACHE_DIR                下载缓存，默认 dist/cache'
    echo '  TOOLS_HTTP_SERVER        可选的工具下载地址'
    if [[ "$topic" == agent-publish ]]; then
      echo '  WEBFILE_NAMESPACE=dataflux-agent  发布命名空间'
      echo '  WEBFILE_BIN=webfile       发布工具'
      echo '  WEBFILE_RETRIES=3         重试次数'
      echo '  ALLOW_DIRTY=0             设为 1 允许发布未提交的改动'
    fi
    example='VERSION=v0.1.0' ;;
  build) example='VERSION=v0.1.0 BINARY=./dataflux-server' ;;
  build-server) example='BINARY=./dataflux-server' ;;
  agent|dmctl-build) example='VERSION=v0.1.0' ;;
  image)
    echo '  DOCKER=docker            Docker 命令'
    echo '  PLATFORM=linux/amd64     镜像目标平台'
    echo '  IMAGE_PREFIX=ghcr.io/microyahoo/dataflux  镜像仓库前缀'
    echo '  SERVER_IMAGE_NAME=server  MIGRATE_IMAGE_NAME=migrate  AGENT_IMAGE_NAME=agent'
    example='VERSION=v0.1.0 PLATFORM=linux/amd64' ;;
  test) echo '  GO_PACKAGES=./...        测试包范围'; example='GO_PACKAGES=./internal/agentconfig' ;;
  *) example='' ;;
esac
printf '\n示例  make %s%s\n' "$topic" "${example:+ $example}"
