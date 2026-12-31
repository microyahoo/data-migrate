#!/usr/bin/env bash
# =============================================================================
#  DataFlux 一键本地启动脚本
#
#  功能：
#    1. 用 Docker Compose 启动 PostgreSQL + Redis + VictoriaMetrics（MONITORING=0 可关闭监控）
#    2. 编译并启动 DataFlux 控制平面
#    3. 可选启动 Worker Agent，由 Agent 监督 rclone rcd 并主动连接 Server
#    4. 可选启动 MinIO（--s3），本地即可使用清单文件下载
#
#  用法：
#    ./deploy/local/up.sh                          # 只启动 Server，默认端口 8080
#    ./deploy/local/up.sh --agent                  # 同时启动一个本地 Worker Agent
#    ./deploy/local/up.sh --s3                     # 同时启动 MinIO（清单文件可下载）
#    ./deploy/local/up.sh --port=18080             # 自定义 HTTP 端口
#    ./deploy/local/up.sh --grpc-port=19090        # 自定义 Agent gRPC 端口
#    ./deploy/local/up.sh --addr=192.168.1.100     # 绑定指定 IP
#    ./deploy/local/up.sh --rclone-port=5572       # 自定义 rclone 端口
#    ./deploy/local/up.sh --agent-admin-port=9081  # 自定义 Agent 管理端口
#    ./deploy/local/up.sh --skip-frontend          # 跳过前端构建（Node/GLIBC 不兼容时使用）
#    ./deploy/local/up.sh --frontend-docker         # 强制使用 Docker 构建前端（跳过本地 npm）
#    ./deploy/local/up.sh --config=./my.toml        # 用自定义 TOML 替代生成的 local.toml
#                                                   #   默认生成 /tmp/dataflux-local/local.toml，
#                                                   #   内含 [remote_defaults.s3|sftp]
#
#  MinIO 默认监听 9000（API）/ 9001（Console），可用 MINIO_API_PORT /
#  MINIO_CONSOLE_PORT 覆盖；镜像默认使用 Docker Hub 官方镜像，可用
#  MINIO_IMAGE / MINIO_MC_IMAGE 覆盖。公共下载前缀默认使用主机主 IP，
#  可用 MANIFEST_S3_PUBLIC_BASE_URL 覆盖。
#  已有外部 S3 时不要加 --s3，直接导出 DATAFLUX_MANIFEST_S3_* 后再启动。
#
#  停止服务：./deploy/local/down.sh
#  清空数据：./deploy/local/reset.sh
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
LOCAL_STATE_DIR="${DATAFLUX_LOCAL_STATE_DIR:-/tmp/dataflux-local}"
PID_FILE="${LOCAL_STATE_DIR}/dataflux-server.pid"
LOG_FILE="${LOCAL_STATE_DIR}/dataflux-server.log"
AGENT_PID_FILE="${LOCAL_STATE_DIR}/dataflux-agent.pid"
AGENT_LOG_FILE="${LOCAL_STATE_DIR}/dataflux-agent.log"
WORKER_DIR="${DATAFLUX_AGENT_WORKER_DIR:-${LOCAL_STATE_DIR}/work}"
RCLONE_CONFIG_FILE="${LOCAL_STATE_DIR}/rclone.conf"
RCLONE_LOG_FILE="${LOCAL_STATE_DIR}/rclone.log"
# 本地 Server 配置：由本脚本生成，只放不能（或不便）用环境变量表达的段，
# 目前是 [remote_defaults.*]。其余配置仍走 DATAFLUX_* 环境变量。
SERVER_CONFIG_FILE="${LOCAL_STATE_DIR}/local.toml"
EMBED_STATIC_DIR="${PROJECT_ROOT}/cmd/server/static"
EMBED_STATIC_BACKUP_DIR=""
BIN_FILE="/tmp/dataflux-server"
MIGRATE_BIN_FILE="/tmp/dataflux-db"
AGENT_BIN_FILE="/tmp/dataflux-agent"

# ── 参数解析 ──────────────────────────────────────────────────────────────────
PORT="${PORT:-8080}"
GRPC_PORT="${GRPC_PORT:-9090}"
BIND_IP="${BIND_IP:-}"
RCLONE_PORT="${RCLONE_PORT:-5572}"
AGENT_ADMIN_PORT="${AGENT_ADMIN_PORT:-9081}"
RCLONE_USER="${RCLONE_USER:-dataflux}"
RCLONE_PASS="${RCLONE_PASS:-dataflux123}"
AGENT_REGION="${DATAFLUX_AGENT_REGION:-idc}"
RCLONE_BINARY="${RCLONE_BINARY:-}"
START_AGENT=false
START_S3=false
SKIP_FRONTEND="${SKIP_FRONTEND:-false}"
FRONTEND_DOCKER="${FRONTEND_DOCKER:-false}"
MINIO_API_PORT="${MINIO_API_PORT:-9000}"
MINIO_CONSOLE_PORT="${MINIO_CONSOLE_PORT:-9001}"
MANIFEST_S3_BUCKET="${MANIFEST_S3_BUCKET:-dataflux-manifests}"
# 非空时用调用方给的 TOML 替换生成的 local.toml（见 --config=）。
SERVER_CONFIG_OVERRIDE="${DATAFLUX_LOCAL_CONFIG:-}"

for arg in "$@"; do
  case "$arg" in
    --port=*)         PORT="${arg#--port=}" ;;
    --grpc-port=*)    GRPC_PORT="${arg#--grpc-port=}" ;;
    --addr=*)         BIND_IP="${arg#--addr=}" ;;
    --rclone-port=*)  RCLONE_PORT="${arg#--rclone-port=}" ;;
    --agent-admin-port=*) AGENT_ADMIN_PORT="${arg#--agent-admin-port=}" ;;
    --rclone-user=*)  RCLONE_USER="${arg#--rclone-user=}" ;;
    --rclone-pass=*)  RCLONE_PASS="${arg#--rclone-pass=}" ;;
    --agent)          START_AGENT=true ;;
    --no-agent) START_AGENT=false ;;
    --s3)             START_S3=true ;;
    --no-s3)          START_S3=false ;;
    --skip-frontend)  SKIP_FRONTEND=true ;;
    --frontend-docker) FRONTEND_DOCKER=true ;;
    --config=*)       SERVER_CONFIG_OVERRIDE="${arg#--config=}" ;;
    --help|-h)
      sed -n '2,/^# ===/p' "$0" | sed 's/^#  \?//'; exit 0 ;;
    *) echo "未知参数: $arg" >&2; exit 1 ;;
  esac
done

[[ -n "${BIND_IP}" ]] && SERVER_ADDR="${BIND_IP}:${PORT}" || SERVER_ADDR=":${PORT}"
GRPC_LISTEN_ADDR="${GRPC_BIND_IP:-}:${GRPC_PORT}"
GRPC_CONNECT_HOST="${GRPC_BIND_IP:-127.0.0.1}"
case "${GRPC_CONNECT_HOST}" in
  0.0.0.0|'[::]') GRPC_CONNECT_HOST=127.0.0.1 ;;
esac

if [[ -z "${BIND_IP}" || "${BIND_IP}" == "0.0.0.0" ]]; then
  HEALTH_HOST="127.0.0.1"
else
  HEALTH_HOST="${BIND_IP}"
fi

# 浏览器访问 MinIO 的地址：显式 --addr 优先，否则取主机默认路由的源地址。
# 只用于生成公共下载前缀；Server 和 healthz 仍然可以用 127.0.0.1。
PUBLIC_HOST="${BIND_IP}"
if [[ -z "${PUBLIC_HOST}" || "${PUBLIC_HOST}" == "0.0.0.0" ]]; then
  if command -v ip >/dev/null 2>&1; then
    PUBLIC_HOST="$(ip route get 1.1.1.1 2>/dev/null | awk '{for (i=1;i<=NF;i++) if ($i=="src") {print $(i+1); exit}}')"
  fi
  if [[ -z "${PUBLIC_HOST}" ]] && command -v ipconfig >/dev/null 2>&1; then
    PUBLIC_HOST="$(ipconfig getifaddr en0 2>/dev/null || true)"
  fi
  if [[ -z "${PUBLIC_HOST}" ]]; then
    PUBLIC_HOST="$(hostname -I 2>/dev/null | awk '{print $1}' || true)"
  fi
  [[ -n "${PUBLIC_HOST}" ]] || PUBLIC_HOST="127.0.0.1"
fi

PG_DSN="postgres://dataflux:dataflux123@127.0.0.1:5432/dataflux?sslmode=disable&pool_max_conns=10&connect_timeout=5"
REDIS_ADDR="127.0.0.1:6379"

# ── 颜色 ──────────────────────────────────────────────────────────────────────
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'
CYAN='\033[0;36m'; BOLD='\033[1m'; RESET='\033[0m'

ok()      { echo -e "${GREEN}[ ok ]${RESET}  $*"; }
info()    { echo -e "${CYAN}[info]${RESET}  $*"; }
warn()    { echo -e "${YELLOW}[warn]${RESET}  $*"; }
die()     { echo -e "${RED}[fail]${RESET}  $*" >&2; exit 1; }
section() { echo -e "\n${BOLD}━━ $* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${RESET}"; }

# Explicit Server configurations own their monitoring settings unless opted in.
MONITORING_ENV=()
if [[ -z "${MONITORING:-}" && ( -n "${SERVER_CONFIG_OVERRIDE}" || -n "${DATAFLUX_MONITORING_QUERY_URL:-}" ) ]]; then
  MONITORING=external
fi
case "${MONITORING:-1}" in
  1|true)
    MONITORING=1
    export VM_PORT="${VM_PORT:-8428}"
    export METRICS_PORT="${METRICS_PORT:-9091}"
    if [[ -n "${DATAFLUX_SERVER_METRICS_ADDR:-}" && "${DATAFLUX_SERVER_METRICS_ADDR}" != ":${METRICS_PORT}" && "${DATAFLUX_SERVER_METRICS_ADDR}" != "0.0.0.0:${METRICS_PORT}" ]]; then
      die "内置监控需要容器访问宿主机指标端口，请使用 METRICS_PORT 或 MONITORING=external"
    fi
    for port in "${VM_PORT}" "${METRICS_PORT}"; do
      [[ "$port" =~ ^[1-9][0-9]{0,4}$ ]] && ((port <= 65535)) || die "监控端口无效：$port"
    done
    [[ "${VM_PORT}" != "${METRICS_PORT}" ]] || die "VM_PORT 和 METRICS_PORT 不能相同"
    for port in "${VM_PORT}" "${METRICS_PORT}"; do
      [[ "$port" != "${PORT}" && "$port" != "${GRPC_PORT}" ]] || die "监控端口与 HTTP 或 gRPC 端口冲突：$port"
    done
    MONITORING_ENV=(
      DATAFLUX_SERVER_METRICS_ADDR=":${METRICS_PORT}"
      DATAFLUX_PUBLIC_URL="${DATAFLUX_PUBLIC_URL:-http://${PUBLIC_HOST}:${PORT}}"
      DATAFLUX_OBSERVABILITY_WORKER_ENABLED=true
      DATAFLUX_OBSERVABILITY_BUSINESS_ENABLED=true
      DATAFLUX_MONITORING_QUERY_URL="http://127.0.0.1:${VM_PORT}"
      DATAFLUX_MONITORING_QUERY_CLUSTER=local
      DATAFLUX_MONITORING_ENVIRONMENT=local
      DATAFLUX_MONITORING_SCRAPE_INTERVAL_SECONDS=30
      DATAFLUX_MONITORING_PROCESS_MODE=true
      DATAFLUX_MONITORING_SERVER_ENABLED=true
      DATAFLUX_MONITORING_TASK_ENABLED=true
    )
    ;;
  0|false)
    MONITORING=0
    MONITORING_ENV=(DATAFLUX_MONITORING_ENABLED=false DATAFLUX_MONITORING_SERVER_ENABLED=false
      DATAFLUX_MONITORING_TASK_ENABLED=false DATAFLUX_MONITORING_QUERY_URL=)
    ;;
  external) ;;
  *) die "MONITORING 仅支持 1、0 或 external" ;;
esac
if [[ "${MONITORING}" != 1 && -n "${METRICS_PORT:-}" && -z "${DATAFLUX_SERVER_METRICS_ADDR:-}" ]]; then
  MONITORING_ENV+=(DATAFLUX_SERVER_METRICS_ADDR=":${METRICS_PORT}")
fi

# ── 清单下载 / MinIO（可选） ──────────────────────────────────────────────────
# compose 的端口/桶名从环境变量插值，脚本里赋值后必须 export 才能传给 docker。
export MINIO_API_PORT MINIO_CONSOLE_PORT MANIFEST_S3_BUCKET
S3_ENV=()
if [[ "${START_S3}" == "true" ]]; then
  if [[ -n "$(env | grep '^DATAFLUX_MANIFEST_S3_' || true)" ]]; then
    die "--s3 与已导出的 DATAFLUX_MANIFEST_S3_* 不能同时使用；请二选一"
  fi
  S3_PUBLIC_BASE_URL="${MANIFEST_S3_PUBLIC_BASE_URL:-http://${PUBLIC_HOST}:${MINIO_API_PORT}/${MANIFEST_S3_BUCKET}}"
  # MinIO 不支持对象 ACL，ACL 必须显式传空串（省略会回落到服务端默认的
  # public-read，向 MinIO 发送 ACL 头导致上传失败）。
  S3_ENV=(
    DATAFLUX_MANIFEST_S3_ENDPOINT="http://127.0.0.1:${MINIO_API_PORT}"
    DATAFLUX_MANIFEST_S3_REGION=us-east-1
    DATAFLUX_MANIFEST_S3_BUCKET="${MANIFEST_S3_BUCKET}"
    DATAFLUX_MANIFEST_S3_PREFIX=dataflux/manifests
    DATAFLUX_MANIFEST_S3_PUBLIC_BASE_URL="${S3_PUBLIC_BASE_URL}"
    DATAFLUX_MANIFEST_S3_ACL=
    DATAFLUX_MANIFEST_S3_FORCE_PATH_STYLE=true
    DATAFLUX_MANIFEST_S3_ACCESS_KEY=minioadmin
    DATAFLUX_MANIFEST_S3_SECRET_KEY=minioadmin
  )
fi

restore_embedded_static_dir() {
  [[ -n "${EMBED_STATIC_BACKUP_DIR}" ]] || return 0
  rm -rf "${EMBED_STATIC_DIR}"
  mv "${EMBED_STATIC_BACKUP_DIR}/static" "${EMBED_STATIC_DIR}"
  rmdir "${EMBED_STATIC_BACKUP_DIR}" 2>/dev/null || true
  EMBED_STATIC_BACKUP_DIR=""
}

prepare_embedded_static_build() {
  if [[ -n "$(git -C "${PROJECT_ROOT}" status --porcelain --untracked-files=all -- cmd/server/static)" ]]; then
    die "嵌入静态资源存在未提交修改，请先处理后再启动，避免构建覆盖这些文件"
  fi

  EMBED_STATIC_BACKUP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/dataflux-static.XXXXXX")"
  mv "${EMBED_STATIC_DIR}" "${EMBED_STATIC_BACKUP_DIR}/static"
  mkdir -p "${EMBED_STATIC_DIR}"
}

[[ "${LOCAL_STATE_DIR}" == /* && "${LOCAL_STATE_DIR}" != "/" ]] || die "DATAFLUX_LOCAL_STATE_DIR 必须是非根目录的绝对路径"
mkdir -p "${LOCAL_STATE_DIR}"
mkdir -p "${WORKER_DIR}"

# shellcheck source=deploy/local/process.sh
source "${SCRIPT_DIR}/process.sh"
select_compose

# ── 前置检查 ──────────────────────────────────────────────────────────────────
section "前置检查"
command -v docker &>/dev/null || die "未找到 docker，请先安装 Docker Desktop"
command -v go     &>/dev/null || die "未找到 go，请先安装 Go 1.25+"
docker info &>/dev/null       || die "Docker daemon 未运行，请先启动 Docker Desktop"
ok "docker  $(docker --version | awk '{print $3}' | tr -d ',')"
ok "go      $(go version | awk '{print $3}')"
if [[ "${START_AGENT}" == "true" ]]; then
  if [[ -z "${RCLONE_BINARY}" && -x "${PROJECT_ROOT}/.tools/rclone" ]]; then
    RCLONE_BINARY="${PROJECT_ROOT}/.tools/rclone"
  elif [[ -z "${RCLONE_BINARY}" ]]; then
    RCLONE_BINARY="$(command -v rclone 2>/dev/null || true)"
  fi
  if [[ -z "${RCLONE_BINARY}" ]]; then
    die "已指定 --agent，请先安装 rclone v1.74.4 或指定 RCLONE_BINARY"
  else
    RCLONE_VERSION="$("${RCLONE_BINARY}" version 2>/dev/null | head -1 | awk '{print $2}')"
    [[ "${RCLONE_VERSION}" == "v1.74.4" ]] || die "rclone 版本必须为 v1.74.4，当前为 ${RCLONE_VERSION:-unknown} (${RCLONE_BINARY})"
    ok "rclone  ${RCLONE_VERSION} (${RCLONE_BINARY})"
  fi
fi

# ── 启动 PG + Redis ───────────────────────────────────────────────────────────
section "启动 PostgreSQL + Redis"
cd "${PROJECT_ROOT}"
"${COMPOSE[@]}" up -d postgres redis
ok "容器已启动，等待健康就绪..."

info "等待 PostgreSQL..."
for i in $(seq 1 40); do
  "${COMPOSE[@]}" exec -T postgres pg_isready -U dataflux -d dataflux &>/dev/null && break
  [[ $i -eq 40 ]] && die "PostgreSQL 启动超时"
  sleep 1
done
ok "PostgreSQL  127.0.0.1:5432"

info "等待 Redis..."
for i in $(seq 1 20); do
  "${COMPOSE[@]}" exec -T redis redis-cli ping 2>/dev/null | grep -q PONG && break
  [[ $i -eq 20 ]] && die "Redis 启动超时"
  sleep 1
done
ok "Redis       127.0.0.1:6379"

# ── 启动 MinIO（可选） ────────────────────────────────────────────────────────
if [[ "${START_S3}" == "true" ]]; then
  section "启动 MinIO"
  # 重复执行 up.sh 时 MinIO 可能已在运行，此时端口自然被占用，不做冲突检查。
  if ! "${COMPOSE[@]}" ps --status running --services 2>/dev/null | grep -qx minio; then
    require_port_available "${MINIO_API_PORT}" "MinIO API" 5
    require_port_available "${MINIO_CONSOLE_PORT}" "MinIO Console" 5
  fi
  "${COMPOSE[@]}" up -d minio
  ok "MinIO 已启动  API :${MINIO_API_PORT}  Console :${MINIO_CONSOLE_PORT}"
  info "初始化 bucket ${MANIFEST_S3_BUCKET} ..."
  if ! "${COMPOSE[@]}" run --rm minio-init; then
    die "MinIO 初始化失败，查看日志：docker compose logs minio minio-init"
  fi
  ok "bucket ${MANIFEST_S3_BUCKET} 就绪（匿名只读）"
fi

if [[ "${MONITORING}" == 1 ]]; then
  section "启动 VictoriaMetrics"
  "${COMPOSE[@]}" up -d victoriametrics
  for ((attempt=1; attempt<=30; attempt++)); do
    curl -fsS --max-time 2 "http://127.0.0.1:${VM_PORT}/health" &>/dev/null && break
    sleep 1
  done
  ((attempt <= 30)) || die "VictoriaMetrics 未就绪，请查看 docker compose logs victoriametrics"
  ok "VictoriaMetrics  127.0.0.1:${VM_PORT}"
else
  if "${COMPOSE[@]}" ps --services --status running | grep -qx victoriametrics; then
    "${COMPOSE[@]}" stop victoriametrics
  fi
fi

# ── 编译 DataFlux ─────────────────────────────────────────────────────────────
section "编译 DataFlux"
cd "${PROJECT_ROOT}"

# Server 通过 go:embed 嵌入 cmd/server/static。前端源文件变更后必须重建该
# 目录，否则 `go build ./cmd/server` 只会重打包旧 JS，页面仍显示旧版本。
# 构建产物在编译后恢复，避免本地启动污染受 Git 管理的嵌入静态资源。
#
# 构建策略优先级：
#   1. SKIP_FRONTEND=true → 跳过，使用已有静态资源
#   2. FRONTEND_DOCKER=true → 强制 Docker 容器构建
#   3. 本地 npm 构建
#   4. Docker 容器构建（本地 Node.js 不可用时自动降级，如 GLIBC 版本过低）
#   5. 全部失败 → 使用仓库中已提交的静态资源
frontend_needs_rebuild() {
  [[ ! -f "cmd/server/static/index.html" ]] || \
    find web/src web/index.html web/vite.config.ts web/package.json web/package-lock.json \
         web/tsconfig.json web/tsconfig.app.json web/tsconfig.node.json \
         -newer cmd/server/static/index.html -print -quit 2>/dev/null | grep -q .
}

frontend_build_local() {
  [[ -d "web/node_modules" ]] || npm --prefix web ci
  npm --prefix web run build:embed
}

frontend_build_docker() {
  command -v docker >/dev/null 2>&1 || return 1
  info "使用 Docker 容器构建前端（本地 Node.js 不可用）"
  docker run --rm \
    --user "$(id -u):$(id -g)" \
    -e HOME=/tmp \
    -v "${PROJECT_ROOT}:/app" \
    -w /app/web \
    node:20-alpine \
    sh -c "npm ci && npm run build:embed"
}

if [[ "${SKIP_FRONTEND}" == "true" ]]; then
  warn "已跳过前端构建（SKIP_FRONTEND=true），使用已有静态资源"
elif [[ -f "web/package.json" ]] && frontend_needs_rebuild; then
  info "前端源文件已更新，重新构建嵌入静态资源"
  prepare_embedded_static_build
  trap restore_embedded_static_dir EXIT
  if [[ "${FRONTEND_DOCKER}" == "true" ]]; then
    if frontend_build_docker; then
      ok "前端构建完成（Docker 容器）"
    else
      warn "Docker 前端构建失败，使用已有静态资源"
      restore_embedded_static_dir
      trap - EXIT
      mkdir -p cmd/server/static
    fi
  elif frontend_build_local 2>/dev/null; then
    ok "前端构建完成（本地 Node.js）"
  elif frontend_build_docker; then
    ok "前端构建完成（Docker 容器）"
  else
    warn "前端构建失败（本地 Node.js 和 Docker 均不可用），使用已有静态资源"
    restore_embedded_static_dir
    trap - EXIT
    mkdir -p cmd/server/static
  fi
fi

go build -o "${BIN_FILE}" ./cmd/server
restore_embedded_static_dir
go build -o "${MIGRATE_BIN_FILE}" ./cmd/migrate
[[ "${START_AGENT}" == "true" ]] && go build -o "${AGENT_BIN_FILE}" ./cmd/agent
ok "编译完成  →  ${BIN_FILE}"

section "迁移 PostgreSQL"
DATAFLUX_PG_DSN="${PG_DSN}" "${MIGRATE_BIN_FILE}"
ok "PostgreSQL schema 已就绪"

# ── 启动 DataFlux ─────────────────────────────────────────────────────────────
section "启动 DataFlux"

stop_managed_process "${AGENT_PID_FILE}" "${AGENT_BIN_FILE}" "Worker Agent" 15
stop_managed_process "${PID_FILE}" "${BIN_FILE}" "DataFlux Server" 30
# Belt-and-suspenders: the PID file only tracks the last script-launched server.
# Sweep any lingering process by binary path (manual starts, orphans from an
# interrupted script, or a lost state dir) so re-running up.sh always replaces
# the old server instead of leaving a stale one bound to a different port.
stop_orphan_processes "${AGENT_BIN_FILE}" "Worker Agent" 15
stop_orphan_processes "${BIN_FILE}" "DataFlux Server" 30
require_port_available "${PORT}" "Server HTTP" 5
require_port_available "${GRPC_PORT}" "Agent gRPC" 5

> "${LOG_FILE}"

# ── 生成 Server 配置 ─────────────────────────────────────────────────────────
# Server 的远端默认参数（[remote_defaults.*]）只有 TOML 一种来源，没有对应的
# 环境变量，所以本地启动要把它们写进一个文件再传给服务端，否则在控制台里勾选
# 「服务端默认参数」时拿到的是空列表，本地开发就看不到这个功能。
#
# 只写这一段：其余配置仍由下面的 DATAFLUX_* 环境变量提供，环境变量优先级更高，
# 因此这里漏写或者写错都不会盖掉端口、数据库等关键设置。
write_server_config() {
  local target="$1"
  cat > "${target}" <<'TOML'
# Generated by deploy/local/up.sh on every start; edits here are overwritten.
# Pass --config=<file> to up.sh to use your own file instead.
#
# Remote parameter defaults offered in the console when a remote is created.
# These mirror the compiled-in values, so local development shows the feature
# without changing behaviour. Comment a key out to see the built-in fallback.

[remote_defaults.s3]
env_auth = "false"
no_check_bucket = "true"
disable_checksum = "true"
chunk_size = "64Mi"

[remote_defaults.sftp]
disable_hashcheck = "true"
idle_timeout = "0"
connections = "90"
set_modtime = "false"
TOML
}

if [[ -n "${SERVER_CONFIG_OVERRIDE}" ]]; then
  [[ -f "${SERVER_CONFIG_OVERRIDE}" ]] || die "配置文件不存在：${SERVER_CONFIG_OVERRIDE}"
  SERVER_CONFIG_FILE="$(cd "$(dirname "${SERVER_CONFIG_OVERRIDE}")" && pwd)/$(basename "${SERVER_CONFIG_OVERRIDE}")"
  info "使用自定义配置文件：${SERVER_CONFIG_FILE}"
else
  write_server_config "${SERVER_CONFIG_FILE}"
  info "已生成服务端配置：${SERVER_CONFIG_FILE}"
fi

# 本地默认不启用飞书任务通知；通过 DATAFLUX_FEISHU_APP_ID / DATAFLUX_FEISHU_APP_SECRET 启用，匿名管理员通知接收人可用 DATAFLUX_AUTH_ANONYMOUS_EMAIL 覆盖。
LOCAL_FEISHU_APP_ID="${DATAFLUX_FEISHU_APP_ID:-}"
LOCAL_FEISHU_APP_SECRET="${DATAFLUX_FEISHU_APP_SECRET:-}"
LOCAL_ANONYMOUS_EMAIL="${DATAFLUX_AUTH_ANONYMOUS_EMAIL:-alice@example.com}"

# Local development always runs in trusted, unauthenticated mode. Do not load
# the project .env here: it may contain production IAM settings, and the
# server rejects auth.disabled=true when any IAM setting is present.
nohup env -u DATAFLUX_IAM_ISSUER \
      -u DATAFLUX_IAM_CLIENT_ID \
      -u DATAFLUX_IAM_CLIENT_SECRET \
      -u DATAFLUX_IAM_REDIRECT_URL \
      -u DATAFLUX_IAM_POST_LOGOUT_REDIRECT_URL \
      -u DATAFLUX_IAM_TENANT_NAME \
      -u DATAFLUX_IAM_TENANT_ID \
      -u DATAFLUX_IAM_SCOPES \
      -u DATAFLUX_IAM_RESOURCE_SERVICE \
      -u DATAFLUX_IAM_RESOURCE_REGION \
      -u DATAFLUX_IAM_TOKEN_ISSUER \
      -u DATAFLUX_IAM_BEARER_AUTH_ENABLED \
      -u DATAFLUX_IAM_BEARER_AUDIENCES \
      -u DATAFLUX_IAM_PROVIDER_CODE \
      -u DATAFLUX_IAM_HTTP_TIMEOUT_SECONDS \
      -u DATAFLUX_IAM_AUTHORIZATION_CACHE_SECONDS \
      -u DATAFLUX_IAM_JWKS_CACHE_SECONDS \
      -u DATAFLUX_IAM_INTROSPECTION_CACHE_SECONDS \
      ${S3_ENV[@]+"${S3_ENV[@]}"} \
      ${MONITORING_ENV[@]+"${MONITORING_ENV[@]}"} \
      DATAFLUX_AUTH_DISABLED=true \
      DATAFLUX_AUTH_ANONYMOUS_EMAIL="${LOCAL_ANONYMOUS_EMAIL}" \
      DATAFLUX_FEISHU_APP_ID="${LOCAL_FEISHU_APP_ID}" \
      DATAFLUX_FEISHU_APP_SECRET="${LOCAL_FEISHU_APP_SECRET}" \
      DATAFLUX_PG_DSN="${PG_DSN}" \
      DATAFLUX_REDIS_ADDR="${REDIS_ADDR}" \
      DATAFLUX_SERVER_ADDR="${SERVER_ADDR}" \
      DATAFLUX_SERVER_GRPC_ADDR="${GRPC_LISTEN_ADDR}" \
      TZ=Asia/Shanghai \
      "${BIN_FILE}" --config "${SERVER_CONFIG_FILE}" >> "${LOG_FILE}" 2>&1 &

DATAFLUX_PID=$!
echo "${DATAFLUX_PID}" > "${PID_FILE}"

info "等待 DataFlux HTTP 就绪..."
for i in $(seq 1 15); do
  kill -0 "${DATAFLUX_PID}" 2>/dev/null || die "DataFlux 进程异常退出，查看日志：${LOG_FILE}"
  if curl -sf "http://${HEALTH_HOST}:${PORT}/readyz" &>/dev/null; then
    ok "DataFlux    ${HEALTH_HOST}:${PORT}  (PID=${DATAFLUX_PID})"
    break
  fi
  [[ $i -eq 15 ]] && die "DataFlux 启动超时，查看日志：${LOG_FILE}"
  sleep 1
done

# ── 启动 Worker Agent ─────────────────────────────────────────────────────────
if [[ "${START_AGENT}" == "true" ]]; then
  section "启动 Worker Agent"

  require_port_available "${RCLONE_PORT}" "rclone RC" 5
  require_port_available "${AGENT_ADMIN_PORT}" "Agent Admin" 5

  > "${AGENT_LOG_FILE}"
  nohup env DATAFLUX_SERVER_GRPC_ADDR="${GRPC_CONNECT_HOST}:${GRPC_PORT}" \
  DATAFLUX_WORKER_ID="local-worker" \
  DATAFLUX_NODE_UID="local" \
  DATAFLUX_AGENT_REGION="${AGENT_REGION}" \
  DATAFLUX_AGENT_STATE_DIR="${LOCAL_STATE_DIR}" \
  DATAFLUX_AGENT_WORKER_DIR="${WORKER_DIR}" \
  DATAFLUX_AGENT_ADMIN_ADDR="127.0.0.1:${AGENT_ADMIN_PORT}" \
    "${AGENT_BIN_FILE}" --config /dev/null \
      --rclone-binary "${RCLONE_BINARY}" \
      --rc-addr "127.0.0.1:${RCLONE_PORT}" \
      --rc-user "${RCLONE_USER}" \
      --rc-pass "${RCLONE_PASS}" \
      --rclone-config "${RCLONE_CONFIG_FILE}" \
      --rclone-log "${RCLONE_LOG_FILE}" \
      >> "${AGENT_LOG_FILE}" 2>&1 &

  AGENT_PID=$!
  echo "${AGENT_PID}" > "${AGENT_PID_FILE}"

  info "等待 Worker Agent 就绪..."
  for i in $(seq 1 15); do
    kill -0 "${AGENT_PID}" 2>/dev/null || die "Worker Agent 异常退出，查看日志：${AGENT_LOG_FILE}"
    if curl -sf "http://127.0.0.1:${AGENT_ADMIN_PORT}/readyz" &>/dev/null; then
      ok "Worker Agent local-worker (${AGENT_REGION}) 已连接 Server (PID=${AGENT_PID})"
      break
    fi
    [[ $i -eq 15 ]] && die "Worker Agent 启动超时，查看日志：${AGENT_LOG_FILE}"
    sleep 1
  done
fi

# ── 启动摘要 ──────────────────────────────────────────────────────────────────
section "所有服务已就绪"
echo ""
if [[ "${MONITORING}" == 1 ]]; then
  echo -e "  ${BOLD}服务监控${RESET}      http://${HEALTH_HOST}:${PORT}/#/monitoring/server（每 30 秒采样）"
fi
echo -e "  ${BOLD}控制台${RESET}        http://${HEALTH_HOST}:${PORT}"
echo -e "  ${BOLD}Agent gRPC${RESET}     ${GRPC_LISTEN_ADDR}"
echo ""
echo -e "  ${BOLD}PostgreSQL${RESET}    127.0.0.1:5432"
echo -e "               db=dataflux  user=dataflux  pass=dataflux123"
echo ""
echo -e "  ${BOLD}Redis${RESET}         127.0.0.1:6379  (无密码)"
echo ""
if [[ "${START_S3}" == "true" ]]; then
echo -e "  ${BOLD}MinIO API${RESET}     http://127.0.0.1:${MINIO_API_PORT}  (minioadmin/minioadmin)"
echo -e "  ${BOLD}MinIO Console${RESET} http://127.0.0.1:${MINIO_CONSOLE_PORT}"
echo -e "  ${BOLD}清单下载${RESET}      ${S3_PUBLIC_BASE_URL}"
echo -e "               本地桶匿名只读，仅限本机开发使用"
echo ""
fi
if [[ "${START_AGENT}" == "true" ]]; then
echo -e "  ${BOLD}Worker Agent${RESET}   local-worker (${AGENT_REGION}, rclone RC 127.0.0.1:${RCLONE_PORT})"
echo ""
fi
echo -e "  ${BOLD}运行目录${RESET}      ${LOCAL_STATE_DIR}"
echo -e "  ${BOLD}DataFlux 日志${RESET} tail -f ${LOG_FILE}"
if [[ "${START_AGENT}" == "true" ]]; then
echo -e "  ${BOLD}Agent 日志${RESET}   tail -f ${AGENT_LOG_FILE}"
echo -e "  ${BOLD}rclone 日志${RESET}  tail -f ${RCLONE_LOG_FILE}"
fi
echo ""
echo -e "  ${BOLD}停止服务${RESET}      ./deploy/local/down.sh"
echo -e "  ${BOLD}清空数据${RESET}      ./deploy/local/reset.sh"
echo ""
