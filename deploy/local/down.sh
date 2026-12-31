#!/usr/bin/env bash
# =============================================================================
#  DataFlux 本地停止脚本
#  停止 DataFlux 进程 + Docker 容器（保留数据卷）
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
LOCAL_STATE_DIR="${DATAFLUX_LOCAL_STATE_DIR:-/tmp/dataflux-local}"
PID_FILE="${LOCAL_STATE_DIR}/dataflux-server.pid"
AGENT_PID_FILE="${LOCAL_STATE_DIR}/dataflux-agent.pid"
BIN_FILE="/tmp/dataflux-server"
AGENT_BIN_FILE="/tmp/dataflux-agent"

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; BOLD='\033[1m'; RESET='\033[0m'
ok()      { echo -e "${GREEN}[ ok ]${RESET}  $*"; }
warn()    { echo -e "${YELLOW}[warn]${RESET}  $*"; }
die()     { echo -e "${RED}[fail]${RESET}  $*" >&2; exit 1; }
section() { echo -e "\n${BOLD}━━ $* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${RESET}"; }

[[ "${LOCAL_STATE_DIR}" == /* && "${LOCAL_STATE_DIR}" != "/" ]] || die "DATAFLUX_LOCAL_STATE_DIR 必须是非根目录的绝对路径"

# shellcheck source=deploy/local/process.sh
source "${SCRIPT_DIR}/process.sh"
select_compose

section "停止 Worker Agent"
stop_managed_process "${AGENT_PID_FILE}" "${AGENT_BIN_FILE}" "Worker Agent" 15
stop_orphan_processes "${AGENT_BIN_FILE}" "Worker Agent" 15

section "停止 DataFlux Server"
stop_managed_process "${PID_FILE}" "${BIN_FILE}" "DataFlux Server" 30
stop_orphan_processes "${BIN_FILE}" "DataFlux Server" 30

section "停止 PostgreSQL + Redis + VictoriaMetrics + MinIO 容器"
cd "${PROJECT_ROOT}"
"${COMPOSE[@]}" stop postgres redis minio victoriametrics
ok "容器已停止（数据卷保留，下次启动恢复）"

echo ""
echo -e "  重新启动：${BOLD}./deploy/local/up.sh${RESET}"
echo -e "  重新启用清单下载：${BOLD}./deploy/local/up.sh --s3${RESET}"
echo -e "  清空数据：${BOLD}./deploy/local/reset.sh${RESET}"
echo ""
