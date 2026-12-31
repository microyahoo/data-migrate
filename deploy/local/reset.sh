#!/usr/bin/env bash
# =============================================================================
#  DataFlux 本地清空重置脚本
#  停止所有服务 + 删除数据卷 → 全新空白状态
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
LOCAL_STATE_DIR="${DATAFLUX_LOCAL_STATE_DIR:-/tmp/dataflux-local}"
PID_FILE="${LOCAL_STATE_DIR}/dataflux-server.pid"
AGENT_PID_FILE="${LOCAL_STATE_DIR}/dataflux-agent.pid"
AGENT_STATE_FILE="${LOCAL_STATE_DIR}/agent.db"
LOG_FILE="${LOCAL_STATE_DIR}/dataflux-server.log"
AGENT_LOG_FILE="${LOCAL_STATE_DIR}/dataflux-agent.log"
RCLONE_CONFIG_FILE="${LOCAL_STATE_DIR}/rclone.conf"
RCLONE_LOG_FILE="${LOCAL_STATE_DIR}/rclone.log"
BIN_FILE="/tmp/dataflux-server"
AGENT_BIN_FILE="/tmp/dataflux-agent"

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'
BOLD='\033[1m'; RESET='\033[0m'

ok()      { echo -e "${GREEN}[ ok ]${RESET}  $*"; }
warn()    { echo -e "${YELLOW}[warn]${RESET}  $*"; }
die()     { echo -e "${RED}[fail]${RESET}  $*" >&2; exit 1; }
section() { echo -e "\n${BOLD}━━ $* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${RESET}"; }

[[ "${LOCAL_STATE_DIR}" == /* && "${LOCAL_STATE_DIR}" != "/" ]] || die "DATAFLUX_LOCAL_STATE_DIR 必须是非根目录的绝对路径"

# shellcheck source=deploy/local/process.sh
source "${SCRIPT_DIR}/process.sh"
select_compose

echo -e "${RED}${BOLD}警告：此操作将删除 PostgreSQL、VictoriaMetrics、MinIO 和本地 Agent SQLite 所有数据，不可恢复！${RESET}"
read -r -p "确认继续? [y/N] " confirm
[[ "${confirm}" =~ ^[Yy]$ ]] || { echo "已取消"; exit 0; }

section "停止 DataFlux"
stop_managed_process "${AGENT_PID_FILE}" "${AGENT_BIN_FILE}" "Worker Agent" 15
stop_managed_process "${PID_FILE}" "${BIN_FILE}" "DataFlux Server" 30
rm -f \
  "${LOG_FILE}" \
  "${AGENT_LOG_FILE}" \
  "${AGENT_STATE_FILE}" \
  "${AGENT_STATE_FILE}-shm" \
  "${AGENT_STATE_FILE}-wal" \
  "${RCLONE_CONFIG_FILE}" \
  "${RCLONE_LOG_FILE}" \
  "${LOCAL_STATE_DIR}/local.toml"
rmdir "${LOCAL_STATE_DIR}" 2>/dev/null || true

section "停止并删除容器 + 数据卷"
cd "${PROJECT_ROOT}"
"${COMPOSE[@]}" down -v --remove-orphans
ok "容器 + 数据卷已全部删除"

echo ""
echo -e "  重新启动（全新环境）：${BOLD}./deploy/local/up.sh${RESET}"
echo ""
