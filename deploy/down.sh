#!/usr/bin/env bash
# =============================================================================
#  DataFlux 统一停止脚本
#
#  用法：
#    ./deploy/down.sh                                      # 停止本地环境
#    ./deploy/down.sh --mode=local                         # 停止本地环境
#    ./deploy/down.sh --mode=k8s --namespace=dataflux-test # 删除 K8s 资源
#    ./deploy/down.sh --mode=k8s --namespace=dataflux-test --purge
#    ./deploy/down.sh --mode=k8s --namespace=dataflux-test --clear-node-labels
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOCAL_DIR="${SCRIPT_DIR}/local"

RED='\033[0;31m'; GREEN='\033[0;32m'; BOLD='\033[1m'; RESET='\033[0m'
ok()      { echo -e "${GREEN}[ ok ]${RESET}  $*"; }
die()     { echo -e "${RED}[fail]${RESET}  $*" >&2; exit 1; }
section() { echo -e "\n${BOLD}━━ $* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${RESET}"; }

MODE="local"
PURGE=false
NAMESPACE=""
CLEAR_NODE_LABELS=false

for arg in "$@"; do
  case "$arg" in
    --mode=*)      MODE="${arg#--mode=}" ;;
    --purge)       PURGE=true ;;
    --namespace=*) NAMESPACE="${arg#--namespace=}" ;;
    --clear-node-labels) CLEAR_NODE_LABELS=true ;;
    --help|-h)
      sed -n '2,11p' "$0" | sed 's/^#  \?//'; exit 0 ;;
    *) die "未知参数: ${arg}" ;;
  esac
done

[[ "${MODE}" == "local" || "${MODE}" == "k8s" ]] || \
  die "未知模式: ${MODE}，请使用 --mode=local 或 --mode=k8s"

# ── local 停止 ────────────────────────────────────────────────────────────────
if [[ "${MODE}" == "local" ]]; then
  [[ "${PURGE}" == "false" ]] || die "--purge 只能与 --mode=k8s 一起使用"
  [[ "${CLEAR_NODE_LABELS}" == "false" ]] || die "--clear-node-labels 只能与 --mode=k8s 一起使用"
  [[ -z "${NAMESPACE}" ]] || die "--namespace 只能与 --mode=k8s 一起使用"
  exec "${LOCAL_DIR}/down.sh"
fi

# ── k8s 停止 ──────────────────────────────────────────────────────────────────
if [[ "${MODE}" == "k8s" ]]; then
  [[ -n "${NAMESPACE}" ]] || die "K8s 模式必须显式指定 --namespace=<名称>"
  command -v kubectl &>/dev/null || die "未找到 kubectl"
  kubectl cluster-info &>/dev/null || die "无法连接 Kubernetes 集群（检查 KUBECONFIG）"

  echo -e "  Kubernetes context: ${BOLD}$(kubectl config current-context)${RESET}"
  echo -e "  Namespace:          ${BOLD}${NAMESPACE}${RESET}"
  section "移除 K8s 资源"
  kubectl delete deployment  dataflux       -n "${NAMESPACE}" --ignore-not-found
  kubectl delete daemonset   rclone-worker  -n "${NAMESPACE}" --ignore-not-found
  kubectl delete service     dataflux dataflux-agent-grpc dataflux-metrics -n "${NAMESPACE}" --ignore-not-found
  kubectl delete configmap   dataflux-config dataflux-iam dataflux-manifest-s3 -n "${NAMESPACE}" --ignore-not-found
  kubectl delete secret      dataflux-secrets -n "${NAMESPACE}" --ignore-not-found
  ok "K8s 资源已删除"

  if [[ "${CLEAR_NODE_LABELS}" == "true" ]]; then
    section "清除节点标签（--clear-node-labels）"
    LABELED=$(kubectl get nodes -l "dataflux.io/rclone=true" \
      -o jsonpath='{.items[*].metadata.name}' 2>/dev/null || true)
    for node in ${LABELED}; do
      kubectl label node "${node}" "dataflux.io/rclone-" 2>/dev/null && ok "已移除标签: ${node}"
    done
  fi

  if [[ "${PURGE}" == "true" ]]; then
    section "删除 Namespace（--purge）"
    kubectl delete namespace "${NAMESPACE}" --ignore-not-found
    ok "Namespace '${NAMESPACE}' 已删除"
  fi

  echo ""
  echo -e "  重新部署:  ${BOLD}./deploy/deploy.sh --mode=k8s --namespace=${NAMESPACE}${RESET}"
  echo ""
  exit 0
fi
