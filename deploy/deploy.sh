#!/usr/bin/env bash
# =============================================================================
#  DataFlux 统一部署脚本
#
#  用法：
#    ./deploy/deploy.sh                                         # 默认仅本地，集群部署必须显式指定 --mode=k8s
#    ./deploy/deploy.sh --mode=local                           # 本地单点，只启动 Server
#    ./deploy/deploy.sh --mode=local --agent                    # Server + 一个本地 Worker
#    ./deploy/deploy.sh --mode=local --s3                       # 本地 MinIO（清单文件可下载）
#    ./deploy/deploy.sh --mode=local --grpc-port=19090          # 自定义 Agent gRPC 端口
#    ./deploy/deploy.sh --mode=k8s                             # Kubernetes 主备
#    ./deploy/deploy.sh --mode=k8s --build                     # K8s 模式 + 构建并推送镜像
#    ./deploy/deploy.sh --mode=k8s --nodes=n1,n2               # K8s 模式 + 标记 rclone 节点
#    本地模式完整参数：./deploy/local/up.sh --help
#
#  配置（K8s 模式需要）：cp deploy/.env.example deploy/.env
#  停止服务：./deploy/down.sh
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
K8S_DIR="${SCRIPT_DIR}/k8s"
LOCAL_DIR="${SCRIPT_DIR}/local"

# ── 颜色 ──────────────────────────────────────────────────────────────────────
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'
CYAN='\033[0;36m'; BOLD='\033[1m'; RESET='\033[0m'

ok()      { echo -e "${GREEN}[ ok ]${RESET}  $*"; }
info()    { echo -e "${CYAN}[info]${RESET}  $*"; }
warn()    { echo -e "${YELLOW}[warn]${RESET}  $*"; }
die()     { echo -e "${RED}[fail]${RESET}  $*" >&2; exit 1; }
section() { echo -e "\n${BOLD}━━ $* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${RESET}"; }

render_manifest() {
  sed -e "s/^  namespace: dataflux$/  namespace: ${NAMESPACE}/" \
      -e "s|dataflux\.dataflux\.svc\.|dataflux.${NAMESPACE}.svc.|g" \
      -e "s|your-registry/dataflux/migrate:latest|${MIGRATE_IMAGE}|g" \
      -e "s|your-registry/dataflux/server:latest|${SERVER_IMAGE}|g" \
      -e "s|your-registry/dataflux/agent:latest|${AGENT_IMAGE}|g" \
      "${K8S_DIR}/$1"
}

wait_for_migration() {
  local started_seconds="${SECONDS}"
  local remaining_seconds job_conditions poll_seconds
  while true; do
    remaining_seconds=$((MIGRATION_WAIT_TIMEOUT_SECONDS - SECONDS + started_seconds))
    (( remaining_seconds > 0 )) || break
    if ! job_conditions="$(kubectl get job dataflux-db \
        --namespace="${NAMESPACE}" --request-timeout="${remaining_seconds}s" \
        -o 'jsonpath={.status.conditions[?(@.type=="Complete")].status}{"|"}{.status.conditions[?(@.type=="Failed")].status}')"; then
      warn "读取 PostgreSQL migration Job 状态失败"
      return 1
    fi
    case "${job_conditions}" in
      *'|True') warn "PostgreSQL migration Job Failed=True"; return 1 ;;
      'True|'*) return 0 ;;
    esac
    remaining_seconds=$((MIGRATION_WAIT_TIMEOUT_SECONDS - SECONDS + started_seconds))
    (( remaining_seconds > 0 )) || break
    poll_seconds=2
    if (( remaining_seconds < poll_seconds )); then
      poll_seconds="${remaining_seconds}"
    fi
    sleep "${poll_seconds}" || return 1
  done
  warn "PostgreSQL migration 等待超时（${MIGRATION_WAIT_TIMEOUT_SECONDS} 秒）"
  return 1
}

# ── 模式选择 ──────────────────────────────────────────────────────────────────
MODE=""
LOCAL_ARGS=()

for arg in "$@"; do
  case "$arg" in
    --mode=*) MODE="${arg#--mode=}" ;;
    --help|-h)
      sed -n '2,17p' "$0" | sed 's/^#  \?//'; exit 0 ;;
  esac
done

# Never select a cluster merely because kubectl happens to be configured.
MODE="${MODE:-local}"

[[ "${MODE}" == "local" || "${MODE}" == "k8s" ]] || \
  die "未知模式: ${MODE}，请使用 --mode=local 或 --mode=k8s"

echo -e "  ${BOLD}部署模式: ${MODE}${RESET}"

# ══════════════════════════════════════════════════════════════════════════════
#  LOCAL 模式：Docker Compose（PG + Redis）+ 原生二进制
# ══════════════════════════════════════════════════════════════════════════════
if [[ "${MODE}" == "local" ]]; then
  # 本地模式也支持 deploy/.env 里的清单下载配置：只把 MANIFEST_S3_* 映射成
  # DATAFLUX_MANIFEST_S3_* 后导出，IAM/PG 等配置不会传给本地进程。
  ENV_FILE="${SCRIPT_DIR}/.env"
  if [[ -f "${ENV_FILE}" ]]; then
    # shellcheck source=/dev/null
    source "${ENV_FILE}"
    if [[ -n "${MANIFEST_S3_BUCKET:-}" ]]; then
      : "${MANIFEST_S3_PUBLIC_BASE_URL:?本地模式：MANIFEST_S3_PUBLIC_BASE_URL 必须与 MANIFEST_S3_BUCKET 同时设置}"
      if [[ -n "${MANIFEST_S3_ENDPOINT:-}" ]]; then
        [[ "${MANIFEST_S3_ENDPOINT}" =~ ^https?://[^/]+ ]] || \
          die "本地模式：MANIFEST_S3_ENDPOINT 必须是 http(s) URL"
      fi
      case "${MANIFEST_S3_FORCE_PATH_STYLE:-true}" in
        true|false) ;;
        *) die "本地模式：MANIFEST_S3_FORCE_PATH_STYLE 只能为 true 或 false" ;;
      esac
      if [[ -n "${MANIFEST_S3_ACCESS_KEY:-}" || -n "${MANIFEST_S3_SECRET_KEY:-}" ]]; then
        [[ -n "${MANIFEST_S3_ACCESS_KEY:-}" && -n "${MANIFEST_S3_SECRET_KEY:-}" ]] || \
          die "本地模式：MANIFEST_S3_ACCESS_KEY 与 MANIFEST_S3_SECRET_KEY 必须同时设置"
      fi
      export DATAFLUX_MANIFEST_S3_ENDPOINT="${MANIFEST_S3_ENDPOINT}"
      export DATAFLUX_MANIFEST_S3_REGION="${MANIFEST_S3_REGION:-us-east-1}"
      export DATAFLUX_MANIFEST_S3_BUCKET="${MANIFEST_S3_BUCKET}"
      export DATAFLUX_MANIFEST_S3_PREFIX="${MANIFEST_S3_PREFIX:-dataflux/manifests}"
      export DATAFLUX_MANIFEST_S3_PUBLIC_BASE_URL="${MANIFEST_S3_PUBLIC_BASE_URL}"
      export DATAFLUX_MANIFEST_S3_ACCESS_KEY="${MANIFEST_S3_ACCESS_KEY:-}"
      export DATAFLUX_MANIFEST_S3_SECRET_KEY="${MANIFEST_S3_SECRET_KEY:-}"
      # 默认写 public-read，让下载直链无需额外配置 bucket policy。显式置空表示
      # 不发 ACL 头、改由 bucket policy 提供公共读（MinIO 或开启「阻止公共访问」
      # 的 AWS 桶会拒绝 x-amz-acl）。单横线是故意的：未定义才取默认值，显式空串
      # 必须原样保留。
      export DATAFLUX_MANIFEST_S3_ACL="${MANIFEST_S3_ACL-public-read}"
      export DATAFLUX_MANIFEST_S3_FORCE_PATH_STYLE="${MANIFEST_S3_FORCE_PATH_STYLE:-true}"
      info "本地清单下载使用 deploy/.env: bucket=${MANIFEST_S3_BUCKET} endpoint=${MANIFEST_S3_ENDPOINT}"
    fi
  fi
  for arg in "$@"; do
    [[ "${arg}" == --mode=* ]] || LOCAL_ARGS+=("${arg}")
  done
  exec "${LOCAL_DIR}/up.sh" ${LOCAL_ARGS[@]+"${LOCAL_ARGS[@]}"}
fi

# ── K8s 参数解析 ──────────────────────────────────────────────────────────────
ENV_FILE="${SCRIPT_DIR}/.env"
if [[ ! -f "${ENV_FILE}" ]]; then
  (umask 077; set -C; cat "${SCRIPT_DIR}/.env.example" > "${ENV_FILE}")
  die "已生成 ${ENV_FILE}，请填写配置后重新运行 make k8s"
fi

BUILD=false
RCLONE_NODES=""
IMAGE_TAG="latest"
NAMESPACE="dataflux"
# shellcheck source=/dev/null
source "${ENV_FILE}"

# Explicit options override the file.
for arg in "$@"; do
  case "$arg" in
    --mode=*)         ;;
    --build)          BUILD=true ;;
    --nodes=*)        RCLONE_NODES="${arg#--nodes=}" ;;
    --tag=*)          IMAGE_TAG="${arg#--tag=}" ;;
    --namespace=*)    NAMESPACE="${arg#--namespace=}" ;;
    --rclone-user=*)  RCLONE_USER="${arg#--rclone-user=}" ;;
    --rclone-pass=*)  RCLONE_PASS="${arg#--rclone-pass=}" ;;
    *) die "K8s 模式不支持参数: ${arg}" ;;
  esac
done

# ══════════════════════════════════════════════════════════════════════════════
#  K8S 模式：Kubernetes Deployment + DaemonSet
# ══════════════════════════════════════════════════════════════════════════════
if [[ "${MODE}" == "k8s" ]]; then

  [[ "${NAMESPACE}" =~ ^[a-z0-9]([-a-z0-9]*[a-z0-9])?$ && ${#NAMESPACE} -le 63 ]] || die "无效的 Kubernetes namespace"
  [[ "${BUILD}" == true || "${BUILD}" == false ]] || die "BUILD 必须是 true 或 false"
  for key in PG_DSN REDIS_ADDR RCLONE_PASS IAM_CLIENT_ID IAM_CLIENT_SECRET; do
    value="${!key:-}"
    [[ -n "$value" && "$value" != *CHANGEME* ]] || die "请在 deploy/.env 中填写 $key"
  done
  [[ "${IAM_TENANT_ID:-}" != CHANGEME ]] || die "请在 deploy/.env 中填写 IAM_TENANT_ID"
  [[ "${IMAGE_PREFIX:-}" != your-registry.example.com/* ]] || die "请在 deploy/.env 中填写 IMAGE_PREFIX"

  IMAGE_PREFIX="${IMAGE_PREFIX:-dataflux}"
  SERVER_IMAGE_NAME="${SERVER_IMAGE_NAME:-server}"
  MIGRATE_IMAGE_NAME="${MIGRATE_IMAGE_NAME:-migrate}"
  AGENT_IMAGE_NAME="${AGENT_IMAGE_NAME:-agent}"
  MIGRATION_WAIT_TIMEOUT_SECONDS="${MIGRATION_WAIT_TIMEOUT_SECONDS-3600}"
  [[ "${MIGRATION_WAIT_TIMEOUT_SECONDS}" =~ ^[1-9][0-9]*$ ]] || \
    die "MIGRATION_WAIT_TIMEOUT_SECONDS 必须为正整数（秒）"

  SERVER_IMAGE="${IMAGE_PREFIX}/${SERVER_IMAGE_NAME}:${IMAGE_TAG}"
  MIGRATE_IMAGE="${IMAGE_PREFIX}/${MIGRATE_IMAGE_NAME}:${IMAGE_TAG}"
  AGENT_IMAGE="${IMAGE_PREFIX}/${AGENT_IMAGE_NAME}:${IMAGE_TAG}"

  REDIS_DB="${REDIS_DB:-0}"
  for image in "$SERVER_IMAGE" "$MIGRATE_IMAGE" "$AGENT_IMAGE"; do
    [[ "$image" =~ ^[a-zA-Z0-9._:/-]+:[a-zA-Z0-9_][a-zA-Z0-9_.-]*$ ]] || die "镜像名或标签无效"
  done
  # 飞书任务通知可选；在 deploy/.env 中设置 FEISHU_APP_ID / FEISHU_APP_SECRET 后启用。
  FEISHU_APP_ID="${FEISHU_APP_ID:-}"
  FEISHU_APP_SECRET="${FEISHU_APP_SECRET:-}"

  # 清单下载归档（可选）：bucket 为空即关闭。非密钥项写入 ConfigMap
  # dataflux-manifest-s3，凭证写入 Secret dataflux-secrets。
  MANIFEST_S3_BUCKET="${MANIFEST_S3_BUCKET:-}"
  MANIFEST_S3_ENDPOINT="${MANIFEST_S3_ENDPOINT:-}"
  MANIFEST_S3_PUBLIC_BASE_URL="${MANIFEST_S3_PUBLIC_BASE_URL:-}"
  MANIFEST_S3_REGION="${MANIFEST_S3_REGION:-us-east-1}"
  MANIFEST_S3_PREFIX="${MANIFEST_S3_PREFIX:-dataflux/manifests}"
  MANIFEST_S3_ACCESS_KEY="${MANIFEST_S3_ACCESS_KEY:-}"
  MANIFEST_S3_SECRET_KEY="${MANIFEST_S3_SECRET_KEY:-}"
  # 默认 public-read，与服务端 DATAFLUX_MANIFEST_S3_ACL 的默认值一致。单横线是
  # 故意的：未定义才取默认值，显式空串（依赖 bucket policy）必须原样保留。
  MANIFEST_S3_ACL="${MANIFEST_S3_ACL-public-read}"
  MANIFEST_S3_FORCE_PATH_STYLE="${MANIFEST_S3_FORCE_PATH_STYLE:-true}"
  if [[ -n "${MANIFEST_S3_BUCKET}" ]]; then
    : "${MANIFEST_S3_PUBLIC_BASE_URL:?MANIFEST_S3_PUBLIC_BASE_URL 必须与 MANIFEST_S3_BUCKET 同时设置}"
    if [[ -n "${MANIFEST_S3_ENDPOINT}" ]]; then
      [[ "${MANIFEST_S3_ENDPOINT}" =~ ^https?://[^/]+ ]] || \
        die "MANIFEST_S3_ENDPOINT 必须是 http(s) URL"
    fi
    [[ "${MANIFEST_S3_PUBLIC_BASE_URL}" =~ ^https?://[^/]+ ]] || \
      die "MANIFEST_S3_PUBLIC_BASE_URL 必须是 http(s) URL"
    [[ "${MANIFEST_S3_FORCE_PATH_STYLE}" == "true" || "${MANIFEST_S3_FORCE_PATH_STYLE}" == "false" ]] || \
      die "MANIFEST_S3_FORCE_PATH_STYLE 只能为 true 或 false"
    if [[ -n "${MANIFEST_S3_ACCESS_KEY}" || -n "${MANIFEST_S3_SECRET_KEY}" ]]; then
      [[ -n "${MANIFEST_S3_ACCESS_KEY}" && -n "${MANIFEST_S3_SECRET_KEY}" ]] || \
        die "MANIFEST_S3_ACCESS_KEY 与 MANIFEST_S3_SECRET_KEY 必须同时设置"
    fi
  fi

  # 部署计划
  section "部署计划 [k8s 模式]"
  echo -e "  Namespace  : ${BOLD}${NAMESPACE}${RESET}"
  echo -e "  Server     : ${BOLD}${SERVER_IMAGE}${RESET}"
  echo -e "  Migrate    : ${BOLD}${MIGRATE_IMAGE}${RESET}"
  echo -e "  Agent      : ${BOLD}${AGENT_IMAGE}${RESET}"
  echo -e "  Build      : ${BOLD}${BUILD}${RESET}"
  echo -e "  rclone 节点: ${BOLD}${RCLONE_NODES:-'(手动标记)'}${RESET}"
  echo -e "  清单下载   : ${BOLD}${MANIFEST_S3_BUCKET:-'(关闭)'}${RESET}"

  # 前置检查
  section "前置检查"
  command -v kubectl &>/dev/null || die "未找到 kubectl"
  ok "kubectl $(kubectl version --client 2>/dev/null | head -1)"
  if [[ "${BUILD}" == "true" ]]; then
    command -v docker &>/dev/null || die "未找到 docker（--build 时需要）"
    ok "docker $(docker version --format '{{.Client.Version}}' 2>/dev/null)"
  fi
  kubectl cluster-info &>/dev/null || die "无法连接 Kubernetes 集群（检查 KUBECONFIG）"
  ok "kubectl 集群: $(kubectl config current-context)"

  # 构建推送镜像
  if [[ "${BUILD}" == "true" ]]; then
    section "构建并推送三个组件镜像"
    make -C "${PROJECT_ROOT}" image-and-push \
      IMAGE_PREFIX="${IMAGE_PREFIX}" \
      SERVER_IMAGE_NAME="${SERVER_IMAGE_NAME}" \
      MIGRATE_IMAGE_NAME="${MIGRATE_IMAGE_NAME}" \
      AGENT_IMAGE_NAME="${AGENT_IMAGE_NAME}" \
      VERSION="${IMAGE_TAG}" \
      PLATFORM="linux/amd64"
    ok "Server、Migrate 和 Agent 镜像已构建并推送"
  else
    info "跳过镜像构建（BUILD=false）"
  fi

  # 应用清单
  section "Namespace"
  sed "s/^  name: dataflux$/  name: ${NAMESPACE}/" "${K8S_DIR}/00-namespace.yaml" | kubectl apply -f -
  ok "Namespace '${NAMESPACE}'"

  section "Secrets"
  kubectl create secret generic dataflux-secrets \
    --namespace="${NAMESPACE}" \
    --from-literal=pg-dsn="${PG_DSN}" \
    --from-literal=redis-addr="${REDIS_ADDR}" \
    --from-literal=redis-pass="${REDIS_PASS:-}" \
    --from-literal=redis-db="${REDIS_DB}" \
    --from-literal=iam-client-id="${IAM_CLIENT_ID}" \
    --from-literal=iam-client-secret="${IAM_CLIENT_SECRET}" \
    --from-literal=feishu-app-id="${FEISHU_APP_ID:-}" \
    --from-literal=feishu-app-secret="${FEISHU_APP_SECRET:-}" \
    --from-literal=rclone-user="${RCLONE_USER:-dataflux}" \
    --from-literal=rclone-pass="${RCLONE_PASS}" \
    --from-literal=manifest-s3-access-key="${MANIFEST_S3_ACCESS_KEY}" \
    --from-literal=manifest-s3-secret-key="${MANIFEST_S3_SECRET_KEY}" \
    --dry-run=client -o yaml | kubectl apply -f -
  ok "Secret 'dataflux-secrets'"

  section "ConfigMaps"
  render_manifest 02-configmap.yaml | kubectl apply -f -
  kubectl create configmap dataflux-iam --namespace="${NAMESPACE}" \
    --from-literal=DATAFLUX_IAM_ISSUER="${IAM_ISSUER:-}" \
    --from-literal=DATAFLUX_IAM_TENANT_NAME="${IAM_TENANT_NAME:-}" \
    --from-literal=DATAFLUX_IAM_TENANT_ID="${IAM_TENANT_ID:-}" \
    --from-literal=DATAFLUX_IAM_REDIRECT_URL="${IAM_REDIRECT_URL:-}" \
    --from-literal=DATAFLUX_IAM_POST_LOGOUT_REDIRECT_URL="${IAM_POST_LOGOUT_REDIRECT_URL:-}" \
    --from-literal=DATAFLUX_IAM_RESOURCE_SERVICE="${IAM_RESOURCE_SERVICE:-}" \
    --dry-run=client -o yaml | kubectl apply -f -
  ok "dataflux-config"
  # 非密钥项单独放一个 ConfigMap，由 deploy/.env 驱动；acl 始终写入，
  # 空串表示不发 ACL 头（依赖 bucket policy）。
  kubectl create configmap dataflux-manifest-s3 \
    --namespace="${NAMESPACE}" \
    --from-literal=endpoint="${MANIFEST_S3_ENDPOINT}" \
    --from-literal=region="${MANIFEST_S3_REGION}" \
    --from-literal=bucket="${MANIFEST_S3_BUCKET}" \
    --from-literal=prefix="${MANIFEST_S3_PREFIX}" \
    --from-literal=public-base-url="${MANIFEST_S3_PUBLIC_BASE_URL}" \
    --from-literal=acl="${MANIFEST_S3_ACL}" \
    --from-literal=force-path-style="${MANIFEST_S3_FORCE_PATH_STYLE}" \
    --dry-run=client -o yaml | kubectl apply -f -
  ok "dataflux-manifest-s3 (bucket=${MANIFEST_S3_BUCKET:-关闭})"

  section "PostgreSQL Migration"
  MIGRATION_JOB_STATE="$(kubectl get job dataflux-db \
    --namespace="${NAMESPACE}" --ignore-not-found \
    -o 'jsonpath={.metadata.name}{"|"}{.status.conditions[?(@.type=="Complete")].status}{"|"}{.metadata.deletionTimestamp}')"
  if [[ -n "${MIGRATION_JOB_STATE}" ]]; then
    if [[ "${MIGRATION_JOB_STATE}" != "dataflux-db|True|" ]]; then
      warn "已有迁移 Job 未成功完成或正在删除，已保留原 Job，不部署 Server。"
      info "检查状态: kubectl get job dataflux-db --namespace=${NAMESPACE} -o yaml"
      info "检查日志: kubectl logs job/dataflux-db --namespace=${NAMESPACE} --all-containers=true"
      die "运行中请等待完成后重跑；失败请先检查并修复 dirty migration / 无效索引，再手动删除 Job。"
    fi
    kubectl delete job dataflux-db --namespace="${NAMESPACE}" --wait=true
  fi
  render_manifest 03-migrate.yaml | kubectl apply -f -
  if ! wait_for_migration; then
    kubectl logs job/dataflux-db --namespace="${NAMESPACE}" --all-containers=true || true
    info "检查状态: kubectl get job dataflux-db --namespace=${NAMESPACE} -o yaml"
    die "PostgreSQL migration 等待超时或失败，已保留 Job，不部署 Server。运行中请等待完成后重跑；失败请先检查并修复 dirty migration / 无效索引。"
  fi
  ok "PostgreSQL schema migration 完成"

  section "DataFlux Deployment & Service"
  render_manifest 03-dataflux.yaml | kubectl apply -f -
  ok "Deployment 'dataflux' (replicas=2, podAntiAffinity)"
  ok "Services 'dataflux' (8080/9090), 'dataflux-agent-grpc' (9090), and internal 'dataflux-metrics' (9091)"

  section "rclone DaemonSet"
  render_manifest 04-rclone.yaml | kubectl apply -f -
  ok "DaemonSet 'rclone-worker'"

  if [[ -n "${RCLONE_NODES}" ]]; then
    section "标记 rclone 节点"
    IFS=',' read -ra NODE_LIST <<< "${RCLONE_NODES}"
    for node in "${NODE_LIST[@]}"; do
      node="$(echo "${node}" | xargs)"
      kubectl label node "${node}" "dataflux.io/rclone=true" --overwrite
      ok "已标记: ${node}"
    done
  else
    warn "RCLONE_NODES 未设置，rclone pod 不会启动，需手动标记节点"
  fi

  section "等待 Rollout"
  # The standby intentionally fails readiness, so the standard rollout status
  # (which waits for both replicas to be Ready) can never complete. Verify that
  # both new replicas exist, then that the elected primary is the sole Ready Pod.
  kubectl wait --for=jsonpath='{.status.updatedReplicas}'=2 deployment/dataflux \
    --namespace="${NAMESPACE}" --timeout=180s
  kubectl wait --for=jsonpath='{.status.readyReplicas}'=1 deployment/dataflux \
    --namespace="${NAMESPACE}" --timeout=180s
  ok "DataFlux 新副本已更新，主 Pod 已就绪"
  if [[ -n "${RCLONE_NODES}" ]]; then
    kubectl rollout status daemonset/rclone-worker --namespace="${NAMESPACE}" --timeout=180s
    ok "rclone DaemonSet 就绪"
  fi

  section "摘要 [k8s 模式]"
  kubectl get pods,svc -n "${NAMESPACE}" -o wide
  CP_IP=$(kubectl get svc dataflux -n "${NAMESPACE}" -o jsonpath='{.spec.clusterIP}' 2>/dev/null || echo "<pending>")
  echo ""
  echo -e "${GREEN}${BOLD}✓ DataFlux 部署成功！${RESET}"
  echo -e "  控制台:   ${BOLD}http://${CP_IP}:8080${RESET}"
  echo -e "  日志:     ${CYAN}kubectl logs -n ${NAMESPACE} -l app=dataflux -f${RESET}"
  echo -e "  回滚:     ${CYAN}kubectl rollout undo deployment/dataflux -n ${NAMESPACE}${RESET}"
  echo -e "  卸载:     ${CYAN}./deploy/down.sh --mode=k8s --namespace=${NAMESPACE}${RESET}"
  echo ""
  exit 0
fi

die "未知模式: ${MODE}，请使用 --mode=local 或 --mode=k8s"
