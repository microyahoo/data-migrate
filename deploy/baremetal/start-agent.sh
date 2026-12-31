#!/usr/bin/env bash
set -euo pipefail

SYSTEMCTL_BIN="${SYSTEMCTL_BIN:-systemctl}"
CURL_BIN="${CURL_BIN:-curl}"
JOURNALCTL_BIN="${JOURNALCTL_BIN:-journalctl}"
SERVICE_NAME="${DATAFLUX_AGENT_SERVICE_NAME:-dataflux-agent.service}"
ADMIN_URL="${DATAFLUX_AGENT_ADMIN_URL:-http://127.0.0.1:9081}"
HEALTH_TIMEOUT_SECONDS="${DATAFLUX_AGENT_HEALTH_TIMEOUT_SECONDS:-30}"
READY_TIMEOUT_SECONDS="${DATAFLUX_AGENT_READY_TIMEOUT_SECONDS:-60}"

if [[ "${EUID}" -ne 0 ]]; then
  echo "error: start-agent.sh must run as root" >&2
  exit 1
fi

show_diagnostics() {
  "${SYSTEMCTL_BIN}" --no-pager --full status "${SERVICE_NAME}" >&2 || true
  "${JOURNALCTL_BIN}" --no-pager -u "${SERVICE_NAME}" -n 40 >&2 || true
}

wait_for_endpoint() {
  local path="$1"
  local timeout="$2"
  local description="$3"
  local elapsed=0
  while (( elapsed < timeout )); do
    if "${CURL_BIN}" -fsS --max-time 2 "${ADMIN_URL}${path}" >/dev/null 2>&1; then
      echo "DataFlux Agent ${description}"
      return 0
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
  echo "error: DataFlux Agent did not become ${description} within ${timeout}s" >&2
  show_diagnostics
  return 1
}

"${SYSTEMCTL_BIN}" daemon-reload
# An upgrade replaces the binaries while the service keeps running, so restart
# an already-active service to pick up the new version; enable --now only
# starts it and would leave the old process in place.
if "${SYSTEMCTL_BIN}" is-active --quiet "${SERVICE_NAME}"; then
  "${SYSTEMCTL_BIN}" restart "${SERVICE_NAME}"
else
  "${SYSTEMCTL_BIN}" enable --now "${SERVICE_NAME}"
fi
wait_for_endpoint "/healthz" "${HEALTH_TIMEOUT_SECONDS}" "healthy"
wait_for_endpoint "/readyz" "${READY_TIMEOUT_SECONDS}" "connected to Server"
