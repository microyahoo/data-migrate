#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
VERSION="${VERSION:-$(git -C "${PROJECT_ROOT}" describe --tags --exact-match HEAD 2>/dev/null || git -C "${PROJECT_ROOT}" rev-parse --short=12 HEAD)}"
OUTPUT_DIR="${OUTPUT_DIR:-${PROJECT_ROOT}/dist/agent/${VERSION}}"
RCLONE_VERSION="${DATAFLUX_RCLONE_VERSION:-1.74.4}"
RCLONE_BINARY="${RCLONE_BINARY:-}"
CACHE_DIR="${CACHE_DIR:-${PROJECT_ROOT}/dist/cache}"
TOOLS_HTTP_SERVER="${TOOLS_HTTP_SERVER:-}"

[[ "${VERSION}" =~ ^[A-Za-z0-9._-]+$ ]] || { echo "invalid VERSION: ${VERSION}" >&2; exit 1; }
[[ "${RCLONE_VERSION}" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "invalid RCLONE_VERSION: ${RCLONE_VERSION}" >&2; exit 1; }

temporary_directory="$(mktemp -d)"
trap 'rm -rf "${temporary_directory}"' EXIT

matches_release_version() {
  local version
  version="$("$1" version)" && [[ "${version%%$'\n'*}" == "rclone v${RCLONE_VERSION}" ]]
}

if [[ -z "${RCLONE_BINARY}" ]]; then
  command -v curl >/dev/null 2>&1 || { echo "required command not found: curl" >&2; exit 1; }
  mkdir -p "${CACHE_DIR}"
  rclone_binary="${CACHE_DIR}/rclone-${RCLONE_VERSION}-linux-amd64"
  if [[ ! -f "${rclone_binary}" ]] || ! matches_release_version "${rclone_binary}" 2>/dev/null; then
    rm -f "${rclone_binary}"
    echo "Downloading rclone@${RCLONE_VERSION} from ${TOOLS_HTTP_SERVER}..." >&2
    if [[ -n "${TOOLS_HTTP_SERVER}" ]] && curl -fsSL "${TOOLS_HTTP_SERVER}/rclone-${RCLONE_VERSION}-linux-amd64" -o "${rclone_binary}"; then
      chmod +x "${rclone_binary}"
    else
      echo "Failed to download from HTTP server, falling back to install script..." >&2
      RCLONE_VERSION="${RCLONE_VERSION}" RCLONE_OUTPUT="${rclone_binary}" "${SCRIPT_DIR}/../ci/install-rclone.sh"
    fi
  fi
  RCLONE_BINARY="${rclone_binary}"
  [[ -f "${RCLONE_BINARY}" ]] || { echo "rclone binary not found: ${RCLONE_BINARY}" >&2; exit 1; }
  chmod 0755 "${RCLONE_BINARY}"
fi

[[ -x "${RCLONE_BINARY}" ]] || { echo "rclone binary not found: ${RCLONE_BINARY}" >&2; exit 1; }
matches_release_version "${RCLONE_BINARY}" || {
  echo "release requires rclone v${RCLONE_VERSION}" >&2
  exit 1
}

mkdir -p "${OUTPUT_DIR}"
bundle_directory="${temporary_directory}/bundle"
mkdir -p "${bundle_directory}"
cd "${PROJECT_ROOT}"
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build \
  -trimpath -ldflags="-s -w -X main.buildVersion=${VERSION}" \
  -o "${bundle_directory}/dataflux-agent" ./cmd/agent
install -m 0755 "${RCLONE_BINARY}" "${bundle_directory}/rclone"
install -m 0755 "${SCRIPT_DIR}/start-agent.sh" "${bundle_directory}/start-agent.sh"
install -m 0644 "${SCRIPT_DIR}/dataflux-agent.service" "${bundle_directory}/dataflux-agent.service"

install -m 0644 "${SCRIPT_DIR}/dataflux-rcd.service" "${SCRIPT_DIR}/independent-rcd.conf" "${SCRIPT_DIR}/install-independent.sh" "${bundle_directory}/"

# Package the detached runner with the same upgrade/rollback code as the installer.
cat "${SCRIPT_DIR}/install-independent.sh" "${SCRIPT_DIR}/upgrade-agent.sh" >"${bundle_directory}/dataflux-agent-upgrade"
chmod 0755 "${bundle_directory}/dataflux-agent-upgrade"

archive="${OUTPUT_DIR}/dataflux-agent-linux-amd64.tar.gz"
tar -C "${bundle_directory}" -czf "${archive}" \
  dataflux-agent dataflux-agent-upgrade rclone start-agent.sh dataflux-agent.service dataflux-rcd.service independent-rcd.conf install-independent.sh
(
  cd "${OUTPUT_DIR}"
  sha256sum "$(basename "${archive}")" >"$(basename "${archive}").sha256"
)
echo "${archive}"
