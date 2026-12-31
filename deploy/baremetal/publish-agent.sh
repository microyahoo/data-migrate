#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
VERSION="${VERSION:-$(git -C "${PROJECT_ROOT}" describe --tags --exact-match HEAD 2>/dev/null || git -C "${PROJECT_ROOT}" rev-parse --short=12 HEAD)}"
RCLONE_VERSION="${DATAFLUX_RCLONE_VERSION:-1.74.4}"
WEBFILE_NAMESPACE="${WEBFILE_NAMESPACE:-dataflux-agent}"
WEBFILE_BIN="${WEBFILE_BIN:-webfile}"
WEBFILE_RETRIES="${WEBFILE_RETRIES:-3}"
ALLOW_DIRTY="${ALLOW_DIRTY:-0}"
OUTPUT_DIR="${OUTPUT_DIR:-${PROJECT_ROOT}/dist/agent/${VERSION}}"

fail() {
  echo "error: $*" >&2
  exit 1
}

[[ "${VERSION}" =~ ^[A-Za-z0-9._-]+$ ]] || fail "invalid VERSION: ${VERSION}"
[[ "${WEBFILE_NAMESPACE}" =~ ^[A-Za-z][A-Za-z0-9_-]*$ ]] || fail "invalid WEBFILE_NAMESPACE: ${WEBFILE_NAMESPACE}"
[[ "${WEBFILE_RETRIES}" =~ ^[1-9][0-9]*$ ]] && (( WEBFILE_RETRIES <= 10 )) || fail "WEBFILE_RETRIES must be between 1 and 10"
command -v "${WEBFILE_BIN}" >/dev/null 2>&1 || fail "webfile CLI not found: ${WEBFILE_BIN}"

run_webfile() {
  local attempt=1
  while ! "${WEBFILE_BIN}" "$@"; do
    if (( attempt >= WEBFILE_RETRIES )); then
      return 1
    fi
    echo "Webfile command failed; retrying ($((attempt + 1))/${WEBFILE_RETRIES})..." >&2
    sleep "$((attempt * 2))"
    attempt=$((attempt + 1))
  done
}

if [[ "${ALLOW_DIRTY}" != "1" ]] && [[ -n "$(git -C "${PROJECT_ROOT}" status --porcelain --untracked-files=normal)" ]]; then
  fail "Git worktree is dirty; commit changes first or explicitly set ALLOW_DIRTY=1"
fi

run_webfile namespace exist "${WEBFILE_NAMESPACE}" --format json >/dev/null || \
  fail "Webfile namespace is unavailable: ${WEBFILE_NAMESPACE}"

VERSION="${VERSION}" DATAFLUX_RCLONE_VERSION="${RCLONE_VERSION}" OUTPUT_DIR="${OUTPUT_DIR}" \
  "${SCRIPT_DIR}/package-agent.sh"

archive="${OUTPUT_DIR}/dataflux-agent-linux-amd64.tar.gz"
checksum="${archive}.sha256"
[[ -f "${archive}" && -f "${checksum}" ]] || fail "release artifacts are incomplete"
(
  cd "${OUTPUT_DIR}"
  sha256sum -c "$(basename "${checksum}")"
)

temporary_directory="$(mktemp -d)"
trap 'rm -rf "${temporary_directory}"' EXIT
tar -C "${temporary_directory}" -xzf "${archive}"
"${temporary_directory}/dataflux-agent" --config /dev/null --version | grep -Fxq "dataflux-agent ${VERSION}" || \
  fail "Agent version verification failed"
"${temporary_directory}/rclone" version | head -1 | grep -Fxq "rclone v${RCLONE_VERSION}" || \
  fail "rclone version verification failed"
printf '%s\n' "${VERSION}" >"${temporary_directory}/VERSION"

release_directory="/agent/releases/${VERSION}/"
latest_directory="/agent/latest/"
root_directory="/agent/"
run_webfile file mkdir "${WEBFILE_NAMESPACE}:${release_directory}" -p >/dev/null
run_webfile file mkdir "${WEBFILE_NAMESPACE}:${latest_directory}" -p >/dev/null

run_webfile file upload "${archive}" "${WEBFILE_NAMESPACE}:${release_directory}" --override
run_webfile file upload "${checksum}" "${WEBFILE_NAMESPACE}:${release_directory}" --override
run_webfile file upload "${SCRIPT_DIR}/install-agent.sh" "${WEBFILE_NAMESPACE}:${root_directory}" --override
run_webfile file upload "${SCRIPT_DIR}/uninstall-agent.sh" "${WEBFILE_NAMESPACE}:${root_directory}" --override
run_webfile file upload "${SCRIPT_DIR}/download-agent-offline.sh" "${WEBFILE_NAMESPACE}:${root_directory}" --override
run_webfile file upload "${SCRIPT_DIR}/start-agent.sh" "${WEBFILE_NAMESPACE}:${root_directory}" --override
run_webfile file upload "${SCRIPT_DIR}/dataflux-agent.service" "${WEBFILE_NAMESPACE}:${root_directory}" --override
run_webfile file upload "${SCRIPT_DIR}/agent.toml.example" "${WEBFILE_NAMESPACE}:${root_directory}" --override

# Update the release pointer last so installers never observe an incomplete release.
run_webfile file upload "${temporary_directory}/VERSION" "${WEBFILE_NAMESPACE}:${latest_directory}" --override

echo
echo "Published DataFlux Agent ${VERSION} with rclone v${RCLONE_VERSION}."
run_webfile server url "${WEBFILE_NAMESPACE}" "/agent/install-agent.sh"
run_webfile server url "${WEBFILE_NAMESPACE}" "/agent/releases/${VERSION}/$(basename "${archive}")"
