#!/usr/bin/env bash
set -euo pipefail

ARTIFACT_BASE_URL="${DATAFLUX_AGENT_ARTIFACT_BASE_URL:-https://downloads.example.com/dataflux-agent/agent}"
VERSION="${DATAFLUX_AGENT_VERSION:-}"
# Offline installation: point at a bundle copied to the target host instead of
# downloading from Webfile. A checksum file is required. By default the
# installer looks for "<archive>.sha256" next to the archive.
AGENT_ARCHIVE="${DATAFLUX_AGENT_ARCHIVE:-}"
AGENT_CHECKSUM="${DATAFLUX_AGENT_CHECKSUM:-}"
SERVER_URL="${DATAFLUX_SERVER_GRPC_ADDR:-https://dataflux.example.com}"
WORKER_ID="${DATAFLUX_WORKER_ID:-$(hostname -s)}"
NODE_UID="${DATAFLUX_NODE_UID:-}"
REGION="${DATAFLUX_REGION:-}"
ADVERTISED_IP="${DATAFLUX_AGENT_ADVERTISED_IP:-}"
ADMIN_ADDR="${DATAFLUX_AGENT_ADMIN_ADDR:-127.0.0.1:9081}"
STATE_DIR="${DATAFLUX_AGENT_STATE_DIR:-/var/lib/dataflux-agent}"
WORKER_DIR="${DATAFLUX_AGENT_WORKER_DIR:-/var/lib/dataflux-work}"
RCLONE_BINARY="${RCLONE_BINARY:-/usr/local/lib/dataflux-agent/rclone}"
RCLONE_RC_ADDR="${RCLONE_RC_ADDR:-127.0.0.1:5572}"
upgrade_independent=0
reinstall_independent=0
UPGRADE_RCLONE="${DATAFLUX_AGENT_UPGRADE_RCLONE:-0}"
RCLONE_CONFIG_FILE="${RCLONE_CONFIG_FILE:-/var/lib/dataflux-rcd/rclone.conf}"
RCLONE_LOG_FILE="${RCLONE_LOG_FILE:-/var/log/dataflux-rcd/rclone.log}"
DESTDIR="${DESTDIR:-}"
FORCE_CONFIG="${DATAFLUX_AGENT_FORCE_CONFIG:-0}"
CURL_BIN="${CURL_BIN:-curl}"
SYSTEMCTL_BIN="${SYSTEMCTL_BIN:-systemctl}"
JOURNALCTL_BIN="${JOURNALCTL_BIN:-journalctl}"

ARCHIVE_NAME="dataflux-agent-linux-amd64.tar.gz"

root_path() {
  printf '%s%s' "${DESTDIR%/}" "$1"
}

fail() {
  echo "error: $*" >&2
  exit 1
}

validate_toml_string() {
  local value="$1" label="$2"
  case "${value}" in
    *'"'*|*'\'*|*$'\n'*) fail "${label} contains unsupported characters" ;;
  esac
}

verify_checksum() {
  local archive="$1" checksum_file="$2" expected actual
  [[ -f "${checksum_file}" ]] || fail "checksum file not found: ${checksum_file}"
  expected="$(awk 'NF && $1 !~ /^#/ {print $1; exit}' "${checksum_file}")"
  [[ "${expected}" =~ ^[0-9a-fA-F]{64}$ ]] || fail "invalid SHA-256 checksum in ${checksum_file}"
  actual="$(sha256sum "${archive}" | awk '{print $1}')"
  if [[ "${expected,,}" != "${actual,,}" ]]; then
    fail "checksum mismatch for ${archive}: expected ${expected,,}, got ${actual,,}"
  fi
}

[[ "${UPGRADE_RCLONE}" == 0 || "${UPGRADE_RCLONE}" == 1 ]] || fail "DATAFLUX_AGENT_UPGRADE_RCLONE must be 0 or 1"
for command in "${CURL_BIN}" sha256sum tar install; do
  command -v "${command}" >/dev/null 2>&1 || fail "required command not found: ${command}"
done
if [[ -e "$(root_path /etc/dataflux/independent-install/phase)" || -e "$(root_path /etc/systemd/system/dataflux-rcd.service)" || -e "$(root_path /etc/systemd/system/dataflux-agent.service.d/independent-rcd.conf)" ]] || grep -Eq '^[[:space:]]*independent[[:space:]]*=[[:space:]]*true' "$(root_path /etc/dataflux/agent.toml)" 2>/dev/null; then
  case "$(cat "$(root_path /etc/dataflux/independent-install/phase)" 2>/dev/null || true)" in
    ready) upgrade_independent=1 ;;
    uninstalled|reinstalling|reinstall-provisioned) reinstall_independent=1 ;;
    initializing|provisioned) ;;
    *) fail "independent rcd installation requires a drained maintenance window; preserving services and data" ;;
  esac
fi
if [[ -z "${DESTDIR}" && "${EUID}" -ne 0 ]]; then
  fail "install-agent.sh must run as root"
fi
if [[ -z "${DESTDIR}" ]]; then
  command -v "${SYSTEMCTL_BIN}" >/dev/null 2>&1 || fail "required command not found: ${SYSTEMCTL_BIN}"
fi
if [[ "$(uname -s)" != "Linux" || "$(uname -m)" != "x86_64" ]]; then
  fail "this release supports only linux/amd64"
fi
if (( ! upgrade_independent && ! reinstall_independent )); then
  case "${SERVER_URL}" in
    *'"'*|*'\'*|*$'\n'*) fail "DATAFLUX_SERVER_GRPC_ADDR contains unsupported characters" ;;
  esac
  [[ "${WORKER_ID}" =~ ^[A-Za-z0-9._:-]+$ ]] || fail "DATAFLUX_WORKER_ID contains unsupported characters"
  # Region is mandatory: it decides which filesystems this worker may serve.
  # An Agent without a region refuses to start, so validate up front instead
  # of letting systemd crash-loop the service.
  [[ "${REGION}" =~ ^[a-z0-9][a-z0-9._-]{0,63}$ ]] || fail "DATAFLUX_REGION must be set to a region known to the Server (lowercase letters, digits, dots, underscores, dashes; e.g. idc)"

  if [[ -z "${NODE_UID}" && -r /etc/machine-id ]]; then
    NODE_UID="$(tr -d '[:space:]' </etc/machine-id)"
  fi
  NODE_UID="${NODE_UID:-${WORKER_ID}}"
  [[ "${NODE_UID}" =~ ^[A-Za-z0-9._:-]+$ ]] || fail "DATAFLUX_NODE_UID contains unsupported characters"
  [[ "${ADVERTISED_IP}" =~ ^([A-Za-z0-9.:-]+)?$ ]] || fail "DATAFLUX_AGENT_ADVERTISED_IP contains unsupported characters"
  [[ "${ADMIN_ADDR}" =~ ^[A-Za-z0-9.:-]+$ ]] || fail "DATAFLUX_AGENT_ADMIN_ADDR contains unsupported characters"
  [[ -n "${STATE_DIR}" ]] || fail "DATAFLUX_AGENT_STATE_DIR resolved to an empty state directory"
  validate_toml_string "${STATE_DIR}" "DATAFLUX_AGENT_STATE_DIR"
  validate_toml_string "${WORKER_DIR}" "DATAFLUX_AGENT_WORKER_DIR"
  validate_toml_string "${RCLONE_BINARY}" "RCLONE_BINARY"
  [[ "${RCLONE_RC_ADDR}" =~ ^[A-Za-z0-9.:-]+$ ]] || fail "RCLONE_RC_ADDR contains unsupported characters"
  validate_toml_string "${RCLONE_CONFIG_FILE}" "RCLONE_CONFIG_FILE"
  validate_toml_string "${RCLONE_LOG_FILE}" "RCLONE_LOG_FILE"
fi

temporary_directory="$(mktemp -d)"
trap 'rm -rf "${temporary_directory}"' EXIT

if [[ -n "${AGENT_ARCHIVE}" ]]; then
  # Offline installation from a bundle copied to this host.
  VERSION="${VERSION:-offline}"
  [[ "${VERSION}" =~ ^[A-Za-z0-9._-]+$ ]] || fail "invalid release version: ${VERSION}"
  [[ -f "${AGENT_ARCHIVE}" ]] || fail "DATAFLUX_AGENT_ARCHIVE not found: ${AGENT_ARCHIVE}"
  if [[ -z "${AGENT_CHECKSUM}" && -f "${AGENT_ARCHIVE}.sha256" ]]; then
    AGENT_CHECKSUM="${AGENT_ARCHIVE}.sha256"
  fi
  if [[ -n "${AGENT_CHECKSUM}" ]]; then
    verify_checksum "${AGENT_ARCHIVE}" "${AGENT_CHECKSUM}"
  else
    fail "independent installation requires the release checksum file"
  fi
  cp "${AGENT_ARCHIVE}" "${temporary_directory}/${ARCHIVE_NAME}"
  echo "Using local DataFlux Agent archive ${AGENT_ARCHIVE} (${VERSION})..."
else
  if [[ -z "${VERSION}" ]]; then
    VERSION="$("${CURL_BIN}" -fsSL --retry 3 "${ARTIFACT_BASE_URL}/latest/VERSION")"
  fi
  [[ "${VERSION}" =~ ^[A-Za-z0-9._-]+$ ]] || fail "invalid release version: ${VERSION}"
  release_url="${ARTIFACT_BASE_URL}/releases/${VERSION}"
  echo "Downloading DataFlux Agent ${VERSION}..."
  "${CURL_BIN}" -fsSL --retry 3 -o "${temporary_directory}/${ARCHIVE_NAME}" "${release_url}/${ARCHIVE_NAME}"
  "${CURL_BIN}" -fsSL --retry 3 -o "${temporary_directory}/${ARCHIVE_NAME}.sha256" "${release_url}/${ARCHIVE_NAME}.sha256"
  (
    cd "${temporary_directory}"
    sha256sum -c "${ARCHIVE_NAME}.sha256"
  )
fi

tar -xzf "${temporary_directory}/${ARCHIVE_NAME}" -C "${temporary_directory}"

[[ -s "${temporary_directory}/install-independent.sh" ]] || fail "release lacks independent rcd installer"
source "${temporary_directory}/install-independent.sh"
if (( upgrade_independent )); then
  declare -F upgrade_independent_agent >/dev/null || fail "this release does not support Agent-only upgrade"
  upgrade_independent_agent
elif (( reinstall_independent )); then
  reinstall_independent_agent
else
  install_independent
fi
