#!/usr/bin/env bash
set -euo pipefail

# Download a self-contained bare-metal Agent bundle for offline deployment.
# Defaults to the latest published version. Set DATAFLUX_AGENT_VERSION to pin
# a specific release. The bundle, SHA-256 file, and installer are written into
# DATAFLUX_AGENT_DOWNLOAD_DIR (default: ./dataflux-agent-offline).
ARTIFACT_BASE_URL="${DATAFLUX_AGENT_ARTIFACT_BASE_URL:-https://downloads.example.com/dataflux-agent/agent}"
VERSION="${DATAFLUX_AGENT_VERSION:-}"
OUTPUT_DIR="${DATAFLUX_AGENT_DOWNLOAD_DIR:-dataflux-agent-offline}"
CURL_BIN="${CURL_BIN:-curl}"

ARCHIVE_NAME="dataflux-agent-linux-amd64.tar.gz"

fail() {
  echo "error: $*" >&2
  exit 1
}

command -v "${CURL_BIN}" >/dev/null 2>&1 || fail "required command not found: ${CURL_BIN}"

if [[ -z "${VERSION}" ]]; then
  echo "Resolving latest DataFlux Agent version..."
  VERSION="$("${CURL_BIN}" -fsSL --retry 3 "${ARTIFACT_BASE_URL}/latest/VERSION")"
fi
[[ "${VERSION}" =~ ^[A-Za-z0-9._-]+$ ]] || fail "invalid release version: ${VERSION}"

mkdir -p "${OUTPUT_DIR}"
release_url="${ARTIFACT_BASE_URL}/releases/${VERSION}"

echo "Downloading DataFlux Agent ${VERSION} to ${OUTPUT_DIR}..."
"${CURL_BIN}" -fsSL --retry 3 -o "${OUTPUT_DIR}/${ARCHIVE_NAME}" "${release_url}/${ARCHIVE_NAME}"
"${CURL_BIN}" -fsSL --retry 3 -o "${OUTPUT_DIR}/${ARCHIVE_NAME}.sha256" "${release_url}/${ARCHIVE_NAME}.sha256"
"${CURL_BIN}" -fsSL --retry 3 -o "${OUTPUT_DIR}/install-agent.sh" "${ARTIFACT_BASE_URL}/install-agent.sh"
"${CURL_BIN}" -fsSL --retry 3 -o "${OUTPUT_DIR}/uninstall-agent.sh" "${ARTIFACT_BASE_URL}/uninstall-agent.sh"

(
  cd "${OUTPUT_DIR}"
  sha256sum -c "${ARCHIVE_NAME}.sha256"
)
chmod +x "${OUTPUT_DIR}/install-agent.sh"
chmod +x "${OUTPUT_DIR}/uninstall-agent.sh"

echo "Downloaded DataFlux Agent ${VERSION} to ${OUTPUT_DIR}/"
echo "Copy this directory to the offline host and run ./install-agent.sh with"
echo "DATAFLUX_AGENT_ARCHIVE pointing at ${ARCHIVE_NAME}."
