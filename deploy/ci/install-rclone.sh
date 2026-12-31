#!/usr/bin/env bash
set -euo pipefail

project_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
version="${RCLONE_VERSION:-1.74.4}"
sha256="${RCLONE_SHA256:-fe435e0c36228e7c2f116a8701f01127bb1f694005fc11d1f27186c8bca4115d}"
output="${RCLONE_OUTPUT:-${project_root}/.tools/rclone}"

if [[ -x "${output}" ]] && env -u RCLONE_VERSION -u RCLONE_OUTPUT -u RCLONE_SHA256 \
  "${output}" version | head -1 | grep -Fxq "rclone v${version}"; then
  exit 0
fi
for command in curl sha256sum install; do
  command -v "${command}" >/dev/null 2>&1 || { echo "required command not found: ${command}" >&2; exit 1; }
done
extract_zip() {
  if command -v unzip >/dev/null 2>&1; then
    unzip -q "$1" -d "$2"
  elif command -v python3 >/dev/null 2>&1; then
    python3 -m zipfile -e "$1" "$2"
  else
    echo "required command not found: unzip or python3" >&2
    return 1
  fi
}

temporary_directory="$(mktemp -d)"
trap 'rm -rf "${temporary_directory}"' EXIT
archive="${temporary_directory}/rclone.zip"
curl -fL --retry 3 --output "${archive}" \
  "https://downloads.rclone.org/v${version}/rclone-v${version}-linux-amd64.zip"
printf '%s  %s\n' "${sha256}" "${archive}" | sha256sum -c -
extract_zip "${archive}" "${temporary_directory}"
install -d -m 0755 "$(dirname "${output}")"
install -m 0755 "${temporary_directory}/rclone-v${version}-linux-amd64/rclone" "${output}"
