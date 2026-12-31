#!/usr/bin/env bash

DMCTL_TARGETS=(linux-amd64 linux-arm64 darwin-amd64 darwin-arm64 windows-amd64.exe)
DMCTL_PACKAGE_FILES=(commit version source-state install.sh install.ps1)
for dmctl_target in "${DMCTL_TARGETS[@]}"; do
  DMCTL_PACKAGE_FILES+=("dmctl-$dmctl_target" "dmctl-$dmctl_target.sha256")
done
DMCTL_RELEASE_FILES=("${DMCTL_PACKAGE_FILES[@]}" SHA256SUMS)

dmctl_checksum() {
  if command -v sha256sum >/dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi
}

dmctl_manifest() {
  local file
  for file in "${DMCTL_PACKAGE_FILES[@]}"; do dmctl_checksum "$file"; done
}

dmctl_verify_package() (
  [[ -d $1 && ! -L $1 ]] || { echo 'invalid package directory' >&2; exit 2; }
  cd "$1"
  for file in "${DMCTL_RELEASE_FILES[@]}"; do
    [[ -f $file && ! -L $file ]] || { echo "missing or unsafe package file: $file" >&2; exit 1; }
  done
  [[ $(wc -c < version) -le 65 && $(wc -c < commit) -le 65 && $(wc -c < source-state) -le 6 ]]
  [[ $(cat version) == "$VERSION" && $(cat commit) =~ ^[a-f0-9]{40}([a-f0-9]{24})?$ ]]
  [[ $(cat source-state) == clean || $(cat source-state) == dirty ]]
  for target in "${DMCTL_TARGETS[@]}"; do
    cmp -s "dmctl-$target.sha256" <(dmctl_checksum "dmctl-$target") || { echo "checksum mismatch: dmctl-$target" >&2; exit 1; }
  done
  cmp -s SHA256SUMS <(dmctl_manifest) || { echo 'package manifest mismatch' >&2; exit 1; }
)
