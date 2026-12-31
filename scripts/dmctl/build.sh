#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
source scripts/dmctl/common.sh
go_bin=${GO:-go}
version=${VERSION:-devel}
ldflags="-s -w -X github.com/microyahoo/dataflux/internal/dmctl.Version=$version"
case "${1:-}" in
  local) mkdir -p dist/dmctl/local; exec "$go_bin" build -trimpath -ldflags="$ldflags" -o "dist/dmctl/local/dmctl$("$go_bin" env GOEXE)" ./cmd/dmctl ;;
  package) ;;
  *) echo 'expected local or package' >&2; exit 2 ;;
esac
[[ ${VERSION:-} =~ ^[a-zA-Z0-9][a-zA-Z0-9._+-]{0,63}$ && $VERSION != local ]]
out="dist/dmctl/$VERSION"
mkdir -p dist/dmctl
lock="dist/dmctl/.$VERSION.lock"
mkdir "$lock" || { echo 'package build already locked; inspect the existing build before removing its lock' >&2; exit 1; }
stage=
trap '[[ -z $stage ]] || rm -rf -- "$stage"; rmdir -- "$lock"' EXIT
[[ ! -e $out && ! -L $out ]] || { echo "refusing to replace $out" >&2; exit 1; }
stage=$(mktemp -d dist/dmctl/.package.XXXXXXXX)
commit=$(git rev-parse HEAD)
source_state=clean
source_status=$(git status --porcelain --untracked-files=normal)
[[ -z $source_status ]] || source_state=dirty
for target in linux/amd64 linux/arm64 darwin/amd64 darwin/arm64 windows/amd64; do
  os=${target%/*}; arch=${target#*/}; file="dmctl-$os-$arch"; [[ $os != windows ]] || file+=.exe
  CGO_ENABLED=0 GOOS="$os" GOARCH="$arch" "$go_bin" build -trimpath -ldflags="$ldflags" -o "$stage/$file" ./cmd/dmctl
  (cd "$stage"; dmctl_checksum "$file") > "$stage/$file.sha256"
done
[[ $(git rev-parse HEAD) == "$commit" ]] || { echo 'commit changed during build' >&2; exit 1; }
source_status=$(git status --porcelain --untracked-files=normal)
[[ -z $source_status ]] || source_state=dirty
printf '%s\n' "$commit" > "$stage/commit"
printf '%s\n' "$VERSION" > "$stage/version"
printf '%s\n' "$source_state" > "$stage/source-state"
sed "s/^package_version=$/package_version=$VERSION/" scripts/dmctl/install.sh > "$stage/install.sh"
awk -v version="$VERSION" '{ if ($0 == "$script:DmctlPackageVersion = \"\"") print "$script:DmctlPackageVersion = \"" version "\""; else print }' scripts/dmctl/install.ps1 > "$stage/install.ps1"
(cd "$stage"; dmctl_manifest > SHA256SUMS)
dmctl_verify_package "$stage"
mv "$stage" "$out"
