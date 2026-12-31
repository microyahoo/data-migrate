#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
source scripts/dmctl/common.sh
: "${DMCTL_WEBFILE_NAMESPACE:=dmctl}"
[[ $DMCTL_WEBFILE_NAMESPACE =~ ^[A-Za-z][A-Za-z0-9_-]*$ ]]
[[ ${VERSION:-} =~ ^[A-Za-z0-9][A-Za-z0-9._+-]{0,63}$ && $VERSION != local ]] || { echo 'invalid VERSION: use 1-64 letters, digits, dots, underscores, plus signs or hyphens; local is reserved' >&2; exit 2; }
: "${DMCTL_RELEASE_BASE:=https://downloads.example.com/$DMCTL_WEBFILE_NAMESPACE/prod}"
[[ $DMCTL_RELEASE_BASE =~ ^https://[^/?#@[:space:]]+/[^?#[:space:]]*$ && ${DMCTL_RELEASE_BASE%/} == */prod ]]
for command in webfile curl jq; do command -v "$command" >/dev/null || { echo "required command: $command" >&2; exit 2; }; done
stable_release=false
if [[ $VERSION =~ ^v[0-9]+\.[0-9]+\.[0-9]+(\+[A-Za-z0-9.-]+)?$ ]]; then stable_release=true; fi
source_status=$(git status --porcelain --untracked-files=normal)
if [[ $stable_release == true && -n $source_status ]]; then
  echo 'official release requires a clean source checkout; use a temporary VERSION for uncommitted changes' >&2
  exit 2
fi
reused_package=true
if [[ ! -e dist/dmctl/$VERSION && ! -L dist/dmctl/$VERSION ]]; then
  VERSION="$VERSION" bash scripts/dmctl/build.sh package
  reused_package=false
fi
dmctl_verify_package "dist/dmctl/$VERSION"
source_status=$(git status --porcelain --untracked-files=normal)
package_source_state=$(cat "dist/dmctl/$VERSION/source-state")
if [[ $stable_release == true && ( $package_source_state != clean || -n $source_status ) ]]; then
  echo 'official release requires a clean source checkout and a clean-source package' >&2
  exit 2
fi
if [[ $reused_package == true && ( $package_source_state != clean || -n $source_status ) ]]; then
  echo 'cannot reuse a package with uncommitted source changes; choose a new temporary VERSION to rebuild current sources' >&2
  exit 2
fi
cd "dist/dmctl/$VERSION"
[[ $(cat version) == "$VERSION" && $(cat commit) == "$(git rev-parse HEAD)" ]]
remote="$DMCTL_WEBFILE_NAMESPACE:/prod"
exists=$(webfile --env prod file exist "$remote/$VERSION/" --format json)
exists=$(printf '%s' "$exists" | jq -er '.exist | if type == "boolean" then tostring else error("invalid existence response") end')
[[ $exists == false ]] || { echo 'release directory already exists; refusing to resume or overwrite it' >&2; exit 2; }
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT

verify_remote_file() {
  local file=$1 path=$2 size
  size=$(wc -c < "$file")
  if ! curl -q --proto '=https' --connect-timeout 10 --max-time 120 -fsS \
    "${DMCTL_RELEASE_BASE%/}/$path" -w '%{http_code}' | head -c "$((size + 4))" > "$stage/download"; then
    echo "remote verification failed: $path" >&2
    return 1
  fi
  cmp -s "$stage/download" <(cat "$file"; printf '200') || { echo "remote content or status mismatch: $path" >&2; return 1; }
}

webfile --env prod file mkdir "$remote" -p
webfile --env prod file mkdir "$remote/$VERSION"
for file in "${DMCTL_RELEASE_FILES[@]}"; do
  if ! webfile --env prod file upload "$file" "$remote/$VERSION/"; then
    echo 'release upload incomplete or unknown; this invocation has not updated latest; inspect the explicit version path before any manual retry' >&2
    exit 8
  fi
done
for file in "${DMCTL_RELEASE_FILES[@]}"; do verify_remote_file "$file" "$VERSION/$file"; done
if [[ $stable_release == false ]]; then
  printf 'published and verified temporary dmctl %s (latest unchanged)\n' "$VERSION"
  exit 0
fi
webfile --env prod file mkdir "$remote/latest" -p
for target in "${DMCTL_TARGETS[@]}"; do
  for file in "dmctl-$target" "dmctl-$target.sha256"; do
    if ! webfile --env prod file upload "$file" "$remote/latest/" --override; then
      echo "latest artifact update outcome unknown; do not retry automatically; inspect /prod/latest/$file" >&2
      exit 8
    fi
    if ! verify_remote_file "$file" "latest/$file"; then
      echo "latest artifact update could not be verified; do not retry automatically; inspect /prod/latest/$file" >&2
      exit 8
    fi
  done
done
sed 's/^package_version=.*$/package_version=/' install.sh > "$stage/install.sh"
awk '{ if ($0 ~ /^\$script:DmctlPackageVersion = /) print "$script:DmctlPackageVersion = \"\""; else print }' install.ps1 > "$stage/install.ps1"
for installer in install.sh install.ps1; do
  if ! webfile --env prod file upload "$stage/$installer" "$remote/latest/" --override; then
    echo "latest installer update outcome unknown; do not retry automatically; inspect /prod/latest/$installer" >&2
    exit 8
  fi
  if ! verify_remote_file "$stage/$installer" "latest/$installer"; then
    echo "latest installer update could not be verified; do not retry automatically; inspect /prod/latest/$installer" >&2
    exit 8
  fi
done
if ! webfile --env prod file upload version "$remote/latest/" --override; then
  echo 'latest update outcome unknown; do not retry automatically; inspect /prod/latest/version' >&2
  exit 8
fi
if ! verify_remote_file version latest/version; then
  echo 'latest update could not be verified; do not retry or roll back automatically' >&2
  exit 8
fi
printf 'published and verified dmctl %s\n' "$VERSION"
