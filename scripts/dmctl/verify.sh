#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
source scripts/dmctl/common.sh
[[ ${VERSION:-} =~ ^[a-zA-Z0-9][a-zA-Z0-9._+-]{0,63}$ && $VERSION != local ]]
dmctl_verify_package "dist/dmctl/$VERSION"
printf 'verified dmctl package: %s\n' "$VERSION"
