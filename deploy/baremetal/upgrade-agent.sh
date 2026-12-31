# Entry point appended to install-independent.sh in the installed helper.
set -euo pipefail

root_path() { printf '%s' "$1"; }
fail() { echo "error: $*" >&2; exit 1; }

write_upgrade_result() {
  local tmp
  tmp="$(mktemp "${result}.XXXXXX")"
  printf '%s %s%s\n' "${VERSION}" "$1" "${include_rclone:+ ${include_rclone}}" >"${tmp}"
  sync "${tmp}"
  mv -fT -- "${tmp}" "${result}"
  sync "${results}"
}

read_upgrade_result() {
  local version state active recorded_rclone
  read -r version state recorded_rclone <"${result}"
  if [[ -n "${VERSION}" && "${VERSION}" != "${version}" ]]; then
    fail "request ID already belongs to version ${version}"
  fi
  if [[ "${action}" == start && "${include_rclone}" != "${recorded_rclone}" ]]; then
    fail "request ID already belongs to different upgrade options"
  fi
  if [[ "${state}" == running ]]; then
    active="$(systemctl is-active "${unit}")" || {
      case "${active}" in inactive|failed|unknown) ;; *) return 1 ;; esac
    }
    case "${active}" in
      active|activating|deactivating) ;;
      *)
        # The unit can commit its terminal receipt between the read and is-active.
        read -r version state recorded_rclone <"${result}"
        if [[ "${state}" == running ]]; then state=interrupted; fi
        ;;
    esac
  fi
  local included=false
  if [[ "${recorded_rclone}" == rclone ]]; then included=true; fi
  printf '{"request_id":"%s","target_version":"%s","status":"%s","include_rclone":%s}\n' "${request}" "${version}" "${state}" "${included}"
}

apply_pinned_upgrade() (
  local base="$1" archive=dataflux-agent-linux-amd64.tar.gz checksum expected actual
  local upgrade_rolled_back=0
  local temporary_directory DESTDIR= FORCE_CONFIG=0 UPGRADE_RCLONE=0 SYSTEMCTL_BIN=systemctl CURL_BIN=curl
  if [[ "${2:-}" == rclone ]]; then UPGRADE_RCLONE=1; fi
  temporary_directory="$(mktemp -d)"
  finish_upgrade_request() {
    local rc=$? state=failed
    trap - EXIT
    if (( rc == 0 )); then state=succeeded; elif (( upgrade_rolled_back )); then state=rolled_back; fi
    write_upgrade_result "${state}"
    rm -rf -- "${temporary_directory}"
    exit "${rc}"
  }
  trap finish_upgrade_request EXIT
  [[ "$base" == https://* && "$base" != *[[:space:]?#]* ]] || fail "an HTTPS artifact base URL is required"
  base="${base%/}/releases/${VERSION}"
  # Serialize remote requests during download. The installer itself serializes
  # binary replacement with manual upgrades and uninstall under its own lock.
  exec {runner_lock}>"$(root_path /run/lock/dataflux-agent-upgrade.lock)"
  flock -n "${runner_lock}" || fail "another Agent upgrade request is running"
  [[ "$(cat "${record}/phase")" == ready ]] || fail "independent Agent installation is not ready"
  local -a download=(curl -q -fsSL --proto '=https' --proto-redir '=https' --connect-timeout 10 --max-time 300 --retry 2 --retry-max-time 300)
  checksum="${temporary_directory}/checksum"
  "${download[@]}" --max-filesize 1024 -o "${checksum}" "${base}/${archive}.sha256"
  read -r expected _ <"${checksum}"
  [[ "${expected}" =~ ^[[:xdigit:]]{64}$ ]] || fail "invalid Agent archive checksum"
  "${download[@]}" --max-filesize 536870912 -o "${temporary_directory}/${archive}" "${base}/${archive}"
  actual="$(sha256sum <"${temporary_directory}/${archive}")"
  [[ "${actual%% *}" == "${expected,,}" ]] || fail "Agent archive checksum mismatch"
  # This runner owns replacement and rollback. The candidate helper takes over
  # future requests after the candidate Agent passes readiness.
  tar -xOzf "${temporary_directory}/${archive}" -- dataflux-agent >"${temporary_directory}/dataflux-agent"
  tar -xOzf "${temporary_directory}/${archive}" -- dataflux-agent-upgrade >"${temporary_directory}/dataflux-agent-upgrade"
  [[ -s "${temporary_directory}/dataflux-agent-upgrade" ]] || fail "empty upgrade helper in release"
  bash -n "${temporary_directory}/dataflux-agent-upgrade"
  if [[ "${UPGRADE_RCLONE}" == 1 ]]; then
    tar -xOzf "${temporary_directory}/${archive}" -- rclone >"${temporary_directory}/rclone"
  fi
  upgrade_independent_agent "${VERSION}"
)

upgrade_main() {
  local action="${1:-}" request="${2:-}" VERSION="${3:-}" unit record results result
  [[ "${request}" =~ ^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$ ]] || fail "a canonical request UUID is required"
  record="$(root_path /etc/dataflux/independent-install)"
  results="${record}/upgrade-results"
  result="${results}/${request}"
  unit="dataflux-agent-upgrade-${request}.service"
  if [[ "${action}" == status && $# == 2 ]]; then
    local read_lock
    [[ -d "${results}" ]] || fail "no upgrade request ${request}"
    exec {read_lock}<"${results}"
    flock -s "${read_lock}"
    [[ -f "${result}" ]] || fail "no upgrade request ${request}"
    read_upgrade_result
    return
  fi
  [[ "${VERSION}" =~ ^[a-zA-Z0-9][a-zA-Z0-9._+-]{0,127}$ ]] || fail "a release identifier is required"
  local include_rclone=""
  local -a rclone_args=()
  if [[ "${action}:$#" == start:4 || "${action}:$#" == apply:5 ]]; then
    [[ "${!#}" == rclone ]] || fail "expected optional rclone argument"
    include_rclone=rclone
    rclone_args=(rclone)
  fi
  case "${action}:$#" in
    start:3|start:4)
      [[ "$(cat "${record}/phase")" == ready ]] || fail "independent Agent installation is not ready"
      install -d -m 0700 "${results}"
      sync "${record}"
      local start_lock
      exec {start_lock}<"${results}"
      flock "${start_lock}"
      if [[ -f "${result}" ]]; then read_upgrade_result; return; fi
      find "${results}" -maxdepth 1 -type f -mtime +30 -delete
      write_upgrade_result running
      if ! systemd-run --unit="${unit}" --collect --property=Type=exec \
        /usr/local/sbin/dataflux-agent-upgrade apply "${request}" "${VERSION}" \
        "${DATAFLUX_AGENT_ARTIFACT_BASE_URL:-https://downloads.example.com/dataflux-agent/agent}" "${rclone_args[@]}"; then
        # The manager may already have accepted the job. Keep the intent so
        # replay can inspect the unit without starting the same request twice.
        fail "could not confirm systemd launch of ${unit}"
      fi
      ;;
    apply:4|apply:5)
      [[ "$(cat "${result}")" == "${VERSION} running${include_rclone:+ ${include_rclone}}" ]] || fail "no matching upgrade request"
      apply_pinned_upgrade "$4" "${rclone_args[@]}"
      ;;
    *) fail "usage: dataflux-agent-upgrade start REQUEST_UUID VERSION [rclone] | status REQUEST_UUID" ;;
  esac
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  [[ "${EUID}" == 0 ]] || fail "Agent upgrade helper must run as root"
  upgrade_main "$@"
fi
