#!/usr/bin/env bash
set -euo pipefail

DESTDIR="${DESTDIR:-}"
PURGE="${DATAFLUX_AGENT_PURGE:-0}"
SYSTEMCTL_BIN="${SYSTEMCTL_BIN:-systemctl}"
SERVICE_NAME="${DATAFLUX_AGENT_SERVICE_NAME:-dataflux-agent.service}"

root_path() {
  printf '%s%s' "${DESTDIR%/}" "$1"
}

fail() {
  echo "error: $*" >&2
  exit 1
}

toml_get() {
  local file="$1" key="$2"
  grep -E "^[[:space:]]*${key}[[:space:]]*=" "${file}" 2>/dev/null \
    | tail -n 1 \
    | sed -E 's/^[^=]*=[[:space:]]*"([^"]*)".*/\1/' || true
}

set_uninstall_phase() {
  local record="$1" phase="$2"
  printf '%s\n' "${phase}" >"${record}/phase.tmp"
  sync "${record}/phase.tmp"
  mv -fT "${record}/phase.tmp" "${record}/phase"
  sync "${record}"
}

independent_host_path() {
  local path="$1" root
  [[ -n "${path}" && "${path}" == /* ]] ||
    fail "refusing to use non-absolute Agent path: ${path:-<empty>}"
  if [[ -z "${DESTDIR}" ]]; then
    printf '%s\n' "${path}"
    return
  fi
  root="${DESTDIR%/}"
  if [[ "${path}" == "${root}" || "${path}" == "${root}/"* ]]; then
    printf '%s\n' "${path}"
  else
    printf '%s\n' "${root}${path}"
  fi
}

validate_independent_purge_path() {
  local label="$1" path="$2" root target mounts mount
  [[ "${path}" == /* && "${path}" != / ]] || fail "refusing to purge non-absolute ${label}: ${path}"
  target="$(realpath -m -- "${path}")"
  case "${target}" in
    /|/bin|/boot|/dev|/etc|/home|/lib|/lib64|/media|/mnt|/opt|/proc|/root|/run|/sbin|/srv|/sys|/tmp|/usr|/var)
      fail "refusing to purge unsafe ${label}: ${path}" ;;
  esac
  if [[ -n "${DESTDIR}" ]]; then
    root="$(realpath -m -- "${DESTDIR}")"
    [[ "${root}" != / ]] || fail "refusing to purge with DESTDIR resolving to /"
    [[ "${target}" == "${root}/"* ]] || fail "refusing to purge ${label} outside DESTDIR: ${path}"
  fi
  [[ "${target}" == "$(realpath -ms -- "${path}")" ]] ||
    fail "refusing to purge ${label} through a symbolic link: ${path}"
  mounts="$(findmnt -rn -o TARGET)" || fail "cannot read the mount table before purge"
  while IFS= read -r mount; do
    printf -v mount '%b' "${mount}"
    if [[ "${mount}" == "${target}" || "${mount}" == "${target}/"* ]]; then
      fail "refusing to purge ${label} containing a mount: ${mount}"
    fi
  done <<<"${mounts}"
  printf '%s\n' "${target}"
}

validate_worker_purge_path() {
  local path="$1" fs_type
  path="$(validate_independent_purge_path "worker directory" "${path}")"
  if [[ -e "${path}" ]]; then
    fs_type="$(findmnt -n -o FSTYPE --target "${path}" 2>/dev/null || true)"
    case "${fs_type}" in
      nfs|nfs4|cifs|smb3|smbfs|fuse|fuse.*|9p|ceph|glusterfs|lustre|gpfs)
        fail "refusing to purge worker_dir on shared filesystem ${fs_type}: ${path}; run uninstall without DATAFLUX_AGENT_PURGE=1 and clean it manually" ;;
    esac
  fi
  printf '%s\n' "${path}"
}

verify_independent_ledger() {
  local record="$1" state="$2" ledger="${1}/ledger.sha256"
  [[ -f "${ledger}" && ! -L "${ledger}" ]] ||
    fail "cannot verify independent Agent ledger before purge: ${ledger}"
  [[ -d "${state}" && ! -L "${state}" ]] ||
    fail "independent Agent state directory is missing: ${state}"
  (cd "${state}" && sha256sum --status -c "${ledger}") ||
    fail "refusing to purge independent Agent data: retained ledger differs from uninstall record"
}

purge_independent_data() {
  local record="$1" state_host="$2" work="$3" rc_config="$4" rc_log="$5" attempt_logs="$6"
  local state_target work_target attempt_host rc_config_host="" rc_log_host="" parent file target
  local -a purge_targets=()
  state_target="$(validate_independent_purge_path "state directory" "${state_host}")"
  purge_targets+=("${state_target}")
  if [[ -n "${work}" ]]; then
    work_target="$(independent_host_path "${work}")"
    if [[ -e "${work_target}" || -L "${work_target}" ]]; then
      work_target="$(validate_worker_purge_path "${work_target}")"
      if [[ "${work_target}" != "${state_target}" ]]; then purge_targets+=("${work_target}"); fi
    fi
  fi
  if [[ -n "${attempt_logs}" ]]; then
    attempt_host="$(independent_host_path "${attempt_logs}")"
    if [[ "${attempt_host}" != "${state_target}" && "${attempt_host}" != "${state_target}/"* &&
          ( -e "${attempt_host}" || -L "${attempt_host}" ) ]]; then
      attempt_host="$(validate_independent_purge_path "attempt log directory" "${attempt_host}")"
      purge_targets+=("${attempt_host}")
    fi
  fi
  if [[ -n "${rc_config}" ]]; then rc_config_host="$(independent_host_path "${rc_config}")"; fi
  if [[ -n "${rc_log}" ]]; then rc_log_host="$(independent_host_path "${rc_log}")"; fi
  for target in "${purge_targets[@]}"; do
    if [[ -e "${target}" || -L "${target}" ]]; then
      rm -rf --one-file-system -- "${target}"
    fi
  done
  for file in "${rc_config_host}" "${rc_log_host}"; do
    [[ -n "${file}" ]] || continue
    if [[ -e "${file}" || -L "${file}" ]]; then rm -f -- "${file}"; fi
    parent="$(dirname -- "${file}")"
    if [[ -d "${parent}" ]]; then rmdir -- "${parent}" 2>/dev/null || true; fi
  done
  rm -rf -- "${record}"
  rmdir "$(dirname -- "${record}")" 2>/dev/null || true
}

uninstall_independent() {
  local record="$1" unit_dir="$2" agent_bin="$3" config_path="$4"
  local install_lock_fd phase database was_active unit file rcd_env
  local metadata_config cfg_work="" cfg_rc_config="" cfg_rc_log="" cfg_attempt_logs=""
  local state_dir="" state_host
  rcd_env="$(root_path /etc/dataflux/rcd.env)"
  phase="$(cat "${record}/phase" 2>/dev/null || true)"
  case "${phase}" in
    ready|uninstalling|uninstalled) ;;
    *) fail "independent rcd installation is incomplete; preserving services and data" ;;
  esac
  exec {install_lock_fd}>"$(root_path /run/lock/dataflux-independent-install.lock)"
  flock -n "${install_lock_fd}" || fail "another independent installation or uninstall is in progress"
  metadata_config="${config_path}"
  [[ -s "${metadata_config}" ]] || metadata_config="${record}/agent.toml"
  if [[ -s "${metadata_config}" ]]; then
    state_dir="$(toml_get "${metadata_config}" state_dir)"
    cfg_work="$(toml_get "${metadata_config}" worker_dir)"
    cfg_rc_config="$(toml_get "${metadata_config}" config_file)"
    cfg_rc_log="$(toml_get "${metadata_config}" log_file)"
    cfg_attempt_logs="$(toml_get "${metadata_config}" attempt_log_dir)"
  fi
  state_host="$(independent_host_path "${state_dir:-/var/lib/dataflux-agent}")"
  case "${phase}" in
    ready)
      database="${state_host}/agent.db"
      [[ -f "${database}" && ! -L "${database}" ]] || fail "independent Agent SQLite is missing: ${database}"
      "${agent_bin}" check-independent-uninstall "${database}"
      for file in "${config_path}" "${rcd_env}"; do
        [[ -s "${file}" && ! -L "${file}" ]] || fail "cannot retain independent service configuration: ${file}"
      done
      install -m 0600 "${config_path}" "${record}/agent.toml"
      install -m 0600 "${rcd_env}" "${record}/rcd.env"
      was_active=0
      if "${SYSTEMCTL_BIN}" is-active --quiet dataflux-agent.service; then was_active=1; fi
      "${SYSTEMCTL_BIN}" stop dataflux-agent.service
      if ! "${agent_bin}" check-independent-uninstall "${database}"; then
        if (( was_active )); then "${SYSTEMCTL_BIN}" start dataflux-agent.service; fi
        fail "independent Agent did not stay idle; disable Worker scheduling and drain before uninstalling"
      fi
      "${SYSTEMCTL_BIN}" stop dataflux-rcd.service
      "${SYSTEMCTL_BIN}" disable dataflux-agent.service dataflux-rcd.service
      (
        cd "$(dirname -- "${database}")"
        local -a ledger_files=(agent.db)
        if [[ -e agent.db-wal ]]; then ledger_files+=(agent.db-wal); fi
        sha256sum -- "${ledger_files[@]}"
      ) >"${record}/ledger.sha256"
      sync "${record}/agent.toml" "${record}/rcd.env" "${record}/ledger.sha256"
      set_uninstall_phase "${record}" uninstalling
      ;;
    uninstalling) ;;
    uninstalled)
      if [[ "${PURGE}" != "1" ]]; then
        echo "DataFlux Agent and rcd are already uninstalled; local data is preserved."
        return
      fi
      ;;
    *) fail "independent rcd installation is incomplete; preserving services and data" ;;
  esac
  if [[ "${PURGE}" == "1" ]]; then
    verify_independent_ledger "${record}" "${state_host}"
  fi
  for unit in dataflux-agent.service dataflux-rcd.service; do
    if "${SYSTEMCTL_BIN}" is-active --quiet "${unit}"; then fail "refusing to remove running ${unit}"; fi
  done
  rm -f -- "$(root_path /usr/local/sbin/dataflux-agent-upgrade)"{,.new} "${agent_bin}" "${agent_bin}.previous" "${agent_bin}.upgrade" \
    "$(root_path /usr/local/lib/dataflux-agent/rclone)"{,.previous,.upgrade} "$(root_path /usr/local/sbin/dataflux-agent-start)" \
    "${unit_dir}/dataflux-agent.service" "${unit_dir}/dataflux-rcd.service" "${unit_dir}/dataflux-agent.service.d/independent-rcd.conf" \
    "${config_path}" "${rcd_env}"
  rmdir "${unit_dir}/dataflux-agent.service.d" 2>/dev/null || true
  "${SYSTEMCTL_BIN}" daemon-reload
  rm -f -- "${record}/fingerprint"
  set_uninstall_phase "${record}" uninstalled
  if [[ "${PURGE}" == "1" ]]; then
    purge_independent_data "${record}" "${state_host}" "${cfg_work}" "${cfg_rc_config}" "${cfg_rc_log}" "${cfg_attempt_logs}"
    echo "DataFlux Agent and rcd uninstalled; local state and configuration were purged."
  else
    echo "DataFlux Agent and rcd uninstalled; preserved the SQLite ledger, rclone configuration, logs and work directory."
  fi
}

# Allow the sandbox fixture to exercise the two-unit stop and cleanup sequence.
if [[ "${BASH_SOURCE[0]:-$0}" != "$0" ]]; then return; fi


[[ "${PURGE}" == "0" || "${PURGE}" == "1" ]] || fail "DATAFLUX_AGENT_PURGE must be 0 or 1"
if [[ -z "${DESTDIR}" && "${EUID}" -ne 0 ]]; then
  fail "uninstall-agent.sh must run as root"
fi

config_path="$(root_path /etc/dataflux/agent.toml)"
record="$(root_path /etc/dataflux/independent-install)"
unit_dir="$(root_path /etc/systemd/system)"
agent_bin="$(root_path /usr/local/bin/dataflux-agent)"
if [[ -e "${record}/phase" || -e "${unit_dir}/dataflux-rcd.service" || -e "${unit_dir}/dataflux-agent.service.d/independent-rcd.conf" ]] ||
    grep -Eq '^[[:space:]]*independent[[:space:]]*=[[:space:]]*true' "${config_path}" 2>/dev/null; then
  [[ "${SERVICE_NAME}" == dataflux-agent.service ]] ||
    fail "independent rcd installation supports drained uninstall with local data preserved"
  uninstall_independent "${record}" "${unit_dir}" "${agent_bin}" "${config_path}"
  exit 0
fi
