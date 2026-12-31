#!/usr/bin/env bash
# Sourced by install-agent.sh after extracting a verified release.
# The caller has validated the hostname, region and TOML strings.
validate_independent_directories() {
  local directory other path
  directory="$(realpath -m -- "$1")" || fail "cannot resolve independent service directory $1"
  shift
  for path in "$@"; do
    other="$(realpath -m -- "${path}")" || fail "cannot resolve independent service directory ${path}"
    if [[ "${directory}" == / || "${other}" == / || "${directory}" == "${other}" ||
          "${directory}" == "${other}/"* || "${other}" == "${directory}/"* ]]; then
      fail "independent service directories overlap: ${directory} and ${path}"
    fi
  done
}

validate_independent_rc_addr() {
  local addr="$1" octet port
  [[ "${addr}" =~ ^127\.(0|[1-9][0-9]{0,2})\.(0|[1-9][0-9]{0,2})\.(0|[1-9][0-9]{0,2}):([0-9]{1,5})$ ]] ||
    fail "set RCLONE_RC_ADDR to an IPv4 loopback address and fixed port"
  local octets=("${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}" "${BASH_REMATCH[3]}")
  port="${BASH_REMATCH[4]}"
  for octet in "${octets[@]}"; do
    (( octet <= 255 )) || fail "invalid RCLONE_RC_ADDR IPv4 octet"
  done
  (( 10#${port} >= 1 && 10#${port} <= 65535 )) || fail "RCLONE_RC_ADDR port must be between 1 and 65535"
}

resolve_work_group() {
  local requested="$1" work="$2" entry gid
  if [[ -n "${requested}" ]]; then
    [[ "${requested}" =~ ^[1-9][0-9]{0,9}$ ]] && (( requested <= 4294967294 )) ||
      fail "invalid DATAFLUX_AGENT_WORK_GID"
  fi
  if entry="$(getent group dataflux-work)"; then
    IFS=: read -r _ _ gid _ <<<"${entry}"
    [[ "${gid}" =~ ^[1-9][0-9]*$ && ( -z "${requested}" || "${requested}" == "${gid}" ) ]] ||
      fail "dataflux-work GID does not match DATAFLUX_AGENT_WORK_GID"
  else
    gid="${requested}"
  fi
  if [[ -d "${work}" ]]; then
    [[ -n "${gid}" && "$(stat -Lc '%g' -- "${work}")" == "${gid}" && -g "${work}" ]] ||
      fail "existing worker_dir must have the dataflux-work numeric GID and setgid bit; set DATAFLUX_AGENT_WORK_GID when provisioning shared storage"
  fi
  if [[ -z "${entry}" && -n "${gid}" ]] && getent group "${gid}" >/dev/null; then
    fail "DATAFLUX_AGENT_WORK_GID is already assigned to another group"
  fi
}

validate_default_attempt_log_paths() {
  local state="$1" account="${2:-dataflux-agent}" path ancestor i
  local -a ancestors=()
  for path in "${state}/logs" "${state}/logs/attempts"; do
    [[ ! -L "${path}" && ( ! -e "${path}" || -d "${path}" ) ]] ||
      fail "expected a directory for default attempt logs: ${path}"
  done
  # The installer sets ownership on state and logs. Parents outside state
  # must already be traversable by the new Agent account.
  path="${state}"
  while [[ "${path}" != / ]]; do
    path="$(dirname -- "${path}")"
    ancestors+=("${path}")
  done
  for (( i=${#ancestors[@]}-1; i>=0; i-- )); do
    ancestor="${ancestors[i]}"
    [[ -e "${ancestor}" || -L "${ancestor}" ]] || continue
    [[ -d "${ancestor}" ]] || fail "expected a directory for default attempt logs: ${ancestor}"
    runuser -u "${account}" -g dataflux-work -- test -x "${ancestor}" ||
      fail "grant ${account} traverse access to ${ancestor} for the default attempt_log_dir"
  done
}

validate_shared_work_access() {
  local work="$1" account
  for account in dataflux-agent dataflux-rcd; do
    runuser -u "${account}" -g dataflux-work -- test -w "${work}" &&
      runuser -u "${account}" -g dataflux-work -- test -x "${work}" ||
      fail "${account} must be able to write and traverse the shared worker_dir"
  done
}

validate_independent_accounts() {
  local agent_uid rcd_uid
  agent_uid="$(id -u dataflux-agent)" || fail "cannot resolve dataflux-agent UID"
  rcd_uid="$(id -u dataflux-rcd)" || fail "cannot resolve dataflux-rcd UID"
  [[ "${agent_uid}" =~ ^[1-9][0-9]*$ && "${rcd_uid}" =~ ^[1-9][0-9]*$ && "${agent_uid}" != "${rcd_uid}" ]] ||
    fail "independent services require distinct non-root UIDs"
}

read_independent_install_info() {
  local count=4
  if [[ "${3:-}" == --include-attempt-logs ]]; then count=5; fi
  if ! "$1" independent-install-info "${@:2}" >"${temporary_directory}/independent-fields"; then
    fail "cannot read independent Agent configuration: $2"
    return 1
  fi
  mapfile -d '' -t independent_fields <"${temporary_directory}/independent-fields"
  [[ ${#independent_fields[@]} == "${count}" ]] || fail "invalid installed Agent configuration"
}

install_upgrade_helper() {
  local helper
  helper="$(root_path /usr/local/sbin/dataflux-agent-upgrade)"
  install -d -m 0755 "$(dirname "${helper}")" &&
    install -m 0755 "${temporary_directory}/dataflux-agent-upgrade" "${helper}.new" &&
    sync "${helper}.new" &&
    mv -fT -- "${helper}.new" "${helper}" &&
    sync "$(dirname "${helper}")"
}

finish_independent_upgrade() {
  clear_independent_upgrade_backup "$@"
  install_upgrade_helper || echo "warning: services are ready but the upgrade helper update failed; rerun the installer to refresh it." >&2
}

upgrade_independent_agent() {
  local pinned_upgrade_version="${1:-}"
  local record agent config previous staged agent_invocation rcd_invocation admin exec_start install_lock_fd
  local rclone rclone_staged rclone_previous service_user service_group
  local -a independent_fields
  record="$(root_path /etc/dataflux/independent-install)"
  agent="$(root_path /usr/local/bin/dataflux-agent)"
  config="$(root_path /etc/dataflux/agent.toml)"
  rclone="$(root_path /usr/local/lib/dataflux-agent/rclone)"
  previous="${agent}.previous"
  staged="${agent}.upgrade"
  rclone_previous="${rclone}.previous"
  rclone_staged="${rclone}.upgrade"
  [[ -z "${DESTDIR}" ]] || fail "independent upgrade requires a running target systemd"
  [[ "${FORCE_CONFIG}" != 1 ]] || fail "independent upgrade uses the installed TOML; remove DATAFLUX_AGENT_FORCE_CONFIG=1"
  command -v runuser >/dev/null 2>&1 || fail "required command not found: runuser"
  exec {install_lock_fd}>"$(root_path /run/lock/dataflux-independent-install.lock)"
  flock -n "${install_lock_fd}" || fail "another independent installation or uninstall is in progress"
  [[ "$(cat "${record}/phase")" == ready && -s "${config}" && -f "${agent}" && ! -L "${agent}" ]] ||
    fail "expected a ready installer-managed independent Agent"
  exec_start="$("${SYSTEMCTL_BIN}" show --property=ExecStart --value dataflux-agent.service)"
  [[ "${exec_start}" == *'argv[]=/usr/local/bin/dataflux-agent --config /etc/dataflux/agent.toml ;'* ]] ||
    fail "the Agent unit does not use the installer-managed executable and TOML"
  service_user="$("${SYSTEMCTL_BIN}" show --property=User --value dataflux-agent.service)"
  service_group="$("${SYSTEMCTL_BIN}" show --property=Group --value dataflux-agent.service)"
  local -a preflight_user=(runuser -u "${service_user:-root}")
  if [[ -n "${service_group}" ]]; then preflight_user+=(-g "${service_group}"); fi
  if [[ -e "${previous}" && -e "${rclone_previous}" ]]; then
    [[ "${UPGRADE_RCLONE:-0}" == 1 ]] ||
      fail "resume the interrupted Agent and rclone upgrade with DATAFLUX_AGENT_UPGRADE_RCLONE=1"
    read_independent_install_info "${previous}" "${config}"
    admin="${DATAFLUX_AGENT_ADMIN_URL:-${independent_fields[2]}}"
    if [[ "${previous}" -ef "${agent}" && "${rclone_previous}" -ef "${rclone}" ]]; then
      # An interrupted run may have only created the backups. Start any
      # stopped services without restarting the running rcd.
      "${SYSTEMCTL_BIN}" start dataflux-rcd.service dataflux-agent.service
    elif ! "${SYSTEMCTL_BIN}" is-active --quiet dataflux-rcd.service ||
       ! wait_for_independent_agent "${admin}" ||
       ! "${preflight_user[@]}" -- "${agent}" check-independent-upgrade "${config}" >/dev/null; then
      "${SYSTEMCTL_BIN}" stop dataflux-agent.service dataflux-rcd.service
      restore_independent_upgrade_binary "${previous}" "${agent}"
      restore_independent_upgrade_binary "${rclone_previous}" "${rclone}"
      "${SYSTEMCTL_BIN}" reset-failed dataflux-rcd.service dataflux-agent.service || true
      "${SYSTEMCTL_BIN}" start dataflux-rcd.service dataflux-agent.service
      wait_for_independent_agent "${admin}" || fail "previous binaries restored, but the services did not become ready"
    fi
    clear_independent_upgrade_backup "${previous}" "${rclone_previous}"
  fi
  "${SYSTEMCTL_BIN}" is-active --quiet dataflux-rcd.service || fail "dataflux-rcd must be running for upgrade"
  rcd_invocation="$("${SYSTEMCTL_BIN}" show --property=InvocationID --value dataflux-rcd.service)"
  [[ "${rcd_invocation}" =~ ^[0-9a-f]{32}$ && "${rcd_invocation}" != 00000000000000000000000000000000 ]] ||
    fail "cannot identify the running dataflux-rcd instance"

  rm -f -- "${staged}"
  install -m 0755 "${temporary_directory}/dataflux-agent" "${staged}"
  local -a preflight_args=()
  if [[ -n "${pinned_upgrade_version:-}" ]]; then preflight_args+=(--request-version "${pinned_upgrade_version}"); fi
  if ! admin="$("${preflight_user[@]}" -- "${staged}" check-independent-upgrade "${config}" "${preflight_args[@]}")"; then
    rm -f -- "${staged}"
    fail "Agent upgrade preflight failed for ${config}; see the diagnostic above"
  fi
  admin="${DATAFLUX_AGENT_ADMIN_URL:-${admin}}"
  if [[ "${UPGRADE_RCLONE:-0}" == 1 ]]; then
    exec_start="$("${SYSTEMCTL_BIN}" show --property=ExecStart --value dataflux-rcd.service)"
    [[ "${exec_start}" == *'argv[]=/usr/local/lib/dataflux-agent/rclone rcd ;'* && -f "${rclone}" && ! -L "${rclone}" ]] ||
      fail "the rcd unit does not use the installer-managed rclone executable"
  fi
  if [[ "$("${SYSTEMCTL_BIN}" show --property=InvocationID --value dataflux-rcd.service)" != "${rcd_invocation}" ]]; then
    rm -f -- "${staged}"
    fail "dataflux-rcd changed during Agent upgrade preflight"
  fi
  if [[ -z "${pinned_upgrade_version}" ]]; then
    # Manual upgrades also refresh the installer-owned drop-in and rcd unit on
    # existing installations, including pre-root rcd services.
    # Reload even on retry: an interrupted installer may have committed the file first.
    local dropin rcd_unit
    dropin="$(root_path /etc/systemd/system/dataflux-agent.service.d/independent-rcd.conf)"
    install -m 0644 "${temporary_directory}/independent-rcd.conf" "${dropin}.new"
    mv -fT -- "${dropin}.new" "${dropin}"
    sync -f "${dropin}"
    if [[ -s "${temporary_directory}/dataflux-rcd.service" ]]; then
      rcd_unit="$(root_path /etc/systemd/system/dataflux-rcd.service)"
      install -m 0644 "${temporary_directory}/dataflux-rcd.service" "${rcd_unit}.new"
      mv -fT -- "${rcd_unit}.new" "${rcd_unit}"
      sync -f "${rcd_unit}"
    fi
    "${SYSTEMCTL_BIN}" daemon-reload
  fi
  # The rollback link survives interruption and is removed only after readiness.
  if [[ ! -e "${previous}" ]]; then
    rm -f -- "${rclone_previous}"
    ln -T -- "${agent}" "${previous}"
  fi
  sync "${staged}" "$(dirname "${agent}")"
  agent_invocation="$("${SYSTEMCTL_BIN}" show --property=InvocationID --value dataflux-agent.service)"
  if [[ "${UPGRADE_RCLONE:-0}" == 1 ]]; then
    rm -f -- "${rclone_staged}"
    install -m 0755 "${temporary_directory}/rclone" "${rclone_staged}"
    "${rclone_staged}" version >/dev/null
    if [[ ! -e "${rclone_previous}" ]]; then
      ln -T -- "${rclone}" "${rclone_previous}"
    fi
    sync "${rclone_staged}" "$(dirname "${rclone}")"
    "${SYSTEMCTL_BIN}" stop dataflux-agent.service
    if ! "${preflight_user[@]}" -- "${staged}" record-rclone-upgrade "${config}"; then
      if "${SYSTEMCTL_BIN}" start dataflux-agent.service; then
        clear_independent_upgrade_backup "${previous}" "${rclone_previous}"
      fi
      fail "could not record the rclone generation for upgrade"
    fi
    if ! "${SYSTEMCTL_BIN}" stop dataflux-rcd.service; then
      "${SYSTEMCTL_BIN}" start dataflux-rcd.service dataflux-agent.service
      fail "could not stop dataflux-rcd for upgrade"
    fi
    if mv -fT -- "${rclone_staged}" "${rclone}" &&
       mv -fT -- "${staged}" "${agent}" &&
       sync "$(dirname "${agent}")" "$(dirname "${rclone}")" &&
       "${SYSTEMCTL_BIN}" start dataflux-rcd.service dataflux-agent.service &&
       wait_for_independent_agent "${admin}" "${agent_invocation}" &&
       [[ "$("${SYSTEMCTL_BIN}" show --property=InvocationID --value dataflux-rcd.service)" != "${rcd_invocation}" ]]; then
      finish_independent_upgrade "${previous}" "${rclone_previous}"
      echo "DataFlux Agent and rclone upgraded from release ${VERSION}."
      return
    fi
    echo "Agent and rclone upgrade failed; restoring the previous binaries." >&2
    "${SYSTEMCTL_BIN}" stop dataflux-agent.service dataflux-rcd.service
    restore_independent_upgrade_binary "${rclone_previous}" "${rclone}"
    restore_independent_upgrade_binary "${previous}" "${agent}"
    "${SYSTEMCTL_BIN}" reset-failed dataflux-rcd.service dataflux-agent.service || true
    "${SYSTEMCTL_BIN}" start dataflux-rcd.service dataflux-agent.service
    if wait_for_independent_agent "${admin}"; then
      clear_independent_upgrade_backup "${previous}" "${rclone_previous}"
      upgrade_rolled_back=1
      fail "upgrade failed; the previous Agent and rclone are ready"
    fi
    fail "previous binaries restored, but the services did not become ready"
  fi
  mv -fT -- "${staged}" "${agent}"
  sync "$(dirname "${agent}")"
  if "${SYSTEMCTL_BIN}" restart --job-mode=ignore-dependencies dataflux-agent.service &&
     wait_for_independent_agent "${admin}" "${agent_invocation}" &&
     [[ "$("${SYSTEMCTL_BIN}" show --property=InvocationID --value dataflux-rcd.service)" == "${rcd_invocation}" ]]; then
    finish_independent_upgrade "${previous}"
    echo "DataFlux Agent ${VERSION} upgraded; rcd kept running."
    return
  fi

  echo "Agent upgrade failed; restoring the previous binary." >&2
  restore_independent_upgrade_binary "${previous}" "${agent}"
  agent_invocation="$("${SYSTEMCTL_BIN}" show --property=InvocationID --value dataflux-agent.service)" || agent_invocation=""
  "${SYSTEMCTL_BIN}" reset-failed dataflux-agent.service || true
  if "${SYSTEMCTL_BIN}" restart --job-mode=ignore-dependencies dataflux-agent.service &&
     wait_for_independent_agent "${admin}" "${agent_invocation}"; then
    clear_independent_upgrade_backup "${previous}"
    # The detached runner's EXIT trap reads this flag in the same shell.
    upgrade_rolled_back=1
    fail "Agent upgrade failed; the previous Agent is ready"
  fi
  fail "previous Agent binary restored, but the service did not become ready"
}

clear_independent_upgrade_backup() {
  local backup
  # The Agent backup is the upgrade marker. Commit its absence before
  # discarding the matching rclone backup in a different directory.
  for backup in "$@"; do
    rm -f -- "${backup}"
    sync "$(dirname "${backup}")"
  done
}

restore_independent_upgrade_binary() {
  local previous="$1" binary="$2"
  if [[ ! "${previous}" -ef "${binary}" ]]; then
    ln -fT -- "${previous}" "${binary}.upgrade"
    mv -fT -- "${binary}.upgrade" "${binary}"
  else
    rm -f -- "${binary}.upgrade"
  fi
  sync "$(dirname "${binary}")"
}

# Reinstall deploys the packaged dataflux-agent unit. A retained ledger and
# lock can belong to root when the previous unit ran with a local override.
restore_retained_ledger_access() {
  local database="$1" state path owner agent_uid
  state="$(dirname -- "${database}")"
  agent_uid="$(id -u dataflux-agent)"
  for path in "${database}"{,-wal,-shm,-journal} "${state}/agent.lock" "${state}"; do
    [[ ! -L "${path}" ]] || fail "unexpected link in retained Agent state: ${path}"
    [[ -e "${path}" ]] || continue
    if [[ "${path}" != "${state}" ]]; then
      [[ -f "${path}" && "$(stat -c %h -- "${path}")" == 1 ]] || fail "invalid retained Agent file: ${path}"
    fi
    owner="$(stat -c %u -- "${path}")"
    if [[ "${owner}" != "${agent_uid}" ]]; then
      [[ "${owner}" == 0 ]] || fail "unexpected owner of retained Agent state: ${path}"
      chown --no-dereference dataflux-agent:dataflux-work -- "${path}"
    fi
  done
}

restore_retained_attempt_logs() {
  local state="$1" dir="$2" default_dir normalized path
  [[ "${dir}" == /* ]] || fail "expected an absolute attempt_log_dir: ${dir}"
  state="$(realpath -e -- "${state}")" || fail "cannot resolve retained Agent state: $1"
  default_dir="${state}/logs/attempts"
  # Normalize separators before testing the managed paths for symlinks.
  normalized="$(realpath -ms -- "${dir}")" || fail "invalid attempt_log_dir: ${dir}"
  if [[ "${normalized}" == "${default_dir}" ]]; then
    validate_default_attempt_log_paths "${state}"
    [[ "$(realpath -m -- "${dir}")" == "${default_dir}" ]] ||
      fail "attempt_log_dir resolves outside the default attempt logs: ${dir}"
    for path in "${state}/logs" "${default_dir}"; do
      if [[ -d "${path}" && "$(stat -c %u -- "${path}")" == 0 ]]; then
        chown --no-dereference dataflux-agent:dataflux-work -- "${path}"
      fi
    done
    if [[ -d "${default_dir}" ]]; then
      find "${default_dir}" -maxdepth 1 -type f -name '*.jsonl' -uid 0 -links 1 \
        -exec chown --no-dereference dataflux-agent:dataflux-work -- {} +
    fi
  fi
  local account group
  account="$("${SYSTEMCTL_BIN}" show --property=User --value dataflux-agent.service)"
  group="$("${SYSTEMCTL_BIN}" show --property=Group --value dataflux-agent.service)"
  local -a as_agent=(runuser -u "${account:-root}")
  if [[ -n "${group}" ]]; then as_agent+=(-g "${group}"); fi
  "${as_agent[@]}" -- sh -ec '
    cd /
    dir=$1
    mkdir -p -m 0750 -- "$dir"
    probe=$(mktemp -- "$dir/.dataflux-write-XXXXXXXX")
    rm -- "$probe"
    invalid=$(find "$dir" -maxdepth 1 -name "*.jsonl" \
      \( ! -type f -o ! -readable -o ! -writable \) -print -quit)
    if [ -n "$invalid" ]; then echo "expected a readable, writable regular attempt log: $invalid" >&2; exit 1; fi
    find "$dir" -maxdepth 1 -type f -name "*.jsonl" -exec sh -ec '\''for log do : >> "$log"; done'\'' sh {} +
  ' sh "${dir}" || fail "${account:-root} cannot create or append attempt logs in ${dir}"
}

reinstall_independent_agent() {
  local record phase config rcd_env unit_dir agent_bin database admin path install_lock_fd
  local -a independent_fields
  record="$(root_path /etc/dataflux/independent-install)"
  config="$(root_path /etc/dataflux/agent.toml)"
  rcd_env="$(root_path /etc/dataflux/rcd.env)"
  unit_dir="$(root_path /etc/systemd/system)"
  agent_bin="$(root_path /usr/local/bin/dataflux-agent)"
  [[ -z "${DESTDIR}" ]] || fail "independent reinstallation requires a running target systemd"
  [[ "${FORCE_CONFIG:-0}" != 1 ]] || fail "independent reinstallation uses its retained TOML"
  command -v runuser >/dev/null 2>&1 || fail "required command not found: runuser"
  exec {install_lock_fd}>"$(root_path /run/lock/dataflux-independent-install.lock)"
  flock -n "${install_lock_fd}" || fail "another independent installation or uninstall is in progress"
  phase="$(cat "${record}/phase")"
  case "${phase}" in
    uninstalled|reinstalling|reinstall-provisioned) ;;
    *) fail "unexpected independent install phase: ${phase}" ;;
  esac
  for path in agent.toml rcd.env ledger.sha256; do
    [[ -s "${record}/${path}" && ! -L "${record}/${path}" ]] ||
      fail "missing retained ${path}; see docs/deployment-scripts.md for recovery from older uninstalls"
  done
  read_independent_install_info "${temporary_directory}/dataflux-agent" "${record}/agent.toml" --include-attempt-logs
  database="${independent_fields[0]}"
  admin="${DATAFLUX_AGENT_ADMIN_URL:-${independent_fields[2]}}"
  if [[ "${phase}" != reinstall-provisioned ]]; then
    for path in dataflux-agent.service dataflux-rcd.service; do
      if "${SYSTEMCTL_BIN}" is-active --quiet "${path}"; then fail "refusing to replace running ${path}"; fi
      if [[ "${phase}" == uninstalled ]]; then
        [[ "$("${SYSTEMCTL_BIN}" show --property=LoadState --value "${path}")" == not-found ]] ||
          fail "systemd already knows ${path}"
      fi
    done
    if [[ "${phase}" == uninstalled ]]; then
      for path in "${config}" "${rcd_env}" "${agent_bin}" "${unit_dir}/dataflux-agent.service.d/independent-rcd.conf" "$(root_path /usr/local/lib/dataflux-agent/rclone)"; do
        [[ ! -e "${path}" && ! -L "${path}" ]] || fail "reinstallation would replace an existing file: ${path}"
      done
    fi
    validate_independent_accounts
    [[ -f "${database}" && ! -L "${database}" ]] || fail "invalid retained SQLite path: ${database}"
    database="$(realpath -e -- "${database}")"
    for path in "${database}"{,-wal,-shm,-journal}; do
      [[ ! -L "${path}" && ( ! -e "${path}" || -f "${path}" ) ]] || fail "invalid retained SQLite file: ${path}"
    done
    (cd "$(dirname -- "${database}")" &&
      { [[ ! -e agent.db-wal ]] || grep -Eq '^[0-9a-f]{64}  agent\.db-wal$' "${record}/ledger.sha256"; } &&
      grep -Eq '^[0-9a-f]{64}  agent\.db$' "${record}/ledger.sha256" &&
      sha256sum --status -c "${record}/ledger.sha256") ||
      fail "retained SQLite differs from the ledger recorded at uninstall"
    "${temporary_directory}/dataflux-agent" check-independent-uninstall "${database}"
    validate_shared_work_access "${independent_fields[1]}"
    "${temporary_directory}/dataflux-agent" check-independent-server "${independent_fields[3]}"
    restore_retained_ledger_access "${database}"
  fi
  if [[ "${phase}" != reinstall-provisioned ]]; then
    set_install_phase reinstalling
    install -d -m 0755 "$(dirname "${agent_bin}")" "$(root_path /usr/local/sbin)" \
      "$(root_path /usr/local/lib/dataflux-agent)" "${unit_dir}/dataflux-agent.service.d"
    install -m 0755 "${temporary_directory}/rclone" "$(root_path /usr/local/lib/dataflux-agent/rclone)"
    install -m 0755 "${temporary_directory}/dataflux-agent" "${agent_bin}"
    install -m 0755 "${temporary_directory}/start-agent.sh" "$(root_path /usr/local/sbin/dataflux-agent-start)"
    install -m 0644 "${temporary_directory}/dataflux-agent.service" "${temporary_directory}/dataflux-rcd.service" "${unit_dir}/"
    install -m 0644 "${temporary_directory}/independent-rcd.conf" "${unit_dir}/dataflux-agent.service.d/independent-rcd.conf"
    install -m 0640 -o root -g dataflux-work "${record}/agent.toml" "${config}"
    install -m 0600 "${record}/rcd.env" "${rcd_env}"
    sync -f "${agent_bin}" "${config}" "${unit_dir}"
    set_install_phase reinstall-provisioned
  fi
  start_independent_units "${admin}" "${database}" "${independent_fields[4]}"
}

install_independent() {
  local config rcd_env unit_dir record agent_bin state work config_dir log_dir path account
  local phase fingerprint retention work_gid="${DATAFLUX_AGENT_WORK_GID:-}"
  local unit credential
  local artifact_base_url=""
  case "${DATAFLUX_AGENT_ARTIFACT_BASE_URL:-}" in
    http://*|https://*)
      artifact_base_url="${DATAFLUX_AGENT_ARTIFACT_BASE_URL}"
      validate_toml_string "${artifact_base_url}" DATAFLUX_AGENT_ARTIFACT_BASE_URL
      [[ "${artifact_base_url}" != *[[:cntrl:]]* ]] || fail "DATAFLUX_AGENT_ARTIFACT_BASE_URL contains unsupported characters"
      ;;
  esac
  config="$(root_path /etc/dataflux/agent.toml)"
  rcd_env="$(root_path /etc/dataflux/rcd.env)"
  unit_dir="$(root_path /etc/systemd/system)"
  record="$(root_path /etc/dataflux/independent-install)"
  agent_bin="$(root_path /usr/local/bin/dataflux-agent)"
  retention="${RCLONE_RC_JOB_EXPIRE_DURATION:-1h}"
  [[ "${retention}" =~ ^([1-9][0-9]*[smhd])+$ ]] || fail "invalid RCLONE_RC_JOB_EXPIRE_DURATION"
  [[ -z "${DESTDIR}" ]] || fail "independent installation requires a running target systemd and Server preflight"
  [[ -x "${temporary_directory}/dataflux-agent" && -s "${temporary_directory}/dataflux-rcd.service" && -s "${temporary_directory}/independent-rcd.conf" ]] || fail "release does not contain independent rcd support"
  [[ "${RCLONE_BINARY}" == /usr/local/lib/dataflux-agent/rclone ]] || fail "independent rcd service expects /usr/local/lib/dataflux-agent/rclone"
  RCLONE_RC_JOB_EXPIRE_DURATION="${retention}" "${temporary_directory}/rclone" version >/dev/null ||
    fail "bundled rclone rejected RCLONE_RC_JOB_EXPIRE_DURATION=${retention}"
  validate_independent_rc_addr "${RCLONE_RC_ADDR}"
  [[ -n "${DATAFLUX_NODE_UID:-}" || -s /etc/machine-id ]] || fail "a stable node identity is required"
  exec {install_lock_fd}>"$(root_path /run/lock/dataflux-independent-install.lock)"
  flock -n "${install_lock_fd}" || fail "another independent installation is in progress"
  phase="$(cat "${record}/phase" 2>/dev/null || true)"
  state="${STATE_DIR}"; work="${WORKER_DIR}"
  config_dir="$(dirname "${RCLONE_CONFIG_FILE}")"
  log_dir="$(dirname "${RCLONE_LOG_FILE}")"
  for path in "${state}" "${work}" "${RCLONE_CONFIG_FILE}" "${RCLONE_LOG_FILE}"; do
    [[ "${path}" == /* && "${path}" != *".."* && "${path}" != *$'\n'* && "${path}" != *$'\r'* ]] || fail "invalid independent service path"
  done
  validate_independent_directories "${state}" "${work}" "${config_dir}" "${log_dir}"
  validate_independent_directories "${work}" "${config_dir}" "${log_dir}"
  resolve_work_group "${work_gid}" "${work}"
  fingerprint="$(printf '%s\0' "$(sha256sum <"${temporary_directory}/${ARCHIVE_NAME}")" "${state}" "${work}" "${WORKER_ID}" "${NODE_UID}" "${REGION}" "${SERVER_URL}" "${RCLONE_RC_ADDR}" "${RCLONE_CONFIG_FILE}" "${RCLONE_LOG_FILE}" "${ADVERTISED_IP}" "${ADMIN_ADDR}" "${retention}" | sha256sum)"
  if [[ -n "${artifact_base_url}" ]]; then
    fingerprint="$(printf '%s\0' "${fingerprint}" "${artifact_base_url}" | sha256sum)"
  fi
  if [[ -n "${work_gid}" ]]; then
    fingerprint="$(printf '%s\0' "${fingerprint}" "${work_gid}" | sha256sum)"
  fi
  case "${phase}" in
    "")
      local -a reserved_paths=("${rcd_env}" "${unit_dir}/dataflux-rcd.service" "${RCLONE_CONFIG_FILE}" "${RCLONE_LOG_FILE}")
      reserved_paths+=("${config}" "${unit_dir}/dataflux-agent.service" "${agent_bin}" "$(root_path "${RCLONE_BINARY}")" "${state}")
      for path in "${reserved_paths[@]}"; do
        [[ ! -e "${path}" && ! -L "${path}" ]] || fail "existing installation or data at ${path}"
      done
      for path in "${config_dir}" "${log_dir}"; do [[ ! -e "${path}" ]] || fail "existing rcd directory ${path}"; done
      for path in dataflux-agent.service dataflux-rcd.service; do
        [[ "$("${SYSTEMCTL_BIN}" show --property=LoadState --value "${path}")" == not-found ]] || fail "systemd already knows ${path}"
      done
      ;;
    initializing|provisioned)
      [[ "$(cat "${record}/fingerprint")" == "${fingerprint}" ]] || fail "release or configuration differs from interrupted installation"
      if [[ "${phase}" == initializing ]]; then
        for unit in dataflux-agent.service dataflux-rcd.service; do
          if "${SYSTEMCTL_BIN}" is-active --quiet "${unit}"; then fail "service already active during interrupted file installation"; fi
        done
      fi
      ;;
    *) fail "completed independent installation requires a drained maintenance migration" ;;
  esac
  "${temporary_directory}/dataflux-agent" check-independent-server "${SERVER_URL}"
  if ! getent group dataflux-work >/dev/null; then
    if [[ -n "${work_gid}" ]]; then
      groupadd --system --gid "${work_gid}" dataflux-work
    else
      groupadd --system dataflux-work
    fi
  fi
  for account in dataflux-agent dataflux-rcd; do
    if ! id "${account}" >/dev/null 2>&1; then useradd --system --no-create-home --gid dataflux-work --shell /usr/sbin/nologin "${account}"; fi
  done
  validate_independent_accounts
  if [[ -z "${phase}" ]]; then
    install -d -m 0700 "${record}"
    printf '%s\n' "${fingerprint}" >"${record}/fingerprint"
    sync "${record}/fingerprint"
    set_install_phase initializing
  elif [[ "${phase}" == provisioned ]]; then
    validate_shared_work_access "${work}"
    start_independent_units
    return
  fi
  credential="$(openssl rand -hex 32)"
  install -d -m 0700 -o dataflux-agent -g dataflux-work "${state}"
  if [[ ! -d "${work}" ]]; then
    install -d -m 2770 -o dataflux-agent -g dataflux-work "${work}"
  fi
  validate_shared_work_access "${work}"
  install -d -m 2750 -o dataflux-rcd -g dataflux-work "${config_dir}" "${log_dir}"
  install -m 0640 -o dataflux-rcd -g dataflux-work /dev/null "${RCLONE_CONFIG_FILE}"
  install -d -m 0755 "$(dirname "${config}")" "$(dirname "${agent_bin}")" "$(root_path /usr/local/sbin)" \
    "$(root_path /usr/local/lib/dataflux-agent)" "${unit_dir}/dataflux-agent.service.d"
  install -m 0755 "${temporary_directory}/rclone" "$(root_path "${RCLONE_BINARY}")"
  install -m 0755 "${temporary_directory}/dataflux-agent" "${agent_bin}"
  install -m 0755 "${temporary_directory}/start-agent.sh" "$(root_path /usr/local/sbin/dataflux-agent-start)"
  install -m 0644 "${temporary_directory}/dataflux-agent.service" "${unit_dir}/"
  install -m 0644 "${temporary_directory}/dataflux-rcd.service" "${unit_dir}/"
  install -m 0644 "${temporary_directory}/independent-rcd.conf" "${unit_dir}/dataflux-agent.service.d/independent-rcd.conf"
  umask 077
  local generated="${temporary_directory}/agent.toml"
  {
    cat <<CONFIG
[agent]
server_addr = "${SERVER_URL}"
worker_id = "${WORKER_ID}"
node_uid = "${NODE_UID}"
region = "${REGION}"
advertised_ip = "${ADVERTISED_IP}"
state_dir = "${state}"
worker_dir = "${work}"
admin_addr = "${ADMIN_ADDR}"
attempt_log_dir = "${state}/logs/attempts"
CONFIG
    if [[ -n "${artifact_base_url}" ]]; then
      printf 'artifact_base_url = "%s"\n' "${artifact_base_url}"
    fi
    cat <<CONFIG
[rclone]
binary = "${RCLONE_BINARY}"
independent = true
supervise = false
rc_addr = "${RCLONE_RC_ADDR}"
rc_user = "dataflux"
rc_password = "${credential}"
config_file = "${RCLONE_CONFIG_FILE}"
log_file = "${RCLONE_LOG_FILE}"
CONFIG
  } >"${generated}"
  "${temporary_directory}/dataflux-agent" rcd-log-stats-env "${generated}" >"${temporary_directory}/rcd-log-stats.env"
  install -m 0640 -o root -g dataflux-work "${generated}" "${config}"
  cat >"${rcd_env}" <<ENV
RCLONE_CONFIG="${RCLONE_CONFIG_FILE}"
RCLONE_LOG_FILE="${RCLONE_LOG_FILE}"
RCLONE_RC_JOB_EXPIRE_DURATION=${retention}
RCLONE_RC_ADDR=${RCLONE_RC_ADDR}
RCLONE_RC_USER=dataflux
RCLONE_RC_PASS=${credential}
ENV
  cat "${temporary_directory}/rcd-log-stats.env" >>"${rcd_env}"
  set_install_phase provisioned
  start_independent_units
}

set_install_phase() {
  printf '%s\n' "$1" >"${record}/phase.tmp"
  sync "${record}/phase.tmp"
  mv -f "${record}/phase.tmp" "${record}/phase"
  sync "${record}" "$(dirname "${record}")"
}

start_independent_units() {
  install_upgrade_helper
  local admin="${1:-${DATAFLUX_AGENT_ADMIN_URL:-}}"
  if [[ -z "${admin}" ]]; then
    local -a independent_fields
    read_independent_install_info "${agent_bin}" "${config}" || return 1
    admin="${independent_fields[2]}"
  fi
  "${SYSTEMCTL_BIN}" daemon-reload
  if [[ $# -eq 3 ]]; then
    # Reinstall may retain local drop-ins that override the packaged service account.
    restore_retained_attempt_logs "$(dirname -- "$2")" "$3"
  fi
  "${SYSTEMCTL_BIN}" enable --now dataflux-rcd.service dataflux-agent.service
  if ! wait_for_independent_agent "${admin}"; then
    fail "Agent readiness timed out; the provisioned installation can be resumed"
    return 1
  fi
  set_install_phase ready
}

wait_for_independent_agent() {
  local admin="$1" previous_invocation="${2:-}" elapsed invocation headers
  local journalctl_bin="${JOURNALCTL_BIN:-journalctl}"
  printf 'Waiting for DataFlux Agent readiness'
  for ((elapsed=0; elapsed<60; elapsed++)); do
    invocation="$("${SYSTEMCTL_BIN}" show --property=InvocationID --value dataflux-agent.service)" || invocation=""
    if [[ "${invocation}" =~ ^[0-9a-f]{32}$ && "${invocation}" != "${previous_invocation}" ]] &&
       headers="$("${CURL_BIN}" -fsS --noproxy '*' --max-time 2 --dump-header - --output /dev/null "${admin}/readyz" 2>/dev/null)" &&
       grep -Fxiq "X-DataFlux-Invocation: ${invocation}" <<<"${headers//$'\r'/}" &&
       "${SYSTEMCTL_BIN}" is-active --quiet dataflux-agent.service &&
       "${SYSTEMCTL_BIN}" is-active --quiet dataflux-rcd.service &&
       [[ "$("${SYSTEMCTL_BIN}" show --property=InvocationID --value dataflux-agent.service)" == "${invocation}" ]]; then
      printf '\nDataFlux Agent and rcd are ready.\n'
      return
    fi
    if (( (elapsed + 1) % 10 == 0 )); then printf '.'; fi
    sleep 1
  done
  printf '\n' >&2
  echo "error: DataFlux Agent did not become ready within 60s; recent service diagnostics:" >&2
  "${SYSTEMCTL_BIN}" --no-pager --full status dataflux-agent.service dataflux-rcd.service >&2 || true
  if command -v "${journalctl_bin}" >/dev/null 2>&1; then
    "${journalctl_bin}" --no-pager -u dataflux-agent.service -u dataflux-rcd.service -n 40 >&2 || true
  fi
  return 1
}
