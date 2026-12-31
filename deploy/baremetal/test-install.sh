#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VERSION="${VERSION:-install-test}"
TEST_DIR="$(mktemp -d)"
trap 'rm -rf "${TEST_DIR}"' EXIT

# RCLONE_BINARY points to the cached input during packaging and to an
# installation destination in install-agent.sh. Scope the override to packaging.
test_rclone_binary="${RCLONE_BINARY:-}"
unset RCLONE_BINARY
RCLONE_BINARY="${test_rclone_binary}" OUTPUT_DIR="${TEST_DIR}/web/releases/${VERSION}" VERSION="${VERSION}" \
  "${SCRIPT_DIR}/package-agent.sh" >/dev/null
mkdir -p "${TEST_DIR}/web/latest"
printf '%s\n' "${VERSION}" >"${TEST_DIR}/web/latest/VERSION"

# A fresh default install selects the independent installer, which requires live systemd.
if DESTDIR="${TEST_DIR}/default-root" \
    DATAFLUX_AGENT_ARTIFACT_BASE_URL="file://${TEST_DIR}/web" DATAFLUX_REGION=idc \
    "${SCRIPT_DIR}/install-agent.sh" >"${TEST_DIR}/default.log" 2>&1; then
  echo "default install unexpectedly succeeded without systemd" >&2
  exit 1
fi
grep -Fq 'independent installation requires a running target systemd' "${TEST_DIR}/default.log"
test ! -e "${TEST_DIR}/default-root"

(
  source "${SCRIPT_DIR}/install-independent.sh"
  fail() { exit 1; }
  shared="${TEST_DIR}/shared"
  private="${TEST_DIR}/private"
  mkdir -p "${shared}" "${private}"
  ln -s "${shared}" "${TEST_DIR}/alias"
  validate_independent_directories "${private}" "${shared}" "${shared}-config" "${shared}-log"
  for path in "${shared}" "${shared}/child" "${TEST_DIR}/alias/./child"; do
    if (validate_independent_directories "${path}" "${shared}"); then exit 1; fi
    if (validate_independent_directories "${shared}" "${path}"); then exit 1; fi
  done
  for addr in 127.0.0.1:1 127.255.255.254:65535; do validate_independent_rc_addr "$addr"; done
  for addr in 127.0.0.1:0 127.0.0.1:65536 127.0.0.256:5580 127.00.0.1:5580 128.0.0.1:5580; do
    if (validate_independent_rc_addr "$addr"); then exit 1; fi
  done
  chmod g+s "${shared}"
  stat() { echo 62000; }
  getent() { [[ "$2" == dataflux-work ]] && printf 'dataflux-work:x:62000:\n'; }
  resolve_work_group 62000 "${shared}"
  if (resolve_work_group 62001 "${shared}"); then exit 1; fi
  stat() { echo 62001; }
  if (resolve_work_group 62000 "${shared}"); then exit 1; fi
  runuser() { [[ "$7" == -w ]]; }
  if (validate_shared_work_access "${shared}"); then exit 1; fi
  id() { if [[ "$2" == dataflux-agent ]]; then echo 801; else echo "${fixture_rcd_uid}"; fi; }
  fixture_rcd_uid=802
  validate_independent_accounts
  fixture_rcd_uid=801
  if (validate_independent_accounts); then exit 1; fi
)
(
  mkdir -p "${TEST_DIR}/bundle"
  tar -xzf "${TEST_DIR}/web/releases/${VERSION}/dataflux-agent-linux-amd64.tar.gz" -C "${TEST_DIR}/bundle"
  source "${SCRIPT_DIR}/uninstall-agent.sh"
  DESTDIR="${TEST_DIR}/dual-uninstall"
  record="$(root_path /etc/dataflux/independent-install)"
  units="$(root_path /etc/systemd/system)"
  agent="$(root_path /usr/local/bin/dataflux-agent)"
  config="$(root_path /etc/dataflux/agent.toml)"
  state="$(root_path /var/lib/dataflux-agent/private)"
  work="$(root_path /var/lib/dataflux-agent/work)"
  mkdir -p "${record}" "${units}/dataflux-rcd.service.d" "$(dirname "${agent}")" "${state}" "${work}" "$(root_path /run/lock)"
  printf 'ready\n' >"${record}/phase"
  touch "${state}/agent.db" "${work}/manifest" "${units}/dataflux-agent.service" "${units}/dataflux-rcd.service"
  printf '[agent]\nstate_dir = "%s"\n' "${state}" >"${config}"
  printf 'RCLONE_RC_ADDR=127.0.0.1:5572\n' >"$(root_path /etc/dataflux/rcd.env)"
  export FIXTURE_UNINSTALL="${DESTDIR}"
  cat >"${agent}" <<'SH'
#!/usr/bin/env bash
[[ "$1" == check-independent-uninstall && -f "$2" && ! -e "${FIXTURE_UNINSTALL}/busy" ]]
SH
  chmod +x "${agent}"
  SYSTEMCTL_BIN=fixture_systemctl
  fixture_systemctl() {
    if [[ "$1" == is-active ]]; then return 1; fi
    printf '%s\n' "$*" >>"${DESTDIR}/systemctl.log"
  }
  touch "${DESTDIR}/busy"
  set +e
  (set -e; uninstall_independent "${record}" "${units}" "${agent}" "${config}") >/dev/null
  result=$?
  set -e
  [[ "${result}" != 0 && ! -e "${DESTDIR}/systemctl.log" && -x "${agent}" ]]
  rm -f "${DESTDIR}/busy"
  (uninstall_independent "${record}" "${units}" "${agent}" "${config}") >/dev/null
  [[ "$(cat "${DESTDIR}/systemctl.log")" == $'stop dataflux-agent.service\nstop dataflux-rcd.service\ndisable dataflux-agent.service dataflux-rcd.service\ndaemon-reload' ]]
  [[ "$(cat "${record}/phase")" == uninstalled && ! -e "${agent}" && ! -e "${units}/dataflux-rcd.service" ]]
  [[ -s "${record}/agent.toml" && -s "${record}/rcd.env" && -s "${record}/ledger.sha256" ]]
  (cd "${state}" && sha256sum --status -c "${record}/ledger.sha256")
  (uninstall_independent "${record}" "${units}" "${agent}" "${config}") >/dev/null
  if ! DESTDIR="${DESTDIR}" "${SCRIPT_DIR}/uninstall-agent.sh" >"${TEST_DIR}/dual-repeat.log" 2>&1; then
    echo "repeat normal uninstall failed" >&2
    exit 1
  fi
  grep -Fq 'already uninstalled; local data is preserved' "${TEST_DIR}/dual-repeat.log"
  [[ -f "${state}/agent.db" && -f "${work}/manifest" ]]

  source "${SCRIPT_DIR}/install-independent.sh"
  fixture="${DESTDIR}"
  DESTDIR=
  root_path() { printf '%s%s' "${fixture}" "$1"; }
  temporary_directory="${fixture}/bundle"
  mkdir -p "${temporary_directory}"
  tar -xzf "${TEST_DIR}/web/releases/${VERSION}/dataflux-agent-linux-amd64.tar.gz" -C "${temporary_directory}" dataflux-agent-upgrade
  cp "${SCRIPT_DIR}/"{dataflux-agent.service,dataflux-rcd.service,independent-rcd.conf,start-agent.sh} "${temporary_directory}/"
  cp "${TEST_DIR}/bundle/rclone" "${temporary_directory}/rclone"
  export FIXTURE_REINSTALL_STATE="${state}" FIXTURE_REINSTALL_WORK="${work}"
  export FIXTURE_REINSTALL_ATTEMPT_LOGS="${state}//logs/attempts"
  cat >"${temporary_directory}/dataflux-agent" <<'SH'
#!/usr/bin/env bash
case "$1" in
  independent-install-info)
    [[ "$3" == --include-attempt-logs ]] || exit 1
    printf '%s\0' "${FIXTURE_REINSTALL_STATE}/agent.db" "${FIXTURE_REINSTALL_WORK}" http://127.0.0.1:9081 http://server "${FIXTURE_REINSTALL_ATTEMPT_LOGS}" ;;
  check-independent-uninstall) [[ -f "$2" ]] ;;
  check-independent-server) [[ "$2" == http://server ]] ;;
  *) exit 1 ;;
esac
SH
  chmod +x "${temporary_directory}/dataflux-agent"
  validate_independent_accounts() { :; }
  validate_shared_work_access() { [[ "$1" == "${work}" ]]; touch "${fixture}/shared-work-access-checked"; }
  id() { echo 62001; }
  stat() {
    if [[ "$1 $2" == '-c %u' ]]; then echo 0; else command stat "$@"; fi
  }
  chown() {
    [[ "$1 $2 $3" == '--no-dereference dataflux-agent:dataflux-work --' ]]
    printf '%s\n' "$4" >>"${fixture}/ownership"
  }
  # find -exec invokes an executable, including when the sandbox runs as root.
  mkdir -p "${fixture}/mock-bin"
  printf '#!/bin/sh\nprintf "%%s\\n" "$@" >> "%s/ownership"\n' "${fixture}" >"${fixture}/mock-bin/chown"
  chmod +x "${fixture}/mock-bin/chown"
  PATH="${fixture}/mock-bin:${PATH}"
  runuser() {
    case "$*" in
      '-u dataflux-agent -g dataflux-work -- '*|'-u root -g dataflux-work -- '*|'-u root -g root -- '*) shift 5 ;;
      *) return 1 ;;
    esac
    "$@"
  }
  mkdir -p "${state}/logs/attempts"
  echo retained >"${state}/logs/attempts/prior.jsonl"
  touch "${state}/agent.lock"
  install() {
    local -a args=()
    while (( $# )); do
      case "$1" in -o|-g) shift 2 ;; *) args+=("$1"); shift ;; esac
    done
    command install "${args[@]}"
  }
  fixture_systemctl() {
    case "$*" in
      'show --property=LoadState --value '*) echo not-found ;;
      'show --property=User --value dataflux-agent.service') echo root ;;
      'show --property=Group --value dataflux-agent.service') echo dataflux-work ;;
      'is-active --quiet '*) return 1 ;;
      daemon-reload|'enable --now dataflux-rcd.service dataflux-agent.service') : ;;
      *) return 1 ;;
    esac
  }
  wait_for_independent_agent() { [[ "$1" == http://127.0.0.1:9081 ]]; }
  printf 'tampered ledger\n' >"${state}/agent.db"
  if (reinstall_independent_agent) >"${fixture}/reinstall.log" 2>&1; then exit 1; fi
  grep -Fq 'differs from the ledger recorded at uninstall' "${fixture}/reinstall.log"
  [[ "$(cat "${record}/phase")" == uninstalled && ! -e "${agent}" ]]
  : >"${state}/agent.db"
  mv -- "${state}/logs/attempts" "${fixture}/outside-logs"
  ln -s -- "${fixture}/outside-logs" "${state}/logs/attempts"
  if (reinstall_independent_agent) >"${fixture}/reinstall.log" 2>&1; then exit 1; fi
  grep -Fq 'expected a directory for default attempt logs' "${fixture}/reinstall.log"
  rm -- "${state}/logs/attempts"
  mv -- "${fixture}/outside-logs" "${state}/logs/attempts"
  ln -s prior.jsonl "${state}/logs/attempts/unsafe.jsonl"
  if (reinstall_independent_agent) >"${fixture}/reinstall.log" 2>&1; then exit 1; fi
  grep -Fq 'regular attempt log' "${fixture}/reinstall.log"
  [[ "$(cat "${record}/phase")" == reinstall-provisioned && -x "${agent}" ]]
  rm -- "${state}/logs/attempts/unsafe.jsonl"
  custom_attempt_logs="${fixture}/custom-attempt-logs"
  install -d -m 0770 "${custom_attempt_logs}"
  install -o root -g dataflux-work -m 0640 /dev/null "${custom_attempt_logs}/root-attempt.jsonl"
  export FIXTURE_REINSTALL_ATTEMPT_LOGS="${custom_attempt_logs}"
  (reinstall_independent_agent) >/dev/null
  [[ "$(cat "${record}/phase")" == ready && -x "${agent}" && -f "${work}/manifest" ]]
  [[ -f "${fixture}/shared-work-access-checked" ]]
  grep -Fxq 'User=root' "$(root_path /etc/systemd/system/dataflux-rcd.service)"
  [[ "$(stat -c %u "${custom_attempt_logs}/root-attempt.jsonl")" == 0 ]]
  [[ "$(cat "${state}/logs/attempts/prior.jsonl")" == retained ]]
  for path in "${state}" "${state}/agent.db" "${state}/agent.lock" "${state}/logs" "${state}/logs/attempts"; do grep -Fxq "${path}" "${fixture}/ownership"; done
  cmp "${record}/agent.toml" "${config}"
  cmp "${record}/rcd.env" "$(root_path /etc/dataflux/rcd.env)"
)

# Independent dual-service purge removes SQLite, rclone config/log, work dir and
# the uninstall record, after verifying the retained ledger.
(
  DESTDIR="${TEST_DIR}/dual-purge"
  PURGE=0
  source "${SCRIPT_DIR}/uninstall-agent.sh"
  record="$(root_path /etc/dataflux/independent-install)"
  units="$(root_path /etc/systemd/system)"
  agent="$(root_path /usr/local/bin/dataflux-agent)"
  config="$(root_path /etc/dataflux/agent.toml)"
  state_rel="/var/lib/dataflux-agent/private"
  work_rel="/var/lib/dataflux-work"
  state="$(root_path "${state_rel}")"
  work="$(root_path "${work_rel}")"
  rc_config="$(root_path /var/lib/dataflux-rcd/rclone.conf)"
  rc_log="$(root_path /var/log/dataflux-rcd/rclone.log)"
  mkdir -p "${record}" "${units}/dataflux-rcd.service.d" "$(dirname "${agent}")" \
    "${state}/logs/attempts" "${work}/task" "$(dirname "${rc_config}")" "$(dirname "${rc_log}")" \
    "$(root_path /run/lock)"
  printf 'ready\n' >"${record}/phase"
  cat >"${config}" <<EOF
[agent]
state_dir = "${state_rel}"
worker_dir = "${work_rel}"
attempt_log_dir = "${state_rel}/logs/attempts"
[rclone]
config_file = "/var/lib/dataflux-rcd/rclone.conf"
log_file = "/var/log/dataflux-rcd/rclone.log"
EOF
  printf 'RCLONE_CONFIG="/var/lib/dataflux-rcd/rclone.conf"\nRCLONE_LOG_FILE="/var/log/dataflux-rcd/rclone.log"\n' \
    >"$(root_path /etc/dataflux/rcd.env)"
  printf 'ledger\n' >"${state}/agent.db"
  printf 'manifest\n' >"${work}/task/manifest"
  printf 'conf\n' >"${rc_config}"
  printf 'log\n' >"${rc_log}"
  touch "${units}/dataflux-agent.service" "${units}/dataflux-rcd.service" "${units}/dataflux-agent.service.d" 2>/dev/null || true
  cat >"${agent}" <<'SH'
#!/usr/bin/env bash
[[ "$1" == check-independent-uninstall && -f "$2" ]]
SH
  chmod +x "${agent}"
  SYSTEMCTL_BIN=fixture_systemctl
  fixture_systemctl() {
    if [[ "$1" == is-active ]]; then return 1; fi
    printf '%s\n' "$*" >>"${DESTDIR}/systemctl.log"
  }
  (uninstall_independent "${record}" "${units}" "${agent}" "${config}") >/dev/null
  [[ "$(cat "${record}/phase")" == uninstalled ]]
  [[ -f "${state}/agent.db" && -f "${work}/task/manifest" && -f "${rc_config}" && -f "${rc_log}" ]]
  # A tampered ledger must not authorize purge.
  cp "${state}/agent.db" "${state}/agent.db.saved"
  printf 'tampered\n' >"${state}/agent.db"
  if (PURGE=1; uninstall_independent "${record}" "${units}" "${agent}" "${config}") >"${TEST_DIR}/dual-ledger.log" 2>&1; then
    echo "independent purge accepted a tampered ledger" >&2
    exit 1
  fi
  grep -Fq 'retained ledger differs from uninstall record' "${TEST_DIR}/dual-ledger.log"
  [[ -f "${state}/agent.db" && -f "${work}/task/manifest" && -f "${record}/phase" ]]
  mv "${state}/agent.db.saved" "${state}/agent.db"
  (PURGE=1; uninstall_independent "${record}" "${units}" "${agent}" "${config}") >/dev/null
  [[ ! -e "${state}" && ! -e "${work}" && ! -e "${rc_config}" && ! -e "${rc_log}" ]]
  [[ ! -e "$(dirname "${rc_config}")" && ! -e "$(dirname "${rc_log}")" ]]
  [[ ! -e "${record}" && ! -e "$(root_path /etc/dataflux)" ]]
)

# A tampered offline archive must fail checksum validation before install.
cp "${TEST_DIR}/web/releases/${VERSION}/dataflux-agent-linux-amd64.tar.gz" "${TEST_DIR}/bad.tar.gz"
printf 'corrupt' >>"${TEST_DIR}/bad.tar.gz"
if DESTDIR="${TEST_DIR}/bad-offline-root" \
    DATAFLUX_AGENT_ARTIFACT_BASE_URL="https://unreachable.invalid" \
    DATAFLUX_AGENT_ARCHIVE="${TEST_DIR}/bad.tar.gz" \
    DATAFLUX_AGENT_CHECKSUM="${TEST_DIR}/web/releases/${VERSION}/dataflux-agent-linux-amd64.tar.gz.sha256" \
    DATAFLUX_REGION="idc" \
    DATAFLUX_AGENT_VERSION="${VERSION}" "${SCRIPT_DIR}/install-agent.sh" >/dev/null 2>&1; then
  echo "offline installer accepted a tampered archive" >&2
  exit 1
fi
test ! -e "${TEST_DIR}/bad-offline-root"

# A missing region must fail fast before anything is installed.
if DESTDIR="${TEST_DIR}/no-region-root" DATAFLUX_AGENT_ARTIFACT_BASE_URL="file://${TEST_DIR}/web" \
    DATAFLUX_AGENT_VERSION="${VERSION}" "${SCRIPT_DIR}/install-agent.sh" >/dev/null 2>&1; then
  echo "installer accepted a missing region" >&2
  exit 1
fi
test ! -e "${TEST_DIR}/no-region-root"

cp "${TEST_DIR}/web/releases/${VERSION}/dataflux-agent-linux-amd64.tar.gz" "${TEST_DIR}/corrupt.tar.gz"
printf 'corrupt' >>"${TEST_DIR}/web/releases/${VERSION}/dataflux-agent-linux-amd64.tar.gz"
if DESTDIR="${TEST_DIR}/corrupt-root" DATAFLUX_AGENT_ARTIFACT_BASE_URL="file://${TEST_DIR}/web" \
    DATAFLUX_REGION="idc" \
    DATAFLUX_AGENT_VERSION="${VERSION}" "${SCRIPT_DIR}/install-agent.sh" >/dev/null 2>&1; then
  echo "installer accepted a corrupted archive" >&2
  exit 1
fi
mv "${TEST_DIR}/corrupt.tar.gz" "${TEST_DIR}/web/releases/${VERSION}/dataflux-agent-linux-amd64.tar.gz"

(
  source "${SCRIPT_DIR}/install-independent.sh"
  record="${TEST_DIR}/readiness"
  mkdir "${record}"
  temporary_directory="${record}"
  agent_bin="${TEST_DIR}/bundle/dataflux-agent"
  config="${record}/agent.toml"
  cat >"${config}" <<'TOML'
[agent]
worker_id = "test-worker"
node_uid = "test-node"
region = "idc"
admin_addr = ":9081"
server_addr = "https://dataflux.example.com"
[rclone]
independent = true
supervise = false
rc_user = "agent"
rc_password = "test-password"
TOML
  SYSTEMCTL_BIN=fixture_systemctl
  CURL_BIN=fixture_curl
  JOURNALCTL_BIN=fixture_journalctl
  unit_id=0123456789abcdef0123456789abcdef
  fixture_systemctl() {
    case "$*" in
      show*) echo "${unit_id}" ;;
      '--no-pager --full status dataflux-agent.service dataflux-rcd.service') : ;;
      *) : ;;
    esac
  }
  fixture_journalctl() { :; }
  fixture_curl() {
    [[ "${!#}" == http://127.0.0.1:9081/readyz ]] || return 1
    printf 'HTTP/1.1 200 OK\r\nX-DataFlux-Invocation: %s\r\n\r\n' "${responder}"
  }
  sleep() { :; }
  fail() { return 1; }
  install_upgrade_helper() { :; }
  set_install_phase provisioned
  responder=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
  if start_independent_units >"${record}/timeout.log" 2>&1; then exit 1; fi
  grep -Fq 'did not become ready within 60s' "${record}/timeout.log"
  [[ "$(cat "${record}/phase")" == provisioned ]]
  responder="${unit_id}"
  start_independent_units
  [[ "$(cat "${record}/phase")" == ready ]]
)

(
  source "${SCRIPT_DIR}/install-independent.sh"
  fixture="${TEST_DIR}/agent-only-upgrade"
  root_path() { printf '%s%s' "${fixture}" "$1"; }
  fail() { echo "$*" >&2; exit 1; }
  temporary_directory="${fixture}/bundle"
  record="$(root_path /etc/dataflux/independent-install)"
  agent="$(root_path /usr/local/bin/dataflux-agent)"
  config="$(root_path /etc/dataflux/agent.toml)"
  mkdir -p "${temporary_directory}" "${record}" "$(dirname "${agent}")" "$(root_path /run/lock)"
  printf 'ready\n' >"${record}/phase"
  printf 'existing TOML\n' >"${config}"
  printf 'existing ledger\n' >"${fixture}/agent.db"
  printf 'running rcd and transfer\n' >"${fixture}/rcd"
  printf 'old binary\n' >"${agent}"
  tar -xzf "${TEST_DIR}/web/releases/${VERSION}/dataflux-agent-linux-amd64.tar.gz" -C "${temporary_directory}" dataflux-agent-upgrade independent-rcd.conf
  dropin="$(root_path /etc/systemd/system/dataflux-agent.service.d/independent-rcd.conf)"
  mkdir -p "$(dirname "${dropin}")"
  sed 's/^User=root$/User=dataflux-agent/' "${temporary_directory}/independent-rcd.conf" >"${dropin}"
  printf 'new binary\n' >"${temporary_directory}/dataflux-agent"
  printf '%032d\n' 1 >"${fixture}/invocation"
  sha256sum "${config}" "${fixture}/agent.db" "${fixture}/rcd" >"${fixture}/preserved.sha256"
  export SYSTEMCTL_BIN=fixture_systemctl CURL_BIN=fixture_curl DESTDIR= FORCE_CONFIG=0
  fixture_systemctl() {
    case "$*" in
      daemon-reload) grep -Fxq 'User=root' "${dropin}" ;;
      'show --property=User --value dataflux-agent.service') echo dataflux-agent ;;
      'show --property=Group --value dataflux-agent.service') echo dataflux-work ;;
      'show --property=ExecStart --value dataflux-agent.service')
        echo '{ argv[]=/usr/local/bin/dataflux-agent --config /etc/dataflux/agent.toml ; }' ;;
      'show --property=InvocationID --value dataflux-agent.service') cat "${fixture}/invocation" ;;
      'show --property=InvocationID --value dataflux-rcd.service') printf '%032d\n' 9 ;;
      'is-active --quiet dataflux-agent.service'|'is-active --quiet dataflux-rcd.service') return 0 ;;
      '--no-pager --full status dataflux-agent.service dataflux-rcd.service') : ;;
      'reset-failed dataflux-agent.service') return 0 ;;
      'restart --job-mode=ignore-dependencies dataflux-agent.service')
        printf 'agent restart\n' >>"${fixture}/restarts"
        printf '%032d\n' "$(( $(wc -l <"${fixture}/restarts") + 1 ))" >"${fixture}/invocation" ;;
      *) echo "unexpected systemctl command: $*" >&2; exit 1 ;;
    esac
  }
  runuser() {
    case "$*" in
      "-u dataflux-agent -g dataflux-work -- ${agent}.upgrade check-independent-upgrade ${config}"|\
      "-u dataflux-agent -g dataflux-work -- ${agent} check-independent-upgrade ${config}") ;;
      "-u dataflux-agent -g dataflux-work -- ${agent}.upgrade record-rclone-upgrade ${config}") "${agent}.upgrade" record-rclone-upgrade "${config}"; return ;;
      *) exit 1 ;;
    esac
    [[ ! -e "${fixture}/reject-preflight" ]] || return 1
    echo http://127.0.0.1:12345
  }
  fixture_curl() {
    [[ "${!#}" == http://127.0.0.1:12345/readyz ]] || exit 1
    [[ ! -e "${fixture}/rcd-unready" ]] || return 22
    if [[ -e "${fixture}/reject-ready" && "$(cat "${agent}")" == 'broken binary' ]]; then
      printf 'HTTP/1.1 200 OK\r\nX-DataFlux-Invocation: %032d\r\n\r\n' 1
    else
      printf 'HTTP/1.1 200 OK\r\nX-DataFlux-Invocation: %s\r\n\r\n' "$(cat "${fixture}/invocation")"
    fi
  }
  sleep() { :; }

  touch "${fixture}/reject-preflight"
  if (upgrade_independent_agent) >"${fixture}/upgrade.log" 2>&1; then exit 1; fi
  grep -Fq 'upgrade preflight failed' "${fixture}/upgrade.log"
  [[ "$(cat "${agent}")" == 'old binary' && ! -e "${fixture}/restarts" ]]
  grep -Fxq User=dataflux-agent "${dropin}"
  rm -f "${fixture}/reject-preflight"
  (upgrade_independent_agent) >/dev/null
  [[ "$(cat "${agent}")" == 'new binary' && ! -e "${agent}.previous" ]]
  grep -Fxq User=root "${dropin}"
  [[ "$(wc -l <"${fixture}/restarts")" == 1 ]]

  printf 'broken binary\n' >"${temporary_directory}/dataflux-agent"
  # Simulate an installer interrupted after replace, before readiness.
  ln "${agent}" "${agent}.previous"
  install -m 0755 "${temporary_directory}/dataflux-agent" "${agent}.upgrade"
  mv -fT "${agent}.upgrade" "${agent}"
  touch "${fixture}/reject-ready"
  if (upgrade_independent_agent) >"${fixture}/upgrade.log" 2>&1; then exit 1; fi
  grep -Fq 'the previous Agent is ready' "${fixture}/upgrade.log" || {
    cat "${fixture}/upgrade.log" >&2
    exit 1
  }
  [[ "$(cat "${agent}")" == 'new binary' && ! -e "${agent}.previous" && ! -e "${agent}.upgrade" ]]
  [[ "$(wc -l <"${fixture}/restarts")" == 3 ]]
  sha256sum -c "${fixture}/preserved.sha256" >/dev/null

  # Exercise the packaged entry point, separate launch and apply processes, and
  # the production replacement/rollback functions with a fixture systemd manager.
  (
    installed_helper="$(root_path /usr/local/sbin/dataflux-agent-upgrade)"
    target=build-1
    # Each invocation loads the helper that is actually installed at that point.
    run_helper() (
      source "${installed_helper}"
      root_path() { printf '%s%s' "${fixture}" "$1"; }
      upgrade_main "$@"
    )
    request_id="8e8e6dc3-5d6e-4bfd-8eda-43c2cd71a38e"
    release="${fixture}/published"
    mkdir -p "${release}"
    systemd-run() {
      [[ "$*" == "--unit=dataflux-agent-upgrade-${request_id}.service --collect --property=Type=exec /usr/local/sbin/dataflux-agent-upgrade apply ${request_id} ${target} https://release.test" ]]
      echo launch >>"${fixture}/launches"
    }
    systemctl() {
      if [[ "$1" == is-active && "$2" != --quiet ]]; then echo inactive; return 3; fi
      if [[ "$2" == --property=User ]]; then echo root; return; fi
      fixture_systemctl "$@"
    }
    curl() {
      if [[ "${!#}" == http://* ]]; then fixture_curl "$@"; return; fi
      local url="${!#}" output
      [[ "${url}" == https://release.test/releases/${target}/* ]] || exit 1
      while [[ "$1" != -o ]]; do shift; done
      output="$2"
      cp "${release}/${url##*/}" "${output}"
    }
    runuser() {
      [[ "$*" == "-u root -g dataflux-work -- ${agent}.upgrade check-independent-upgrade ${config} --request-version ${target}" ]] || exit 1
      echo http://127.0.0.1:12345
    }
    export DATAFLUX_AGENT_ARTIFACT_BASE_URL=https://release.test
    export UPGRADE_TEST_TRACE="${fixture}/applied-by"
    publish_fixture() {
      printf '%s\n' "$1" >"${release}/dataflux-agent"
      cp "${temporary_directory}/dataflux-agent-upgrade" "${release}/dataflux-agent-upgrade"
      # Mark the runner used for the next apply, without changing its receipt format.
      sed -i '/^apply_pinned_upgrade() (/a\  echo '"${target}"' >> "$UPGRADE_TEST_TRACE"' "${release}/dataflux-agent-upgrade"
      (cd "${release}" && tar czf dataflux-agent-linux-amd64.tar.gz dataflux-agent dataflux-agent-upgrade && sha256sum dataflux-agent-linux-amd64.tar.gz >dataflux-agent-linux-amd64.tar.gz.sha256)
    }
    printf 'source binary\n' >"${agent}"
    publish_fixture 'new binary'
    (run_helper start "${request_id}" "${target}")
    (run_helper apply "${request_id}" "${target}" https://release.test)
    [[ "$(cat "${agent}")" == 'new binary' && "$(run_helper status "${request_id}")" == *'"status":"succeeded"'* ]]
    (run_helper start "${request_id}" "${target}") >/dev/null
    [[ "$(wc -l <"${fixture}/launches")" == 1 ]]
    request_id="8e8e6dc3-5d6e-4bfd-8eda-43c2cd71a38f"
    cmp "${installed_helper}" "${release}/dataflux-agent-upgrade"
    target=build-2
    publish_fixture 'broken binary'
    (run_helper start "${request_id}" "${target}")
    if (run_helper apply "${request_id}" "${target}" https://release.test) >"${fixture}/helper.log" 2>&1; then exit 1; fi
    [[ "$(cat "${agent}")" == 'new binary' && "$(run_helper status "${request_id}")" == *'"status":"rolled_back"'* ]]
    [[ "$(cat "${fixture}/applied-by")" == 'build-1' ]]
    if cmp -s "${installed_helper}" "${release}/dataflux-agent-upgrade"; then exit 1; fi
    request_id="8e8e6dc3-5d6e-4bfd-8eda-43c2cd71a390"
    (run_helper start "${request_id}" "${target}")
    [[ "$(run_helper status "${request_id}")" == *'"status":"interrupted"'* ]]
    printf 'tampered' >>"${release}/dataflux-agent-linux-amd64.tar.gz"
    if (run_helper apply "${request_id}" "${target}" https://release.test) >"${fixture}/helper.log" 2>&1; then exit 1; fi
    [[ "$(cat "${agent}")" == 'new binary' && "$(run_helper status "${request_id}")" == *'"status":"failed"'* ]]
    grep -Fq 'checksum mismatch' "${fixture}/helper.log"

    # A ready Agent stays installed even if the new runner cannot be staged.
    request_id=8e8e6dc3-5d6e-4bfd-8eda-43c2cd71a394
    publish_fixture 'ready binary'
    install() {
      [[ "${!#}" != "${installed_helper}.new" ]] || return 1
      command install "$@"
    }
    (run_helper start "${request_id}" "${target}")
    (run_helper apply "${request_id}" "${target}" https://release.test) >"${fixture}/helper.log" 2>&1
    grep -Fq 'upgrade helper update failed' "${fixture}/helper.log"
    [[ "$(cat "${agent}")" == 'ready binary' && ! -e "${agent}.previous" ]]
    [[ "$(run_helper status "${request_id}")" == *'"status":"succeeded"'* ]]
    if cmp -s "${installed_helper}" "${release}/dataflux-agent-upgrade"; then exit 1; fi
  )

  rclone="$(root_path /usr/local/lib/dataflux-agent/rclone)"
  mkdir -p "$(dirname "${rclone}")"
  printf 'old rclone\n' >"${rclone}"
  cat >"${temporary_directory}/rclone" <<'SH'
#!/usr/bin/env bash
[[ "$1" == version ]]
SH
  export UPGRADE_RCLONE=1 FIXTURE_UPGRADE_DB="${fixture}/agent.db"
  cat >"${temporary_directory}/dataflux-agent" <<'SH'
#!/usr/bin/env bash
case "$1" in
  independent-install-info) printf '%s\0' "${FIXTURE_UPGRADE_DB}" /work http://127.0.0.1:12345 http://server ;;
  record-rclone-upgrade) [[ ! -e "${FIXTURE_UPGRADE_DB}.reject-record" ]] ;;
  *) exit 1 ;;
esac
SH
  fixture_systemctl() {
    case "$*" in
      daemon-reload) grep -Fxq 'User=root' "${dropin}" ;;
      'show --property=User --value dataflux-agent.service') echo dataflux-agent ;;
      'show --property=Group --value dataflux-agent.service') echo dataflux-work ;;
      'show --property=ExecStart --value dataflux-agent.service')
        echo '{ argv[]=/usr/local/bin/dataflux-agent --config /etc/dataflux/agent.toml ; }' ;;
      'show --property=ExecStart --value dataflux-rcd.service')
        echo '{ argv[]=/usr/local/lib/dataflux-agent/rclone rcd ; }' ;;
      'show --property=InvocationID --value dataflux-agent.service') cat "${fixture}/invocation" ;;
      'show --property=InvocationID --value dataflux-rcd.service')
        if [[ -e "${fixture}/rcd-started" ]]; then printf '%032d\n' 10; else printf '%032d\n' 9; fi ;;
      'is-active --quiet dataflux-agent.service') return 0 ;;
      'is-active --quiet dataflux-rcd.service') [[ ! -e "${fixture}/rcd-stopped" ]] ;;
      'reset-failed dataflux-rcd.service dataflux-agent.service') return 0 ;;
      'stop dataflux-agent.service')
        printf '%s\n' "$*" >>"${fixture}/maintenance" ;;
      'stop dataflux-rcd.service') printf '%s\n' "$*" >>"${fixture}/maintenance" ;;
      'stop dataflux-agent.service dataflux-rcd.service') touch "${fixture}/rcd-stopped" ;;
      'start dataflux-agent.service')
        printf '%032d\n' 3 >"${fixture}/invocation" ;;
      'start dataflux-rcd.service dataflux-agent.service')
        printf '%s\n' "$*" >>"${fixture}/maintenance"
        if [[ -e "${fixture}/rcd-stopped" ]]; then
          cmp "${agent}.previous" "${agent}"
          cmp "${rclone}.previous" "${rclone}"
          rm -f "${fixture}/rcd-stopped" "${fixture}/rcd-unready"
        fi
        printf '%032d\n' "$((10 + $(wc -l <"${fixture}/maintenance")))" >"${fixture}/invocation"
        touch "${fixture}/rcd-started" ;;
      *) return 1 ;;
    esac
  }
  touch "${FIXTURE_UPGRADE_DB}.reject-record"
  if (upgrade_independent_agent) >"${fixture}/upgrade.log" 2>&1; then exit 1; fi
  grep -Fq 'could not record the rclone generation' "${fixture}/upgrade.log"
  [[ "$(cat "${fixture}/maintenance")" == 'stop dataflux-agent.service' ]]
  [[ ! -e "${agent}.previous" && ! -e "${rclone}.previous" ]]
  [[ "$(cat "${agent}")" == 'ready binary' && "$(cat "${rclone}")" == 'old rclone' ]]
  rm -f "${FIXTURE_UPGRADE_DB}.reject-record" "${fixture}/maintenance"

  (upgrade_independent_agent) >/dev/null
  [[ "$(cat "${fixture}/maintenance")" == $'stop dataflux-agent.service\nstop dataflux-rcd.service\nstart dataflux-rcd.service dataflux-agent.service' ]]
  cmp "${temporary_directory}/rclone" "${rclone}"
  [[ ! -e "${rclone}.previous" && ! -e "${agent}.previous" ]]

  # Recover both failures after the binaries were replaced, including active
  # units whose new rcd still cannot serve requests.
  for failure in rcd-stopped rcd-unready; do
    ln "${agent}" "${agent}.previous"
    ln "${rclone}" "${rclone}.previous"
    printf 'interrupted Agent\n' >"${agent}.upgrade"
    printf 'interrupted rclone\n' >"${rclone}.upgrade"
    mv -fT "${agent}.upgrade" "${agent}"
    mv -fT "${rclone}.upgrade" "${rclone}"
    touch "${fixture}/${failure}" "${fixture}/reject-preflight"
    if (upgrade_independent_agent) >"${fixture}/upgrade.log" 2>&1; then exit 1; fi
    grep -Fq 'upgrade preflight failed' "${fixture}/upgrade.log"
    [[ ! -e "${fixture}/${failure}" && ! -e "${agent}.previous" && ! -e "${rclone}.previous" ]]
    cmp "${temporary_directory}/dataflux-agent" "${agent}"
    cmp "${temporary_directory}/rclone" "${rclone}"
  done

  # Run the installed remote helper against a pinned bundle in all three dual-service outcomes.
  (
    release="${fixture}/remote-dual"
    mkdir -p "${release}"
    installed_helper="$(root_path /usr/local/sbin/dataflux-agent-upgrade)"
    export DATAFLUX_AGENT_ARTIFACT_BASE_URL=https://release.test
    systemd-run() {
      [[ "$*" == "--unit=dataflux-agent-upgrade-${request_id}.service --collect --property=Type=exec /usr/local/sbin/dataflux-agent-upgrade apply ${request_id} build-3 https://release.test rclone" ]]
    }
    run_helper() (
      source "${installed_helper}"
      root_path() { printf '%s%s' "${fixture}" "$1"; }
      upgrade_main "$@"
    )
    systemctl() { fixture_systemctl "$@"; }
    curl() {
      if [[ "${!#}" == http://* ]]; then
        if [[ -e "${release}/reject" ]] && cmp -s "${agent}" "${release}/dataflux-agent"; then return 22; fi
        fixture_curl "$@"
        return
      fi
      local url="${!#}"
      [[ "${url}" == https://release.test/releases/build-3/* ]] || exit 1
      while [[ "$1" != -o ]]; do shift; done
      cp "${release}/${url##*/}" "$2"
    }
    runuser() {
      case "$*" in
        "-u dataflux-agent -g dataflux-work -- ${agent}.upgrade check-independent-upgrade ${config} --request-version build-3") echo http://127.0.0.1:12345 ;;
        "-u dataflux-agent -g dataflux-work -- ${agent}.upgrade record-rclone-upgrade ${config}") "${agent}.upgrade" record-rclone-upgrade "${config}" ;;
        *) exit 1 ;;
      esac
    }
    cp "${agent}" "${release}/old-agent"
    cp "${rclone}" "${release}/old-rclone"
    cp "${temporary_directory}/dataflux-agent-upgrade" "${release}/"
    cp "${rclone}" "${release}/rclone"
    echo '# candidate rclone' >>"${release}/rclone"
    cp "${agent}" "${release}/dataflux-agent"
    echo '# candidate Agent' >>"${release}/dataflux-agent"
    (cd "${release}" && tar czf dataflux-agent-linux-amd64.tar.gz dataflux-agent dataflux-agent-upgrade rclone && sha256sum dataflux-agent-linux-amd64.tar.gz >dataflux-agent-linux-amd64.tar.gz.sha256)
    mv() {
      [[ "${!#}" != "${installed_helper}" ]] || return 1
      command mv "$@"
    }
    for outcome in failed rolled_back succeeded; do
      rm -f "${fixture}/maintenance" "${fixture}/rcd-started" "${release}/reject" "${FIXTURE_UPGRADE_DB}.reject-record"
      case "${outcome}" in
        failed) request_id=8e8e6dc3-5d6e-4bfd-8eda-43c2cd71a391; touch "${FIXTURE_UPGRADE_DB}.reject-record" ;;
        rolled_back) request_id=8e8e6dc3-5d6e-4bfd-8eda-43c2cd71a392; touch "${release}/reject" ;;
        succeeded) request_id=8e8e6dc3-5d6e-4bfd-8eda-43c2cd71a393 ;;
      esac
      (run_helper start "${request_id}" build-3 rclone)
      if (run_helper apply "${request_id}" build-3 https://release.test rclone) >"${release}/log" 2>&1; then
        [[ "${outcome}" == succeeded ]]
        grep -Fq 'upgrade helper update failed' "${release}/log"
        [[ ! -e "${rclone}.previous" && ! -e "${agent}.previous" ]]
        cmp "${release}/dataflux-agent" "${agent}"
        cmp "${release}/rclone" "${rclone}"
      else
        [[ "${outcome}" != succeeded ]] || { cat "${release}/log"; exit 1; }
        cmp "${release}/old-agent" "${agent}"
        cmp "${release}/old-rclone" "${rclone}"
      fi
      if [[ "${outcome}" == failed ]]; then [[ "$(cat "${fixture}/maintenance")" == 'stop dataflux-agent.service' ]]; fi
      receipt="$(run_helper status "${request_id}")"
      [[ "${receipt}" == *\"status\":\"${outcome}\"* && "${receipt}" == *\"include_rclone\":true* ]] || { cat "${release}/log"; exit 1; }
    done
  )

  sha256sum -c "${fixture}/preserved.sha256" >/dev/null
)


echo "bare-metal installer sandbox test passed"
