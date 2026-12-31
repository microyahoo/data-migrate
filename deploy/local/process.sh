#!/usr/bin/env bash

# Shared process lifecycle helpers for local DataFlux scripts. Callers provide
# ok, warn, and die functions for user-facing output.

# Docker Desktop can be installed without registering its CLI plugin.
select_compose() {
  if docker compose version >/dev/null 2>&1; then
    COMPOSE=(docker compose)
  elif command -v docker-compose >/dev/null 2>&1; then
    COMPOSE=(docker-compose)
  elif [[ -x /Applications/Docker.app/Contents/Resources/cli-plugins/docker-compose ]]; then
    COMPOSE=(/Applications/Docker.app/Contents/Resources/cli-plugins/docker-compose)
  else
    die "未找到 Docker Compose，请安装 Docker Compose 插件"
  fi
}

process_is_running() {
  local pid="$1"
  [[ "${pid}" =~ ^[0-9]+$ ]] || return 1
  kill -0 "${pid}" 2>/dev/null || return 1

  # On Linux, check if process is not a zombie
  if [[ -f "/proc/${pid}/stat" ]]; then
    local state
    state="$(awk '{print $3}' "/proc/${pid}/stat" 2>/dev/null || true)"
    [[ "${state}" != "Z" ]]
    return
  fi

  # On macOS, ps -p always shows running processes (no zombies in the output)
  return 0
}

managed_pid_matches() {
  local pid="$1"
  local expected_executable="$2"
  local actual_executable

  # Linux: use /proc/${pid}/exe
  if [[ -d "/proc/${pid}" ]]; then
    actual_executable="$(readlink "/proc/${pid}/exe" 2>/dev/null || true)"
    actual_executable="${actual_executable% (deleted)}"
    [[ "${actual_executable}" == "${expected_executable}" ]]
    return
  fi

  # macOS: use ps to get the command path
  actual_executable="$(ps -p "${pid}" -o comm= 2>/dev/null || true)"
  [[ "${actual_executable}" == "${expected_executable}" ]]
}

stop_managed_process() {
  local pid_file="$1"
  local expected_executable="$2"
  local label="$3"
  local timeout_seconds="${4:-30}"
  local pid elapsed

  [[ -f "${pid_file}" ]] || return 0
  pid="$(tr -d '[:space:]' <"${pid_file}")"

  if ! process_is_running "${pid}"; then
    warn "${label} 进程已不存在 (PID=${pid:-invalid})"
    rm -f "${pid_file}"
    return 0
  fi
  if ! managed_pid_matches "${pid}" "${expected_executable}"; then
    rm -f "${pid_file}"
    return 0
  fi

  kill "${pid}"
  elapsed=0
  while process_is_running "${pid}" && (( elapsed < timeout_seconds )); do
    sleep 1
    elapsed=$((elapsed + 1))
  done
  if process_is_running "${pid}"; then
    warn "${label} 未在 ${timeout_seconds}s 内退出，发送 SIGKILL (PID=${pid})"
    kill -KILL "${pid}" 2>/dev/null || true
    sleep 1
  fi
  rm -f "${pid_file}"
  ok "${label} 已停止 (PID=${pid})"
}

# list_matching_pids prints every PID (except this shell) whose command line
# contains the given executable path. It catches lingering processes that the
# PID-file bookkeeping missed: servers started manually, orphaned by a crashed
# script, or left behind when the state dir / PID file was lost.
list_matching_pids() {
  local expected="$1"
  local self=$$
  if command -v pgrep >/dev/null 2>&1; then
    # -f matches the full command line; the binary path is a stable, specific
    # token that will not collide with unrelated services (e.g. nginx on :443).
    pgrep -f "${expected}" 2>/dev/null | grep -vx "${self}" || true
    return
  fi
  # Fallback for systems without pgrep.
  ps -eo pid=,args= 2>/dev/null \
    | awk -v pat="${expected}" -v self="${self}" 'index($0, pat) && $1 != self {print $1}' \
    || true
}

# stop_orphan_processes terminates any process whose command line matches the
# executable, beyond the one tracked in the PID file. Safe to call after
# stop_managed_process as a belt-and-suspenders sweep.
stop_orphan_processes() {
  local expected_executable="$1"
  local label="$2"
  local timeout_seconds="${3:-15}"
  local pids pid elapsed

  pids="$(list_matching_pids "${expected_executable}")"
  [[ -n "${pids}" ]] || return 0

  for pid in ${pids}; do
    process_is_running "${pid}" || continue
    warn "${label} 发现遗留进程 (PID=${pid})，正在停止"
    kill "${pid}" 2>/dev/null || true
  done

  elapsed=0
  while (( elapsed < timeout_seconds )); do
    pids="$(list_matching_pids "${expected_executable}")"
    [[ -z "${pids}" ]] && return 0
    sleep 1
    elapsed=$((elapsed + 1))
  done

  # Escalate to SIGKILL for anything still alive.
  pids="$(list_matching_pids "${expected_executable}")"
  for pid in ${pids}; do
    process_is_running "${pid}" || continue
    warn "${label} 未在 ${timeout_seconds}s 内退出，发送 SIGKILL (PID=${pid})"
    kill -KILL "${pid}" 2>/dev/null || true
  done
}

port_is_listening() {
  local port="$1"
  # Try ss first (Linux)
  if command -v ss >/dev/null 2>&1; then
    [[ -n "$(ss -H -ltn "sport = :${port}" 2>/dev/null)" ]]
    return
  fi
  # Fall back to lsof (works on both Linux and macOS)
  if command -v lsof >/dev/null 2>&1; then
    [[ -n "$(lsof -nP -iTCP:${port} -sTCP:LISTEN 2>/dev/null)" ]]
    return
  fi
  # Fall back to netstat (macOS, older Linux)
  [[ -n "$(netstat -an 2>/dev/null | grep "LISTEN" | grep -E "[.:]${port}[[:space:]]")" ]]
}

require_port_available() {
  local port="$1"
  local label="$2"
  local timeout_seconds="${3:-0}"
  local elapsed=0

  while port_is_listening "${port}" && (( elapsed < timeout_seconds )); do
    sleep 1
    elapsed=$((elapsed + 1))
  done
  if port_is_listening "${port}"; then
    die "${label} 端口 ${port} 已被占用，请停止占用进程或指定其他端口"
  fi
  return 0
}
