#!/usr/bin/env bash
# =============================================================================
#  Result-lost process-level e2e
#
#  Reproduces the production incident where the Agent holds an unacked result
#  whose agent_commands row no longer exists (task cleanup / DB truncate), and
#  asserts how the control plane reacts:
#
#    --expect dropped  fixed Agent+Server: Server answers ResultLost, Agent
#                      drops the local result, the session stays healthy.
#    --expect wedged   pre-fix Agent+Server (pair with --ref <old-commit>):
#                      the session churns and the orphan is replayed forever.
#
#  Runs a fully isolated stack: its own PostgreSQL database (same local
#  container as deploy/local/up.sh), a dedicated Redis on :6380, a Server on
#  :18080/:19090 and a real Agent process with its own SQLite state and a real
#  rclone v1.74.4. Nothing touches the running local server or its data.
#
#  Usage:
#    test/e2e/result_lost_e2e.sh                          # current worktree, expect dropped
#    test/e2e/result_lost_e2e.sh --ref ca67012 --expect wedged
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

HTTP_PORT="${E2E_HTTP_PORT:-18080}"
GRPC_PORT="${E2E_GRPC_PORT:-19090}"
METRICS_PORT="${E2E_METRICS_PORT:-19091}"
RC_PORT="${E2E_RC_PORT:-5573}"
ADMIN_PORT="${E2E_ADMIN_PORT:-9082}"
REDIS_PORT="${E2E_REDIS_PORT:-6380}"
PG_CONTAINER="${E2E_PG_CONTAINER:-dataflux-postgres}"
PG_DSN_BASE="postgres://dataflux:dataflux123@127.0.0.1:5432"

REF=""
EXPECT="dropped"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --ref) REF="${2:?--ref needs a commit}"; shift 2 ;;
    --expect) EXPECT="${2:?--expect needs dropped|wedged}"; shift 2 ;;
    -h|--help) sed -n '2,25p' "$0"; exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
case "$EXPECT" in dropped|wedged) ;; *) echo "--expect must be dropped or wedged" >&2; exit 2 ;; esac

for cmd in go sqlite3 redis-server curl docker; do
  command -v "$cmd" >/dev/null || { echo "missing required command: $cmd" >&2; exit 1; }
done
docker inspect "$PG_CONTAINER" >/dev/null 2>&1 || { echo "PostgreSQL container '$PG_CONTAINER' is not running (see deploy/local/up.sh)" >&2; exit 1; }

RCLONE_BINARY="${RCLONE_BINARY:-${REPO_ROOT}/.tools/rclone}"
if [[ ! -x "$RCLONE_BINARY" ]]; then
  RCLONE_BINARY="$(command -v rclone 2>/dev/null || true)"
fi
[[ -n "$RCLONE_BINARY" && -x "$RCLONE_BINARY" ]] || { echo "rclone not found (set RCLONE_BINARY)" >&2; exit 1; }
RCLONE_VERSION="$("$RCLONE_BINARY" version 2>/dev/null | head -1 | awk '{print $2}')"
[[ "$RCLONE_VERSION" == "v1.74.4" ]] || { echo "rclone must be v1.74.4, got '${RCLONE_VERSION:-unknown}'" >&2; exit 1; }

SUFFIX="$(date +%s)-$$"
DB="dataflux_e2e_${SUFFIX//-/_}"
DSN="${PG_DSN_BASE}/${DB}?sslmode=disable"
RUN_DIR="$(mktemp -d "${TMPDIR:-/tmp}/dataflux-result-lost-e2e.XXXXXX")"
BIN_DIR="${RUN_DIR}/bin"
WORKTREE="${RUN_DIR}/src"
mkdir -p "$BIN_DIR" "$RUN_DIR/work"

AGENT_PID=""
SERVER_PID=""
REDIS_PID=""
cleanup() {
  set +e
  [[ -n "$AGENT_PID" ]] && kill "$AGENT_PID" 2>/dev/null
  [[ -n "$SERVER_PID" ]] && kill "$SERVER_PID" 2>/dev/null
  [[ -n "$REDIS_PID" ]] && kill "$REDIS_PID" 2>/dev/null
  wait 2>/dev/null
  # The Agent supervisor normally stops rclone on SIGTERM; make sure nothing
  # keeps the dedicated RC port.
  pgrep -f -- "--rc-addr 127.0.0.1:${RC_PORT}" | xargs -r kill 2>/dev/null
  docker exec "$PG_CONTAINER" psql -U dataflux -d postgres -c \
    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='$DB'" >/dev/null 2>&1
  docker exec "$PG_CONTAINER" psql -U dataflux -d postgres -c \
    "DROP DATABASE IF EXISTS $DB" >/dev/null 2>&1
  if [[ -d "$WORKTREE" ]]; then
    git -C "$REPO_ROOT" worktree remove --force "$WORKTREE" >/dev/null 2>&1
  fi
  rm -rf "$RUN_DIR"
}
trap cleanup EXIT

for port in "$HTTP_PORT" "$GRPC_PORT" "$METRICS_PORT" "$RC_PORT" "$ADMIN_PORT" "$REDIS_PORT"; do
  if (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null; then
    echo "port ${port} is already in use" >&2
    exit 1
  fi
done

# ── build the binaries under test ────────────────────────────────────────────
BUILD_ROOT="$REPO_ROOT"
if [[ -n "$REF" ]]; then
  git -C "$REPO_ROOT" worktree add --detach "$WORKTREE" "$REF" >/dev/null
  BUILD_ROOT="$WORKTREE"
fi
( cd "$BUILD_ROOT" && go build -o "$BIN_DIR/server" ./cmd/server && go build -o "$BIN_DIR/agent" ./cmd/agent )
GO_BUILD_ROOT="$BUILD_ROOT"
( cd "$REPO_ROOT" && go build -o "$BIN_DIR/migrate" ./cmd/migrate )

# ── isolated Redis + database ────────────────────────────────────────────────
redis-server --port "$REDIS_PORT" --save '' --appendonly no --dir "$RUN_DIR" \
  --daemonize no >"$RUN_DIR/redis.log" 2>&1 &
REDIS_PID=$!
for _ in $(seq 1 50); do
  redis-cli -p "$REDIS_PORT" ping >/dev/null 2>&1 && break
  sleep 0.1
done
redis-cli -p "$REDIS_PORT" ping >/dev/null 2>&1 || { echo "redis did not start" >&2; exit 1; }

docker exec "$PG_CONTAINER" psql -U dataflux -d postgres -c "CREATE DATABASE $DB" >/dev/null
DATAFLUX_PG_DSN="$DSN" "$BIN_DIR/migrate" >/dev/null

# ── server ───────────────────────────────────────────────────────────────────
( cd "$RUN_DIR" && exec env \
    DATAFLUX_AUTH_DISABLED=true DATAFLUX_AUTH_ANONYMOUS_EMAIL=e2e@example.com \
    DATAFLUX_PG_DSN="$DSN" DATAFLUX_REDIS_ADDR="127.0.0.1:$REDIS_PORT" \
    DATAFLUX_SERVER_ADDR=":$HTTP_PORT" DATAFLUX_SERVER_GRPC_ADDR=":$GRPC_PORT" TZ=Asia/Shanghai \
    "$BIN_DIR/server" --config /dev/null --metrics-addr "127.0.0.1:$METRICS_PORT" \
    >>"$RUN_DIR/server.log" 2>&1 ) &
SERVER_PID=$!
for _ in $(seq 1 300); do
  curl -sf "http://127.0.0.1:$HTTP_PORT/readyz" >/dev/null 2>&1 && break
  kill -0 "$SERVER_PID" 2>/dev/null || { echo "server exited" >&2; tail -20 "$RUN_DIR/server.log" >&2; exit 1; }
  sleep 0.2
done
curl -sf "http://127.0.0.1:$HTTP_PORT/readyz" >/dev/null || { echo "server not ready" >&2; tail -20 "$RUN_DIR/server.log" >&2; exit 1; }

start_agent() {
  ( cd "$RUN_DIR" && exec env \
      DATAFLUX_SERVER_GRPC_ADDR="127.0.0.1:$GRPC_PORT" \
      DATAFLUX_WORKER_ID="e2e-worker" DATAFLUX_NODE_UID="e2e" DATAFLUX_AGENT_REGION="idc" \
      DATAFLUX_AGENT_STATE_DIR="$RUN_DIR" DATAFLUX_AGENT_WORKER_DIR="$RUN_DIR/work" \
      DATAFLUX_AGENT_ADMIN_ADDR="127.0.0.1:$ADMIN_PORT" \
      "$BIN_DIR/agent" --config /dev/null \
        --rclone-binary "$RCLONE_BINARY" --rc-addr "127.0.0.1:$RC_PORT" \
        --rc-user e2e --rc-pass e2e123 \
        --rclone-config "$RUN_DIR/rclone.conf" --rclone-log "$RUN_DIR/rclone.log" \
        >>"$RUN_DIR/agent.log" 2>&1 ) &
  AGENT_PID=$!
}
wait_connected() {
  for _ in $(seq 1 300); do
    grep -q "agent control connection established" "$RUN_DIR/agent.log" 2>/dev/null && return 0
    sleep 0.1
  done
  return 1
}

# ── boot once to create the Agent schema, then seed the incident state ──────
start_agent
wait_connected || { echo "agent did not connect" >&2; tail -30 "$RUN_DIR/agent.log" >&2; exit 1; }
sleep 2
kill "$AGENT_PID" 2>/dev/null || true
wait "$AGENT_PID" 2>/dev/null || true
AGENT_PID=""

sqlite3 "$RUN_DIR/agent.db" "DELETE FROM result_outbox;"
NOW="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
EXPIRES="$(date -u -d '+1 hour' +%Y-%m-%dT%H:%M:%SZ)"
sqlite3 "$RUN_DIR/agent.db" <<SQL
INSERT OR REPLACE INTO command_receipts(command_id, payload_hash, payload, status, received_at, updated_at)
VALUES ('e2e-orphan-command', X'00', '{}', 'completed', '$NOW', '$NOW');
INSERT OR REPLACE INTO result_outbox(result_id, command_id, result_type, content_type, data, checksum, chunk_size, acked_chunk, created_at, expires_at)
VALUES ('e2e-orphan-result', 'e2e-orphan-command', 'local_mounts', 'application/json', '[]', X'00', 262144, -1, '$NOW', '$EXPIRES');
SQL

# ── observe replay / drop ────────────────────────────────────────────────────
start_agent
wait_connected || { echo "agent did not reconnect" >&2; tail -30 "$RUN_DIR/agent.log" >&2; exit 1; }
sleep 10

PENDING=$(sqlite3 "$RUN_DIR/agent.db" "select count(*) from result_outbox;")
DROPPED=$(grep -c "result dropped by server" "$RUN_DIR/agent.log" || true)
NO_ROWS=$(grep -c "no rows in result set" "$RUN_DIR/agent.log" || true)
CHURN=$(grep -c "agent control connection ended" "$RUN_DIR/agent.log" || true)
SESSIONS=$(grep -c "agent control connection established" "$RUN_DIR/agent.log" || true)
SERVER_DROPS=$(grep -c "dropping an orphaned result chunk" "$RUN_DIR/server.log" || true)
worker_state() {
  local out=""
  for _ in 1 2 3; do
    out=$(docker exec "$PG_CONTAINER" psql -U dataflux -d "$DB" -tAc \
      "select coalesce(connection_state,'?') || '/' || coalesce(health_state,'?') from workers where id='e2e-worker'" 2>/dev/null) || out=""
    [[ -n "$out" ]] && { echo "$out"; return; }
    sleep 0.2
  done
  echo "unknown"
}
WORKER_STATE=$(worker_state)

echo "pending_results=$PENDING dropped_by_agent=$DROPPED no_rows_errors=$NO_ROWS"
echo "control_sessions=$SESSIONS churn_events=$CHURN server_drops=$SERVER_DROPS worker=$WORKER_STATE"

if [[ "$EXPECT" == "dropped" ]]; then
  [[ "$PENDING" == "0" ]]       || { echo "FAIL: orphan still pending" >&2; exit 1; }
  [[ "$DROPPED" -ge 1 ]]        || { echo "FAIL: Agent never dropped the result" >&2; exit 1; }
  [[ "$NO_ROWS" == "0" ]]       || { echo "FAIL: Server still aborts the result stream" >&2; exit 1; }
  [[ "$CHURN" == "0" ]]         || { echo "FAIL: control session churned" >&2; exit 1; }
  echo "PASS: orphaned result dropped, session healthy"
else
  [[ "$PENDING" -ge 1 ]]        || { echo "FAIL: expected the orphan to remain pending" >&2; exit 1; }
  [[ "$NO_ROWS" -ge 3 ]]        || { echo "FAIL: expected repeated no-rows errors" >&2; exit 1; }
  [[ "$CHURN" -ge 3 ]]          || { echo "FAIL: expected repeated reconnect churn" >&2; exit 1; }
  echo "PASS: pre-fix bug reproduced (orphan replayed forever)"
fi
