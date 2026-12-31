#!/usr/bin/env bash
#
# Reproduce the pre-fix single-file scan misplan deterministically.
#
# The production failure:
#   1. the source is a regular file, so the Agent's operations/fsinfo probe is
#      the only way the scan learns "is a file not a directory";
#   2. that probe fails transiently, so the signal is lost;
#   3. lsf on the file root succeeds and prints the file's own name;
#   4. the old Server plans a dir_list root-file shard whose path is relative to
#      a file root, and every copy attempt fails with
#      "is a file not a directory" (after the scheduler's retries).
#
# The script builds SERVER + AGENT from --ref (a commit before the fix) in a
# detached worktree, copies in the current fault-injection harness (the shim and
# the e2e plumbing are test-only and do not exist in the old commit), and runs
# the injection case. A failing test with the production symptom is SUCCESS for
# this script.
#
# Usage:
#   test/e2e/single_file_misplan_repro.sh --ref 689be0d
#   test/e2e/single_file_misplan_repro.sh --ref <old-commit> --dsn <disposable-db-dsn>
#   test/e2e/single_file_misplan_repro.sh --ref <old-commit> --keep
#
# Requires: go, git, a reachable PostgreSQL (see below), and the suite's SFTP
# prerequisites. Without --dsn the script creates and drops a database via the
# local docker container (dataflux-postgres; override with PG_CONTAINER).
# --keep preserves the worktree, database, test temp dirs and log for debugging.
set -uo pipefail

REPO_ROOT="$(git -C "$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)" rev-parse --show-toplevel)"
REF=""
KEEP=0
DSN=""
PG_CONTAINER="${PG_CONTAINER:-dataflux-postgres}"
PG_USER="${PG_USER:-dataflux}"
DB_NAME=""
WORKTREE=""
LOG=""
RUN_WORK=""
MOUNT_DIRS=""

START_TS=$(date +%s)
step() { printf '\n==> [%3ss] %s\n' "$(($(date +%s) - START_TS))" "$*"; }
info() { printf '        %s\n' "$*"; }
warn() { printf '        WARN: %s\n' "$*" >&2; }
mask_dsn() { printf '%s' "$1" | sed -E 's#://([^:/@]+):[^@]*@#://\1:***@#'; }

usage() {
	sed -n '2,40p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
	case "$1" in
	--ref)
		REF="${2:?--ref needs a commit}"
		shift 2
		;;
	--dsn)
		DSN="${2:?--dsn needs a PostgreSQL DSN}"
		shift 2
		;;
	--keep) KEEP=1; shift ;;
	-h | --help)
		usage
		exit 0
		;;
	*)
		echo "unknown argument: $1" >&2
		usage >&2
		exit 2
		;;
	esac
done
if [[ -z "$REF" ]]; then
	usage >&2
	exit 2
fi
command -v go >/dev/null || {
	echo "go is not in PATH" >&2
	exit 2
}
command -v git >/dev/null || {
	echo "git is not in PATH" >&2
	exit 2
}
git -C "$REPO_ROOT" rev-parse --verify --quiet "$REF^{commit}" >/dev/null || {
	echo "ref '$REF' is not a commit in $REPO_ROOT" >&2
	exit 2
}

WORKTREE="$(mktemp -d /tmp/dataflux-misplan-wt-XXXXXX)"
LOG="$(mktemp /tmp/dataflux-misplan-log-XXXXXX)"
rmdir "$WORKTREE" # git worktree add wants to create the directory

cleanup() {
	if [[ "$KEEP" == "1" ]]; then
		printf '\n==> kept for debugging\n'
		info "worktree: $WORKTREE"
		info "log:      $LOG"
		info "test tmp: ${RUN_WORK:-<none>}"
		info "mounts:   ${MOUNT_DIRS:-<none>}"
		info "database: ${DB_NAME:-<external --dsn>}"
		return
	fi
	git -C "$REPO_ROOT" worktree remove --force "$WORKTREE" >/dev/null 2>&1 || rm -rf "$WORKTREE"
	if [[ -n "$DB_NAME" ]]; then
		docker exec "$PG_CONTAINER" psql -U "$PG_USER" -d postgres \
			-c "DROP DATABASE IF EXISTS $DB_NAME" >/dev/null 2>&1
	fi
	# The repro runs with KEEP_E2E_TEMP=true so it can read the old Server/Agent
	# logs; clean up only the directories this run created.
	if [[ -n "$RUN_WORK" ]]; then
		rm -rf "$RUN_WORK"
	fi
	if [[ -n "$MOUNT_DIRS" ]]; then
		# shellcheck disable=SC2086
		rm -rf $MOUNT_DIRS
	fi
	rm -f "$LOG"
}
trap cleanup EXIT

step "configuration"
info "repo:     $REPO_ROOT"
info "ref:      $REF ($(git -C "$REPO_ROOT" show -s --format='%h %s' "$REF"))"
info "keep:     $KEEP"
info "expected: the injection test FAILS with status=failed and last_error=\"is a file not a directory\""
info "          (for the old code, that failure is the reproduction)"

step "create detached worktree at $REF"
if ! git -C "$REPO_ROOT" worktree add --detach "$WORKTREE" "$REF" >/dev/null; then
	echo "git worktree add failed" >&2
	exit 1
fi
info "worktree: $WORKTREE"

step "copy the test-only fault-injection harness into the old tree"
HARNESS_FILES=(
	"test/e2e/faultinject"
	"test/e2e/single_file_fault_injection_test.go"
	"test/e2e/suite_test.go"
	"test/framework/testenv/env.go"
	"test/framework/testenv/local.go"
	"test/framework/clients/server.go"
)
for f in "${HARNESS_FILES[@]}"; do
	cp -R "$REPO_ROOT/$f" "$WORKTREE/$(dirname "$f")/"
	info "copied $f"
done
# The case expects the fixed outcome and waits 2m before reporting the failure;
# this repro only needs the failure message, so shorten the wait.
sed -i 's/s.waitCompleted(task.ID, 2\*time.Minute)/s.waitCompleted(task.ID, 30*time.Second)/' \
	"$WORKTREE/test/e2e/single_file_fault_injection_test.go"
info "shortened waitCompleted from 2m to 30s (message only)"

step "prepare a disposable database"
if [[ -z "$DSN" ]]; then
	if ! command -v docker >/dev/null || ! docker inspect "$PG_CONTAINER" >/dev/null 2>&1; then
		echo "no --dsn and docker container $PG_CONTAINER is not available; pass --dsn <disposable database>" >&2
		exit 2
	fi
	DB_NAME="dataflux_e2e_repro_$$"
	docker exec "$PG_CONTAINER" psql -U "$PG_USER" -d postgres \
		-c "DROP DATABASE IF EXISTS $DB_NAME" >/dev/null 2>&1
	if ! docker exec "$PG_CONTAINER" psql -U "$PG_USER" -d postgres \
		-c "CREATE DATABASE $DB_NAME" >/dev/null; then
		echo "create database $DB_NAME failed" >&2
		exit 1
	fi
	DSN="postgresql://${PG_USER}:dataflux123@127.0.0.1:5432/${DB_NAME}?sslmode=disable"
	info "container: $PG_CONTAINER"
	info "database:  $DB_NAME (will be dropped)"
else
	info "database:  external --dsn (not created or dropped by this script)"
fi
info "dsn:       $(mask_dsn "$DSN")"

step "run the injection case against the old binaries"
info "the test builds server + agent from $REF on its first run (this takes a minute)"
info "the scan's fsinfo is injected to fail once; lsf still lists the file root"
(
	cd "$WORKTREE" &&
		KEEP_E2E_TEMP=true RUN_E2E=true DATAFLUX_PG_DSN="$DSN" \
			go test ./test/e2e -run TestE2ESuite \
			-testify.m 'TestSingleFileFsInfoFailureFallsBackToConfirm' -v
) 2>&1 | tee "$LOG"
test_status=${PIPESTATUS[0]}
info "go test exit status: $test_status (1 is expected)"

step "collect evidence"
RUN_WORK="$(sed -n 's/.*work=\([^ ]*\).*/\1/p' "$LOG" | head -1)"
MOUNT_DIRS="$(sed -n 's/.*Mount dir created: \([^ ]*\).*/\1/p' "$LOG" | tr '\n' ' ')"
TASK_ID="$(grep -oE 'task_[0-9]+' "$LOG" | head -1)"
info "task:     ${TASK_ID:-<not found>}"
info "test tmp: ${RUN_WORK:-<not found>}"

if [[ -n "$RUN_WORK" && -d "$RUN_WORK" ]]; then
	if grep -lq 'injected /operations/fsinfo failure' "$RUN_WORK"/agent-*.log 2>/dev/null; then
		info "injection: Agent log shows the fsinfo failure:"
		grep -h 'injected /operations/fsinfo failure' "$RUN_WORK"/agent-*.log | sed 's/^/          /' | head -2
	else
		warn "Agent log does not show an fsinfo injection"
	fi
	if [[ -f "$RUN_WORK/server.log" ]]; then
		info "old Server scan lines:"
		grep -hE '"msg":"scan: (list top-level|dir_list auto-derived|source is a single file|listing confirmed source|file_list)' \
			"$RUN_WORK/server.log" | tail -n 6 | sed 's/^/          /'
	fi
else
	warn "test temp dir not found; rerun with --keep to preserve logs"
fi

OLD_STATUS=""
OLD_ERROR=""
OLD_PREFIX=""
OLD_PATHS=""
if [[ -n "$DB_NAME" && -n "$TASK_ID" ]] && command -v docker >/dev/null; then
	OLD_STATUS_ERROR="$(docker exec "$PG_CONTAINER" psql -U "$PG_USER" -d "$DB_NAME" -tA \
		-c "SELECT status || ' | ' || COALESCE(last_error,'') FROM tasks WHERE id='$TASK_ID'" 2>/dev/null)"
	OLD_PLAN="$(docker exec "$PG_CONTAINER" psql -U "$PG_USER" -d "$DB_NAME" -tA \
		-c "SELECT COALESCE(path_prefix,'') || ' | ' || COALESCE(paths::text,'') FROM shards WHERE task_id='$TASK_ID' ORDER BY id LIMIT 1" 2>/dev/null)"
	if [[ -z "$OLD_STATUS_ERROR" ]]; then
		info "task row: <not found>"
	else
		OLD_STATUS="${OLD_STATUS_ERROR%% |*}"
		OLD_ERROR="${OLD_STATUS_ERROR#* | }"
		info "task row: status=${OLD_STATUS:-<none>} last_error=${OLD_ERROR:-<none>}"
	fi
	if [[ -z "$OLD_PLAN" ]]; then
		info "shard plan: <not found>"
	else
		OLD_PREFIX="${OLD_PLAN%% |*}"
		OLD_PATHS="${OLD_PLAN#* | }"
		# An empty path_prefix is the abnormal plan: the shard's paths are
		# relative to a file root.
		[[ -z "$OLD_PREFIX" ]] && OLD_PREFIX='"" (empty)'
		info "shard plan: path_prefix=${OLD_PREFIX} paths=${OLD_PATHS}"
	fi
else
	info "shard plan: skipped (external --dsn or no task id)"
fi

step "verdict"
symptom_ok=1
grep -q 'status=failed' "$LOG" || symptom_ok=0
grep -q 'is a file not a directory' "$LOG" || symptom_ok=0
if [[ "$symptom_ok" == "1" ]]; then
	info "REPRODUCED"
	info "the old Server planned a dir_list shard for a file root and the copy failed"
	info "with 'is a file not a directory', exactly like production."
	exit 0
fi

info "NOT REPRODUCED"
info "expected the test to fail with status=failed and 'is a file not a directory'"
if [[ "$KEEP" != "1" ]]; then
	cp "$LOG" /tmp/dataflux-misplan-last.log 2>/dev/null &&
		info "log copied to /tmp/dataflux-misplan-last.log"
fi
if [[ -f "$LOG" ]]; then
	info "last 15 lines of the test output:"
	tail -n 15 "$LOG" | sed 's/^/          /'
fi
exit 1