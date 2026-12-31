package store

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// largeHistoryTables grow with every command and event, so a sequential scan
// on any of them inside the task delete stalls the worker reconcile lock.
var largeHistoryTables = map[string]bool{
	"agent_commands":  true,
	"shard_events":    true,
	"result_sessions": true,
}

type explainNode struct {
	NodeType           string        `json:"Node Type"`
	ParentRelationship string        `json:"Parent Relationship"`
	JoinType           string        `json:"Join Type"`
	RelationName       string        `json:"Relation Name"`
	IndexName          string        `json:"Index Name"`
	Plans              []explainNode `json:"Plans"`
}

func walkExplain(node explainNode, visit func(explainNode)) {
	visit(node)
	for _, child := range node.Plans {
		walkExplain(child, visit)
	}
}

func assertPlanAvoidsSeqScan(t *testing.T, name string, raw []byte, wantIndexes ...string) {
	t.Helper()
	var plans []struct {
		Plan explainNode `json:"Plan"`
	}
	if err := json.Unmarshal(raw, &plans); err != nil || len(plans) != 1 {
		t.Fatalf("%s: decode plan %s: %v", name, raw, err)
	}
	used := map[string]bool{}
	walkExplain(plans[0].Plan, func(node explainNode) {
		if node.IndexName != "" {
			used[node.IndexName] = true
		}
		if node.NodeType == "Seq Scan" && largeHistoryTables[node.RelationName] {
			t.Errorf("%s: sequential scan on %s\n%s", name, node.RelationName, raw)
		}
	})
	for _, index := range wantIndexes {
		if !used[index] {
			t.Errorf("%s: plan does not use %s\n%s", name, index, raw)
		}
	}
}

const shardDeletePlanSeedSQL = `
TRUNCATE agent_snapshots, result_sessions, worker_event_cursors, shard_events,
         agent_commands, shard_attempts, scheduler_leases, shards, workers CASCADE;
INSERT INTO workers (id, rc_addr, connection_state, last_seen)
VALUES ('worker-plan', '', 'connected', NOW());
INSERT INTO shards (id, task_id, status, updated_at)
SELECT 'shard-plan-' || g, 'task-plan-' || (g % 50), 'running', NOW()
FROM generate_series(1, 200) g;
INSERT INTO shard_attempts(
	attempt_id, shard_id, attempt_number, worker_id, assignment_version, scheduler_epoch, status
)
SELECT 'attempt-plan-' || g, 'shard-plan-' || g, 1, 'worker-plan', 1, 1, 'running'
FROM generate_series(1, 200) g;
INSERT INTO agent_commands(
	command_id, worker_id, command_scope, resource_type, resource_id, attempt_id,
	assignment_version, scheduler_epoch, command_type, payload, payload_hash, status
)
SELECT 'command-plan-attempt-' || g, 'worker-plan', 'attempt', 'attempt',
       'attempt-plan-' || (g % 200 + 1), 'attempt-plan-' || (g % 200 + 1),
       1, 1, 'start_copy', '{}'::jsonb, '\x01'::bytea, 'completed'
FROM generate_series(1, 2000) g
UNION ALL
SELECT 'command-plan-worker-' || g, 'worker-plan', 'worker', 'worker', 'worker-plan', NULL,
       NULL, 1, 'ping', '{}'::jsonb, '\x01'::bytea, 'completed'
FROM generate_series(1, 50000) g;
INSERT INTO shard_events(
	event_id, worker_id, agent_epoch, durable_sequence, event_type, attempt_id,
	assignment_version, scheduler_epoch, command_id, payload
)
SELECT 'event-plan-attempt-' || g, 'worker-plan', 'epoch-plan', g, 'job_progress',
       'attempt-plan-' || (g % 200 + 1), 1, 1, NULL, '{}'::jsonb
FROM generate_series(1, 2000) g
UNION ALL
SELECT 'event-plan-attempt-command-' || g, 'worker-plan', 'epoch-plan', 2000 + g, 'command_result',
       'attempt-plan-' || (g % 200 + 1), 1, 1, 'command-plan-attempt-' || g, '{}'::jsonb
FROM generate_series(1, 2000) g
UNION ALL
SELECT 'event-plan-worker-' || g, 'worker-plan', 'epoch-plan', 4000 + g, 'command_result',
       NULL, NULL, 1, 'command-plan-worker-' || g, '{}'::jsonb
FROM generate_series(1, 40000) g;
INSERT INTO result_sessions(result_id, worker_id, command_id, storage_uri, status, expires_at)
SELECT 'result-plan-worker-' || g, 'worker-plan', 'command-plan-worker-' || g,
       'pg://result-plan-worker-' || g, CASE WHEN g % 2 = 0 THEN 'complete' ELSE 'receiving' END,
       NOW() + (g - 50) * INTERVAL '1 second'
FROM generate_series(1, 50000) g
UNION ALL
SELECT 'result-plan-attempt-' || g, 'worker-plan', 'command-plan-attempt-' || g,
       'pg://result-plan-attempt-' || g, 'complete', NOW() + INTERVAL '30 minutes'
FROM generate_series(1, 2000) g;
ANALYZE shards, shard_attempts, agent_commands, shard_events, result_sessions`

func TestPostgresTaskShardDeletePlansUseIndexes(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	tx, err := pg.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, shardDeletePlanSeedSQL); err != nil {
		t.Fatalf("seed plan fixtures: %v", err)
	}
	explain := func(name, statement string, args ...any) []byte {
		t.Helper()
		var raw []byte
		if err := tx.QueryRow(ctx, "EXPLAIN (FORMAT JSON) "+statement, args...).Scan(&raw); err != nil {
			t.Fatalf("%s: explain: %v", name, err)
		}
		return raw
	}

	// These history lookups run while the scheduler lease is locked. Both
	// producer lookup and reuse of a delivered cancellation must stay indexed.
	assertPlanAvoidsSeqScan(t, "manifest producers", explain("manifest producers", manifestProducerHistorySQL,
		"worker-plan", "task/manifest", "node", "ledger"), "agent_commands_manifest_operation_idx")
	assertPlanAvoidsSeqScan(t, "reusable cancellation", explain("reusable cancellation", reusableManifestCancelSQL,
		"worker-plan", "node", "ledger", "task/manifest", time.Now()), "agent_commands_manifest_operation_idx")

	deleteIndexes := []string{
		"result_sessions_command_idx",
		"shard_events_attempt_idx",
		"shard_events_command_lookup_idx",
		"agent_commands_attempt_idx",
		"",
	}
	if len(deleteIndexes) != len(taskShardHistoryDeletes) {
		t.Fatalf("expected index list covers %d statements, have %d", len(deleteIndexes), len(taskShardHistoryDeletes))
	}
	for i, statement := range taskShardHistoryDeletes {
		name := "task shard history delete " + strconv.Itoa(i)
		var want []string
		if deleteIndexes[i] != "" {
			want = append(want, deleteIndexes[i])
		}
		assertPlanAvoidsSeqScan(t, name, explain(name, statement, "task-plan-1"), want...)
	}
	assertPlanAvoidsSeqScan(t, "expired result cleanup",
		explain("expired result cleanup", cleanupExpiredResultsSQL, time.Now().UTC()),
		"result_sessions_expires_at_idx")

	// Every deleted parent row fires a foreign key check shaped like the one
	// in ri_triggers.c, and those run from a cached generic plan.
	conn := tx.Conn().PgConn()
	if _, err := conn.Exec(ctx, "SET LOCAL plan_cache_mode = force_generic_plan").ReadAll(); err != nil {
		t.Fatalf("force generic plans: %v", err)
	}
	foreignKeyChecks := []struct{ table, column, index string }{
		{"agent_commands", "attempt_id", "agent_commands_attempt_idx"},
		{"shard_events", "attempt_id", "shard_events_attempt_idx"},
		{"shard_events", "command_id", "shard_events_command_lookup_idx"},
		{"result_sessions", "command_id", "result_sessions_command_idx"},
	}
	for _, check := range foreignKeyChecks {
		name := "foreign key check " + check.table + "." + check.column
		prepare := fmt.Sprintf(
			"PREPARE fk_probe(text) AS SELECT 1 FROM ONLY %s x WHERE $1 OPERATOR(pg_catalog.=) %s FOR KEY SHARE OF x",
			check.table, check.column)
		if _, err := conn.Exec(ctx, prepare).ReadAll(); err != nil {
			t.Fatalf("%s: prepare: %v", name, err)
		}
		var raw []byte
		if err := tx.QueryRow(ctx, "EXPLAIN (FORMAT JSON) EXECUTE fk_probe('probe')",
			pgx.QueryExecModeSimpleProtocol).Scan(&raw); err != nil {
			t.Fatalf("%s: explain: %v", name, err)
		}
		if _, err := conn.Exec(ctx, "DEALLOCATE fk_probe").ReadAll(); err != nil {
			t.Fatalf("%s: deallocate: %v", name, err)
		}
		assertPlanAvoidsSeqScan(t, name, raw, check.index)
	}
}

// The orphan sweep must stay an anti-join. When the planner turns
// NOT IN (SELECT ...) into a SubPlan, a large shards table re-scans every task
// id once per shard row, which took minutes on prod.
func TestPostgresDeleteOrphanShardsPlanAvoidsSubPlan(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var raw []byte
	if err := pg.pool.QueryRow(ctx, "EXPLAIN (FORMAT JSON) "+listOrphanShardTasksSQL).Scan(&raw); err != nil {
		t.Fatalf("explain orphan sweep: %v", err)
	}
	var plans []struct {
		Plan explainNode `json:"Plan"`
	}
	if err := json.Unmarshal(raw, &plans); err != nil || len(plans) != 1 {
		t.Fatalf("decode plan %s: %v", raw, err)
	}
	antiJoin := false
	walkExplain(plans[0].Plan, func(node explainNode) {
		if node.ParentRelationship == "SubPlan" {
			t.Errorf("orphan sweep evaluates a per-row subplan\n%s", raw)
		}
		if node.JoinType == "Anti" {
			antiJoin = true
		}
	})
	if !antiJoin {
		t.Errorf("orphan sweep is not an anti-join\n%s", raw)
	}
}
