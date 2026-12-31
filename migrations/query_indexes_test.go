package dbmigrations

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/model"
)

// queryIndexSpec describes one index and the query it is supposed to serve.
type queryIndexSpec struct {
	migration string
	index     string
	query     string
	args      []any
	// ordered means the plan must not contain a Sort: the index provides the
	// ORDER BY as well as the filter.
	ordered bool
}

var queryIndexes = []queryIndexSpec{
	{
		"000045_shard_events_command_lookup_index", "shard_events_command_lookup_idx",
		`SELECT payload FROM shard_events WHERE command_id=$1 AND event_type='command_result' ORDER BY received_at DESC LIMIT 1`,
		[]any{"command-1999"}, true,
	},
	{
		"000046_shards_attempt_lookup", "shards_attempt_idx",
		`SELECT id FROM shards WHERE attempt_id=$1 AND assignment_version=1 AND scheduler_epoch=1`,
		[]any{"attempt-1999"}, false,
	},
	{
		"000047_agent_commands_attempt_lookup", "agent_commands_attempt_idx",
		`SELECT command_id FROM agent_commands WHERE attempt_id=$1 AND command_type='stop_job'`,
		[]any{"attempt-1999"}, false,
	},
	{
		"000048_result_sessions_command_lookup", "result_sessions_command_idx",
		`SELECT result_id FROM result_sessions WHERE command_id=$1`,
		[]any{"command-1999"}, false,
	},
	{
		"000049_result_sessions_worker_resume", "result_sessions_worker_status_created_idx",
		`SELECT result_id, last_contiguous_chunk FROM result_sessions WHERE worker_id=$1 AND status='receiving' AND last_contiguous_chunk>=0 ORDER BY created_at`,
		[]any{"index-worker"}, true,
	},
	{
		"000050_result_sessions_expiration", "result_sessions_expires_at_idx",
		`SELECT result_id FROM result_sessions WHERE expires_at<=$1`,
		[]any{time.Now().UTC()}, false,
	},
	{
		"000051_observation_execution_history", "observation_executions_task_started_idx",
		`SELECT result, started_at, ended_at, phase, COUNT(*) OVER () FROM observation_executions WHERE task_id=$1 ORDER BY started_at DESC NULLS LAST, execution_id DESC LIMIT 10`,
		[]any{"task-1999"}, true,
	},
	{
		"000052_shards_worker_active", "shards_worker_active_idx",
		`SELECT COUNT(*) FROM shards WHERE worker_id=$1 AND status IN (` + model.ShardStatusSQLList(model.ActiveShardStatuses()) + `)`,
		[]any{"index-worker"}, false,
	},
	{
		"000044_shards_task_id_id_index", "shards_task_id_id_idx",
		`SELECT id FROM shards WHERE task_id=$1 AND id>$2 ORDER BY id LIMIT 1000`,
		[]any{"task-1999", ""}, true,
	},
	{
		"000053_tasks_pending_dispatch", "tasks_pending_dispatch_idx",
		`SELECT id FROM tasks WHERE status='pending' ORDER BY priority DESC, created_at ASC`,
		nil, true,
	},
	{
		"000054_tasks_schedule_poll", "tasks_scheduled_created_idx",
		`SELECT id FROM tasks WHERE schedule<>'' ORDER BY created_at ASC`,
		nil, true,
	},
	{
		"000055_shard_events_structured_errors", "shard_events_attempt_error_idx",
		`SELECT event_id FROM shard_events WHERE attempt_id=$1 AND payload ? 'error' AND jsonb_typeof(payload->'error')='object' AND payload->'error'<>'{}'::jsonb ORDER BY received_at DESC, event_id DESC LIMIT 20`,
		[]any{"attempt-1999"}, true,
	},
	{
		"000057_tasks_manifest_download_uploading", "tasks_manifest_download_uploading_idx",
		`UPDATE tasks SET manifest_download_status='failed', manifest_download_error=$1, manifest_download_updated_at=$2 WHERE manifest_download_status='uploading'`,
		[]any{"interrupted", time.Now().UTC()}, false,
	},
	{
		"000066_agent_commands_worker_job_lookup", "agent_commands_worker_updated_idx",
		`SELECT command_id FROM agent_commands WHERE worker_id=$1 AND updated_at >= $2`,
		[]any{"index-worker", time.Now().UTC().Add(-24 * time.Hour)}, false,
	},
	{
		// The batched retention delete in store.CleanupObservations selects the
		// oldest eligible rows. Mirror it exactly: ORDER BY received_at alone and
		// ordered=true. A ctid tiebreak is not an index column and turns this into
		// Seq Scan + Sort (or an incremental sort that reads every expired row),
		// and with ordered=false the planner test would accept that silently.
		"000067_shard_events_received_at_index", "shard_events_received_at_idx",
		`SELECT ctid FROM shard_events record WHERE received_at < $1
		   AND (record.command_id IS NULL OR NOT EXISTS (SELECT 1 FROM agent_commands c
		        WHERE c.command_id=record.command_id AND c.status IN (` + agentcontract.NonTerminalCommandStatusSQL + `)))
		 ORDER BY received_at LIMIT 1000`,
		[]any{time.Now().UTC().Add(10 * time.Minute)}, true,
	},
	{
		"000074_agent_commands_terminal_updated_index", "agent_commands_terminal_updated_idx",
		`SELECT ctid FROM agent_commands record WHERE updated_at < $1
		   AND record.status IN (` + agentcontract.TerminalCommandStatusSQL + `)
		   AND record.command_type <> 'upgrade_agent'
		   AND NOT EXISTS (SELECT 1 FROM shard_events event WHERE event.command_id=record.command_id)
		   AND NOT EXISTS (SELECT 1 FROM result_sessions session WHERE session.command_id=record.command_id)
		   AND NOT EXISTS (SELECT 1 FROM independent_rcd_assignments assignment
		                   WHERE assignment.command_id=record.command_id OR assignment.stop_command_id=record.command_id)
		 ORDER BY updated_at LIMIT 1000`,
		[]any{time.Now().UTC().Add(10 * time.Minute)}, true,
	},
}

// plainQueryIndexes are query indexes built with a PLAIN create.
//
// They are verified by the same lifecycle test (valid + actually chosen by the
// planner) but not by the single-statement rule, which exists because
// CREATE INDEX CONCURRENTLY cannot run inside the implicit transaction a
// migration file is executed in. diff_manifest_tasks is not agent_commands: its
// existing indexes (000020, 000024) are plain and the table holds insight tasks,
// not shard-scale rows.
var plainQueryIndexes = []queryIndexSpec{
	{
		"000065_diff_manifest_export_attrs", "diff_manifest_tasks_non_terminal_idx",
		`SELECT id FROM diff_manifest_tasks WHERE status IN ('pending','listing','attributing') ORDER BY updated_at`,
		nil, true,
	},
}

func TestQueryIndexMigrationsAreConcurrentSingleStatements(t *testing.T) {
	for _, index := range queryIndexes {
		t.Run(index.migration, func(t *testing.T) {
			for _, direction := range []string{"up", "down"} {
				contents, err := Files.ReadFile(index.migration + "." + direction + ".sql")
				if err != nil {
					t.Fatal(err)
				}
				lines := []string{}
				for _, line := range strings.Split(string(contents), "\n") {
					if !strings.HasPrefix(strings.TrimSpace(line), "--") {
						lines = append(lines, line)
					}
				}
				statement := strings.TrimSpace(strings.Join(lines, "\n"))
				prefix := "CREATE INDEX CONCURRENTLY " + index.index
				if direction == "down" {
					prefix = "DROP INDEX CONCURRENTLY " + index.index
					if index.migration == "000044_shards_task_id_id_index" || index.migration == "000045_shard_events_command_lookup_index" {
						prefix = "DROP INDEX IF EXISTS " + index.index
					}
				}
				if !strings.HasPrefix(statement, prefix) || strings.Count(statement, ";") != 1 || !strings.HasSuffix(statement, ";") {
					t.Fatalf("%s migration must contain one concurrent index statement: %s", direction, statement)
				}
			}
		})
	}
}

func TestQueryIndexMigrationLifecyclePostgres(t *testing.T) {
	dsn := os.Getenv("DATAFLUX_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DATAFLUX_TEST_PG_DSN is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	connection, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close(context.Background())
	schemaName := fmt.Sprintf("query_indexes_%d", time.Now().UnixNano())
	schema := pgx.Identifier{schemaName}.Sanitize()
	if _, err := connection.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := connection.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	}()
	if _, err := connection.Exec(ctx, "SET search_path TO "+schema); err != nil {
		t.Fatal(err)
	}
	schemaDSN := dsn + " search_path=" + schemaName
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		parsed, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		params := parsed.Query()
		params.Set("search_path", schemaName)
		parsed.RawQuery = params.Encode()
		schemaDSN = parsed.String()
	}
	if err := Down(ctx, schemaDSN, 43); err != nil {
		t.Fatalf("initialize previous schema: %v", err)
	}
	seedQueryIndexFixtures(t, ctx, connection)
	for pass := 0; pass < 2; pass++ {
		upstreamIndexes := map[string]uint32{}
		if pass == 1 {
			if err := Down(ctx, schemaDSN, 45); err != nil {
				t.Fatalf("initialize development schema: %v", err)
			}
			for _, name := range []string{"shards_task_id_id_idx", "shard_events_command_lookup_idx"} {
				var identifier uint32
				if err := connection.QueryRow(ctx, `SELECT to_regclass($1)::oid`, name).Scan(&identifier); err != nil {
					t.Fatal(err)
				}
				upstreamIndexes[name] = identifier
			}
		}
		if err := Up(ctx, schemaDSN); err != nil {
			t.Fatalf("upgrade pass %d: %v", pass, err)
		}
		if err := Up(ctx, schemaDSN); err != nil {
			t.Fatalf("idempotent upgrade: %v", err)
		}
		seedManifestDownloadUploading(t, ctx, connection)
		for name, expected := range upstreamIndexes {
			var identifier uint32
			if err := connection.QueryRow(ctx, `SELECT to_regclass($1)::oid`, name).Scan(&identifier); err != nil || identifier != expected {
				t.Fatalf("upstream index %s was replaced: got=%d want=%d error=%v", name, identifier, expected, err)
			}
		}
		for _, index := range append(append([]queryIndexSpec{}, queryIndexes...), plainQueryIndexes...) {
			t.Run(fmt.Sprintf("pass_%d/%s", pass, index.index), func(t *testing.T) {
				var valid bool
				if err := connection.QueryRow(ctx, `SELECT indisvalid AND indisready FROM pg_index WHERE indexrelid=to_regclass($1)`, index.index).Scan(&valid); err != nil || !valid {
					t.Fatalf("index valid=%t: %v", valid, err)
				}
				assertQueryIndex(t, ctx, connection, index.index, index.ordered, index.query, index.args...)
			})
		}
		var duplicates int
		if err := connection.QueryRow(ctx, `SELECT COUNT(*) FROM pg_index current_index
			JOIN pg_index other_index ON current_index.indrelid=other_index.indrelid
			  AND current_index.indexrelid<other_index.indexrelid
			  AND current_index.indkey=other_index.indkey
			  AND current_index.indclass=other_index.indclass
			  AND current_index.indcollation=other_index.indcollation
			  AND current_index.indoption=other_index.indoption
			  AND COALESCE(current_index.indpred::text,'')=COALESCE(other_index.indpred::text,'')
			  AND COALESCE(current_index.indexprs::text,'')=COALESCE(other_index.indexprs::text,'')
			JOIN pg_class relation ON relation.oid=current_index.indrelid
			WHERE relation.relnamespace=current_schema()::regnamespace`).Scan(&duplicates); err != nil || duplicates != 0 {
			t.Fatalf("duplicate query indexes=%d: %v", duplicates, err)
		}
		if pass == 1 {
			if err := Down(ctx, schemaDSN, 45); err != nil {
				t.Fatalf("rollback to development schema: %v", err)
			}
			for _, index := range queryIndexes {
				var present bool
				if err := connection.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, index.index).Scan(&present); err != nil || present != (upstreamIndexes[index.index] != 0) {
					t.Fatalf("index %s present after rollback to 45=%t: %v", index.index, present, err)
				}
			}
		}
		if err := Down(ctx, schemaDSN, 43); err != nil {
			t.Fatalf("rollback pass %d: %v", pass, err)
		}
		for _, index := range queryIndexes {
			var removed bool
			if err := connection.QueryRow(ctx, `SELECT to_regclass($1) IS NULL`, index.index).Scan(&removed); err != nil || !removed {
				t.Fatalf("index %s removed=%t: %v", index.index, removed, err)
			}
		}
	}
	if err := Up(ctx, schemaDSN); err != nil {
		t.Fatal(err)
	}
	assertQueryIndex(t, ctx, connection, "shard_events_command_lookup_idx", false,
		`SELECT 1 FROM shard_events WHERE command_id=$1`, "command-1999")
	if _, err := connection.Exec(ctx, `SET plan_cache_mode=force_generic_plan; PREPARE index_event_lookup(text,text) AS SELECT payload FROM shard_events WHERE command_id=$1 AND event_type=$2 ORDER BY received_at DESC LIMIT 1`); err != nil {
		t.Fatal(err)
	}
	assertQueryIndex(t, ctx, connection, "shard_events_command_lookup_idx", true,
		`EXECUTE index_event_lookup('command-1999','command_result')`)
	// The active-shard queries inline the status list instead of binding a
	// text[]: a bound array cannot prove the partial index predicate once PG
	// falls back to a generic plan. Each PREPARE sets the mode itself so the
	// assertions do not depend on an earlier statement in this test.
	activeStatuses := model.ShardStatusSQLList(model.ActiveShardStatuses())
	if _, err := connection.Exec(ctx, `SET plan_cache_mode=force_generic_plan; PREPARE active_worker(text) AS SELECT COUNT(*) FROM shards WHERE worker_id=$1 AND status IN (`+activeStatuses+`)`); err != nil {
		t.Fatal(err)
	}
	assertQueryIndex(t, ctx, connection, "shards_worker_active_idx", false,
		`EXECUTE active_worker('index-worker')`)
	if _, err := connection.Exec(ctx, `SET plan_cache_mode=force_generic_plan; PREPARE active_task_worker(text,text) AS SELECT COUNT(*) FROM shards WHERE task_id=$1 AND worker_id=$2 AND status IN (`+activeStatuses+`)`); err != nil {
		t.Fatal(err)
	}
	assertQueryIndex(t, ctx, connection, "shards_task_worker_active_idx", false,
		`EXECUTE active_task_worker('task-1999','index-worker')`)
	var payload []byte
	if err := connection.QueryRow(ctx, queryIndexes[0].query, queryIndexes[0].args...).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	var result struct {
		Slot int `json:"slot"`
	}
	if err := json.Unmarshal(payload, &result); err != nil || result.Slot != 19999 {
		t.Fatalf("latest result=%s: %v", payload, err)
	}
}

func seedManifestDownloadUploading(t *testing.T, ctx context.Context, connection *pgx.Conn) {
	t.Helper()
	if _, err := connection.Exec(ctx, `UPDATE tasks SET manifest_download_status='uploading', manifest_download_updated_at=now() WHERE id='task-1999'`); err != nil {
		t.Fatalf("mark manifest uploading: %v", err)
	}
	if _, err := connection.Exec(ctx, `ANALYZE tasks`); err != nil {
		t.Fatalf("analyze tasks: %v", err)
	}
}

func seedQueryIndexFixtures(t *testing.T, ctx context.Context, connection *pgx.Conn) {
	t.Helper()
	statements := []string{
		`INSERT INTO workers(id,rc_addr,last_seen) VALUES('index-worker','http://index-worker',now())`,
		`INSERT INTO tasks(id,name,source_fs,destination_fs,status,schedule,priority,created_at,updated_at)
		 SELECT 'task-'||ordinal,'index fixture','source:','destination:',
		 CASE WHEN ordinal=1999 THEN 'pending' ELSE 'completed' END,
		 CASE WHEN ordinal=1998 THEN '* * * * *' ELSE '' END,ordinal%10,
		 now()-ordinal*interval '1 minute',now() FROM generate_series(1,2000) ordinal`,
		`INSERT INTO shards(id,task_id,status,worker_id,updated_at,assignment_version,scheduler_epoch)
		 SELECT 'shard-'||ordinal,'task-'||ordinal,CASE WHEN ordinal=1999 THEN 'running' ELSE 'succeeded' END,
		 'index-worker',now(),1,1 FROM generate_series(1,2000) ordinal`,
		`INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status)
		 SELECT 'attempt-'||ordinal,'shard-'||ordinal,1,'index-worker',1,1,
		 CASE WHEN ordinal=1999 THEN 'running' ELSE 'succeeded' END FROM generate_series(1,2000) ordinal`,
		`UPDATE shards SET attempt_id='attempt-'||substring(id FROM 7)`,
		// updated_at is staggered by hour so a time-window predicate is selective,
		// which is what the resume sweep's lookback query is.
		`INSERT INTO agent_commands(command_id,worker_id,command_scope,resource_type,attempt_id,assignment_version,scheduler_epoch,command_type,payload,payload_hash,status,updated_at)
		 SELECT 'command-'||ordinal,'index-worker','attempt','shard','attempt-'||ordinal,1,1,'stop_job','{}','hash','completed',
		        now()-ordinal*interval '1 hour'
		 FROM generate_series(1,2000) ordinal`,
		// Worker-scoped terminal commands have no events, results or assignments;
		// they give the terminal-retention query rows that pass its FK guards.
		`INSERT INTO agent_commands(command_id,worker_id,command_scope,resource_type,scheduler_epoch,command_type,payload,payload_hash,status,updated_at)
		 SELECT 'terminal-command-'||ordinal,'index-worker','worker','worker',1,'query_local_mounts','{}','hash','completed',
		        now()-ordinal*interval '1 hour'
		 FROM generate_series(1,20000) ordinal`,
		`INSERT INTO shard_events(event_id,worker_id,agent_epoch,durable_sequence,event_type,attempt_id,command_id,payload,received_at)
		 SELECT 'event-'||ordinal,'index-worker','index-epoch',ordinal,
		 CASE WHEN ordinal>18000 THEN 'command_result' ELSE 'attempt_state' END,
		 'attempt-'||((ordinal-1)%2000+1),'command-'||((ordinal-1)%2000+1),
		 jsonb_build_object('slot',ordinal)||CASE WHEN ordinal%100=99 THEN '{"error":{"reason":"fixture"}}'::jsonb ELSE '{}'::jsonb END,
		 now()+ordinal*interval '1 second' FROM generate_series(1,20000) ordinal`,
		`INSERT INTO result_sessions(result_id,worker_id,command_id,last_contiguous_chunk,storage_uri,status,expires_at,created_at)
		 SELECT 'result-'||ordinal,'index-worker','command-'||ordinal,0,'',
		 CASE WHEN ordinal=1999 THEN 'receiving' ELSE 'complete' END,
		 now()+CASE WHEN ordinal=1999 THEN interval '-1 hour' ELSE interval '1 hour' END,
		 now()-ordinal*interval '1 second' FROM generate_series(1,2000) ordinal`,
		`INSERT INTO observation_executions(task_id,task_type,started_at,ended_at,result,phase)
		 SELECT 'task-'||ordinal,'sync',now()-interval '1 hour',now(),'success','completed' FROM generate_series(1,2000) ordinal`,
		// The resume sweep only ever asks for non-terminal rows, so the index is
		// selective only when terminal rows dominate.
		`INSERT INTO diff_manifest_tasks(id,name,source_fs,destination_fs,manifest_fs,list_type,source_list_mode,destination_list_mode,status,source_status,destination_status,created_at,updated_at)
		 SELECT 'diff-'||ordinal,'index fixture','source:','destination:','','all_files','','',
		        CASE WHEN ordinal=1999 THEN 'listing' ELSE 'completed' END,
		        'pending','pending',now(),now()-ordinal*interval '1 minute'
		 FROM generate_series(1,2000) ordinal`,
		`ANALYZE tasks, shards, shard_attempts, agent_commands, shard_events, result_sessions, observation_executions, diff_manifest_tasks`,
	}
	for _, statement := range statements {
		if _, err := connection.Exec(ctx, statement); err != nil {
			t.Fatalf("seed query index fixtures: %v", err)
		}
	}
}

func assertQueryIndex(t *testing.T, ctx context.Context, connection *pgx.Conn, index string, ordered bool, query string, args ...any) {
	t.Helper()
	var encoded []byte
	if err := connection.QueryRow(ctx, "EXPLAIN (FORMAT JSON, COSTS OFF) "+query, args...).Scan(&encoded); err != nil {
		t.Fatal(err)
	}
	var plans []struct {
		Plan queryIndexPlan `json:"Plan"`
	}
	if err := json.Unmarshal(encoded, &plans); err != nil || len(plans) != 1 {
		t.Fatalf("decode plan %s: %v", encoded, err)
	}
	usesIndex, sorts := plans[0].Plan.inspect(index)
	if !usesIndex || (ordered && sorts) {
		t.Fatalf("want index %s, ordered=%t: %s", index, ordered, encoded)
	}
}

type queryIndexPlan struct {
	NodeType string           `json:"Node Type"`
	Index    string           `json:"Index Name"`
	Plans    []queryIndexPlan `json:"Plans"`
}

func (plan queryIndexPlan) inspect(index string) (usesIndex, sorts bool) {
	usesIndex = plan.Index == index
	sorts = strings.Contains(plan.NodeType, "Sort")
	for _, child := range plan.Plans {
		childUsesIndex, childSorts := child.inspect(index)
		usesIndex = usesIndex || childUsesIndex
		sorts = sorts || childSorts
	}
	return usesIndex, sorts
}
