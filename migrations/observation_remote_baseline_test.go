package dbmigrations

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestObservationRemoteBaselinePostgres(t *testing.T) {
	dsn := os.Getenv("DATAFLUX_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DATAFLUX_TEST_PG_DSN is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	connection, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close(context.Background())
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := connection.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	schema := pgx.Identifier{fmt.Sprintf("observation_remote_baseline_%d", time.Now().UnixNano())}.Sanitize()
	exec("CREATE SCHEMA " + schema)
	defer func() {
		_, _ = connection.Exec(context.Background(), "ROLLBACK")
		if _, err := connection.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	}()
	exec("SET search_path TO " + schema)
	paths, err := fs.Glob(Files, "*.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range paths {
		if path == "000035_business_observation.up.sql" {
			exec(`INSERT INTO remotes(id,name,type,params,sync,created_at,updated_at)
              SELECT state,state,'s3','{"dm_region":"baseline"}',jsonb_build_object('id',state,'status',state,'started_at',now()-interval '2 hours','deadline',now()+interval '1 hour','finished_at',CASE WHEN state<>'running' THEN now()-interval '1 hour' END),now(),now()
              FROM unnest(ARRAY['succeeded','failed','timed_out','skipped','running']) state`)
			exec(`INSERT INTO remotes(id,name,type,params,sync,created_at,updated_at) VALUES('deleted','deleted','s3','{"dm_region":"baseline"}',jsonb_build_object('id','deleted','status','failed','started_at',now()-interval '2 hours','deadline',now()-interval '1 hour','finished_at',now()-interval '1 hour'),now(),now())`)
		}
		if path == "000036_observation_events.up.sql" {
			exec(`INSERT INTO remotes(id,name,type,params,sync,created_at,updated_at) VALUES('counted','counted','s3','{"dm_region":"baseline"}',jsonb_build_object('id','counted','status','succeeded','started_at',now(),'deadline',now()+interval '1 hour','finished_at',now()),now(),now())`)
		}
		contents, err := Files.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		exec(string(contents))
	}
	project := func() {
		t.Helper()
		exec(`SELECT observation_project_batch(1000); SELECT observation_reconcile_dispatch(clock_timestamp())`)
	}
	checkResults := func(want int) {
		t.Helper()
		var count int
		if err := connection.QueryRow(ctx, `SELECT COALESCE(sum(count),0) FROM observation_results WHERE kind='remote'`).Scan(&count); err != nil || count != want {
			t.Fatalf("remote results=%d, want %d: %v", count, want, err)
		}
	}
	project()
	checkResults(1)
	var exclusions int
	if err := connection.QueryRow(ctx, `SELECT count(*) FROM observation_remote_sync_exclusions`).Scan(&exclusions); err != nil || exclusions != 5 {
		t.Fatalf("historical exclusions=%d, want 5: %v", exclusions, err)
	}
	exec(`DELETE FROM remotes WHERE id='deleted'`)
	project()
	checkResults(1)
	exec(`UPDATE remotes SET params='{"dm_region":"changed"}',sync=sync::jsonb || jsonb_build_object('finished_at',clock_timestamp()) WHERE id IN ('succeeded','failed','timed_out','skipped')`)
	project()
	checkResults(1)
	exec(`UPDATE remotes SET sync=jsonb_build_object('id',id||'-next','status','running','started_at',now(),'deadline',now()+interval '1 hour') WHERE id IN ('succeeded','failed','timed_out','skipped')`)
	project()
	checkResults(1)
	exec(`UPDATE remotes SET sync=sync::jsonb || jsonb_build_object('status','succeeded','finished_at',now()) WHERE id IN ('succeeded','failed','timed_out','skipped')`)
	project()
	checkResults(5)
	exec(`DELETE FROM remotes WHERE id<>'running'`)
	project()
	checkResults(5)
	exec(`DELETE FROM remotes WHERE id='running'`)
	project()
	checkResults(6)
	exec(`UPDATE observation_events SET processed_at=NULL`)
	project()
	checkResults(6)

	exec(`INSERT INTO tasks(id,name,source_fs,destination_fs,status,created_at,updated_at) VALUES('capture','capture','','','running',now(),now())`)
	project()
	exec(`CREATE TABLE capture_value_calls(count integer NOT NULL); INSERT INTO capture_value_calls VALUES(0);
          ALTER FUNCTION observation_value(tasks) RENAME TO original_task_value;
          CREATE FUNCTION observation_value(value tasks) RETURNS jsonb LANGUAGE plpgsql AS $$
          BEGIN UPDATE capture_value_calls SET count=count+1; RETURN original_task_value(value); END $$`)
	exec(`UPDATE tasks SET bytes_done=bytes_done+1 WHERE id='capture'`)
	var calls, pending int
	if err := connection.QueryRow(ctx, `SELECT count,(SELECT count(*) FROM observation_events WHERE processed_at IS NULL) FROM capture_value_calls`).Scan(&calls, &pending); err != nil || calls != 2 || pending != 0 {
		t.Fatalf("unchanged task evaluated payload %d times, pending=%d: %v", calls, pending, err)
	}
}
