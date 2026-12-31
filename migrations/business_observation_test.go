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

func TestBusinessObservationQueueBackfillPostgres(t *testing.T) {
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
	schema := pgx.Identifier{fmt.Sprintf("observation_backfill_%d", time.Now().UnixNano())}.Sanitize()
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
		if path >= "000035" {
			break
		}
		contents, err := Files.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		exec(string(contents))
	}
	future := time.Now().UTC().Add(24 * time.Hour).Truncate(time.Microsecond)
	exec(`INSERT INTO tasks(id,name,source_fs,destination_fs,status,schedule,next_run_at,last_run_at,created_at,updated_at) VALUES('cron','cron','','','pending','* * * * *',$1,clock_timestamp(),clock_timestamp(),clock_timestamp())`, future)
	exec(`INSERT INTO tasks(id,name,source_fs,destination_fs,status,scheduled_start_at,next_run_at,created_at,updated_at) VALUES('delayed','delayed','','','pending',$1,$2,clock_timestamp(),clock_timestamp())`, future, future.Add(time.Hour))
	started := time.Now()
	contents, err := Files.ReadFile("000035_business_observation.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	exec(string(contents))
	for _, taskID := range []string{"cron", "delayed"} {
		var queuedAt time.Time
		if err := connection.QueryRow(ctx, `SELECT queued_at FROM observation_queues WHERE task_id=$1 AND closed_at IS NULL`, taskID).Scan(&queuedAt); err != nil {
			t.Fatal(err)
		}
		if taskID == "cron" && (queuedAt.Before(started) || queuedAt.After(time.Now())) {
			t.Fatalf("cron backfill used future cursor or invented historical wait: %s", queuedAt)
		}
		if taskID == "delayed" && !queuedAt.Equal(future) {
			t.Fatalf("delayed backfill = %s, want %s", queuedAt, future)
		}
	}
}

func TestObservationEventsUpgradeDowngradePostgres(t *testing.T) {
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
	exec := func(query string) {
		t.Helper()
		if _, err := connection.Exec(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	apply := func(path string) {
		t.Helper()
		contents, err := Files.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		exec(string(contents))
	}
	schema := pgx.Identifier{fmt.Sprintf("observation_events_%d", time.Now().UnixNano())}.Sanitize()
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
		if path >= "000036" {
			break
		}
		apply(path)
	}
	exec(`INSERT INTO tasks(id,name,source_fs,destination_fs,status,created_at,updated_at) VALUES('active','active','','','running',now(),now()),('history','history','','','running',now(),now())`)
	exec(`UPDATE tasks SET status='completed' WHERE id='history'`)
	var execution string
	if err := connection.QueryRow(ctx, `SELECT execution_id::text FROM observation_executions WHERE task_id='active'`).Scan(&execution); err != nil {
		t.Fatal(err)
	}
	apply("000036_observation_events.up.sql")
	exec(`SELECT observation_project_batch(1000); SELECT observation_reconcile_dispatch(clock_timestamp())`)
	var active string
	var results int
	if err := connection.QueryRow(ctx, `SELECT (SELECT execution_id::text FROM observation_executions WHERE task_id='active'),(SELECT sum(count) FROM observation_results WHERE kind='task')`).Scan(&active, &results); err != nil || active != execution || results != 1 {
		t.Fatalf("baseline changed identity/history: %s/%d, %v", active, results, err)
	}
	apply("000036_observation_events.down.sql")
	exec(`UPDATE tasks SET status='failed' WHERE id='active'`)
	if err := connection.QueryRow(ctx, `SELECT sum(count) FROM observation_results WHERE kind='task'`).Scan(&results); err != nil || results != 2 {
		t.Fatalf("restored synchronous trigger did not close execution: %d, %v", results, err)
	}
	apply("000036_observation_events.up.sql")
	exec(`SELECT observation_project_batch(1000); SELECT observation_reconcile_dispatch(clock_timestamp())`)
	if err := connection.QueryRow(ctx, `SELECT sum(count) FROM observation_results WHERE kind='task'`).Scan(&results); err != nil || results != 2 {
		t.Fatalf("reupgrade recounted baseline terminals: %d, %v", results, err)
	}
}
