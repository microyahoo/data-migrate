package dbmigrations

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestRCDDowngradePreflightPostgres(t *testing.T) {
	dsn := os.Getenv("DATAFLUX_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DATAFLUX_TEST_PG_DSN is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	name := fmt.Sprintf("rcd_downgrade_%d", time.Now().UnixNano())
	schema := pgx.Identifier{name}.Sanitize()
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer conn.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
	isolatedDSN := conn.Config().ConnString()
	if strings.HasPrefix(isolatedDSN, "postgres://") || strings.HasPrefix(isolatedDSN, "postgresql://") {
		separator := "?"
		if strings.Contains(isolatedDSN, "?") {
			separator = "&"
		}
		isolatedDSN += separator + "search_path=" + name
	} else {
		isolatedDSN += " search_path=" + name
	}
	if err := Up(ctx, isolatedDSN); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "SET search_path TO "+schema); err != nil {
		t.Fatal(err)
	}
	exec := func(query string) {
		t.Helper()
		if _, err := conn.Exec(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	assertVersion := func(want uint) {
		t.Helper()
		var version uint
		var dirty bool
		if err := conn.QueryRow(ctx, "SELECT version, dirty FROM schema_migrations").Scan(&version, &dirty); err != nil {
			t.Fatal(err)
		}
		if version != want || dirty {
			t.Fatalf("schema version=%d dirty=%t, want clean version %d", version, dirty, want)
		}
	}
	down := func(target uint) {
		t.Helper()
		if err := Down(ctx, isolatedDSN, target); err != nil {
			t.Fatal(err)
		}
		assertVersion(target)
	}
	assertBlocked := func(current, target uint, message string) {
		t.Helper()
		if err := Down(ctx, isolatedDSN, target); err == nil || !strings.Contains(err.Error(), message) {
			t.Fatalf("downgrade from %d to %d: %v, want %q", current, target, err, message)
		}
		assertVersion(current)
	}

	exec(`INSERT INTO workers(id,rc_addr,last_seen) VALUES ('worker','',now())`)
	exec(`INSERT INTO worker_upgrade_batch_items(batch_id,position,max_concurrent,worker_id,target_version,node_uid,state_store_id)
		VALUES ('00000000-0000-0000-0000-000000000001',1,1,'worker','target','node','ledger')`)
	const waiting = "finish pending 工作节点升级 batches before downgrading"
	assertBlocked(LatestVersion, 58, waiting)
	down(62)
	assertBlocked(62, 61, waiting)
	exec("UPDATE worker_upgrade_batch_items SET decision='withdrawn'")
	if err := Up(ctx, isolatedDSN); err != nil {
		t.Fatal(err)
	}
	assertVersion(LatestVersion)

	exec(`INSERT INTO tasks(id,name,source_fs,destination_fs,status,created_at,updated_at)
		VALUES ('task','task','src:','dst:','running',now(),now())`)
	exec(`INSERT INTO shards(id,task_id,status,worker_id,updated_at) VALUES ('shard','task','running','worker',now())`)
	exec(`INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status)
		VALUES ('attempt','shard',1,'worker',1,1,'running')`)
	exec(`INSERT INTO agent_commands(command_id,worker_id,command_scope,resource_type,attempt_id,assignment_version,scheduler_epoch,command_type,payload,payload_hash,bound_state_store_id)
		VALUES ('command','worker','attempt','shard','attempt',1,1,'start_copy','{}','\x01','ledger')`)
	exec(`INSERT INTO independent_rcd_assignments(shard_id,attempt_id,worker_id,command_id,state_store_id,node_uid,execute_id,observed_execute_id)
		VALUES ('shard','attempt','worker','command','ledger','node','old','new')`)
	const independent = "resolve independent rcd assignments and outstanding ledger-bound Agent commands before downgrading"
	assertBlocked(LatestVersion, 58, independent)
	exec("DELETE FROM independent_rcd_assignments")
	assertBlocked(LatestVersion, 58, independent)
	down(59)
	assertBlocked(59, 58, independent)
	exec("UPDATE agent_commands SET status='completed' WHERE command_id='command'")
	exec(`INSERT INTO agent_commands(command_id,worker_id,command_scope,resource_type,scheduler_epoch,command_type,payload,payload_hash,bound_state_store_id,bound_node_uid)
		VALUES ('cancel','worker','worker','worker',1,'cancel_manifest_operation','{"cancel_manifest_operation":{"job_id":"manifest"}}','\x01','ledger','node')`)
	assertBlocked(59, 58, independent)
	exec("UPDATE workers SET state_store_id='ledger',connection_state='connected' WHERE id='worker'")
	const evidence = "The host was retired and the disk with the ledger was destroyed"
	assertResolutionRejected := func(commandID, ledger, evidence, want string) {
		t.Helper()
		if err := ResolveLostManifestCancellation(ctx, isolatedDSN, commandID, ledger, evidence, false); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("resolve lost cancellation: %v, want %q", err, want)
		}
	}
	assertResolutionRejected("cancel", "ledger", evidence, "still connected")
	assertResolutionRejected("cancel", "other", evidence, "no manifest cancellation matches")
	assertResolutionRejected("command", "ledger", evidence, "no manifest cancellation matches")
	assertResolutionRejected("cancel", "ledger", " ", "evidence are required")
	assertBlocked(59, 58, independent)
	exec("UPDATE workers SET state_store_id='replacement' WHERE id='worker'")
	exec(`UPDATE agent_commands SET last_error='{"previous_detail":"delivery failed"}' WHERE command_id='cancel'`)
	if err := ResolveLostManifestCancellation(ctx, isolatedDSN, "cancel", "ledger", evidence, true); err != nil {
		t.Fatal(err)
	}
	assertBlocked(59, 58, independent)
	if err := ResolveLostManifestCancellation(ctx, isolatedDSN, "cancel", "ledger", evidence, false); err != nil {
		t.Fatal(err)
	}
	var status, reason, recordedEvidence, resolvedBy, previousDetail string
	if err := conn.QueryRow(ctx, `SELECT status,last_error->>'reason',last_error->>'execution_fence',last_error->>'resolved_by',last_error->>'previous_detail'
		FROM agent_commands WHERE command_id='cancel'`).Scan(&status, &reason, &recordedEvidence, &resolvedBy, &previousDetail); err != nil {
		t.Fatal(err)
	}
	if status != "expired" || reason != "manifest_cancel_state_store_lost" || recordedEvidence != evidence || resolvedBy != conn.Config().User || previousDetail != "delivery failed" {
		t.Fatalf("unexpected cancellation audit: %q %q %q %q", status, reason, recordedEvidence, resolvedBy)
	}
	assertResolutionRejected("cancel", "ledger", "different evidence", "already terminal")
	exec(`INSERT INTO agent_commands(command_id,worker_id,command_scope,resource_type,scheduler_epoch,command_type,payload,payload_hash,bound_state_store_id,status,expires_at)
		VALUES ('upgrade','worker','worker','worker',1,'upgrade_agent','{}','\x01','old','unknown',now()-interval '1 hour')`)
	assertBlocked(59, 58, independent)
	resolveUpgrade := func(id, ledger string, dryRun bool) error {
		return ResolveLostWorkerUpgrade(ctx, isolatedDSN, id, ledger, evidence, dryRun)
	}
	for _, target := range [][2]string{{"upgrade", "replacement"}, {"cancel", "ledger"}} {
		if err := resolveUpgrade(target[0], target[1], false); err == nil {
			t.Fatalf("accepted mismatched command %v", target)
		}
	}
	exec("UPDATE workers SET state_store_id='old' WHERE id='worker'")
	if err := resolveUpgrade("upgrade", "old", false); err == nil {
		t.Fatal("accepted connected ledger")
	}
	exec("UPDATE workers SET state_store_id='replacement' WHERE id='worker'")
	if err := resolveUpgrade("upgrade", "old", true); err != nil {
		t.Fatal(err)
	}
	assertBlocked(59, 58, independent)
	if err := resolveUpgrade("upgrade", "old", false); err != nil {
		t.Fatal(err)
	}
	var audited bool
	if err := conn.QueryRow(ctx, `SELECT status='expired' AND closed_by='server'
		AND last_error->>'execution_fence'=$1 AND last_error->>'resolved_by'=session_user
		AND last_error->>'reason'='worker_upgrade_state_store_lost'
		FROM agent_commands WHERE command_id='upgrade'`, evidence).Scan(&audited); err != nil || !audited {
		t.Fatalf("upgrade resolution audit=%t err=%v", audited, err)
	}
	down(58)

	if err := Up(ctx, isolatedDSN); err != nil {
		t.Fatal(err)
	}
	assertVersion(LatestVersion)
}

// TestLatestVersionMatchesEmbeddedMigrations guards against adding a
// migration file without bumping LatestVersion/RequiredVersion: the schema
// gate in Check would otherwise let a Server binary start against a database
// that predates the columns its queries depend on (000016 shipped without
// the bump and 000017 nearly repeated it).
func TestLatestVersionMatchesEmbeddedMigrations(t *testing.T) {
	entries, err := fs.ReadDir(Files, ".")
	if err != nil {
		t.Fatal(err)
	}
	highest := uint(0)
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".up.sql") {
			continue
		}
		num, err := strconv.ParseUint(name[:6], 10, 32)
		if err != nil {
			t.Fatalf("malformed migration file name %q: %v", name, err)
		}
		if v := uint(num); v > highest {
			highest = v
		}
	}
	if highest != LatestVersion {
		t.Fatalf("highest embedded migration = %d, LatestVersion = %d; bump the constants when adding migrations", highest, LatestVersion)
	}
	if RequiredVersion > LatestVersion {
		t.Fatalf("RequiredVersion %d exceeds LatestVersion %d", RequiredVersion, LatestVersion)
	}
}

func TestEmbeddedMigrationsHaveUniqueContiguousVersions(t *testing.T) {
	source, err := iofs.New(Files, ".")
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	version, err := source.First()
	if err != nil {
		t.Fatal(err)
	}
	for expected := uint(1); expected <= LatestVersion; expected++ {
		if version != expected {
			t.Fatalf("migration version = %d, want %d", version, expected)
		}
		for _, read := range []func(uint) (io.ReadCloser, string, error){source.ReadUp, source.ReadDown} {
			body, _, err := read(version)
			if err != nil {
				t.Fatal(err)
			}
			body.Close()
		}
		if expected < LatestVersion {
			version, err = source.Next(version)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	if next, err := source.Next(version); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected migration after LatestVersion: version=%d error=%v", next, err)
	}
}

func TestMigrationDSNAcceptsPoolOptionsWithoutRuntimeParameters(t *testing.T) {
	config, err := pgxpool.ParseConfig("postgresql://user:pass@localhost:5432/dataflux?pool_max_conns=10&connect_timeout=5")
	if err != nil {
		t.Fatal(err)
	}
	if config.MaxConns != 10 {
		t.Fatalf("max connections = %d, want 10", config.MaxConns)
	}
	if _, exists := config.ConnConfig.RuntimeParams["pool_max_conns"]; exists {
		t.Fatal("pool_max_conns leaked into PostgreSQL runtime parameters")
	}
}

// A CONCURRENTLY index must live in a file with exactly one statement.
//
// The migrator runs a migration file as a single Exec, which PostgreSQL wraps in
// one implicit transaction, and CREATE INDEX CONCURRENTLY cannot run inside a
// transaction block. A second statement in the same file would therefore fail at
// deploy time -- on the largest table in the schema, with the index left invalid.
// The same rule is enforced for the registered query indexes; this guards the
// migrations that are not in that registry.
func TestConcurrentIndexMigrationsAreSingleStatement(t *testing.T) {
	migrations := []string{
		"000066_agent_commands_worker_job_lookup",
		"000067_shard_events_received_at_index",
		"000069_monitor_events_created",
		"000070_monitor_events_started",
		"000071_monitor_events_finished",
		"000073_unsent_shard_command_expiration",
	}
	for _, name := range migrations {
		t.Run(name, func(t *testing.T) {
			for _, direction := range []string{"up", "down"} {
				contents, err := Files.ReadFile(name + "." + direction + ".sql")
				if err != nil {
					t.Fatal(err)
				}
				var lines []string
				for _, line := range strings.Split(string(contents), "\n") {
					if !strings.HasPrefix(strings.TrimSpace(line), "--") {
						lines = append(lines, line)
					}
				}
				statement := strings.TrimSpace(strings.Join(lines, "\n"))
				wantPrefix := "CREATE INDEX CONCURRENTLY "
				if direction == "down" {
					wantPrefix = "DROP INDEX CONCURRENTLY "
				}
				if !strings.HasPrefix(statement, wantPrefix) {
					t.Fatalf("%s must start with %q: %s", direction, wantPrefix, statement)
				}
				if strings.Count(statement, ";") != 1 || !strings.HasSuffix(statement, ";") {
					t.Fatalf("%s must contain exactly one statement: %s", direction, statement)
				}
			}
		})
	}
}
