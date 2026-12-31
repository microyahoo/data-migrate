// Package dbmigrations owns the versioned PostgreSQL schema used by DataFlux.
package dbmigrations

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"

	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database"
	"github.com/golang-migrate/migrate/v4/database/postgres"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
)

const (
	// 000035/000036 are taken by business observation and observation events on
	// the rebased base; remote allowed users lands after them. 000038 renames
	// tasks.copy_links to links so the column matches rclone's --links flag.
	// 000039 adds the per-task Feishu notification switch and owner email.
	// 000040 adds the append-only task_runs history.
	// 000041 marks shards whose inline paths are confirmed regular files.
	// 000042 adds operator-managed worker pools and tasks.owner_username.
	// 000043 adds the per-task capacity-sharding opt-in.
	//
	// 000044-000055, 000057, 000060, 000061, 000063, 000066, 000067 and 000074 build or drop
	// indexes CONCURRENTLY, which cannot run inside a transaction: run the
	// matching migrator to completion before starting the server, or the server
	// will see an unfinished (invalid) index. Each of those files holds exactly one
	// statement for that reason -- the migrator executes a file as a single Exec
	// inside one implicit transaction.
	//
	// 000044 indexes shards for ordered pagination within a task.
	// 000045 indexes shard_events by command, event type and received time.
	// 000046/000047 index shards and agent_commands by non-null attempt_id.
	// 000048 indexes result_sessions by non-null command_id.
	// 000049/000050 index result_sessions for worker resume and expiration scans.
	// 000051 indexes observation execution history by task and start time.
	// 000052 indexes active shards by worker.
	// 000053 indexes pending tasks in dispatch order.
	// 000054 indexes scheduled tasks by creation time.
	// 000055 indexes shard events with non-empty structured errors by attempt.
	// 000056 adds local manifest download state and object metadata.
	// 000057 indexes in-flight manifest archive uploads for lease failover.
	// 000058 records which writer closed a terminal Agent command.
	// 000059 adds independent rcd assignment recovery and shard retry deadlines.
	// 000060/000061 index unsent starts and manifest operation history concurrently.
	// 000062 adds Worker version reporting and batch upgrade state.
	// 000063 indexes 工作节点升级 command history concurrently.
	// 000064 adds the data-insight export attribute/hash/archive columns.
	// 000065 adds everything the export manifest feature needs on the task row:
	// resume/fencing state, live progress counters, the persisted inline
	// selection, the anomaly list's archive state, and the non-terminal scan
	// index the resume sweep uses.
	// 000066 indexes the resume sweep's per-Worker command lookup concurrently.
	// 000067 indexes shard_events by received_at (concurrently) for retention pruning.
	// 000068 retains execution bindings for optional native task monitoring.
	// 000069-000071 concurrently index the three task monitor event streams.
	// 000072 stores the per-region shared manifest_dir.
	// 000073 indexes pending unbound shard starts in expiration order.
	// 000074 indexes terminal agent_commands for retention pruning.
	LatestVersion   uint = 74
	RequiredVersion uint = 72
)

// Files is embedded so the same immutable migrations are used by the CLI,
// local development and the deployment Job.
//
//go:embed *.up.sql *.down.sql
var Files embed.FS

type SchemaVersionError struct {
	Current  uint
	Expected uint
	Dirty    bool
	Missing  bool
}

func (e *SchemaVersionError) Error() string {
	if e.Missing {
		return fmt.Sprintf("database schema is not initialized; run dataflux-db (required version %d)", e.Expected)
	}
	if e.Dirty {
		return fmt.Sprintf("database schema version %d is dirty; repair the migration before starting the server", e.Current)
	}
	return fmt.Sprintf("database schema version %d is behind required version %d; run the matching dataflux-db binary", e.Current, e.Expected)
}

// Up applies every pending migration. The golang-migrate PostgreSQL driver
// serializes migrators with a PostgreSQL advisory lock.
func Up(ctx context.Context, dsn string) error {
	poolConfig, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return fmt.Errorf("parse postgres DSN: %w", err)
	}
	// Parse through pgxpool so pool_* options are consumed by the client and
	// are not forwarded as PostgreSQL runtime parameters by database/sql.
	db := stdlib.OpenDB(*poolConfig.ConnConfig)
	defer db.Close()
	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("ping postgres: %w", err)
	}

	source, err := iofs.New(Files, ".")
	if err != nil {
		return fmt.Errorf("open embedded migrations: %w", err)
	}
	driver, err := postgres.WithInstance(db, &postgres.Config{MigrationsTable: "schema_migrations"})
	if err != nil {
		return fmt.Errorf("create postgres migration driver: %w", err)
	}
	preflight := &migrationPreflight{Driver: driver, ctx: ctx, db: db, targetVersion: LatestVersion}
	m, err := migrate.NewWithInstance("iofs", source, "postgres", preflight)
	if err != nil {
		return fmt.Errorf("create migrator: %w", err)
	}
	defer func() {
		_, _ = m.Close()
	}()
	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return fmt.Errorf("apply migrations: %w", err)
	}
	return nil
}

// Down migrates down to a specific version.
func Down(ctx context.Context, dsn string, targetVersion uint) error {
	poolConfig, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return fmt.Errorf("parse postgres DSN: %w", err)
	}
	db := stdlib.OpenDB(*poolConfig.ConnConfig)
	defer db.Close()
	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("ping postgres: %w", err)
	}

	source, err := iofs.New(Files, ".")
	if err != nil {
		return fmt.Errorf("open embedded migrations: %w", err)
	}
	driver, err := postgres.WithInstance(db, &postgres.Config{MigrationsTable: "schema_migrations"})
	if err != nil {
		return fmt.Errorf("create postgres migration driver: %w", err)
	}
	preflight := &migrationPreflight{Driver: driver, ctx: ctx, db: db, targetVersion: targetVersion}
	m, err := migrate.NewWithInstance("iofs", source, "postgres", preflight)
	if err != nil {
		return fmt.Errorf("create migrator: %w", err)
	}
	defer func() {
		_, _ = m.Close()
	}()
	if err := m.Migrate(targetVersion); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return fmt.Errorf("migrate to version %d: %w", targetVersion, err)
	}
	return nil
}

type migrationPreflight struct {
	database.Driver
	ctx           context.Context
	db            *sql.DB
	targetVersion uint
}

// Migrate reads Version under the migration lock, before marking any step dirty.
func (p *migrationPreflight) Version() (version int, dirty bool, err error) {
	version, dirty, err = p.Driver.Version()
	if err != nil || dirty {
		return
	}
	if version >= 62 && p.targetVersion < 62 {
		var waiting bool
		if err := p.db.QueryRowContext(p.ctx, `SELECT EXISTS(SELECT FROM worker_upgrade_batch_items WHERE decision='waiting')`).Scan(&waiting); err != nil {
			return version, dirty, err
		}
		if waiting {
			return version, dirty, errors.New("finish pending 工作节点升级 batches before downgrading")
		}
	}
	if version < 59 || p.targetVersion >= 59 {
		return
	}
	// Match the guards in 000059.down.sql before dropping any of its indexes.
	const blockedSQL = `SELECT EXISTS (SELECT 1 FROM independent_rcd_assignments) OR EXISTS (
		SELECT 1 FROM agent_commands WHERE bound_state_store_id IS NOT NULL
		AND status NOT IN ('completed','failed','expired'))`
	var blocked bool
	if err := p.db.QueryRowContext(p.ctx, blockedSQL).Scan(&blocked); err != nil {
		return version, dirty, fmt.Errorf("check independent rcd downgrade guard: %w", err)
	}
	if blocked {
		return version, dirty, errors.New("resolve independent rcd assignments and outstanding ledger-bound Agent commands before downgrading")
	}
	return
}

// Check verifies that the database satisfies this Server binary's minimum
// schema version. Binary compatibility with newer execution state must be
// verified separately. Server startup never applies migrations.
func Check(ctx context.Context, pool *pgxpool.Pool) error {
	var exists bool
	if err := pool.QueryRow(ctx, "SELECT to_regclass('schema_migrations') IS NOT NULL").Scan(&exists); err != nil {
		return fmt.Errorf("locate schema_migrations: %w", err)
	}
	if !exists {
		return &SchemaVersionError{Expected: RequiredVersion, Missing: true}
	}

	var version uint
	var dirty bool
	err := pool.QueryRow(ctx, "SELECT version, dirty FROM schema_migrations LIMIT 1").Scan(&version, &dirty)
	if errors.Is(err, pgx.ErrNoRows) {
		return &SchemaVersionError{Expected: RequiredVersion, Missing: true}
	}
	if err != nil {
		return fmt.Errorf("read schema version: %w", err)
	}
	if dirty || version < RequiredVersion {
		return &SchemaVersionError{Current: version, Expected: RequiredVersion, Dirty: dirty}
	}
	return nil
}
