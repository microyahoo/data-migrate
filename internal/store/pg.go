// Package store contains the PostgreSQL implementation of Store.
package store

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"

	"github.com/microyahoo/dataflux/internal/faultinject"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/observability"
	dbmigrations "github.com/microyahoo/dataflux/migrations"
)

// PG implements Store backed by a PostgreSQL connection pool.
type PG struct {
	maxShardRetries              int
	lg                           *zap.Logger // injected process logger (etcd-style); resolved in NewPG
	pool                         *pgxpool.Pool
	projectionPool               *pgxpool.Pool
	leasePool                    *pgxpool.Pool
	inventoryPool                *pgxpool.Pool
	projectionBatchLimit         atomic.Int32
	observationFailures          atomic.Uint64
	observationPersistedFailures atomic.Uint64
	faults                       faultinject.Injector
	databaseMetrics              *observability.DatabaseMetrics
}

type PGOption func(*PG)

func WithPGMaxShardRetries(n int) PGOption {
	return func(p *PG) { p.maxShardRetries = max(0, n) }
}

// WithPGLogger injects the process logger (etcd-style lg). Without it NewPG
// panics once logging.Setup has run; cmd/server passes logging.L(). Named WithPGLogger
// to avoid colliding with the scheduler/api WithLogger in the same call site.
func WithPGLogger(lg *zap.Logger) PGOption {
	return func(pg *PG) {
		if lg != nil {
			pg.lg = lg
		}
	}
}

func WithPGFaultInjector(injector faultinject.Injector) PGOption {
	return func(pg *PG) {
		if injector != nil {
			pg.faults = injector
		}
	}
}

// log returns the injected logger, falling back to a no-op logger so a PG
// built without WithLogger never panics.
func (p *PG) log() *zap.Logger {
	if p.lg == nil {
		return zap.NewNop()
	}
	return p.lg
}

// NewPG opens a connection pool and verifies the schema version. Schema
// changes are applied only by cmd/migrate before the Server is deployed.
// Pass WithPGLogger to inject the process logger; a missing logger panics once
// logging.Setup has run, and before Setup (unit tests) it falls back to Nop.
func NewPG(ctx context.Context, dsn string, options ...PGOption) (*PG, error) {
	metrics := observability.NewDatabaseMetrics()
	poolConfig, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("pgxpool.ParseConfig: %w", err)
	}
	poolConfig.ConnConfig.Tracer = metrics.PostgresTracer("business")
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, fmt.Errorf("pgxpool.New: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("pg ping: %w", err)
	}
	if err := dbmigrations.Check(ctx, pool); err != nil {
		pool.Close()
		return nil, fmt.Errorf("pg schema gate: %w", err)
	}
	// Agent command results are stored directly in PostgreSQL BYTEA columns.
	// This keeps results durable and visible to both active/standby Server Pods
	// without relying on a local filesystem.
	projectionConfig := pool.Config().Copy()
	projectionConfig.MaxConns = 2
	projectionConfig.MinConns = 0
	projectionConfig.ConnConfig.Tracer = metrics.PostgresTracer("projection")
	projectionPool, err := pgxpool.NewWithConfig(ctx, projectionConfig)
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("create observation pool: %w", err)
	}
	metrics.RegisterPostgres("business", pool)
	metrics.RegisterPostgres("projection", projectionPool)
	// The observation transaction holds a projection connection for its whole
	// batch. Take the final lease fence on a dedicated tiny pool instead of
	// the business pool, so a saturated API pool cannot stall projection and
	// two observers cannot deadlock waiting for the projection pool's second
	// connection.
	leaseConfig := pool.Config().Copy()
	leaseConfig.MaxConns = 2
	leaseConfig.MinConns = 0
	leaseConfig.ConnConfig.Tracer = metrics.PostgresTracer("lease")
	leasePool, err := pgxpool.NewWithConfig(ctx, leaseConfig)
	if err != nil {
		projectionPool.Close()
		pool.Close()
		return nil, fmt.Errorf("create lease lock pool: %w", err)
	}
	inventoryConfig := pool.Config().Copy()
	inventoryConfig.MaxConns = 1
	inventoryConfig.MinConns = 0
	inventoryConfig.MinIdleConns = 0
	inventoryConfig.ConnConfig.Tracer = metrics.PostgresTracer("inventory")
	inventoryPool, err := pgxpool.NewWithConfig(ctx, inventoryConfig)
	if err != nil {
		leasePool.Close()
		projectionPool.Close()
		pool.Close()
		return nil, fmt.Errorf("create inventory pool: %w", err)
	}
	metrics.RegisterPostgres("inventory", inventoryPool)
	metrics.RegisterPostgres("lease", leasePool)
	pg := &PG{maxShardRetries: model.DefaultMaxShardRetries, pool: pool, projectionPool: projectionPool, leasePool: leasePool, inventoryPool: inventoryPool, faults: faultinject.Noop{}, databaseMetrics: metrics}
	for _, option := range options {
		option(pg)
	}
	pg.lg = logging.ResolveLogger("store", pg.lg)
	// Log the effective per-pool caps. The business pool size comes from the
	// DSN's pool_max_conns (or the pgx default when unset), while the three
	// dedicated pools are fixed; without this line a saturated pool is
	// indistinguishable from a slow query in the logs.
	for _, pool := range []struct {
		name string
		cfg  *pgxpool.Config
	}{
		{"business", poolConfig},
		{"projection", projectionConfig},
		{"lease", leaseConfig},
		{"inventory", inventoryConfig},
	} {
		pg.log().Info("pg pool configured",
			zap.String("pool", pool.name),
			zap.Int32("max_conns", pool.cfg.MaxConns),
			zap.Int32("min_conns", pool.cfg.MinConns),
			zap.Duration("connect_timeout", pool.cfg.ConnConfig.ConnectTimeout))
	}
	return pg, nil
}

func (p *PG) DatabaseMetrics() *observability.DatabaseMetrics { return p.databaseMetrics }

func (p *PG) Close() {
	if p.leasePool != nil {
		p.leasePool.Close()
	}
	if p.inventoryPool != nil {
		p.inventoryPool.Close()
	}
	if p.projectionPool != nil {
		p.projectionPool.Close()
	}
	p.pool.Close()
}
