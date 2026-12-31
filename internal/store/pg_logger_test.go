package store

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// unreachablePool returns a pool pointed at a closed local port. Queries fail
// deterministically with a connection error, so the list paths exercise their
// injected-logger error branches without a live database.
func unreachablePool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig("postgres://nouser:nopw@127.0.0.1:1/none?sslmode=disable&connect_timeout=1")
	if err != nil {
		t.Fatalf("parse config: %v", err)
	}
	cfg.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("new pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// TestWithPGLoggerCapturesInjectedRecords proves PG logs through the logger
// injected with WithPGLogger rather than the global logger. Both a direct
// method site (ListTasks) and the shared collectTasks helper path
// (ListTaskSummaries → listTaskSummaries error branch) are exercised.
func TestWithPGLoggerCapturesInjectedRecords(t *testing.T) {
	core, observed := observer.New(zapcore.DebugLevel)
	pg := &PG{lg: zap.NewNop(), pool: unreachablePool(t)}
	WithPGLogger(zap.New(core))(pg)

	if got := pg.ListTasks(); len(got) != 0 {
		t.Fatalf("ListTasks returned %d tasks, want empty on error", len(got))
	}
	if got := pg.ListTaskSummaries(); len(got) != 0 {
		t.Fatalf("ListTaskSummaries returned %d tasks, want empty on error", len(got))
	}

	entries := observed.FilterMessage("store: listing tasks failed").All()
	if len(entries) != 1 {
		t.Fatalf("captured %d 'listing tasks failed' entries, want 1: %+v", len(entries), observed.All())
	}
	if entries[0].Level != zapcore.ErrorLevel {
		t.Fatalf("list error level = %s, want error", entries[0].Level)
	}
	if msg := observed.FilterMessage("store: listing task summaries failed").All(); len(msg) != 1 {
		t.Fatalf("captured %d 'listing task summaries failed' entries, want 1", len(msg))
	}
	// The injected logger must be the sink: no connection-refused text needs to
	// prove it, but the field ordering confirms the real error was attached.
	if errField := entries[0].ContextMap()["error"]; errField == nil ||
		!strings.Contains(errField.(string), "connect") && !strings.Contains(errField.(string), "connection") {
		t.Fatalf("error field = %v, want the underlying connect error", errField)
	}
}

// TestPGWithoutLoggerIsSilentBeforeSetup pins the pre-Setup fallback: a PG
// built without WithPGLogger uses Nop and must not panic on the error path.
// After logging.Setup, NewPG requires an injected logger.
func TestPGWithoutLoggerIsSilentBeforeSetup(t *testing.T) {
	pg := &PG{pool: unreachablePool(t)}
	if got := pg.ListTasks(); len(got) != 0 {
		t.Fatalf("ListTasks returned %d tasks, want empty on error", len(got))
	}
}

// TestNewPGLogsPoolLimits asserts NewPG emits one "pg pool configured" record
// per pool with the effective cap, and that the DSN's connect_timeout reaches
// the business pool's connection config.
func TestNewPGLogsPoolLimits(t *testing.T) {
	dsn := os.Getenv("DATAFLUX_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DATAFLUX_TEST_PG_DSN is not set")
	}
	// Force a known pool cap and a connect timeout regardless of the test DSN,
	// so the assertion does not depend on the harness DSN's query string.
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	dsn = dsn + sep + "pool_max_conns=7&connect_timeout=5"

	core, observed := observer.New(zapcore.DebugLevel)
	pg, err := NewPG(context.Background(), dsn, WithPGLogger(zap.New(core)))
	if err != nil {
		t.Fatalf("NewPG: %v", err)
	}
	defer pg.Close()

	if got := pg.pool.Config().ConnConfig.ConnectTimeout; got != 5*time.Second {
		t.Fatalf("business ConnectTimeout = %v, want 5s", got)
	}
	if got := pg.pool.Config().MaxConns; got != 7 {
		t.Fatalf("business MaxConns = %d, want 7 (from pool_max_conns)", got)
	}
	entries := observed.FilterMessage("pg pool configured").All()
	if len(entries) != 4 {
		t.Fatalf("captured %d pool-config entries, want 4: %+v", len(entries), observed.All())
	}
	seen := map[string]int32{}
	for _, entry := range entries {
		fields := entry.ContextMap()
		name, _ := fields["pool"].(string)
		maxConns, _ := fields["max_conns"].(int32)
		seen[name] = maxConns
	}
	if seen["business"] != 7 || seen["projection"] != 2 || seen["lease"] != 2 || seen["inventory"] != 1 {
		t.Fatalf("pool caps = %+v, want business=7 projection=2 lease=2 inventory=1", seen)
	}
}
