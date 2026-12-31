package scheduler

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

// attemptFailureFields reads shard.ErrorDetail, which is JSONB in PostgreSQL.
// A memory-store-only test cannot catch decode/shape drift there (the class of
// bug behind "PG column drift masks memory-store tests"): if scanShard ever
// stops unmarshalling last_error_detail into map[string]any, production logs
// would silently drop technical_message while every unit test stays green.
func TestAttemptFailureFieldsReadsPostgresErrorDetail(t *testing.T) {
	dsn := os.Getenv("DATAFLUX_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DATAFLUX_TEST_PG_DSN is not set")
	}
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect to test database: %v", err)
	}
	defer conn.Close(ctx)
	cleanup := func() {
		_, _ = conn.Exec(ctx, `DELETE FROM shards WHERE task_id = 'task-detail-log';
			DELETE FROM tasks WHERE id = 'task-detail-log'`)
	}
	cleanup()
	t.Cleanup(cleanup)

	pg, err := store.NewPG(ctx, dsn)
	if err != nil {
		t.Fatalf("open PostgreSQL store: %v", err)
	}
	t.Cleanup(pg.Close)
	now := time.Now().UTC()
	if err := pg.CreateTask(&model.Task{
		ID: "task-detail-log", Name: "detail log", SourceFS: "a:", DestinationFS: "b:",
		Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("create task: %v", err)
	}
	if err := pg.CreateShard(&model.Shard{
		ID: "shard-detail-log", TaskID: "task-detail-log", AttemptID: "attempt-detail-log",
		WorkerID: "worker-detail-log", PathPrefix: "232292143", Status: model.ShardStatusFailed,
		LastError: "工作节点操作失败。",
		ErrorDetail: map[string]any{
			"user_message":      "工作节点操作失败。",
			"technical_message": "is a file not a directory",
			"code":              "ERROR_CODE_INTERNAL",
		},
		UpdatedAt: now,
	}); err != nil {
		t.Fatalf("create shard: %v", err)
	}
	shard, ok := pg.GetShard("shard-detail-log")
	if !ok {
		t.Fatal("shard not found after insert")
	}
	if shard.ErrorDetail == nil {
		t.Fatal("PostgreSQL round-trip lost last_error_detail; the failure log would have no technical_message")
	}

	core, observed := observer.New(zapcore.DebugLevel)
	sch := New(pg, WithLogger(zap.New(core)))
	sch.log().Error("scheduler: Agent attempt failed; shard terminal",
		attemptFailureFields(&model.Task{ID: "task-detail-log"}, shard, "worker-detail-log", "attempt-detail-log")...)

	entries := observed.FilterMessage("scheduler: Agent attempt failed; shard terminal").All()
	if len(entries) != 1 {
		t.Fatalf("log entries = %d, want 1", len(entries))
	}
	got := entries[0].ContextMap()
	if got["technical_message"] != "is a file not a directory" {
		t.Fatalf("technical_message = %v, want the value stored in last_error_detail", got["technical_message"])
	}
	if got["error_code"] != "ERROR_CODE_INTERNAL" {
		t.Fatalf("error_code = %v, want ERROR_CODE_INTERNAL", got["error_code"])
	}
}
