package store

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/microyahoo/dataflux/internal/model"
)

func testShardFinalizeSnapshot(t *testing.T, st Store) {
	t.Helper()
	now := time.Now().UTC()
	prefix := fmt.Sprintf("finalize-snapshot-%d", now.UnixNano())

	type shardSpec struct {
		status    model.ShardStatus
		bytesPrev int64
		bytes     int64
		filesPrev int64
		files     int64
		lastError string
		detail    map[string]any
	}
	cases := []struct {
		name   string
		shards []shardSpec
		check  func(t *testing.T, r ShardFinalizeResult)
	}{
		{
			name: "empty",
			check: func(t *testing.T, r ShardFinalizeResult) {
				if !r.AllTerminal || r.ShardCount != 0 || r.BytesDone != 0 {
					t.Fatalf("empty snapshot = %+v", r)
				}
			},
		},
		{
			name: "pending-not-terminal",
			shards: []shardSpec{
				{status: model.ShardStatusSucceeded},
				{status: model.ShardStatusPending},
			},
			check: func(t *testing.T, r ShardFinalizeResult) {
				if r.AllTerminal {
					t.Fatalf("pending shard should keep AllTerminal=false: %+v", r)
				}
			},
		},
		{
			name: "terminal-totals-include-prev",
			shards: []shardSpec{
				{status: model.ShardStatusSucceeded, bytesPrev: 10, bytes: 5, filesPrev: 2, files: 1},
				{status: model.ShardStatusCanceled, bytesPrev: 3, bytes: 0, filesPrev: 1, files: 0},
				{status: model.ShardStatusFailed, bytes: 100, files: 7, lastError: "boom"},
			},
			check: func(t *testing.T, r ShardFinalizeResult) {
				if !r.AllTerminal {
					t.Fatal("expected all-terminal")
				}
				// bytes: (10+5)+(3+0)+100 = 118; files: (2+1)+(1+0)+7 = 11.
				if r.BytesDone != 118 || r.FilesDone != 11 {
					t.Fatalf("totals bytes=%d files=%d, want 118/11", r.BytesDone, r.FilesDone)
				}
				if !r.AnyCanceled || r.FailedShards != 1 || r.InterruptedShards != 0 {
					t.Fatalf("failure mix = %+v", r)
				}
				if !r.FirstFailureFound || r.FirstFailureLastErr != "boom" {
					t.Fatalf("first failure = %+v", r)
				}
			},
		},
		{
			name: "first-informative-skips-empty-interrupted",
			shards: []shardSpec{
				// Lowest id: interrupted, no reason -> skipped for the message.
				{status: model.ShardStatusInterrupted},
				{status: model.ShardStatusFailed, lastError: "real cause"},
			},
			check: func(t *testing.T, r ShardFinalizeResult) {
				if r.FailedShards != 2 || r.InterruptedShards != 1 {
					t.Fatalf("counts = %+v", r)
				}
				if !r.FirstFailureFound || r.FirstFailureLastErr != "real cause" {
					t.Fatalf("first informative failure = %+v", r)
				}
			},
		},
		{
			name: "first-informative-uses-user-and-technical",
			shards: []shardSpec{
				{status: model.ShardStatusFailed, detail: map[string]any{"user_message": "denied", "technical_message": "EACCES"}},
			},
			check: func(t *testing.T, r ShardFinalizeResult) {
				if !r.FirstFailureFound || r.FirstFailureUserMsg != "denied" || r.FirstFailureTechMsg != "EACCES" {
					t.Fatalf("failure detail = %+v", r)
				}
			},
		},
		{
			// Whitespace-only reasons are not informative in either
			// implementation. PG judges "informative" with btrim and Memory with
			// strings.TrimSpace; this case pins that both agree on tab/newline,
			// not just spaces, so the two do not diverge on "\t".
			name: "whitespace-only-reason-is-not-informative",
			shards: []shardSpec{
				{status: model.ShardStatusInterrupted, lastError: "\t"},
				{status: model.ShardStatusInterrupted, lastError: "\n\r "},
				{status: model.ShardStatusFailed, lastError: "real cause"},
			},
			check: func(t *testing.T, r ShardFinalizeResult) {
				if !r.FirstFailureFound || r.FirstFailureLastErr != "real cause" {
					t.Fatalf("whitespace-only reason was treated as informative: %+v", r)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			taskID := prefix + "-" + tc.name
			task := &model.Task{ID: taskID, Owner: prefix, Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now}
			if err := st.CreateTask(task); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				_ = st.DeleteShardsByTask(taskID)
				_ = st.DeleteTask(taskID)
			})
			for i, spec := range tc.shards {
				shard := &model.Shard{
					ID: fmt.Sprintf("%s-s%02d", taskID, i), TaskID: taskID, Status: spec.status,
					BytesDonePrev: spec.bytesPrev, BytesDone: spec.bytes,
					FilesDonePrev: spec.filesPrev, FilesDone: spec.files,
					LastError: spec.lastError, ErrorDetail: spec.detail,
					CreatedAt: now, UpdatedAt: now,
				}
				if err := st.CreateShard(shard); err != nil {
					t.Fatal(err)
				}
			}
			result, err := st.ShardFinalizeSnapshot(taskID)
			if err != nil {
				t.Fatal(err)
			}
			tc.check(t, result)
		})
	}
}

// testShardLiveAndActiveReads pins the status sets both stores answer for the
// rescan guard (TaskHasLiveShards) and the stop/upload guard
// (ListActiveShardsByTask). They must agree: a status missing from either
// side lets a rescan delete in-flight shards or a stop skip them.
func testShardLiveAndActiveReads(t *testing.T, st Store) {
	t.Helper()
	now := time.Now().UTC()
	all := []model.ShardStatus{
		model.ShardStatusPending, model.ShardStatusAssigned, model.ShardStatusDispatched,
		model.ShardStatusRunning, model.ShardStatusUnknown,
		model.ShardStatusSucceeded, model.ShardStatusFailed,
		model.ShardStatusCanceled, model.ShardStatusInterrupted,
	}

	// One task per status: TaskHasLiveShards must be true exactly for the
	// live set.
	for i, status := range all {
		taskID := fmt.Sprintf("shard-live-%d-%d", now.UnixNano(), i)
		task := &model.Task{ID: taskID, Owner: "liveness", Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now}
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.DeleteShardsByTask(taskID); _ = st.DeleteTask(taskID) })
		if err := st.CreateShard(&model.Shard{ID: taskID + "-s0", TaskID: taskID, Status: status, CreatedAt: now, UpdatedAt: now}); err != nil {
			t.Fatal(err)
		}
		live, err := st.TaskHasLiveShards(taskID)
		if err != nil {
			t.Fatal(err)
		}
		if live != status.IsLive() {
			t.Errorf("TaskHasLiveShards(%s) = %v, want %v", status, live, status.IsLive())
		}
	}

	// One task with every status: ListActiveShardsByTask must return exactly
	// the active set, never pending or terminal shards.
	taskID := fmt.Sprintf("shard-active-%d", now.UnixNano())
	task := &model.Task{ID: taskID, Owner: "active", Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.DeleteShardsByTask(taskID); _ = st.DeleteTask(taskID) })
	for i, status := range all {
		worker := ""
		if status.IsActive() {
			worker = "w-active"
		}
		if err := st.CreateShard(&model.Shard{ID: fmt.Sprintf("%s-%02d", taskID, i), TaskID: taskID, Status: status, WorkerID: worker, CreatedAt: now, UpdatedAt: now}); err != nil {
			t.Fatal(err)
		}
	}
	active, err := st.ListActiveShardsByTask(taskID)
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[model.ShardStatus]bool, len(active))
	for _, shard := range active {
		got[shard.Status] = true
	}
	want := model.ActiveShardStatuses()
	if len(got) != len(want) {
		t.Fatalf("ListActiveShardsByTask statuses = %v, want exactly %v", got, want)
	}
	for _, status := range want {
		if !got[status] {
			t.Errorf("ListActiveShardsByTask missing %s", status)
		}
	}
	if got[model.ShardStatusPending] {
		t.Error("ListActiveShardsByTask returned a pending shard")
	}

	// The worker/task active counters and the progress-write guards bind the
	// same set. A wrong parameter order would only fail at runtime, so assert
	// them against the same fixture.
	workerCount, err := st.CountActiveShardsByWorker("w-active")
	if err != nil {
		t.Fatal(err)
	}
	if workerCount != len(want) {
		t.Fatalf("CountActiveShardsByWorker = %d, want %d", workerCount, len(want))
	}
	workerCounts, err := st.ListActiveShardCountsByWorker(taskID)
	if err != nil {
		t.Fatal(err)
	}
	if workerCounts["w-active"] != len(want) {
		t.Fatalf("ListActiveShardCountsByWorker = %v, want w-active:%d", workerCounts, len(want))
	}
	activeID := fmt.Sprintf("%s-%02d", taskID, slices.Index(all, model.ShardStatusRunning))
	if err := st.UpdateShardProgress(activeID, 10, 0, 0, 0, 0, now); err != nil {
		t.Fatal(err)
	}
	if shard, _ := st.GetShard(activeID); shard.BytesDone != 10 {
		t.Fatalf("active shard progress = %d, want 10", shard.BytesDone)
	}
	terminalID := fmt.Sprintf("%s-%02d", taskID, slices.Index(all, model.ShardStatusSucceeded))
	if err := st.UpdateShardProgress(terminalID, 99, 0, 0, 0, 0, now); err != nil {
		t.Fatal(err)
	}
	if shard, _ := st.GetShard(terminalID); shard.BytesDone != 0 {
		t.Fatalf("terminal shard progress = %d, want the write rejected", shard.BytesDone)
	}
}

func TestMemoryShardLiveAndActiveReads(t *testing.T) {
	testShardLiveAndActiveReads(t, NewMemory())
}

func TestPostgresShardLiveAndActiveReads(t *testing.T) {
	testShardLiveAndActiveReads(t, openIntegrationPG(t))
}

// TestPostgresTaskHasLiveShardsReportsReadError pins the fail-closed contract:
// a failed read is an error, never (false, nil). A closed pool stands in for a
// transient database failure.
func TestPostgresTaskHasLiveShardsReportsReadError(t *testing.T) {
	dsn := os.Getenv("DATAFLUX_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DATAFLUX_TEST_PG_DSN is not set")
	}
	ctx := context.Background()
	pg, err := NewPG(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	pg.Close()

	if _, err := pg.TaskHasLiveShards("task-1"); err == nil {
		t.Fatal("TaskHasLiveShards after a failed read = nil error, want the read failure")
	}
	if _, _, err := pg.LoadShard("shard-1"); err == nil {
		t.Fatal("LoadShard after a failed read = nil error, want the read failure")
	}
}

func TestMemoryShardFinalizeSnapshot(t *testing.T) {
	testShardFinalizeSnapshot(t, NewMemory())
}

func TestPostgresShardFinalizeSnapshot(t *testing.T) {
	testShardFinalizeSnapshot(t, openIntegrationPG(t))
}

// TestPostgresShardFinalizeSnapshotDoesNotReadPaths asserts the snapshot query
// touches only small columns: finalizing a multi-million-path manifest must not
// TOAST-decode the shards' paths/dirs payloads.
func TestPostgresShardFinalizeSnapshotDoesNotReadPaths(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	now := time.Now().UTC()
	taskID := fmt.Sprintf("finalize-nopaths-%d", now.UnixNano())
	task := &model.Task{ID: taskID, Owner: "nopaths", Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now}
	if err := pg.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = pg.DeleteShardsByTask(taskID)
		_ = pg.DeleteTask(taskID)
	})
	if err := pg.CreateShard(&model.Shard{ID: taskID + "-s0", TaskID: taskID, Status: model.ShardStatusSucceeded, CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}

	cfg := pg.pool.Config().Copy()
	capture := &sqlCaptureTracer{}
	cfg.ConnConfig.Tracer = capture
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	snapshotPG := &PG{pool: pool}
	if _, err := snapshotPG.ShardFinalizeSnapshot(taskID); err != nil {
		t.Fatal(err)
	}

	if !strings.Contains(capture.last, "FROM shards") {
		t.Fatalf("snapshot query not captured: %q", capture.last)
	}
	for _, col := range []string{"paths", "dirs"} {
		if strings.Contains(capture.last, col) {
			t.Fatalf("snapshot query reads %q:\n%s", col, capture.last)
		}
	}
}

type sqlCaptureTracer struct {
	last string
}

func (c *sqlCaptureTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	c.last = d.SQL
	return ctx
}

func (c *sqlCaptureTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
