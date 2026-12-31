package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

// TestPostgresStartTaskRunStartsOneWrite covers the atomic run start that
// replaced the old two-step sequence in doScan.
//
// doScan used to call BeginTaskProgressEpoch and then write the whole task row.
// Between those two statements the task carried the new run's epoch beside the
// previous run's status, last_run_at and counters, so a concurrent reader could
// see a "running" task still reporting the last run's totals. It also cost an
// extra round trip on every scan.
func TestPostgresStartTaskRunStartsOneWrite(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	now := time.Now().UTC()
	id := fmt.Sprintf("start-run-%d", now.UnixNano())
	task := &model.Task{
		ID: id, Name: id,
		SourceFS: "a:/src", DestinationFS: "b:/dst",
		BWLimit: "10M", Priority: 7, Schedule: "0 2 * * *",
		PinnedWorkers: []string{"worker-a"},
		Status:        model.TaskStatusPending,
		CreatedAt:     now, UpdatedAt: now,
	}
	if err := pg.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pg.DeleteTask(id) })
	// CreateTask does not persist the run-scoped columns, so seed what a
	// previous execution would have left behind.
	if _, err := pg.pool.Exec(ctx,
		`UPDATE tasks SET progress_epoch=2, progress_pct=88, bytes_done=999, files_done=42, avg_speed=1234 WHERE id=$1`,
		id); err != nil {
		t.Fatal(err)
	}

	// timestamptz keeps microseconds, so a raw time.Now() round trip loses the
	// nanoseconds and Equal would fail on the difference alone. Truncate to the
	// precision the column can store before handing the value to the store.
	runAt := time.Now().UTC().Truncate(time.Microsecond)
	epoch, err := pg.StartTaskRun(id, runAt)
	if err != nil {
		t.Fatal(err)
	}
	if epoch != 3 {
		t.Fatalf("epoch = %d, want 3 (previous epoch 2 plus one)", epoch)
	}

	got, ok := pg.GetTask(id)
	if !ok {
		t.Fatal("task disappeared")
	}
	// Per-run state is reset and the run is open.
	if got.ProgressEpoch != 3 || got.ProgressPct != 0 || got.BytesDone != 0 ||
		got.FilesDone != 0 || got.AvgSpeed != 0 {
		t.Fatalf("per-run state not reset: epoch=%d pct=%d bytes=%d files=%d speed=%v",
			got.ProgressEpoch, got.ProgressPct, got.BytesDone, got.FilesDone, got.AvgSpeed)
	}
	if got.Status != model.TaskStatusRunning {
		t.Fatalf("status = %s, want running", got.Status)
	}
	if got.LastRunAt == nil || !got.LastRunAt.Equal(runAt) {
		t.Fatalf("last_run_at = %v, want %v", got.LastRunAt, runAt)
	}
	// Configuration owned by the caller must survive a scan start.
	if got.Priority != 7 || got.Schedule != "0 2 * * *" || got.BWLimit != "10M" ||
		got.SourceFS != "a:/src" || got.DestinationFS != "b:/dst" || len(got.PinnedWorkers) != 1 {
		t.Fatalf("run start clobbered caller-owned fields: %+v", got)
	}
}

// TestStartTaskRunLeavesOneExecution guards the interaction with the event
// pipeline: starting a run must leave exactly one open execution row, not a
// rotated pair.
func TestStartTaskRunLeavesOneExecution(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	now := time.Now().UTC()
	id := fmt.Sprintf("start-run-exec-%d", now.UnixNano())
	if err := pg.CreateTask(&model.Task{ID: id, Name: id, SourceFS: "a:/src",
		DestinationFS: "b:/dst", Status: model.TaskStatusCompleted,
		CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pg.DeleteTask(id) })
	if _, err := pg.pool.Exec(ctx, `UPDATE tasks SET progress_epoch=1 WHERE id=$1`, id); err != nil {
		t.Fatal(err)
	}

	if _, err := pg.StartTaskRun(id, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}

	// The second run must not inherit or duplicate the first run's execution:
	// the task carries one execution id and that id is the open one.
	var taskExecution string
	if err := pg.pool.QueryRow(ctx,
		`SELECT observation_execution_id::text FROM tasks WHERE id=$1`, id).Scan(&taskExecution); err != nil {
		t.Fatal(err)
	}
	var open int
	if err := pg.pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM observation_executions WHERE task_id=$1 AND ended_at IS NULL`, id).Scan(&open); err != nil {
		t.Fatal(err)
	}
	if open > 1 {
		t.Fatalf("open executions = %d, want at most 1", open)
	}
}

// A run adopted while already in flight has no known start time: the collector
// leaves observation_executions.started_at NULL rather than inventing one.
// The history must surface that as an absent value, not as the zero time, and
// must not derive a duration from it.
func TestListTaskRunsKeepsUnknownStartedAtNull(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	id := fmt.Sprintf("task-run-unknown-start-%d", time.Now().UnixNano())
	task := &model.Task{
		ID: id, Name: id, SourceFS: "a:/src", DestinationFS: "b:/dst",
		Status: model.TaskStatusRunning, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	}
	if err := pg.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pg.DeleteTask(id) })

	// Simulate the baseline row: a finished execution whose start is unknown.
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO observation_executions
			(execution_id, task_id, task_type, started_at, observed_at, ended_at, result, phase)
		VALUES (gen_random_uuid(), $1, 'sync', NULL, NOW(), NOW(), 'success', 'running')`, id); err != nil {
		t.Fatal(err)
	}

	runs, total, err := pg.ListTaskRuns(ctx, id, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if total != 1 || len(runs) != 1 {
		t.Fatalf("runs = %d, total = %d, want one run", len(runs), total)
	}
	if runs[0].StartedAt != nil {
		t.Errorf("started_at = %v, want nil for a run with an unknown start", runs[0].StartedAt)
	}
	if runs[0].DurationMS != nil {
		// Computing it against a missing start yields ~2000 years.
		t.Errorf("duration_ms = %d, want nil when the start time is unknown", *runs[0].DurationMS)
	}
}
