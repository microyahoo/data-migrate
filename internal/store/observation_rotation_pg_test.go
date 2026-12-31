package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

// TestPostgresObservationRecurringRunKeepsOneExecution guards the execution
// identity rule in observation_prepare.
//
// A recurring task re-runs by going terminal -> pending -> running, and doScan
// calls BeginTaskProgressEpoch right after the dispatcher has already written
// status=running. That mid-run epoch bump must NOT rotate
// tasks.observation_execution_id: doing so made observation_apply see
// old_execution<>execution and close the previous row as result='canceled',
// which produced a phantom sub-second cancellation before every real run and
// inflated dataflux_task_result{result="canceled"}.
//
// The check is that one full cycle yields exactly one execution row, bound to
// the task, and that later shards inherit that same id.
func TestPostgresObservationRecurringRunKeepsOneExecution(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	now := time.Now().UTC()
	task := &model.Task{
		ID:            fmt.Sprintf("recurring-run-%d", now.UnixNano()),
		Name:          "recurring",
		SourceFS:      "a:/src",
		DestinationFS: "b:/dst",
		Schedule:      "0 2 * * *",
		// A cron re-run begins from a terminal state, not from pending. Starting
		// at pending would skip the terminal->pending hop and hide the bug.
		Status:    model.TaskStatusCompleted,
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := pg.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pg.DeleteTask(task.ID) })
	lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: "recurring-run", Owner: "recurring-run", TTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Cron step 1: the scheduler sets the task back to pending.
	if err := pg.UpdateTaskStatus(task.ID, model.TaskStatusPending, "", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	// Cron step 2: the dispatcher promotes it to running.
	if err := pg.UpdateTaskStatus(task.ID, model.TaskStatusRunning, "", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	// The old rule only rotated when OLD.progress_epoch>0, i.e. from the second
	// run onward. A fresh task starts at epoch 0, so seed the epoch to model a
	// task that has already run once; otherwise this test cannot reach the bug.
	if _, err := pg.pool.Exec(ctx,
		`UPDATE tasks SET progress_epoch=1 WHERE id=$1`, task.ID); err != nil {
		t.Fatal(err)
	}
	var execution string
	if err := pg.pool.QueryRow(ctx,
		`SELECT observation_execution_id::text FROM tasks WHERE id=$1`, task.ID).Scan(&execution); err != nil {
		t.Fatal(err)
	}

	// doScan step: BeginTaskProgressEpoch bumps the epoch while the task is
	// already running. Under the old rule this UPDATE alone rotated the
	// execution id (OLD was running and the epoch advanced), so it must be
	// checked immediately: a later write of the same status changes nothing.
	if _, err := pg.BeginTaskProgressEpoch(task.ID, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	var afterBump string
	if err := pg.pool.QueryRow(ctx,
		`SELECT observation_execution_id::text FROM tasks WHERE id=$1`, task.ID).Scan(&afterBump); err != nil {
		t.Fatal(err)
	}
	if afterBump != execution {
		t.Fatalf("progress epoch bump rotated the execution id (%s -> %s); it must not", execution, afterBump)
	}

	// Shards created for this run must bind to that same execution.
	shard := &model.Shard{
		ID:        fmt.Sprintf("%s-shard-1", task.ID),
		TaskID:    task.ID,
		Status:    model.ShardStatusPending,
		CreatedAt: time.Now().UTC(),
		UpdatedAt: time.Now().UTC(),
	}
	if err := pg.CreateShard(shard); err != nil {
		t.Fatal(err)
	}
	var shardExecution string
	if err := pg.pool.QueryRow(ctx,
		`SELECT observation_execution_id::text FROM shards WHERE id=$1`, shard.ID).Scan(&shardExecution); err != nil {
		t.Fatal(err)
	}
	if shardExecution != execution {
		t.Fatalf("shard bound to execution %s, want the task's current execution %s", shardExecution, execution)
	}

	// Project the transitions and confirm exactly one execution row exists,
	// with no canceled phantom beside it.
	drainObservations(t, pg, lease)
	rows, err := pg.pool.Query(ctx,
		`SELECT COALESCE(result,'') FROM observation_executions WHERE task_id=$1`, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	total := 0
	for rows.Next() {
		var result string
		if err := rows.Scan(&result); err != nil {
			t.Fatal(err)
		}
		total++
		if result == "canceled" {
			t.Fatalf("phantom canceled execution recorded for a plain running cycle")
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if total != 1 {
		t.Fatalf("executions recorded = %d, want exactly 1 for a single run", total)
	}
}

// Replacing a manifest import starts a new execution even though the task
// never leaves the active states: the upload path closes the abandoned import
// as canceled first, and the transition back to importing then rotates the
// execution id. Without that intermediate terminal state the trigger sees
// importing -> importing and the new import inherits the previous execution's
// started_at and no-progress checkpoint.
func TestPostgresReimportRotatesExecutionThroughCanceled(t *testing.T) {
	pg, lease, identity := observationEventFixture(t)
	ctx := context.Background()

	if err := pg.CreateTask(&model.Task{
		ID: identity, Name: identity, ManifestMode: true,
		Status: model.TaskStatusImporting, CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	drainObservations(t, pg, lease)

	first := currentExecutionID(t, pg, identity)

	// What handleUploadPathsFile now does before re-importing: close the
	// abandoned import as a real terminal state, then re-enter importing.
	if err := pg.UpdateTaskStatus(identity, model.TaskStatusCanceled, "manifest import replaced by a new upload", time.Now()); err != nil {
		t.Fatal(err)
	}
	task, ok := pg.GetTask(identity)
	if !ok {
		t.Fatal("task disappeared")
	}
	task.Status = model.TaskStatusImporting
	task.UpdatedAt = time.Now()
	if err := pg.UpdateTask(task); err != nil {
		t.Fatal(err)
	}
	drainObservations(t, pg, lease)

	if second := currentExecutionID(t, pg, identity); second == first {
		t.Fatalf("execution id unchanged (%s): the re-import reused the abandoned execution", first)
	}

	// The abandoned import must be recorded as canceled, and the replaced
	// execution must be closed rather than left open beside the new one.
	rows, err := pg.pool.Query(ctx, `
		SELECT COALESCE(result,''), (ended_at IS NOT NULL)
		FROM observation_executions WHERE task_id=$1`, identity)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var canceled, open int
	for rows.Next() {
		var result string
		var ended bool
		if err := rows.Scan(&result, &ended); err != nil {
			t.Fatal(err)
		}
		if result == "canceled" {
			canceled++
		}
		if !ended {
			open++
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if canceled != 1 {
		t.Errorf("canceled executions = %d, want 1 (the abandoned import)", canceled)
	}
	if open != 1 {
		t.Errorf("open executions = %d, want 1 (only the new import)", open)
	}
}

// currentExecutionID reads the task's current observation execution id.
func currentExecutionID(t *testing.T, pg *PG, taskID string) string {
	t.Helper()
	var id string
	if err := pg.pool.QueryRow(context.Background(),
		`SELECT observation_execution_id::text FROM tasks WHERE id=$1`, taskID).Scan(&id); err != nil {
		t.Fatalf("read execution id: %v", err)
	}
	return id
}
