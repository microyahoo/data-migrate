package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

type taskRunRow struct {
	epoch        int64
	owner        string
	status       string
	bytes, files int64
	shardsFailed int
	lastError    string
	startedAt    *time.Time
}

func readTaskRuns(t *testing.T, pg *PG, taskID string) []taskRunRow {
	t.Helper()
	rows, err := pg.pool.Query(context.Background(), `
		SELECT run_epoch, owner, status, bytes_done, files_done, shards_failed, last_error, started_at
		FROM task_runs WHERE task_id=$1 ORDER BY run_epoch`, taskID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := []taskRunRow{}
	for rows.Next() {
		var r taskRunRow
		if err := rows.Scan(&r.epoch, &r.owner, &r.status, &r.bytes, &r.files, &r.shardsFailed, &r.lastError, &r.startedAt); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// TestPostgresTaskRunsRecordEveryTerminalRun covers the task_runs trigger: one
// row per run epoch, upserted when the same run reaches a terminal state again,
// and kept after the task itself is deleted.
func TestPostgresTaskRunsRecordEveryTerminalRun(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	now := time.Now().UTC()
	id := fmt.Sprintf("task-runs-%d", now.UnixNano())
	if err := pg.CreateTask(&model.Task{ID: id, Name: id, SourceFS: "a:/src", DestinationFS: "b:/dst",
		Status: model.TaskStatusPending, CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = pg.DeleteTask(id)
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM task_runs WHERE task_id=$1`, id)
	})
	if _, err := pg.pool.Exec(ctx, `UPDATE tasks SET owner='alice', owner_display_name='Alice' WHERE id=$1`, id); err != nil {
		t.Fatal(err)
	}

	runAt := time.Now().UTC().Truncate(time.Microsecond)
	epoch, err := pg.StartTaskRun(id, runAt)
	if err != nil {
		t.Fatal(err)
	}
	if got := readTaskRuns(t, pg, id); len(got) != 0 {
		t.Fatalf("running task already has %d task_runs rows", len(got))
	}

	// Shard counters are the authoritative per-run totals at finalize time.
	if _, err := pg.pool.Exec(ctx,
		`UPDATE tasks SET shard_bytes_done=1000, shard_files_done=10, shards_total=4, shards_failed=1 WHERE id=$1`, id); err != nil {
		t.Fatal(err)
	}
	if err := pg.FinalizeTaskResult(id, model.TaskStatusFailed, "boom", 900, 9, 0, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	got := readTaskRuns(t, pg, id)
	if len(got) != 1 {
		t.Fatalf("rows after first finalize = %d, want 1", len(got))
	}
	first := got[0]
	if first.epoch != epoch || first.owner != "alice" || first.status != "failed" ||
		first.bytes != 1000 || first.files != 10 || first.shardsFailed != 1 || first.lastError != "boom" {
		t.Fatalf("first run row = %+v", first)
	}
	if first.startedAt == nil || !first.startedAt.Equal(runAt) {
		t.Fatalf("started_at = %v, want %v", first.startedAt, runAt)
	}

	// A single-shard retry reopens the same run without bumping the epoch, so
	// the eventual success must replace the failed row rather than add one.
	if err := pg.UpdateTaskStatus(id, model.TaskStatusRunning, "", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx,
		`UPDATE tasks SET shard_bytes_done=1500, shard_files_done=15, shards_failed=0 WHERE id=$1`, id); err != nil {
		t.Fatal(err)
	}
	if err := pg.FinalizeTaskResult(id, model.TaskStatusCompleted, "", 1500, 15, 0, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	got = readTaskRuns(t, pg, id)
	if len(got) != 1 {
		t.Fatalf("rows after same-epoch retry = %d, want 1", len(got))
	}
	if r := got[0]; r.status != "completed" || r.bytes != 1500 || r.files != 15 || r.shardsFailed != 0 || r.lastError != "" {
		t.Fatalf("retried run row = %+v", r)
	}

	// A new run gets its own row; a cancel without a shard reconcile still
	// records the live bytes the run reported.
	if _, err := pg.StartTaskRun(id, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx,
		`UPDATE tasks SET shard_bytes_done=0, shard_files_done=0, bytes_done=300, files_done=3 WHERE id=$1`, id); err != nil {
		t.Fatal(err)
	}
	if err := pg.UpdateTaskStatus(id, model.TaskStatusCanceled, "", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	got = readTaskRuns(t, pg, id)
	if len(got) != 2 {
		t.Fatalf("rows after second run = %d, want 2", len(got))
	}
	if r := got[1]; r.epoch != epoch+1 || r.status != "canceled" || r.bytes != 300 || r.files != 3 {
		t.Fatalf("second run row = %+v", r)
	}

	// The list and detail APIs serve these totals, so check the aggregate over
	// the same rows: the retried first run counts once, at its final size.
	totals, err := pg.SumTaskTransfers(ctx, []string{id, "missing-task"})
	if err != nil {
		t.Fatal(err)
	}
	if total := totals[id]; total.Runs != 2 || total.Bytes != 1800 || total.Files != 18 {
		t.Fatalf("totals = %+v", total)
	}
	if _, ok := totals["missing-task"]; ok {
		t.Fatalf("task with no finished run was reported: %+v", totals)
	}

	// History outlives the task.
	if err := pg.DeleteTask(id); err != nil {
		t.Fatal(err)
	}
	if got := readTaskRuns(t, pg, id); len(got) != 2 {
		t.Fatalf("rows after delete = %d, want 2", len(got))
	}
}
