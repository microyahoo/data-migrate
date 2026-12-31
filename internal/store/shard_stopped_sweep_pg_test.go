package store

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/microyahoo/dataflux/internal/model"
)

// The dispatcher only selects running tasks, so pending rows of a stopped run
// must be swept explicitly. A scan manifest rollback leaves the task failed
// with retained shards; requeued work must never block the next rescan.
// Unknown rows stay until the Agent reconnects: its job may still be running.
//
// Every id carries a UUID suffix: the fixture truncates the observation tables,
// and fixed ids could collide with observation events created by a later test
// in the same process.
func TestPostgresCancelPendingShardsOfStoppedTasks(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	suffix := uuid.NewString()
	revertTask := "task-revert-" + suffix
	runningTask := "task-running-" + suffix
	cancelingTask := "task-canceling-" + suffix
	revertPending := "s-revert-pending-" + suffix
	revertUnknown := "s-revert-unknown-" + suffix
	runningShard := "s-running-" + suffix
	cancelingShard := "s-canceling-" + suffix

	if _, err := pg.pool.Exec(ctx, `TRUNCATE shards, tasks, workers CASCADE`); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO tasks (id, name, source_fs, destination_fs, status, manifest_state, created_at, updated_at)
		VALUES
		  ($1, $1, 'a:', 'b:', 'failed', 'reverted', NOW(), NOW()),
		  ($2, $2, 'a:', 'b:', 'running', '', NOW(), NOW()),
		  ($3, $3, 'a:', 'b:', 'canceling', '', NOW(), NOW())`,
		revertTask, runningTask, cancelingTask); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO shards (id, task_id, path_prefix, status, updated_at)
		VALUES
		  ($1, $4, '', 'pending', NOW()),
		  ($2, $4, '', 'unknown', NOW()),
		  ($3, $5, '', 'pending', NOW()),
		  ($6, $7, '', 'pending', NOW())`,
		revertPending, revertUnknown, runningShard, revertTask, runningTask, cancelingShard, cancelingTask); err != nil {
		t.Fatal(err)
	}

	taskIDs, err := pg.CancelPendingShardsOfStoppedTasks(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	want := []string{cancelingTask, revertTask}
	if len(taskIDs) != len(want) || taskIDs[0] != want[0] || taskIDs[1] != want[1] {
		t.Fatalf("affected tasks = %v, want %v", taskIDs, want)
	}
	assertStatus := func(shardID string, want model.ShardStatus, finished bool) {
		t.Helper()
		var status string
		var finishedAt *time.Time
		if err := pg.pool.QueryRow(ctx, `SELECT status, finished_at FROM shards WHERE id=$1`, shardID).Scan(&status, &finishedAt); err != nil {
			t.Fatal(err)
		}
		if model.ShardStatus(status) != want {
			t.Fatalf("shard %s status = %s, want %s", shardID, status, want)
		}
		if finished != (finishedAt != nil) {
			t.Fatalf("shard %s finished_at = %v, want set=%t", shardID, finishedAt, finished)
		}
	}
	assertStatus(revertPending, model.ShardStatusCanceled, true)
	assertStatus(revertUnknown, model.ShardStatusUnknown, false)
	assertStatus(cancelingShard, model.ShardStatusCanceled, true)
	assertStatus(runningShard, model.ShardStatusPending, false)
}
