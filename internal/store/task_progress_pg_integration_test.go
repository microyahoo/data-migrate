package store

import (
	"context"
	"testing"
	"time"
)

func TestPostgresTaskProgressEpochAndMax(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE shards, tasks, workers CASCADE;
		INSERT INTO tasks (id, name, source_fs, destination_fs, status, created_at, updated_at)
		VALUES ('task-progress-pg', 'task-progress-pg', 'a:', 'b:', 'running', NOW(), NOW())`); err != nil {
		t.Fatal(err)
	}

	epoch, err := pg.BeginTaskProgressEpoch("task-progress-pg", time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if epoch != 1 {
		t.Fatalf("epoch = %d, want 1", epoch)
	}
	if got, err := pg.UpdateTaskProgressMax("task-progress-pg", epoch, 70); err != nil || got != 70 {
		t.Fatalf("first max = %d, err=%v, want 70", got, err)
	}
	if got, err := pg.UpdateTaskProgressMax("task-progress-pg", epoch, 40); err != nil || got != 70 {
		t.Fatalf("lower max = %d, err=%v, want 70", got, err)
	}
	if _, err := pg.UpdateTaskProgressMax("task-progress-pg", epoch-1, 100); err == nil {
		t.Fatal("stale epoch update unexpectedly succeeded")
	}
	next, err := pg.BeginTaskProgressEpoch("task-progress-pg", time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if next != 2 {
		t.Fatalf("next epoch = %d, want 2", next)
	}
	var pct int
	if err := pg.pool.QueryRow(ctx, `SELECT progress_pct FROM tasks WHERE id='task-progress-pg'`).Scan(&pct); err != nil {
		t.Fatal(err)
	}
	if pct != 0 {
		t.Fatalf("new epoch progress = %d, want 0", pct)
	}
}
