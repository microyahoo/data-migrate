package store

import (
	"context"
	"testing"
	"time"
)

func TestPostgresFailOrphanedManifestEpoch(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE tasks CASCADE;
		INSERT INTO tasks (id, name, source_fs, destination_fs, status, manifest_mode, manifest_state, manifest_shards, progress_epoch, created_at, updated_at)
		VALUES ('task-orphan-pg', 'orphan', 'a:', 'b:', 'running', true, 'listing', 0, 7, NOW(), NOW())`); err != nil {
		t.Fatal(err)
	}

	stale := int64(6)
	if failed, err := pg.FailOrphanedManifest("task-orphan-pg", &stale, "stale", time.Now()); err != nil || failed {
		t.Fatalf("stale epoch: failed=%t err=%v, want false", failed, err)
	}
	var status string
	if err := pg.pool.QueryRow(ctx, `SELECT status FROM tasks WHERE id='task-orphan-pg'`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "running" {
		t.Fatalf("stale epoch changed status to %s", status)
	}

	current := int64(7)
	if failed, err := pg.FailOrphanedManifest("task-orphan-pg", &current, "orphan", time.Now()); err != nil || !failed {
		t.Fatalf("current epoch: failed=%t err=%v, want true", failed, err)
	}
	var manifestState string
	if err := pg.pool.QueryRow(ctx, `SELECT status, manifest_state FROM tasks WHERE id='task-orphan-pg'`).Scan(&status, &manifestState); err != nil {
		t.Fatal(err)
	}
	if status != "failed" || manifestState != "failed" {
		t.Fatalf("current epoch status=%s manifest_state=%s, want failed/failed", status, manifestState)
	}
}
