package store

import (
	"context"
	"testing"
)

// Leftover unknown shards belong to recovery until they are terminal, even
// when the task itself is already canceling/canceled/deleting. Otherwise those
// tasks can never finish cancelling or deleting.
func TestPostgresListUnknownShardsIncludesTerminalCancelStates(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE shards, tasks CASCADE;
		INSERT INTO tasks (id, name, source_fs, destination_fs, status, created_at, updated_at) VALUES
			('task-deleting', 'task-deleting', 'a:', 'b:', 'deleting', NOW(), NOW()),
			('task-canceled', 'task-canceled', 'a:', 'b:', 'canceled', NOW(), NOW()),
			('task-completed', 'task-completed', 'a:', 'b:', 'completed', NOW(), NOW());
		INSERT INTO shards (id, task_id, status, updated_at) VALUES
			('shard-deleting', 'task-deleting', 'unknown', NOW()),
			('shard-canceled', 'task-canceled', 'unknown', NOW()),
			('shard-completed', 'task-completed', 'unknown', NOW())`); err != nil {
		t.Fatal(err)
	}
	got := make(map[string]bool)
	for _, shard := range pg.ListUnknownShards(0) {
		got[shard.ID] = true
	}
	for _, id := range []string{"shard-deleting", "shard-canceled"} {
		if !got[id] {
			t.Fatalf("ListUnknownShards omitted %s: %v", id, got)
		}
	}
	if got["shard-completed"] {
		t.Fatalf("ListUnknownShards included a completed task's shard: %v", got)
	}
}
