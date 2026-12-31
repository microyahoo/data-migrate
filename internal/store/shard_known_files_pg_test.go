package store

import (
	"context"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

// KnownFiles must survive every shard read path: dispatch uses GetShard and
// ListPendingShards, the shard list uses ListShardsByTask, and the Agent's
// files-from spill depends on the flag arriving intact.
func TestPostgresShardKnownFilesRoundTrip(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE shards, tasks, workers CASCADE;
		INSERT INTO workers (id, rc_addr, last_seen, connection_state, scheduling_state, health_state)
		VALUES ('worker-known', '', NOW(), 'connected', 'enabled', 'healthy');
		INSERT INTO tasks (id, name, source_fs, destination_fs, status, created_at, updated_at)
		VALUES ('task-known', 'task-known', 'a:', 'b:', 'running', NOW(), NOW())`); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if err := pg.CreateShard(&model.Shard{
		ID: "shard-known", TaskID: "task-known", Status: model.ShardStatusPending,
		Paths: []string{"a.txt", "b.txt"}, KnownFiles: true, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := pg.CreateShard(&model.Shard{
		ID: "shard-unconfirmed", TaskID: "task-known", Status: model.ShardStatusPending,
		Paths: []string{"maybe-a-dir"}, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	got, ok := pg.GetShard("shard-known")
	if !ok || !got.KnownFiles {
		t.Fatalf("GetShard known_files = %t (found=%t), want true", got.KnownFiles, ok)
	}
	var listed, pending []*model.Shard
	for _, shard := range pg.ListShardsByTask("task-known") {
		listed = append(listed, shard)
	}
	for _, shard := range pg.ListPendingShards(10) {
		if shard.TaskID == "task-known" {
			pending = append(pending, shard)
		}
	}
	for _, set := range []struct {
		name   string
		shards []*model.Shard
	}{{"ListShardsByTask", listed}, {"ListPendingShards", pending}} {
		if len(set.shards) != 2 {
			t.Fatalf("%s returned %d shards, want 2", set.name, len(set.shards))
		}
		for _, shard := range set.shards {
			want := shard.ID == "shard-known"
			if shard.KnownFiles != want {
				t.Fatalf("%s shard %s known_files = %t, want %t", set.name, shard.ID, shard.KnownFiles, want)
			}
		}
	}
}
