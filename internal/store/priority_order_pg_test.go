package store

import (
	"context"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

// TestPostgresPendingOrderIgnoresTaskType locks the ordering of the two
// dispatch queries against the real database: sync, landing and warmup tasks
// are ordered by the stored priority alone. The memory store mirrors the SQL,
// so a regression that adds a task_type term to either query would otherwise
// only show up in production.
func TestPostgresPendingOrderIgnoresTaskType(t *testing.T) {
	pg := openIntegrationPG(t)
	base := time.Now().UTC()

	// Create the lowest-priority task first so neither creation order nor type
	// can explain the expected ordering.
	tasks := []*model.Task{
		{ID: "pg-priority-warmup", Name: "pg-priority-warmup", TaskType: model.TaskTypeWarmup, Status: model.TaskStatusRunning, Priority: model.PriorityLow - 1, CreatedAt: base, UpdatedAt: base},
		{ID: "pg-priority-landing", Name: "pg-priority-landing", TaskType: model.TaskTypeLanding, Status: model.TaskStatusRunning, Priority: model.PriorityLow, CreatedAt: base.Add(time.Second), UpdatedAt: base},
		{ID: "pg-priority-sync", Name: "pg-priority-sync", TaskType: model.TaskTypeSync, Status: model.TaskStatusRunning, Priority: model.PriorityDefault, CreatedAt: base.Add(2 * time.Second), UpdatedAt: base},
	}
	ids := make([]string, 0, len(tasks))
	for _, task := range tasks {
		ids = append(ids, task.ID)
	}
	// DeleteTask does not remove the task's shards, so a rerun against the same
	// test database would hit the shard primary key. Clean both tables for our
	// fixed IDs before and after the test.
	deletePriorityTestRows(t, pg, ids)
	t.Cleanup(func() { deletePriorityTestRows(t, pg, ids) })

	mine := make(map[string]bool, len(tasks))
	for _, task := range tasks {
		mine[task.ID] = true
		if err := pg.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		if err := pg.CreateShard(&model.Shard{
			ID: task.ID + "-shard", TaskID: task.ID, Status: model.ShardStatusPending, UpdatedAt: base,
		}); err != nil {
			t.Fatal(err)
		}
	}

	want := []string{"pg-priority-sync-shard", "pg-priority-landing-shard", "pg-priority-warmup-shard"}
	var shardOrder []string
	for _, shard := range pg.ListPendingShards(0) {
		if mine[shard.TaskID] {
			shardOrder = append(shardOrder, shard.ID)
		}
	}
	assertSameOrder(t, "ListPendingShards", shardOrder, want)

	// The pending-task dispatcher reads the same task rows and must use the
	// same priority-only ordering.
	for _, task := range tasks {
		task.Status = model.TaskStatusPending
		if err := pg.UpdateTask(task); err != nil {
			t.Fatal(err)
		}
	}
	wantTasks := []string{"pg-priority-sync", "pg-priority-landing", "pg-priority-warmup"}
	var taskOrder []string
	for _, task := range pg.ListPendingTasks() {
		if mine[task.ID] {
			taskOrder = append(taskOrder, task.ID)
		}
	}
	assertSameOrder(t, "ListPendingTasks", taskOrder, wantTasks)
}

func deletePriorityTestRows(t *testing.T, pg *PG, taskIDs []string) {
	t.Helper()
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `DELETE FROM shards WHERE task_id = ANY($1)`, taskIDs); err != nil {
		t.Errorf("delete priority test shards: %v", err)
	}
	if _, err := pg.pool.Exec(ctx, `DELETE FROM tasks WHERE id = ANY($1)`, taskIDs); err != nil {
		t.Errorf("delete priority test tasks: %v", err)
	}
}

func assertSameOrder(t *testing.T, what string, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s returned %d rows, want %d: %v", what, len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%s order = %v, want %v", what, got, want)
		}
	}
}
