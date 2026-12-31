package store

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

func TestMemoryTaskShardRetry(t *testing.T) {
	for _, manifest := range []bool{false, true} {
		memory := NewMemory()
		task := &model.Task{ID: "task", Status: model.TaskStatusFailed, ManifestMode: manifest, BytesDone: 100, FilesDone: 10, ProgressEpoch: 3, ProgressPct: 90}
		if err := memory.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		if err := memory.CreateShard(&model.Shard{ID: "shard", TaskID: task.ID, Status: model.ShardStatusFailed, AttemptID: "old-attempt", BytesDone: 100, FilesDone: 10, TotalFiles: 10, LastError: "failure"}); err != nil {
			t.Fatal(err)
		}
		shardID := "shard"
		if manifest {
			shardID = ""
		}
		result, err := memory.RetryTaskShards(context.Background(), task.ID, shardID, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		shard, _ := memory.GetShard("shard")
		if result.Task.Status != model.TaskStatusRunning || result.Task.BytesDone != 0 || result.Task.ShardBytesDone != 0 || result.Task.TotalFiles != 10 || shard.Status != model.ShardStatusPending || shard.BytesDone != 0 || shard.LastError != "" || shard.AttemptID != "old-attempt" {
			t.Fatalf("retry did not reset logical work: task=%+v shard=%+v", result.Task, shard)
		}
		// Both shapes restart the failed task, so both reset the progress run.
		if result.Task.ProgressEpoch != 4 || result.Task.ProgressPct != 0 || result.Task.LastRunAt == nil {
			t.Fatalf("progress not reset: %+v", result.Task)
		}
	}
}

func TestMemoryTaskShardRetryConflictIsAtomic(t *testing.T) {
	memory := NewMemory()
	if err := memory.CreateTask(&model.Task{ID: "task", Status: model.TaskStatusFailed, ManifestMode: true, ProgressEpoch: 3}); err != nil {
		t.Fatal(err)
	}
	for _, shard := range []*model.Shard{{ID: "failed", TaskID: "task", Status: model.ShardStatusFailed}, {ID: "running", TaskID: "task", Status: model.ShardStatusRunning}} {
		if err := memory.CreateShard(shard); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := memory.RetryTaskShards(context.Background(), "task", "", time.Now()); !errors.Is(err, ErrTaskRetryConflict) {
		t.Fatalf("expected conflict: %v", err)
	}
	task, _ := memory.GetTask("task")
	shard, _ := memory.GetShard("failed")
	if task.Status != model.TaskStatusFailed || task.ProgressEpoch != 3 || shard.Status != model.ShardStatusFailed {
		t.Fatal("conflicting retry changed stored state")
	}
}

func TestMemoryTaskShardRetryReturnsDetachedSnapshots(t *testing.T) {
	for _, shardID := range []string{"", "shard"} {
		t.Run("shard="+shardID, func(t *testing.T) {
			memory := NewMemory()
			now := time.Now()
			task := &model.Task{
				ID: "task", Status: model.TaskStatusFailed, ManifestMode: true,
				FilterPaths: []string{"file"}, PinnedWorkers: []string{"worker"},
				MinAgeDate: &now, NextRunAt: &now, LastRunAt: &now, ScheduledStartAt: &now,
			}
			if err := memory.CreateTask(task); err != nil {
				t.Fatal(err)
			}
			if err := memory.CreateShard(&model.Shard{ID: "shard", TaskID: "task", Status: model.ShardStatusFailed, Paths: []string{"file"}, Dirs: []string{"dir"}}); err != nil {
				t.Fatal(err)
			}
			result, err := memory.RetryTaskShards(context.Background(), "task", shardID, now)
			if err != nil {
				t.Fatal(err)
			}
			wantTask, _ := memory.GetTask("task")
			wantShard, _ := memory.GetShard("shard")
			result.Task.Status = model.TaskStatusCanceled
			result.Task.FilterPaths[0] = "changed"
			result.Task.PinnedWorkers[0] = "changed"
			for _, timestamp := range []*time.Time{result.Task.MinAgeDate, result.Task.NextRunAt, result.Task.LastRunAt, result.Task.ScheduledStartAt} {
				*timestamp = timestamp.Add(time.Hour)
			}
			if shardID != "" {
				if result.Shard == nil {
					t.Fatal("retried shard is missing")
				}
				result.Shard.Status = model.ShardStatusCanceled
				result.Shard.Paths[0] = "changed"
				result.Shard.Dirs[0] = "changed"
			}
			gotTask, _ := memory.GetTask("task")
			gotShard, _ := memory.GetShard("shard")
			if !reflect.DeepEqual(gotTask, wantTask) || !reflect.DeepEqual(gotShard, wantShard) {
				t.Fatalf("mutating retry result changed stored snapshots: task=%+v shard=%+v", gotTask, gotShard)
			}
		})
	}
}

// A reverted scan manifest must reject both retry shapes: a single retained
// shard and a whole-task reset. A committed manifest keeps its existing rules.
func TestMemoryRetryRejectedForRevertedScanManifest(t *testing.T) {
	for _, tc := range []struct {
		name          string
		manifest      bool
		manifestState model.ManifestState
		shardID       string
		wantErr       bool
	}{
		{name: "single shard reverted", manifest: false, manifestState: model.ManifestStateReverted, shardID: "shard", wantErr: true},
		{name: "whole task reverted", manifest: true, manifestState: model.ManifestStateReverted, shardID: "", wantErr: true},
		{name: "whole task committed", manifest: true, manifestState: model.ManifestStateCommitted, shardID: "", wantErr: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			memory := NewMemory()
			task := &model.Task{
				ID: "task", Status: model.TaskStatusFailed,
				ManifestMode: tc.manifest, ManifestState: tc.manifestState,
			}
			if err := memory.CreateTask(task); err != nil {
				t.Fatal(err)
			}
			if err := memory.CreateShard(&model.Shard{ID: "shard", TaskID: task.ID, Status: model.ShardStatusFailed}); err != nil {
				t.Fatal(err)
			}
			_, err := memory.RetryTaskShards(context.Background(), task.ID, tc.shardID, time.Now())
			if tc.wantErr {
				if !errors.Is(err, ErrTaskRetryConflict) {
					t.Fatalf("err = %v, want ErrTaskRetryConflict", err)
				}
				stored, _ := memory.GetTask(task.ID)
				if stored.Status != model.TaskStatusFailed {
					t.Fatalf("task status = %s, want failed (retry mutated it)", stored.Status)
				}
				shard, _ := memory.GetShard("shard")
				if shard.Status != model.ShardStatusFailed {
					t.Fatalf("shard status = %s, want failed (retry mutated it)", shard.Status)
				}
				return
			}
			if err != nil {
				t.Fatalf("committed manifest retry: %v", err)
			}
		})
	}
}

// A late manifest_shard_written event must not turn a failed+reverted task
// back into "listing": progress only advances a live import.
func TestMemorySetTaskManifestProgressIgnoresTerminalTask(t *testing.T) {
	memory := NewMemory()
	task := &model.Task{
		ID: "task", Status: model.TaskStatusFailed,
		ManifestMode: true, ManifestState: model.ManifestStateReverted,
	}
	if err := memory.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := memory.SetTaskManifestProgress(task.ID, 99, 9, model.ManifestStateListing, time.Now()); err != nil {
		t.Fatal(err)
	}
	stored, _ := memory.GetTask(task.ID)
	if stored.ManifestState != model.ManifestStateReverted || stored.ManifestLines != 0 || stored.ManifestProducedShards != 0 {
		t.Fatalf("progress overwrote terminal task: %+v", stored)
	}
}

// TestMemoryRetryTaskFailedShards covers the bulk retry: only failed and
// interrupted shards are reset, a failed task restarts, and every other status
// is left exactly as it was.
func TestMemoryRetryTaskFailedShards(t *testing.T) {
	memory := NewMemory()
	now := time.Now()
	startedAt := now.Add(-time.Hour)
	task := &model.Task{
		ID: "task", Status: model.TaskStatusFailed, LastError: "boom",
		BytesDone: 100, FilesDone: 10, ProgressEpoch: 3, ProgressPct: 90,
		LastRunAt: &startedAt,
	}
	if err := memory.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	shards := []*model.Shard{
		{ID: "failed", TaskID: "task", Status: model.ShardStatusFailed, AttemptID: "a1", BytesDone: 10, FilesDone: 1, LastError: "boom"},
		{ID: "interrupted", TaskID: "task", Status: model.ShardStatusInterrupted, BytesDone: 5, FilesDone: 1, LastError: "lost"},
		{ID: "succeeded", TaskID: "task", Status: model.ShardStatusSucceeded, AttemptID: "a2", BytesDone: 20, FilesDone: 2},
		{ID: "running", TaskID: "task", Status: model.ShardStatusRunning, BytesDone: 3, FilesDone: 1},
		{ID: "foreign", TaskID: "other", Status: model.ShardStatusFailed},
	}
	for _, shard := range shards {
		if err := memory.CreateShard(shard); err != nil {
			t.Fatal(err)
		}
	}

	result, err := memory.RetryTaskFailedShards(context.Background(), "task", now)
	if err != nil {
		t.Fatal(err)
	}
	if result.ResetCount != 2 || result.SkippedCount != 0 || result.Task == nil || result.Task.Status != model.TaskStatusRunning ||
		result.Task.LastError != "" || result.Task.BytesDone != 0 || result.Task.FilesDone != 0 ||
		result.Task.ProgressEpoch != 4 || result.Task.ProgressPct != 0 ||
		result.Task.LastRunAt == nil || !result.Task.LastRunAt.Equal(now) {
		t.Fatalf("bulk retry result = %+v", result)
	}
	for shardID, want := range map[string]model.ShardStatus{
		"failed": model.ShardStatusPending, "interrupted": model.ShardStatusPending,
		"succeeded": model.ShardStatusSucceeded, "running": model.ShardStatusRunning,
		"foreign": model.ShardStatusFailed,
	} {
		shard, _ := memory.GetShard(shardID)
		if shard.Status != want {
			t.Errorf("shard %s status = %s, want %s", shardID, shard.Status, want)
		}
	}
	failed, _ := memory.GetShard("failed")
	if failed.BytesDone != 0 || failed.FilesDone != 0 || failed.LastError != "" || failed.AttemptID != "a1" {
		t.Fatalf("failed shard not cleared: %+v", failed)
	}

	// A second call has nothing to retry and must not change the task again.
	again, err := memory.RetryTaskFailedShards(context.Background(), "task", now.Add(time.Minute))
	if err != nil || again.ResetCount != 0 || again.Task == nil || again.Task.Status != model.TaskStatusRunning || again.Task.ProgressEpoch != 4 {
		t.Fatalf("second bulk retry = %+v, %v", again, err)
	}
}

func TestMemoryRetryTaskFailedShardsConflicts(t *testing.T) {
	startedAt := time.Now().Add(-time.Hour)
	for _, tc := range []struct {
		name    string
		status  model.TaskStatus
		state   model.ManifestState
		epoch   int64
		pct     int
		wantErr bool
	}{
		{name: "canceled", status: model.TaskStatusCanceled, wantErr: true},
		{name: "canceling", status: model.TaskStatusCanceling, wantErr: true},
		{name: "deleting", status: model.TaskStatusDeleting, wantErr: true},
		{name: "reverted scan manifest", status: model.TaskStatusFailed, state: model.ManifestStateReverted, wantErr: true},
		// A running task keeps its live progress: the failed shard is retried
		// but the task-level epoch/pct/last_run_at must not restart.
		{name: "running task keeps retrying failed shards", status: model.TaskStatusRunning, epoch: 3, pct: 90},
	} {
		t.Run(tc.name, func(t *testing.T) {
			memory := NewMemory()
			task := &model.Task{ID: "task", Status: tc.status, ManifestState: tc.state, ProgressEpoch: tc.epoch, ProgressPct: tc.pct}
			if tc.status == model.TaskStatusRunning {
				task.LastRunAt = &startedAt
			}
			if err := memory.CreateTask(task); err != nil {
				t.Fatal(err)
			}
			if err := memory.CreateShard(&model.Shard{ID: "shard", TaskID: "task", Status: model.ShardStatusFailed}); err != nil {
				t.Fatal(err)
			}
			result, err := memory.RetryTaskFailedShards(context.Background(), "task", time.Now())
			if tc.wantErr {
				if !errors.Is(err, ErrTaskRetryConflict) {
					t.Fatalf("err = %v, want ErrTaskRetryConflict", err)
				}
				shard, _ := memory.GetShard("shard")
				if shard.Status != model.ShardStatusFailed {
					t.Fatalf("shard status = %s, want failed (conflicting retry mutated it)", shard.Status)
				}
				return
			}
			if err != nil || result.ResetCount != 1 {
				t.Fatalf("bulk retry = %+v, %v", result, err)
			}
			stored, _ := memory.GetTask("task")
			if stored.Status != model.TaskStatusRunning || result.Task.BytesDone != 0 {
				t.Fatalf("task after retry = %+v", stored)
			}
			if tc.status == model.TaskStatusRunning &&
				(stored.ProgressEpoch != 3 || stored.ProgressPct != 90 || stored.LastRunAt == nil || !stored.LastRunAt.Equal(startedAt)) {
				t.Fatalf("running retry reset progress: %+v", stored)
			}
		})
	}
}
