package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/microyahoo/dataflux/internal/model"
)

func TestPostgresTaskShardRetryRollback(t *testing.T) {
	pg, lease, identity := observationEventFixture(t)
	ctx := context.Background()
	if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, Status: model.TaskStatusFailed, ManifestMode: true, ProgressEpoch: 3, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := pg.CreateShard(&model.Shard{ID: identity, TaskID: identity, Status: model.ShardStatusFailed, BytesDone: 100, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE tasks SET progress_epoch=3 WHERE id=$1`, identity); err != nil {
		t.Fatal(err)
	}
	drainObservations(t, pg, lease)
	var original string
	if err := pg.pool.QueryRow(ctx, `SELECT observation_execution_id::text FROM tasks WHERE id=$1`, identity).Scan(&original); err != nil {
		t.Fatal(err)
	}
	var eventID int64
	if err := pg.pool.QueryRow(ctx, `INSERT INTO observation_events(entity_kind,entity_instance,entity_version,new_value) SELECT 'shard',observation_instance,observation_version+1,observation_value(shards) FROM shards WHERE id=$1 RETURNING scan_id`, identity).Scan(&eventID); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pg.pool.Exec(ctx, `DELETE FROM observation_events WHERE scan_id=$1`, eventID) })
	if _, err := pg.RetryTaskShards(ctx, identity, "", time.Now()); err == nil {
		t.Fatal("expected capture failure")
	}
	var execution string
	var status string
	var epoch int64
	if err := pg.pool.QueryRow(ctx, `SELECT observation_execution_id::text,status,progress_epoch FROM tasks WHERE id=$1`, identity).Scan(&execution, &status, &epoch); err != nil {
		t.Fatal(err)
	}
	shard, _ := pg.GetShard(identity)
	if execution != original || status != "failed" || epoch != 3 || shard.Status != model.ShardStatusFailed || shard.BytesDone != 100 {
		t.Fatalf("retry partially committed: execution=%s/%s status=%s epoch=%d shard=%+v", execution, original, status, epoch, shard)
	}
}

func TestPostgresTaskShardRetryAssignmentLockOrder(t *testing.T) {
	for _, gateTable := range []string{"tasks", "shards"} {
		t.Run(gateTable, func(t *testing.T) {
			pg := openIntegrationPG(t)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			identity := uuid.NewString()
			lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{LeaseKey: identity, Owner: identity, TTL: time.Minute})
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now}); err != nil {
				t.Fatal(err)
			}
			if err := pg.CreateShard(&model.Shard{ID: identity, TaskID: identity, Status: model.ShardStatusPending, CreatedAt: now, UpdatedAt: now}); err != nil {
				t.Fatal(err)
			}
			if _, err := pg.pool.Exec(ctx, `UPDATE shards SET status='failed' WHERE id=$1`, identity); err != nil {
				t.Fatal(err)
			}
			if err := pg.RegisterWorker(&model.Worker{ID: identity, LastSeen: now}); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				_, _ = pg.pool.Exec(context.Background(), `DELETE FROM agent_commands WHERE worker_id=$1`, identity)
				_ = pg.DeleteShardsByTask(identity)
				_ = pg.DeleteTask(identity)
				_, _ = pg.pool.Exec(context.Background(), `DELETE FROM workers WHERE id=$1`, identity)
			})
			if _, err := pg.pool.Exec(ctx, `UPDATE workers SET connection_state='connected',scheduling_state='enabled',health_state='healthy' WHERE id=$1`, identity); err != nil {
				t.Fatal(err)
			}
			// A previously assigned failed shard makes manual retry take the same
			// Worker advisory lock as dispatch after locking the task.
			if _, err := pg.pool.Exec(ctx, `UPDATE shards SET worker_id=$1 WHERE id=$1`, identity); err != nil {
				t.Fatal(err)
			}
			gate, err := pg.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer gate.Rollback(context.Background())
			if _, err := gate.Exec(ctx, `SELECT id FROM `+gateTable+` WHERE id=$1 FOR UPDATE`, identity); err != nil {
				t.Fatal(err)
			}
			waitForLock := func(pattern string) {
				t.Helper()
				for {
					var waiting bool
					if err := pg.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid() AND wait_event_type='Lock' AND query SIMILAR TO $1)`, pattern).Scan(&waiting); err != nil {
						t.Fatal(err)
					}
					if waiting {
						return
					}
					select {
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					case <-time.After(10 * time.Millisecond):
					}
				}
			}
			retryResult, assignmentResult := make(chan error, 1), make(chan error, 1)
			retry := func() {
				_, err := pg.RetryTaskShards(ctx, identity, identity, time.Now())
				retryResult <- err
			}
			assign := func() {
				assignmentResult <- pg.CreateAssignmentAndCommand(ctx, CreateAssignmentAndCommandParams{
					LeaseKey: lease.LeaseKey, LeaseOwner: lease.Owner, SchedulerEpoch: lease.Epoch,
					ShardID: identity, AttemptID: identity, AttemptNumber: 1, WorkerID: identity, AssignmentVersion: 1,
					CommandID: identity, CommandType: "start_copy", Payload: json.RawMessage(`{}`), PayloadHash: []byte("hash"), CreatedAt: now,
				})
			}
			if gateTable == "tasks" {
				go retry()
				waitForLock("%SELECT status,manifest_mode,manifest_state FROM tasks%")
				go assign()
				waitForLock("%max_shards_per_worker%FOR UPDATE%")
				probe, err := pg.pool.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				_, probeErr := probe.Exec(ctx, `SELECT id FROM shards WHERE id=$1 FOR UPDATE NOWAIT`, identity)
				_ = probe.Rollback(context.Background())
				if probeErr != nil {
					t.Errorf("assignment acquired shard before task: %v", probeErr)
				}
			} else {
				go assign()
				waitForLock("%(max_shards_per_worker|SELECT assignment_version, status)%FOR UPDATE%")
				go retry()
				waitForLock("%(SELECT status,manifest_mode,manifest_state FROM tasks|SELECT id,status FROM shards)%")
			}
			if err := gate.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			retryErr, assignmentErr := <-retryResult, <-assignmentResult
			if retryErr != nil {
				t.Fatalf("retry failed: %v", retryErr)
			}
			if assignmentErr != nil && !strings.Contains(assignmentErr.Error(), "no longer pending") {
				t.Fatalf("assignment failed: %v", assignmentErr)
			}
			if gateTable == "tasks" && assignmentErr != nil {
				t.Fatalf("assignment did not observe committed retry: %v", assignmentErr)
			}
			if gateTable == "shards" && assignmentErr == nil {
				t.Fatal("assignment did not recheck failed shard")
			}
		})
	}
}

func TestPostgresTaskShardRetryConcurrent(t *testing.T) {
	pg, lease, identity := observationEventFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, Status: model.TaskStatusFailed, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	for index := range 2 {
		if err := pg.CreateShard(&model.Shard{ID: fmt.Sprintf("%s-%d", identity, index), TaskID: identity, Status: model.ShardStatusFailed, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	start, results := make(chan struct{}), make(chan error, 2)
	for index := range 2 {
		go func() {
			<-start
			_, err := pg.RetryTaskShards(ctx, identity, fmt.Sprintf("%s-%d", identity, index), time.Now())
			results <- err
		}()
	}
	close(start)
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	drainObservations(t, pg, lease)
	var pending, executions int
	if err := pg.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM shards shard JOIN tasks task ON task.id=shard.task_id WHERE task.id=$1 AND shard.status='pending' AND shard.observation_execution_id=task.observation_execution_id),(SELECT count(*) FROM observation_executions WHERE task_id=$1 AND ended_at IS NULL)`, identity).Scan(&pending, &executions); err != nil || pending != 2 || executions != 1 {
		t.Fatalf("concurrent retries split execution: pending=%d executions=%d err=%v", pending, executions, err)
	}
}

// The PG fence must reject a reverted scan manifest for both retry shapes and
// leave the task and shard untouched.
// TestPostgresBulkAndSingleShardRetryConcurrent covers the two retry shapes
// racing for the same task. Both begin with SELECT ... FROM tasks FOR UPDATE,
// so they serialize: if the single-shard retry wins, the bulk retry sees the
// task already running and resets the remaining shards; if the bulk wins, the
// single-shard retry finds its shard pending and returns ErrTaskRetryConflict.
// Either way exactly one progress epoch bump happens and every failed shard
// ends up pending exactly once.
func TestPostgresBulkAndSingleShardRetryConcurrent(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	const rounds = 12
	const shardCount = 3
	for round := 0; round < rounds; round++ {
		t.Run(fmt.Sprintf("round-%02d", round), func(t *testing.T) {
			identity := uuid.NewString()
			now := time.Now()
			if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, Status: model.TaskStatusFailed, CreatedAt: now, UpdatedAt: now}); err != nil {
				t.Fatal(err)
			}
			if _, err := pg.pool.Exec(ctx, `UPDATE tasks SET progress_epoch=3,progress_pct=90 WHERE id=$1`, identity); err != nil {
				t.Fatal(err)
			}
			shards := make([]string, shardCount)
			for i := range shards {
				shards[i] = fmt.Sprintf("%s-%d", identity, i)
				if err := pg.CreateShard(&model.Shard{ID: shards[i], TaskID: identity, Status: model.ShardStatusFailed, CreatedAt: now, UpdatedAt: now}); err != nil {
					t.Fatal(err)
				}
			}
			t.Cleanup(func() {
				_ = pg.DeleteShardsByTask(identity)
				_ = pg.DeleteTask(identity)
			})

			start := make(chan struct{})
			var wg sync.WaitGroup
			var bulk, single TaskShardRetry
			var bulkErr, singleErr error
			wg.Add(2)
			go func() {
				defer wg.Done()
				<-start
				bulk, bulkErr = pg.RetryTaskFailedShards(ctx, identity, time.Now())
			}()
			go func() {
				defer wg.Done()
				<-start
				single, singleErr = pg.RetryTaskShards(ctx, identity, shards[0], time.Now())
			}()
			close(start)
			wg.Wait()

			if bulkErr != nil {
				t.Fatalf("round %d: bulk retry: %v", round, bulkErr)
			}
			singleWon := singleErr == nil
			if singleWon {
				if single.ResetCount != 1 {
					t.Fatalf("round %d: single retry reset %d shards, want 1", round, single.ResetCount)
				}
			} else if !errors.Is(singleErr, ErrTaskRetryConflict) {
				t.Fatalf("round %d: single retry error = %v, want ErrTaskRetryConflict", round, singleErr)
			}
			won := 0
			if singleWon {
				won = 1
			}
			if bulk.ResetCount+won != shardCount {
				t.Fatalf("round %d: bulk reset %d + single won %d != %d (double reset or lost shard)", round, bulk.ResetCount, won, shardCount)
			}

			task, ok := pg.GetTask(identity)
			if !ok {
				t.Fatalf("round %d: task disappeared", round)
			}
			if task.Status != model.TaskStatusRunning || task.ProgressEpoch != 4 || task.ProgressPct != 0 || task.LastRunAt == nil {
				t.Fatalf("round %d: task state = status %s epoch %d pct %d last_run %v, want running/4/0/set",
					round, task.Status, task.ProgressEpoch, task.ProgressPct, task.LastRunAt)
			}
			for _, shardID := range shards {
				shard, ok := pg.GetShard(shardID)
				if !ok || shard.Status != model.ShardStatusPending {
					t.Fatalf("round %d: shard %s = %+v, want pending", round, shardID, shard)
				}
			}
		})
	}
}

func TestPostgresRetryRejectedForRevertedScanManifest(t *testing.T) {
	pg, _, identity := observationEventFixture(t)
	ctx := context.Background()
	now := time.Now()
	if err := pg.CreateTask(&model.Task{
		ID: identity, Name: identity, Status: model.TaskStatusFailed,
		ManifestMode: true, ManifestState: model.ManifestStateReverted,
		CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := pg.CreateShard(&model.Shard{
		ID: identity, TaskID: identity, Status: model.ShardStatusFailed,
		CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	for _, shardID := range []string{"", identity} {
		if _, err := pg.RetryTaskShards(ctx, identity, shardID, now); !errors.Is(err, ErrTaskRetryConflict) {
			t.Fatalf("shardID=%q err = %v, want ErrTaskRetryConflict", shardID, err)
		}
	}
	task, ok := pg.GetTask(identity)
	if !ok || task.Status != model.TaskStatusFailed {
		t.Fatalf("task = %+v, want still failed", task)
	}
	shard, _ := pg.GetShard(identity)
	if shard.Status != model.ShardStatusFailed {
		t.Fatalf("shard status = %s, want failed", shard.Status)
	}
}

// TestPostgresRetryTaskFailedShards covers the bulk retry SQL: only failed and
// interrupted shards flip to pending, a failed task restarts, and the counters
// are reconciled from the reset shards.
func TestPostgresRetryTaskFailedShards(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	identity := uuid.NewString()
	now := time.Now()
	if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, Status: model.TaskStatusFailed, LastError: "boom", BytesDone: 100, FilesDone: 10, CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	// CreateTask does not persist the internal progress fields; seed them so
	// the retry's epoch bump and pct reset are observable.
	if _, err := pg.pool.Exec(ctx, `UPDATE tasks SET progress_epoch=3,progress_pct=90 WHERE id=$1`, identity); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = pg.DeleteShardsByTask(identity)
		_ = pg.DeleteTask(identity)
	})
	for _, shard := range []*model.Shard{
		{ID: identity + "-failed", TaskID: identity, Status: model.ShardStatusFailed, BytesDone: 10, FilesDone: 1, LastError: "boom", CreatedAt: now, UpdatedAt: now},
		{ID: identity + "-interrupted", TaskID: identity, Status: model.ShardStatusInterrupted, BytesDone: 5, FilesDone: 1, LastError: "lost", CreatedAt: now, UpdatedAt: now},
		{ID: identity + "-succeeded", TaskID: identity, Status: model.ShardStatusSucceeded, BytesDone: 20, FilesDone: 2, CreatedAt: now, UpdatedAt: now},
	} {
		if err := pg.CreateShard(shard); err != nil {
			t.Fatal(err)
		}
	}
	result, err := pg.RetryTaskFailedShards(ctx, identity, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if result.ResetCount != 2 || result.SkippedCount != 0 || result.Task == nil || result.Task.Status != model.TaskStatusRunning ||
		result.Task.LastError != "" || result.Task.BytesDone != 0 || result.Task.ProgressEpoch != 4 ||
		result.Task.ProgressPct != 0 || result.Task.LastRunAt == nil {
		t.Fatalf("bulk retry result = %+v", result)
	}
	for shardID, want := range map[string]model.ShardStatus{
		identity + "-failed":      model.ShardStatusPending,
		identity + "-interrupted": model.ShardStatusPending,
		identity + "-succeeded":   model.ShardStatusSucceeded,
	} {
		shard, ok := pg.GetShard(shardID)
		if !ok || shard.Status != want {
			t.Errorf("shard %s status = %v, want %s", shardID, shard, want)
		}
	}

	// A second call is a no-op on the now-running task.
	again, err := pg.RetryTaskFailedShards(ctx, identity, time.Now())
	if err != nil || again.ResetCount != 0 || again.Task.Status != model.TaskStatusRunning || again.Task.ProgressEpoch != 4 {
		t.Fatalf("second bulk retry = %+v, %v", again, err)
	}

	// The task keeps the 20 bytes of the successful shard, while the new
	// execution accounts for just the two retried shards.
	if _, err := pg.pool.Exec(ctx, "UPDATE shards SET status='succeeded',bytes_done=1 WHERE task_id=$1 AND status='pending'", identity); err != nil {
		t.Fatal(err)
	}
	snapshot, err := pg.ShardFinalizeSnapshot(identity)
	if err != nil || !snapshot.AllTerminal || snapshot.BytesDone != 22 {
		t.Fatal(snapshot, err)
	}
	if err := pg.FinalizeTaskResult(identity, model.TaskStatusCompleted, "", snapshot.BytesDone, snapshot.FilesDone, 0, time.Now()); err != nil {
		t.Fatal(err)
	}
	run, err := pg.MonitorRun(ctx, result.Task, "", true)
	if err != nil || run == nil || run.FinalBytes == nil {
		t.Fatal(run, err)
	}
	if *run.FinalBytes != 2 {
		t.Fatalf("retry transferred 2 bytes, monitor reported %d", *run.FinalBytes)
	}
}

// TestPostgresRetryTaskFailedShardsRunningKeepsProgress pins the other half
// of the restart rule: a running task retries its failed shards in place and
// must keep the live progress fields (epoch, pct, last_run_at), unlike a
// failed/completed task which starts a new run.
func TestPostgresRetryTaskFailedShardsRunningKeepsProgress(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	identity := uuid.NewString()
	now := time.Now()
	startedAt := now.Add(-time.Hour).Truncate(time.Microsecond)
	if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE tasks SET progress_epoch=3,progress_pct=90,last_run_at=$2 WHERE id=$1`, identity, startedAt); err != nil {
		t.Fatal(err)
	}
	failedShard, runningShard := identity+"-failed", identity+"-running"
	for _, shard := range []*model.Shard{
		{ID: failedShard, TaskID: identity, Status: model.ShardStatusFailed, CreatedAt: now, UpdatedAt: now},
		{ID: runningShard, TaskID: identity, Status: model.ShardStatusRunning, CreatedAt: now, UpdatedAt: now},
	} {
		if err := pg.CreateShard(shard); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		_ = pg.DeleteShardsByTask(identity)
		_ = pg.DeleteTask(identity)
	})

	result, err := pg.RetryTaskFailedShards(ctx, identity, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if result.ResetCount != 1 || result.SkippedCount != 0 {
		t.Fatalf("retried/skipped = %d/%d, want 1/0", result.ResetCount, result.SkippedCount)
	}
	task, ok := pg.GetTask(identity)
	if !ok {
		t.Fatal("task disappeared")
	}
	if task.Status != model.TaskStatusRunning || task.ProgressEpoch != 3 || task.ProgressPct != 90 ||
		task.LastRunAt == nil || task.LastRunAt.UnixMicro() != startedAt.UnixMicro() {
		t.Fatalf("running task progress changed: %+v", task)
	}
	if shard, _ := pg.GetShard(failedShard); shard.Status != model.ShardStatusPending {
		t.Fatalf("failed shard = %s, want pending", shard.Status)
	}
	if shard, _ := pg.GetShard(runningShard); shard.Status != model.ShardStatusRunning {
		t.Fatalf("running shard = %s, want running", shard.Status)
	}
}

// TestPostgresRetryTaskFailedShardsSkipsProtected pins the batch semantics: a
// shard owned by an independent rcd assignment is skipped and counted, instead
// of rejecting the whole retry (the single-shard path keeps its 409).
func TestPostgresRetryTaskFailedShardsSkipsProtected(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	identity := uuid.NewString()
	now := time.Now()
	if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, Status: model.TaskStatusFailed, BytesDone: 30, FilesDone: 3, CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	protectedShard := identity + "-protected"
	openShards := []string{identity + "-open-1", identity + "-open-2"}
	for _, shardID := range append(openShards, protectedShard) {
		if err := pg.CreateShard(&model.Shard{ID: shardID, TaskID: identity, Status: model.ShardStatusFailed, BytesDone: 10, FilesDone: 1, CreatedAt: now, UpdatedAt: now}); err != nil {
			t.Fatal(err)
		}
	}

	// Fabricate the independent rcd assignment that owns the protected shard.
	workerID, attemptID, commandID := uuid.NewString(), uuid.NewString(), uuid.NewString()
	if _, err := pg.pool.Exec(ctx, `INSERT INTO workers(id,rc_addr,last_seen) VALUES ($1,'',now())`, workerID); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `INSERT INTO agent_commands(command_id,worker_id,command_scope,resource_type,scheduler_epoch,command_type,payload,payload_hash) VALUES ($1,$2,'worker','x',1,'x','{}'::jsonb,$3)`, commandID, workerID, []byte("hash")); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status) VALUES ($1,$2,1,$3,1,1,'failed')`, attemptID, protectedShard, workerID); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `INSERT INTO independent_rcd_assignments(shard_id,attempt_id,worker_id,command_id,state_store_id,node_uid,execute_id) VALUES ($1,$2,$3,$4,'state','node','execute')`, protectedShard, attemptID, workerID, commandID); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(ctx, `DELETE FROM independent_rcd_assignments WHERE shard_id=$1`, protectedShard)
		_, _ = pg.pool.Exec(ctx, `DELETE FROM shard_attempts WHERE attempt_id=$1`, attemptID)
		_, _ = pg.pool.Exec(ctx, `DELETE FROM agent_commands WHERE command_id=$1`, commandID)
		_, _ = pg.pool.Exec(ctx, `DELETE FROM workers WHERE id=$1`, workerID)
		_ = pg.DeleteShardsByTask(identity)
		_ = pg.DeleteTask(identity)
	})

	result, err := pg.RetryTaskFailedShards(ctx, identity, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if result.ResetCount != 2 || result.SkippedCount != 1 {
		t.Fatalf("retried/skipped = %d/%d, want 2/1", result.ResetCount, result.SkippedCount)
	}
	for _, shardID := range openShards {
		if shard, ok := pg.GetShard(shardID); !ok || shard.Status != model.ShardStatusPending {
			t.Errorf("shard %s = %v, want pending", shardID, shard)
		}
	}
	if shard, ok := pg.GetShard(protectedShard); !ok || shard.Status != model.ShardStatusFailed {
		t.Errorf("protected shard = %v, want failed", shard)
	}
}
