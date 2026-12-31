package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/pgtest"
)

// drainObservations projects until the backlog is empty. The retry policy for
// a busy projector lives in internal/pgtest, shared with the api package, so
// the two suites cannot drift apart again: a client-side batch timeout does
// not release the transaction-scoped advisory lock synchronously, and the next
// call can legitimately observe "observation projector is busy".
func drainObservations(t *testing.T, pg *PG, lease SchedulerLease) {
	t.Helper()
	pgtest.Drain(t, func(ctx context.Context) (pgtest.Projection, error) {
		status, err := pg.ProjectObservations(ctx, lease)
		return pgtest.Projection{Pending: status.Pending, Quarantined: status.Quarantined, Processed: status.Processed}, err
	}, IsObservationProjectorBusy)
}

// projectObservation runs exactly one projection round, retrying the transient
// timeout and busy outcomes. Tests that assert on a single round's effect use
// this instead of calling ProjectObservations directly, which would fail the
// whole test on a busy projector.
func projectObservation(t *testing.T, pg *PG, lease SchedulerLease) pgtest.Projection {
	t.Helper()
	return pgtest.Project(t, func(ctx context.Context) (pgtest.Projection, error) {
		status, err := pg.ProjectObservations(ctx, lease)
		return pgtest.Projection{Pending: status.Pending, Quarantined: status.Quarantined, Processed: status.Processed}, err
	}, IsObservationProjectorBusy)
}

func observationEventFixture(t *testing.T) (*PG, SchedulerLease, string) {
	t.Helper()
	pg := openIntegrationPG(t)
	identity := "events-" + uuid.NewString()
	lease, err := pg.AcquireOrRenewLease(context.Background(), AcquireOrRenewLeaseParams{LeaseKey: identity, Owner: identity, TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	drainObservations(t, pg, lease)
	t.Cleanup(func() {
		_ = pg.DeleteShardsByTask(identity)
		_ = pg.DeleteTask(identity)
		_, _ = pg.pool.Exec(context.Background(), `UPDATE observation_events SET retry_at='-infinity' WHERE COALESCE(new_value,old_value)->>'id'=$1 OR COALESCE(new_value,old_value)->>'task_id'=$1`, identity)
	})
	return pg, lease, identity
}

func TestPostgresObservationEventHistory(t *testing.T) {
	pg, lease, identity := observationEventFixture(t)
	ctx := context.Background()
	now := time.Now()
	if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	for _, state := range []string{"failed", "pending", "running", "completed"} {
		if _, err := pg.pool.Exec(ctx, `UPDATE tasks SET status=$2 WHERE id=$1`, identity, state); err != nil {
			t.Fatal(err)
		}
	}
	if err := pg.DeleteTask(identity); err != nil {
		t.Fatal(err)
	}
	var before int
	if err := pg.pool.QueryRow(ctx, `SELECT count(*) FROM observation_executions WHERE task_id=$1`, identity).Scan(&before); err != nil || before != 0 {
		t.Fatalf("business transaction updated projection: %d, %v", before, err)
	}
	drainObservations(t, pg, lease)
	var executions, failed, success, canceled int
	if err := pg.pool.QueryRow(ctx, `SELECT count(*),count(*) FILTER(WHERE result='failed'),count(*) FILTER(WHERE result='success'),count(*) FILTER(WHERE result='canceled') FROM observation_executions WHERE task_id=$1`, identity).Scan(&executions, &failed, &success, &canceled); err != nil {
		t.Fatal(err)
	}
	if executions != 2 || failed != 1 || success != 1 || canceled != 0 {
		t.Fatalf("history = %d/%d/%d/%d", executions, failed, success, canceled)
	}
	var totalBefore, totalAfter int64
	if err := pg.pool.QueryRow(ctx, `SELECT COALESCE(sum(count),0)::bigint FROM observation_results`).Scan(&totalBefore); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE observation_events SET processed_at=NULL WHERE entity_kind='task' AND COALESCE(new_value,old_value)->>'id'=$1`, identity); err != nil {
		t.Fatal(err)
	}
	drainObservations(t, pg, lease)
	if err := pg.pool.QueryRow(ctx, `SELECT COALESCE(sum(count),0)::bigint FROM observation_results`).Scan(&totalAfter); err != nil || totalBefore != totalAfter {
		t.Fatalf("replay double counted: %d -> %d, %v", totalBefore, totalAfter, err)
	}
}

func TestPostgresObservationLateCommitAndRollback(t *testing.T) {
	pg, lease, identity := observationEventFixture(t)
	ctx := context.Background()
	transaction, err := pg.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer transaction.Rollback(ctx)
	if _, err := transaction.Exec(ctx, `INSERT INTO tasks(id,name,source_fs,destination_fs,status,created_at,updated_at) VALUES($1,$1,'','','running',now(),now())`, identity); err != nil {
		t.Fatal(err)
	}
	other := identity + "-later-id"
	if err := pg.CreateTask(&model.Task{ID: other, Name: other, Status: model.TaskStatusRunning, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pg.DeleteTask(other) })
	drainObservations(t, pg, lease)
	if err := transaction.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	drainObservations(t, pg, lease)
	var count int
	if err := pg.pool.QueryRow(ctx, `SELECT count(*) FROM observation_executions WHERE task_id=$1`, identity).Scan(&count); err != nil || count != 1 {
		t.Fatalf("late smaller scan id was lost: %d, %v", count, err)
	}
	transaction, err = pg.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := transaction.Exec(ctx, `UPDATE tasks SET status='failed' WHERE id=$1`, identity); err != nil {
		t.Fatal(err)
	}
	if err := transaction.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	drainObservations(t, pg, lease)
	if err := pg.pool.QueryRow(ctx, `SELECT count(*) FROM observation_executions WHERE task_id=$1 AND ended_at IS NULL`, identity).Scan(&count); err != nil || count != 1 {
		t.Fatalf("rolled back transition escaped: %d, %v", count, err)
	}
}

func TestPostgresObservationOppositeWorkerSnapshots(t *testing.T) {
	pg, lease, identity := observationEventFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const tasks = 100
	workers := []string{identity + "-a", identity + "-b"}
	for _, worker := range workers {
		if err := pg.RegisterWorker(&model.Worker{ID: worker, LastSeen: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM shards WHERE task_id LIKE $1`, identity+"%")
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM tasks WHERE id LIKE $1`, identity+"%")
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM workers WHERE id=ANY($1)`, workers)
	})
	var snapshots [2][]SnapshotAttempt
	for index := range tasks {
		taskID := fmt.Sprintf("%s-%03d", identity, index)
		if err := pg.CreateTask(&model.Task{ID: taskID, Name: taskID, Status: model.TaskStatusRunning, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
			t.Fatal(err)
		}
		for workerIndex, worker := range workers {
			shardID := taskID + worker
			if err := pg.CreateShard(&model.Shard{ID: shardID, TaskID: taskID, Status: model.ShardStatusRunning, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
				t.Fatal(err)
			}
			if _, err := pg.pool.Exec(ctx, `INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status) VALUES($1,$1,1,$2,1,1,'running');`, shardID, worker); err != nil {
				t.Fatal(err)
			}
			if _, err := pg.pool.Exec(ctx, `UPDATE shards SET attempt_id=$1,worker_id=$2,assignment_version=1,scheduler_epoch=1 WHERE id=$1`, shardID, worker); err != nil {
				t.Fatal(err)
			}
			snapshots[workerIndex] = append(snapshots[workerIndex], SnapshotAttempt{AttemptID: shardID, AssignmentVersion: 1, SchedulerEpoch: 1, State: agentcontract.ServerAttemptSucceeded, Progress: json.RawMessage(`{"completed_bytes":100,"completed_files":1}`)})
		}
	}
	for left, right := 0, len(snapshots[1])-1; left < right; left, right = left+1, right-1 {
		snapshots[1][left], snapshots[1][right] = snapshots[1][right], snapshots[1][left]
	}
	start := make(chan struct{})
	results := make(chan error, 2)
	for index, worker := range workers {
		go func() {
			<-start
			_, err := pg.AcceptSnapshot(ctx, AcceptSnapshotParams{SnapshotID: uuid.NewString(), WorkerID: worker, AgentEpoch: "epoch", Payload: json.RawMessage(`{}`), Attempts: snapshots[index], ReceivedAt: time.Now()})
			results <- err
		}()
	}
	close(start)
	for range 2 {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	if t.Failed() {
		return
	}
	drainObservations(t, pg, lease)
	var succeeded int
	if err := pg.pool.QueryRow(ctx, `SELECT count(*) FROM shards WHERE task_id LIKE $1 AND status='succeeded'`, identity+"%").Scan(&succeeded); err != nil || succeeded != tasks*2 {
		t.Fatalf("snapshots not reconciled: %d, %v", succeeded, err)
	}
}

func TestPostgresObservationProjectionGate(t *testing.T) {
	pg, lease, identity := observationEventFixture(t)
	if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, Status: model.TaskStatusRunning, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	check := func() error {
		return pg.ObserveBusiness(context.Background(), lease, func(transaction *BusinessObservationTx) error {
			return transaction.RequireProjected(context.Background(), 10*time.Second)
		})
	}
	if err := check(); !errors.Is(err, ErrObservationBehind) {
		t.Fatalf("pending lifecycle accepted: %v", err)
	}
	drainObservations(t, pg, lease)
	if err := check(); err != nil {
		t.Fatal(err)
	}
}

func TestPostgresObservationRemoteHistory(t *testing.T) {
	pg, lease, identity := observationEventFixture(t)
	ctx := context.Background()
	if err := pg.CreateRemote(&model.Remote{ID: identity, Name: identity, Type: "s3", Params: map[string]string{"dm_region": identity}, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pg.pool.Exec(context.Background(), `DELETE FROM remotes WHERE id=$1`, identity) })
	for _, state := range []struct{ suffix, status string }{{"first", "running"}, {"first", "succeeded"}, {"second", "running"}} {
		if _, err := pg.pool.Exec(ctx, `UPDATE remotes SET sync=jsonb_build_object('id',$2::text,'status',$3::text,'started_at',clock_timestamp(),'deadline',clock_timestamp()+interval '1 minute') WHERE id=$1`, identity, identity+state.suffix, state.status); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pg.pool.Exec(ctx, `DELETE FROM remotes WHERE id=$1`, identity); err != nil {
		t.Fatal(err)
	}
	drainObservations(t, pg, lease)
	var success, canceled int
	if err := pg.pool.QueryRow(ctx, `SELECT count(*) FILTER(WHERE result='success'),count(*) FILTER(WHERE result='canceled') FROM observation_remote_syncs WHERE remote_id=$1`, identity).Scan(&success, &canceled); err != nil || success != 1 || canceled != 1 {
		t.Fatalf("remote history = %d/%d, %v", success, canceled, err)
	}
}

func TestPostgresObservationRemoteBacklogDoesNotInventTimeout(t *testing.T) {
	pg, lease, identity := observationEventFixture(t)
	ctx := context.Background()
	if err := pg.CreateRemote(&model.Remote{ID: identity, Name: identity, Type: "s3", Params: map[string]string{"dm_region": identity}, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pg.pool.Exec(context.Background(), `DELETE FROM remotes WHERE id=$1`, identity) })
	for _, state := range []string{"running", "succeeded"} {
		if _, err := pg.pool.Exec(ctx, `UPDATE remotes SET sync=jsonb_build_object('id',$1::text,'status',$2::text,'started_at',clock_timestamp()-interval '2 minutes','deadline',clock_timestamp()-interval '1 minute','finished_at',clock_timestamp()-interval '90 seconds') WHERE id=$1`, identity, state); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE observation_events SET retry_at=clock_timestamp()+interval '1 hour' WHERE entity_kind='remote' AND new_value->>'id'=$1 AND new_value->'sync'->>'status'='succeeded'`, identity); err != nil {
		t.Fatal(err)
	}
	projectObservation(t, pg, lease)
	var ended bool
	if err := pg.pool.QueryRow(ctx, `SELECT ended_at IS NOT NULL FROM observation_remote_syncs WHERE sync_id=$1`, identity).Scan(&ended); err != nil || ended {
		t.Fatalf("backlogged terminal was converted to a timeout: %v, %v", ended, err)
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE observation_events SET retry_at='-infinity' WHERE entity_kind='remote' AND COALESCE(new_value,old_value)->>'id'=$1`, identity); err != nil {
		t.Fatal(err)
	}
	drainObservations(t, pg, lease)
	var result string
	if err := pg.pool.QueryRow(ctx, `SELECT result FROM observation_remote_syncs WHERE sync_id=$1`, identity).Scan(&result); err != nil || result != "success" {
		t.Fatalf("remote result = %s, %v", result, err)
	}
}

func TestPostgresObservationQuarantine(t *testing.T) {
	pg, lease, identity := observationEventFixture(t)
	ctx := context.Background()
	instance := uuid.NewString()
	if _, err := pg.pool.Exec(ctx, `INSERT INTO observation_events(entity_kind,entity_instance,entity_version,schema_version,new_value) VALUES('task',$1,1,99,jsonb_build_object('id',$2::text))`, instance, identity); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM observation_events WHERE entity_instance=$1`, instance)
	})
	for range 3 {
		projectObservation(t, pg, lease)
		if _, err := pg.pool.Exec(ctx, `UPDATE observation_events SET retry_at='-infinity' WHERE entity_instance=$1`, instance); err != nil {
			t.Fatal(err)
		}
	}
	var quarantined bool
	var attempts int
	if err := pg.pool.QueryRow(ctx, `SELECT quarantined,attempts FROM observation_events WHERE entity_instance=$1`, instance).Scan(&quarantined, &attempts); err != nil || !quarantined || attempts != 3 {
		t.Fatalf("bad event was not isolated: %v/%d, %v", quarantined, attempts, err)
	}
	if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, Status: model.TaskStatusRunning, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	projectObservation(t, pg, lease)
	if err := pg.ObserveBusiness(ctx, lease, func(transaction *BusinessObservationTx) error {
		return transaction.RequireProjected(ctx, 10*time.Second)
	}); !errors.Is(err, ErrObservationBehind) {
		t.Fatalf("quarantine declared complete: %v", err)
	}
}

func TestPostgresObservationBehindDetails(t *testing.T) {
	pg, lease, identity := observationEventFixture(t)
	ctx := context.Background()
	instance := uuid.NewString()
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO observation_events(entity_kind,entity_instance,entity_version,new_value,error) VALUES
		('task',$1,1,jsonb_build_object('id',$2::text),''),
		('shard',$1,1,jsonb_build_object('id',$2::text),''),
		('attempt',$1,1,jsonb_build_object('id',$2::text),'waiting_task'),
		('remote',$1,1,jsonb_build_object('id',$2::text),'constraint')`, instance, identity); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM observation_events WHERE entity_instance=$1`, instance)
	})
	if _, err := pg.pool.Exec(ctx, `UPDATE observation_events SET retry_at=clock_timestamp()+interval '5 seconds' WHERE entity_instance=$1 AND entity_kind='shard'`, instance); err != nil {
		t.Fatal(err)
	}
	var behind *ObservationBehindError
	err := pg.ObserveBusiness(ctx, lease, func(transaction *BusinessObservationTx) error {
		return transaction.RequireProjected(ctx, 10*time.Second)
	})
	if !errors.As(err, &behind) {
		t.Fatalf("err = %v, want *ObservationBehindError", err)
	}
	if !errors.Is(err, ErrObservationBehind) {
		t.Fatalf("errors.Is(err, ErrObservationBehind) = false for %v", err)
	}
	if behind.Pending < 4 || behind.Task < 1 || behind.Shard < 1 || behind.Waiting < 1 || behind.Errored < 1 {
		t.Fatalf("behind = %+v", behind)
	}
	if !behind.CollectionDeferred() {
		t.Fatalf("fresh unquarantined backlog should be deferred: %+v", behind)
	}
	details := behind.ErrorDetails()
	taskPending, _ := details["observation_pending_task"].(int64)
	shardPending, _ := details["observation_pending_shard"].(int64)
	waiting, _ := details["observation_pending_waiting"].(int64)
	failed, _ := details["observation_pending_failed"].(int64)
	if taskPending < 1 || shardPending < 1 || waiting < 1 || failed < 1 {
		t.Fatalf("details = %#v", details)
	}
	if behind.OldestSeconds < 0 || behind.NextRetrySeconds <= 0 || behind.NextRetrySeconds > 6 {
		t.Fatalf("unexpected age/retry: %+v", behind)
	}
}

func TestPostgresObservationExecutionBindingAndDependency(t *testing.T) {
	pg, lease, identity := observationEventFixture(t)
	ctx := context.Background()
	now := time.Now()
	if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	if err := pg.RegisterWorker(&model.Worker{ID: identity, LastSeen: now}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pg.pool.Exec(context.Background(), `DELETE FROM workers WHERE id=$1`, identity) })
	if err := pg.CreateShard(&model.Shard{ID: identity, TaskID: identity, Status: model.ShardStatusRunning, CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status) VALUES($1,$1,1,$1,1,1,'running')`, identity); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE observation_events SET retry_at=clock_timestamp()+interval '1 hour' WHERE entity_kind='task' AND new_value->>'id'=$1`, identity); err != nil {
		t.Fatal(err)
	}
	projectObservation(t, pg, lease)
	var waiting int
	if err := pg.pool.QueryRow(ctx, `SELECT count(*) FROM observation_events WHERE entity_kind IN ('shard','attempt') AND new_value->>'id'=$1 AND processed_at IS NULL AND error IN ('waiting_task','waiting_shard')`, identity).Scan(&waiting); err != nil || waiting != 2 {
		t.Fatalf("missing parents were not deferred: %d, %v", waiting, err)
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE observation_events SET retry_at='-infinity' WHERE COALESCE(new_value,old_value)->>'id'=$1`, identity); err != nil {
		t.Fatal(err)
	}
	drainObservations(t, pg, lease)
	var original string
	if err := pg.pool.QueryRow(ctx, `SELECT observation_execution_id::text FROM tasks WHERE id=$1`, identity).Scan(&original); err != nil {
		t.Fatal(err)
	}
	for _, state := range []string{"failed", "pending", "running"} {
		if _, err := pg.pool.Exec(ctx, `UPDATE tasks SET status=$2 WHERE id=$1`, identity, state); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE shards SET status='pending' WHERE id=$1`, identity); err != nil {
		t.Fatal(err)
	}
	drainObservations(t, pg, lease)
	var taskExecution, shardExecution, attemptExecution string
	if err := pg.pool.QueryRow(ctx, `SELECT task.observation_execution_id::text,shard.observation_execution_id::text,attempt.observation_execution_id::text FROM tasks task JOIN shards shard ON shard.task_id=task.id JOIN shard_attempts attempt ON attempt.shard_id=shard.id WHERE task.id=$1`, identity).Scan(&taskExecution, &shardExecution, &attemptExecution); err != nil {
		t.Fatal(err)
	}
	if taskExecution == original || shardExecution != taskExecution || attemptExecution != original {
		t.Fatalf("execution rebinding crossed attempts: %s/%s/%s, original %s", taskExecution, shardExecution, attemptExecution, original)
	}
}

func TestPostgresObservationTaskIdentityReuse(t *testing.T) {
	pg, lease, identity := observationEventFixture(t)
	ctx := context.Background()
	create := func() {
		t.Helper()
		if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, Status: model.TaskStatusRunning, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	create()
	drainObservations(t, pg, lease)
	if err := pg.DeleteTask(identity); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE observation_events SET retry_at=clock_timestamp()+interval '1 hour' WHERE entity_kind='task' AND old_value->>'id'=$1 AND new_value IS NULL`, identity); err != nil {
		t.Fatal(err)
	}
	create()
	projectObservation(t, pg, lease)
	var waiting bool
	if err := pg.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM observation_events WHERE entity_kind='task' AND new_value->>'id'=$1 AND error='waiting_task_instance')`, identity).Scan(&waiting); err != nil || !waiting {
		t.Fatalf("reused identity did not wait for prior tombstone: %v, %v", waiting, err)
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE observation_events SET retry_at='-infinity' WHERE COALESCE(new_value,old_value)->>'id'=$1`, identity); err != nil {
		t.Fatal(err)
	}
	drainObservations(t, pg, lease)
	var active, canceled int
	if err := pg.pool.QueryRow(ctx, `SELECT count(*) FILTER(WHERE ended_at IS NULL),count(*) FILTER(WHERE result='canceled') FROM observation_executions WHERE task_id=$1`, identity).Scan(&active, &canceled); err != nil || active != 1 || canceled != 1 {
		t.Fatalf("identity reuse changed old execution: %d/%d, %v", active, canceled, err)
	}
}

func TestPostgresObservationQueuedCancellationDoesNotInventExecution(t *testing.T) {
	pg, lease, identity := observationEventFixture(t)
	ctx := context.Background()
	if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, Status: model.TaskStatusPending, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	for _, state := range []string{"canceling", "canceled"} {
		if _, err := pg.pool.Exec(ctx, `UPDATE tasks SET status=$2 WHERE id=$1`, identity, state); err != nil {
			t.Fatal(err)
		}
	}
	drainObservations(t, pg, lease)
	var executions, closedQueues int
	if err := pg.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM observation_executions WHERE task_id=$1),(SELECT count(*) FROM observation_queues WHERE task_id=$1 AND closed_at IS NOT NULL)`, identity).Scan(&executions, &closedQueues); err != nil || executions != 0 || closedQueues != 1 {
		t.Fatalf("queued cancellation invented execution: %d/%d, %v", executions, closedQueues, err)
	}
}

func TestPostgresObservationProjectorLeaseFencing(t *testing.T) {
	pg, lease, identity := observationEventFixture(t)
	ctx := context.Background()
	if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, Status: model.TaskStatusRunning, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE scheduler_leases SET epoch=epoch+1 WHERE lease_key=$1`, lease.LeaseKey); err != nil {
		t.Fatal(err)
	}
	if _, err := pgtest.RetryTransient(t, func() (struct{}, error) {
		_, err := pg.ProjectObservations(ctx, lease)
		return struct{}{}, err
	}, IsObservationProjectorBusy); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("obsolete projector committed: %v", err)
	}
	var executions, processed int
	if err := pg.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM observation_executions WHERE task_id=$1),(SELECT count(*) FROM observation_events WHERE entity_kind='task' AND new_value->>'id'=$1 AND processed_at IS NOT NULL)`, identity).Scan(&executions, &processed); err != nil || executions != 0 || processed != 0 {
		t.Fatalf("failed fence partially committed projection/marker: %d/%d, %v", executions, processed, err)
	}
	lease.Epoch++
	drainObservations(t, pg, lease)
}

// The projection that times out is killed client-side: the batch query's
// context expires, pgx closes the connection, and the PostgreSQL backend is
// still blocked on the lease row lock. It only rolls back - and releases the
// transaction-scoped advisory lock - after it wakes up and notices the dead
// connection, so "ProjectObservations returned" does not imply "lock released".
// The final call below therefore polls until the lock is free instead of racing
// the asynchronous release. Busy is a normal production outcome too (another
// worker may hold the lock) and callers retry on the next tick.
func TestPostgresObservationProjectorShrinksTimedOutBatch(t *testing.T) {
	pg, lease, identity := observationEventFixture(t)
	if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, Status: model.TaskStatusRunning, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	blocker, err := pg.pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Rollback(context.Background())
	if _, err := blocker.Exec(context.Background(), `SELECT 1 FROM scheduler_leases WHERE lease_key=$1 FOR UPDATE`, lease.LeaseKey); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.ProjectObservations(context.Background(), lease); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("blocked projection returned %v", err)
	}
	if limit := pg.projectionBatchLimit.Load(); limit != 500 {
		t.Fatalf("timed out batch did not shrink: %d", limit)
	}
	if err := blocker.Rollback(context.Background()); err != nil {
		t.Fatal(err)
	}
	var processed int
	if err := pg.pool.QueryRow(context.Background(), `SELECT count(*) FROM observation_events WHERE entity_kind='task' AND new_value->>'id'=$1 AND processed_at IS NOT NULL`, identity).Scan(&processed); err != nil || processed != 0 {
		t.Fatalf("timeout committed an event marker: %d, %v", processed, err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := pg.ProjectObservations(canceled, lease); !errors.Is(err, context.Canceled) || pg.projectionBatchLimit.Load() != 500 {
		t.Fatalf("cancellation changed the batch budget: %v", err)
	}
	if _, err := pgtest.RetryTransient(t, func() (struct{}, error) {
		_, err := pg.ProjectObservations(context.Background(), lease)
		return struct{}{}, err
	}, IsObservationProjectorBusy); err != nil {
		t.Fatal(err)
	}
	if limit := pg.projectionBatchLimit.Load(); limit < 500 || limit > 625 {
		t.Fatalf("successful batch grew without bound: %d", limit)
	}
	drainObservations(t, pg, lease)
}

func TestPostgresObservationBurstAfterIdle(t *testing.T) {
	pg, lease, identity := observationEventFixture(t)
	ctx := context.Background()
	if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, Status: model.TaskStatusRunning, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	drainObservations(t, pg, lease)
	if _, err := pg.pool.Exec(ctx, `ANALYZE observation_events`); err != nil {
		t.Fatal(err)
	}
	for range 7 {
		projectObservation(t, pg, lease)
	}
	const shards = 10000
	if _, err := pg.pool.Exec(ctx, `INSERT INTO shards(id,task_id,status,created_at,updated_at) SELECT $1 || '-' || sequence::text,$1,'pending',now(),now() FROM generate_series(1,$2::integer) sequence`, identity, shards); err != nil {
		t.Fatal(err)
	}
	drainObservations(t, pg, lease)
	var pending int
	if err := pg.pool.QueryRow(ctx, `SELECT pending FROM observation_shard_counts WHERE task_id=$1`, identity).Scan(&pending); err != nil || pending != shards {
		t.Fatalf("idle-to-burst projection did not catch up: %d, %v", pending, err)
	}
}

func TestPostgresObservationDependencyBacklogDoesNotStarveNewEntity(t *testing.T) {
	pg, lease, identity := observationEventFixture(t)
	ctx := context.Background()
	if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, Status: model.TaskStatusRunning, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE observation_events SET retry_at=clock_timestamp()+interval '1 hour' WHERE entity_kind='task' AND new_value->>'id'=$1`, identity); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `INSERT INTO shards(id,task_id,status,created_at,updated_at) SELECT $1 || '-' || sequence::text,$1,'pending',now(),now() FROM generate_series(1,1100) sequence`, identity); err != nil {
		t.Fatal(err)
	}
	other := identity + "-independent"
	if err := pg.CreateTask(&model.Task{ID: other, Name: other, Status: model.TaskStatusRunning, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pg.DeleteTask(other) })
	projectObservation(t, pg, lease)
	if _, err := pg.pool.Exec(ctx, `UPDATE observation_events SET retry_at=clock_timestamp()-interval '1 second' WHERE error='waiting_task' AND new_value->>'task_id'=$1`, identity); err != nil {
		t.Fatal(err)
	}
	projectObservation(t, pg, lease)
	var observed int
	if err := pg.pool.QueryRow(ctx, `SELECT count(*) FROM observation_executions WHERE task_id=$1`, other).Scan(&observed); err != nil || observed != 1 {
		t.Fatalf("dependency backlog starved independent entity: %d, %v", observed, err)
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE observation_events SET retry_at='-infinity' WHERE COALESCE(new_value,old_value)->>'id'=$1 OR COALESCE(new_value,old_value)->>'task_id'=$1`, identity); err != nil {
		t.Fatal(err)
	}
	drainObservations(t, pg, lease)
}

func TestPostgresObservationDispatchWaitStartsAfterImporting(t *testing.T) {
	pg, lease, identity := observationEventFixture(t)
	ctx := context.Background()
	if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, Status: model.TaskStatusImporting, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := pg.CreateShard(&model.Shard{ID: identity, TaskID: identity, Status: model.ShardStatusPending, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE observation_events SET occurred_at=clock_timestamp()-interval '1 hour' WHERE entity_kind IN ('task','shard') AND new_value->>'id'=$1`, identity); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE tasks SET status='running' WHERE id=$1`, identity); err != nil {
		t.Fatal(err)
	}
	drainObservations(t, pg, lease)
	var waitStarted, runningStarted time.Time
	if err := pg.pool.QueryRow(ctx, `SELECT dispatch_wait_started_at,phase_started_at FROM observation_executions WHERE task_id=$1 AND ended_at IS NULL`, identity).Scan(&waitStarted, &runningStarted); err != nil || !waitStarted.Equal(runningStarted) {
		t.Fatalf("dispatch waiting includes importing time: %s/%s, %v", waitStarted, runningStarted, err)
	}
}
