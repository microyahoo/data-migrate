package api

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
	dto "github.com/prometheus/client_model/go"
)

func requireWorkerTransfer(t *testing.T, fixture *businessReviewFixture, observable bool, speed float64) map[string]*dto.MetricFamily {
	t.Helper()
	families := fixture.collect()
	labels := map[string]string{"worker_id": fixture.identity}
	requireBusinessReviewGauge(t, families, "worker_transfer_speed_observable", labels, metricBool(observable))
	if observable {
		requireBusinessReviewGauge(t, families, "worker_transfer_speed_bytes_per_second", labels, speed)
	} else if findBusinessMetric(families["dataflux_worker_transfer_speed_bytes_per_second"], labels) != nil {
		t.Fatal("incomplete worker speed was exported")
	}
	return families
}

func failWorkerTransferImport(t *testing.T, fixture *businessReviewFixture) {
	t.Helper()
	fixture.server.failManifestImport(fixture.identity, errors.New("manifest producer failed with an active attempt"))
	task, ok := fixture.pg.GetTask(fixture.identity)
	if !ok {
		t.Fatal("failed task is missing")
	}
	if task.Status != model.TaskStatusFailed {
		t.Fatalf("task status = %q, want %q", task.Status, model.TaskStatusFailed)
	}
}

func addWorkerTransferTask(t *testing.T, fixture *businessReviewFixture, suffix string, taskType model.TaskType, speed float64) string {
	t.Helper()
	identity := fixture.identity + "-" + suffix
	now := time.Now()
	if err := fixture.pg.CreateTask(&model.Task{ID: identity, Name: identity, TaskType: taskType, Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = fixture.pg.DeleteShardsByTask(identity)
		_ = fixture.pg.DeleteTask(identity)
	})
	if err := fixture.pg.CreateShard(&model.Shard{ID: identity, TaskID: identity, Status: model.ShardStatusRunning, CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	fixture.exec(`INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status) VALUES($1,$1,1,$2,1,1,'running')`, identity, fixture.identity)
	fixture.exec(`UPDATE shards SET attempt_id=$1,worker_id=$2 WHERE id=$1`, identity, fixture.identity)
	fixture.sample(identity, speed)
	return identity
}

func TestBusinessWorkerSpeedIndependentLifecyclePostgres(t *testing.T) {
	for _, lifecycle := range []string{"failed", "expired_failure", "completed", "canceled", "deleted", "rerun"} {
		t.Run(lifecycle, func(t *testing.T) {
			fixture := newBusinessReviewFixture(t)
			failsImport := lifecycle == "failed" || lifecycle == "expired_failure" || lifecycle == "rerun"
			status := model.TaskStatusRunning
			if failsImport {
				status = model.TaskStatusImporting
			}
			fixture.exec(`UPDATE tasks SET manifest_mode=true,status=$2 WHERE id=$1`, fixture.identity, status)
			shard := fixture.shard("transfer", "running", true)
			fixture.sample(shard, 12)
			requireWorkerTransfer(t, fixture, true, 12)
			if failsImport {
				failWorkerTransferImport(t, fixture)
				families := requireWorkerTransfer(t, fixture, true, 12)
				if findBusinessMetric(families["dataflux_task_execution_failure_timestamp_seconds"], map[string]string{"task_id": fixture.identity}) == nil {
					t.Fatal("failure detail disappeared")
				}
			}
			switch lifecycle {
			case "expired_failure":
				fixture.exec(`UPDATE observation_executions SET ended_at=clock_timestamp()-interval '25 hours' WHERE task_id=$1`, fixture.identity)
			case "completed", "canceled":
				fixture.exec(`UPDATE tasks SET status=$2 WHERE id=$1`, fixture.identity, lifecycle)
			case "deleted":
				if err := fixture.pg.DeleteTask(fixture.identity); err != nil {
					t.Fatal(err)
				}
			case "rerun":
				fixture.exec(`UPDATE tasks SET status='running' WHERE id=$1`, fixture.identity)
			}
			families := requireWorkerTransfer(t, fixture, true, 12)
			if lifecycle == "expired_failure" && findBusinessMetric(families["dataflux_task_execution_failure_timestamp_seconds"], map[string]string{"task_id": fixture.identity}) != nil {
				t.Fatal("expired failure detail remains")
			}
			other := addWorkerTransferTask(t, fixture, "other", model.TaskTypeSync, 5)
			requireWorkerTransfer(t, fixture, true, 17)
			fixture.exec(`UPDATE observation_live_progress SET received_at=clock_timestamp()-interval '1 minute' WHERE attempt_id=$1`, shard)
			requireWorkerTransfer(t, fixture, false, 0)
			fixture.sample(shard, 12)
			requireWorkerTransfer(t, fixture, true, 17)
			fixture.exec(`UPDATE shard_attempts SET status='failed' WHERE attempt_id=$1`, shard)
			requireWorkerTransfer(t, fixture, true, 5)
			fixture.exec(`UPDATE shard_attempts SET status='succeeded' WHERE attempt_id=$1`, other)
			requireWorkerTransfer(t, fixture, true, 0)
			fixture.exec(`UPDATE workers SET connection_state='disconnected' WHERE id=$1`, fixture.identity)
			requireWorkerTransfer(t, fixture, false, 0)
		})
	}
}

func TestBusinessWorkerSpeedAttemptCompletenessPostgres(t *testing.T) {
	fixture := newBusinessReviewFixture(t)
	fixture.exec(`UPDATE tasks SET manifest_mode=true,status='importing' WHERE id=$1`, fixture.identity)
	shard := fixture.shard("transfer", "running", true)
	fixture.sample(shard, 12)
	failWorkerTransferImport(t, fixture)
	fixture.exec(`UPDATE observation_live_progress SET received_at=clock_timestamp()-interval '1 minute' WHERE attempt_id=$1`, shard)
	requireWorkerTransfer(t, fixture, false, 0)
	fixture.sample(shard, 0)
	requireWorkerTransfer(t, fixture, true, 0)
	fixture.sample(shard, 12)
	for _, state := range []string{"assigned", "starting", "unknown", "running", "cancel_requested", "stopping"} {
		fixture.exec(`UPDATE shard_attempts SET status=$2 WHERE attempt_id=$1`, shard, state)
		observable := state == "running" || state == "cancel_requested" || state == "stopping"
		requireWorkerTransfer(t, fixture, observable, 12)
	}
	fixture.exec(`UPDATE workers SET connection_id='new-connection' WHERE id=$1`, fixture.identity)
	requireWorkerTransfer(t, fixture, false, 0)
	fixture.exec(`UPDATE workers SET connection_id='current' WHERE id=$1`, fixture.identity)
	fixture.exec(`UPDATE observation_live_progress SET speed=NULL WHERE attempt_id=$1`, shard)
	requireWorkerTransfer(t, fixture, false, 0)
	fixture.sample(shard, 12)
	fixture.exec(`INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status) VALUES($1,$2,2,$3,2,1,'running')`, shard+"-new", shard, fixture.identity)
	fixture.exec(`UPDATE shards SET attempt_id=$2 WHERE id=$1`, shard, shard+"-new")
	fixture.sample(shard+"-new", 5)
	requireWorkerTransfer(t, fixture, false, 0)
	fixture.exec(`UPDATE shard_attempts SET status='interrupted' WHERE attempt_id=$1`, shard)
	requireWorkerTransfer(t, fixture, true, 5)
	fixture.exec(`DELETE FROM observation_live_progress WHERE attempt_id=$1`, shard+"-new")
	requireWorkerTransfer(t, fixture, false, 0)
	fixture.exec(`UPDATE shard_attempts SET status='succeeded' WHERE attempt_id=$1`, shard+"-new")
	requireWorkerTransfer(t, fixture, true, 0)
	missing := fixture.shard("missing-attempt", "running", false)
	fixture.exec(`UPDATE shards SET worker_id=$2 WHERE id=$1`, missing, fixture.identity)
	requireWorkerTransfer(t, fixture, false, 0)
}

func TestBusinessWorkerSpeedTaskIdentityPostgres(t *testing.T) {
	fixture := newBusinessReviewFixture(t)
	shard := fixture.shard("transfer", "running", true)
	fixture.sample(shard, 12)
	insight := addWorkerTransferTask(t, fixture, "insight", model.TaskTypeInsight, 100)
	fixture.exec(`UPDATE tasks SET status='failed' WHERE id=$1`, insight)
	fixture.exec(`DELETE FROM observation_live_progress WHERE attempt_id=$1`, insight)
	fixture.exec(`DELETE FROM tasks WHERE id=$1`, insight)
	requireWorkerTransfer(t, fixture, true, 12)
	fixture.exec(`DELETE FROM tasks WHERE id=$1`, fixture.identity)
	now := time.Now()
	if err := fixture.pg.CreateTask(&model.Task{ID: fixture.identity, Name: fixture.identity, TaskType: model.TaskTypeInsight, Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	requireWorkerTransfer(t, fixture, true, 12)
	fixture.exec(`UPDATE shard_attempts SET observation_execution_id=NULL WHERE attempt_id=$1`, shard)
	requireWorkerTransfer(t, fixture, false, 0)
}

func TestBusinessWorkerSpeedPaginationPostgres(t *testing.T) {
	fixture := newBusinessReviewFixture(t)
	fixture.exec(`UPDATE tasks SET manifest_mode=true,status='importing' WHERE id=$1`, fixture.identity)
	fixture.exec(`INSERT INTO shards(id,task_id,status,created_at,updated_at) SELECT $1||'-'||lpad(sequence::text,4,'0'),$1,'running',now(),now() FROM generate_series(1,1001) sequence`, fixture.identity)
	fixture.exec(`INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status) SELECT id,id,1,$1,1,1,'running' FROM shards WHERE task_id=$1`, fixture.identity)
	fixture.exec(`UPDATE shards SET attempt_id=id,worker_id=$1 WHERE task_id=$1`, fixture.identity)
	fixture.exec(`INSERT INTO observation_live_progress(attempt_id,sample_id,sampled_at,received_at,speed,connection_id) SELECT id,id,now(),now(),2,'current' FROM shards WHERE task_id=$1`, fixture.identity)
	failWorkerTransferImport(t, fixture)
	families := requireWorkerTransfer(t, fixture, true, 2002)
	labels := map[string]string{"worker_id": fixture.identity}
	requireBusinessReviewGauge(t, families, "worker_transferring_shards", labels, 1001)
	last := fixture.identity + "-1001"
	fixture.exec(`UPDATE observation_live_progress SET received_at=clock_timestamp()-interval '1 minute' WHERE attempt_id=$1`, last)
	requireWorkerTransfer(t, fixture, false, 0)
	fixture.sample(last, 2)
	requireWorkerTransfer(t, fixture, true, 2002)
	fixture.exec(`UPDATE shard_attempts SET status='succeeded' WHERE worker_id=$1`, fixture.identity)
	families = requireWorkerTransfer(t, fixture, true, 0)
	requireBusinessReviewGauge(t, families, "worker_transferring_shards", labels, 0)
	if _, err := fixture.pool.Exec(context.Background(), `UPDATE shards SET status='succeeded' WHERE task_id=$1`, fixture.identity); err != nil {
		t.Fatal(err)
	}
}

func TestBusinessWorkerTransferringShardsPostgres(t *testing.T) {
	fixture := newBusinessReviewFixture(t)
	labels := map[string]string{"worker_id": fixture.identity}
	requireBusinessReviewGauge(t, fixture.collect(), "worker_transferring_shards", labels, 0)
	for _, state := range []string{"assigned", "starting", "running", "cancel_requested", "stopping", "unknown", "succeeded", "failed", "canceled"} {
		identity := fixture.shard(state, "running", true)
		fixture.exec(`UPDATE shard_attempts SET status=$2 WHERE attempt_id=$1`, identity, state)
	}
	fixture.shard("pending", "pending", false)
	insight := addWorkerTransferTask(t, fixture, "insight", model.TaskTypeInsight, 100)
	fixture.exec(`UPDATE tasks SET status='failed' WHERE id=$1`, insight)
	families := fixture.collect()
	requireBusinessReviewGauge(t, families, "worker_transferring_shards", labels, 3)
	requireBusinessReviewGauge(t, families, "worker_transfer_speed_observable", labels, 0)
	fixture.exec(`UPDATE tasks SET status='failed' WHERE id=$1`, fixture.identity)
	requireBusinessReviewGauge(t, fixture.collect(), "worker_transferring_shards", labels, 3)
	running := fixture.identity + "-running"
	duplicate := running + "-old"
	fixture.exec(`INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status) VALUES($1,$2,2,$3,2,1,'stopping')`, duplicate, running, fixture.identity)
	requireBusinessReviewGauge(t, fixture.collect(), "worker_transferring_shards", labels, 3)
	fixture.exec(`UPDATE shard_attempts SET status='succeeded' WHERE worker_id=$1 AND attempt_id<>$2`, fixture.identity, duplicate)
	requireBusinessReviewGauge(t, fixture.collect(), "worker_transferring_shards", labels, 1)
	fixture.exec(`UPDATE shard_attempts SET status='succeeded' WHERE attempt_id=$1`, duplicate)
	requireBusinessReviewGauge(t, fixture.collect(), "worker_transferring_shards", labels, 0)
}

func TestBusinessWorkerSpeedAfterExpiredStartPostgres(t *testing.T) {
	f := newBusinessReviewFixture(t)
	live := f.shard("live", "running", true)
	f.sample(live, 12)
	stale := f.shard("expired", "failed", true)
	f.exec("UPDATE shards SET assignment_version=1,scheduler_epoch=1 WHERE id=$1", stale)
	f.exec("UPDATE shard_attempts SET status='assigned' WHERE attempt_id=$1", stale)
	f.exec(`INSERT INTO agent_commands(command_id,worker_id,command_scope,resource_type,resource_id,
 attempt_id,assignment_version,scheduler_epoch,command_type,payload,payload_hash,status,expires_at)
 VALUES ($1,$2,'attempt','shard',$1,$1,1,1,'start_copy','{}','x','pending',now()-interval '1 minute')`, stale, f.identity)
	requireWorkerTransfer(t, f, false, 0)
	updates, _, err := f.pg.ExpireUnsentShardStarts(t.Context(), time.Now(), store.StartExpiryCursor{})
	if err != nil || len(updates) != 0 {
		t.Fatalf("expiry of retired shard: updates=%v err=%v", updates, err)
	}
	requireWorkerTransfer(t, f, true, 12)
}
