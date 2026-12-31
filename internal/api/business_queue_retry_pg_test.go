package api

import (
	"context"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

func TestBusinessReviewCronQueuePostgres(t *testing.T) {
	fixture := newBusinessReviewFixture(t)
	now := time.Now().UTC()
	if err := fixture.pg.CreateRemote(&model.Remote{ID: fixture.identity, Name: fixture.identity, Type: "s3", Params: map[string]string{"dm_region": fixture.identity}, CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { fixture.exec(`DELETE FROM remotes WHERE id=$1`, fixture.identity) })
	fixture.exec(`UPDATE tasks SET status='succeeded',schedule='* * * * *',source_fs=$2,destination_fs=$2 WHERE id=$1`, fixture.identity, fixture.identity+":")
	fixture.server.triggerScheduledTasks(context.Background(), now)
	labels := map[string]string{"task_id": fixture.identity}
	metric := findBusinessMetric(fixture.collect()["dataflux_task_queue_wait_seconds"], labels)
	if metric == nil {
		t.Fatal("triggered cron task is missing from queue metrics")
	}
	var queueID string
	var queuedAt time.Time
	if err := fixture.pool.QueryRow(context.Background(), `SELECT queue_id::text,queued_at FROM observation_queues WHERE task_id=$1 AND closed_at IS NULL`, fixture.identity).Scan(&queueID, &queuedAt); err != nil {
		t.Fatal(err)
	}
	if queuedAt.Before(now) || queuedAt.After(time.Now()) {
		t.Fatalf("queue start is not the current enqueue time: %s", queuedAt)
	}
	fixture.exec(`UPDATE observation_queues SET queued_at=queued_at-interval '2 hours' WHERE queue_id=$1`, queueID)
	fixture.server.triggerScheduledTasks(context.Background(), now.Add(time.Minute))
	families := fixture.collect()
	metric = findBusinessMetric(families["dataflux_task_queue_wait_seconds"], labels)
	if metric == nil || metric.GetGauge().GetValue() < 7200 {
		t.Fatalf("next cron tick reset the waiting queue: %v", metric)
	}
	var nextQueueID string
	var nextQueuedAt time.Time
	if err := fixture.pool.QueryRow(context.Background(), `SELECT queue_id::text,queued_at FROM observation_queues WHERE task_id=$1 AND closed_at IS NULL`, fixture.identity).Scan(&nextQueueID, &nextQueuedAt); err != nil {
		t.Fatal(err)
	}
	if nextQueueID != queueID || !nextQueuedAt.Equal(queuedAt.Add(-2*time.Hour)) {
		t.Fatalf("queue changed on repeated trigger: %s %s", nextQueueID, nextQueuedAt)
	}
	requireBusinessReviewGauge(t, families, "region_due_tasks", map[string]string{"region": fixture.identity, "task_type": "sync"}, 1)
	fixture.exec(`UPDATE tasks SET status='running' WHERE id=$1`, fixture.identity)
	if metric := findBusinessMetric(fixture.collect()["dataflux_task_queue_wait_seconds"], labels); metric != nil {
		t.Fatalf("started task retained queue detail: %v", metric)
	}
	fixture.exec(`UPDATE tasks SET status='succeeded' WHERE id=$1`, fixture.identity)
	fixture.server.triggerScheduledTasks(context.Background(), now.Add(2*time.Minute))
	projectBusinessObservations(t, fixture.pg, fixture.lease)
	if err := fixture.pool.QueryRow(context.Background(), `SELECT queue_id::text,queued_at FROM observation_queues WHERE task_id=$1 AND closed_at IS NULL`, fixture.identity).Scan(&nextQueueID, &nextQueuedAt); err != nil {
		t.Fatal(err)
	}
	if nextQueueID == queueID || !nextQueuedAt.After(queuedAt) {
		t.Fatalf("new execution did not start a new queue: %s %s", nextQueueID, nextQueuedAt)
	}
}

func TestBusinessReviewScheduledQueuePostgres(t *testing.T) {
	fixture := newBusinessReviewFixture(t)
	future := time.Now().UTC().Add(24 * time.Hour).Truncate(time.Microsecond)
	fixture.exec(`UPDATE tasks SET status='pending',scheduled_start_at=$2,next_run_at=$3 WHERE id=$1`, fixture.identity, future, future.Add(time.Hour))
	labels := map[string]string{"task_id": fixture.identity}
	if metric := findBusinessMetric(fixture.collect()["dataflux_task_queue_wait_seconds"], labels); metric != nil {
		t.Fatalf("future reservation exported as due: %v", metric)
	}
	var queuedAt time.Time
	if err := fixture.pool.QueryRow(context.Background(), `SELECT queued_at FROM observation_queues WHERE task_id=$1 AND closed_at IS NULL`, fixture.identity).Scan(&queuedAt); err != nil {
		t.Fatal(err)
	}
	if !queuedAt.Equal(future) {
		t.Fatalf("queue start = %s, want scheduled start %s", queuedAt, future)
	}
	fixture.exec(`UPDATE tasks SET next_run_at=$2,status=status,scheduled_start_at=scheduled_start_at WHERE id=$1`, fixture.identity, future.Add(48*time.Hour))
	if err := fixture.pool.QueryRow(context.Background(), `SELECT queued_at FROM observation_queues WHERE task_id=$1 AND closed_at IS NULL`, fixture.identity).Scan(&queuedAt); err != nil {
		t.Fatal(err)
	}
	if !queuedAt.Equal(future) {
		t.Fatalf("cron cursor changed future reservation: %s", queuedAt)
	}
	fixture.exec(`UPDATE tasks SET scheduled_start_at=NULL WHERE id=$1`, fixture.identity)
	if metric := findBusinessMetric(fixture.collect()["dataflux_task_queue_wait_seconds"], labels); metric == nil {
		t.Fatal("removing reservation did not make task due")
	}
}

func TestBusinessReviewPendingRetryProgressPostgres(t *testing.T) {
	fixture := newBusinessReviewFixture(t)
	shardID := fixture.shard("retry", "running", true)
	fixture.sample(shardID, 12)
	labels := map[string]string{"task_id": fixture.identity}
	requireBusinessReviewGauge(t, fixture.collect(), "task_bytes_transferred", labels, 100)
	fixture.exec(`UPDATE shard_attempts SET status='failed' WHERE attempt_id=$1`, shardID)
	shard, ok := fixture.pg.GetShard(shardID)
	if !ok {
		t.Fatal("shard missing")
	}
	shard.Status = model.ShardStatusPending
	shard.Retries++
	shard.BytesDone, shard.FilesDone, shard.BytesDonePrev, shard.FilesDonePrev = 0, 0, 0, 0
	shard.AvgSpeed = 0
	shard.FinishedAt = nil
	shard.UpdatedAt = time.Now()
	if err := fixture.pg.UpdateShard(shard); err != nil {
		t.Fatal(err)
	}
	for _, oldBytes := range []int64{100, 200} {
		fixture.exec(`UPDATE observation_live_progress SET bytes_done=$2,checks_done=$2 WHERE attempt_id=$1`, shardID, oldBytes)
		families := fixture.collect()
		requireBusinessReviewGauge(t, families, "task_bytes_transferred", labels, 0)
		requireBusinessReviewGauge(t, families, "task_files_transferred", labels, 0)
		var bytes, files, checks int64
		if err := fixture.pool.QueryRow(context.Background(), `SELECT bytes_done,files_done,checks_done FROM observation_unit_checkpoints WHERE unit_id=$1`, shardID).Scan(&bytes, &files, &checks); err != nil {
			t.Fatal(err)
		}
		if bytes != 0 || files != 0 || checks != 0 {
			t.Fatalf("pending checkpoint retained old progress: %d/%d/%d", bytes, files, checks)
		}
	}
	retry := shardID + "-second"
	fixture.exec(`INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status) VALUES($1,$2,2,$3,2,1,'running')`, retry, shardID, fixture.identity)
	fixture.exec(`UPDATE shards SET status='running',attempt_id=$2 WHERE id=$1`, shardID, retry)
	if metric := findBusinessMetric(fixture.collect()["dataflux_task_bytes_transferred"], labels); metric != nil {
		t.Fatalf("unsampled retry exported known progress: %v", metric)
	}
	fixture.sample(retry, 6)
	fixture.exec(`UPDATE observation_live_progress SET bytes_done=25,files_done=2 WHERE attempt_id=$1`, retry)
	families := fixture.collect()
	requireBusinessReviewGauge(t, families, "task_bytes_transferred", labels, 25)
	requireBusinessReviewGauge(t, families, "task_files_transferred", labels, 2)
	fixture.exec(`UPDATE shards SET status='succeeded',bytes_done=30,files_done=3 WHERE id=$1`, shardID)
	families = fixture.collect()
	requireBusinessReviewGauge(t, families, "task_bytes_transferred", labels, 30)
	requireBusinessReviewGauge(t, families, "task_files_transferred", labels, 3)
}
