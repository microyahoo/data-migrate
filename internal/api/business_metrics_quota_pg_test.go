package api

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/observability"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestBusinessMetricsPostgresQuotaKeepsCompleteTotals(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DATAFLUX_TEST_PG_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	identity := "quota-" + uuid.NewString()
	now := time.Now().UTC()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	if err := pg.RegisterWorker(&model.Worker{ID: identity, Region: identity, LastSeen: now, SchedulingState: "enabled", HealthState: "healthy", MaxShards: 20000}); err != nil {
		t.Fatal(err)
	}
	if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, Status: model.TaskStatusRunning, TaskType: model.TaskTypeSync, SourceFS: "source:", DestinationFS: "destination:", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = pg.DeleteTask(identity)
		_, _ = pool.Exec(ctx, `DELETE FROM shards WHERE task_id=$1`, identity)
		_, _ = pool.Exec(ctx, `DELETE FROM workers WHERE id=$1`, identity)
	})
	exec(`UPDATE workers SET connection_state='connected',connection_id='quota' WHERE id=$1`, identity)
	const shardCount = 10025
	exec(`INSERT INTO shards(id,task_id,status,created_at,updated_at) SELECT $1 || '-' || sequence::text,$1,'running',now(),now() FROM generate_series(1,$2::int) sequence`, identity, shardCount)
	exec(`INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status) SELECT id,id,1,$1,1,1,'running' FROM shards WHERE task_id=$1`, identity)
	exec(`UPDATE shards SET attempt_id=id,worker_id=$1 WHERE task_id=$1`, identity)
	exec(`INSERT INTO observation_live_progress(attempt_id,sample_id,sampled_at,received_at,speed,connection_id,bytes_done,files_done) SELECT id,id,now(),now(),2,'quota',10,1 FROM shards WHERE task_id=$1`, identity)
	lease, err := pg.AcquireOrRenewLease(ctx, store.AcquireOrRenewLeaseParams{LeaseKey: identity, Owner: identity, TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	collector := newBusinessCollector(NewServer(pg, scheduler.New(pg), nil, nil, nil), "https://dataflux.example", 30*time.Second)
	projectBusinessObservations(t, pg, lease)
	limited, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	started := time.Now()
	snapshot, err := collector.collect(limited, lease)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("collected %d shards in %s", shardCount, time.Since(started))
	families := gatherBusiness(t, collector, snapshot)
	if snapshot.Dropped == 0 {
		t.Fatal("oversized snapshot was not truncated")
	}
	var detail float64
	for _, metric := range families["dataflux_business_metrics_detail_series"].Metric {
		detail += metric.GetGauge().GetValue()
	}
	if detail > observability.BusinessDetailLimit {
		t.Fatalf("detail limit exceeded: %v", detail)
	}
	for _, expectation := range []struct {
		name   string
		labels map[string]string
		value  float64
	}{
		{"task_shards", map[string]string{"task_id": identity, "state": "running"}, shardCount},
		{"task_transfer_speed_bytes_per_second", map[string]string{"task_id": identity}, 2 * shardCount},
		{"worker_transfer_speed_bytes_per_second", map[string]string{"worker_id": identity}, 2 * shardCount},
		{"task_bytes_transferred", map[string]string{"task_id": identity}, 10 * shardCount},
	} {
		metric := findBusinessMetric(families["dataflux_"+expectation.name], expectation.labels)
		if metric == nil || metric.GetGauge().GetValue() != expectation.value {
			t.Fatalf("truncated aggregate %s: %v", expectation.name, metric)
		}
	}
}
