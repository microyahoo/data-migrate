package api

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/observability"
	"github.com/microyahoo/dataflux/internal/pgtest"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

type testBusinessSnapshot struct {
	metrics     []prometheus.Metric
	descriptors []*prometheus.Desc
}

// projectBusinessObservations drains the projection backlog before a test
// asserts on derived metrics. The retry policy is shared with the store's
// integration tests (internal/pgtest): a client-side batch timeout does not
// release the transaction-scoped advisory lock synchronously, so the next call
// can legitimately observe "observation projector is busy" and must be retried
// rather than failing the test.
func projectBusinessObservations(t *testing.T, pg *store.PG, lease store.SchedulerLease) {
	t.Helper()
	pgtest.Drain(t, func(ctx context.Context) (pgtest.Projection, error) {
		status, err := pg.ProjectObservations(ctx, lease)
		return pgtest.Projection{Pending: status.Pending, Quarantined: status.Quarantined, Processed: status.Processed}, err
	}, store.IsObservationProjectorBusy)
}

func TestBusinessMetricsPostgresProgressAndRetention(t *testing.T) {
	findMetric := findBusinessMetric
	pg := openIntegrationPG(t)
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DATAFLUX_TEST_PG_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	identity := "metrics-" + uuid.NewString()
	now := time.Now().UTC()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	lease, err := pg.AcquireOrRenewLease(ctx, store.AcquireOrRenewLeaseParams{LeaseKey: identity, Owner: identity, TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	worker := &model.Worker{ID: identity, Region: identity, LastSeen: now, SchedulingState: "enabled", HealthState: "healthy", MaxShards: 4}
	if err := pg.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE workers SET connection_state='connected',connection_id='first' WHERE id=$1`, identity)
	remote := &model.Remote{ID: identity, Name: identity, Type: "s3", Params: map[string]string{"dm_region": identity}, CreatedAt: now, UpdatedAt: now}
	if err := pg.CreateRemote(remote); err != nil {
		t.Fatal(err)
	}
	task := &model.Task{ID: identity, Name: identity, TaskType: model.TaskTypeSync, Status: model.TaskStatusRunning, SourceFS: identity + ":", DestinationFS: identity + ":", CreatedAt: now, UpdatedAt: now}
	if err := pg.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pg.DeleteTask(identity) })
	t.Cleanup(func() {
		_, _ = pool.Exec(ctx, `DELETE FROM shards WHERE task_id=$1`, identity)
		_, _ = pool.Exec(ctx, `DELETE FROM workers WHERE id=$1`, identity)
		_, _ = pool.Exec(ctx, `DELETE FROM remotes WHERE id=$1`, identity)
	})
	server := NewServer(pg, scheduler.New(pg), nil, nil, nil)
	collector := newBusinessCollector(server, "https://dataflux.example", 30*time.Second)
	collect := func() map[string]*dto.MetricFamily {
		t.Helper()
		projectBusinessObservations(t, pg, lease)
		snapshot, err := collector.collect(ctx, lease)
		if err != nil {
			t.Fatal(err)
		}
		return gatherBusiness(t, collector, snapshot)
	}
	metricValue := func(families map[string]*dto.MetricFamily, name string, labels map[string]string, want float64) {
		t.Helper()
		metric := findMetric(families["dataflux_"+name], labels)
		if metric == nil || metric.GetGauge().GetValue() != want {
			t.Fatalf("%s %v = %v; want %v", name, labels, metric, want)
		}
	}
	projectBusinessObservations(t, pg, lease)
	var execution string
	if err := pool.QueryRow(ctx, `SELECT execution_id::text FROM observation_executions WHERE task_id=$1 AND ended_at IS NULL`, identity).Scan(&execution); err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"one", "two"} {
		shardID := identity + suffix
		if err := pg.CreateShard(&model.Shard{ID: shardID, TaskID: identity, Status: model.ShardStatusPending, CreatedAt: now, UpdatedAt: now}); err != nil {
			t.Fatal(err)
		}
		exec(`INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status) VALUES($1,$1,1,$2,1,1,'running')`, shardID, identity)
		exec(`UPDATE shards SET attempt_id=$1,worker_id=$2,status='running' WHERE id=$1`, shardID, identity)
	}
	taskLabels := map[string]string{"task_id": identity}
	workerLabels := map[string]string{"worker_id": identity}
	values := collect()
	metricValue(values, "task_transfer_speed_observable", taskLabels, 0)
	if findMetric(values["dataflux_task_transfer_speed_bytes_per_second"], taskLabels) != nil {
		t.Fatal("unknown speed exported")
	}
	record := func(suffix, sample, connection string, sampled time.Time, speed *float64, checks int64) {
		t.Helper()
		if err := pg.RecordLiveProgress(ctx, identity+suffix, sample, identity, connection, "transferring", sampled, speed, checks, 100, 2); err != nil {
			t.Fatal(err)
		}
	}
	speed := 12.0
	record("one", "one", "first", now, &speed, 1)
	zero := 0.0
	record("two", "two", "first", now, &zero, 1)
	values = collect()
	metricValue(values, "task_transfer_speed_bytes_per_second", taskLabels, 12)
	metricValue(values, "worker_transfer_speed_bytes_per_second", workerLabels, 12)
	metricValue(values, "shard_transfer_speed_bytes_per_second", map[string]string{"shard_id": identity + "two"}, 0)
	exec(`UPDATE observation_live_progress SET received_at=clock_timestamp()-interval '1 minute' WHERE attempt_id=$1`, identity+"one")
	record("one", "one", "first", now, &speed, 1)
	values = collect()
	metricValue(values, "task_transfer_speed_observable", taskLabels, 0)
	metricValue(values, "worker_transfer_speed_observable", workerLabels, 0)
	record("one", "new", "first", now.Add(time.Second), nil, 2)
	values = collect()
	metricValue(values, "task_execution_observable", taskLabels, 1)
	metricValue(values, "task_transfer_speed_observable", taskLabels, 0)
	exec(`UPDATE workers SET connection_id='second' WHERE id=$1`, identity)
	record("one", "old-connection", "first", now.Add(2*time.Second), &speed, 3)
	values = collect()
	metricValue(values, "task_execution_observable", taskLabels, 0)
	record("one", "reconnect", "second", now.Add(3*time.Second), &speed, 3)
	record("two", "reconnect", "second", now.Add(3*time.Second), &zero, 3)
	metricValue(collect(), "task_transfer_speed_bytes_per_second", taskLabels, 12)
	exec(`UPDATE shards SET status='pending' WHERE task_id=$1`, identity)
	if findMetric(collect()["dataflux_task_dispatch_wait_seconds"], taskLabels) != nil {
		t.Fatal("active attempts were treated as dispatch waiting")
	}
	exec(`UPDATE shard_attempts SET status='interrupted' WHERE worker_id=$1`, identity)
	if findMetric(collect()["dataflux_task_dispatch_wait_seconds"], taskLabels) == nil {
		t.Fatal("pending task without active attempts missing wait")
	}
	exec(`UPDATE observation_executions SET observed_at=clock_timestamp()-interval '10 days',started_at=clock_timestamp()-interval '10 days' WHERE execution_id=$1`, execution)
	if _, err := pg.CleanupObservations(ctx, lease); err != nil {
		t.Fatal(err)
	}
	var checkpoints int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM observation_execution_checkpoints WHERE execution_id=$1`, execution).Scan(&checkpoints); err != nil || checkpoints != 1 {
		t.Fatalf("active checkpoint removed: %d %v", checkpoints, err)
	}
	var wait sync.WaitGroup
	rolledBack, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rolledBack.Exec(ctx, `UPDATE tasks SET status='failed' WHERE id=$1`, identity); err != nil {
		_ = rolledBack.Rollback(ctx)
		t.Fatal(err)
	}
	if err := rolledBack.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var rolledBackResults int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM observation_results WHERE kind='task' AND region=$1`, identity).Scan(&rolledBackResults); err != nil || rolledBackResults != 0 {
		t.Fatalf("rolled back result persisted: %d %v", rolledBackResults, err)
	}
	errors := make(chan error, 4)
	for index := 0; index < 4; index++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			errors <- pg.UpdateTaskStatus(identity, model.TaskStatusFailed, "failure", now)
		}()
	}
	wait.Wait()
	close(errors)
	for err := range errors {
		if err != nil {
			t.Fatal(err)
		}
	}
	checkResult := func(want int) {
		t.Helper()
		projectBusinessObservations(t, pg, lease)
		var count, durations int
		if err := pool.QueryRow(ctx, `SELECT count,duration_count FROM observation_results WHERE kind='task' AND region=$1 AND task_type='sync' AND result='failed'`, identity).Scan(&count, &durations); err != nil || count != want || durations != want {
			t.Fatalf("terminal counters: %d %d %v", count, durations, err)
		}
	}
	checkResult(1)
	exec(`UPDATE observation_executions SET ended_at=clock_timestamp()-interval '8 days' WHERE execution_id=$1`, execution)
	if _, err := pg.CleanupObservations(ctx, lease); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM observation_execution_checkpoints WHERE execution_id=$1`, execution).Scan(&checkpoints); err != nil || checkpoints != 0 {
		t.Fatalf("old checkpoint retained: %d %v", checkpoints, err)
	}
	if err := pg.UpdateTaskStatus(identity, model.TaskStatusFailed, "replay", now); err != nil {
		t.Fatal(err)
	}
	checkResult(1)
	if findMetric(collect()["dataflux_task_execution_failure_timestamp_seconds"], taskLabels) != nil {
		t.Fatal("expired failure still exported")
	}
	if err := pg.UpdateTaskStatus(identity, model.TaskStatusRunning, "retry", now); err != nil {
		t.Fatal(err)
	}
	if err := pg.UpdateTaskStatus(identity, model.TaskStatusFailed, "retry failed", now); err != nil {
		t.Fatal(err)
	}
	checkResult(2)
	exec(`UPDATE remotes SET sync=jsonb_build_object('id',$1::text,'status','running','started_at',clock_timestamp()-interval '2 minutes','deadline',clock_timestamp()-interval '1 minute') WHERE id=$1`, identity)
	remoteFamilies := collect()
	if findMetric(remoteFamilies["dataflux_remote_sync_failure_timestamp_seconds"], map[string]string{"remote_id": identity, "sync_id": identity}) == nil {
		t.Fatal("expired remote sync failure missing")
	}
	exec(`UPDATE remotes SET sync=sync || jsonb_build_object('status','succeeded','finished_at',clock_timestamp()) WHERE id=$1`, identity)
	var remoteCount int
	if err := pool.QueryRow(ctx, `SELECT count FROM observation_results WHERE kind='remote' AND region=$1 AND result='failed'`, identity).Scan(&remoteCount); err != nil || remoteCount != 1 {
		t.Fatalf("remote result replay changed: %d %v", remoteCount, err)
	}
	var remoteSuccess int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM observation_results WHERE kind='remote' AND region=$1 AND result='success'`, identity).Scan(&remoteSuccess); err != nil || remoteSuccess != 0 {
		t.Fatalf("remote success replaced timeout: %d %v", remoteSuccess, err)
	}
	if err := pg.DeleteTask(identity); err != nil {
		t.Fatal(err)
	}
	checkResult(2)
}

func (snapshot testBusinessSnapshot) Describe(output chan<- *prometheus.Desc) {
	for _, descriptor := range snapshot.descriptors {
		output <- descriptor
	}
}
func (snapshot testBusinessSnapshot) Collect(output chan<- prometheus.Metric) {
	for _, metric := range snapshot.metrics {
		output <- metric
	}
}

func gatherBusiness(t *testing.T, collector *businessCollector, snapshot observability.BusinessSnapshot) map[string]*dto.MetricFamily {
	t.Helper()
	descriptors := []*prometheus.Desc{collector.duration}
	for _, descriptor := range collector.descriptors {
		descriptors = append(descriptors, descriptor)
	}
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(testBusinessSnapshot{metrics: snapshot.Metrics, descriptors: descriptors})
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	result := map[string]*dto.MetricFamily{}
	for _, family := range families {
		result[family.GetName()] = family
	}
	return result
}

func TestBusinessMetricsPostgresLifecycle(t *testing.T) {
	findMetric := findBusinessMetric
	pg := openIntegrationPG(t)
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DATAFLUX_TEST_PG_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	identity := "observation-" + uuid.NewString()
	now := time.Now().UTC()
	lease, err := pg.AcquireOrRenewLease(ctx, store.AcquireOrRenewLeaseParams{LeaseKey: identity, Owner: identity, TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	server := NewServer(pg, scheduler.New(pg), nil, nil, nil)
	if err := server.ConfigureBusinessMetrics("https://dataflux.example/base", 30*time.Second); err != nil {
		t.Fatal(err)
	}
	collector := server.businessCollector
	task := &model.Task{ID: identity, Name: "观测任务 \"名称\" / " + identity, TaskType: model.TaskTypeSync, Status: model.TaskStatusPending, SourceFS: "source:", DestinationFS: "destination:", CreatedAt: now, UpdatedAt: now}
	if err := pg.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pg.DeleteTask(identity) })
	collect := func() map[string]*dto.MetricFamily {
		t.Helper()
		projectBusinessObservations(t, pg, lease)
		snapshot, err := collector.collect(ctx, lease)
		if err != nil {
			t.Fatal(err)
		}
		return gatherBusiness(t, collector, snapshot)
	}
	families := collect()
	found := false
	for _, metric := range families["dataflux_task_queue_wait_seconds"].GetMetric() {
		for _, label := range metric.Label {
			if label.GetName() == "task_id" && label.GetValue() == identity {
				found = true
			}
		}
	}
	if !found {
		t.Fatal("due task missing from queue")
	}
	if findMetric(families["dataflux_task_queue_wait_seconds"], map[string]string{
		"task_id": identity, "task_name": task.Name, "status": "pending",
	}) == nil {
		t.Fatal("queue task name or stored status missing")
	}
	if err := pg.UpdateTaskStatus(identity, model.TaskStatusRunning, "", now); err != nil {
		t.Fatal(err)
	}
	shard := &model.Shard{ID: identity + "-shard", TaskID: identity, Status: model.ShardStatusPending, CreatedAt: now, UpdatedAt: now}
	if err := pg.CreateShard(shard); err != nil {
		t.Fatal(err)
	}
	families = collect()
	var execution string
	if err := pool.QueryRow(ctx, `SELECT execution_id::text FROM observation_executions WHERE task_id=$1 AND ended_at IS NULL`, identity).Scan(&execution); err != nil {
		t.Fatal(err)
	}
	labels := map[string]string{"task_id": identity, "task_url": "https://dataflux.example/base/#/task/" + identity, "execution_id": execution, "region": "", "task_type": "sync", "source_region": "", "destination_region": ""}
	if findMetric(families["dataflux_task_execution_observable"], map[string]string{
		"task_id": identity, "task_name": task.Name, "status": "running",
	}) == nil {
		t.Fatal("execution task name or stored status missing")
	}
	if findMetric(families["dataflux_task_execution_elapsed_seconds"], labels) == nil {
		t.Fatal("execution elapsed missing")
	}
	waitLabels := map[string]string{}
	for key, value := range labels {
		waitLabels[key] = value
	}
	if findMetric(families["dataflux_task_dispatch_wait_seconds"], waitLabels) == nil {
		t.Fatal("dispatch wait missing")
	}
	var started time.Time
	if err := pool.QueryRow(ctx, `SELECT dispatch_wait_started_at FROM observation_executions WHERE execution_id=$1`, execution).Scan(&started); err != nil {
		t.Fatal(err)
	}
	if err := pg.UpdateTaskStatus(identity, model.TaskStatusRunning, "", now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var repeated time.Time
	if err := pool.QueryRow(ctx, `SELECT dispatch_wait_started_at FROM observation_executions WHERE execution_id=$1`, execution).Scan(&repeated); err != nil {
		t.Fatal(err)
	}
	if !started.Equal(repeated) {
		t.Fatal("ordinary update reset dispatch wait")
	}
	if err := pg.UpdateTaskStatus(identity, model.TaskStatusFailed, "failed", now); err != nil {
		t.Fatal(err)
	}
	if err := pg.UpdateTaskStatus(identity, model.TaskStatusFailed, "replayed", now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	families = collect()
	if findMetric(families["dataflux_task_execution_elapsed_seconds"], labels) != nil {
		t.Fatal("terminal execution retained active series")
	}
	failureLabels := map[string]string{}
	for key, value := range labels {
		failureLabels[key] = value
	}
	failureLabels["phase"] = "transferring"
	if findMetric(families["dataflux_task_execution_failure_timestamp_seconds"], failureLabels) == nil {
		t.Fatal("failure event missing")
	}
	var terminalCount int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM observation_executions WHERE task_id=$1 AND result='failed'`, identity).Scan(&terminalCount); err != nil {
		t.Fatal(err)
	}
	if terminalCount != 1 {
		t.Fatal("terminal replay duplicated execution")
	}
	lease.Epoch++
	if _, err := collector.collect(ctx, lease); err == nil {
		t.Fatal("stale lease was accepted")
	}
	lease.Epoch--
	if _, err := pg.CleanupObservations(ctx, lease); err != nil {
		t.Fatal(err)
	}
	server.StartMetrics(ctx, true)
	server.StartBusinessMetrics(ctx, lease)
	defer server.StopMetrics()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		families = scrapeMetrics(t, server)
		if findMetric(families["dataflux_metrics_snapshot_last_success_timestamp_seconds"], map[string]string{"collector": "business"}).GetGauge().GetValue() > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal(fmt.Sprintf("business snapshot failed: %v", families["dataflux_metrics_snapshot_errors_total"]))
}

func findBusinessMetric(family *dto.MetricFamily, labels map[string]string) *dto.Metric {
	for _, metric := range family.GetMetric() {
		actual := map[string]string{}
		for _, label := range metric.Label {
			actual[label.GetName()] = label.GetValue()
		}
		matches := true
		for name, value := range labels {
			if actual[name] != value {
				matches = false
				break
			}
		}
		if matches {
			return metric
		}
	}
	return nil
}
