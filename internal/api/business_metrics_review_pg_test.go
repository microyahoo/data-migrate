package api

import (
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
	dto "github.com/prometheus/client_model/go"
)

type businessReviewFixture struct {
	t         *testing.T
	pg        *store.PG
	pool      *pgxpool.Pool
	identity  string
	lease     store.SchedulerLease
	server    *Server
	collector *businessCollector
}

func newBusinessReviewFixture(t *testing.T) *businessReviewFixture {
	t.Helper()
	pg := openIntegrationPG(t)
	pool, err := pgxpool.New(context.Background(), os.Getenv("DATAFLUX_TEST_PG_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	identity := "review-" + uuid.NewString()
	lease, err := pg.AcquireOrRenewLease(context.Background(), store.AcquireOrRenewLeaseParams{LeaseKey: identity, Owner: identity, TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	fixture := &businessReviewFixture{t: t, pg: pg, pool: pool, identity: identity, lease: lease}
	now := time.Now().UTC()
	if err := pg.RegisterWorker(&model.Worker{ID: identity, Region: identity, LastSeen: now, SchedulingState: "enabled", HealthState: "healthy", MaxShards: 10}); err != nil {
		t.Fatal(err)
	}
	fixture.exec(`UPDATE workers SET connection_state='connected',connection_id='current' WHERE id=$1`, identity)
	if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, TaskType: model.TaskTypeSync, Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = pg.DeleteShardsByTask(identity)
		_ = pg.DeleteTask(identity)
		_, _ = pool.Exec(context.Background(), `DELETE FROM workers WHERE id=$1`, identity)
		_, _ = pool.Exec(context.Background(), `DELETE FROM scheduler_leases WHERE lease_key=$1`, identity)
	})
	fixture.server = NewServer(pg, scheduler.New(pg), nil, nil, nil)
	fixture.collector = newBusinessCollector(fixture.server, "https://dataflux.example", 30*time.Second)
	return fixture
}

func (fixture *businessReviewFixture) exec(query string, args ...any) {
	fixture.t.Helper()
	if _, err := fixture.pool.Exec(context.Background(), query, args...); err != nil {
		fixture.t.Fatal(err)
	}
	projectBusinessObservations(fixture.t, fixture.pg, fixture.lease)
}

func (fixture *businessReviewFixture) shard(suffix, state string, assigned bool) string {
	fixture.t.Helper()
	identity := fixture.identity + "-" + suffix
	now := time.Now().UTC()
	if err := fixture.pg.CreateShard(&model.Shard{ID: identity, TaskID: fixture.identity, Status: model.ShardStatus(state), CreatedAt: now, UpdatedAt: now}); err != nil {
		fixture.t.Fatal(err)
	}
	if assigned {
		fixture.exec(`INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status) VALUES($1,$1,1,$2,1,1,'running')`, identity, fixture.identity)
		fixture.exec(`UPDATE shards SET attempt_id=$1,worker_id=$2 WHERE id=$1`, identity, fixture.identity)
	}
	return identity
}

func (fixture *businessReviewFixture) sample(attempt string, speed float64) {
	fixture.t.Helper()
	if err := fixture.pg.RecordLiveProgress(context.Background(), attempt, uuid.NewString(), fixture.identity, "current", "transferring", time.Now().UTC(), &speed, 1, 100, 1); err != nil {
		fixture.t.Fatal(err)
	}
}

func (fixture *businessReviewFixture) collect() map[string]*dto.MetricFamily {
	fixture.t.Helper()
	projectBusinessObservations(fixture.t, fixture.pg, fixture.lease)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	snapshot, err := fixture.collector.collect(ctx, fixture.lease)
	if err != nil {
		fixture.t.Fatal(err)
	}
	return gatherBusiness(fixture.t, fixture.collector, snapshot)
}

func requireBusinessReviewGauge(t *testing.T, families map[string]*dto.MetricFamily, name string, labels map[string]string, want float64) {
	t.Helper()
	metric := findBusinessMetric(families["dataflux_"+name], labels)
	if metric == nil || metric.GetGauge().GetValue() != want {
		t.Fatalf("%s %v: got %v want %v", name, labels, metric, want)
	}
}

func TestBusinessReviewExecutionDoesNotMixOldShardsPostgres(t *testing.T) {
	fixture := newBusinessReviewFixture(t)
	old := fixture.shard("old-execution", "succeeded", false)
	fixture.exec(`UPDATE shards SET bytes_done=1000,files_done=10 WHERE id=$1`, old)
	fixture.exec(`UPDATE tasks SET status='failed' WHERE id=$1`, fixture.identity)
	fixture.exec(`UPDATE tasks SET status='running' WHERE id=$1`, fixture.identity)
	fixture.shard("new-execution", "pending", false)
	families := fixture.collect()
	labels := map[string]string{"task_id": fixture.identity}
	requireBusinessReviewGauge(t, families, "task_bytes_transferred", labels, 0)
	requireBusinessReviewGauge(t, families, "task_shards", map[string]string{"task_id": fixture.identity, "state": "pending"}, 1)
	requireBusinessReviewGauge(t, families, "task_shards", map[string]string{"task_id": fixture.identity, "state": "succeeded"}, 0)
	var activeCount, failedCount int
	if err := fixture.pool.QueryRow(context.Background(), `SELECT count(*) FILTER(WHERE ended_at IS NULL),count(*) FILTER(WHERE result='failed') FROM observation_executions WHERE task_id=$1`, fixture.identity).Scan(&activeCount, &failedCount); err != nil || activeCount != 1 || failedCount != 1 {
		t.Fatalf("execution identity lost: %d/%d, %v", activeCount, failedCount, err)
	}
}

func TestBusinessReviewFailurePhasePostgres(t *testing.T) {
	for _, scenario := range []struct {
		name, initial, want string
		transition          bool
	}{
		{"importing_to_running", "importing", "transferring", true},
		{"current_verifying", "verifying", "verifying", false},
		{"old_verifying", "verifying", "transferring", true},
		{"current_transferring", "transferring", "transferring", false},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			fixture := newBusinessReviewFixture(t)
			if scenario.initial == "importing" {
				fixture.exec(`UPDATE tasks SET status='importing' WHERE id=$1`, fixture.identity)
			} else {
				shard := fixture.shard("phase", "running", true)
				fixture.sample(shard, 12)
				fixture.exec(`UPDATE observation_live_progress SET phase=$2 WHERE attempt_id=$1`, shard, scenario.initial)
			}
			fixture.collect()
			if scenario.transition {
				fixture.exec(`UPDATE tasks SET status='importing' WHERE id=$1`, fixture.identity)
				fixture.exec(`UPDATE tasks SET status='running' WHERE id=$1`, fixture.identity)
			}
			fixture.exec(`UPDATE tasks SET status='failed' WHERE id=$1`, fixture.identity)
			for range 2 {
				families := fixture.collect()
				if metric := findBusinessMetric(families["dataflux_task_execution_failure_timestamp_seconds"], map[string]string{"task_id": fixture.identity, "phase": scenario.want}); metric == nil {
					t.Fatalf("missing failure phase %s", scenario.want)
				}
				fixture.exec(`UPDATE observation_pipeline SET invalidated_at=clock_timestamp() WHERE singleton`)
			}
		})
	}
}

func TestBusinessReviewProjectionGapFreezesTimersPostgres(t *testing.T) {
	fixture := newBusinessReviewFixture(t)
	shard := fixture.shard("observed", "running", true)
	fixture.sample(shard, 12)
	fixture.collect()
	fixture.exec(`UPDATE observation_execution_checkpoints SET checkpoint=checkpoint || jsonb_build_object('NoProgressSeconds',100,'LastEvaluatedAt',clock_timestamp()-interval '10 seconds') WHERE execution_id=(SELECT execution_id FROM observation_executions WHERE task_id=$1 AND ended_at IS NULL)`, fixture.identity)
	if _, err := fixture.pool.Exec(context.Background(), `UPDATE shards SET status='unknown' WHERE id=$1`, shard); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.collector.collect(context.Background(), fixture.lease); !errors.Is(err, store.ErrObservationBehind) {
		t.Fatalf("mixed lifecycle snapshot accepted: %v", err)
	}
	if _, err := fixture.pool.Exec(context.Background(), `UPDATE shards SET status='running' WHERE id=$1`, shard); err != nil {
		t.Fatal(err)
	}
	requireBusinessReviewGauge(t, fixture.collect(), "task_no_progress_observable_seconds", map[string]string{"task_id": fixture.identity}, 100)
}

func TestBusinessReviewRetryEntrypointsBindExecutionPostgres(t *testing.T) {
	for _, scenario := range []string{"manifest", "manual"} {
		t.Run(scenario, func(t *testing.T) {
			fixture := newBusinessReviewFixture(t)
			shard := fixture.shard("retry", "failed", true)
			fixture.exec(`UPDATE shard_attempts SET status='failed' WHERE attempt_id=$1`, shard)
			fixture.exec(`UPDATE tasks SET status='failed',manifest_mode=$2 WHERE id=$1`, fixture.identity, scenario == "manifest")
			var original string
			if err := fixture.pool.QueryRow(context.Background(), `SELECT observation_execution_id::text FROM tasks WHERE id=$1`, fixture.identity).Scan(&original); err != nil {
				t.Fatal(err)
			}
			if scenario == "manifest" {
				ctx := auth.WithUser(context.Background(), &auth.User{Username: "admin", IsAdmin: true})
				if _, err := fixture.server.humaScanTask(ctx, &scanTaskInput{ID: fixture.identity}); err != nil {
					t.Fatal(err)
				}
			} else {
				request := adminRetryRequest(shard)
				request.SetPathValue("id", shard)
				response := httptest.NewRecorder()
				fixture.server.handleRetryShard(response, request)
				if response.Code != 200 {
					t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
				}
			}
			var taskExecution, shardExecution, attemptExecution string
			if err := fixture.pool.QueryRow(context.Background(), `SELECT task.observation_execution_id::text,shard.observation_execution_id::text,attempt.observation_execution_id::text FROM tasks task JOIN shards shard ON shard.task_id=task.id JOIN shard_attempts attempt ON attempt.shard_id=shard.id WHERE task.id=$1`, fixture.identity).Scan(&taskExecution, &shardExecution, &attemptExecution); err != nil {
				t.Fatal(err)
			}
			if taskExecution == original || shardExecution != taskExecution || attemptExecution != original {
				t.Fatalf("incorrect retry binding: original=%s task=%s shard=%s attempt=%s", original, taskExecution, shardExecution, attemptExecution)
			}
			requireBusinessReviewGauge(t, fixture.collect(), "task_shards", map[string]string{"task_id": fixture.identity, "state": "pending"}, 1)
		})
	}
}

func TestBusinessReviewFailedCollectionFreezesTimersPostgres(t *testing.T) {
	fixture := newBusinessReviewFixture(t)
	shard := fixture.shard("observed", "running", true)
	fixture.sample(shard, 12)
	fixture.collect()
	fixture.exec(`UPDATE observation_execution_checkpoints SET checkpoint=checkpoint || jsonb_build_object('NoProgressSeconds',100,'LastEvaluatedAt',clock_timestamp()-interval '10 seconds') WHERE execution_id=(SELECT execution_id FROM observation_executions WHERE task_id=$1 AND ended_at IS NULL)`, fixture.identity)
	ctx := context.Background()
	blocker, err := fixture.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Rollback(ctx)
	if _, err := blocker.Exec(ctx, `SELECT checkpoint FROM observation_execution_checkpoints WHERE execution_id=(SELECT execution_id FROM observation_executions WHERE task_id=$1 AND ended_at IS NULL) FOR UPDATE`, fixture.identity); err != nil {
		t.Fatal(err)
	}
	limited, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	_, collectErr := fixture.collector.collect(limited, fixture.lease)
	cancel()
	if !errors.Is(collectErr, context.DeadlineExceeded) {
		t.Fatalf("expected collection timeout: %v", collectErr)
	}
	if err := blocker.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	markerBlocker, err := fixture.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer markerBlocker.Rollback(ctx)
	if _, err := markerBlocker.Exec(ctx, `SELECT singleton FROM observation_pipeline FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	limited, cancel = context.WithTimeout(ctx, 150*time.Millisecond)
	_, collectErr = fixture.collector.collect(limited, fixture.lease)
	cancel()
	if !errors.Is(collectErr, context.DeadlineExceeded) {
		t.Fatalf("expected invalidation persistence timeout: %v", collectErr)
	}
	if err := markerBlocker.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	requireBusinessReviewGauge(t, fixture.collect(), "task_no_progress_observable_seconds", map[string]string{"task_id": fixture.identity}, 100)
	fixture.exec(`UPDATE observation_execution_checkpoints SET checkpoint=checkpoint || jsonb_build_object('LastEvaluatedAt',clock_timestamp()) WHERE execution_id=(SELECT execution_id FROM observation_executions WHERE task_id=$1 AND ended_at IS NULL)`, fixture.identity)
	families := fixture.collect()
	metric := findBusinessMetric(families["dataflux_task_no_progress_observable_seconds"], map[string]string{"task_id": fixture.identity})
	if metric == nil || metric.GetGauge().GetValue() <= 100 {
		t.Fatalf("successful observations did not resume accumulation: %v", metric)
	}
}

func TestBusinessReviewShortShardProgressPostgres(t *testing.T) {
	fixture := newBusinessReviewFixture(t)
	short := fixture.shard("short", "pending", false)
	long := fixture.shard("long", "running", true)
	fixture.sample(long, 12)
	fixture.collect()
	seedWait := func() {
		fixture.exec(`UPDATE observation_execution_checkpoints SET checkpoint=checkpoint || jsonb_build_object('NoProgressSeconds',100,'LastEvaluatedAt',clock_timestamp()-interval '10 seconds') WHERE execution_id=(SELECT execution_id FROM observation_executions WHERE task_id=$1 AND ended_at IS NULL)`, fixture.identity)
	}
	seedWait()
	fixture.exec(`INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status) VALUES($1,$1,1,$2,1,1,'succeeded')`, short, fixture.identity)
	fixture.exec(`UPDATE shards SET attempt_id=$1,worker_id=$2,status='succeeded',bytes_done=100,files_done=1 WHERE id=$1`, short, fixture.identity)
	labels := map[string]string{"task_id": fixture.identity}
	requireBusinessReviewGauge(t, fixture.collect(), "task_no_progress_observable_seconds", labels, 0)
	seedWait()
	metric := findBusinessMetric(fixture.collect()["dataflux_task_no_progress_observable_seconds"], labels)
	if metric == nil || metric.GetGauge().GetValue() < 100 {
		t.Fatalf("repeated success reset checkpoint: %v", metric)
	}
	seedWait()
	fixture.exec(`UPDATE shard_attempts SET status='failed' WHERE attempt_id=$1`, long)
	fixture.exec(`INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status) VALUES($1,$2,2,$3,2,1,'running')`, long+"-retry", long, fixture.identity)
	fixture.exec(`UPDATE shards SET attempt_id=$1 WHERE id=$2`, long+"-retry", long)
	fixture.sample(long+"-retry", 12)
	metric = findBusinessMetric(fixture.collect()["dataflux_task_no_progress_observable_seconds"], labels)
	if metric == nil || metric.GetGauge().GetValue() < 100 {
		t.Fatalf("attempt replacement reset checkpoint: %v", metric)
	}
	fixture.exec(`UPDATE shard_attempts SET status='succeeded' WHERE attempt_id=$1`, long+"-retry")
	fixture.exec(`UPDATE shards SET status='succeeded',bytes_done=100,files_done=1 WHERE id=$1`, long)
	requireBusinessReviewGauge(t, fixture.collect(), "task_no_progress_observable_seconds", labels, 0)
}

func TestBusinessReviewCancelingWorkerSpeedPostgres(t *testing.T) {
	for _, state := range []model.TaskStatus{model.TaskStatusCanceling, model.TaskStatusDeleting} {
		t.Run(string(state), func(t *testing.T) {
			fixture := newBusinessReviewFixture(t)
			shard := fixture.shard("transfer", "running", true)
			fixture.sample(shard, 12)
			labels := map[string]string{"worker_id": fixture.identity}
			requireBusinessReviewGauge(t, fixture.collect(), "worker_transfer_speed_bytes_per_second", labels, 12)
			if err := fixture.pg.UpdateTaskStatus(fixture.identity, state, "", time.Now()); err != nil {
				t.Fatal(err)
			}
			for _, attemptState := range []string{"running", "cancel_requested", "stopping"} {
				fixture.exec(`UPDATE shard_attempts SET status=$2 WHERE attempt_id=$1`, shard, attemptState)
				fixture.exec(`UPDATE observation_live_progress SET received_at=clock_timestamp()-interval '1 minute' WHERE attempt_id=$1`, shard)
				families := fixture.collect()
				requireBusinessReviewGauge(t, families, "worker_transfer_speed_observable", labels, 0)
				if findBusinessMetric(families["dataflux_worker_transfer_speed_bytes_per_second"], labels) != nil {
					t.Fatal("expired cancelling transfer exported zero or subtotal")
				}
				fixture.sample(shard, 12)
				families = fixture.collect()
				requireBusinessReviewGauge(t, families, "worker_transfer_speed_bytes_per_second", labels, 12)
				requireBusinessReviewGauge(t, families, "worker_transfer_speed_observable", labels, 1)
				for name, family := range families {
					if findBusinessMetric(family, map[string]string{"task_id": fixture.identity}) != nil {
						t.Fatalf("canceling identity detail remains: %s", name)
					}
				}
			}
			fixture.exec(`UPDATE shard_attempts SET status='unknown' WHERE attempt_id=$1`, shard)
			requireBusinessReviewGauge(t, fixture.collect(), "worker_transfer_speed_observable", labels, 0)
			fixture.exec(`UPDATE shard_attempts SET status='stopping' WHERE attempt_id=$1`, shard)
			fixture.exec(`UPDATE workers SET connection_id='replacement' WHERE id=$1`, fixture.identity)
			requireBusinessReviewGauge(t, fixture.collect(), "worker_transfer_speed_observable", labels, 0)
			fixture.exec(`UPDATE workers SET connection_id='current' WHERE id=$1`, fixture.identity)
			fixture.exec(`INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status) VALUES($1,$2,2,$3,2,1,'stopping')`, shard+"-other", shard, fixture.identity)
			requireBusinessReviewGauge(t, fixture.collect(), "worker_transfer_speed_observable", labels, 0)
			fixture.exec(`UPDATE shard_attempts SET status='canceled' WHERE attempt_id=$1`, shard+"-other")
			requireBusinessReviewGauge(t, fixture.collect(), "worker_transfer_speed_bytes_per_second", labels, 12)
			otherTask := fixture.identity + "-active-task"
			now := time.Now().UTC()
			if err := fixture.pg.CreateTask(&model.Task{ID: otherTask, Name: otherTask, TaskType: model.TaskTypeSync, Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now}); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = fixture.pg.DeleteTask(otherTask) })
			otherShard := fixture.identity + "-active-transfer"
			if err := fixture.pg.CreateShard(&model.Shard{ID: otherShard, TaskID: otherTask, Status: model.ShardStatusRunning, CreatedAt: now, UpdatedAt: now}); err != nil {
				t.Fatal(err)
			}
			fixture.exec(`INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status) VALUES($1,$1,1,$2,1,1,'running')`, otherShard, fixture.identity)
			fixture.exec(`UPDATE shards SET attempt_id=$1,worker_id=$2 WHERE id=$1`, otherShard, fixture.identity)
			fixture.sample(otherShard, 5)
			requireBusinessReviewGauge(t, fixture.collect(), "worker_transfer_speed_bytes_per_second", labels, 17)
			fixture.exec(`UPDATE shard_attempts SET status='canceled' WHERE attempt_id=$1`, shard)
			fixture.exec(`UPDATE shards SET status='canceled' WHERE id=$1`, shard)
			requireBusinessReviewGauge(t, fixture.collect(), "worker_transfer_speed_bytes_per_second", labels, 5)
			fixture.exec(`UPDATE shard_attempts SET status='succeeded' WHERE attempt_id=$1`, otherShard)
			fixture.exec(`UPDATE shards SET status='succeeded' WHERE id=$1`, otherShard)
			families := fixture.collect()
			requireBusinessReviewGauge(t, families, "worker_transfer_speed_bytes_per_second", labels, 0)
			requireBusinessReviewGauge(t, families, "worker_transfer_speed_observable", labels, 1)
		})
	}
}

type conflictingBusinessStore struct {
	*store.PG
	fixture  *businessReviewFixture
	attempts int
}

// Lease renewal no longer produces 40001: the observation transaction takes
// the lease lock in a separate Read Committed transaction. Force a real
// serialization conflict instead by updating a checkpoint row concurrently,
// after the observation transaction took its snapshot but before the
// collector writes it.
func (reader *conflictingBusinessStore) ObserveBusiness(ctx context.Context, lease store.SchedulerLease, consume func(*store.BusinessObservationTx) error) error {
	return reader.PG.ObserveBusiness(ctx, lease, func(transaction *store.BusinessObservationTx) error {
		reader.attempts++
		if reader.attempts == 1 {
			if _, err := reader.fixture.pool.Exec(ctx, `UPDATE observation_execution_checkpoints
				SET checkpoint = checkpoint || jsonb_build_object('NoProgressSeconds', 777)
				WHERE execution_id = (SELECT execution_id FROM observation_executions WHERE task_id=$1 AND ended_at IS NULL)`, reader.fixture.identity); err != nil {
				return err
			}
		}
		return consume(transaction)
	})
}

func TestBusinessReviewRetryRebuildsSnapshotPostgres(t *testing.T) {
	fixture := newBusinessReviewFixture(t)
	shard := fixture.shard("transfer", "running", true)
	fixture.sample(shard, 12)
	// Prime the execution checkpoint that the concurrent update will conflict
	// with on the retried collection.
	fixture.collect()
	reader := &conflictingBusinessStore{PG: fixture.pg, fixture: fixture}
	fixture.server.Store = reader
	families := fixture.collect()
	if reader.attempts != 2 {
		t.Fatalf("expected retried transaction, got %d", reader.attempts)
	}
	requireBusinessReviewGauge(t, families, "worker_transfer_speed_bytes_per_second", map[string]string{"worker_id": fixture.identity}, 12)
	requireBusinessReviewGauge(t, families, "task_shards", map[string]string{"task_id": fixture.identity, "state": "running"}, 1)
}

func TestBusinessReviewCleanupWithoutPublishingPostgres(t *testing.T) {
	fixture := newBusinessReviewFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	oldQueue := uuid.NewString()
	recentQueue := uuid.NewString()
	fixture.exec(`INSERT INTO observation_queues(queue_id,task_id,queued_at,closed_at) VALUES($1,$3,now()-interval '10 days',now()-interval '9 days'),($2,$3,now()-interval '2 days',now()-interval '1 day')`, oldQueue, recentQueue, fixture.identity)
	fixture.exec(`INSERT INTO observation_live_progress(attempt_id,sample_id,sampled_at,received_at) VALUES($1,$1,now()-interval '9 days',now()-interval '9 days')`, fixture.identity+"-orphan")
	active := fixture.shard("active", "running", true)
	fixture.sample(active, 12)
	fixture.exec(`UPDATE observation_live_progress SET received_at=now()-interval '9 days' WHERE attempt_id=$1`, active)
	fixture.collect()
	fixture.exec(`UPDATE observation_execution_checkpoints SET evaluated_at=now()-interval '9 days' WHERE execution_id=(SELECT execution_id FROM observation_executions WHERE task_id=$1 AND ended_at IS NULL)`, fixture.identity)
	if fixture.server.businessMetrics != nil {
		t.Fatal("business publisher unexpectedly enabled")
	}
	fixture.server.StartMetrics(ctx, false)
	fixture.server.StartBusinessMetrics(ctx, fixture.lease)
	defer fixture.server.StopMetrics()
	completed := false
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		families := scrapeMetrics(t, fixture.server)
		if findMetric(families["dataflux_observation_cleanup_last_success_timestamp_seconds"], map[string]string{}).GetGauge().GetValue() > 0 {
			requireBusinessReviewGauge(t, families, "metrics_collector_enabled", map[string]string{"collector": "business"}, 0)
			requireBusinessReviewGauge(t, families, "observation_cleanup_enabled", nil, 1)
			if families["dataflux_task_executions"] != nil {
				t.Fatal("cleanup enabled business publishing")
			}
			completed = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !completed {
		t.Fatal("cleanup did not run with business publishing disabled")
	}
	for _, expectation := range []struct {
		query string
		args  []any
		want  int
	}{
		{`SELECT COUNT(*) FROM observation_queues WHERE queue_id=$1`, []any{oldQueue}, 0},
		{`SELECT COUNT(*) FROM observation_queues WHERE queue_id=$1`, []any{recentQueue}, 1},
		{`SELECT COUNT(*) FROM observation_live_progress WHERE attempt_id=$1`, []any{fixture.identity + "-orphan"}, 0},
		{`SELECT COUNT(*) FROM observation_live_progress WHERE attempt_id=$1`, []any{active}, 1},
		{`SELECT COUNT(*) FROM observation_execution_checkpoints WHERE execution_id=(SELECT execution_id FROM observation_executions WHERE task_id=$1 AND ended_at IS NULL)`, []any{fixture.identity}, 1},
	} {
		var count int
		if err := fixture.pool.QueryRow(context.Background(), expectation.query, expectation.args...).Scan(&count); err != nil || count != expectation.want {
			t.Fatalf("cleanup count=%d want=%d err=%v query=%s", count, expectation.want, err, expectation.query)
		}
	}
	cancel()
	requireBusinessReviewGauge(t, scrapeMetrics(t, fixture.server), "observation_cleanup_enabled", nil, 0)
}

func TestBusinessShardAttemptByteSamplesPostgres(t *testing.T) {
	fixture := newBusinessReviewFixture(t)
	shard := fixture.shard("bytes", "running", true)
	labels := map[string]string{"task_id": fixture.identity, "shard_id": shard, "worker_id": fixture.identity, "attempt_id": shard}
	const name = "shard_bytes_transferred"
	absent := func() {
		t.Helper()
		if m := findBusinessMetric(fixture.collect()["dataflux_"+name], labels); m != nil {
			t.Fatalf("unexpected attempt byte sample %v", m)
		}
	}
	record := func(bytes int64) {
		t.Helper()
		err := fixture.pg.RecordLiveProgress(context.Background(), labels["attempt_id"], uuid.NewString(), fixture.identity, "current", "transferring", time.Now().UTC(), nil, 0, bytes, 0)
		if err != nil {
			t.Fatal(err)
		}
	}
	absent()
	record(0)
	requireBusinessReviewGauge(t, fixture.collect(), name, labels, 0)
	record(128)
	requireBusinessReviewGauge(t, fixture.collect(), name, labels, 128)
	fixture.exec(`UPDATE observation_live_progress SET received_at=now()-interval '1 minute' WHERE attempt_id=$1`, shard)
	absent()
	fixture.exec(`UPDATE shard_attempts SET status='interrupted' WHERE attempt_id=$1`, shard)
	second := shard + "-retry"
	fixture.exec(`INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status) VALUES($1,$2,2,$3,2,1,'running')`, second, shard, fixture.identity)
	fixture.exec(`UPDATE shards SET attempt_id=$1 WHERE id=$2`, second, shard)
	labels["attempt_id"] = second
	absent()
	record(3)
	requireBusinessReviewGauge(t, fixture.collect(), name, labels, 3)
	labels["attempt_id"] = shard
	absent()
}
