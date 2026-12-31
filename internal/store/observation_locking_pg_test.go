package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/microyahoo/dataflux/internal/model"
)

func TestPostgresObservationConcurrentBusinessWrites(t *testing.T) {
	for _, scenario := range []string{"insert_terminal", "same_shard_terminal", "insert_delete", "durable_event", "insert_after_delete"} {
		t.Run(scenario, func(t *testing.T) {
			pg := openIntegrationPG(t)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			identity := "locks-" + uuid.NewString()
			now := time.Now()
			if err := pg.RegisterWorker(&model.Worker{ID: identity, LastSeen: now}); err != nil {
				t.Fatal(err)
			}
			if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now}); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				_ = pg.DeleteShardsByTask(identity)
				_ = pg.DeleteTask(identity)
				_, _ = pg.pool.Exec(context.Background(), `DELETE FROM workers WHERE id=$1`, identity)
			})
			if err := pg.CreateShard(&model.Shard{ID: identity, TaskID: identity, Status: model.ShardStatusRunning, CreatedAt: now, UpdatedAt: now}); err != nil {
				t.Fatal(err)
			}
			if _, err := pg.pool.Exec(ctx, `INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status) VALUES($1,$1,1,$1,1,1,'running')`, identity); err != nil {
				t.Fatal(err)
			}
			if _, err := pg.pool.Exec(ctx, `UPDATE shards SET attempt_id=$1,assignment_version=1,scheduler_epoch=1 WHERE id=$1`, identity); err != nil {
				t.Fatal(err)
			}
			lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{LeaseKey: identity, Owner: identity, TTL: time.Minute})
			if err != nil {
				t.Fatal(err)
			}
			drainObservations(t, pg, lease)
			begin := func() pgx.Tx {
				t.Helper()
				transaction, err := pg.pool.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = transaction.Rollback(context.Background()) })
				return transaction
			}
			inserting, terminal := begin(), begin()
			if scenario == "insert_after_delete" {
				if _, err := inserting.Exec(ctx, `INSERT INTO shards(id,task_id,status,created_at,updated_at) VALUES($1 || '-new',$1,'pending',now(),now())`, identity); err != nil {
					t.Fatal(err)
				}
				committed := make(chan error, 1)
				go func() { committed <- inserting.Commit(ctx) }()
				if _, err := terminal.Exec(ctx, `DELETE FROM tasks WHERE id=$1`, identity); err != nil {
					t.Fatal(err)
				}
				if err := terminal.Commit(ctx); err != nil {
					t.Fatal(err)
				}
				if err := <-committed; err != nil {
					t.Fatal(err)
				}
				drainObservations(t, pg, lease)
				var remaining int
				if err := pg.pool.QueryRow(ctx, `SELECT COUNT(*) FROM observation_shard_counts WHERE task_id=$1`, identity).Scan(&remaining); err != nil || remaining != 0 {
					t.Fatalf("concurrent insert recreated deleted observation: %d, %v", remaining, err)
				}
				return
			}
			blocker := begin()
			if _, err := blocker.Exec(ctx, `SELECT task_id FROM observation_shard_counts WHERE task_id=$1 FOR UPDATE`, identity); err != nil {
				t.Fatal(err)
			}
			if scenario == "same_shard_terminal" {
				if _, err := inserting.Exec(ctx, `SELECT id FROM shards WHERE id=$1 FOR UPDATE`, identity); err != nil {
					t.Fatal(err)
				}
			}
			advance := `UPDATE shard_attempts SET status='succeeded' WHERE attempt_id=$1`
			if scenario == "insert_delete" {
				advance = `UPDATE tasks SET status='canceling' WHERE id=$1`
			}
			if scenario != "durable_event" {
				if _, err := terminal.Exec(ctx, advance, identity); err != nil {
					t.Fatal(err)
				}
			}
			results := make(chan error, 2)
			run := func(transaction pgx.Tx, query string) {
				if _, err := transaction.Exec(ctx, query, identity); err != nil {
					_ = transaction.Rollback(ctx)
					results <- fmt.Errorf("business write: %w", err)
					return
				}
				results <- transaction.Commit(ctx)
			}
			insert := `INSERT INTO shards(id,task_id,status,created_at,updated_at) VALUES($1 || '-new',$1,'pending',now(),now())`
			finish := `UPDATE shards SET status='succeeded' WHERE id=$1`
			if scenario == "same_shard_terminal" {
				insert = `UPDATE shards SET status='pending' WHERE id=$1`
			}
			if scenario == "insert_delete" {
				finish = `DELETE FROM tasks WHERE id=$1`
			}
			if scenario == "durable_event" {
				go func() {
					var writes workerWrites
					_, err := applyDurableEvent(ctx, terminal, identity, "agent", durableEventRow{eventType: "job_succeeded", attemptID: identity, assignmentVersion: 1, schedulerEpoch: 1, payload: []byte(`{"progress":{"completed_bytes":100,"completed_files":1}}`)}, &writes)
					if err == nil {
						_, err = writes.apply(ctx, terminal, identity)
					}
					if err == nil {
						err = terminal.Commit(ctx)
					} else {
						_ = terminal.Rollback(ctx)
					}
					results <- err
				}()
			} else {
				go run(terminal, finish)
			}
			go run(inserting, insert)
			for range 2 {
				if err := <-results; err != nil {
					t.Error(err)
				}
			}
			if t.Failed() {
				return
			}
			if err := blocker.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
			drainObservations(t, pg, lease)
			if scenario == "insert_delete" {
				var remaining int
				if err := pg.pool.QueryRow(ctx, `SELECT COUNT(*) FROM observation_shard_counts WHERE task_id=$1`, identity).Scan(&remaining); err != nil || remaining != 0 {
					t.Fatalf("deleted task counts remain: %d, %v", remaining, err)
				}
				return
			}
			var pending, active, actualPending, actualActive int64
			if err := pg.pool.QueryRow(ctx, `SELECT pending,active,(SELECT count(*) FROM shards WHERE task_id=$1 AND status='pending'),(SELECT count(*) FROM shards WHERE task_id=$1 AND status IN ('assigned','dispatched','running','unknown')) FROM observation_shard_counts WHERE task_id=$1`, identity).Scan(&pending, &active, &actualPending, &actualActive); err != nil {
				t.Fatal(err)
			}
			if pending != actualPending || active != actualActive || (scenario == "insert_terminal" && pending != 1) {
				t.Fatalf("counts %d/%d differ from shards %d/%d", pending, active, actualPending, actualActive)
			}
			var waiting bool
			if err := pg.pool.QueryRow(ctx, `SELECT dispatch_wait_started_at IS NOT NULL FROM observation_executions WHERE task_id=$1 AND ended_at IS NULL`, identity).Scan(&waiting); err != nil {
				t.Fatal(err)
			}
			if waiting != (pending > 0 && active == 0) {
				t.Fatalf("incorrect dispatch waiting: %v", waiting)
			}
		})
	}
}

func TestPostgresObservationDeferredLifecycle(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	owner := "lifecycle-" + uuid.NewString()
	lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{LeaseKey: owner, Owner: owner, TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	for _, commit := range []bool{false, true} {
		t.Run(fmt.Sprintf("commit_%v", commit), func(t *testing.T) {
			identity := "lifecycle-" + uuid.NewString()
			transaction, err := pg.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer transaction.Rollback(context.Background())
			for _, query := range []string{
				`INSERT INTO tasks(id,name,source_fs,destination_fs,status,created_at,updated_at) VALUES($1,$1,'','','pending',now(),now())`,
				`UPDATE tasks SET status='running' WHERE id=$1`,
				`INSERT INTO shards(id,task_id,status,created_at,updated_at) VALUES($1,$1,'pending',now(),now())`,
				`UPDATE shards SET status='running' WHERE id=$1`,
				`UPDATE shards SET status='succeeded' WHERE id=$1`,
				`UPDATE tasks SET status='completed' WHERE id=$1`,
				`DELETE FROM shards WHERE task_id=$1`,
				`DELETE FROM tasks WHERE id=$1`,
			} {
				if _, err := transaction.Exec(ctx, query, identity); err != nil {
					t.Fatal(err)
				}
			}
			var before int
			if err := transaction.QueryRow(ctx, `SELECT count(*) FROM observation_executions WHERE task_id=$1`, identity).Scan(&before); err != nil || before != 0 {
				t.Fatalf("observation writes happened before commit: %d, %v", before, err)
			}
			if commit {
				err = transaction.Commit(ctx)
			} else {
				err = transaction.Rollback(ctx)
			}
			if err != nil {
				t.Fatal(err)
			}
			drainObservations(t, pg, lease)
			var executions, queues, counts int
			if err := pg.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM observation_executions WHERE task_id=$1 AND result='success'),(SELECT count(*) FROM observation_queues WHERE task_id=$1 AND closed_at IS NOT NULL),(SELECT count(*) FROM observation_shard_counts WHERE task_id=$1)`, identity).Scan(&executions, &queues, &counts); err != nil {
				t.Fatal(err)
			}
			want := 0
			if commit {
				want = 1
			}
			if executions != want || queues != want || counts != 0 {
				t.Fatalf("lifecycle observations = %d/%d/%d, want %d/%d/0", executions, queues, counts, want, want)
			}
		})
	}
}
