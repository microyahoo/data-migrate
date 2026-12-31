package scheduler

import (
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
	dbmigrations "github.com/microyahoo/dataflux/migrations"
)

func TestPostgresExpiredStartsPeriodicSettlement(t *testing.T) {
	dsn := os.Getenv("DATAFLUX_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DATAFLUX_TEST_PG_DSN is not set")
	}
	ctx := t.Context()
	require.NoError(t, dbmigrations.Up(ctx, dsn))
	conn, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	defer conn.Close(ctx)
	for _, tc := range []struct {
		name          string
		limit         int
		before, after model.TaskStatus
		shard         model.ShardStatus
	}{
		{"retry", 1, model.TaskStatusRunning, model.TaskStatusRunning, model.ShardStatusPending},
		{"exhausted", 0, model.TaskStatusRunning, model.TaskStatusFailed, model.ShardStatusFailed},
		{"cancel", 1, model.TaskStatusCanceling, model.TaskStatusCanceled, model.ShardStatusCanceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pg, err := store.NewPG(ctx, dsn, store.WithPGMaxShardRetries(tc.limit))
			require.NoError(t, err)
			defer pg.Close()
			id := "expiry-" + uuid.NewString()
			now := time.Now().UTC()
			exec := func(q string) {
				t.Helper()
				_, err := conn.Exec(ctx, q, id)
				require.NoError(t, err)
			}
			exec(`INSERT INTO workers(id,rc_addr,last_seen,connection_state,scheduling_state,health_state,active_shards)
				VALUES ($1,'',now(),'connected','enabled','healthy',1)`)
			defer exec("DELETE FROM workers WHERE id=$1")
			require.NoError(t, pg.CreateTask(&model.Task{ID: id, Name: id, SourceFS: "a:", DestinationFS: "b:", Status: tc.before, CreatedAt: now, UpdatedAt: now}))
			defer pg.DeleteTask(id)
			require.NoError(t, pg.CreateShard(&model.Shard{ID: id, TaskID: id, AttemptID: id, WorkerID: id, Status: model.ShardStatusAssigned, AssignmentVersion: 1, SchedulerEpoch: 7, CreatedAt: now, UpdatedAt: now}))
			defer pg.DeleteShardsByTask(id)
			exec(`INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status)
				VALUES ($1,$1,1,$1,1,7,'assigned')`)
			exec(`INSERT INTO agent_commands(command_id,worker_id,command_scope,resource_type,resource_id,attempt_id,
				assignment_version,scheduler_epoch,command_type,payload,payload_hash,status,expires_at)
				VALUES ($1,$1,'attempt','shard',$1,$1,1,7,'start_copy','{}','x','pending',now()-interval '1 minute')`)

			s := New(pg)
			var notified []string
			s.OnWorkerUpdate = func(worker string) { notified = append(notified, worker) }
			s.expireUnsentShardStarts(ctx, now, store.StartExpiryCursor{})
			require.Equal(t, []string{id}, notified)
			require.Len(t, s.wake, 1)
			shard, ok := pg.GetShard(id)
			require.True(t, ok)
			require.Equal(t, tc.shard, shard.Status)
			worker, ok := pg.GetWorker(id)
			require.True(t, ok)
			require.Zero(t, worker.ActiveShards)
			task, ok := pg.GetTask(id)
			require.True(t, ok)
			require.Equal(t, tc.before, task.Status)

			s.syncWorkerShardCounts()
			task, ok = pg.GetTask(id)
			require.True(t, ok)
			require.Equal(t, tc.after, task.Status)
			require.EqualValues(t, 1, task.ShardsTotal)
		})
	}
}
