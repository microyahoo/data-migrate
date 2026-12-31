package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
	dbmigrations "github.com/microyahoo/dataflux/migrations"
	"github.com/stretchr/testify/require"
)

// The Store and API integration suites run in sequence against one test DB.
var resetObservationBacklogOnce sync.Once

func openIntegrationPG(t *testing.T) *store.PG {
	t.Helper()
	dsn := os.Getenv("DATAFLUX_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DATAFLUX_TEST_PG_DSN is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := dbmigrations.Up(ctx, dsn); err != nil {
		t.Fatalf("migrate test database: %v", err)
	}
	resetObservationBacklogOnce.Do(func() {
		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			t.Fatalf("connect to reset observation backlog: %v", err)
		}
		defer conn.Close(ctx)
		if _, err := conn.Exec(ctx, `
			TRUNCATE observation_events, observation_queues,
			         observation_dirty_executions, observation_live_progress,
			         observation_results, observation_executions,
			         observation_shard_counts, observation_entities,
			         observation_unit_checkpoints, observation_execution_checkpoints
			CASCADE`); err != nil {
			t.Fatalf("reset observation backlog: %v", err)
		}
	})
	pg, err := store.NewPG(ctx, dsn)
	if err != nil {
		t.Fatalf("open PostgreSQL store: %v", err)
	}
	t.Cleanup(pg.Close)
	return pg
}

func TestServerCreateTaskPersistsToPostgres(t *testing.T) {
	pg := openIntegrationPG(t)
	server := NewServer(pg, scheduler.New(pg), nil, nil, nil)

	request := httptest.NewRequest(http.MethodPost, "/api/tasks/sync", strings.NewReader(`{
		"name":"pg-api-create-task",
		"source_fs":"source:",
		"destination_fs":"destination:",
		"filter_type":"all"
	}`))
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()

	server.Routes().ServeHTTP(recorder, request)

	if recorder.Code != http.StatusCreated {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	var created model.Task
	if err := json.Unmarshal(recorder.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.ID == "" || created.Status != model.TaskStatusPending || created.Owner != "alice" {
		t.Fatalf("created task = %+v", created)
	}
	persisted, ok := pg.GetTask(created.ID)
	if !ok {
		t.Fatalf("task %s was not persisted to PostgreSQL", created.ID)
	}
	if persisted.Name != "pg-api-create-task" || persisted.Status != model.TaskStatusPending {
		t.Fatalf("persisted task = %+v", persisted)
	}
}

func TestServerWorkerSchedulingPersistsToPostgres(t *testing.T) {
	pg := openIntegrationPG(t)
	const workerID = "pg-api-worker"
	_ = pg.DeleteWorker(workerID)
	if err := pg.RegisterWorker(&model.Worker{ID: workerID, SchedulingState: "enabled", HealthState: "healthy"}); err != nil {
		t.Fatalf("register Worker: %v", err)
	}
	t.Cleanup(func() { _ = pg.DeleteWorker(workerID) })

	server := NewServer(pg, scheduler.New(pg), nil, nil, nil)
	request := httptest.NewRequest(http.MethodPost, "/api/workers/"+workerID+"/scheduling", strings.NewReader(`{"disabled":true,"max_shards":12}`))
	request.SetPathValue("id", workerID)
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	recorder := httptest.NewRecorder()

	server.handleSetWorkerScheduling(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	worker, ok := pg.GetWorker(workerID)
	if !ok {
		t.Fatal("Worker was not found after scheduling update")
	}
	if !worker.SchedulingDisabled || worker.SchedulingState != "disabled" || worker.SchedulingReason != "operator_disabled" {
		t.Fatalf("disabled scheduling not persisted: %+v", worker)
	}
	if worker.MaxShards != 12 {
		t.Fatalf("max_shards not persisted: %+v", worker)
	}
}

func TestRcloneUpgradeBlocksSchedulingUntilReceipt(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, os.Getenv("DATAFLUX_TEST_PG_DSN"))
	require.NoError(t, err)
	defer conn.Close(ctx)
	id, cmd := uuid.NewString(), uuid.NewString()
	require.NoError(t, pg.RegisterWorker(&model.Worker{ID: id, SchedulingState: "disabled", SchedulingReason: "operator_disabled"}))
	defer pg.DeleteWorker(id)
	_, err = conn.Exec(ctx, `UPDATE workers SET connection_id='first',connection_state='connected',node_uid='node',state_store_id='ledger',
		agent_capabilities='["agent_upgrade_v1","rclone_upgrade_v1"]' WHERE id=$1`, id)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, `INSERT INTO agent_commands(command_id,worker_id,command_scope,resource_type,resource_id,scheduler_epoch,
		command_type,payload,payload_hash,status,expires_at,bound_node_uid,bound_state_store_id)
		VALUES($1,$2,'worker','worker',$2,1,'upgrade_agent','{"upgrade_agent":{"include_rclone":true}}','hash','pending',now()+interval '30 minutes','node','ledger')`, cmd, id)
	require.NoError(t, err)
	defer conn.Exec(ctx, "DELETE FROM agent_commands WHERE command_id=$1", cmd)
	srv := NewServer(pg, scheduler.New(pg), nil, nil, nil)
	resume := func(want int) {
		t.Helper()
		r := postWorkerScheduling(t, srv, id, `{"disabled":false,"max_shards":42}`)
		require.Equal(t, want, r.Code, r.Body.String())
		w, ok := pg.GetWorker(id)
		require.True(t, ok)
		require.Equal(t, want == http.StatusConflict, w.SchedulingDisabled)
		if want == http.StatusConflict {
			require.Contains(t, r.Body.String(), "rclone upgrade")
			require.NotEqual(t, 42, w.MaxShards)
		}
	}
	resume(http.StatusConflict)
	// Registration and heartbeat snapshots taken before the maintenance window
	// must not clear the operator switch after the upgrade is queued.
	stale, ok := pg.GetWorker(id)
	require.True(t, ok)
	stale.SchedulingState, stale.SchedulingReason = "enabled", ""
	require.NoError(t, pg.RegisterWorker(stale))
	require.NoError(t, pg.UpdateWorkerHeartbeat(stale, stale.ConnectionID))
	resume(http.StatusConflict)
	// Claim the delivery, then lose the connection before sending it to the Agent.
	delivery := store.RecordCommandDeliveryParams{CommandID: cmd, ConnectionID: "first", NextRetryAt: time.Now()}
	claimed, err := pg.RecordCommandDelivery(ctx, delivery)
	require.NoError(t, err)
	require.True(t, claimed)
	_, err = conn.Exec(ctx, `UPDATE workers SET connection_state='disconnected' WHERE id=$1`, id)
	require.NoError(t, err)
	resume(http.StatusConflict)
	_, err = conn.Exec(ctx, `UPDATE workers SET connection_state='connected',connection_id='second' WHERE id=$1`, id)
	require.NoError(t, err)
	delivery.ConnectionID = "second"
	claimed, err = pg.RecordCommandDelivery(ctx, delivery)
	require.NoError(t, err)
	require.True(t, claimed)
	_, err = conn.Exec(ctx, `UPDATE agent_commands SET status='unknown',expires_at=now()-interval '1 minute' WHERE command_id=$1`, cmd)
	require.NoError(t, err)
	resume(http.StatusConflict)
	_, err = conn.Exec(ctx, `UPDATE agent_commands SET status='completed' WHERE command_id=$1`, cmd)
	require.NoError(t, err)
	resume(http.StatusOK)
	// A previously delivered, unexpired combined upgrade cannot be replayed
	// on an enabled Worker even if its old installation reconnects.
	_, err = conn.Exec(ctx, `UPDATE agent_commands SET status='sent',expires_at=now()+interval '1 minute' WHERE command_id=$1`, cmd)
	require.NoError(t, err)
	claimed, err = pg.RecordCommandDelivery(ctx, delivery)
	require.NoError(t, err)
	require.False(t, claimed)
	for _, update := range []string{
		`UPDATE agent_commands SET status='pending',expires_at=now()-interval '1 minute' WHERE command_id=$1`,
		`UPDATE agent_commands SET status='sent',expires_at=now()+interval '1 minute',payload='{"upgrade_agent":{}}' WHERE command_id=$1`,
	} {
		require.Equal(t, http.StatusOK, postWorkerScheduling(t, srv, id, `{"disabled":true}`).Code)
		_, err = conn.Exec(ctx, update, cmd)
		require.NoError(t, err)
		resume(http.StatusOK)
	}
}
