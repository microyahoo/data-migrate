package agent

import (
	"context"
	"database/sql"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/agentserver"
	"github.com/microyahoo/dataflux/internal/agentstate"
	"github.com/microyahoo/dataflux/internal/store"
	dbmigrations "github.com/microyahoo/dataflux/migrations"
)

// Drive a real control connection across an Agent restart. The fixture helper
// leaves a running receipt while both processes use the same SQLite ledger.
func TestPostgresWorkerUpgradeSurvivesAgentRestart(t *testing.T) {
	t.Run("single", func(t *testing.T) { workerUpgradeAcrossRestart(t, false, false) })
	t.Run("with-rclone", func(t *testing.T) { workerUpgradeAcrossRestart(t, false, true) })
	t.Run("batch", func(t *testing.T) { workerUpgradeAcrossRestart(t, true, false) })
}
func workerUpgradeAcrossRestart(t *testing.T, batch bool, includeRclone bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	pg, control, lease, address := startPostgresControl(t, ctx)
	id := lease.LeaseKey
	var err error

	dir := t.TempDir()
	helper := filepath.Join(dir, "helper")
	t.Setenv("UPGRADE_FIXTURE", dir)
	require.NoError(t, os.WriteFile(helper, []byte(`#!/bin/sh
set -eu
case "$1" in
 start) included=false; test "${4:-}" != rclone || included=true; echo "$included" > "$UPGRADE_FIXTURE/rclone"; echo "$2" >> "$UPGRADE_FIXTURE/starts"; touch "$UPGRADE_FIXTURE/$2" ;;
 status) state=running; test ! -f "$UPGRADE_FIXTURE/ready" || state=succeeded
         printf '{"request_id":"%s","target_version":"new","status":"%s","include_rclone":%s}\n' "$2" "$state" "$(cat "$UPGRADE_FIXTURE/rclone")" ;;
esac
`), 0700))
	start := func(version string) func() {
		boot, cancelBoot := context.WithCancel(ctx)
		ledger, err := agentstate.Open(filepath.Join(dir, "agent.db"))
		require.NoError(t, err)
		releases := &ReleaseMonitor{}
		releases.current.Store(&releaseObservation{"new", time.Now().Add(time.Hour)})
		epoch := uuid.NewString()
		ex, err := NewExecutor(boot, ledger, &fakeRclone{}, ExecutorConfig{
			WorkerID: id, WorkerDir: dir, AgentEpoch: epoch, NodeUID: id,
			RcloneInstanceID: "same-rcd", IndependentRCD: true,
			Upgrade: &AgentUpgrade{releases: releases, base: "https://release.test", helper: helper, results: dir},
		})
		require.NoError(t, err)
		client, err := NewClient(ClientConfig{
			WorkerID: id, NodeUID: id, Region: "test", AgentEpoch: epoch, RcloneInstanceID: "same-rcd",
			AgentVersion: version, ReleaseMonitor: releases, ServerAddress: address,
			Capabilities:   append(SupportedCapabilities(), agentcontract.IndependentRCDCapability, agentcontract.AgentUpgradeCapability, agentcontract.RcloneUpgradeCapability),
			ReplayInterval: 10 * time.Millisecond,
			DialOptions:    []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())},
		}, ledger, ex)
		require.NoError(t, err)
		done := make(chan error, 1)
		go func() { done <- client.Run(boot) }()
		return func() { cancelBoot(); <-done; require.NoError(t, ledger.Close()) }
	}
	initial := "old"
	if includeRclone {
		initial = "new"
	} // Agent already upgraded separately.
	stop := start(initial)
	defer func() {
		if stop != nil {
			stop()
		}
	}()
	require.Eventually(t, func() bool {
		w, ok := pg.GetWorker(id)
		return ok && w.AvailableAgentVersion == "new" && w.StateStoreID != ""
	}, 5*time.Second, 20*time.Millisecond)
	w, _ := pg.GetWorker(id)
	if includeRclone {
		_, err = control.QueueWorkerUpgrade(ctx, w, "new", includeRclone)
		require.ErrorIs(t, err, store.ErrUpgradeConflict)
		w.SchedulingState = "disabled"
		w.SchedulingReason = "operator_disabled"
		require.NoError(t, pg.UpdateWorker(w))
	}
	var request, batchID string
	if batch {
		batchID = uuid.NewString()
		_, err := pg.CreateWorkerUpgradeBatch(ctx, batchID, 1, []store.WorkerUpgradeTarget{{WorkerID: id, TargetVersion: "new"}})
		require.NoError(t, err)
		go control.RunUpgradeBatches(ctx)
		require.Eventually(t, func() bool {
			b, err := pg.WorkerUpgradeBatch(ctx, batchID)
			if err != nil || b == nil {
				return false
			}
			request = b.Items[0].CommandID
			return request != ""
		}, 5*time.Second, 20*time.Millisecond)
	} else {
		request, err = control.QueueWorkerUpgrade(ctx, w, "new", includeRclone)
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool { _, err := os.Stat(filepath.Join(dir, request)); return err == nil }, 5*time.Second, 20*time.Millisecond)
	stop()
	stop = nil
	stop = start("new")
	require.Eventually(t, func() bool { w, ok := pg.GetWorker(id); return ok && w.AgentVersion == "new" }, 5*time.Second, 20*time.Millisecond)
	status, err := pg.LatestWorkerUpgrade(ctx, id)
	require.NoError(t, err)
	require.Equal(t, "running", status.Status)
	require.Equal(t, includeRclone, status.IncludeRclone)
	// Advance past the delivery deadline and ordinary three-delivery budget
	// without making the test wait for production backoff intervals.
	conn, err := pgx.Connect(ctx, os.Getenv("DATAFLUX_TEST_PG_DSN"))
	require.NoError(t, err)
	defer conn.Close(context.Background())
	_, err = conn.Exec(ctx, `UPDATE agent_commands SET expires_at=now()-interval '1 minute',retry_count=6,next_retry_at=now()+interval '1 minute' WHERE command_id=$1`, request)
	require.NoError(t, err)
	status, err = pg.LatestWorkerUpgrade(ctx, id)
	require.NoError(t, err)
	require.Equal(t, "unknown", status.Status)
	w, _ = pg.GetWorker(id)
	reused, err := control.QueueWorkerUpgrade(ctx, w, "new", includeRclone)
	require.NoError(t, err)
	require.Equal(t, request, reused)
	if includeRclone {
		// Fail the SQLite write that makes a running helper observable on
		// redelivery. Restore writes without reopening the Agent's ledger.
		db, err := sql.Open("sqlite", filepath.Join(dir, "agent.db")+"?_pragma=busy_timeout(5000)")
		require.NoError(t, err)
		defer db.Close()
		// RAISE(FAIL) preserves the marker inserted by the trigger but leaves
		// the receipt executing. Subsequent writes can then succeed normally.
		_, err = db.ExecContext(ctx, `CREATE TABLE release_failures(command_id TEXT PRIMARY KEY);
			CREATE TRIGGER fail_release_once BEFORE UPDATE OF status ON command_receipts
			WHEN OLD.status='executing' AND NEW.status='received'
				AND NOT EXISTS (SELECT 1 FROM release_failures WHERE command_id=OLD.command_id)
			BEGIN
				INSERT INTO release_failures VALUES(OLD.command_id);
				SELECT RAISE(FAIL, 'injected release failure');
			END`)
		require.NoError(t, err)
		_, err = conn.Exec(ctx, `UPDATE agent_commands SET next_retry_at=now() WHERE command_id=$1`, request)
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			var failed bool
			return db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM release_failures WHERE command_id=?)", request).Scan(&failed) == nil && failed
		}, 5*time.Second, 20*time.Millisecond)
		// The retry must release the claim independently of another delivery.
		require.Eventually(t, func() bool {
			var status string
			return db.QueryRowContext(ctx, "SELECT status FROM command_receipts WHERE command_id=?", request).Scan(&status) == nil && status == "received"
		}, 4*time.Second, 20*time.Millisecond)
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, "ready"), nil, 0600))
	_, err = conn.Exec(ctx, `UPDATE agent_commands SET next_retry_at=now() WHERE command_id=$1`, request)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		r, err := pg.LatestWorkerUpgrade(ctx, id)
		return err == nil && r != nil && r.Status == "succeeded"
	}, 8*time.Second, 20*time.Millisecond)
	if batch {
		b, err := pg.WorkerUpgradeBatch(ctx, batchID)
		require.NoError(t, err)
		require.Equal(t, "succeeded", b.Items[0].Status)
	}
	starts, err := os.ReadFile(filepath.Join(dir, "starts"))
	require.NoError(t, err)
	require.Equal(t, request+"\n", string(starts))
	rclone, err := os.ReadFile(filepath.Join(dir, "rclone"))
	require.NoError(t, err)
	require.Equal(t, strconv.FormatBool(includeRclone)+"\n", string(rclone))
}

func startPostgresControl(t *testing.T, ctx context.Context) (*store.PG, *agentserver.Server, store.SchedulerLease, string) {
	t.Helper()
	dsn := os.Getenv("DATAFLUX_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DATAFLUX_TEST_PG_DSN is not set")
	}
	require.NoError(t, dbmigrations.Up(ctx, dsn))
	pg, err := store.NewPG(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(pg.Close)
	control, err := agentserver.New(pg, pg)
	require.NoError(t, err)
	id := uuid.NewString()
	lease, err := pg.AcquireOrRenewLease(ctx, store.AcquireOrRenewLeaseParams{LeaseKey: id, Owner: "upgrade-test", TTL: time.Minute})
	require.NoError(t, err)
	control.ActivateLease(lease)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	rpc := grpc.NewServer()
	agentv1.RegisterAgentControlServiceServer(rpc, control)
	go rpc.Serve(listener)
	t.Cleanup(rpc.Stop)
	deliveryCtx, stopDelivery := context.WithCancel(ctx)
	t.Cleanup(stopDelivery)
	go control.RunDelivery(deliveryCtx, 10*time.Millisecond)

	return pg, control, lease, listener.Addr().String()
}

// Use the real dispatcher, including its three-send limit, on one live stream.
// An operator disable made during backpressure must survive delivery recovery.
func TestPostgresDeferredDeliveryRecoversAfterThreeSends(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 55*time.Second)
	defer cancel()
	pg, _, lease, address := startPostgresControl(t, ctx)
	id := lease.LeaseKey
	path := filepath.Join(t.TempDir(), "agent.db")
	state, err := agentstate.Open(path)
	require.NoError(t, err)
	defer state.Close()
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(5000)")
	require.NoError(t, err)
	defer db.Close()
	_, err = db.ExecContext(ctx, `CREATE TRIGGER block_results BEFORE INSERT ON event_outbox WHEN NEW.event_type='command_result'
		BEGIN SELECT RAISE(FAIL,'injected write failure'); END`)
	require.NoError(t, err)
	ex, err := NewExecutor(ctx, state, &fakeRclone{}, ExecutorConfig{
		WorkerID: id, NodeUID: id, WorkerDir: filepath.Dir(path), AgentEpoch: "epoch", RcloneInstanceID: "rcd", IndependentRCD: true,
	})
	require.NoError(t, err)
	client, err := NewClient(ClientConfig{WorkerID: id, NodeUID: id, Region: "test", AgentEpoch: "epoch", RcloneInstanceID: "rcd",
		ServerAddress: address, Capabilities: append(SupportedCapabilities(), agentcontract.IndependentRCDCapability),
		ReplayInterval: 20 * time.Millisecond, ReconnectInitial: 10 * time.Millisecond, ReconnectMax: 20 * time.Millisecond,
		DialOptions: []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}}, state, ex)
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- client.Run(ctx) }()
	defer func() { cancel(); <-done }()
	require.Eventually(t, func() bool { w, ok := pg.GetWorker(id); return ok && w.ConnectionID != "" }, 5*time.Second, 20*time.Millisecond)
	initial, _ := pg.GetWorker(id)
	create := func() string {
		cmd := uuid.NewString()
		_, err := pg.CreateAgentCommand(ctx, store.CreateAgentCommandParams{LeaseKey: id, LeaseOwner: lease.Owner,
			SchedulerEpoch: lease.Epoch, WorkerID: id, CommandID: cmd, CommandScope: "worker", CommandType: "request_snapshot",
			Payload: []byte(`{"request_snapshot":{}}`), PayloadHash: []byte(cmd)})
		require.NoError(t, err)
		return cmd
	}
	for range resultBacklogLimit {
		create()
	}
	require.Eventually(t, func() bool {
		ex.resultMu.Lock()
		defer ex.resultMu.Unlock()
		return len(ex.pendingResults) == resultBacklogLimit
	}, 5*time.Second, 20*time.Millisecond)
	deferred := create()
	conn, err := pgx.Connect(ctx, os.Getenv("DATAFLUX_TEST_PG_DSN"))
	require.NoError(t, err)
	defer conn.Close(context.Background())
	require.Eventually(t, func() bool {
		var count int
		return conn.QueryRow(ctx, "SELECT retry_count FROM agent_commands WHERE command_id=$1", deferred).Scan(&count) == nil && count == 3
	}, 8*time.Second, 20*time.Millisecond)
	_, err = state.CommandStatus(ctx, deferred)
	require.ErrorIs(t, err, sql.ErrNoRows)
	// Wait for the negotiated 15s heartbeat to reach the scheduler's database.
	require.Eventually(t, func() bool {
		w, ok := pg.GetWorker(id)
		return ok && w.HealthState == "unhealthy" && w.SchedulingDisabled && w.SchedulingReason == "command_result_backlog"
	}, 20*time.Second, 100*time.Millisecond)
	w, _ := pg.GetWorker(id)
	disabled := true
	w.SchedulingState, w.SchedulingReason = "disabled", "operator_disabled"
	require.NoError(t, pg.UpdateWorkerScheduling(ctx, w, &disabled, ""))
	_, err = db.ExecContext(ctx, "DROP TRIGGER block_results")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		var finished bool
		return conn.QueryRow(ctx, `SELECT EXISTS (SELECT FROM shard_events WHERE command_id=$1 AND event_type='command_result')`, deferred).Scan(&finished) == nil && finished
	}, 10*time.Second, 20*time.Millisecond)
	require.Eventually(t, func() bool {
		w, ok := pg.GetWorker(id)
		return ok && w.ConnectionID != initial.ConnectionID && w.HealthState == "healthy" &&
			w.HealthReason == "Agent control stream is active" && w.SchedulingDisabled && w.SchedulingReason == "operator_disabled"
	}, 20*time.Second, 100*time.Millisecond)
	status, err := state.CommandStatus(ctx, deferred)
	require.NoError(t, err)
	require.Equal(t, "completed", status)
}
