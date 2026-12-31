package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

func TestPostgresDeletedWorkerReappearsOnRegistration(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	const workerID = "worker-soft-delete"
	const commandID = "command-soft-delete"

	cleanup := func() {
		_, _ = pg.pool.Exec(ctx, `DELETE FROM agent_commands WHERE command_id=$1`, commandID)
		_, _ = pg.pool.Exec(ctx, `DELETE FROM workers WHERE id=$1`, workerID)
	}
	cleanup()
	t.Cleanup(cleanup)

	if _, err := pg.pool.Exec(ctx, `INSERT INTO workers (id, rc_addr, last_seen) VALUES ($1, '', NOW())`, workerID); err != nil {
		t.Fatalf("seed Worker: %v", err)
	}
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO agent_commands (
			command_id, worker_id, command_scope, resource_type,
			scheduler_epoch, command_type, payload, payload_hash
		) VALUES ($1, $2, 'config', 'worker', 1, 'update_remote_config', '{}', decode('00', 'hex'))`,
		commandID, workerID); err != nil {
		t.Fatalf("seed Worker command history: %v", err)
	}

	if err := pg.DeleteWorker(workerID); err != nil {
		t.Fatalf("delete Worker: %v", err)
	}
	if _, ok := pg.GetWorker(workerID); ok {
		t.Fatal("deleted Worker remains visible")
	}
	var historyCount int
	if err := pg.pool.QueryRow(ctx, `SELECT COUNT(*) FROM agent_commands WHERE command_id=$1`, commandID).Scan(&historyCount); err != nil {
		t.Fatalf("count Worker history: %v", err)
	}
	if historyCount != 1 {
		t.Fatalf("Worker command history count=%d, want 1", historyCount)
	}

	if err := pg.RegisterWorker(&model.Worker{
		ID: workerID, LastSeen: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("register Worker again: %v", err)
	}
	worker, ok := pg.GetWorker(workerID)
	if !ok {
		t.Fatal("Worker did not reappear after registration")
	}
	if worker.Status != model.WorkerStatusOffline || worker.ConnectionState != "disconnected" {
		t.Fatalf("reappeared Worker must remain disconnected until its Agent reconnects: worker=%+v", worker)
	}
}

func TestPostgresRegisterWorkerDerivesStatusFromConnection(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	const workerID = "worker-derived-status"
	_, _ = pg.pool.Exec(ctx, `DELETE FROM workers WHERE id=$1`, workerID)
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(ctx, `DELETE FROM workers WHERE id=$1`, workerID)
	})

	if err := pg.RegisterWorker(&model.Worker{
		ID: workerID, LastSeen: time.Now().UTC(), ConnectionState: "connected",
		SchedulingState: "enabled", HealthState: "healthy",
	}); err != nil {
		t.Fatalf("register connected Worker: %v", err)
	}
	worker, ok := pg.GetWorker(workerID)
	if !ok {
		t.Fatal("registered Worker is missing")
	}
	if worker.Status != model.WorkerStatusOffline || worker.ConnectionState != "disconnected" {
		t.Fatalf("registration must not claim a control connection: %+v", worker)
	}
	// Match the Agent hello flow: only the connection CAS owns connection_state.
	connected, err := pg.UpdateConnectionCAS(ctx, UpdateConnectionParams{
		WorkerID: workerID, ConnectionID: "connection-derived-status", AgentEpoch: "epoch-derived-status",
		Connected: true, UpdatedAt: time.Now().UTC(),
	})
	if err != nil || !connected {
		t.Fatalf("claim Worker connection: connected=%t error=%v", connected, err)
	}
	worker, ok = pg.GetWorker(workerID)
	if !ok {
		t.Fatal("connected Worker is missing")
	}
	if worker.Status != model.WorkerStatusOnline || worker.ConnectionState != "connected" {
		t.Fatalf("worker status must be derived from connection state: %+v", worker)
	}
	disconnected, err := pg.UpdateConnectionCAS(ctx, UpdateConnectionParams{
		WorkerID: workerID, ExpectedConnectionID: "connection-derived-status", AgentEpoch: "epoch-derived-status",
		Connected: false, UpdatedAt: time.Now().UTC(),
	})
	if err != nil || !disconnected {
		t.Fatalf("release Worker connection: disconnected=%t error=%v", disconnected, err)
	}
	worker, ok = pg.GetWorker(workerID)
	if !ok || worker.Status != model.WorkerStatusOffline {
		t.Fatalf("disconnected Worker must derive offline status: %+v", worker)
	}
}

func TestPostgresWorkerRevisionAdvancesOnEveryWrite(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	const workerID = "worker-revision"
	cleanup := func() {
		_, _ = pg.pool.Exec(ctx, `DELETE FROM shard_events WHERE worker_id=$1`, workerID)
		_, _ = pg.pool.Exec(ctx, `DELETE FROM worker_event_cursors WHERE worker_id=$1`, workerID)
		_, _ = pg.pool.Exec(ctx, `DELETE FROM agent_snapshots WHERE worker_id=$1`, workerID)
		_, _ = pg.pool.Exec(ctx, `DELETE FROM workers WHERE id=$1`, workerID)
	}
	cleanup()
	t.Cleanup(cleanup)

	revision := func() int64 {
		t.Helper()
		w, ok := pg.GetWorker(workerID)
		if !ok {
			t.Fatal("worker missing")
		}
		return w.Revision
	}
	if err := pg.RegisterWorker(&model.Worker{ID: workerID, LastSeen: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	if got := revision(); got != 1 {
		t.Fatalf("revision after insert=%d, want 1", got)
	}
	last := int64(1)
	steps := []struct {
		name string
		run  func() error
	}{
		{"register upsert", func() error {
			return pg.RegisterWorker(&model.Worker{ID: workerID, LastSeen: time.Now().UTC()})
		}},
		{"update", func() error { w, _ := pg.GetWorker(workerID); return pg.UpdateWorker(w) }},
		{"adjust active shards", func() error { return pg.AdjustWorkerActiveShards(workerID, 1) }},
		{"set active shards", func() error { return pg.SetWorkerActiveShards(workerID, 0) }},
		{"connection CAS", func() error {
			_, err := pg.UpdateConnectionCAS(ctx, UpdateConnectionParams{
				WorkerID: workerID, ConnectionID: "connection-revision", AgentEpoch: "epoch-revision",
				Connected: true, UpdatedAt: time.Now().UTC(),
			})
			return err
		}},
		{"raw SQL", func() error {
			_, err := pg.pool.Exec(ctx, `UPDATE workers SET active_shards = active_shards + 1 WHERE id=$1`, workerID)
			return err
		}},
		{"mark disconnected", func() error { _, err := pg.MarkWorkerDisconnected(workerID, time.Now().UTC()); return err }},
		{"soft delete and re-register", func() error {
			if err := pg.DeleteWorker(workerID); err != nil {
				return err
			}
			return pg.RegisterWorker(&model.Worker{ID: workerID, LastSeen: time.Now().UTC()})
		}},
	}
	for _, step := range steps {
		if err := step.run(); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		if current := revision(); current <= last {
			t.Fatalf("%s: revision %d did not advance past %d", step.name, current, last)
		} else {
			last = current
		}
	}

	snapshot := func(id, effective string) bool {
		t.Helper()
		result, err := pg.AcceptSnapshot(ctx, AcceptSnapshotParams{
			SnapshotID: id, WorkerID: workerID, AgentEpoch: "epoch-revision",
			Payload: []byte(`{}`), EffectiveConfigVersion: effective, ReceivedAt: time.Now().UTC(),
		})
		if err != nil {
			t.Fatalf("snapshot %s: %v", id, err)
		}
		return result.WorkerChanged
	}
	if !snapshot("snapshot-revision-1", "v2") || revision() != last+1 {
		t.Fatalf("config-changing snapshot did not report a change or advance revision (rev=%d last=%d)", revision(), last)
	}
	last++
	if snapshot("snapshot-revision-2", "v2") || revision() != last {
		t.Fatalf("unchanged snapshot reported a change or advanced revision (rev=%d last=%d)", revision(), last)
	}

	configEvent := func(sequence uint64) bool {
		t.Helper()
		result, err := pg.AcceptDurableEvent(ctx, AcceptDurableEventParams{
			WorkerID: workerID, AgentEpoch: "epoch-revision", DurableSequence: sequence,
			EventID: fmt.Sprintf("config-revision-%d", sequence), EventType: "config_apply_result",
			Payload: []byte(`{"desired_version":"v3","applied":false}`), ReceivedAt: time.Now().UTC(),
		})
		if err != nil {
			t.Fatalf("config event %d: %v", sequence, err)
		}
		return result.WorkerChanged
	}
	if !configEvent(1) || revision() != last+1 {
		t.Fatalf("pending config event did not report a change or advance revision (rev=%d last=%d)", revision(), last)
	}
	last++
	if configEvent(2) || revision() != last {
		t.Fatalf("repeated pending config event reported a change or advanced revision (rev=%d last=%d)", revision(), last)
	}
}

func TestPostgresWorkerReleaseFollowsConnection(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	const id = "worker-release-report"
	t.Cleanup(func() { _, _ = pg.pool.Exec(context.Background(), "DELETE FROM workers WHERE id=$1", id) })
	if err := pg.RegisterWorker(&model.Worker{ID: id, LastSeen: time.Now()}); err != nil {
		t.Fatal(err)
	}
	connect := func(conn, version string) {
		t.Helper()
		ok, err := pg.UpdateConnectionCAS(ctx, UpdateConnectionParams{WorkerID: id, AgentEpoch: conn, ConnectionID: conn, Connected: true, AvailableAgentVersion: version})
		if err != nil || !ok {
			t.Fatalf("connect %s: %t %v", conn, ok, err)
		}
	}
	read := func(want string) *model.Worker {
		t.Helper()
		w, ok := pg.GetWorker(id)
		if !ok || w.AvailableAgentVersion != want {
			t.Fatalf("want release %q, got %+v", want, w)
		}
		return w
	}
	connect("current", "v1.2.3")
	old := read("v1.2.3")
	old.AvailableAgentVersion = "v2.0.0"
	if err := pg.UpdateWorkerHeartbeat(old, "current"); err != nil {
		t.Fatal(err)
	}
	read("v2.0.0")
	connect("previous-agent", "")
	if err := pg.UpdateWorkerHeartbeat(old, "current"); err != nil {
		t.Fatal(err)
	}
	read("")
}
