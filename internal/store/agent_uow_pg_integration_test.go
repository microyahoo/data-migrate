package store

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/faultinject"
	dbmigrations "github.com/microyahoo/dataflux/migrations"
)

// resetObservationBacklogOnce removes observation state left by a previous
// suite. The e2e suite shares DATAFLUX_TEST_PG_DSN and can leave tens of
// thousands of pending events; the observation fixtures drain everything
// within 45s, so their first run after e2e times out ("reconcile observation
// projection: context deadline exceeded"). The integration tests create the
// observation state they assert on, so clearing once per test process is safe.
var resetObservationBacklogOnce sync.Once

func openIntegrationPG(t *testing.T) *PG {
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
	pg, err := NewPG(ctx, dsn)
	if err != nil {
		t.Fatalf("open PostgreSQL store: %v", err)
	}
	resetObservationBacklogOnce.Do(func() {
		if _, err := pg.pool.Exec(ctx, `
			TRUNCATE observation_events, observation_queues,
			         observation_dirty_executions, observation_live_progress,
			         observation_results, observation_executions,
			         observation_shard_counts, observation_entities,
			         observation_unit_checkpoints, observation_execution_checkpoints
			CASCADE`); err != nil {
			t.Fatalf("reset observation backlog: %v", err)
		}
	})
	t.Cleanup(pg.Close)
	return pg
}

func TestPostgresMigrationGateAndAgentUnitOfWork(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if err := dbmigrations.Check(ctx, pg.pool); err != nil {
		t.Fatalf("schema gate: %v", err)
	}
	if err := dbmigrations.Up(ctx, os.Getenv("DATAFLUX_TEST_PG_DSN")); err != nil {
		t.Fatalf("idempotent migration: %v", err)
	}
	if _, err := pg.pool.Exec(ctx, "UPDATE schema_migrations SET version = 1"); err != nil {
		t.Fatalf("set old schema version: %v", err)
	}
	if err := dbmigrations.Check(ctx, pg.pool); err == nil {
		t.Fatal("schema gate accepted an old database version")
	}
	if _, err := pg.pool.Exec(ctx, "UPDATE schema_migrations SET version = $1", dbmigrations.LatestVersion+1); err != nil {
		t.Fatalf("set forward-compatible schema version: %v", err)
	}
	if err := dbmigrations.Check(ctx, pg.pool); err != nil {
		t.Fatalf("schema gate rejected a newer expand-compatible version: %v", err)
	}
	if _, err := pg.pool.Exec(ctx, "UPDATE schema_migrations SET version = $1", dbmigrations.LatestVersion); err != nil {
		t.Fatalf("restore schema version: %v", err)
	}

	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE agent_snapshots, result_sessions, worker_event_cursors, shard_events,
		         agent_commands, shard_attempts, scheduler_leases,
		         shards, workers, tasks CASCADE`); err != nil {
		t.Fatalf("clean test tables: %v", err)
	}
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO workers (id, rc_addr, last_seen, connection_state, scheduling_state, health_state)
		VALUES ('worker-1', 'http://worker-1', NOW(), 'connected', 'enabled', 'healthy');
		INSERT INTO tasks (id, name, source_fs, destination_fs, status, created_at, updated_at)
		VALUES ('task-1', 'task-1', 'a:', 'b:', 'running', NOW(), NOW());
		INSERT INTO shards (id, task_id, status, updated_at)
		VALUES ('shard-1', 'task-1', 'pending', NOW())`); err != nil {
		t.Fatalf("seed test rows: %v", err)
	}

	lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: "scheduler", Owner: "server-a", TTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("acquire lease: %v", err)
	}
	renewed, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: "scheduler", Owner: "server-a", ExpectedEpoch: lease.Epoch, TTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("renew lease: %v", err)
	}
	if renewed.Epoch != lease.Epoch {
		t.Fatalf("renewal epoch = %d, want %d", renewed.Epoch, lease.Epoch)
	}
	if _, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: "scheduler", Owner: "server-b", TTL: time.Minute,
	}); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("competing acquire error = %v, want ErrLeaseLost", err)
	}

	createdAt := time.Now().UTC()
	assignment := CreateAssignmentAndCommandParams{
		LeaseKey:          "scheduler",
		LeaseOwner:        "server-a",
		SchedulerEpoch:    lease.Epoch,
		ShardID:           "shard-1",
		AttemptID:         "attempt-1",
		AttemptNumber:     1,
		WorkerID:          "worker-1",
		AssignmentVersion: 1,
		CommandID:         "command-1",
		CommandType:       "start_copy",
		Payload:           json.RawMessage(`{"source":"a:","destination":"b:"}`),
		PayloadHash:       []byte("hash-1"),
		CreatedAt:         createdAt,
	}
	if err := pg.CreateAssignmentAndCommand(ctx, assignment); err != nil {
		t.Fatalf("create assignment and command: %v", err)
	}
	if err := pg.CreateAssignmentAndCommand(ctx, assignment); err != nil {
		t.Fatalf("idempotent create assignment and command: %v", err)
	}
	conflicting := assignment
	conflicting.PayloadHash = []byte("different")
	if err := pg.CreateAssignmentAndCommand(ctx, conflicting); !errors.Is(err, ErrCommandConflict) {
		t.Fatalf("conflicting command error = %v, want ErrCommandConflict", err)
	}

	event := func(sequence uint64, id, eventType, commandID string, payload string) AcceptDurableEventParams {
		return AcceptDurableEventParams{
			WorkerID:          "worker-1",
			AgentEpoch:        "agent-epoch-1",
			DurableSequence:   sequence,
			EventID:           id,
			EventType:         eventType,
			AttemptID:         "attempt-1",
			AssignmentVersion: 1,
			SchedulerEpoch:    lease.Epoch,
			CommandID:         commandID,
			Payload:           json.RawMessage(payload),
			ReceivedAt:        time.Now().UTC(),
		}
	}

	result, err := pg.AcceptDurableEvent(ctx, event(2, "event-2", "job_running", "", `{"stage":"copying"}`))
	if err != nil {
		t.Fatalf("buffer out-of-order event: %v", err)
	}
	if result.LastContiguousSequence != 0 || result.AttemptState != "assigned" {
		t.Fatalf("out-of-order result = %#v, want cursor 0 and assigned", result)
	}
	result, err = pg.AcceptDurableEvent(ctx, event(1, "event-1", "job_starting", "", `{"stage":"starting"}`))
	if err != nil {
		t.Fatalf("fill event gap: %v", err)
	}
	// The returned state includes every event made contiguous by event-1,
	// including the previously buffered event-2.
	if result.LastContiguousSequence != 2 || result.AttemptState != "running" {
		t.Fatalf("gap result = %#v, want cursor 2 and running", result)
	}
	result, err = pg.AcceptDurableEvent(ctx, event(1, "event-1", "job_starting", "", `{"stage":"starting"}`))
	if err != nil || !result.Duplicate || result.LastContiguousSequence != 2 {
		t.Fatalf("duplicate event result = %#v, err = %v", result, err)
	}
	if _, err := pg.AcceptDurableEvent(ctx, event(2, "different-event", "job_running", "", `{}`)); !errors.Is(err, ErrEventConflict) {
		t.Fatalf("sequence conflict error = %v, want ErrEventConflict", err)
	}

	deliverable, err := pg.ListCommandsForDelivery(ctx, ListCommandsForDeliveryParams{
		WorkerID: "worker-1", Now: time.Now().UTC(), Limit: 10,
	})
	if err != nil || len(deliverable) != 1 || deliverable[0].CommandID != "command-1" {
		t.Fatalf("deliverable commands = %+v, err = %v", deliverable, err)
	}
	delivered, err := pg.RecordCommandDelivery(ctx, RecordCommandDeliveryParams{
		CommandID: "command-1", NextRetryAt: time.Now().Add(time.Minute), UpdatedAt: time.Now().UTC(),
	})
	if err != nil || !delivered {
		t.Fatalf("record command delivery = %t, err = %v", delivered, err)
	}
	result, err = pg.AcceptDurableEvent(ctx, event(3, "event-3", "command_acked", "command-1", `{}`))
	if err != nil || result.CommandState != "acked" {
		t.Fatalf("command ack result = %#v, err = %v", result, err)
	}
	result, err = pg.AcceptDurableEvent(ctx, event(4, "event-4", "command_result", "command-1", `{"success":true}`))
	if err != nil || result.CommandState != "completed" {
		t.Fatalf("command result = %#v, err = %v", result, err)
	}
	chunk0, chunk1 := []byte("abc"), []byte("def")
	hash0, hash1 := sha256.Sum256(chunk0), sha256.Sum256(chunk1)
	chunkResult, err := pg.AcceptResultChunk(ctx, AcceptResultChunkParams{
		ResultID: "result-1", WorkerID: "worker-1", CommandID: "command-1",
		ResultType: "list", ContentType: "application/json", ChunkIndex: 1,
		Data: chunk1, Checksum: hash1[:], EndOfFile: true, TotalChunks: 2, TotalBytes: 6,
	})
	if err != nil || chunkResult.HasContiguousChunk {
		t.Fatalf("out-of-order result chunk=%+v err=%v", chunkResult, err)
	}
	chunkResult, err = pg.AcceptResultChunk(ctx, AcceptResultChunkParams{
		ResultID: "result-1", WorkerID: "worker-1", CommandID: "command-1",
		ResultType: "list", ContentType: "application/json", ChunkIndex: 0,
		Data: chunk0, Checksum: hash0[:], TotalChunks: 2, TotalBytes: 6,
	})
	if err != nil || !chunkResult.Complete || !chunkResult.HasContiguousChunk || chunkResult.LastContiguousChunk != 1 {
		t.Fatalf("contiguous result chunk=%+v err=%v", chunkResult, err)
	}
	var resultStatus string
	var resultBytes int
	if err := pg.pool.QueryRow(ctx, `
		SELECT s.status, SUM(COALESCE(c.chunk_bytes, octet_length(c.data)))
		FROM result_sessions s JOIN result_chunks c ON c.result_id = s.result_id
		WHERE s.result_id = 'result-1' GROUP BY s.status`).Scan(&resultStatus, &resultBytes); err != nil || resultStatus != "complete" || resultBytes != 6 {
		t.Fatalf("persisted result status=%q bytes=%d err=%v", resultStatus, resultBytes, err)
	}
	// A completed result is idempotent for the same chunk, but must not be
	// resurrected by a new chunk after the terminal state was committed.
	retry, err := pg.AcceptResultChunk(ctx, AcceptResultChunkParams{
		ResultID: "result-1", WorkerID: "worker-1", CommandID: "command-1",
		ResultType: "list", ContentType: "application/json", ChunkIndex: 0,
		Data: chunk0, Checksum: hash0[:], TotalChunks: 2, TotalBytes: 6,
	})
	if err != nil || !retry.Duplicate || !retry.Complete {
		t.Fatalf("completed result retry=%+v err=%v", retry, err)
	}
	extra := []byte("extra")
	extraHash := sha256.Sum256(extra)
	_, err = pg.AcceptResultChunk(ctx, AcceptResultChunkParams{
		ResultID: "result-1", WorkerID: "worker-1", CommandID: "command-1",
		ResultType: "list", ContentType: "application/json", ChunkIndex: 2,
		Data: extra, Checksum: extraHash[:], TotalChunks: 3, TotalBytes: 11,
	})
	if err == nil {
		t.Fatal("new chunk resurrected completed result")
	}
	result, err = pg.AcceptDurableEvent(ctx, event(5, "event-5", "job_succeeded", "", `{"progress":{"completed_bytes":10}}`))
	if err != nil || result.AttemptState != "succeeded" || result.LastContiguousSequence != 5 {
		t.Fatalf("terminal event result = %#v, err = %v", result, err)
	}
	snapshotResult, err := pg.AcceptSnapshot(ctx, AcceptSnapshotParams{
		SnapshotID: "snapshot-terminal-guard", WorkerID: "worker-1", AgentEpoch: "agent-epoch-2",
		RcloneInstanceID: "rclone-2", Payload: json.RawMessage(`{"attempts":[]}`),
		Attempts: []SnapshotAttempt{{
			AttemptID: "attempt-1", AssignmentVersion: 1, SchedulerEpoch: lease.Epoch,
			State: "running", Progress: json.RawMessage(`{"completed_bytes":5}`),
		}},
		ReceivedAt: time.Now().UTC(),
	})
	if err != nil || snapshotResult.Advanced != 0 || snapshotResult.Ignored != 1 {
		t.Fatalf("terminal snapshot guard result=%+v err=%v", snapshotResult, err)
	}
	var terminalState string
	if err := pg.pool.QueryRow(ctx, "SELECT status FROM shard_attempts WHERE attempt_id = 'attempt-1'").Scan(&terminalState); err != nil || terminalState != "succeeded" {
		t.Fatalf("snapshot resurrected terminal attempt: state=%s err=%v", terminalState, err)
	}

	connected, err := pg.UpdateConnectionCAS(ctx, UpdateConnectionParams{
		WorkerID: "worker-1", ConnectionID: "connection-1", AgentEpoch: "agent-epoch-1",
		Connected: true, UpdatedAt: time.Now().UTC(),
	})
	if err != nil || !connected {
		t.Fatalf("connect CAS = %v, err = %v", connected, err)
	}
	staleCleanup, err := pg.UpdateConnectionCAS(ctx, UpdateConnectionParams{
		WorkerID: "worker-1", ExpectedConnectionID: "old-connection", AgentEpoch: "agent-epoch-1",
		Connected: false, UpdatedAt: time.Now().UTC(),
	})
	if err != nil || staleCleanup {
		t.Fatalf("stale cleanup CAS = %v, err = %v", staleCleanup, err)
	}
	cleaned, err := pg.UpdateConnectionCAS(ctx, UpdateConnectionParams{
		WorkerID: "worker-1", ExpectedConnectionID: "connection-1", AgentEpoch: "agent-epoch-1",
		Connected: false, UpdatedAt: time.Now().UTC(),
	})
	if err != nil || !cleaned {
		t.Fatalf("disconnect CAS = %v, err = %v", cleaned, err)
	}
}

func TestPostgresAgentResultUnknownTotalResumesAndCompletes(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE result_sessions, agent_commands, workers CASCADE;
		INSERT INTO workers (id, rc_addr, last_seen, connection_state, scheduling_state, health_state)
		VALUES ('worker-result', 'http://worker-result', NOW(), 'connected', 'enabled', 'healthy');
		INSERT INTO agent_commands (command_id, worker_id, command_scope, resource_type, resource_id,
			scheduler_epoch, command_type, payload, payload_hash, status, expires_at, created_at, updated_at)
		VALUES ('command-result', 'worker-result', 'worker', 'worker', 'worker-result',
			1, 'list', '{}'::jsonb, decode('01', 'hex'), 'completed', NOW() + interval '1 hour', NOW(), NOW())`); err != nil {
		t.Fatalf("seed result test rows: %v", err)
	}
	put := func(index uint64, data string, eof bool) AcceptResultChunkParams {
		hash := sha256.Sum256([]byte(data))
		return AcceptResultChunkParams{ResultID: "result-unknown", WorkerID: "worker-result", CommandID: "command-result",
			ResultType: "list", ContentType: "application/json", ChunkIndex: index, Data: []byte(data), Checksum: hash[:],
			EndOfFile: eof, TotalChunks: 0, TotalBytes: 3, ReceivedAt: time.Now().UTC()}
	}
	if result, err := pg.AcceptResultChunk(ctx, put(1, "b", false)); err != nil || result.Complete {
		t.Fatalf("out-of-order unknown chunk = %#v, err=%v", result, err)
	}
	if result, err := pg.AcceptResultChunk(ctx, put(0, "a", false)); err != nil || result.Complete || result.LastContiguousChunk != 1 {
		t.Fatalf("contiguous unknown chunks = %#v, err=%v", result, err)
	}
	result, err := pg.AcceptResultChunk(ctx, put(2, "c", true))
	if err != nil || !result.Complete || result.LastContiguousChunk != 2 {
		t.Fatalf("EOF unknown result = %#v, err=%v", result, err)
	}
	var status string
	var chunks, totalBytes int
	if err := pg.pool.QueryRow(ctx, `SELECT status, total_chunks, total_bytes FROM result_sessions WHERE result_id = 'result-unknown'`).Scan(&status, &chunks, &totalBytes); err != nil {
		t.Fatal(err)
	}
	if status != "complete" || chunks != 3 || totalBytes != 3 {
		t.Fatalf("result session = status=%s chunks=%d bytes=%d", status, chunks, totalBytes)
	}
}

func TestPostgresAcceptResultChunkCommandGoneReturnsSentinel(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `TRUNCATE result_sessions, agent_commands, workers CASCADE`); err != nil {
		t.Fatalf("reset result test rows: %v", err)
	}
	data := []byte(`{"orphaned":true}`)
	hash := sha256.Sum256(data)
	_, err := pg.AcceptResultChunk(ctx, AcceptResultChunkParams{
		ResultID: "result-orphaned", WorkerID: "worker-orphaned", CommandID: "command-deleted",
		ResultType: "list", ContentType: "application/json", ChunkIndex: 0,
		Data: data, Checksum: hash[:], EndOfFile: true, TotalChunks: 1, TotalBytes: uint64(len(data)),
		ReceivedAt: time.Now().UTC(),
	})
	if !errors.Is(err, ErrResultCommandGone) {
		t.Fatalf("orphaned result chunk error = %v, want ErrResultCommandGone", err)
	}
}

func TestPostgresAcceptResultChunkTerminalSessionReturnsSentinel(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE result_sessions, agent_commands, workers CASCADE;
		INSERT INTO workers (id, rc_addr, last_seen, connection_state, scheduling_state, health_state)
		VALUES ('worker-terminal', 'http://worker-terminal', NOW(), 'connected', 'enabled', 'healthy');
		INSERT INTO agent_commands (command_id, worker_id, command_scope, resource_type, resource_id,
			scheduler_epoch, command_type, payload, payload_hash, status, expires_at, created_at, updated_at)
		VALUES ('command-terminal', 'worker-terminal', 'worker', 'worker', 'worker-terminal',
			1, 'list', '{}'::jsonb, decode('01', 'hex'), 'completed', NOW() + interval '1 hour', NOW(), NOW());
		INSERT INTO result_sessions(result_id, worker_id, command_id, last_contiguous_chunk,
			total_chunks, total_bytes, storage_uri, status, expires_at, result_type, content_type)
		VALUES ('result-terminal', 'worker-terminal', 'command-terminal', -1, 2, 6, '', 'expired',
			NOW() + interval '1 hour', 'list', 'application/json')`); err != nil {
		t.Fatalf("seed terminal result session: %v", err)
	}
	data := []byte("abc")
	hash := sha256.Sum256(data)
	_, err := pg.AcceptResultChunk(ctx, AcceptResultChunkParams{
		ResultID: "result-terminal", WorkerID: "worker-terminal", CommandID: "command-terminal",
		ResultType: "list", ContentType: "application/json", ChunkIndex: 0,
		Data: data, Checksum: hash[:], TotalChunks: 2, TotalBytes: 6,
		ReceivedAt: time.Now().UTC(),
	})
	if !errors.Is(err, ErrResultSessionGone) {
		t.Fatalf("terminal session chunk error = %v, want ErrResultSessionGone", err)
	}
}

func TestPostgresAcceptResultChunkMetadataConflictIsNotSentinel(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE result_sessions, agent_commands, workers CASCADE;
		INSERT INTO workers (id, rc_addr, last_seen, connection_state, scheduling_state, health_state)
		VALUES ('worker-conflict', 'http://worker-conflict', NOW(), 'connected', 'enabled', 'healthy');
		INSERT INTO agent_commands (command_id, worker_id, command_scope, resource_type, resource_id,
			scheduler_epoch, command_type, payload, payload_hash, status, expires_at, created_at, updated_at)
		VALUES ('command-conflict', 'worker-conflict', 'worker', 'worker', 'worker-conflict',
			1, 'list', '{}'::jsonb, decode('01', 'hex'), 'completed', NOW() + interval '1 hour', NOW(), NOW())`); err != nil {
		t.Fatalf("seed result conflict rows: %v", err)
	}
	data := []byte("abc")
	hash := sha256.Sum256(data)
	put := func(contentType string) AcceptResultChunkParams {
		return AcceptResultChunkParams{ResultID: "result-conflict", WorkerID: "worker-conflict", CommandID: "command-conflict",
			ResultType: "list", ContentType: contentType, ChunkIndex: 0, Data: data, Checksum: hash[:],
			TotalChunks: 2, TotalBytes: 6, ReceivedAt: time.Now().UTC()}
	}
	if _, err := pg.AcceptResultChunk(ctx, put("application/json")); err != nil {
		t.Fatalf("first chunk: %v", err)
	}
	_, err := pg.AcceptResultChunk(ctx, put("text/plain"))
	if err == nil || errors.Is(err, ErrResultCommandGone) || errors.Is(err, ErrResultSessionGone) {
		t.Fatalf("metadata conflict error = %v, want an ordinary error", err)
	}
}

func TestPostgresAgentResultWaitsForStreamAfterCommandEvent(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE worker_event_cursors, shard_events, result_sessions, agent_commands, workers CASCADE;
		INSERT INTO workers (id, rc_addr, last_seen, connection_state, scheduling_state, health_state)
		VALUES ('worker-result-race', 'http://worker-result-race', NOW(), 'connected', 'enabled', 'healthy');
		INSERT INTO agent_commands (command_id, worker_id, command_scope, resource_type, resource_id,
			scheduler_epoch, command_type, payload, payload_hash, status, expires_at, created_at, updated_at)
		VALUES ('command-result-race', 'worker-result-race', 'worker', 'worker', 'worker-result-race',
			1, 'split_manifest', '{}'::jsonb, decode('01', 'hex'), 'completed', NOW() + interval '1 hour', NOW(), NOW());
		INSERT INTO shard_events (event_id, worker_id, agent_epoch, durable_sequence, event_type, command_id, payload)
		VALUES ('event-result-race', 'worker-result-race', 'agent-epoch-result-race', 1, 'command_result',
			'command-result-race', '{"result_id":"result-race","result_type":"split_manifest","success":true}'::jsonb)`); err != nil {
		t.Fatalf("seed result race rows: %v", err)
	}

	outcome, err := pg.GetAgentCommandOutcome(ctx, "command-result-race")
	if err != nil {
		t.Fatalf("read outcome before result stream: %v", err)
	}
	if outcome.Complete || outcome.ResultID != "result-race" || outcome.Status != agentcontract.CommandCompleted {
		t.Fatalf("outcome before result stream = %+v", outcome)
	}

	data := []byte(`{"total_lines":1}`)
	hash := sha256.Sum256(data)
	if accepted, err := pg.AcceptResultChunk(ctx, AcceptResultChunkParams{
		ResultID: "result-race", WorkerID: "worker-result-race", CommandID: "command-result-race",
		ResultType: "split_manifest", ContentType: "application/json", ChunkIndex: 0,
		Data: data, Checksum: hash[:], EndOfFile: true, TotalChunks: 1, TotalBytes: uint64(len(data)),
		ReceivedAt: time.Now().UTC(),
	}); err != nil || !accepted.Complete {
		t.Fatalf("accept result after command event = %+v, err=%v", accepted, err)
	}

	outcome, err = pg.GetAgentCommandOutcome(ctx, "command-result-race")
	if err != nil {
		t.Fatalf("read outcome after result stream: %v", err)
	}
	if !outcome.Complete || outcome.Status != agentcontract.CommandCompleted || string(outcome.ResultData) != string(data) {
		t.Fatalf("outcome after result stream = %+v", outcome)
	}
}

func TestPostgresManifestDispatchBarrier(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE shards, tasks CASCADE;
		INSERT INTO tasks (id, name, source_fs, destination_fs, status, created_at, updated_at)
		VALUES
			('task-importing', 'importing', 'a:', 'b:', 'importing', NOW(), NOW()),
			('task-running', 'running', 'a:', 'b:', 'running', NOW(), NOW());
		INSERT INTO shards (id, task_id, status, updated_at)
		VALUES
			('shard-importing', 'task-importing', 'pending', NOW()),
			('shard-running', 'task-running', 'pending', NOW())`); err != nil {
		t.Fatalf("seed manifest barrier rows: %v", err)
	}

	pending := pg.ListPendingShards(10)
	if len(pending) != 1 || pending[0].ID != "shard-running" {
		t.Fatalf("dispatchable shards = %+v, want only shard-running", pending)
	}

	now := time.Now().UTC()
	promoted, err := pg.PromoteImportingToRunning("task-importing", now, now)
	if err != nil || !promoted {
		t.Fatalf("promote importing task = %v, err=%v", promoted, err)
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE tasks SET status='canceling' WHERE id='task-importing'`); err != nil {
		t.Fatal(err)
	}
	promoted, err = pg.PromoteImportingToRunning("task-importing", now, now)
	if err != nil || promoted {
		t.Fatalf("promote canceled import = %v, err=%v", promoted, err)
	}
}

func TestPostgresAssignmentEnforcesTaskWorkerShardLimit(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE agent_commands, shard_attempts, scheduler_leases, shards, workers, tasks CASCADE;
		INSERT INTO workers (id, rc_addr, last_seen, connection_state, scheduling_state, health_state)
		VALUES ('worker-limited', '', NOW(), 'connected', 'enabled', 'healthy');
		INSERT INTO tasks (id, name, source_fs, destination_fs, status, max_shards_per_worker, created_at, updated_at)
		VALUES ('task-limited', 'limited', 'a:', 'b:', 'running', 1, NOW(), NOW());
		INSERT INTO shards (id, task_id, status, updated_at)
		VALUES
			('shard-limit-1', 'task-limited', 'pending', NOW()),
			('shard-limit-2', 'task-limited', 'pending', NOW())`); err != nil {
		t.Fatalf("seed task Worker limit rows: %v", err)
	}
	lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: "task-limit-lease", Owner: "server-limit", TTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	assign := func(shardID, suffix string) error {
		return pg.CreateAssignmentAndCommand(ctx, CreateAssignmentAndCommandParams{
			LeaseKey: "task-limit-lease", LeaseOwner: "server-limit", SchedulerEpoch: lease.Epoch,
			ShardID: shardID, AttemptID: "attempt-limit-" + suffix, AttemptNumber: 1,
			WorkerID: "worker-limited", WorkerShardLimit: 8, AssignmentVersion: 1,
			CommandID: "command-limit-" + suffix, CommandType: "start_copy",
			Payload: json.RawMessage(`{"start":true}`), PayloadHash: []byte("hash-" + suffix),
			CreatedAt: time.Now().UTC(),
		})
	}
	if err := assign("shard-limit-1", "1"); err != nil {
		t.Fatalf("first assignment: %v", err)
	}
	if err := assign("shard-limit-2", "2"); err == nil || !strings.Contains(err.Error(), "shard limit 1/1") {
		t.Fatalf("second assignment error = %v, want task Worker limit rejection", err)
	}
}

func TestPostgresLateDurableEventAfterTombstoneAdvancesCursor(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE worker_event_cursors, shard_events, result_sessions, agent_commands, workers CASCADE;
		INSERT INTO workers (id, rc_addr, last_seen, connection_state, scheduling_state, health_state)
		VALUES ('worker-late', 'http://worker-late', NOW(), 'connected', 'enabled', 'healthy')`); err != nil {
		t.Fatalf("seed late-event worker: %v", err)
	}
	hashless := AcceptDurableEventParams{
		WorkerID: "worker-late", AgentEpoch: "old-epoch", DurableSequence: 1, EventID: "late-event",
		EventType: "job_failed", AttemptID: "deleted-attempt", CommandID: "deleted-command",
		AssignmentVersion: 1, SchedulerEpoch: 1, Payload: json.RawMessage(`{"user_message":"late"}`), ReceivedAt: time.Now().UTC(),
	}
	result, err := pg.AcceptDurableEvent(ctx, hashless)
	if err != nil || result.LastContiguousSequence != 1 {
		t.Fatalf("late tombstone event = %#v, err=%v", result, err)
	}
}

func TestPostgresStaleDurableReplayAdvancesCursorWithoutRewindingAttempt(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE worker_event_cursors, shard_events, result_sessions, agent_commands,
		         shard_attempts, workers, shards, tasks CASCADE;
		INSERT INTO workers (id, rc_addr, last_seen, connection_state, scheduling_state, health_state, active_shards)
		VALUES ('worker-stale', 'http://worker-stale', NOW(), 'connected', 'enabled', 'healthy', 1);
		INSERT INTO tasks (id, name, source_fs, destination_fs, status, created_at, updated_at)
		VALUES ('task-stale', 'task-stale', 'a:', 'b:', 'running', NOW(), NOW());
		INSERT INTO shards (id, task_id, status, worker_id, attempt_id, assignment_version, scheduler_epoch, updated_at)
		VALUES ('shard-stale', 'task-stale', 'running', 'worker-stale', 'attempt-stale', 1, 7, NOW());
		INSERT INTO shard_attempts (attempt_id, shard_id, attempt_number, worker_id, assignment_version, scheduler_epoch, status, updated_at)
		VALUES ('attempt-stale', 'shard-stale', 1, 'worker-stale', 1, 7, 'running', NOW())`); err != nil {
		t.Fatalf("seed stale replay rows: %v", err)
	}

	result, err := pg.AcceptDurableEvent(ctx, AcceptDurableEventParams{
		WorkerID: "worker-stale", AgentEpoch: "agent-stale", DurableSequence: 1,
		EventID: "stale-starting", EventType: "job_starting", AttemptID: "attempt-stale",
		AssignmentVersion: 1, SchedulerEpoch: 7, Payload: json.RawMessage(`{"stage":"starting"}`),
		ReceivedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("stale durable replay: %v", err)
	}
	if result.LastContiguousSequence != 1 || result.StaleTransitions != 1 || result.AttemptState != agentcontract.ServerAttemptRunning {
		t.Fatalf("stale replay result=%+v, want cursor=1 stale=1 running", result)
	}
	var attemptState, shardState string
	if err := pg.pool.QueryRow(ctx, `SELECT a.status, s.status
		FROM shard_attempts a JOIN shards s ON s.id = a.shard_id
		WHERE a.attempt_id = 'attempt-stale'`).Scan(&attemptState, &shardState); err != nil {
		t.Fatal(err)
	}
	if attemptState != "running" || shardState != "running" {
		t.Fatalf("stale replay rewrote state attempt=%s shard=%s", attemptState, shardState)
	}

	// The next durable event must still be consumable on the same session.
	result, err = pg.AcceptDurableEvent(ctx, AcceptDurableEventParams{
		WorkerID: "worker-stale", AgentEpoch: "agent-stale", DurableSequence: 2,
		EventID: "stale-running", EventType: "job_running", AttemptID: "attempt-stale",
		AssignmentVersion: 1, SchedulerEpoch: 7, Payload: json.RawMessage(`{"stage":"copying"}`),
		ReceivedAt: time.Now().UTC(),
	})
	if err != nil || result.LastContiguousSequence != 2 {
		t.Fatalf("post-stale durable event result=%+v err=%v", result, err)
	}
}

func TestPostgresLeaseTakeoverIncrementsEpoch(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	leaseKey := "takeover-" + time.Now().Format("150405.000000000")
	first, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: leaseKey, Owner: "server-a", TTL: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("acquire short lease: %v", err)
	}
	time.Sleep(40 * time.Millisecond)
	second, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: leaseKey, Owner: "server-b", TTL: time.Second,
	})
	if err != nil {
		t.Fatalf("take over expired lease: %v", err)
	}
	if second.Epoch <= first.Epoch {
		t.Fatalf("takeover epoch = %d, want greater than %d", second.Epoch, first.Epoch)
	}
	if _, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: leaseKey, Owner: "server-a", ExpectedEpoch: first.Epoch, TTL: time.Second,
	}); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("old owner renewal error = %v, want ErrLeaseLost", err)
	}
	released, err := pg.ReleaseLease(ctx, ReleaseLeaseParams{
		LeaseKey: leaseKey, Owner: "server-a", Epoch: first.Epoch,
	})
	if err != nil || released {
		t.Fatalf("stale owner release=%t err=%v", released, err)
	}
	if err := pg.CreateAssignmentAndCommand(ctx, CreateAssignmentAndCommandParams{
		LeaseKey: leaseKey, LeaseOwner: "server-a", SchedulerEpoch: first.Epoch,
		ShardID: "unused-shard", AttemptID: "unused-attempt", AttemptNumber: 1,
		WorkerID: "unused-worker", AssignmentVersion: 1, CommandID: "stale-command",
		CommandType: "start_copy", Payload: json.RawMessage(`{}`), PayloadHash: []byte("hash"),
	}); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("old owner business write error = %v, want ErrLeaseLost", err)
	}
}

// A standby polls the Lease every second while the primary renews it. A poll
// that overlaps a renewal must observe the renewed Lease and get ErrLeaseLost;
// a serializable transaction aborted with 40001 instead, which the elector
// logged as an acquiring-the-lease error every few minutes.
func TestPostgresLeaseAcquireConcurrentWithRenewalIsLeaseLost(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	leaseKey := "acquire-race-" + time.Now().Format("150405.000000000")
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM scheduler_leases WHERE lease_key=$1`, leaseKey)
	})
	if _, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: leaseKey, Owner: "server-a", TTL: time.Minute,
	}); err != nil {
		t.Fatalf("acquire lease: %v", err)
	}

	renewal, err := pg.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer renewal.Rollback(ctx)
	if _, err := renewal.Exec(ctx, `UPDATE scheduler_leases SET expires_at = NOW() + INTERVAL '1 minute' WHERE lease_key=$1`, leaseKey); err != nil {
		t.Fatal(err)
	}

	acquireErr := make(chan error, 1)
	go func() {
		_, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
			LeaseKey: leaseKey, Owner: "server-b", TTL: time.Minute,
		})
		acquireErr <- err
	}()

	deadline := time.Now().Add(2 * time.Second)
	for {
		var waiting int
		if err := pg.pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE datname=current_database() AND wait_event_type='Lock' AND state='active'
			  AND query LIKE '%FROM scheduler_leases%'`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("standby lease poll never blocked on the renewal lock")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := renewal.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	if err := <-acquireErr; !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("concurrent acquire error = %v, want ErrLeaseLost", err)
	}
}

// Renewing a lapsed Lease that is still owned by this process must extend the
// same epoch. Regenerating it would fence out the leader-only services that
// still hold the old epoch, and their next renewal would fail as stale.
func TestPostgresExpiredSelfOwnedLeaseRenewalKeepsEpoch(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	leaseKey := "self-renew-" + time.Now().Format("150405.000000000")
	first, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: leaseKey, Owner: "server-a", TTL: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("acquire short lease: %v", err)
	}
	time.Sleep(40 * time.Millisecond)
	renewed, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: leaseKey, Owner: "server-a", ExpectedEpoch: first.Epoch, TTL: time.Second,
	})
	if err != nil {
		t.Fatalf("renew lapsed own lease: %v", err)
	}
	if renewed.Epoch != first.Epoch {
		t.Fatalf("self-renewal epoch = %d, want %d", renewed.Epoch, first.Epoch)
	}
	if _, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: leaseKey, Owner: "server-b", TTL: time.Second,
	}); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("takeover of a renewed live lease error = %v, want ErrLeaseLost", err)
	}
	released, err := pg.ReleaseLease(ctx, ReleaseLeaseParams{
		LeaseKey: leaseKey, Owner: "server-a", Epoch: renewed.Epoch,
	})
	if err != nil || !released {
		t.Fatalf("release renewed lease=%t err=%v", released, err)
	}
	next, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: leaseKey, Owner: "server-b", TTL: time.Second,
	})
	if err != nil {
		t.Fatalf("take over released lease: %v", err)
	}
	if next.Epoch <= first.Epoch {
		t.Fatalf("takeover epoch = %d, want greater than %d", next.Epoch, first.Epoch)
	}
}

// A fresh campaign (ExpectedEpoch=0) must not reuse a self-owned generation
// that already lapsed: the elector failed closed, so late work from that
// tenure has to be fenced by a new epoch. In-tenure renewal is the opposite
// case and keeps the epoch even when the row just expired.
func TestPostgresReCampaignAfterExpiredLeaseStartsNewEpoch(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	leaseKey := "re-campaign-" + time.Now().Format("150405.000000000")
	first, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: leaseKey, Owner: "server-a", TTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("acquire lease: %v", err)
	}
	released, err := pg.ReleaseLease(ctx, ReleaseLeaseParams{
		LeaseKey: leaseKey, Owner: "server-a", Epoch: first.Epoch,
	})
	if err != nil || !released {
		t.Fatalf("release lease=%t err=%v", released, err)
	}
	next, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: leaseKey, Owner: "server-a", ExpectedEpoch: 0, TTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("re-campaign: %v", err)
	}
	if next.Epoch <= first.Epoch {
		t.Fatalf("re-campaign epoch = %d, want greater than failed tenure %d", next.Epoch, first.Epoch)
	}
}

func TestPostgresCancellationNeedsDurableJobCanceledEvent(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE agent_snapshots, result_sessions, worker_event_cursors, shard_events,
		         agent_commands, shard_attempts, scheduler_leases, shards, workers, tasks CASCADE;
		INSERT INTO workers (id, rc_addr, last_seen, connection_state, scheduling_state, health_state)
		VALUES ('worker-cancel', '', NOW(), 'connected', 'enabled', 'healthy');
		INSERT INTO tasks (id, name, source_fs, destination_fs, status, created_at, updated_at)
		VALUES ('task-cancel', 'task-cancel', 'a:', 'b:', 'running', NOW(), NOW());
		INSERT INTO shards (id, task_id, status, updated_at)
		VALUES ('shard-cancel', 'task-cancel', 'pending', NOW())`); err != nil {
		t.Fatal(err)
	}
	lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: "cancel-lease", Owner: "server-cancel", TTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := pg.CreateAssignmentAndCommand(ctx, CreateAssignmentAndCommandParams{
		LeaseKey: "cancel-lease", LeaseOwner: "server-cancel", SchedulerEpoch: lease.Epoch,
		ShardID: "shard-cancel", AttemptID: "attempt-cancel", AttemptNumber: 1,
		WorkerID: "worker-cancel", WorkerShardLimit: 1, AssignmentVersion: 1,
		CommandID: "start-cancel", CommandType: "start_copy", Payload: json.RawMessage(`{"start":true}`),
		PayloadHash: []byte("start-hash"), CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	event := func(sequence uint64, id, eventType, commandID string, payload string) AcceptDurableEventParams {
		return AcceptDurableEventParams{
			WorkerID: "worker-cancel", AgentEpoch: "agent-cancel", DurableSequence: sequence,
			EventID: id, EventType: eventType, AttemptID: "attempt-cancel",
			AssignmentVersion: 1, SchedulerEpoch: lease.Epoch, CommandID: commandID,
			Payload: json.RawMessage(payload), ReceivedAt: time.Now().UTC(),
		}
	}
	if _, err := pg.AcceptDurableEvent(ctx, event(1, "cancel-starting", "job_starting", "", `{}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.AcceptDurableEvent(ctx, event(2, "cancel-running", "job_running", "", `{}`)); err != nil {
		t.Fatal(err)
	}
	if err := pg.CreateAttemptCommand(ctx, CreateAttemptCommandParams{
		LeaseKey: "cancel-lease", LeaseOwner: "server-cancel", SchedulerEpoch: lease.Epoch,
		AssignmentSchedulerEpoch: lease.Epoch, ShardID: "shard-cancel", AttemptID: "attempt-cancel",
		WorkerID: "worker-cancel", AssignmentVersion: 1, CommandID: "stop-cancel", CommandType: "stop_job",
		Payload: json.RawMessage(`{"stop":true}`), PayloadHash: []byte("stop-hash"), CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	assertStates := func(wantAttempt, wantShard string) {
		t.Helper()
		var attempt, shard string
		if err := pg.pool.QueryRow(ctx, `SELECT
			(SELECT status FROM shard_attempts WHERE attempt_id = 'attempt-cancel'),
			(SELECT status FROM shards WHERE id = 'shard-cancel')`).Scan(&attempt, &shard); err != nil {
			t.Fatal(err)
		}
		if attempt != wantAttempt || shard != wantShard {
			t.Fatalf("attempt=%s shard=%s, want %s/%s", attempt, shard, wantAttempt, wantShard)
		}
	}
	assertStates("cancel_requested", "running")

	if delivered, err := pg.RecordCommandDelivery(ctx, RecordCommandDeliveryParams{
		CommandID: "stop-cancel", NextRetryAt: time.Now().Add(time.Minute), UpdatedAt: time.Now().UTC(),
	}); err != nil || !delivered {
		t.Fatalf("deliver stop command=%t err=%v", delivered, err)
	}
	if _, err := pg.AcceptDurableEvent(ctx, event(3, "cancel-command-acked", "command_acked", "stop-cancel", `{}`)); err != nil {
		t.Fatal(err)
	}
	assertStates("cancel_requested", "running")

	if _, err := pg.AcceptDurableEvent(ctx, event(4, "cancel-stopping", "job_stopping", "", `{}`)); err != nil {
		t.Fatal(err)
	}
	assertStates("stopping", "running")
	result, err := pg.AcceptDurableEvent(ctx, event(5, "cancel-terminal", "job_canceled", "", `{}`))
	if err != nil {
		t.Fatal(err)
	}
	if result.AttemptState != "canceled" {
		t.Fatalf("terminal result=%+v", result)
	}
	assertStates("canceled", "canceled")

	// A terminal reconciliation snapshot may arrive before an older durable
	// event is replayed. The late event must advance the durable cursor without
	// resurrecting the attempt or disconnecting the whole Agent stream.
	late, err := pg.AcceptDurableEvent(ctx, event(6, "cancel-late-starting", "job_starting", "", `{}`))
	if err != nil {
		t.Fatalf("consume late pre-terminal event: %v", err)
	}
	if late.LastContiguousSequence != 6 || late.AttemptState != "canceled" {
		t.Fatalf("late event result=%+v", late)
	}
	assertStates("canceled", "canceled")
}

func TestPostgresGracefulLeaseReleaseAllowsImmediateTakeover(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	leaseKey := "graceful-release-" + time.Now().Format("150405.000000000")
	first, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: leaseKey, Owner: "server-a", TTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	released, err := pg.ReleaseLease(ctx, ReleaseLeaseParams{
		LeaseKey: leaseKey, Owner: "server-a", Epoch: first.Epoch,
	})
	if err != nil || !released {
		t.Fatalf("graceful release=%t err=%v", released, err)
	}
	second, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: leaseKey, Owner: "server-b", TTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("immediate takeover: %v", err)
	}
	if second.Epoch <= first.Epoch {
		t.Fatalf("takeover epoch=%d, want > %d", second.Epoch, first.Epoch)
	}
}

func TestPostgresDeliveryRecoversEveryNonTerminalCommandState(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE agent_snapshots, result_sessions, worker_event_cursors, shard_events,
		         agent_commands, shard_attempts, scheduler_leases, shards, workers CASCADE;
		INSERT INTO workers (id, rc_addr, connection_state, last_seen)
		VALUES ('worker-recovery', '', 'connected', NOW())`); err != nil {
		t.Fatal(err)
	}
	states := []string{"pending", "sent", "acked", "executing", "unknown"}
	for _, state := range states {
		if _, err := pg.pool.Exec(ctx, `
			INSERT INTO agent_commands(
				command_id, worker_id, command_scope, resource_type, scheduler_epoch,
				command_type, payload, payload_hash, status, expires_at
			) VALUES ($1, 'worker-recovery', 'worker', 'worker', 1,
			          'ping', '{}'::jsonb, $2, $3, NOW() + INTERVAL '1 minute')`,
			"command-"+state, []byte("hash-"+state), state); err != nil {
			t.Fatal(err)
		}
	}
	commands, err := pg.ListCommandsForDelivery(ctx, ListCommandsForDeliveryParams{
		WorkerID: "worker-recovery", Now: time.Now().UTC(), Limit: 10,
	})
	if err != nil || len(commands) != len(states) {
		t.Fatalf("recoverable commands=%v err=%v", commands, err)
	}
	for _, command := range commands {
		if delivered, err := pg.RecordCommandDelivery(ctx, RecordCommandDeliveryParams{
			CommandID: command.CommandID, NextRetryAt: time.Now().Add(time.Second), UpdatedAt: time.Now().UTC(),
		}); err != nil || !delivered {
			t.Fatalf("deliver %s=%t err=%v", command.CommandID, delivered, err)
		}
	}
	for _, state := range []string{"acked", "executing"} {
		var persisted string
		if err := pg.pool.QueryRow(ctx, "SELECT status FROM agent_commands WHERE command_id = $1", "command-"+state).Scan(&persisted); err != nil || persisted != state {
			t.Fatalf("redelivery changed %s to %s err=%v", state, persisted, err)
		}
	}
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO agent_commands(
			command_id, worker_id, command_scope, resource_type, scheduler_epoch,
			command_type, payload, payload_hash, status, expires_at
		) VALUES
			('expired-pending', 'worker-recovery', 'worker', 'worker', 1, 'ping', '{}', '\x01', 'pending', NOW() - INTERVAL '1 second'),
			('expired-sent', 'worker-recovery', 'worker', 'worker', 1, 'ping', '{}', '\x02', 'sent', NOW() - INTERVAL '1 second')`); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.ListCommandsForDelivery(ctx, ListCommandsForDeliveryParams{
		WorkerID: "worker-recovery", Now: time.Now().UTC(), Limit: 20,
	}); err != nil {
		t.Fatal(err)
	}
	var pendingState, sentState string
	if err := pg.pool.QueryRow(ctx, `
		SELECT MAX(status) FILTER (WHERE command_id = 'expired-pending'),
		       MAX(status) FILTER (WHERE command_id = 'expired-sent')
		FROM agent_commands`).Scan(&pendingState, &sentState); err != nil || pendingState != "expired" || sentState != "unknown" {
		t.Fatalf("deadline states pending=%q sent=%q err=%v", pendingState, sentState, err)
	}
}

func TestPostgresListsPaginatedTaskErrorHistory(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE agent_snapshots, result_sessions, worker_event_cursors, shard_events,
		         agent_commands, shard_attempts, scheduler_leases, shards, workers CASCADE;
		INSERT INTO workers (id, rc_addr, connection_state, last_seen)
		VALUES ('worker-errors', '', 'connected', NOW());
		INSERT INTO shards (id, task_id, status, updated_at)
		VALUES ('shard-errors', 'task-errors', 'failed', NOW());
		INSERT INTO shard_attempts(
			attempt_id, shard_id, attempt_number, worker_id, assignment_version,
			scheduler_epoch, status, stage
		) VALUES ('attempt-errors', 'shard-errors', 2, 'worker-errors', 2, 7, 'failed', 'rclone_job');
		INSERT INTO shard_events(
			event_id, worker_id, agent_epoch, durable_sequence, event_type,
			attempt_id, assignment_version, scheduler_epoch, payload, received_at
		) VALUES
			('event-old', 'worker-errors', 'agent-1', 1, 'job_failed',
			 'attempt-errors', 2, 7,
			 '{"state":"JOB_STATE_FAILED","stage":"starting","error":{"user_message":"old"}}', NOW() - INTERVAL '1 minute'),
			('event-new', 'worker-errors', 'agent-1', 2, 'job_failed',
			 'attempt-errors', 2, 7,
			 '{"state":"JOB_STATE_FAILED","stage":"rclone_job","error":{"user_message":"new","retryable":true}}', NOW()),
			('event-progress', 'worker-errors', 'agent-1', 3, 'job_running',
			 'attempt-errors', 2, 7,
			 '{"state":"JOB_STATE_RUNNING","stage":"rclone_job"}', NOW())`); err != nil {
		t.Fatal(err)
	}

	items, total, err := pg.ListTaskErrorEvents(ctx, ListTaskErrorEventsParams{
		TaskID: "task-errors", Limit: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if total != 2 || len(items) != 1 {
		t.Fatalf("history total=%d items=%+v", total, items)
	}
	if items[0].EventID != "event-new" || items[0].AttemptNumber != 2 || items[0].Stage != "rclone_job" ||
		!strings.Contains(string(items[0].ErrorDetail), `"new"`) {
		t.Fatalf("latest history item=%+v", items[0])
	}
}

func TestPostgresFaultWindowsRollbackOrRecoverIdempotently(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	faults := faultinject.New()
	pg.faults = faults
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE agent_snapshots, result_sessions, worker_event_cursors, shard_events,
		         agent_commands, shard_attempts, scheduler_leases, shards, workers, tasks CASCADE;
		INSERT INTO workers (
			id, rc_addr, last_seen, connection_state, scheduling_state, health_state
		) VALUES ('worker-fault', '', NOW(), 'connected', 'enabled', 'healthy');
		INSERT INTO tasks (id, name, source_fs, destination_fs, status, created_at, updated_at)
		VALUES ('task-fault', 'task-fault', 'a:', 'b:', 'running', NOW(), NOW());
		INSERT INTO shards (id, task_id, status, updated_at)
		VALUES ('shard-fault', 'task-fault', 'pending', NOW())`); err != nil {
		t.Fatal(err)
	}

	faults.Arm(faultinject.ServerLeaseAfterAcquire, 1, errors.New("lost acquire response"))
	if _, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: "fault-lease", Owner: "server-fault", TTL: time.Minute,
	}); !errors.Is(err, faultinject.ErrInjected) {
		t.Fatalf("lease fault error=%v", err)
	}
	lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: "fault-lease", Owner: "server-fault", TTL: time.Minute,
	})
	if err != nil || lease.Epoch == 0 {
		t.Fatalf("recover committed lease=%+v err=%v", lease, err)
	}

	assignment := CreateAssignmentAndCommandParams{
		LeaseKey: "fault-lease", LeaseOwner: "server-fault", SchedulerEpoch: lease.Epoch,
		ShardID: "shard-fault", AttemptID: "attempt-fault", AttemptNumber: 1,
		WorkerID: "worker-fault", WorkerShardLimit: 1, AssignmentVersion: 1,
		CommandID: "command-fault", CommandType: "start_copy", Payload: json.RawMessage(`{"source":"a:"}`),
		PayloadHash: []byte("assignment-hash"), CreatedAt: time.Now().UTC(),
	}
	faults.Arm(faultinject.ServerAssignmentBeforeCommit, 1, errors.New("crash before assignment commit"))
	if err := pg.CreateAssignmentAndCommand(ctx, assignment); !errors.Is(err, faultinject.ErrInjected) {
		t.Fatalf("assignment fault error=%v", err)
	}
	var attempts, commands int
	if err := pg.pool.QueryRow(ctx, `SELECT
		(SELECT COUNT(*) FROM shard_attempts WHERE attempt_id = 'attempt-fault'),
		(SELECT COUNT(*) FROM agent_commands WHERE command_id = 'command-fault')`).Scan(&attempts, &commands); err != nil {
		t.Fatal(err)
	}
	if attempts != 0 || commands != 0 {
		t.Fatalf("assignment transaction leaked attempts=%d commands=%d", attempts, commands)
	}
	if err := pg.CreateAssignmentAndCommand(ctx, assignment); err != nil {
		t.Fatal(err)
	}

	event := func(sequence uint64, id, eventType, payload string) AcceptDurableEventParams {
		return AcceptDurableEventParams{
			WorkerID: "worker-fault", AgentEpoch: "agent-fault", DurableSequence: sequence,
			EventID: id, EventType: eventType, AttemptID: "attempt-fault",
			AssignmentVersion: 1, SchedulerEpoch: lease.Epoch, Payload: json.RawMessage(payload),
			ReceivedAt: time.Now().UTC(),
		}
	}
	starting := event(1, "event-starting", "job_starting", `{"stage":"starting"}`)
	faults.Arm(faultinject.ServerDurableEventBeforeCommit, 1, errors.New("crash before event commit"))
	if _, err := pg.AcceptDurableEvent(ctx, starting); !errors.Is(err, faultinject.ErrInjected) {
		t.Fatalf("event before commit fault=%v", err)
	}
	var persistedEvents int
	if err := pg.pool.QueryRow(ctx, `SELECT COUNT(*) FROM shard_events WHERE event_id = 'event-starting'`).Scan(&persistedEvents); err != nil || persistedEvents != 0 {
		t.Fatalf("event transaction persisted=%d err=%v", persistedEvents, err)
	}
	if _, err := pg.AcceptDurableEvent(ctx, starting); err != nil {
		t.Fatal(err)
	}

	running := event(2, "event-running", "job_running", `{"stage":"copying"}`)
	faults.Arm(faultinject.ServerDurableEventAfterCommitBeforeAck, 1, errors.New("lost event ACK"))
	if _, err := pg.AcceptDurableEvent(ctx, running); !errors.Is(err, faultinject.ErrInjected) {
		t.Fatalf("event after commit fault=%v", err)
	}
	result, err := pg.AcceptDurableEvent(ctx, running)
	if err != nil || !result.Duplicate || result.LastContiguousSequence != 2 || result.AttemptState != "running" {
		t.Fatalf("event replay result=%+v err=%v", result, err)
	}

	workerCommand := CreateAgentCommandParams{
		LeaseKey: "fault-lease", LeaseOwner: "server-fault", SchedulerEpoch: lease.Epoch,
		WorkerID: "worker-fault", CommandID: "worker-command-fault", CommandScope: "worker",
		CommandType: "ping", Payload: json.RawMessage(`{"ping":{}}`), PayloadHash: []byte("worker-command-hash"),
		CreatedAt: time.Now().UTC(),
	}
	faults.Arm(faultinject.ServerCommandAfterCommitBeforeSend, 1, errors.New("crash before command send"))
	if _, err := pg.CreateAgentCommand(ctx, workerCommand); !errors.Is(err, faultinject.ErrInjected) {
		t.Fatalf("command after commit fault=%v", err)
	}
	var commandState string
	if err := pg.pool.QueryRow(ctx, `SELECT status FROM agent_commands WHERE command_id = 'worker-command-fault'`).Scan(&commandState); err != nil || commandState != "pending" {
		t.Fatalf("persisted command state=%q err=%v", commandState, err)
	}
}

func TestPostgresDeletesShardExecutionHistoryAtomically(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE agent_snapshots, result_sessions, worker_event_cursors, shard_events,
		         agent_commands, shard_attempts, scheduler_leases, shards, workers CASCADE;
		INSERT INTO workers (id, rc_addr, connection_state, last_seen)
		VALUES ('worker-delete', '', 'connected', NOW());
		INSERT INTO shards (id, task_id, status, updated_at)
		VALUES ('shard-delete', 'task-delete', 'running', NOW()),
		       ('shard-keep', 'task-keep', 'running', NOW());
		INSERT INTO shard_attempts(
			attempt_id, shard_id, attempt_number, worker_id, assignment_version,
			scheduler_epoch, status
		) VALUES ('attempt-delete', 'shard-delete', 1, 'worker-delete', 1, 1, 'running'),
		         ('attempt-keep', 'shard-keep', 1, 'worker-delete', 1, 1, 'running');
		INSERT INTO agent_commands(
			command_id, worker_id, command_scope, resource_type, resource_id,
			attempt_id, assignment_version, scheduler_epoch, command_type,
			payload, payload_hash, status
		) VALUES
			('command-delete', 'worker-delete', 'attempt', 'attempt', 'attempt-delete',
			 'attempt-delete', 1, 1, 'start_copy', '{}', '\x01', 'completed'),
			('command-keep-attempt', 'worker-delete', 'attempt', 'attempt', 'attempt-keep',
			 'attempt-keep', 1, 1, 'start_copy', '{}', '\x01', 'completed'),
			('command-keep-worker', 'worker-delete', 'worker', 'worker', 'worker-delete',
			 NULL, NULL, 1, 'ping', '{}', '\x01', 'completed');
		INSERT INTO shard_events(
			event_id, worker_id, agent_epoch, durable_sequence, event_type,
			attempt_id, assignment_version, scheduler_epoch, command_id, payload
		) VALUES
			('event-delete', 'worker-delete', 'agent-delete', 1, 'job_succeeded',
			 'attempt-delete', 1, 1, 'command-delete', '{}'),
			('event-delete-attempt-only', 'worker-delete', 'agent-delete', 2, 'job_progress',
			 'attempt-delete', 1, 1, NULL, '{}'),
			('event-delete-command-only', 'worker-delete', 'agent-delete', 3, 'command_result',
			 NULL, NULL, 1, 'command-delete', '{}'),
			('event-keep-attempt', 'worker-delete', 'agent-delete', 4, 'job_progress',
			 'attempt-keep', 1, 1, 'command-keep-attempt', '{}'),
			('event-keep-worker', 'worker-delete', 'agent-delete', 5, 'command_result',
			 NULL, NULL, 1, 'command-keep-worker', '{}');
		INSERT INTO result_sessions(result_id, worker_id, command_id, storage_uri, status, expires_at)
		VALUES
			('result-delete', 'worker-delete', 'command-delete', 'pg://result-delete', 'complete', NOW() + INTERVAL '30 minutes'),
			('result-keep-attempt', 'worker-delete', 'command-keep-attempt', 'pg://result-keep-attempt', 'complete', NOW() + INTERVAL '30 minutes'),
			('result-keep-worker', 'worker-delete', 'command-keep-worker', 'pg://result-keep-worker', 'complete', NOW() + INTERVAL '30 minutes')`); err != nil {
		t.Fatal(err)
	}

	if err := pg.DeleteShardsByTask("task-delete"); err != nil {
		t.Fatal(err)
	}
	var shards, attempts, commands, events, results int
	if err := pg.pool.QueryRow(ctx, `SELECT
		(SELECT COUNT(*) FROM shards WHERE task_id = 'task-delete'),
		(SELECT COUNT(*) FROM shard_attempts WHERE attempt_id = 'attempt-delete'),
		(SELECT COUNT(*) FROM agent_commands WHERE command_id = 'command-delete'),
		(SELECT COUNT(*) FROM shard_events WHERE event_id LIKE 'event-delete%'),
		(SELECT COUNT(*) FROM result_sessions WHERE result_id = 'result-delete')`).
		Scan(&shards, &attempts, &commands, &events, &results); err != nil {
		t.Fatal(err)
	}
	if shards != 0 || attempts != 0 || commands != 0 || events != 0 || results != 0 {
		t.Fatalf("cleanup left shards=%d attempts=%d commands=%d events=%d results=%d",
			shards, attempts, commands, events, results)
	}

	var keptShards, keptAttempts, keptCommands, keptEvents, keptResults int
	if err := pg.pool.QueryRow(ctx, `SELECT
		(SELECT COUNT(*) FROM shards WHERE task_id = 'task-keep'),
		(SELECT COUNT(*) FROM shard_attempts WHERE attempt_id = 'attempt-keep'),
		(SELECT COUNT(*) FROM agent_commands WHERE command_id LIKE 'command-keep%'),
		(SELECT COUNT(*) FROM shard_events WHERE event_id LIKE 'event-keep%'),
		(SELECT COUNT(*) FROM result_sessions WHERE result_id LIKE 'result-keep%')`).
		Scan(&keptShards, &keptAttempts, &keptCommands, &keptEvents, &keptResults); err != nil {
		t.Fatal(err)
	}
	if keptShards != 1 || keptAttempts != 1 || keptCommands != 2 || keptEvents != 2 || keptResults != 2 {
		t.Fatalf("cleanup removed unrelated rows: shards=%d attempts=%d commands=%d events=%d results=%d",
			keptShards, keptAttempts, keptCommands, keptEvents, keptResults)
	}
}

func TestPostgresCommandResultReachesSentCommandAndGapSkip(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
TRUNCATE agent_snapshots, result_sessions, worker_event_cursors, shard_events,
         agent_commands, shard_attempts, scheduler_leases, shards, workers CASCADE;
INSERT INTO workers (id, rc_addr, connection_state, last_seen)
VALUES ('worker-term', '', 'connected', NOW()), ('worker-gap', '', 'connected', NOW());
INSERT INTO agent_commands(
command_id, worker_id, command_scope, resource_type, resource_id, command_type,
payload, payload_hash, status, scheduler_epoch
) VALUES (
'command-term', 'worker-term', 'worker', 'worker', 'worker-term', 'ping', '{}', '\x01', 'sent', 1
)`); err != nil {
		t.Fatal(err)
	}

	// The receipt ACK was lost, so the command row still sits at sent when its
	// command_result event arrives. The outcome must apply directly instead of
	// rejecting the event and wedging the worker's cursor behind it.
	result, err := pg.AcceptDurableEvent(ctx, AcceptDurableEventParams{
		WorkerID: "worker-term", AgentEpoch: "epoch-term", DurableSequence: 1,
		EventID: "event-term-1", EventType: "command_result", CommandID: "command-term",
		Payload: json.RawMessage(`{"success":true}`), ReceivedAt: time.Now().UTC(),
	})
	if err != nil || result.CommandState != agentcontract.CommandCompleted || result.LastContiguousSequence != 1 {
		t.Fatalf("sent command result = %#v err=%v, want completed at cursor 1", result, err)
	}
	// A late duplicate result (different outcome) is consumed as history once
	// the command is terminal; it must not error or resurrect the command.
	result, err = pg.AcceptDurableEvent(ctx, AcceptDurableEventParams{
		WorkerID: "worker-term", AgentEpoch: "epoch-term", DurableSequence: 2,
		EventID: "event-term-2", EventType: "command_result", CommandID: "command-term",
		Payload: json.RawMessage(`{"success":false}`), ReceivedAt: time.Now().UTC(),
	})
	if err != nil || result.CommandState != agentcontract.CommandCompleted || result.LastContiguousSequence != 2 {
		t.Fatalf("late duplicate result = %#v err=%v, want consumed with completed unchanged", result, err)
	}

	gapEvent := func(sequence uint64, id string) AcceptDurableEventParams {
		return AcceptDurableEventParams{
			WorkerID: "worker-gap", AgentEpoch: "epoch-gap", DurableSequence: sequence,
			EventID: id, EventType: "config_apply_result",
			Payload:    json.RawMessage(`{"applied":true,"effective_version":"v-gap"}`),
			ReceivedAt: time.Now().UTC(),
		}
	}
	// A young hole stays buffered exactly like out-of-order delivery.
	result, err = pg.AcceptDurableEvent(ctx, gapEvent(3, "event-gap-3"))
	if err != nil || result.GapSkipped || result.LastContiguousSequence != 0 {
		t.Fatalf("young gap = %#v err=%v, want buffered at cursor 0", result, err)
	}
	// Age the buffered row: the Agent replays its outbox every second, so a
	// hole still open after the skip threshold can never close.
	if _, err := pg.pool.Exec(ctx, `
UPDATE shard_events SET received_at = NOW() - interval '1 hour'
WHERE worker_id = 'worker-gap' AND agent_epoch = 'epoch-gap'`); err != nil {
		t.Fatal(err)
	}
	// The next arrival skips the permanently missing sequences 1..2 and
	// applies everything from 3 on.
	result, err = pg.AcceptDurableEvent(ctx, gapEvent(4, "event-gap-4"))
	if err != nil || !result.GapSkipped || result.GapFromSequence != 1 || result.GapToSequence != 2 || result.LastContiguousSequence != 4 {
		t.Fatalf("aged gap = %#v err=%v, want skip 1..2 and cursor 4", result, err)
	}
	// A late arrival of a skipped sequence is consumed as history without
	// rewinding the cursor.
	result, err = pg.AcceptDurableEvent(ctx, gapEvent(1, "event-gap-1"))
	if err != nil || result.Duplicate || result.LastContiguousSequence != 4 {
		t.Fatalf("late skipped event = %#v err=%v, want cursor 4 unchanged", result, err)
	}
}

// The Agent replays its whole unacknowledged outbox every second. When only
// sequence 3 survives Agent-side (1..2 permanently lost), every replay round
// delivers the SAME duplicate row — the gap check must therefore run on the
// duplicate path too, or the buffered row ages silently while the cursor and
// backlog stay wedged forever.
func TestPostgresDuplicateReplayTriggersAgedGapSkip(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
TRUNCATE agent_snapshots, result_sessions, worker_event_cursors, shard_events,
         agent_commands, shard_attempts, scheduler_leases, shards, workers CASCADE;
INSERT INTO workers (id, rc_addr, connection_state, last_seen)
VALUES ('worker-dup', '', 'connected', NOW())`); err != nil {
		t.Fatal(err)
	}

	replay := func() (AcceptDurableEventResult, error) {
		return pg.AcceptDurableEvent(ctx, AcceptDurableEventParams{
			WorkerID: "worker-dup", AgentEpoch: "epoch-dup", DurableSequence: 3,
			EventID: "event-dup-3", EventType: "config_apply_result",
			Payload:    json.RawMessage(`{"applied":true,"effective_version":"v-dup"}`),
			ReceivedAt: time.Now().UTC(),
		})
	}
	// First replay inserts the row behind the unfillable hole 1..2 and buffers.
	result, err := replay()
	if err != nil || result.Duplicate || result.GapSkipped || result.LastContiguousSequence != 0 {
		t.Fatalf("first replay = %#v err=%v, want buffered at cursor 0", result, err)
	}
	// Age the buffered row past the skip threshold.
	if _, err := pg.pool.Exec(ctx, `
UPDATE shard_events SET received_at = NOW() - interval '1 hour'
WHERE worker_id = 'worker-dup' AND agent_epoch = 'epoch-dup'`); err != nil {
		t.Fatal(err)
	}
	// The next replay round delivers the SAME duplicate row; the aged hole
	// must still be skipped so the cursor can advance past it.
	result, err = replay()
	if err != nil || !result.Duplicate || !result.GapSkipped ||
		result.GapFromSequence != 1 || result.GapToSequence != 2 || result.LastContiguousSequence != 3 {
		t.Fatalf("duplicate replay after aging = %#v err=%v, want duplicate + skip 1..2 + cursor 3", result, err)
	}
	// Further replays stay duplicates with nothing left to skip.
	result, err = replay()
	if err != nil || !result.Duplicate || result.GapSkipped || result.LastContiguousSequence != 3 {
		t.Fatalf("settled duplicate replay = %#v err=%v, want duplicate at cursor 3 without new skips", result, err)
	}
}

// Terminal progress must persist the byte/file denominators, not just the
// done counters: the best-effort job_progress write can be lost, so the
// durable finalize (and the reconcile snapshot) are the last chance to
// record total_bytes before the shard reaches a terminal state.
func TestPostgresTerminalEventPersistsTotalBytes(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE agent_snapshots, result_sessions, worker_event_cursors, shard_events,
		         agent_commands, shard_attempts, scheduler_leases,
		         shards, workers, tasks CASCADE`); err != nil {
		t.Fatalf("clean test tables: %v", err)
	}
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO workers (id, rc_addr, last_seen, connection_state, scheduling_state, health_state)
		VALUES ('worker-tb', 'http://worker-tb', NOW(), 'connected', 'enabled', 'healthy');
		INSERT INTO tasks (id, name, source_fs, destination_fs, status, created_at, updated_at)
		VALUES ('task-tb', 'task-tb', 'a:', 'b:', 'running', NOW(), NOW());
		INSERT INTO shards (id, task_id, status, updated_at)
		VALUES ('shard-tb-1', 'task-tb', 'pending', NOW()),
		       ('shard-tb-2', 'task-tb', 'pending', NOW())`); err != nil {
		t.Fatalf("seed total-bytes test rows: %v", err)
	}
	lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: "scheduler", Owner: "server-a", TTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("acquire lease: %v", err)
	}
	assignment := CreateAssignmentAndCommandParams{
		LeaseKey: "scheduler", LeaseOwner: "server-a", SchedulerEpoch: lease.Epoch,
		ShardID: "shard-tb-1", AttemptID: "attempt-tb-1", AttemptNumber: 1,
		WorkerID: "worker-tb", AssignmentVersion: 1,
		CommandID: "command-tb-1", CommandType: "start_copy",
		Payload: json.RawMessage(`{"source":"a:","destination":"b:"}`), PayloadHash: []byte("hash-tb-1"),
		CreatedAt: time.Now().UTC(),
	}
	if err := pg.CreateAssignmentAndCommand(ctx, assignment); err != nil {
		t.Fatalf("create assignment 1: %v", err)
	}
	assignment2 := assignment
	assignment2.ShardID = "shard-tb-2"
	assignment2.AttemptID = "attempt-tb-2"
	assignment2.CommandID = "command-tb-2"
	assignment2.PayloadHash = []byte("hash-tb-2")
	if err := pg.CreateAssignmentAndCommand(ctx, assignment2); err != nil {
		t.Fatalf("create assignment 2: %v", err)
	}

	event := func(attemptID string, sequence uint64, id, eventType, payload string) AcceptDurableEventParams {
		return AcceptDurableEventParams{
			WorkerID: "worker-tb", AgentEpoch: "agent-epoch-1",
			DurableSequence: sequence, EventID: id, EventType: eventType,
			AttemptID: attemptID, AssignmentVersion: 1, SchedulerEpoch: lease.Epoch,
			Payload: json.RawMessage(payload), ReceivedAt: time.Now().UTC(),
		}
	}
	if _, err := pg.AcceptDurableEvent(ctx, event("attempt-tb-1", 1, "event-tb-1", "job_starting", `{"stage":"starting"}`)); err != nil {
		t.Fatalf("starting event: %v", err)
	}
	if _, err := pg.AcceptDurableEvent(ctx, event("attempt-tb-1", 2, "event-tb-2", "job_running", `{"stage":"copying"}`)); err != nil {
		t.Fatalf("running event: %v", err)
	}
	// The terminal durable event carries the full rclone progress sample.
	if _, err := pg.AcceptDurableEvent(ctx, event("attempt-tb-1", 3, "event-tb-3", "job_succeeded",
		`{"progress":{"completed_bytes":123,"total_bytes":1000,"completed_files":3,"total_files":10}}`)); err != nil {
		t.Fatalf("terminal event: %v", err)
	}
	var bytesDone, totalBytes, filesDone, totalFiles int64
	if err := pg.pool.QueryRow(ctx, `
		SELECT bytes_done, total_bytes, files_done, total_files
		FROM shards WHERE id = 'shard-tb-1'`).Scan(&bytesDone, &totalBytes, &filesDone, &totalFiles); err != nil {
		t.Fatalf("read shard 1: %v", err)
	}
	if bytesDone != 123 || totalBytes != 1000 || filesDone != 3 || totalFiles != 10 {
		t.Fatalf("durable terminal progress = %d/%d bytes, %d/%d files", bytesDone, totalBytes, filesDone, totalFiles)
	}

	// The reconcile-snapshot path persists the denominators too, closing the
	// gap when every progress event was lost and only snapshots arrived.
	snap, err := pg.AcceptSnapshot(ctx, AcceptSnapshotParams{
		SnapshotID: "snapshot-tb", WorkerID: "worker-tb", AgentEpoch: "agent-epoch-1",
		RcloneInstanceID: "rclone-tb", Payload: json.RawMessage(`{"attempts":[]}`),
		Attempts: []SnapshotAttempt{{
			AttemptID: "attempt-tb-2", AssignmentVersion: 1, SchedulerEpoch: lease.Epoch,
			State:    agentcontract.ServerAttemptSucceeded,
			Progress: json.RawMessage(`{"completed_bytes":7,"total_bytes":70,"completed_files":1,"total_files":5}`),
		}},
		ReceivedAt: time.Now().UTC(),
	})
	if err != nil || snap.Advanced != 1 {
		t.Fatalf("snapshot result=%+v err=%v", snap, err)
	}
	if err := pg.pool.QueryRow(ctx, `
		SELECT bytes_done, total_bytes, files_done, total_files
		FROM shards WHERE id = 'shard-tb-2'`).Scan(&bytesDone, &totalBytes, &filesDone, &totalFiles); err != nil {
		t.Fatalf("read shard 2: %v", err)
	}
	if bytesDone != 7 || totalBytes != 70 || filesDone != 1 || totalFiles != 5 {
		t.Fatalf("snapshot reconcile progress = %d/%d bytes, %d/%d files", bytesDone, totalBytes, filesDone, totalFiles)
	}
}
