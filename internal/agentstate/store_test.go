package agentstate

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/faultinject"
	"github.com/stretchr/testify/require"
)

func TestUpgradeSchemaChecksUncheckpointedWAL(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	path := filepath.Join(dir, "live.db")
	store, err := Open(path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	require.NoError(t, CheckUpgradeSchema(ctx, path))

	// Copy the stopped process's files without shared memory. The committed
	// schema change is in the WAL and still has to block a binary-only upgrade.
	_, err = store.db.ExecContext(ctx, "INSERT INTO schema_migrations(version,applied_at) VALUES (?,?)",
		schemaVersion+1, formatTime(time.Now()))
	require.NoError(t, err)
	retained := filepath.Join(dir, "retained.db")
	for _, suffix := range []string{"", "-wal"} {
		data, err := os.ReadFile(path + suffix)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(retained+suffix, data, 0600))
	}
	require.NoFileExists(t, retained+"-shm")
	require.ErrorContains(t, CheckUpgradeSchema(ctx, retained), "online Agent upgrade requires SQLite schema")

	missing := filepath.Join(dir, "missing.db")
	require.Error(t, CheckUpgradeSchema(ctx, missing))
	require.NoFileExists(t, missing)
}

func TestCommandReceiptIsIdempotentAndRejectsHashConflict(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	receipt := CommandReceipt{
		CommandID:   "command-1",
		PayloadHash: []byte("hash-a"),
		Payload:     []byte(`{"kind":"start"}`),
	}
	attempt := &Attempt{
		AttemptID:         "attempt-1",
		CommandID:         receipt.CommandID,
		WorkerID:          "worker-1",
		AssignmentVersion: 1,
		SchedulerEpoch:    1,
	}
	result, err := store.ReceiveCommand(ctx, receipt, attempt)
	if err != nil || result.Duplicate {
		t.Fatalf("first ReceiveCommand = %+v, %v", result, err)
	}
	result, err = store.ReceiveCommand(ctx, receipt, attempt)
	if err != nil || !result.Duplicate {
		t.Fatalf("duplicate ReceiveCommand = %+v, %v", result, err)
	}
	receipt.PayloadHash = []byte("hash-b")
	if _, err := store.ReceiveCommand(ctx, receipt, attempt); !errors.Is(err, ErrCommandPayloadConflict) {
		t.Fatalf("payload conflict error = %v", err)
	}
	claimed, err := store.ClaimCommandExecution(ctx, receipt.CommandID)
	if err != nil || !claimed {
		t.Fatalf("claim command = %t, %v", claimed, err)
	}
	claimed, err = store.ClaimCommandExecution(ctx, receipt.CommandID)
	if err != nil || claimed {
		t.Fatalf("duplicate claim command = %t, %v", claimed, err)
	}
	status, err := store.CommandStatus(ctx, receipt.CommandID)
	if err != nil || status != "executing" {
		t.Fatalf("command status = %q, %v", status, err)
	}
}

func TestAttemptStateAndDurableEventCommitTogether(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	receiveAttempt(t, store, "attempt-1", "command-1")
	if err := store.BeginExecution(ctx, ExecutionIntent{
		AttemptID:         "attempt-1",
		CommandID:         "command-1",
		AssignmentVersion: 1,
		SchedulerEpoch:    1,
		RcloneInstanceID:  "rclone-1",
		RcloneGroup:       "attempt-1",
	}); err != nil {
		t.Fatalf("BeginExecution: %v", err)
	}
	if err := store.MarkRunning(ctx, "attempt-1", "rclone-1", 42, time.Time{}); err != nil {
		t.Fatalf("MarkRunning: %v", err)
	}
	sequence, err := store.TransitionAttemptAndEnqueueEvent(ctx, AttemptTransition{
		AttemptID:  "attempt-1",
		To:         agentcontract.AgentAttemptSucceeded,
		Stage:      "completed",
		AgentEpoch: "agent-epoch-1",
		EventID:    "event-1",
		EventType:  "job_succeeded",
		Payload:    []byte(`{"bytes":8192}`),
	})
	if err != nil {
		t.Fatalf("TransitionAttemptAndEnqueueEvent: %v", err)
	}
	if sequence != 1 {
		t.Fatalf("sequence = %d, want 1", sequence)
	}
	attempt, err := store.GetAttempt(ctx, "attempt-1")
	if err != nil {
		t.Fatalf("GetAttempt: %v", err)
	}
	if attempt.State != agentcontract.AgentAttemptSucceeded || attempt.RcloneJobID == nil || *attempt.RcloneJobID != 42 {
		t.Fatalf("unexpected attempt: %+v", attempt)
	}
	events, err := store.ListEventsAfter(ctx, "agent-epoch-1", 0, 10)
	if err != nil {
		t.Fatalf("ListEventsAfter: %v", err)
	}
	if len(events) != 1 || events[0].EventID != "event-1" {
		t.Fatalf("unexpected events: %+v", events)
	}
	if _, err := store.TransitionAttemptAndEnqueueEvent(ctx, AttemptTransition{
		AttemptID: "attempt-1", To: agentcontract.AgentAttemptRunning,
		AgentEpoch: "agent-epoch-1", EventID: "event-2", EventType: "job_running",
	}); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("terminal resurrection error = %v", err)
	}
	events, err = store.ListEventsAfter(ctx, "agent-epoch-1", 0, 10)
	if err != nil || len(events) != 1 {
		t.Fatalf("failed transition wrote an event: len=%d err=%v", len(events), err)
	}
}

// A worker-scope command (diff/inventory/list) has no local task_attempts row
// but still carries a server-assigned attempt_id. Completing it must not fail on
// the event_outbox foreign key, or the command sticks in executing forever and
// the server redelivers it in an endless loop.
func TestCompleteWorkerScopeCommandWithoutLocalAttempt(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	// Receipt with no attempt, exactly like build_diff_inventory.
	if _, err := store.ReceiveCommand(ctx, CommandReceipt{
		CommandID: "command-1", PayloadHash: []byte("hash-1"), Payload: []byte("{}"),
	}, nil); err != nil {
		t.Fatalf("ReceiveCommand: %v", err)
	}
	if _, err := store.ClaimCommandExecution(ctx, "command-1"); err != nil {
		t.Fatalf("ClaimCommandExecution: %v", err)
	}
	committed, err := store.CompleteCommandAndEnqueueEvent(ctx, "command-1", false, DurableEvent{
		AgentEpoch: "agent-epoch-1", EventID: "event-1", EventType: "command_result",
		// Server-assigned attempt_id that never got a local task_attempts row.
		AttemptID: "9cdcdae5-8448-41c2-8dae-0f37447dee4c", Payload: []byte(`{"success":false}`),
	})
	if err != nil {
		t.Fatalf("CompleteCommandAndEnqueueEvent: %v", err)
	}
	if !committed {
		t.Fatalf("command result was not committed")
	}
	events, err := store.ListEventsAfter(ctx, "agent-epoch-1", 0, 10)
	if err != nil {
		t.Fatalf("ListEventsAfter: %v", err)
	}
	if len(events) != 1 || events[0].EventID != "event-1" {
		t.Fatalf("unexpected events: %+v", events)
	}
	// The unresolved attempt_id is dropped from the column (NULL) but preserved in
	// the payload; ListEventsAfter surfaces the column via COALESCE as "".
	if events[0].AttemptID != "" {
		t.Fatalf("attempt_id column = %q, want empty (NULL)", events[0].AttemptID)
	}
}

func TestAckIsScopedToOriginalAgentEpoch(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	for i, epoch := range []string{"epoch-old", "epoch-new"} {
		attemptID := "attempt-" + epoch
		commandID := "command-" + epoch
		receiveAttempt(t, store, attemptID, commandID)
		if err := store.BeginExecution(ctx, ExecutionIntent{
			AttemptID: attemptID, CommandID: commandID, AssignmentVersion: 1,
			SchedulerEpoch: 1, RcloneInstanceID: "rclone", RcloneGroup: attemptID,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := store.TransitionAttemptAndEnqueueEvent(ctx, AttemptTransition{
			AttemptID: attemptID, To: agentcontract.AgentAttemptFailed,
			AgentEpoch: epoch, EventID: "event-" + epoch, EventType: "job_failed",
		}); err != nil {
			t.Fatal(err)
		}
		_ = i
	}
	deleted, err := store.AckEvents(ctx, "epoch-new", 1)
	if err != nil || deleted != 1 {
		t.Fatalf("AckEvents deleted=%d err=%v", deleted, err)
	}
	oldEvents, err := store.ListEventsAfter(ctx, "epoch-old", 0, 10)
	if err != nil || len(oldEvents) != 1 {
		t.Fatalf("old epoch events len=%d err=%v", len(oldEvents), err)
	}
}

func TestFaultBeforeDurableEventCommitRollsBackStateAndEvent(t *testing.T) {
	faults := faultinject.New()
	store := newTestStoreWithOptions(t, WithFaultInjector(faults))
	ctx := context.Background()
	receiveAttempt(t, store, "attempt-1", "command-1")
	if err := store.BeginExecution(ctx, ExecutionIntent{
		AttemptID: "attempt-1", CommandID: "command-1", AssignmentVersion: 1,
		SchedulerEpoch: 1, RcloneInstanceID: "rclone-1", RcloneGroup: "attempt-1",
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkRunning(ctx, "attempt-1", "rclone-1", 7, time.Time{}); err != nil {
		t.Fatal(err)
	}
	faults.Arm(faultinject.AgentDurableEventBeforeCommit, 1, errors.New("simulated fsync failure"))
	_, err := store.TransitionAttemptAndEnqueueEvent(ctx, AttemptTransition{
		AttemptID: "attempt-1", To: agentcontract.AgentAttemptSucceeded,
		AgentEpoch: "epoch-1", EventID: "event-1", EventType: "job_succeeded",
	})
	if !errors.Is(err, faultinject.ErrInjected) {
		t.Fatalf("transition error = %v, want injected fault", err)
	}
	attempt, err := store.GetAttempt(ctx, "attempt-1")
	if err != nil {
		t.Fatal(err)
	}
	if attempt.State != agentcontract.AgentAttemptRunning {
		t.Fatalf("attempt state = %s, want running after rollback", attempt.State)
	}
	events, err := store.ListEventsAfter(ctx, "epoch-1", 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 0 {
		t.Fatalf("rollback left %d durable events", len(events))
	}
}

func TestSchemaVersion(t *testing.T) {
	store := newTestStore(t)
	version, err := store.SchemaVersion(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if version != schemaVersion {
		t.Fatalf("schema version = %d, want %d", version, schemaVersion)
	}
}

func TestResultOutboxTTLAndUsage(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	if _, err := store.ReceiveCommand(ctx, CommandReceipt{CommandID: "result-1", PayloadHash: []byte("hash"), Payload: []byte(`{}`)}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PersistResult(ctx, "result-1", "list", "application/json", []byte(`{"ok":true}`), time.Now().UTC().Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	count, bytes, err := store.ResultUsage(ctx)
	if err != nil || count != 1 || bytes == 0 {
		t.Fatalf("result usage=%d/%d err=%v", count, bytes, err)
	}
	removed, err := store.CleanupExpiredResults(ctx, time.Now().UTC())
	if err != nil || removed != 1 {
		t.Fatalf("expired results removed=%d err=%v", removed, err)
	}
	count, bytes, err = store.ResultUsage(ctx)
	if err != nil || count != 0 || bytes != 0 {
		t.Fatalf("result usage after cleanup=%d/%d err=%v", count, bytes, err)
	}
}

func TestResultCapacityCountsChunksAndOutcomesTogether(t *testing.T) {
	state := newTestStore(t)
	ctx := t.Context()
	receiveAttempt(t, state, "attempt", "start")
	receiveAttempt(t, state, "other-attempt", "other-start")
	_, err := state.PersistResult(ctx, "other-start", "list", "application/json", []byte("list"), time.Time{})
	require.NoError(t, err)
	require.NoError(t, state.FinishAttempt(ctx, AttemptTransition{
		AttemptID: "attempt", To: agentcontract.AgentAttemptFailed, AgentEpoch: "epoch",
		EventID: "outcome", EventType: "job_failed", Payload: []byte("failed"),
	}, CommandCompletion{CommandID: "start", Event: DurableEvent{
		AgentEpoch: "epoch", EventID: "done", EventType: "command_result", Payload: []byte("done"),
	}}, nil, "", nil, []byte("report")))
	count, used, err := state.ResultUsage(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 2, count)
	require.EqualValues(t, 10, used)
	tx, err := state.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, requireResultCapacity(ctx, tx, MaxResultOutboxBytes-int(used)))
	require.ErrorIs(t, requireResultCapacity(ctx, tx, MaxResultOutboxBytes-int(used)+1), ErrResultOutboxFull)
}

func TestDropResultRemovesPendingChunksButKeepsCommandReceipt(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	if _, err := store.ReceiveCommand(ctx, CommandReceipt{
		CommandID: "dropped-result", PayloadHash: []byte("hash"), Payload: []byte(`{}`),
	}, nil); err != nil {
		t.Fatal(err)
	}
	resultID, err := store.PersistResult(ctx, "dropped-result", "list", "application/json", []byte(`{"ok":true}`), time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.DropResult(ctx, resultID); err != nil {
		t.Fatal(err)
	}
	chunks, err := store.ListPendingResultChunks(ctx, 10)
	if err != nil || len(chunks) != 0 {
		t.Fatalf("chunks after drop=%+v err=%v", chunks, err)
	}
	// The command receipt is the dedup ledger; the command itself may simply
	// have been deleted server-side, so the receipt must survive the drop.
	status, err := store.CommandStatus(ctx, "dropped-result")
	if err != nil || status == "" {
		t.Fatalf("command status after drop=%q err=%v", status, err)
	}
	if err := store.DropResult(ctx, resultID); err != nil {
		t.Fatalf("second drop err=%v", err)
	}
}

// The replay round treats the returned slice as "everything I could forward
// this tick", so a limit above the default must actually be honoured: a silent
// reset to the small default parks the remainder for a whole ReplayInterval
// and shows up as a latency step in the callers. That regression is invisible
// to the tests above, which all pass a limit below the default.
func TestListPendingResultChunksHonoursAndCapsTheLimit(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	// The cap plus more than the default, so a batch reset to the default is
	// distinguishable from a full cap-sized batch.
	const results = MaxResultReplayBatch + 44
	for i := 0; i < results; i++ {
		commandID := "batch-command-" + strconv.Itoa(i)
		if _, err := store.ReceiveCommand(ctx, CommandReceipt{
			CommandID: commandID, PayloadHash: []byte("hash"), Payload: []byte(`{}`),
		}, nil); err != nil {
			t.Fatal(err)
		}
		// One small result yields exactly one chunk, so the counts below are
		// unambiguous.
		if _, err := store.PersistResult(ctx, commandID, "stat_path", "application/json",
			[]byte(`{"ok":true}`), time.Time{}); err != nil {
			t.Fatal(err)
		}
	}

	// A limit at the cap is honoured in full, not reset to the default.
	chunks, err := store.ListPendingResultChunks(ctx, MaxResultReplayBatch)
	if err != nil {
		t.Fatalf("ListPendingResultChunks(MaxResultReplayBatch): %v", err)
	}
	if len(chunks) != MaxResultReplayBatch {
		t.Fatalf("chunks with MaxResultReplayBatch=%d, want %d (a short batch means the "+
			"limit was reset to the default instead of honoured)", len(chunks), MaxResultReplayBatch)
	}

	// A caller above the cap is truncated to it, not reset to the default.
	capped, err := store.ListPendingResultChunks(ctx, MaxResultReplayBatch*4)
	if err != nil {
		t.Fatalf("ListPendingResultChunks(over cap): %v", err)
	}
	if len(capped) != MaxResultReplayBatch {
		t.Fatalf("chunks over cap=%d, want exactly MaxResultReplayBatch=%d", len(capped), MaxResultReplayBatch)
	}

	// A non-positive limit falls back to the small default rather than
	// returning everything.
	fallback, err := store.ListPendingResultChunks(ctx, 0)
	if err != nil {
		t.Fatalf("ListPendingResultChunks(0): %v", err)
	}
	if len(fallback) != defaultResultReplayBatch {
		t.Fatalf("chunks with limit=0=%d, want default %d", len(fallback), defaultResultReplayBatch)
	}
}

func TestSchedulerEpochFenceAndEventSummarySurviveAcknowledgement(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	if err := store.ObserveSchedulerEpoch(ctx, 9); err != nil {
		t.Fatal(err)
	}
	if err := store.ObserveSchedulerEpoch(ctx, 8); !errors.Is(err, ErrStaleSchedulerEpoch) {
		t.Fatalf("stale epoch error = %v", err)
	}
	receiveAttempt(t, store, "attempt-summary", "command-summary")
	if err := store.BeginExecution(ctx, ExecutionIntent{
		AttemptID: "attempt-summary", CommandID: "command-summary", AssignmentVersion: 1,
		SchedulerEpoch: 1, RcloneInstanceID: "rclone", RcloneGroup: "attempt-summary",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.TransitionAttemptAndEnqueueEvent(ctx, AttemptTransition{
		AttemptID: "attempt-summary", To: agentcontract.AgentAttemptFailed,
		AgentEpoch: "epoch-summary", EventID: "event-summary", EventType: "job_failed",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AckEvents(ctx, "epoch-summary", 1); err != nil {
		t.Fatal(err)
	}
	last, pending, err := store.EventSummary(ctx, "epoch-summary")
	if err != nil || last != 1 || pending != 0 {
		t.Fatalf("summary last=%d pending=%d err=%v", last, pending, err)
	}
}

func TestResultOutboxChunksResumeAndExpiresAfterFinalAck(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	if _, err := store.ReceiveCommand(ctx, CommandReceipt{
		CommandID: "result-command", PayloadHash: []byte("hash"), Payload: []byte("payload"),
	}, nil); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, defaultResultChunkSize+7)
	for index := range data {
		data[index] = byte(index)
	}
	resultID, err := store.PersistResult(ctx, "result-command", "list", "application/json", data, time.Time{})
	if err != nil || resultID == "" || resultID == "result-command" {
		t.Fatalf("PersistResult id=%q err=%v", resultID, err)
	}
	replayedID, err := store.PersistResult(ctx, "result-command", "list", "application/json", data, time.Time{})
	if err != nil || replayedID != resultID {
		t.Fatalf("replayed PersistResult id=%q, want %q (err=%v)", replayedID, resultID, err)
	}
	chunks, err := store.ListPendingResultChunks(ctx, 10)
	if err != nil || len(chunks) != 2 || chunks[0].ChunkIndex != 0 || chunks[1].ChunkIndex != 1 || !chunks[1].EndOfFile {
		t.Fatalf("initial chunks=%+v err=%v", chunks, err)
	}
	if err := store.AckResult(ctx, resultID, 0); err != nil {
		t.Fatal(err)
	}
	chunks, err = store.ListPendingResultChunks(ctx, 10)
	if err != nil || len(chunks) != 1 || chunks[0].ChunkIndex != 1 {
		t.Fatalf("resumed chunks=%+v err=%v", chunks, err)
	}
	if err := store.AckResult(ctx, resultID, 1); err != nil {
		t.Fatal(err)
	}
	chunks, err = store.ListPendingResultChunks(ctx, 10)
	if err != nil || len(chunks) != 0 {
		t.Fatalf("acked chunks=%+v err=%v", chunks, err)
	}
}

func newTestStore(t *testing.T) *Store {
	return newTestStoreWithOptions(t)
}

func newTestStoreWithOptions(t *testing.T, options ...Option) *Store {
	t.Helper()
	store, err := Open(filepath.Join(t.TempDir(), "agent.db"), options...)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func receiveAttempt(t *testing.T, store *Store, attemptID, commandID string) {
	t.Helper()
	_, err := store.ReceiveCommand(context.Background(), CommandReceipt{
		CommandID: commandID, PayloadHash: []byte("hash-" + commandID), Payload: []byte("{}"),
	}, &Attempt{
		AttemptID: attemptID, CommandID: commandID, WorkerID: "worker-1",
		AssignmentVersion: 1, SchedulerEpoch: 1,
	})
	if err != nil {
		t.Fatalf("ReceiveCommand: %v", err)
	}
}

// task_attempts is never pruned, so a long-lived Worker accumulates every
// attempt it has ever run. Prune terminal attempts once they are old enough to
// be useless for recovery, together with their execution_intents row, because
// the foreign keys are enforced. An attempt whose event is still in the outbox
// is kept however old: that event has not been ACKed, and deleting it would
// lose the result and leave a hole in the durable sequence.
func TestPruneTerminalAttempts(t *testing.T) {
	ctx := context.Background()
	state, err := Open(filepath.Join(t.TempDir(), "agent.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()

	payload := []byte("command-payload")
	hash := sha256.Sum256(payload)
	for _, tc := range []struct {
		id    string
		state string
		age   time.Duration
	}{
		{id: "attempt-old-succeeded", state: "succeeded", age: 48 * time.Hour},
		{id: "attempt-old-failed", state: "failed", age: 48 * time.Hour},
		{id: "attempt-new-succeeded", state: "succeeded", age: time.Hour},
		{id: "attempt-old-running", state: "running", age: 48 * time.Hour},
	} {
		if _, err := state.ReceiveCommand(ctx, CommandReceipt{
			CommandID: "command-" + tc.id, PayloadHash: hash[:], Payload: payload,
		}, &Attempt{
			AttemptID: tc.id, CommandID: "command-" + tc.id, WorkerID: "worker-1",
			AssignmentVersion: 1, SchedulerEpoch: 1, RcloneInstanceID: "rclone-1",
		}); err != nil {
			t.Fatal(err)
		}
		// Drive the row to its state and backdate updated_at, which is the
		// column the pruner ages on.
		if _, err := state.db.ExecContext(ctx,
			"UPDATE task_attempts SET state = ?, updated_at = ? WHERE attempt_id = ?",
			tc.state, formatTime(time.Now().UTC().Add(-tc.age)), tc.id); err != nil {
			t.Fatal(err)
		}
	}
	// An unACKed terminal event pins its attempt.
	if _, err := state.db.ExecContext(ctx, `
		INSERT INTO event_outbox(agent_epoch, durable_sequence, event_id, attempt_id, event_type, payload, created_at)
		VALUES ('epoch-1', 1, 'event-1', 'attempt-old-failed', 'job_failed', '{}', ?)`,
		formatTime(time.Now().UTC())); err != nil {
		t.Fatal(err)
	}
	// A referencing row that must be removed with its attempt.
	if _, err := state.db.ExecContext(ctx, `
		INSERT INTO execution_intents(attempt_id, command_id, assignment_version, scheduler_epoch,
			rclone_instance_id, rclone_group, state, created_at, updated_at)
		VALUES ('attempt-old-succeeded', 'command-attempt-old-succeeded', 1, 1,
			'rclone-1', 'attempt-old-succeeded', 'running', ?, ?)`,
		formatTime(time.Now().UTC()), formatTime(time.Now().UTC())); err != nil {
		t.Fatal(err)
	}

	removed, err := state.PruneTerminalAttempts(ctx, time.Now().UTC(), 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if removed != 1 {
		t.Fatalf("removed = %d, want 1 (only the old terminal attempt with no pending event)", removed)
	}

	var remaining []string
	rows, err := state.db.QueryContext(ctx, "SELECT attempt_id FROM task_attempts ORDER BY attempt_id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		remaining = append(remaining, id)
	}
	want := []string{"attempt-new-succeeded", "attempt-old-failed", "attempt-old-running"}
	if len(remaining) != len(want) {
		t.Fatalf("remaining attempts = %v, want %v", remaining, want)
	}
	for i := range want {
		if remaining[i] != want[i] {
			t.Fatalf("remaining attempts = %v, want %v", remaining, want)
		}
	}
	for table, wantCount := range map[string]int{"event_outbox": 1, "execution_intents": 0} {
		var count int
		if err := state.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != wantCount {
			t.Fatalf("%s holds %d rows, want %d", table, count, wantCount)
		}
	}
}
