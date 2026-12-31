package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/agentcontract"
)

// The terminal receipt ACK and the sequenced command_result event are two
// different messages on two different paths. The ACK is an unsequenced reply on
// the control stream; the event goes through the Agent's SQLite outbox and
// waits behind its durable sequence, so a backed-up outbox delays it while the
// ACK goes straight through.
//
// A command row can therefore say "failed" while its error detail is still
// queued. The reader must not turn that window into an outcome: only the
// command_result event (or the command deadline) closes a command for its
// caller. This test pins that rule down.
//
// Timeline reproduced from the 2026-11-25 incident (command c560a9f2):
//
//	19:39:36.944  Server creates the command (pending)
//	19:39:54      GetAgentCommandOutcome: status=failed, last_error NULL
//	              (the old 5s grace produced "error details were not delivered";
//	               the scan could no longer recognise a single-file source)
//	19:40:06.845  command_result seq=1875 applied, last_error written
//
// The ACK carried the terminal state; the event carried the truth, 12s later.
func TestPostgresCommandOutcomeWaitsForResultEvent(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	const workerID = "outcome-race-worker"

	if _, err := pg.pool.Exec(ctx, `INSERT INTO workers (id, rc_addr, last_seen) VALUES ($1, '', NOW())`, workerID); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(ctx, `DELETE FROM shard_events WHERE worker_id=$1`, workerID)
		_, _ = pg.pool.Exec(ctx, `DELETE FROM worker_event_cursors WHERE worker_id=$1`, workerID)
		_, _ = pg.pool.Exec(ctx, `DELETE FROM agent_commands WHERE worker_id=$1`, workerID)
		_, _ = pg.pool.Exec(ctx, `DELETE FROM workers WHERE id=$1`, workerID)
	})

	insertCommand := func(t *testing.T, commandID, status, expiresAt string) {
		t.Helper()
		if _, err := pg.pool.Exec(ctx, `
			INSERT INTO agent_commands (command_id, worker_id, command_scope, resource_type,
			 scheduler_epoch, command_type, payload, payload_hash, status, expires_at)
			VALUES ($1, $2, 'worker', 'worker', 1, 'list_top_level', '{}', decode('01','hex'), $3, `+expiresAt+`)`,
			commandID, workerID, status); err != nil {
			t.Fatal(err)
		}
	}
	// terminalACK reproduces the receipt ACK overtaking the durable event: the
	// Agent reports its persisted terminal state and the Server advances the
	// row without any error detail.
	terminalACK := func(t *testing.T, commandID string, to agentcontract.CommandState) {
		t.Helper()
		if err := pg.AdvanceCommandFromReconciliation(ctx, AdvanceCommandParams{
			CommandID: commandID, From: agentcontract.CommandAcked, To: to, UpdatedAt: time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Durable sequences are per (worker, agent epoch) and must stay contiguous,
	// so every event in this test takes the next one.
	var sequence uint64
	acceptEvent := func(t *testing.T, commandID, eventID string, payload string) {
		t.Helper()
		sequence++
		if _, err := pg.AcceptDurableEvent(ctx, AcceptDurableEventParams{
			WorkerID: workerID, AgentEpoch: "epoch", DurableSequence: sequence, EventID: eventID,
			EventType: "command_result", CommandID: commandID, SchedulerEpoch: 1, Payload: json.RawMessage(payload),
		}); err != nil {
			t.Fatal(err)
		}
	}
	outcome := func(t *testing.T, commandID string) AgentCommandOutcome {
		t.Helper()
		out, err := pg.GetAgentCommandOutcome(ctx, commandID)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}

	t.Run("failed terminal ACK waits past the old 5s grace", func(t *testing.T) {
		const commandID = "race-failed-waits"
		insertCommand(t, commandID, "acked", "NOW() + interval '1 day'")
		terminalACK(t, commandID, agentcontract.CommandFailed)
		// The 5s grace this test used to rely on: even long after it, the
		// command is not complete because the Agent's event is still queued.
		if _, err := pg.pool.Exec(ctx, `UPDATE agent_commands SET updated_at = NOW() - interval '6 seconds' WHERE command_id=$1`, commandID); err != nil {
			t.Fatal(err)
		}
		out := outcome(t, commandID)
		if out.Complete {
			t.Fatalf("terminal ACK alone must not complete a command: %+v", out)
		}
		if out.Status != agentcontract.CommandFailed {
			t.Fatalf("status = %q, want failed", out.Status)
		}
	})

	t.Run("failed command completes when the event arrives", func(t *testing.T) {
		const commandID = "race-failed-event"
		insertCommand(t, commandID, "acked", "NOW() + interval '1 day'")
		terminalACK(t, commandID, agentcontract.CommandFailed)
		if out := outcome(t, commandID); out.Complete {
			t.Fatalf("premature completion: %+v", out)
		}
		// The signal the scan matches on must survive verbatim: it is what
		// routes a single-file source to the file_list plan.
		acceptEvent(t, commandID, "race-failed-event-1",
			`{"success":false,"error":{"code":"ERROR_CODE_RCLONE_UNAVAILABLE","stage":"list_top_level","technical_message":"source \"/mnt/data/obj.bin\": is a file not a directory"}}`)
		out := outcome(t, commandID)
		if !out.Complete || !strings.Contains(string(out.LastError), "is a file not a directory") {
			t.Fatalf("event detail not surfaced: %+v", out)
		}
	})

	t.Run("failed event without detail completes immediately", func(t *testing.T) {
		const commandID = "race-failed-no-detail"
		insertCommand(t, commandID, "acked", "NOW() + interval '1 day'")
		acceptEvent(t, commandID, "race-failed-no-detail-1", `{"success":false}`)
		out := outcome(t, commandID)
		if !out.Complete {
			t.Fatalf("an applied event is an outcome even without detail: %+v", out)
		}
		if out.ResultEventMissing {
			t.Fatalf("the event was received, so nothing is missing: %+v", out)
		}
		if !strings.Contains(string(out.LastError), agentcontract.ReasonCommandErrorDetailMissing) {
			t.Fatalf("fallback must stay actionable: %s", out.LastError)
		}
	})

	t.Run("completed terminal ACK waits for the result event", func(t *testing.T) {
		const commandID = "race-completed-waits"
		insertCommand(t, commandID, "acked", "NOW() + interval '1 day'")
		terminalACK(t, commandID, agentcontract.CommandCompleted)
		// An empty success here would let a caller plan from a zero-value
		// result (e.g. an empty directory listing).
		if out := outcome(t, commandID); out.Complete {
			t.Fatalf("completed ACK alone must not complete a command: %+v", out)
		}
		acceptEvent(t, commandID, "race-completed-waits-1", `{"success":true}`)
		out := outcome(t, commandID)
		if !out.Complete || out.Status != agentcontract.CommandCompleted {
			t.Fatalf("after event: %+v", out)
		}
	})

	t.Run("failed terminal ACK gives up after the result event wait", func(t *testing.T) {
		const commandID = "race-failed-wait-bound"
		insertCommand(t, commandID, "acked", "NOW() + interval '1 day'")
		terminalACK(t, commandID, agentcontract.CommandFailed)
		// Past commandResultEventWait (60s) since the terminal write: the event
		// can no longer arrive within any plausible backlog, so the reader must
		// stop waiting even though the caller's own budget is much longer.
		if _, err := pg.pool.Exec(ctx, `UPDATE agent_commands SET updated_at = NOW() - interval '61 seconds' WHERE command_id=$1`, commandID); err != nil {
			t.Fatal(err)
		}
		out := outcome(t, commandID)
		if !out.Complete || !out.ResultEventMissing {
			t.Fatalf("the wait bound must close the command as unknown: %+v", out)
		}
		if !strings.Contains(string(out.LastError), agentcontract.ReasonCommandResultEventWaitExpired) {
			t.Fatalf("a late event is not a lost detail: %s", out.LastError)
		}
	})

	t.Run("reconciliation reason does not complete a waiting command", func(t *testing.T) {
		// The reader must key on closed_by, not on "last_error is non-empty":
		// a future reconciliation that records a reason while the Agent's
		// event is still queued must keep waiting, or the single-file signal is
		// lost again.
		const commandID = "race-reconciliation-reason"
		insertCommand(t, commandID, "acked", "NOW() + interval '1 hour'")
		if err := pg.AdvanceCommandFromReconciliation(ctx, AdvanceCommandParams{
			CommandID: commandID, From: agentcontract.CommandAcked, To: agentcontract.CommandFailed,
			Reason: "primary changed", UpdatedAt: time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}
		out := outcome(t, commandID)
		if out.Complete || !out.AwaitingResultEvent {
			t.Fatalf("a reason without the event must not be an outcome: %+v", out)
		}
	})

	t.Run("failed command past its deadline fails without detail", func(t *testing.T) {
		const commandID = "race-failed-deadline"
		insertCommand(t, commandID, "acked", "NOW() + interval '1 hour'")
		terminalACK(t, commandID, agentcontract.CommandFailed)
		if _, err := pg.pool.Exec(ctx, `UPDATE agent_commands SET expires_at = NOW() - interval '1 second' WHERE command_id=$1`, commandID); err != nil {
			t.Fatal(err)
		}
		out := outcome(t, commandID)
		if !out.Complete || !out.ResultEventMissing {
			t.Fatalf("deadline must close the command as unknown: %+v", out)
		}
		if !strings.Contains(string(out.LastError), agentcontract.ReasonCommandResultEventWaitExpired) {
			t.Fatalf("deadline fallback must not claim a lost detail: %s", out.LastError)
		}
		if !strings.Contains(string(out.LastError), commandID) {
			t.Fatalf("fallback must name the command: %s", out.LastError)
		}
	})

	t.Run("completed command past its deadline reports a lost result", func(t *testing.T) {
		const commandID = "race-completed-deadline"
		insertCommand(t, commandID, "acked", "NOW() + interval '1 hour'")
		terminalACK(t, commandID, agentcontract.CommandCompleted)
		if _, err := pg.pool.Exec(ctx, `UPDATE agent_commands SET expires_at = NOW() - interval '1 second' WHERE command_id=$1`, commandID); err != nil {
			t.Fatal(err)
		}
		out := outcome(t, commandID)
		if !out.Complete || out.Status != agentcontract.CommandFailed {
			t.Fatalf("lost result must fail the command: %+v", out)
		}
		if !strings.Contains(string(out.LastError), "ERROR_CODE_RESULT_LOST") || !out.ResultEventMissing {
			t.Fatalf("lost result must be explicit: %+v", out)
		}
	})

	t.Run("non-terminal command is not waiting", func(t *testing.T) {
		const commandID = "race-executing"
		insertCommand(t, commandID, "executing", "NOW() + interval '1 hour'")
		out := outcome(t, commandID)
		if out.Complete || out.AwaitingResultEvent {
			t.Fatalf("a non-terminal command has no wait state: %+v", out)
		}
		if out.Status != agentcontract.CommandExecuting {
			t.Fatalf("status = %q, want executing", out.Status)
		}
	})

	t.Run("result event lookup is per command", func(t *testing.T) {
		// Two commands on the same worker: one has its event, the other does
		// not. A worker-wide lookup would complete both.
		const withEventID, withoutEventID = "race-isolated-with-event", "race-isolated-without-event"
		insertCommand(t, withEventID, "acked", "NOW() + interval '1 hour'")
		insertCommand(t, withoutEventID, "acked", "NOW() + interval '1 hour'")
		terminalACK(t, withEventID, agentcontract.CommandFailed)
		terminalACK(t, withoutEventID, agentcontract.CommandFailed)
		acceptEvent(t, withEventID, "race-isolated-1",
			`{"success":false,"error":{"technical_message":"source \"/mnt/data/a.bin\": is a file not a directory"}}`)

		if out := outcome(t, withEventID); !out.Complete || !strings.Contains(string(out.LastError), "is a file not a directory") {
			t.Fatalf("command with its event must complete: %+v", out)
		}
		if out := outcome(t, withoutEventID); out.Complete {
			t.Fatalf("sibling command must still wait: %+v", out)
		}
	})

	t.Run("server-side undeliverable failure is immediate", func(t *testing.T) {
		const commandID = "race-undeliverable"
		insertCommand(t, commandID, "sent", "NOW() + interval '1 hour'")
		// The Server can close a command it never sent (oversized payload). It
		// writes the detail itself, so there is no event to wait for.
		detail := json.RawMessage(`{"reason":"command_too_large","user_message":"command exceeds the Agent envelope limit"}`)
		if _, err := pg.FailUndeliverableCommand(ctx, FailUndeliverableCommandParams{
			CommandID: commandID, WorkerID: workerID, ErrorDetail: detail, UpdatedAt: time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}
		out := outcome(t, commandID)
		if !out.Complete || !strings.Contains(string(out.LastError), "command_too_large") {
			t.Fatalf("server-side failure must not wait for an event: %+v", out)
		}
		var closedBy string
		if err := pg.pool.QueryRow(ctx, `SELECT closed_by FROM agent_commands WHERE command_id=$1`, commandID).Scan(&closedBy); err != nil {
			t.Fatal(err)
		}
		if closedBy != "server" {
			t.Fatalf("closed_by = %q, want server", closedBy)
		}
	})
}
