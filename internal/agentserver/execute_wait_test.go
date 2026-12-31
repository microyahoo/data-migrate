package agentserver

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/store"
)

// A terminal receipt ACK can reach the Server before the Agent's sequenced
// command_result event (see store.GetAgentCommandOutcome). Execute must keep
// polling through that window and return the Agent's real error, not the
// placeholder that a premature read would produce.
func TestExecuteWaitsThroughTerminalACKForResultEvent(t *testing.T) {
	const detail = `source "/mnt/data/obj.bin": is a file not a directory`
	uow := &fakeUOW{agentOutcomes: []store.AgentCommandOutcome{
		{Status: agentcontract.CommandFailed, AwaitingResultEvent: true},
		{Status: agentcontract.CommandFailed, AwaitingResultEvent: true},
		{Status: agentcontract.CommandFailed, Complete: true,
			LastError: json.RawMessage(`{"technical_message":"` + detail + `"}`)},
	}}
	control, err := New(uow, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	control.ActivateLease(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 9})

	_, err = control.Execute(context.Background(), "worker-1", "worker", "list_top_level", &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_Ping{Ping: &agentv1.Ping{}},
	})
	if err == nil || !strings.Contains(err.Error(), detail) {
		t.Fatalf("err = %v, want the Agent's detail", err)
	}
	uow.mu.Lock()
	reads := uow.outcomeReads
	uow.mu.Unlock()
	if reads < 3 {
		t.Fatalf("outcome reads = %d, want >= 3 (Execute must poll through AwaitingResultEvent)", reads)
	}
}

// When the caller's own deadline ends while the result event is still queued,
// Execute reports the context error instead of inventing an Agent failure.
func TestExecuteDeadlineWhileAwaitingResultEvent(t *testing.T) {
	uow := &fakeUOW{agentOutcome: store.AgentCommandOutcome{
		Status: agentcontract.CommandCompleted, AwaitingResultEvent: true,
	}}
	control, err := New(uow, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	control.ActivateLease(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 9})

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err = control.Execute(ctx, "worker-1", "worker", "list_top_level", &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_Ping{Ping: &agentv1.Ping{}},
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context deadline exceeded", err)
	}
}

// The poll cadence must stay fast while the Agent still owes a terminal state
// and back off while a terminal command waits for its queued result event:
// that wait can last up to store.commandResultEventWait, and 100ms polling
// across it would multiply database traffic exactly when the outbox is backed
// up.
func TestNextCommandPollInterval(t *testing.T) {
	if got := nextCommandPollInterval(commandPollMax, false); got != commandPollInitial {
		t.Fatalf("not awaiting: %s, want %s", got, commandPollInitial)
	}
	current := commandPollInitial
	for _, want := range []time.Duration{
		200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond,
		time.Second, time.Second,
	} {
		current = nextCommandPollInterval(current, true)
		if current != want {
			t.Fatalf("awaiting backoff = %s, want %s", current, want)
		}
	}
}

// A wait that expires must not be reported as a resolution. The Agent did
// produce a result; it is (most likely) still queued, so the log says the
// outcome is unknown and the returned error says the event never arrived
// within the window.
func TestExecuteReportsWaitExpiryAsUnknown(t *testing.T) {
	core, observed := observer.New(zapcore.DebugLevel)
	// Build the payload with the production builder so a wording change cannot
	// leave this test asserting stale text.
	waitExpired := agentcontract.CommandResultEventWaitExpired("cmd-wait-expired")
	var payload struct {
		TechnicalMessage string `json:"technical_message"`
	}
	if err := json.Unmarshal(waitExpired, &payload); err != nil {
		t.Fatal(err)
	}
	uow := &fakeUOW{agentOutcome: store.AgentCommandOutcome{
		Status:             agentcontract.CommandFailed,
		Complete:           true,
		ResultEventMissing: true,
		LastError:          waitExpired,
	}}
	control, err := New(uow, store.NewMemory(), WithLogger(zap.New(core)))
	if err != nil {
		t.Fatal(err)
	}
	control.ActivateLease(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 9})

	_, err = control.Execute(context.Background(), "worker-1", "worker", "list_top_level", &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_Ping{Ping: &agentv1.Ping{}},
	})
	if err == nil || !strings.Contains(err.Error(), payload.TechnicalMessage) {
		t.Fatalf("err = %v, want the wait-expiry text", err)
	}
	if got := observed.FilterMessage("agentserver: Agent command closed without its result event; the outcome is unknown").Len(); got != 1 {
		t.Fatalf("give-up warnings = %d, want 1", got)
	}
	if got := observed.FilterMessage("agentserver: Agent command outcome resolved after waiting for its result event").Len(); got != 0 {
		t.Fatalf("a timeout must not be logged as a resolution: %d entries", got)
	}
}
