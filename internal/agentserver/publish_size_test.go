package agentserver

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

func newTestSession() *session {
	return &session{
		workerID: "worker-1", agentEpoch: "epoch-1",
		outbound: make(chan *agentv1.Envelope, 4),
		close:    make(chan struct{}),
	}
}

// A command whose encoded envelope exceeds the transport limit must be refused
// before it reaches the send loop. Previously the stream.Send error propagated
// out of Connect and ended the session, so the Agent reconnected, delivery
// handed back the same oversized command, and the Worker never recovered.
func TestPublishRefusesOversizedCommand(t *testing.T) {
	s := &Server{}
	current := newTestSession()

	// 400,000 paths of ~12 bytes is the production shape: ~6 MB once encoded.
	paths := make([]string, 400_000)
	for i := range paths {
		paths[i] = fmt.Sprintf("a/%06d.mp4", i)
	}
	command := &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_ATTEMPT,
		Action: &agentv1.Command_StartCopy{StartCopy: &agentv1.StartCopy{Paths: paths}},
	}

	err := s.publish(context.Background(), current, "command-1", "start_copy", command)
	if !errors.Is(err, errCommandTooLarge) {
		t.Fatalf("err = %v, want errCommandTooLarge", err)
	}
	// The command must not have been queued: a queued envelope would still
	// blow up stream.Send and take the session with it.
	select {
	case envelope := <-current.outbound:
		t.Fatalf("oversized command was queued (%d bytes)", len(envelope.String()))
	default:
	}
}

// A command that fits must still be delivered — the guard must not become a
// blanket refusal.
func TestPublishAcceptsCommandWithinLimit(t *testing.T) {
	s := &Server{}
	current := newTestSession()

	command := &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_ATTEMPT,
		Action: &agentv1.Command_StartCopy{StartCopy: &agentv1.StartCopy{Paths: []string{"a.txt", "b.txt"}}},
	}
	if err := s.publish(context.Background(), current, "command-2", "start_copy", command); err != nil {
		t.Fatalf("publish: %v", err)
	}
	select {
	case envelope := <-current.outbound:
		if envelope.GetCommand() == nil {
			t.Fatal("queued envelope carries no command")
		}
	default:
		t.Fatal("command was not queued")
	}
}

func TestDescribeCommandFallsBackToActionType(t *testing.T) {
	command := &agentv1.Command{Action: &agentv1.Command_StartCopy{StartCopy: &agentv1.StartCopy{}}}
	if got := describeCommand(command, "start_copy"); got != "start_copy" {
		t.Fatalf("describeCommand with explicit type = %q", got)
	}
	if got := describeCommand(command, ""); !strings.Contains(got, "StartCopy") {
		t.Fatalf("describeCommand without type = %q, want the action type", got)
	}
	if got := describeCommand(nil, ""); got != "unknown" {
		t.Fatalf("describeCommand(nil) = %q, want unknown", got)
	}
}
