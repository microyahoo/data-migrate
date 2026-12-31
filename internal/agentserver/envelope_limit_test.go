package agentserver

import (
	"context"
	"fmt"
	"testing"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

// The gRPC options, the ServerHello advertisement and the publish-time size
// check must agree on one limit. They used to be three separate 4 MiB literals,
// so a deployment that raised one would have left the others behind — and a
// command sized between the two values would reach stream.Send and tear down
// the session, which is exactly the failure this limit is meant to prevent.
func TestEnvelopeLimitDefaultsAndOverrides(t *testing.T) {
	s := &Server{}
	if got := s.MaxEnvelopeBytes(); got != DefaultMaxEnvelopeBytes {
		t.Fatalf("default = %d, want %d", got, DefaultMaxEnvelopeBytes)
	}

	s.SetMaxEnvelopeBytes(8 << 20)
	if got := s.MaxEnvelopeBytes(); got != 8<<20 {
		t.Fatalf("override = %d, want %d", got, 8<<20)
	}

	// A non-positive override must not disable the limit.
	s.SetMaxEnvelopeBytes(0)
	if got := s.MaxEnvelopeBytes(); got != 8<<20 {
		t.Fatalf("zero override changed the limit to %d", got)
	}
}

// ServerHello must advertise exactly what publish enforces. An Agent that
// believes a different limit would shape its own messages against a number the
// Server does not use.
func TestServerHelloAdvertisesEffectiveLimit(t *testing.T) {
	s := &Server{}
	s.SetMaxEnvelopeBytes(2 << 20)

	hello := serverHelloEnvelope("worker-1", "epoch-1", "connection-1", 1, nil, s.MaxEnvelopeBytes())
	if got := hello.GetServerHello().GetMaxEnvelopeBytes(); got != uint64(s.MaxEnvelopeBytes()) {
		t.Fatalf("hello advertises %d, publish enforces %d", got, s.MaxEnvelopeBytes())
	}
}

// A deployment that raises the limit must actually accept the larger command:
// the guard has to read the configured value, not a fixed constant.
func TestPublishHonoursRaisedLimit(t *testing.T) {
	// Just over the default limit, comfortably under the raised one.
	paths := make([]string, 400_000)
	for i := range paths {
		paths[i] = fmt.Sprintf("a/%06d.mp4", i)
	}
	command := &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_ATTEMPT,
		Action: &agentv1.Command_StartCopy{StartCopy: &agentv1.StartCopy{Paths: paths}},
	}

	strict := &Server{}
	if err := strict.publish(context.Background(), newTestSession(), "c1", "start_copy", command); err == nil {
		t.Fatal("default limit accepted a command it should refuse")
	}

	relaxed := &Server{}
	relaxed.SetMaxEnvelopeBytes(16 << 20)
	if err := relaxed.publish(context.Background(), newTestSession(), "c2", "start_copy", command); err != nil {
		t.Fatalf("raised limit still refused the command: %v", err)
	}
}
