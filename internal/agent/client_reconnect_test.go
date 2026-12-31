package agent

import (
	"context"
	"net"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentserver"
	"github.com/microyahoo/dataflux/internal/agentstate"
	"github.com/microyahoo/dataflux/internal/logging/loggingtest"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestReconnectBackoffResetsAfterSuccessfulHandshake(t *testing.T) {
	window, next := reconnectWindow(10*time.Second, time.Second, 10*time.Second, true)
	if window != time.Second || next != 2*time.Second {
		t.Fatalf("reset reconnect window=%s next=%s", window, next)
	}
	window, next = reconnectWindow(4*time.Second, time.Second, 10*time.Second, false)
	if window != 4*time.Second || next != 8*time.Second {
		t.Fatalf("failed reconnect window=%s next=%s", window, next)
	}
}

func TestClientLogsSentHeartbeatSummary(t *testing.T) {
	logger, observed := loggingtest.New(t)
	client := &Client{cfg: ClientConfig{WorkerID: "worker-1", Logger: logger}, lg: logger}
	client.logSentEnvelope(context.Background(), &agentv1.Envelope{Payload: &agentv1.Envelope_Event{Event: &agentv1.Event{
		Body: &agentv1.Event_HealthEvent{HealthEvent: &agentv1.HealthEvent{
			SchedulingState: "enabled",
			StateSummary: &agentv1.AgentStateSummary{
				PendingDurableEvents: 3, EffectiveConfigVersion: "v2", PendingConfigVersion: "v3",
			},
		}},
	}}})
	entries := observed.FilterMessage("agent heartbeat sent").All()
	if len(entries) != 1 {
		t.Fatalf("heartbeat log entries = %d, want 1: %v", len(entries), observed.All())
	}
	fields := entries[0].ContextMap()
	for key, want := range map[string]any{
		"worker_id":                "worker-1",
		"scheduling_state":         "enabled",
		"pending_events":           uint64(3),
		"effective_config_version": "v2",
		"pending_config_version":   "v3",
	} {
		if fields[key] != want {
			t.Fatalf("heartbeat log field %s = %v, want %v: %v", key, fields[key], want, fields)
		}
	}
}

// TestClientRebuildsConnAfterRepeatedHandshakeFailures reproduces the
// production failure where an ingress answers new streams with 404
// text/plain: the HTTP/2 transport itself stays healthy, so gRPC keeps
// reusing the pinned connection and every retry fails the same way forever.
// The bad backend here is a healthy gRPC server that does not register the
// agent control service — streams fail with Unimplemented while the
// transport remains perfectly reusable, the same "stuck" shape.
// After RebuildAfterFailures consecutive handshake failures the client must
// discard the ClientConn; the fresh dial then lands on the good backend and
// the agent recovers without a restart.
func TestClientRebuildsConnAfterRepeatedHandshakeFailures(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	badListener := bufconn.Listen(1024 * 1024)
	badServer := grpc.NewServer() // registers nothing: stream-level failure, healthy transport
	go func() { _ = badServer.Serve(badListener) }()
	t.Cleanup(badServer.Stop)

	uow := &integrationUOW{}
	control, err := agentserver.New(uow, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(1)
	goodListener := bufconn.Listen(1024 * 1024)
	goodServer := grpc.NewServer()
	agentv1.RegisterAgentControlServiceServer(goodServer, control)
	go func() { _ = goodServer.Serve(goodListener) }()
	t.Cleanup(goodServer.Stop)

	state, err := agentstate.Open(filepath.Join(t.TempDir(), "agent.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	rclone := &fakeRclone{finished: true, success: true}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-rebuild", AgentEpoch: "agent-rebuild", RcloneInstanceID: "rclone-rebuild", PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	var dials atomic.Int32
	logger, observed := loggingtest.New(t)
	client, err := NewClient(ClientConfig{
		ServerAddress: "passthrough:///bufnet", WorkerID: "worker-rebuild", AgentEpoch: "agent-rebuild",
		RcloneInstanceID: "rclone-rebuild", Region: "idc", ReplayInterval: 5 * time.Millisecond,
		ReconnectInitial: 5 * time.Millisecond, ReconnectMax: 20 * time.Millisecond,
		RebuildAfterFailures: 2,
		Logger:               logger,
		DialOptions: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
				// The first dial lands on the bad route (pinned-connection
				// failure); every later dial reaches the good backend, which
				// only happens once the ClientConn has been rebuilt.
				if dials.Add(1) <= 1 {
					return badListener.Dial()
				}
				return goodListener.Dial()
			}),
		},
	}, state, executor)
	if err != nil {
		t.Fatal(err)
	}

	clientDone := make(chan error, 1)
	go func() { clientDone <- client.Run(ctx) }()

	deadline := time.Now().Add(5 * time.Second)
	for !client.Connected() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !client.Connected() {
		t.Fatalf("client never recovered after connection rebuild; dials=%d\n%v", dials.Load(), observed.All())
	}
	if len(observed.FilterMessage("agent control connection rebuilt; forcing a fresh connection").All()) == 0 {
		t.Fatalf("expected a connection rebuild log entry; dials=%d\n%v", dials.Load(), observed.All())
	}
	if got := dials.Load(); got < 2 {
		t.Fatalf("expected at least 2 dials (initial + rebuild), got %d", got)
	}
	cancel()
	select {
	case <-clientDone:
	case <-time.After(2 * time.Second):
		t.Fatal("client Run did not return after cancel")
	}
}

type resultStreamUnavailableServer struct {
	*agentserver.Server
}

func (*resultStreamUnavailableServer) ResultStream(agentv1.AgentControlService_ResultStreamServer) error {
	return status.Error(codes.Unavailable, "result stream is temporarily unavailable")
}

func TestClientKeepsControlSessionWhenResultStreamIsUnavailable(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	uow := &integrationUOW{}
	control, err := agentserver.New(uow, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(1)
	listener := bufconn.Listen(1024 * 1024)
	grpcServer := grpc.NewServer()
	agentv1.RegisterAgentControlServiceServer(grpcServer, &resultStreamUnavailableServer{Server: control})
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)

	state, err := agentstate.Open(filepath.Join(t.TempDir(), "agent.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	executor, err := NewExecutor(ctx, state, &fakeRclone{finished: true, success: true}, ExecutorConfig{
		WorkerID: "worker-result-fallback", AgentEpoch: "agent-result-fallback", RcloneInstanceID: "rclone-result-fallback", PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(ClientConfig{
		ServerAddress: "passthrough:///bufnet", WorkerID: "worker-result-fallback", AgentEpoch: "agent-result-fallback",
		RcloneInstanceID: "rclone-result-fallback", Region: "idc", Capabilities: SupportedCapabilities(),
		ReconnectInitial: 5 * time.Millisecond, ReconnectMax: 20 * time.Millisecond,
		DialOptions: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		},
	}, state, executor)
	if err != nil {
		t.Fatal(err)
	}

	clientDone := make(chan error, 1)
	go func() { clientDone <- client.Run(ctx) }()
	deadline := time.Now().Add(2 * time.Second)
	for !client.Connected() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !client.Connected() {
		t.Fatal("client did not establish the control session")
	}
	time.Sleep(100 * time.Millisecond)
	if !client.Connected() {
		t.Fatal("client tore down the control session when ResultStream was unavailable")
	}

	cancel()
	select {
	case err := <-clientDone:
		if err != nil {
			t.Fatalf("Agent client stopped with error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Agent client did not stop after cancel")
	}
}
