package agent

import (
	"context"
	"net"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentstate"
	"github.com/microyahoo/dataflux/internal/logging/loggingtest"
)

// sendStallGate blocks the first post-handshake Send of the first control
// stream, the way a Send stuck on HTTP/2 flow control never returns. Exactly
// one message is stalled across the whole test, so the reconnected session can
// make progress.
type sendStallGate struct {
	sends   atomic.Int32
	enabled atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func newSendStallGate() *sendStallGate {
	gate := &sendStallGate{entered: make(chan struct{}), release: make(chan struct{})}
	gate.enabled.Store(true)
	return gate
}

// shouldStall reports whether this SendMsg call must hang. The first SendMsg of
// a Connect stream is WorkerHello, so the second one is the first envelope the
// session actually delivers.
func (g *sendStallGate) shouldStall() bool {
	if g.sends.Add(1) != 2 {
		return false
	}
	return g.enabled.CompareAndSwap(true, false)
}

type stallingClientStream struct {
	grpc.ClientStream
	gate *sendStallGate
}

func (s *stallingClientStream) SendMsg(m any) error {
	if s.gate.shouldStall() {
		close(s.gate.entered)
		<-s.gate.release
	}
	return s.ClientStream.SendMsg(m)
}

// watchdogTestServer accepts the handshake and keeps the stream open. Its
// ServerHello deliberately omits heartbeat_interval_seconds so the Client
// keeps the small interval the test configured.
type watchdogTestServer struct {
	agentv1.UnimplementedAgentControlServiceServer
	workerID   string
	agentEpoch string
	streams    atomic.Int32
}

func (s *watchdogTestServer) Connect(stream agentv1.AgentControlService_ConnectServer) error {
	request, err := stream.Recv()
	if err != nil {
		return err
	}
	if request.GetEnvelope().GetWorkerHello() == nil {
		return status.Error(codes.InvalidArgument, "expected WorkerHello")
	}
	s.streams.Add(1)
	if err := stream.Send(&agentv1.ConnectResponse{Envelope: &agentv1.Envelope{
		MessageId: "server-hello", WorkerId: s.workerID, AgentEpoch: s.agentEpoch,
		Payload: &agentv1.Envelope_ServerHello{ServerHello: &agentv1.ServerHello{
			ProtocolVersion: ProtocolVersion, SchedulerEpoch: 1, MaxEnvelopeBytes: 4 << 20,
		}},
	}}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

// A send stuck inside stream.Send never returns to the loop that would notice
// the error, and keepalive still reports a live transport. The watchdog must
// cancel the session, Run must count it as a failure, rebuild the ClientConn,
// and establish a second control stream that works.
func TestClientReconnectsAfterWatchdogStall(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	server := &watchdogTestServer{workerID: "worker-watchdog", agentEpoch: "agent-watchdog"}
	listener := bufconn.Listen(1024 * 1024)
	grpcServer := grpc.NewServer()
	agentv1.RegisterAgentControlServiceServer(grpcServer, server)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)

	gate := newSendStallGate()
	// Registered after the server cleanup, so it runs first (cleanups are LIFO)
	// and the goroutine parked inside SendMsg can exit.
	t.Cleanup(func() { close(gate.release) })

	var dials atomic.Int32
	logger, observed := loggingtest.New(t)

	state, err := agentstate.Open(filepath.Join(t.TempDir(), "agent.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	executor, err := NewExecutor(ctx, state, &fakeRclone{finished: true, success: true}, ExecutorConfig{
		WorkerID: "worker-watchdog", AgentEpoch: "agent-watchdog", RcloneInstanceID: "rclone-watchdog",
		PollInterval: 5 * time.Millisecond,
		Logger:       logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(ClientConfig{
		ServerAddress: "passthrough:///bufnet", WorkerID: "worker-watchdog", AgentEpoch: "agent-watchdog",
		RcloneInstanceID: "rclone-watchdog", Region: "idc",
		HeartbeatInterval: 50 * time.Millisecond,
		ReconnectInitial:  5 * time.Millisecond, ReconnectMax: 20 * time.Millisecond,
		RebuildAfterFailures: 1,
		Logger:               logger,
		DialOptions: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
				dials.Add(1)
				return listener.Dial()
			}),
			grpc.WithChainStreamInterceptor(func(
				ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
				streamer grpc.Streamer, opts ...grpc.CallOption,
			) (grpc.ClientStream, error) {
				stream, err := streamer(ctx, desc, cc, method, opts...)
				if err != nil {
					return nil, err
				}
				if strings.HasSuffix(method, "/Connect") {
					return &stallingClientStream{ClientStream: stream, gate: gate}, nil
				}
				return stream, nil
			}),
		},
	}, state, executor)
	if err != nil {
		t.Fatal(err)
	}

	clientDone := make(chan error, 1)
	go func() { clientDone <- client.Run(ctx) }()

	select {
	case <-gate.entered:
	case <-time.After(2 * time.Second):
		t.Fatalf("client never entered the stalled Send; logs:\n%v", observed.All())
	}

	// The watchdog fires after two 50ms intervals; allow for reconnect jitter.
	deadline := time.Now().Add(5 * time.Second)
	for server.streams.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := server.streams.Load(); got < 2 {
		t.Fatalf("control stream was not re-established (streams=%d); logs:\n%v", got, observed.All())
	}
	for !client.Connected() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !client.Connected() {
		t.Fatalf("client did not reconnect after the watchdog stall; logs:\n%v", observed.All())
	}

	if len(observed.FilterMessage("agent control stream watchdog triggered; reconnecting").All()) == 0 {
		t.Fatalf("watchdog did not log a trigger; logs:\n%v", observed.All())
	}
	stalledReported := false
	for _, entry := range observed.All() {
		if fields := entry.ContextMap(); fields["error"] == errControlStreamStalled.Error() {
			stalledReported = true
		}
	}
	if !stalledReported {
		t.Fatalf("stalled session was not reported as a failure; logs:\n%v", observed.All())
	}
	if len(observed.FilterMessage("agent control connection rebuilt; forcing a fresh connection").All()) == 0 {
		t.Fatalf("ClientConn was not rebuilt after the watchdog stall; dials=%d logs:\n%v", dials.Load(), observed.All())
	}
	if got := dials.Load(); got < 2 {
		t.Fatalf("expected the ClientConn to be re-dialed, got %d dials", got)
	}

	cancel()
	select {
	case <-clientDone:
	case <-time.After(2 * time.Second):
		t.Fatal("client Run did not return after cancel")
	}
}
