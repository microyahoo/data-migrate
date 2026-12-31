package agent

import (
	"context"
	"net"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap/zapcore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentstate"
	"github.com/microyahoo/dataflux/internal/logging/loggingtest"
)

// silentServerHelloServer accepts the control stream, consumes WorkerHello,
// and then never answers. This reproduces the production failure where an
// ingress/proxy keeps the HTTP/2 transport healthy but the backend that would
// send ServerHello is gone. Without a handshake deadline the Agent blocks in
// Recv forever and never retries.
type silentServerHelloServer struct {
	agentv1.UnimplementedAgentControlServiceServer
	connects atomic.Int32
	hello    chan struct{}
}

func (s *silentServerHelloServer) Connect(stream grpc.BidiStreamingServer[agentv1.ConnectRequest, agentv1.ConnectResponse]) error {
	s.connects.Add(1)
	if _, err := stream.Recv(); err != nil {
		return err
	}
	select {
	case s.hello <- struct{}{}:
	default:
	}
	<-stream.Context().Done()
	return nil
}

func TestClientRetriesWhenServerHelloNeverArrives(t *testing.T) {
	previous := controlStreamHandshakeTimeout
	controlStreamHandshakeTimeout = 50 * time.Millisecond
	t.Cleanup(func() { controlStreamHandshakeTimeout = previous })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	listener := bufconn.Listen(1024 * 1024)
	control := &silentServerHelloServer{hello: make(chan struct{}, 1)}
	server := grpc.NewServer()
	agentv1.RegisterAgentControlServiceServer(server, control)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	state, err := agentstate.Open(filepath.Join(t.TempDir(), "agent.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	executor, err := NewExecutor(ctx, state, &fakeRclone{finished: true, success: true}, ExecutorConfig{
		WorkerID: "worker-handshake", AgentEpoch: "agent-handshake", RcloneInstanceID: "rclone-handshake",
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(ClientConfig{
		ServerAddress: "passthrough:///bufnet", WorkerID: "worker-handshake", AgentEpoch: "agent-handshake",
		RcloneInstanceID: "rclone-handshake", Region: "idc",
		ReconnectInitial: 5 * time.Millisecond, ReconnectMax: 10 * time.Millisecond,
		DialOptions: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		},
	}, state, executor)
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- client.Run(ctx) }()

	select {
	case <-control.hello:
	case <-time.After(2 * time.Second):
		t.Fatal("agent never sent WorkerHello")
	}
	// One handshake timeout must be enough for the client to abandon the
	// stuck stream and open the next one.
	deadline := time.Now().Add(2 * time.Second)
	for control.connects.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := control.connects.Load(); got < 2 {
		t.Fatalf("agent made %d control connection attempt(s); want >=2 (it hung waiting for ServerHello)", got)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("client Run did not return after cancel")
	}
}

// While the control session is down the executor keeps producing progress
// events. The best-effort queue fills immediately; logging every dropped event
// wrote >12 MB in an hour in production. One drop log per interval is enough
// to make the condition visible.
func TestBestEffortDropLogIsRateLimited(t *testing.T) {
	logger, observed := loggingtest.New(t)
	client := &Client{
		cfg:        ClientConfig{Logger: logger},
		lg:         logger,
		bestEffort: make(chan *agentv1.Event, 1),
	}
	client.bestEffort <- &agentv1.Event{EventType: "job_progress"} // fill the queue

	for i := 0; i < 100; i++ {
		client.enqueueBestEffort(&agentv1.Event{EventType: "job_progress", AttemptId: "attempt-1"})
	}

	entries := observed.FilterMessage("agent best-effort event dropped").All()
	if len(entries) != 1 {
		t.Fatalf("drop logs = %d, want 1 (further drops are rate limited)", len(entries))
	}
	if entries[0].Level != zapcore.WarnLevel {
		t.Fatalf("drop log level = %v, want warn", entries[0].Level)
	}
	if fields := entries[0].ContextMap(); fields["dropped_total"] == nil {
		t.Fatalf("drop log does not carry a total: %v", fields)
	}
}
