package agent

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentserver"
	"github.com/microyahoo/dataflux/internal/agentstate"
	"github.com/microyahoo/dataflux/internal/store"
)

// resultGoneUOW makes every result chunk look like it belongs to a command the
// Server already deleted, reproducing the task-cleanup race.
type resultGoneUOW struct {
	*integrationUOW
}

func (*resultGoneUOW) AcceptResultChunk(context.Context, store.AcceptResultChunkParams) (store.AcceptResultChunkResult, error) {
	return store.AcceptResultChunkResult{}, fmt.Errorf("%w: command deleted", store.ErrResultCommandGone)
}

func (*resultGoneUOW) ListResultResumes(context.Context, string) ([]store.ResultResumeCursor, error) {
	return nil, nil
}

// A chunk the Server reports as lost must be dropped from the local outbox
// without tearing down the control session. Before ResultLost was handled, the
// Server failed the stream instead, so the Agent replayed the same chunk on
// every reconnect forever.
func TestReplayedResultDroppedAfterServerReportsLost(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	uow := &resultGoneUOW{integrationUOW: &integrationUOW{}}
	control, err := agentserver.New(uow, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(1)
	listener := bufconn.Listen(1024 * 1024)
	grpcServer := grpc.NewServer()
	agentv1.RegisterAgentControlServiceServer(grpcServer, control)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)

	state, err := agentstate.Open(filepath.Join(t.TempDir(), "agent.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	if _, err := state.ReceiveCommand(ctx, agentstate.CommandReceipt{
		CommandID: "command-lost", PayloadHash: []byte("hash"), Payload: []byte(`{}`),
	}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := state.PersistResult(ctx, "command-lost", "list", "application/json", []byte(`{"orphaned":true}`), time.Time{}); err != nil {
		t.Fatal(err)
	}

	executor, err := NewExecutor(ctx, state, &fakeRclone{finished: true, success: true}, ExecutorConfig{
		WorkerID: "worker-result-lost", AgentEpoch: "agent-result-lost", RcloneInstanceID: "rclone-result-lost", PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(ClientConfig{
		ServerAddress: "passthrough:///bufnet", WorkerID: "worker-result-lost", AgentEpoch: "agent-result-lost",
		RcloneInstanceID: "rclone-result-lost", Region: "idc", Capabilities: SupportedCapabilities(),
		ReplayInterval: 5 * time.Millisecond, ReconnectInitial: 5 * time.Millisecond, ReconnectMax: 20 * time.Millisecond,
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
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		chunks, err := state.ListPendingResultChunks(ctx, 10)
		if err == nil && len(chunks) == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	chunks, err := state.ListPendingResultChunks(ctx, 10)
	if err != nil || len(chunks) != 0 {
		t.Fatalf("pending chunks after ResultLost=%+v err=%v", chunks, err)
	}
	if !client.Connected() {
		t.Fatal("control session was torn down after the result was reported lost")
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

// The TTL sweep must run without a live control session; it used to live in
// heartbeatLoop, so a flapping Agent never expired its outbox.
func TestResultCleanupRunsWithoutControlSession(t *testing.T) {
	state, err := agentstate.Open(filepath.Join(t.TempDir(), "agent.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	ctx := context.Background()
	if _, err := state.ReceiveCommand(ctx, agentstate.CommandReceipt{
		CommandID: "command-expired", PayloadHash: []byte("hash"), Payload: []byte(`{}`),
	}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := state.PersistResult(ctx, "command-expired", "list", "application/json", []byte(`{"ok":true}`), time.Now().UTC().Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}

	previous := resultCleanupInterval
	resultCleanupInterval = 5 * time.Millisecond
	defer func() { resultCleanupInterval = previous }()

	client := &Client{state: state, cfg: ClientConfig{}}
	loopCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		client.resultCleanupLoop(loopCtx)
		close(done)
	}()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		count, _, err := state.ResultUsage(ctx)
		if err == nil && count == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	count, _, err := state.ResultUsage(ctx)
	if err != nil || count != 0 {
		t.Fatalf("results after TTL sweep count=%d err=%v", count, err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("result cleanup loop did not stop after cancel")
	}
}
