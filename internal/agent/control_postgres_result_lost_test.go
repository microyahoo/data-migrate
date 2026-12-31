package agent

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentserver"
	"github.com/microyahoo/dataflux/internal/agentstate"
	"github.com/microyahoo/dataflux/internal/store"
	dbmigrations "github.com/microyahoo/dataflux/migrations"
)

// TestPostgresOrphanedResultIsDroppedEndToEnd reproduces the production
// incident with the real PostgreSQL store: the Agent holds a result whose
// agent_commands row was deleted by task cleanup. The Server must answer
// ResultLost and the Agent must drop the local result, keeping the control
// session alive. Before ResultLost was wired, the Server aborted the stream and
// the Agent replayed the orphan on every reconnect forever.
func TestPostgresOrphanedResultIsDroppedEndToEnd(t *testing.T) {
	dsn := os.Getenv("DATAFLUX_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DATAFLUX_TEST_PG_DSN is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := dbmigrations.Up(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	pg, err := store.NewPG(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close()

	control, err := agentserver.New(pg, pg)
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(1)
	listener := bufconn.Listen(1024 * 1024)
	grpcServer := grpc.NewServer()
	agentv1.RegisterAgentControlServiceServer(grpcServer, control)
	go func() { _ = grpcServer.Serve(listener) }()
	defer grpcServer.Stop()
	defer listener.Close()

	suffix := uuid.NewString()
	workerID := "worker-result-lost-" + suffix
	t.Cleanup(func() { _ = pg.DeleteWorker(workerID) })

	state, err := agentstate.Open(filepath.Join(t.TempDir(), "agent.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	// The command is intentionally absent from PostgreSQL, exactly as after
	// task cleanup deleted it while the Agent still held the unacked result.
	commandID := "deleted-command-" + suffix
	if _, err := state.ReceiveCommand(ctx, agentstate.CommandReceipt{
		CommandID: commandID, PayloadHash: []byte("hash"), Payload: []byte(`{}`),
	}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := state.PersistResult(ctx, commandID, "local_mounts", "application/json", []byte(`[]`), time.Time{}); err != nil {
		t.Fatal(err)
	}

	executor, err := NewExecutor(ctx, state, &fakeRclone{finished: true, success: true}, ExecutorConfig{
		WorkerID: workerID, AgentEpoch: "agent-" + suffix, RcloneInstanceID: "rclone-" + suffix, PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(ClientConfig{
		ServerAddress: "passthrough:///bufnet", WorkerID: workerID, NodeUID: workerID,
		AgentEpoch: "agent-" + suffix, RcloneInstanceID: "rclone-" + suffix, Region: "idc",
		ReplayInterval: 5 * time.Millisecond, ReconnectInitial: 5 * time.Millisecond, ReconnectMax: 20 * time.Millisecond,
		Capabilities: SupportedCapabilities(),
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

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		count, _, err := state.ResultUsage(ctx)
		if err == nil && count == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	count, _, err := state.ResultUsage(ctx)
	if err != nil || count != 0 {
		t.Fatalf("orphaned result was not dropped: pending=%d err=%v", count, err)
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
