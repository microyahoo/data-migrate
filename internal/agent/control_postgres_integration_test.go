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
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
	dbmigrations "github.com/microyahoo/dataflux/migrations"
)

// TestPostgresAgentCopyControlPath is the Agent control integration boundary: real
// PostgreSQL transactions and outbox delivery, real gRPC streaming, Agent
// SQLite, and an observable rclone adapter. The lower-level rclone POC covers
// the real v1.74.4 process independently so failures remain diagnosable.
func TestPostgresAgentCopyControlPath(t *testing.T) {
	dsn := os.Getenv("DATAFLUX_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DATAFLUX_TEST_PG_DSN is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := dbmigrations.Up(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	pg, err := store.NewPG(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close()

	suffix := uuid.NewString()
	workerID := "worker-" + suffix
	task := &model.Task{
		ID: "task-" + suffix, Name: "postgres-agent-e2e", TaskType: model.TaskTypeSync,
		SourceFS: "/source", DestinationFS: "/destination",
		PinnedWorkers: []string{workerID},
		Status:        model.TaskStatusRunning, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	}
	shard := &model.Shard{
		ID: "shard-" + suffix, TaskID: task.ID, // Direction removed,
		Status: model.ShardStatusPending, Paths: []string{"file.txt"}, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	}
	if err := pg.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := pg.CreateShard(shard); err != nil {
		t.Fatal(err)
	}

	control, err := agentserver.New(pg, pg)
	if err != nil {
		t.Fatal(err)
	}
	control.RegionKnown = func(region string) bool { return region == "idc" }
	lease, err := pg.AcquireOrRenewLease(ctx, store.AcquireOrRenewLeaseParams{
		LeaseKey: "integration-" + suffix, Owner: "server-" + suffix, TTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	control.ActivateLease(lease)
	sch := scheduler.New(pg)
	sch.ConfigureAgentDispatch(pg)
	sch.ActivateAgentDispatch(lease)
	sch.FsRegionRewriter = func(src, dst, _, _, _ string, _ scheduler.TransferMode) (string, string, error) {
		return src, dst, nil
	}
	control.OnAttemptUpdate = sch.HandleAgentAttemptUpdate

	listener := bufconn.Listen(1024 * 1024)
	grpcServer := grpc.NewServer()
	agentv1.RegisterAgentControlServiceServer(grpcServer, control)
	go func() { _ = grpcServer.Serve(listener) }()
	defer func() {
		grpcServer.Stop()
		_ = listener.Close()
	}()
	go control.RunDelivery(ctx, 5*time.Millisecond)

	state, err := agentstate.Open(filepath.Join(t.TempDir(), "agent.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	rclone := &fakeRclone{finished: true, success: true}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: workerID, AgentEpoch: "agent-" + suffix, RcloneInstanceID: "rclone-" + suffix,
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(ClientConfig{
		ServerAddress: "passthrough:///bufnet", WorkerID: workerID, NodeUID: workerID,
		AgentEpoch: "agent-" + suffix, RcloneInstanceID: "rclone-" + suffix,
		Region:         "idc",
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

	for {
		worker, ok := pg.GetWorker(workerID)
		if ok && worker.ConnectionState == "connected" && worker.HealthState == "healthy" && !worker.SchedulingDisabled {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("Agent did not become schedulable")
		}
		time.Sleep(5 * time.Millisecond)
	}
	for attempt := 0; attempt < 2; attempt++ {
		outcome, err := control.Execute(ctx, workerID, "config", "update_remote_config", remoteConfigCommand("test-v1",
			&agentv1.RemoteConfig{Name: "test-s3", Type: "s3", Parameters: map[string]string{
				"provider": "Other", "access_key_id": "test-key", "secret_access_key": "test-secret",
				"endpoint": "http://127.0.0.1:19000", "env_auth": "false",
			}},
			&agentv1.RemoteConfig{Name: "test-sftp", Type: "sftp", Parameters: map[string]string{
				"host": "127.0.0.1", "user": "dataflux", "pass": "test-password", "port": "22",
			}},
		))
		if err != nil || !outcome.Complete {
			t.Fatalf("remote config apply attempt=%d outcome=%+v err=%v", attempt+1, outcome, err)
		}
	}
	rclone.mu.Lock()
	configuredRemotes := append([]string(nil), rclone.created...)
	rclone.mu.Unlock()
	if len(configuredRemotes) != 2 || configuredRemotes[0] != "test-s3" || configuredRemotes[1] != "test-sftp" {
		t.Fatalf("idempotent remote config applied remotes=%v", configuredRemotes)
	}
	configuredWorker, ok := pg.GetWorker(workerID)
	if !ok || configuredWorker.EffectiveConfigVersion != "test-v1" || configuredWorker.PendingConfigVersion != "" {
		t.Fatalf("worker remote config state=%+v exists=%t", configuredWorker, ok)
	}
	if err := sch.Dispatch(ctx, task, shard); err != nil {
		t.Fatal(err)
	}
	for {
		persisted, ok := pg.GetShard(shard.ID)
		if ok && persisted.Status == model.ShardStatusSucceeded {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("copy did not converge, shard=%+v", persisted)
		}
		time.Sleep(5 * time.Millisecond)
	}
	rclone.mu.Lock()
	starts := rclone.starts
	rclone.mu.Unlock()
	if starts != 1 {
		t.Fatalf("rclone starts=%d, want 1", starts)
	}
	cancel()
	select {
	case err := <-clientDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Agent client did not stop")
	}
}
