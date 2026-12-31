package agent

import (
	"context"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/agentserver"
	"github.com/microyahoo/dataflux/internal/agentstate"
	"github.com/microyahoo/dataflux/internal/store"
)

type integrationUOW struct {
	mu        sync.Mutex
	events    []store.AcceptDurableEventParams
	snapshots []store.AcceptSnapshotParams
}

func (*integrationUOW) CreateAssignmentAndCommand(context.Context, store.CreateAssignmentAndCommandParams) error {
	return nil
}
func (*integrationUOW) CreateAttemptCommand(context.Context, store.CreateAttemptCommandParams) error {
	return nil
}
func (*integrationUOW) WaitingWorkerUpgrades(context.Context) ([]store.WaitingWorkerUpgrade, error) {
	return nil, nil
}

func (*integrationUOW) CreateAgentCommand(context.Context, store.CreateAgentCommandParams) ([]string, error) {
	return nil, nil
}
func (*integrationUOW) GetAgentCommandOutcome(context.Context, string) (store.AgentCommandOutcome, error) {
	return store.AgentCommandOutcome{}, nil
}
func (u *integrationUOW) AcceptDurableEvent(_ context.Context, event store.AcceptDurableEventParams) (store.AcceptDurableEventResult, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.events = append(u.events, event)
	return store.AcceptDurableEventResult{LastContiguousSequence: event.DurableSequence}, nil
}
func (*integrationUOW) AdvanceCommandFromReconciliation(context.Context, store.AdvanceCommandParams) error {
	return nil
}
func (*integrationUOW) FailUndeliverableCommand(context.Context, store.FailUndeliverableCommandParams) (store.FailUndeliverableCommandResult, error) {
	return store.FailUndeliverableCommandResult{}, nil
}
func (*integrationUOW) AcquireOrRenewLease(context.Context, store.AcquireOrRenewLeaseParams) (store.SchedulerLease, error) {
	return store.SchedulerLease{}, nil
}
func (*integrationUOW) FinishRcloneUpgrade(context.Context, store.RcloneUpgradeReconcileParams) ([]store.AcceptDurableEventResult, error) {
	return nil, nil
}

func (*integrationUOW) UpdateConnectionCAS(context.Context, store.UpdateConnectionParams) (bool, error) {
	return true, nil
}
func (*integrationUOW) ListCommandsForDelivery(context.Context, store.ListCommandsForDeliveryParams) ([]store.AgentCommand, error) {
	return nil, nil
}
func (*integrationUOW) RecordCommandDelivery(context.Context, store.RecordCommandDeliveryParams) (bool, error) {
	return true, nil
}
func (*integrationUOW) ResetWorkerCommandDelivery(context.Context, store.ResetWorkerCommandDeliveryParams) error {
	return nil
}
func (u *integrationUOW) AcceptSnapshot(_ context.Context, snapshot store.AcceptSnapshotParams) (store.AcceptSnapshotResult, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.snapshots = append(u.snapshots, snapshot)
	return store.AcceptSnapshotResult{Advanced: len(snapshot.Attempts)}, nil
}

func TestSingleWorkerCopyControlPath(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	uow := &integrationUOW{}
	metadata := store.NewMemory()
	control, err := agentserver.New(uow, metadata)
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(12)
	listener := bufconn.Listen(1024 * 1024)
	grpcServer := grpc.NewServer()
	agentv1.RegisterAgentControlServiceServer(grpcServer, control)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(func() {
		grpcServer.Stop()
		_ = listener.Close()
	})

	state, err := agentstate.Open(filepath.Join(t.TempDir(), "agent.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	rclone := &fakeRclone{finished: true, success: true}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1", PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(ClientConfig{
		ServerAddress: "passthrough:///bufnet", WorkerID: "worker-1", AgentEpoch: "agent-1",
		RcloneInstanceID: "rclone-1", Region: "idc", ReplayInterval: 5 * time.Millisecond,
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

	command := startCommand()
	command.SchedulerEpoch = 12
	deadline := time.Now().Add(3 * time.Second)
	for {
		err = control.Deliver(ctx, "worker-1", "command-1", command)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Agent did not connect: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	waitAttemptState(t, state, "attempt-1", "succeeded")
	for time.Now().Before(deadline) {
		uow.mu.Lock()
		foundTerminal := false
		for _, event := range uow.events {
			foundTerminal = foundTerminal || event.EventType == "job_succeeded"
		}
		uow.mu.Unlock()
		_, pending, summaryErr := state.EventSummary(ctx, "agent-1")
		if foundTerminal && summaryErr == nil && pending == 0 {
			uow.mu.Lock()
			snapshotCountBeforeRequest := len(uow.snapshots)
			uow.mu.Unlock()
			requestSnapshot := &agentv1.Command{
				Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER, SchedulerEpoch: 12,
				Action: &agentv1.Command_RequestSnapshot{RequestSnapshot: &agentv1.RequestSnapshot{}},
			}
			if err := control.Deliver(ctx, "worker-1", "command-snapshot", requestSnapshot); err != nil {
				t.Fatalf("deliver request_snapshot: %v", err)
			}
			requestDeadline := time.Now().Add(time.Second)
			for {
				uow.mu.Lock()
				snapshotCount := len(uow.snapshots)
				uow.mu.Unlock()
				if snapshotCount > snapshotCountBeforeRequest {
					break
				}
				if time.Now().After(requestDeadline) {
					t.Fatal("explicit request_snapshot did not return a Snapshot")
				}
				time.Sleep(5 * time.Millisecond)
			}
			control.Deactivate()
			control.Activate(13)
			reconnectDeadline := time.Now().Add(2 * time.Second)
			for {
				err = control.Deliver(ctx, "worker-1", "command-1", command)
				if err == nil {
					break
				}
				if time.Now().After(reconnectDeadline) {
					t.Fatalf("Agent did not reconnect after primary change: %v", err)
				}
				time.Sleep(10 * time.Millisecond)
			}
			time.Sleep(50 * time.Millisecond)
			rclone.mu.Lock()
			starts := rclone.starts
			rclone.mu.Unlock()
			if starts != 1 {
				t.Fatalf("redelivery after reconnect started %d copies", starts)
			}
			uow.mu.Lock()
			snapshots := append([]store.AcceptSnapshotParams(nil), uow.snapshots...)
			uow.mu.Unlock()
			// A reconnect snapshot carries unfinished work and finished attempts
			// the Server has not ACKed yet. attempt-1 succeeded and its events
			// were ACKed (pending == 0 above), so it must not appear: re-sending
			// ACKed history makes every reconnect re-lock all of it.
			for _, snapshot := range snapshots {
				for _, attempt := range snapshot.Attempts {
					if attempt.AttemptID == "attempt-1" {
						t.Fatalf("reconnect snapshot carried a finished attempt: %+v", snapshot)
					}
				}
			}
			if len(snapshots) < 2 {
				t.Fatalf("expected a snapshot per reconnect, got %d", len(snapshots))
			}
			cancel()
			select {
			case err := <-clientDone:
				if err != nil {
					t.Fatalf("Agent client stopped with error: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("Agent client did not stop")
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("terminal event was not accepted and acknowledged")
}

func TestDurableTerminalReplaysAfterPrimaryFailoverWithoutRestartingRclone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	uow := &integrationUOW{}
	control, err := agentserver.New(uow, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(12)
	listener := bufconn.Listen(1024 * 1024)
	grpcServer := grpc.NewServer()
	agentv1.RegisterAgentControlServiceServer(grpcServer, control)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(func() {
		grpcServer.Stop()
		_ = listener.Close()
	})

	state, err := agentstate.Open(filepath.Join(t.TempDir(), "agent.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	rclone := &fakeRclone{}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-failover", AgentEpoch: "agent-failover", RcloneInstanceID: "rclone-stable",
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(ClientConfig{
		ServerAddress: "passthrough:///bufnet", WorkerID: "worker-failover", AgentEpoch: "agent-failover",
		RcloneInstanceID: "rclone-stable", Region: "idc", ReplayInterval: 5 * time.Millisecond,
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

	command := startCommand()
	command.SchedulerEpoch = 12
	command.AttemptId = "attempt-failover"
	deadline := time.Now().Add(3 * time.Second)
	for {
		err = control.Deliver(ctx, "worker-failover", "command-failover", command)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Agent did not connect: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	waitAttemptState(t, state, "attempt-failover", agentcontract.AgentAttemptRunning)

	control.Deactivate()
	rclone.mu.Lock()
	rclone.finished = true
	rclone.success = true
	rclone.mu.Unlock()
	outageDeadline := time.Now().Add(3 * time.Second)
	for {
		attempt, attemptErr := state.GetAttempt(ctx, "attempt-failover")
		_, pending, summaryErr := state.EventSummary(ctx, "agent-failover")
		if attemptErr == nil && summaryErr == nil && attempt.State == agentcontract.AgentAttemptSucceeded && pending > 0 {
			break
		}
		if time.Now().After(outageDeadline) {
			t.Fatalf("terminal event was not retained during outage: attempt=%+v attempt_err=%v pending=%d summary_err=%v",
				attempt, attemptErr, pending, summaryErr)
		}
		time.Sleep(5 * time.Millisecond)
	}

	control.Activate(13)
	replayDeadline := time.Now().Add(3 * time.Second)
	for {
		uow.mu.Lock()
		foundTerminal := false
		for _, event := range uow.events {
			foundTerminal = foundTerminal || event.EventType == "job_succeeded" && event.AttemptID == "attempt-failover"
		}
		uow.mu.Unlock()
		_, pending, summaryErr := state.EventSummary(ctx, "agent-failover")
		if foundTerminal && summaryErr == nil && pending == 0 {
			break
		}
		if time.Now().After(replayDeadline) {
			t.Fatalf("durable terminal did not replay after failover: found=%t pending=%d err=%v", foundTerminal, pending, summaryErr)
		}
		time.Sleep(5 * time.Millisecond)
	}
	rclone.mu.Lock()
	starts := rclone.starts
	rclone.mu.Unlock()
	if starts != 1 {
		t.Fatalf("primary failover started rclone %d times, want 1", starts)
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
