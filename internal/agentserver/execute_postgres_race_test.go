package agentserver

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/store"
	dbmigrations "github.com/microyahoo/dataflux/migrations"
)

// TestPostgresExecuteWaitsForQueuedResultEvent is the integration reproduction
// of the 2026-11-25 race with every real component: PostgreSQL, the gRPC
// control stream, and the Server's ACK and durable-event handlers.
//
// The Agent here acknowledges the command's terminal state first (what a
// backed-up SQLite outbox does on redelivery) and only delivers the queued
// command_result event 6s later, i.e. past the 5s detail grace the old reader
// used. The ACK advances agent_commands to failed without a detail; Execute
// must keep waiting and return the Agent's real "is a file not a directory"
// text, because that sentence is what routes a single-file source to the
// file_list plan in the scan.
//
// On the old implementation this test fails with the placeholder
// "...error details were not delivered...". See
// docs/agent-command-outcome-race.md.
func TestPostgresExecuteWaitsForQueuedResultEvent(t *testing.T) {
	dsn := os.Getenv("DATAFLUX_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DATAFLUX_TEST_PG_DSN is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	if err := dbmigrations.Up(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	pg, err := store.NewPG(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pg.Close)

	suffix := uuid.NewString()
	control, err := New(pg, pg)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := pg.AcquireOrRenewLease(ctx, store.AcquireOrRenewLeaseParams{
		LeaseKey: "result-event-race-" + suffix, Owner: "server-" + suffix, TTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	control.ActivateLease(lease)
	go control.RunDelivery(ctx, 10*time.Millisecond)

	client, cleanup := startBufServer(t, control)
	defer cleanup()

	workerID, agentEpoch := "worker-"+suffix, "agent-"+suffix
	stream, err := client.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&agentv1.ConnectRequest{Envelope: &agentv1.Envelope{
		MessageId: uuid.NewString(), WorkerId: workerID, AgentEpoch: agentEpoch,
		Payload: &agentv1.Envelope_WorkerHello{WorkerHello: &agentv1.WorkerHello{
			ProtocolVersion: ProtocolVersion, MinCompatibleVersion: ProtocolVersion,
			AgentVersion: "integration", RcloneVersion: "integration", Region: "aliyun",
			NodeUid: workerID, RcloneInstanceId: "rclone-" + suffix,
			Capabilities: append([]string(nil), requiredP0Capabilities...),
		}},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatalf("ServerHello: %v", err)
	}

	// The Agent half: acknowledge the listing command as failed immediately
	// (the redelivery path), then deliver the queued result event after the
	// old grace has elapsed.
	const eventDelay = 6 * time.Second
	const detail = `source "/mnt/data/flat/obj-00000001-16k.bin": is a file not a directory`
	agentDone := make(chan struct{})
	agentErr := make(chan error, 1)
	// The command ID the Server issued, so the negative assertion below can
	// build the exact wait-expiry text instead of copying it.
	issued := make(chan string, 1)
	go func() {
		defer close(agentDone)
		for {
			request, err := stream.Recv()
			if err != nil {
				agentErr <- err
				return
			}
			envelope := request.GetEnvelope()
			command := envelope.GetCommand()
			if command == nil || command.GetStartListTopLevel() == nil {
				continue
			}
			commandID := envelope.GetCommandId()
			select {
			case issued <- commandID:
			default:
			}
			if err := stream.Send(&agentv1.ConnectRequest{Envelope: &agentv1.Envelope{
				MessageId: uuid.NewString(), CommandId: commandID, WorkerId: workerID, AgentEpoch: agentEpoch,
				DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_DURABLE, Timestamp: timestamppb.Now(),
				Payload: &agentv1.Envelope_Ack{Ack: &agentv1.Ack{
					Kind: agentv1.AckKind_ACK_KIND_COMMAND_RECEIVED, CommandId: commandID,
					PersistedCommandState: "failed",
				}},
			}}); err != nil {
				agentErr <- err
				return
			}
			time.Sleep(eventDelay)
			if err := stream.Send(&agentv1.ConnectRequest{Envelope: &agentv1.Envelope{
				MessageId: uuid.NewString(), WorkerId: workerID, AgentEpoch: agentEpoch,
				DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_DURABLE,
				Sequence:      1, Timestamp: timestamppb.Now(),
				Payload: &agentv1.Envelope_Event{Event: &agentv1.Event{
					EventId: uuid.NewString(), EventType: "command_result",
					Body: &agentv1.Event_CommandResult{CommandResult: &agentv1.CommandResult{
						CommandId: commandID, Success: false,
						Error: &agentv1.ErrorDetail{
							Code:             agentv1.ErrorCode_ERROR_CODE_RCLONE_UNAVAILABLE,
							Category:         "worker",
							Stage:            "list_top_level",
							UserMessage:      "工作节点操作失败。",
							TechnicalMessage: detail,
							Retryable:        true,
						},
					}},
				}},
			}}); err != nil {
				agentErr <- err
				return
			}
			return
		}
	}()

	started := time.Now()
	_, err = control.Execute(ctx, workerID, "worker", "list_top_level", &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_StartListTopLevel{StartListTopLevel: &agentv1.StartListTopLevel{Fs: "/mnt/data/flat"}},
	})
	elapsed := time.Since(started)
	if err == nil {
		t.Fatal("Execute returned success for a failed Agent command")
	}
	if commandID := <-issued; commandID != "" {
		var waitExpired struct {
			TechnicalMessage string `json:"technical_message"`
		}
		if json.Unmarshal(agentcontract.CommandResultEventWaitExpired(commandID), &waitExpired) == nil &&
			strings.Contains(err.Error(), waitExpired.TechnicalMessage) {
			t.Fatalf("Execute gave up before the result event arrived: %v", err)
		}
	} else {
		t.Fatal("Agent never received the listing command")
	}
	if !strings.Contains(err.Error(), "is a file not a directory") {
		t.Fatalf("Execute lost the Agent's single-file signal: %v", err)
	}
	if elapsed < eventDelay-2*time.Second {
		t.Fatalf("Execute returned after %s, before the queued event could arrive", elapsed)
	}
	<-agentDone
	select {
	case streamErr := <-agentErr:
		t.Fatalf("Agent stream failed: %v", streamErr)
	default:
	}
}
