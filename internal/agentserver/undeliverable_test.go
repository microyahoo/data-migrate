package agentserver

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestBoundManifestCancellationIsRedeliveredAtNewPrimaryEpoch(t *testing.T) {
	manifest := &agentv1.Command{SchedulerEpoch: 12, Action: &agentv1.Command_BuildDiffInventory{
		BuildDiffInventory: &agentv1.BuildDiffInventory{JobId: "operation"}}}
	cancel := &agentv1.Command{SchedulerEpoch: 12, Deadline: timestamppb.New(time.Now().Add(-time.Minute)),
		Action: &agentv1.Command_CancelManifestOperation{CancelManifestOperation: &agentv1.CancelManifestOperation{JobId: "operation"}}}
	uow := &fakeUOW{}
	for _, item := range []struct {
		id      string
		command *agentv1.Command
	}{{"manifest", manifest}, {"cancel", cancel}} {
		payload, err := protojson.Marshal(item.command)
		require.NoError(t, err)
		uow.commands = append(uow.commands, store.AgentCommand{CommandID: item.id, WorkerID: "worker", CommandScope: "worker",
			SchedulerEpoch: 12, Payload: payload, PayloadHash: []byte(item.id), BoundToStateStore: true})
	}
	control, err := New(uow, store.NewMemory())
	require.NoError(t, err)
	control.Activate(13)
	current := &session{workerID: "worker", agentEpoch: "boot", connectionID: "conn", independentRCD: true,
		outbound: make(chan *agentv1.Envelope, 2), close: make(chan struct{})}
	control.install(current)
	require.NoError(t, control.dispatchWorker(t.Context(), "worker"))
	require.Len(t, current.outbound, 2)
	for _, id := range []string{"manifest", "cancel"} {
		envelope := <-current.outbound
		require.Equal(t, id, envelope.GetCommandId())
		require.EqualValues(t, 13, envelope.GetCommand().GetSchedulerEpoch())
		require.Equal(t, []byte(id), envelope.GetCommand().GetPayloadHash())
	}
}

// The transport limit applies to the ConnectResponse, not the nested Envelope.
// Measuring only the Envelope left a few bytes unchecked at the boundary, which
// is exactly the case this guard exists for.
func TestCommandResponseBytesIncludesOuterMessage(t *testing.T) {
	envelope := &agentv1.Envelope{
		MessageId: "message-1",
		Payload:   &agentv1.Envelope_Command{Command: &agentv1.Command{}},
	}
	inner := proto.Size(envelope)
	outer := commandResponseBytes(envelope)
	if outer <= inner {
		t.Fatalf("outer size %d must exceed inner envelope size %d", outer, inner)
	}
	if overhead := outer - inner; overhead > 6 {
		t.Fatalf("outer overhead = %d bytes, want a tag plus at most a 5-byte length prefix", overhead)
	}
}

// An oversized attempt command must not drop the stream: it has to close the
// command, fail the attempt and shard in the store, and hand the scheduler a
// terminal attempt so its normal retry/finalization path runs.
func TestOversizedAttemptCommandFailsCommandAttemptAndShard(t *testing.T) {
	command := &agentv1.Command{
		Scope:             agentv1.CommandScope_COMMAND_SCOPE_ATTEMPT,
		SchedulerEpoch:    12,
		AssignmentVersion: 1,
		AttemptId:         "attempt-1",
		Action: &agentv1.Command_StartCopy{StartCopy: &agentv1.StartCopy{
			SourceFs: "a:", DestinationFs: "b:", Paths: []string{"a.txt"},
		}},
	}
	payload, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	uow := &fakeUOW{
		commands: []store.AgentCommand{{
			CommandID: "command-large", WorkerID: "worker-1", CommandScope: "attempt",
			AttemptID: "attempt-1", AssignmentVersion: 1, SchedulerEpoch: 12,
			CommandType: "start_copy", Payload: payload, PayloadHash: []byte("hash"),
		}},
		failResult: store.FailUndeliverableCommandResult{
			CommandState: agentcontract.CommandFailed,
			AttemptID:    "attempt-1", ShardID: "shard-1", TaskID: "task-1", WorkerID: "worker-1",
			AttemptState: agentcontract.ServerAttemptFailed, AttemptTerminated: true,
		},
	}
	control, err := New(uow, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(12)
	// Any serialized command is larger than one byte.
	control.SetMaxEnvelopeBytes(1)

	var updates []store.AcceptDurableEventResult
	control.OnAttemptUpdate = func(result store.AcceptDurableEventResult) {
		updates = append(updates, result)
	}
	current := &session{
		workerID: "worker-1", agentEpoch: "epoch-1", connectionID: "conn-1",
		outbound: make(chan *agentv1.Envelope, 1), close: make(chan struct{}),
	}
	control.install(current)

	if err := control.dispatchWorker(context.Background(), "worker-1"); err != nil {
		t.Fatalf("dispatch oversized command: %v", err)
	}

	uow.mu.Lock()
	failed := append([]store.FailUndeliverableCommandParams(nil), uow.failedCommands...)
	uow.mu.Unlock()
	if len(failed) != 1 || failed[0].CommandID != "command-large" || failed[0].WorkerID != "worker-1" {
		t.Fatalf("failed commands = %+v, want command-large on worker-1 closed exactly once", failed)
	}
	select {
	case envelope := <-current.outbound:
		t.Fatalf("oversized command was queued: %+v", envelope)
	default:
	}
	select {
	case <-current.close:
		t.Fatal("oversized command closed the Agent session")
	default:
	}
	if len(updates) != 1 {
		t.Fatalf("OnAttemptUpdate calls = %d, want 1", len(updates))
	}
	if updates[0].ShardID != "shard-1" || updates[0].AttemptState != agentcontract.ServerAttemptFailed {
		t.Fatalf("OnAttemptUpdate result = %+v, want a failed attempt on shard-1", updates[0])
	}
}
