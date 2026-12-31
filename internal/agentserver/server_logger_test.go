package agentserver

import (
	"context"
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/protobuf/encoding/protojson"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/store"
)

// TestServerWithLoggerCapturesInjectedRecords proves the Server logs through the
// injected observer rather than the global logger. An oversized attempt command
// takes the failUndeliverableCommand path, which must emit the "undeliverable"
// Error on the injected core.
func TestServerWithLoggerCapturesInjectedRecords(t *testing.T) {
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
	core, observed := observer.New(zapcore.DebugLevel)
	control, err := New(uow, store.NewMemory(), WithLogger(zap.New(core)))
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(12)
	// Any serialized command is larger than one byte.
	control.SetMaxEnvelopeBytes(1)

	current := &session{
		workerID: "worker-1", agentEpoch: "epoch-1", connectionID: "conn-1",
		outbound: make(chan *agentv1.Envelope, 1), close: make(chan struct{}),
	}
	control.install(current)

	if err := control.dispatchWorker(context.Background(), "worker-1"); err != nil {
		t.Fatalf("dispatch oversized command: %v", err)
	}

	entries := observed.FilterMessage("agentserver: Agent command undeliverable").All()
	if len(entries) != 1 {
		t.Fatalf("injected logger captured %d undeliverable errors, want 1: %+v", len(entries), observed.All())
	}
	if entries[0].Level != zapcore.ErrorLevel {
		t.Fatalf("undeliverable log level = %s, want error", entries[0].Level)
	}
	fields := entries[0].ContextMap()
	if fields["worker_id"] != "worker-1" || fields["command_id"] != "command-large" {
		t.Fatalf("undeliverable fields = %+v, want worker-1/command-large", fields)
	}
}

// TestServerWithoutLoggerIsSilentBeforeSetup pins the pre-Setup fallback: a
// Server built without WithLogger uses Nop and must not panic on the error
// path. After logging.Setup, the constructor requires an injected logger.
func TestServerWithoutLoggerIsSilentBeforeSetup(t *testing.T) {
	uow := &fakeUOW{
		failResult: store.FailUndeliverableCommandResult{AttemptTerminated: true},
	}
	control, err := New(uow, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := control.failUndeliverableCommand(context.Background(), "worker-1", "command-1", context.DeadlineExceeded); !ok {
		t.Fatal("silent server did not return the terminated result")
	}
}
