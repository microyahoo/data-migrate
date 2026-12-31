package agentserver

import (
	"context"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestQueryAttemptLogsUsesBestEffortWithoutDurableCommand(t *testing.T) {
	uow := &fakeUOW{}
	control, err := New(uow, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(1)
	current := &session{workerID: "worker-1", agentEpoch: "epoch-1", outbound: make(chan *agentv1.Envelope, 1), close: make(chan struct{}), attemptLogs: true}
	control.sessions[current.workerID] = current
	resultCh := make(chan *agentv1.LogQueryResult, 1)
	go func() {
		result, queryErr := control.QueryAttemptLogs(context.Background(), current.workerID, &agentv1.QueryRcloneLogs{AttemptId: "attempt-1"})
		if queryErr != nil {
			t.Errorf("query: %v", queryErr)
			return
		}
		resultCh <- result
	}()
	select {
	case envelope := <-current.outbound:
		if envelope.GetDeliveryClass() != agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT || envelope.GetCommandId() != "" {
			t.Fatalf("query envelope = %#v", envelope)
		}
		control.resolveLogQuery(&agentv1.LogQueryResult{QueryId: envelope.GetCommand().GetQueryRcloneLogs().GetQueryId(), AttemptId: "attempt-1"})
	case <-time.After(time.Second):
		t.Fatal("query was not dispatched")
	}
	select {
	case <-resultCh:
	case <-time.After(time.Second):
		t.Fatal("query did not resolve")
	}
	if len(uow.commands) != 0 {
		t.Fatalf("durable commands = %d, want 0", len(uow.commands))
	}
}
