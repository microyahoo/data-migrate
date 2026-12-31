package store

import (
	"testing"

	"github.com/microyahoo/dataflux/internal/agentcontract"
)

func TestCancelFailedEventUsesObservedJobState(t *testing.T) {
	tests := []struct {
		payload []byte
		want    agentcontract.ServerAttemptState
	}{
		{payload: []byte(`{"state":"JOB_STATE_RUNNING"}`), want: agentcontract.ServerAttemptRunning},
		{payload: []byte(`{"state":"JOB_STATE_UNKNOWN"}`), want: agentcontract.ServerAttemptUnknown},
	}
	for _, test := range tests {
		got, ok := attemptStateForEvent("cancel_failed", test.payload)
		if !ok || got != test.want {
			t.Fatalf("attemptStateForEvent(cancel_failed, %s) = %s, %t; want %s", test.payload, got, ok, test.want)
		}
	}
}
