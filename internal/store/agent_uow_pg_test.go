package store

import (
	"testing"

	"github.com/microyahoo/dataflux/internal/agentcontract"
)

func TestStaleAttemptTransitionAllowlistDoesNotSwallowCancelRecovery(t *testing.T) {
	if !isStaleAttemptTransition(agentcontract.ServerAttemptRunning, agentcontract.ServerAttemptStarting) {
		t.Fatal("running -> starting should be treated as stale")
	}
	if !isStaleAttemptTransition(agentcontract.ServerAttemptRunning, agentcontract.ServerAttemptStopping) {
		t.Fatal("running -> stopping should be treated as stale")
	}
	if isStaleAttemptTransition(agentcontract.ServerAttemptStopping, agentcontract.ServerAttemptRunning) {
		t.Fatal("stopping -> running is a legitimate cancellation recovery")
	}
	if !isDurableObservationTransition(agentcontract.ServerAttemptAssigned, agentcontract.ServerAttemptRunning) {
		t.Fatal("assigned -> running should accept a surviving stronger observation")
	}
}

func TestStaleCommandTransitionAllowlist(t *testing.T) {
	if !isStaleCommandTransition(agentcontract.CommandExecuting, agentcontract.CommandAcked) {
		t.Fatal("executing -> acked should be treated as stale")
	}
	if isStaleCommandTransition(agentcontract.CommandAcked, agentcontract.CommandExecuting) {
		t.Fatal("acked -> executing is not an old acknowledgement")
	}
}
