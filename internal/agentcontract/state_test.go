package agentcontract

import "testing"

func TestAttemptTerminalStatesCannotBeResurrected(t *testing.T) {
	for _, terminal := range []AgentAttemptState{
		AgentAttemptSucceeded,
		AgentAttemptFailed,
		AgentAttemptCanceled,
		AgentAttemptInterrupted,
	} {
		for _, target := range []AgentAttemptState{
			AgentAttemptReceived,
			AgentAttemptStarting,
			AgentAttemptRunning,
			AgentAttemptUnknown,
			AgentAttemptStopping,
		} {
			if CanTransitionAgentAttempt(terminal, target) {
				t.Fatalf("terminal Agent attempt transition %s -> %s is allowed", terminal, target)
			}
		}
	}

	for _, terminal := range []ServerAttemptState{
		ServerAttemptSucceeded,
		ServerAttemptFailed,
		ServerAttemptCanceled,
		ServerAttemptInterrupted,
	} {
		if CanTransitionServerAttempt(terminal, ServerAttemptRunning) {
			t.Fatalf("terminal Server attempt transition %s -> running is allowed", terminal)
		}
	}
}

func TestCommandDeadlineTransitions(t *testing.T) {
	if !CanTransitionCommand(CommandPending, CommandExpired) {
		t.Fatal("a never-sent pending command must be expirable")
	}
	if CanTransitionCommand(CommandSent, CommandExpired) {
		t.Fatal("a sent command must become unknown before it can expire")
	}
	if !CanTransitionCommand(CommandSent, CommandUnknown) {
		t.Fatal("a sent command with an uncertain ACK must become unknown")
	}
	if !CanTransitionCommand(CommandUnknown, CommandExpired) {
		t.Fatal("reconciliation must be able to prove an unknown command expired unreceived")
	}
}

func TestCommandTerminalOutcomeTransitions(t *testing.T) {
	// The receipt ACK and the command_result event carry the Agent's
	// authoritative outcome. The intermediate acked/executing observations can
	// be lost, so a command stuck at sent (or pending) must reach its terminal
	// state directly instead of wedging forever.
	for _, from := range []CommandState{CommandPending, CommandSent, CommandAcked, CommandExecuting, CommandUnknown} {
		for _, to := range []CommandState{CommandCompleted, CommandFailed} {
			if !CanTransitionCommand(from, to) {
				t.Fatalf("command outcome transition %s -> %s must be allowed", from, to)
			}
		}
	}
	// Terminal states must never transition to a DIFFERENT state; the same-state
	// case is the idempotent no-op allowed by the transition set.
	if CanTransitionCommand(CommandCompleted, CommandFailed) || CanTransitionCommand(CommandFailed, CommandCompleted) ||
		CanTransitionCommand(CommandExpired, CommandCompleted) || CanTransitionCommand(CommandExpired, CommandFailed) {
		t.Fatal("terminal command states must never transition to a different terminal state")
	}
}

func TestCancelRequiresDurableOutcome(t *testing.T) {
	if CanTransitionServerAttempt(ServerAttemptRunning, ServerAttemptCanceled) {
		t.Fatal("running -> canceled bypasses cancel_requested and the durable result")
	}
	if !CanTransitionServerAttempt(ServerAttemptRunning, ServerAttemptCancelRequested) {
		t.Fatal("running -> cancel_requested must be valid")
	}
	if !CanTransitionServerAttempt(ServerAttemptCancelRequested, ServerAttemptStopping) {
		t.Fatal("cancel_requested -> stopping must be valid")
	}
	if !CanTransitionServerAttempt(ServerAttemptStopping, ServerAttemptCanceled) {
		t.Fatal("stopping -> canceled must be valid after the durable event")
	}
	if !CanTransitionServerAttempt(ServerAttemptStopping, ServerAttemptRunning) {
		t.Fatal("a confirmed cancel failure must be able to restore running")
	}
}

func TestUnknownCanConvergeButTerminalCannot(t *testing.T) {
	for _, target := range []ServerAttemptState{
		ServerAttemptRunning,
		ServerAttemptSucceeded,
		ServerAttemptFailed,
		ServerAttemptCanceled,
		ServerAttemptInterrupted,
	} {
		if !CanTransitionServerAttempt(ServerAttemptUnknown, target) {
			t.Fatalf("unknown -> %s must be valid during reconciliation", target)
		}
	}
	if CanTransitionServerAttempt(ServerAttemptSucceeded, ServerAttemptUnknown) {
		t.Fatal("a succeeded attempt must not be made unknown by a stale snapshot")
	}
}

func TestSnapshotReconciliationUsesReachabilityWithoutRevivingTerminal(t *testing.T) {
	if !CanReconcileServerAttempt(ServerAttemptAssigned, ServerAttemptRunning) ||
		!CanReconcileServerAttempt(ServerAttemptAssigned, ServerAttemptSucceeded) {
		t.Fatal("snapshot reconciliation cannot close a valid forward state gap")
	}
	if CanReconcileServerAttempt(ServerAttemptSucceeded, ServerAttemptRunning) ||
		CanReconcileServerAttempt(ServerAttemptFailed, ServerAttemptAssigned) {
		t.Fatal("snapshot reconciliation can revive a terminal attempt")
	}
}
