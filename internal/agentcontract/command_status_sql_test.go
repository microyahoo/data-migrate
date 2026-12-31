package agentcontract

import (
	"slices"
	"testing"
)

// TestNonTerminalCommandStatusesCoverEveryState pins the classification used by
// the shard_events retention guard. A new non-terminal state that is not listed
// here would let CleanupObservations prune events of a command that is still
// running.
func TestNonTerminalCommandStatusesCoverEveryState(t *testing.T) {
	nonTerminal := NonTerminalCommandStatuses()
	terminal := TerminalCommandStatuses()
	if len(nonTerminal)+len(terminal) != len(commandTransitions) {
		t.Fatalf("classified %d non-terminal + %d terminal states, commandTransitions has %d",
			len(nonTerminal), len(terminal), len(commandTransitions))
	}
	for state := range commandTransitions {
		inNonTerminal := slices.Contains(nonTerminal, state)
		inTerminal := slices.Contains(terminal, state)
		if inNonTerminal == inTerminal {
			t.Fatalf("command state %q must be exactly one of non-terminal/terminal (non-terminal=%t terminal=%t)",
				state, inNonTerminal, inTerminal)
		}
		// Terminality is structural: only terminal states have no outgoing edge.
		if inTerminal && len(commandTransitions[state]) != 0 {
			t.Fatalf("terminal state %q has outgoing transitions: %v", state, commandTransitions[state])
		}
	}
}

// TestNonTerminalCommandStatusSQLMatchesTheStatusSet pins the rendered IN-list to
// the Go set so a change to one without the other cannot slip through. The
// value is generated, so this is a regression guard rather than a source of truth.
func TestNonTerminalCommandStatusSQLMatchesTheStatusSet(t *testing.T) {
	want := CommandStatusSQLList(NonTerminalCommandStatuses())
	if want != NonTerminalCommandStatusSQL {
		t.Fatalf("NonTerminalCommandStatusSQL = %q, want %q", NonTerminalCommandStatusSQL, want)
	}
}

func TestTerminalCommandStatusSQLMatchesTheStatusSet(t *testing.T) {
	want := CommandStatusSQLList(TerminalCommandStatuses())
	if want != TerminalCommandStatusSQL {
		t.Fatalf("TerminalCommandStatusSQL = %q, want %q", TerminalCommandStatusSQL, want)
	}
}
