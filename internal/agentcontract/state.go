// Package agentcontract contains executable control-plane contracts shared by
// the future Agent and Server implementations. It is intentionally independent
// of the legacy scheduler models while the Agent path is built in parallel.
package agentcontract

import (
	"slices"
	"strings"
)

// AgentAttemptState is the Agent's persisted view of one execution attempt.
type AgentAttemptState string

const RcloneUpgradeCapability = "rclone_upgrade_v1"
const AgentUpgradeCapability = "agent_upgrade_v1"
const IndependentRCDCapability = "independent_rcd_v1"
const ManifestCancelWaitCapability = "manifest_cancel_wait_v1"
const LocalOwnershipCapability = "local_ownership_v1"
const ManifestUploadFetchCapability = "manifest_upload_fetch_v1"
const ManifestDirCapability = "manifest_dir_v1"
const ManifestDirGCCapability = "manifest_dir_gc_v1"

// InsightDirGCCapability gates the insight-tasks/<job> sweep. It is separate
// from ManifestDirGCCapability so a region whose Agents are only upgraded to
// the manifest-version sweep does not receive a command they cannot decode
// during a rolling upgrade.
const InsightDirGCCapability = "insight_dir_gc_v1"

// MinServerEnvelopeBytes leaves room for inline paths and control framing.
const MinServerEnvelopeBytes = 2 << 20

const (
	AgentAttemptReceived    AgentAttemptState = "received"
	AgentAttemptStarting    AgentAttemptState = "starting"
	AgentAttemptRunning     AgentAttemptState = "running"
	AgentAttemptUnknown     AgentAttemptState = "unknown"
	AgentAttemptStopping    AgentAttemptState = "stopping"
	AgentAttemptSucceeded   AgentAttemptState = "succeeded"
	AgentAttemptFailed      AgentAttemptState = "failed"
	AgentAttemptCanceled    AgentAttemptState = "canceled"
	AgentAttemptInterrupted AgentAttemptState = "interrupted"
)

// ServerAttemptState is the Server's authoritative view of one attempt.
type ServerAttemptState string

const (
	ServerAttemptAssigned        ServerAttemptState = "assigned"
	ServerAttemptStarting        ServerAttemptState = "starting"
	ServerAttemptRunning         ServerAttemptState = "running"
	ServerAttemptCancelRequested ServerAttemptState = "cancel_requested"
	ServerAttemptStopping        ServerAttemptState = "stopping"
	ServerAttemptUnknown         ServerAttemptState = "unknown"
	ServerAttemptSucceeded       ServerAttemptState = "succeeded"
	ServerAttemptFailed          ServerAttemptState = "failed"
	ServerAttemptCanceled        ServerAttemptState = "canceled"
	ServerAttemptInterrupted     ServerAttemptState = "interrupted"
)

// CommandState tracks durable Server-to-Agent command delivery separately
// from the business attempt state.
type CommandState string

const (
	CommandPending   CommandState = "pending"
	CommandSent      CommandState = "sent"
	CommandAcked     CommandState = "acked"
	CommandExecuting CommandState = "executing"
	CommandUnknown   CommandState = "unknown"
	CommandCompleted CommandState = "completed"
	CommandFailed    CommandState = "failed"
	CommandExpired   CommandState = "expired"
)

// nonTerminalCommandStatuses is the single source for "the command may still
// change". It backs the shard_events retention guard: an event whose command is
// still in this set must not be deleted. CommandCompleted/Failed/Expired are
// terminal (no outgoing transition in commandTransitions).
var nonTerminalCommandStatuses = [...]CommandState{
	CommandPending, CommandSent, CommandAcked, CommandExecuting, CommandUnknown,
}

// NonTerminalCommandStatuses lists every status whose command has not reached a
// terminal outcome.
func NonTerminalCommandStatuses() []CommandState {
	return slices.Clone(nonTerminalCommandStatuses[:])
}

// terminalCommandStatuses is the single source for "the command will never
// change again". It backs the terminal agent_commands retention cleanup.
var terminalCommandStatuses = [...]CommandState{
	CommandCompleted, CommandFailed, CommandExpired,
}

// TerminalCommandStatuses lists every status whose command reached a terminal
// outcome.
func TerminalCommandStatuses() []CommandState {
	return slices.Clone(terminalCommandStatuses[:])
}

// CommandStatusSQLList renders statuses as a SQL IN-list fragment, such as
// 'pending','sent'. It is only ever called with this package's constant
// statuses, never with user input; callers interpolate the fragment instead of
// binding a text[] so a partial index with the same predicate still matches
// under a generic plan.
func CommandStatusSQLList(statuses []CommandState) string {
	parts := make([]string, len(statuses))
	for i, status := range statuses {
		parts[i] = "'" + string(status) + "'"
	}
	return strings.Join(parts, ",")
}

// NonTerminalCommandStatusSQL is the SQL IN-list for the non-terminal set,
// generated from the single Go source. Package-level so the cleanup and delivery
// queries do not rebuild it per call (same pattern as store.activeShardStatusIn).
var NonTerminalCommandStatusSQL = CommandStatusSQLList(NonTerminalCommandStatuses())

// TerminalCommandStatusSQL is the SQL IN-list for the terminal set, generated
// from the single Go source so the partial retention index and the cleanup
// predicate stay in sync.
var TerminalCommandStatusSQL = CommandStatusSQLList(TerminalCommandStatuses())

// ShardState is the Server's aggregate state for a Shard. Retrying a terminal
// Shard is a separate operation that creates a new attempt; snapshots cannot
// perform that transition.
type ShardState string

const (
	ShardPending     ShardState = "pending"
	ShardAssigned    ShardState = "assigned"
	ShardRunning     ShardState = "running"
	ShardUnknown     ShardState = "unknown"
	ShardSucceeded   ShardState = "succeeded"
	ShardFailed      ShardState = "failed"
	ShardCanceled    ShardState = "canceled"
	ShardInterrupted ShardState = "interrupted"
)

// TaskState is the user-visible aggregate state.
type TaskState string

const (
	TaskPending         TaskState = "pending"
	TaskRunning         TaskState = "running"
	TaskCancelRequested TaskState = "cancel_requested"
	TaskSucceeded       TaskState = "succeeded"
	TaskFailed          TaskState = "failed"
	TaskCanceled        TaskState = "canceled"
)

var agentAttemptTransitions = transitionSet[AgentAttemptState]{
	AgentAttemptReceived:    {AgentAttemptStarting, AgentAttemptStopping, AgentAttemptFailed, AgentAttemptCanceled},
	AgentAttemptStarting:    {AgentAttemptRunning, AgentAttemptUnknown, AgentAttemptStopping, AgentAttemptFailed, AgentAttemptCanceled, AgentAttemptInterrupted},
	AgentAttemptRunning:     {AgentAttemptUnknown, AgentAttemptStopping, AgentAttemptSucceeded, AgentAttemptFailed, AgentAttemptInterrupted},
	AgentAttemptUnknown:     {AgentAttemptStarting, AgentAttemptRunning, AgentAttemptStopping, AgentAttemptSucceeded, AgentAttemptFailed, AgentAttemptCanceled, AgentAttemptInterrupted},
	AgentAttemptStopping:    {AgentAttemptSucceeded, AgentAttemptRunning, AgentAttemptUnknown, AgentAttemptFailed, AgentAttemptCanceled, AgentAttemptInterrupted},
	AgentAttemptSucceeded:   {},
	AgentAttemptFailed:      {},
	AgentAttemptCanceled:    {},
	AgentAttemptInterrupted: {},
}

var serverAttemptTransitions = transitionSet[ServerAttemptState]{
	ServerAttemptAssigned:        {ServerAttemptStarting, ServerAttemptCancelRequested, ServerAttemptUnknown, ServerAttemptFailed, ServerAttemptInterrupted},
	ServerAttemptStarting:        {ServerAttemptRunning, ServerAttemptCancelRequested, ServerAttemptUnknown, ServerAttemptFailed, ServerAttemptInterrupted},
	ServerAttemptRunning:         {ServerAttemptCancelRequested, ServerAttemptUnknown, ServerAttemptSucceeded, ServerAttemptFailed, ServerAttemptInterrupted},
	ServerAttemptCancelRequested: {ServerAttemptSucceeded, ServerAttemptStopping, ServerAttemptRunning, ServerAttemptUnknown, ServerAttemptFailed, ServerAttemptCanceled, ServerAttemptInterrupted},
	ServerAttemptStopping:        {ServerAttemptSucceeded, ServerAttemptRunning, ServerAttemptUnknown, ServerAttemptFailed, ServerAttemptCanceled, ServerAttemptInterrupted},
	ServerAttemptUnknown:         {ServerAttemptStarting, ServerAttemptRunning, ServerAttemptCancelRequested, ServerAttemptStopping, ServerAttemptSucceeded, ServerAttemptFailed, ServerAttemptCanceled, ServerAttemptInterrupted},
	ServerAttemptSucceeded:       {},
	ServerAttemptFailed:          {},
	ServerAttemptCanceled:        {},
	ServerAttemptInterrupted:     {},
}

var commandTransitions = transitionSet[CommandState]{
	// pending/sent may jump straight to a terminal state: the receipt ACK
	// and the command_result event are the Agent's authoritative outcome, and
	// the intermediate acked/executing observations can be lost (stream
	// teardown before the ACK was processed). Refusing the jump would wedge
	// the command forever at sent and, through applyDurableEvent, block the
	// worker's durable event cursor behind the rejected event.
	CommandPending:   {CommandSent, CommandExpired, CommandFailed, CommandCompleted},
	CommandSent:      {CommandAcked, CommandUnknown, CommandCompleted, CommandFailed},
	CommandAcked:     {CommandExecuting, CommandUnknown, CommandCompleted, CommandFailed},
	CommandExecuting: {CommandUnknown, CommandCompleted, CommandFailed},
	CommandUnknown:   {CommandSent, CommandAcked, CommandExecuting, CommandCompleted, CommandFailed, CommandExpired},
	CommandCompleted: {},
	CommandFailed:    {},
	CommandExpired:   {},
}

type transitionSet[T comparable] map[T][]T

func (s transitionSet[T]) allows(from, to T) bool {
	if from == to {
		return true
	}
	for _, candidate := range s[from] {
		if candidate == to {
			return true
		}
	}
	return false
}

func CanTransitionAgentAttempt(from, to AgentAttemptState) bool {
	return agentAttemptTransitions.allows(from, to)
}

func CanTransitionServerAttempt(from, to ServerAttemptState) bool {
	return serverAttemptTransitions.allows(from, to)
}

// CanReconcileServerAttempt allows a snapshot to close gaps left by missing
// intermediate observations while preserving the same state graph. Terminal
// states have no outgoing edges, so they can never be resurrected.
func CanReconcileServerAttempt(from, to ServerAttemptState) bool {
	if from == to {
		return true
	}
	visited := map[ServerAttemptState]bool{from: true}
	queue := []ServerAttemptState{from}
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		for _, next := range serverAttemptTransitions[current] {
			if next == to {
				return true
			}
			if !visited[next] {
				visited[next] = true
				queue = append(queue, next)
			}
		}
	}
	return false
}

func CanTransitionCommand(from, to CommandState) bool {
	return commandTransitions.allows(from, to)
}
