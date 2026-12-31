package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/microyahoo/dataflux/internal/agentcontract"
)

var (
	ErrLeaseLost           = errors.New("scheduler lease is not held")
	ErrStaleSchedulerEpoch = errors.New("scheduler epoch is stale")
	ErrStaleAssignment     = errors.New("assignment version is stale")
	ErrCommandConflict     = errors.New("command id conflicts with persisted command")
	// ErrCommandPayloadRejected marks an Agent command payload PostgreSQL can
	// never store (SQLSTATE class 22, data exception). The same payload fails
	// identically on every retry, so dispatchers must fail the work instead of
	// requeueing it.
	ErrCommandPayloadRejected = errors.New("agent command payload rejected by the database")
	ErrEventConflict          = errors.New("event id or durable sequence conflicts with persisted event")
	ErrInvalidTransition      = errors.New("state transition is invalid")
)

// AgentUnitOfWork is the transactional persistence boundary required by the
// Agent control path. Implementations must commit every documented group of
// writes atomically and return only after the transaction is durable.
type AgentUnitOfWork interface {
	WaitingWorkerUpgrades(context.Context) ([]WaitingWorkerUpgrade, error)
	CreateAssignmentAndCommand(context.Context, CreateAssignmentAndCommandParams) error
	CreateAttemptCommand(context.Context, CreateAttemptCommandParams) error
	CreateAgentCommand(context.Context, CreateAgentCommandParams) ([]string, error)
	GetAgentCommandOutcome(context.Context, string) (AgentCommandOutcome, error)
	AcceptDurableEvent(context.Context, AcceptDurableEventParams) (AcceptDurableEventResult, error)
	AdvanceCommandFromReconciliation(context.Context, AdvanceCommandParams) error
	// FailUndeliverableCommand closes a command that can never be sent and, when
	// it belongs to an attempt, terminalizes that attempt and its shard
	// atomically so the scheduler can retry or finalize through its normal path.
	FailUndeliverableCommand(context.Context, FailUndeliverableCommandParams) (FailUndeliverableCommandResult, error)
	// AcquireOrRenewLease must compare expiry and calculate the new expiry
	// with the PostgreSQL clock (NOW()), never the Server Pod's local clock.
	AcquireOrRenewLease(context.Context, AcquireOrRenewLeaseParams) (SchedulerLease, error)
	UpdateConnectionCAS(context.Context, UpdateConnectionParams) (bool, error)
	FinishRcloneUpgrade(context.Context, RcloneUpgradeReconcileParams) ([]AcceptDurableEventResult, error)
	ListCommandsForDelivery(context.Context, ListCommandsForDeliveryParams) ([]AgentCommand, error)
	RecordCommandDelivery(context.Context, RecordCommandDeliveryParams) (bool, error)
	ResetWorkerCommandDelivery(context.Context, ResetWorkerCommandDeliveryParams) error
	AcceptSnapshot(context.Context, AcceptSnapshotParams) (AcceptSnapshotResult, error)
}

// AgentHistoryStore exposes the durable execution history used by the task
// details API. It is intentionally read-only and separate from AgentUnitOfWork
// so API queries cannot accidentally participate in command/event writes.
type AgentHistoryStore interface {
	ListTaskErrorEvents(context.Context, ListTaskErrorEventsParams) ([]TaskErrorEvent, int, error)
}

// ShardAttemptHistoryStore lists the persisted attempts behind a shard. It is
// read-only so task-detail log queries cannot mutate scheduling state.
type ShardAttemptHistoryStore interface {
	ListShardAttempts(context.Context, string) ([]ShardAttempt, error)
}

type ShardAttempt struct {
	AttemptID     string
	AttemptNumber int
	WorkerID      string
	Status        string
	Stage         string
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

type ListTaskErrorEventsParams struct {
	TaskID  string
	ShardID string
	Offset  int
	Limit   int
}

// TaskErrorEvent is a persisted Agent error joined with its task execution
// identifiers. ErrorDetail remains raw JSON until the API applies its strict
// response allowlist and redaction policy.
type TaskErrorEvent struct {
	EventID       string
	EventType     string
	TaskID        string
	ShardID       string
	AttemptID     string
	AttemptNumber int
	CommandID     string
	WorkerID      string
	AgentEpoch    string
	Stage         string
	AttemptStatus string
	ErrorDetail   json.RawMessage
	OccurredAt    time.Time
}

type CreateAgentCommandParams struct {
	UpgradeBatchID string
	LeaseKey       string
	LeaseOwner     string
	SchedulerEpoch uint64
	WorkerID       string
	CommandID      string
	CommandScope   string
	CommandType    string
	Payload        json.RawMessage
	PayloadHash    []byte
	Deadline       *time.Time
	CreatedAt      time.Time
}

type AgentCommandOutcome struct {
	CommandID  string
	Status     agentcontract.CommandState
	LastError  json.RawMessage
	ResultID   string
	ResultType string
	// ContentType describes ResultData when the Agent streamed it.
	ContentType string
	ResultData  []byte
	// Complete reports that the command has an outcome the caller may act on.
	Complete bool
	// AwaitingResultEvent reports a terminal command whose sequenced
	// command_result event has not been received yet: the status came from the
	// receipt ACK, which carries no detail or result. Callers keep polling;
	// GetAgentCommandOutcome ends the wait at the command deadline or after
	// commandResultEventWait, whichever the caller's own deadline allows. Its
	// doc comment explains the message ordering this absorbs.
	AwaitingResultEvent bool
	// ResultEventMissing reports that the command was closed for its caller
	// without its command_result event: the wait window or the command deadline
	// expired first. The outcome may still be sitting in the Worker's durable
	// outbox, so LastError describes an unknown result rather than an Agent
	// failure to explain.
	ResultEventMissing bool
}

type CreateAttemptCommandParams struct {
	LeaseKey                 string
	LeaseOwner               string
	SchedulerEpoch           uint64
	AssignmentSchedulerEpoch uint64
	ShardID                  string
	AttemptID                string
	WorkerID                 string
	AssignmentVersion        uint64
	CommandID                string
	CommandType              string
	Payload                  json.RawMessage
	PayloadHash              []byte
	Deadline                 *time.Time
	CreatedAt                time.Time
}

// AgentResultStore persists resumable, chunked command results. It is kept as
// a separate interface so control-plane implementations can adopt result
// streaming independently from the command/event transaction boundary.
type AgentResultStore interface {
	AcceptResultChunk(context.Context, AcceptResultChunkParams) (AcceptResultChunkResult, error)
	ListResultResumes(context.Context, string) ([]ResultResumeCursor, error)
}

// LeaseReleaser enables a graceful primary to shorten failover without
// weakening forced-crash fencing. Implementations release only when owner and
// epoch still match the current unexpired Lease.
type LeaseReleaser interface {
	ReleaseLease(context.Context, ReleaseLeaseParams) (bool, error)
}

type AcceptResultChunkParams struct {
	ResultID    string
	WorkerID    string
	CommandID   string
	ResultType  string
	ContentType string
	ChunkIndex  uint64
	Data        []byte
	Checksum    []byte
	EndOfFile   bool
	TotalChunks uint64
	TotalBytes  uint64
	ReceivedAt  time.Time
}

type AcceptResultChunkResult struct {
	Duplicate           bool
	Complete            bool
	HasContiguousChunk  bool
	LastContiguousChunk uint64
}

type ResultResumeCursor struct {
	ResultID            string
	LastContiguousChunk uint64
}

type SnapshotAttempt struct {
	Report            json.RawMessage
	AttemptID         string
	AssignmentVersion uint64
	SchedulerEpoch    uint64
	State             agentcontract.ServerAttemptState
	Progress          json.RawMessage
	LastError         json.RawMessage
}

type AcceptSnapshotParams struct {
	OutcomesOnly           bool
	SnapshotID             string
	WorkerID               string
	AgentEpoch             string
	ConnectionID           string
	RcloneInstanceID       string
	EffectiveConfigVersion string
	PendingConfigVersion   string
	Payload                json.RawMessage
	Attempts               []SnapshotAttempt
	ReceivedAt             time.Time
}

type AcceptSnapshotResult struct {
	ConfirmedOutcomes []string
	Advanced          int
	Ignored           int
	Attempts          []AcceptDurableEventResult
	// WorkerChanged reports that the snapshot rewrote the workers row
	// (config versions or released capacity).
	WorkerChanged bool
}

type AgentCommand struct {
	BoundToStateStore bool
	CommandID         string
	WorkerID          string
	CommandScope      string
	AttemptID         string
	AssignmentVersion uint64
	SchedulerEpoch    uint64
	CommandType       string
	Payload           json.RawMessage
	PayloadHash       []byte
	RetryCount        int
	Deadline          *time.Time
	// CreatedAt / UpdatedAt order the commands chronologically.
	//
	// Without them "the most recent command" can only be guessed from CommandID,
	// which is a random UUID: comparing those picks an arbitrary row, so a
	// takeover could collect a superseded skip result instead of the real one.
	CreatedAt time.Time
	UpdatedAt time.Time
	// Status is the lifecycle state of the command row. ListCommandsForDelivery
	// does not need it (every row it returns is deliverable), but the insight
	// resume sweep does: a non-terminal command means the delivery layer is
	// still driving the task, while a terminal one means the result arrived and
	// nobody applied it.
	Status string
}

// ListAgentCommandsForWorkerParams selects the recent commands for one Worker,
// whatever their state.
type ListAgentCommandsForWorkerParams struct {
	WorkerID string
	// JobID filters to the commands of one manifest job.
	//
	// Filtering in SQL rather than in Go is what makes this exact. Fetching a
	// Worker's recent commands and filtering client-side needs a row cap, and with
	// a cap a busy Worker can push the relevant command out of the window -- the
	// sweep would then see "no command at all" and re-dispatch a task that is
	// still executing.
	JobID string
	// Since bounds the scan.
	Since time.Time
}

type ListCommandsForDeliveryParams struct {
	ConnectionID string
	WorkerID     string
	Now          time.Time
	Limit        int
}

type RecordCommandDeliveryParams struct {
	ConnectionID string
	CommandID    string
	NextRetryAt  time.Time
	UpdatedAt    time.Time
}

type ResetWorkerCommandDeliveryParams struct {
	WorkerID  string
	UpdatedAt time.Time
}

type CreateAssignmentAndCommandParams struct {
	RequireLocalOwnership bool
	LeaseKey              string
	LeaseOwner            string
	SchedulerEpoch        uint64
	ShardID               string
	AttemptID             string
	AttemptNumber         int
	WorkerID              string
	WorkerShardLimit      int
	AssignmentVersion     uint64
	CommandID             string
	CommandType           string
	Payload               json.RawMessage
	PayloadHash           []byte
	Deadline              *time.Time
	CreatedAt             time.Time
}

type AcceptDurableEventParams struct {
	WorkerID          string
	AgentEpoch        string
	DurableSequence   uint64
	EventID           string
	EventType         string
	AttemptID         string
	AssignmentVersion uint64
	SchedulerEpoch    uint64
	CommandID         string
	Payload           json.RawMessage
	ReceivedAt        time.Time
}

type AcceptDurableEventResult struct {
	// RetryDecided means the shard retry policy was applied in the terminal transaction.
	RetryDecided           bool
	OutcomeAlreadySettled  bool
	Duplicate              bool
	LastContiguousSequence uint64
	AttemptID              string
	ShardID                string
	TaskID                 string
	WorkerID               string
	AttemptState           agentcontract.ServerAttemptState
	CommandState           agentcontract.CommandState
	// GapSkipped reports that this call advanced the contiguous cursor past a
	// sequence gap whose missing events were permanently unavailable (the
	// Agent replays its whole unacknowledged outbox every second, so a hole
	// still open after durableEventGapSkipAfter can never close). GapFrom/
	// GapTo bound the skipped range; the Server logs it so operators can
	// reconcile the lost event effects.
	GapSkipped      bool
	GapFromSequence uint64
	GapToSequence   uint64
	// StaleTransitions counts replayed events that were accepted and advanced
	// the cursor but did not rewrite a newer authoritative state.
	StaleTransitions int
	// WorkerChanged reports that an applied event (including buffered events
	// drained by this call) rewrote the workers row.
	WorkerChanged bool
}

type AdvanceCommandParams struct {
	WorkerID, ConnectionID string
	CommandID              string
	From                   agentcontract.CommandState
	To                     agentcontract.CommandState
	Reason                 string
	UpdatedAt              time.Time
}

type FailUndeliverableCommandParams struct {
	CommandID string
	// WorkerID is the lock key for the same per-worker reconciliation lock the
	// durable-event and snapshot transactions take before their row locks.
	WorkerID string
	// ErrorDetail is written to agent_commands.last_error and the attempt/shard
	// error_detail. It should be a JSON object with user_message/technical_message.
	ErrorDetail json.RawMessage
	// UserMessage becomes shards.last_error, which is what the task UI shows.
	UserMessage string
	UpdatedAt   time.Time
}

type FailUndeliverableCommandResult struct {
	RetryDecided bool
	CommandState agentcontract.CommandState
	AttemptID    string
	ShardID      string
	TaskID       string
	WorkerID     string
	AttemptState agentcontract.ServerAttemptState
	// AttemptTerminated signals a current assignment that needs a scheduler
	// notification. Closing an obsolete attempt alone does not trigger one.
	AttemptTerminated bool
}

type AcquireOrRenewLeaseParams struct {
	LeaseKey      string
	Owner         string
	ExpectedEpoch uint64
	TTL           time.Duration
}

type SchedulerLease struct {
	LeaseKey  string
	Owner     string
	Epoch     uint64
	ExpiresAt time.Time
}

type ReleaseLeaseParams struct {
	LeaseKey string
	Owner    string
	Epoch    uint64
}

type UpdateConnectionParams struct {
	AvailableAgentVersion     string
	StateStoreID              string
	HealthState, HealthReason string
	WorkerID                  string
	ExpectedConnectionID      string
	ConnectionID              string
	AgentEpoch                string
	NodeUID                   string
	AgentVersion              string
	RcloneVersion             string
	RcloneInstanceID          string
	ProtocolVersion           uint32
	Capabilities              []string
	Connected                 bool
	UpdatedAt                 time.Time
}
