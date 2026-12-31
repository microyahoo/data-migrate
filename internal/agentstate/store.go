// Package agentstate implements the Agent's local durable control state.
package agentstate

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/faultinject"
	_ "modernc.org/sqlite"
)

const schemaVersion = 3

// Queue limits are deliberately conservative defaults for the local state
// volume. Durable task events are never silently dropped; callers enter a
// degraded/draining state before the limit is exceeded.
const (
	MaxDurableEventBytes = 100 << 20
	// Keep room for terminal command/attempt events after ordinary progress and
	// config events fill the queue. Without this reserve a command can remain
	// "executing" forever while the Agent is entering degraded mode.
	DurableEventTerminalReserveBytes = 1 << 20
	MaxResultOutboxBytes             = 512 << 20
)

var (
	ErrCommandPayloadConflict = errors.New("command ID reused with different payload hash")
	ErrAttemptNotFound        = errors.New("attempt not found")
	ErrInvalidTransition      = errors.New("invalid attempt state transition")
	ErrStaleSchedulerEpoch    = errors.New("scheduler epoch is stale")
	ErrRemoteConfigConflict   = errors.New("remote config version conflicts with persisted hash")
	ErrDurableQueueFull       = errors.New("Agent durable event queue capacity exceeded")
)

const highestSchedulerEpochKey = "highest_seen_scheduler_epoch"

type Store struct {
	db     *sql.DB
	readDB *sql.DB
	faults faultinject.Injector
}

// rowQuerier is implemented by *sql.DB and *sql.Tx. The heartbeat reads run
// inside one read-only transaction so they see a single committed snapshot.
type rowQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// AgentStateSummary is the heartbeat's durable-state snapshot.
type AgentStateSummary struct {
	LastDurableSequence    uint64
	PendingDurableEvents   uint64
	HighestSchedulerEpoch  uint64
	EffectiveConfigVersion string
	PendingConfigVersion   string
}

type Option func(*Store)

func WithFaultInjector(injector faultinject.Injector) Option {
	return func(store *Store) {
		if injector != nil {
			store.faults = injector
		}
	}
}

// sqliteDSN builds a file DSN carrying connection-level pragmas. Pragmas run
// through db.Exec only apply to the physical connection that happened to serve
// the call; when database/sql recycles a connection, busy_timeout, synchronous
// and foreign_keys would silently revert to their defaults. DSN pragmas are
// re-applied by the driver on every new connection.
func sqliteDSN(path string, pragmas ...string) string {
	q := url.Values{}
	for _, pragma := range pragmas {
		q.Add("_pragma", pragma)
	}
	return (&url.URL{Scheme: "file", Path: path, RawQuery: q.Encode()}).String()
}

// Open creates or opens one Agent SQLite database. The single writer connection
// is deliberate: all durable mutations are serialized by SQLite's only writer.
// A separate read connection runs the heartbeat reads (see StateSummary).
func Open(path string, options ...Option) (*Store, error) {
	if path == ":memory:" || strings.HasPrefix(path, "file::memory:") {
		return nil, fmt.Errorf("in-memory Agent SQLite is not supported: the read connection would be a separate database")
	}
	if !filepath.IsAbs(path) {
		return nil, fmt.Errorf("Agent SQLite path %q must be absolute", path)
	}
	db, err := sql.Open("sqlite", sqliteDSN(path,
		"journal_mode(WAL)", "synchronous(FULL)", "foreign_keys(1)", "busy_timeout(5000)"))
	if err != nil {
		return nil, fmt.Errorf("open Agent SQLite: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if _, err := db.Exec(agentSchema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate Agent SQLite: %w", err)
	}
	// A process crash can leave commands marked executing even though no
	// goroutine survived. Re-arm those receipts for redelivery; commands that
	// have an execution intent are reconciled separately by Executor.Recover.
	if _, err := db.Exec(`UPDATE command_receipts SET status = 'received', updated_at = ? WHERE status = 'executing'`, formatTime(time.Now().UTC())); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("recover Agent command receipts: %w", err)
	}
	// A dedicated read connection keeps reads (notably the heartbeat's
	// EventSummary) from queueing behind a long write transaction on the
	// single writer connection. WAL allows one writer and one reader at once.
	readDB, err := sql.Open("sqlite", sqliteDSN(path, "busy_timeout(5000)", "query_only(1)"))
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("open Agent SQLite read connection: %w", err)
	}
	readDB.SetMaxOpenConns(1)
	readDB.SetMaxIdleConns(1)
	store := &Store{db: db, readDB: readDB, faults: faultinject.Noop{}}
	for _, option := range options {
		option(store)
	}
	return store, nil
}

func (s *Store) Close() error {
	if s.readDB == nil {
		return s.db.Close()
	}
	return errors.Join(s.readDB.Close(), s.db.Close())
}

// HitFault exposes the narrow crash window between an external rclone side
// effect and its SQLite checkpoint. Production uses a no-op injector; tests
// arm this point to emulate an abrupt Agent exit without writing compensating
// state that a real crash could not have written.
func (s *Store) HitFault(ctx context.Context, point faultinject.Point) error {
	return s.faults.Hit(ctx, point)
}

func (s *Store) SchemaVersion(ctx context.Context) (int, error) {
	return readSchemaVersion(ctx, s.db)
}

func readSchemaVersion(ctx context.Context, db *sql.DB) (int, error) {
	var version int
	if err := db.QueryRowContext(ctx, "SELECT MAX(version) FROM schema_migrations").Scan(&version); err != nil {
		return 0, fmt.Errorf("read Agent schema version: %w", err)
	}
	return version, nil
}

// CheckUpgradeSchema requires the local SQLite schema to match exactly so the
// previous Agent binary can reopen the ledger after an online rollback. This
// version is independent of Server schema migrations. Allow SQLite to recover
// a retained WAL or rebuild its shared memory without creating a database.
func CheckUpgradeSchema(ctx context.Context, path string) error {
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: "mode=rw&_pragma=busy_timeout(5000)"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return err
	}
	defer db.Close()
	version, err := readSchemaVersion(ctx, db)
	if err != nil {
		return err
	}
	if version != schemaVersion {
		return fmt.Errorf("online Agent upgrade requires SQLite schema %d, found %d", schemaVersion, version)
	}
	return nil
}

// ObserveSchedulerEpoch durably fences commands from older Server primaries.
// Equal epochs are accepted so command retries remain idempotent.
func (s *Store) ObserveSchedulerEpoch(ctx context.Context, epoch uint64) error {
	if epoch == 0 {
		return fmt.Errorf("scheduler epoch must be positive")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var encoded []byte
	err = tx.QueryRowContext(ctx, "SELECT value FROM agent_metadata WHERE key = ?", highestSchedulerEpochKey).Scan(&encoded)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("read highest scheduler epoch: %w", err)
	}
	var current uint64
	if err == nil {
		if len(encoded) != 8 {
			return fmt.Errorf("invalid highest scheduler epoch encoding")
		}
		current = binary.BigEndian.Uint64(encoded)
	}
	if epoch < current {
		return fmt.Errorf("%w: received %d, highest seen %d", ErrStaleSchedulerEpoch, epoch, current)
	}
	if epoch > current {
		encoded = make([]byte, 8)
		binary.BigEndian.PutUint64(encoded, epoch)
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO agent_metadata(key, value, updated_at) VALUES (?, ?, ?)
			ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at`,
			highestSchedulerEpochKey, encoded, formatTime(time.Time{})); err != nil {
			return fmt.Errorf("persist highest scheduler epoch: %w", err)
		}
	}
	return tx.Commit()
}

func (s *Store) HighestSchedulerEpoch(ctx context.Context) (uint64, error) {
	return highestSchedulerEpochRow(ctx, s.readDB)
}

func highestSchedulerEpochRow(ctx context.Context, q rowQuerier) (uint64, error) {
	var encoded []byte
	err := q.QueryRowContext(ctx, "SELECT value FROM agent_metadata WHERE key = ?", highestSchedulerEpochKey).Scan(&encoded)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if len(encoded) != 8 {
		return 0, fmt.Errorf("invalid highest scheduler epoch encoding")
	}
	return binary.BigEndian.Uint64(encoded), nil
}

type CommandReceipt struct {
	Stop                *StopIntent
	ManifestCancelJobID string
	CommandID           string
	PayloadHash         []byte
	Payload             []byte
	ReceivedAt          time.Time
}

type Attempt struct {
	AttemptID         string
	CommandID         string
	WorkerID          string
	AssignmentVersion uint64
	SchedulerEpoch    uint64
	RcloneInstanceID  string
	RcloneJobID       *int64
	State             agentcontract.AgentAttemptState
	Stage             string
	LastError         []byte
	Progress          []byte
	UpdatedAt         time.Time

	// DeferredUnsubmitted is set in snapshots while staging is unresolved.
	DeferredUnsubmitted bool
}

type ReceiveResult struct {
	Duplicate  bool
	ReceivedAt time.Time
}

// ReceiveCommand atomically records command deduplication state and the first
// attempt checkpoint. It must commit before the Agent sends a received ACK.
func (s *Store) ReceiveCommand(ctx context.Context, receipt CommandReceipt, attempt *Attempt) (ReceiveResult, error) {
	if receipt.CommandID == "" || len(receipt.PayloadHash) == 0 {
		return ReceiveResult{}, fmt.Errorf("command ID and payload hash are required")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ReceiveResult{}, err
	}
	defer tx.Rollback()

	var existingHash []byte
	var existingReceivedAt string
	err = tx.QueryRowContext(ctx,
		"SELECT payload_hash,received_at FROM command_receipts WHERE command_id = ?",
		receipt.CommandID,
	).Scan(&existingHash, &existingReceivedAt)
	switch {
	case err == nil:
		if !bytes.Equal(existingHash, receipt.PayloadHash) {
			return ReceiveResult{}, ErrCommandPayloadConflict
		}
		receivedAt, err := time.Parse(time.RFC3339Nano, existingReceivedAt)
		if err != nil {
			return ReceiveResult{}, fmt.Errorf("read command receipt time: %w", err)
		}
		return ReceiveResult{Duplicate: true, ReceivedAt: receivedAt}, tx.Commit()
	case !errors.Is(err, sql.ErrNoRows):
		return ReceiveResult{}, fmt.Errorf("read command receipt: %w", err)
	}

	receivedAt := receipt.ReceivedAt.UTC()
	if receivedAt.IsZero() {
		receivedAt = time.Now().UTC()
	}
	receivedAtText := formatTime(receivedAt)
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO command_receipts(command_id, payload_hash, payload, status, received_at, updated_at)
		VALUES (?, ?, ?, 'received', ?, ?)`,
		receipt.CommandID, receipt.PayloadHash, receipt.Payload, receivedAtText, receivedAtText,
	); err != nil {
		return ReceiveResult{}, fmt.Errorf("insert command receipt: %w", err)
	}
	if stop := receipt.Stop; stop != nil {
		if _, err := tx.ExecContext(ctx, "INSERT INTO stop_intents(command_id,attempt_id,assignment_version,scheduler_epoch) VALUES(?,?,?,?)", receipt.CommandID, stop.AttemptID, stop.AssignmentVersion, stop.SchedulerEpoch); err != nil {
			return ReceiveResult{}, err
		}
	}
	if receipt.ManifestCancelJobID != "" {
		if _, err := tx.ExecContext(ctx, `INSERT INTO manifest_cancel_intents(job_id,received_at) VALUES(?,?)
			ON CONFLICT(job_id) DO UPDATE SET received_at=excluded.received_at`, receipt.ManifestCancelJobID, receivedAtText); err != nil {
			return ReceiveResult{}, err
		}
	}
	if attempt != nil {
		if attempt.AttemptID == "" || attempt.CommandID != receipt.CommandID {
			return ReceiveResult{}, fmt.Errorf("attempt ID and matching command ID are required")
		}
		state := attempt.State
		if state == "" {
			state = agentcontract.AgentAttemptReceived
		}
		updatedAt := attempt.UpdatedAt.UTC()
		if updatedAt.IsZero() {
			updatedAt = receivedAt
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO task_attempts(
				attempt_id, command_id, worker_id, assignment_version, scheduler_epoch,
				rclone_instance_id, state, stage, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			attempt.AttemptID, attempt.CommandID, attempt.WorkerID,
			attempt.AssignmentVersion, attempt.SchedulerEpoch, attempt.RcloneInstanceID,
			state, attempt.Stage, formatTime(updatedAt),
		); err != nil {
			return ReceiveResult{}, fmt.Errorf("insert attempt checkpoint: %w", err)
		}
	}
	if err := s.faults.Hit(ctx, faultinject.AgentCommandReceiptBeforeCommit); err != nil {
		return ReceiveResult{}, err
	}
	if err := tx.Commit(); err != nil {
		return ReceiveResult{}, fmt.Errorf("commit command receipt: %w", err)
	}
	return ReceiveResult{ReceivedAt: receivedAt}, nil
}

type ExecutionIntent struct {
	Starting          *AttemptTransition
	AttemptID         string
	CommandID         string
	AssignmentVersion uint64
	SchedulerEpoch    uint64
	RcloneInstanceID  string
	RcloneGroup       string
	CreatedAt         time.Time
}

// BeginExecution commits the starting intent before an rclone side effect.
func (s *Store) BeginExecution(ctx context.Context, intent ExecutionIntent) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var current agentcontract.AgentAttemptState
	var commandID string
	var assignmentVersion, schedulerEpoch uint64
	err = tx.QueryRowContext(ctx, `
		SELECT state, command_id, assignment_version, scheduler_epoch
		FROM task_attempts WHERE attempt_id = ?`, intent.AttemptID).
		Scan(&current, &commandID, &assignmentVersion, &schedulerEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrAttemptNotFound
	}
	if err != nil {
		return err
	}
	if commandID != intent.CommandID || assignmentVersion != intent.AssignmentVersion || schedulerEpoch != intent.SchedulerEpoch {
		return fmt.Errorf("execution intent fencing fields do not match persisted attempt")
	}
	if !agentcontract.CanTransitionAgentAttempt(current, agentcontract.AgentAttemptStarting) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, current, agentcontract.AgentAttemptStarting)
	}
	var stopped bool
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM stop_intents WHERE attempt_id=? AND assignment_version=? AND scheduler_epoch=?)", intent.AttemptID, intent.AssignmentVersion, intent.SchedulerEpoch).Scan(&stopped); err != nil {
		return err
	}
	if stopped {
		return ErrStopRequested
	}
	createdAt := intent.CreatedAt.UTC()
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO execution_intents(
			attempt_id, command_id, assignment_version, scheduler_epoch,
			rclone_instance_id, rclone_group, state, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, 'starting', ?, ?)`,
		intent.AttemptID, intent.CommandID, intent.AssignmentVersion, intent.SchedulerEpoch,
		intent.RcloneInstanceID, intent.RcloneGroup, formatTime(createdAt), formatTime(createdAt),
	); err != nil {
		return fmt.Errorf("insert execution intent: %w", err)
	}
	if intent.Starting != nil {
		if intent.Starting.AttemptID != intent.AttemptID || intent.Starting.To != agentcontract.AgentAttemptStarting {
			return fmt.Errorf("starting observation does not match execution intent")
		}
		if _, err := s.transitionAttempt(ctx, tx, *intent.Starting); err != nil {
			return err
		}
	} else if _, err := tx.ExecContext(ctx,
		"UPDATE task_attempts SET state = 'starting', updated_at = ? WHERE attempt_id = ?",
		formatTime(createdAt), intent.AttemptID,
	); err != nil {
		return fmt.Errorf("mark attempt starting: %w", err)
	}
	if err := s.faults.Hit(ctx, faultinject.AgentIntentBeforeCommit); err != nil {
		return err
	}
	return tx.Commit()
}

// MarkRunning atomically attaches the rclone-local ID to the Agent records.
func (s *Store) MarkRunning(ctx context.Context, attemptID, rcloneInstanceID string, rcloneJobID int64, updatedAt time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	current, err := attemptState(ctx, tx, attemptID)
	if err != nil {
		return err
	}
	if !agentcontract.CanTransitionAgentAttempt(current, agentcontract.AgentAttemptRunning) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, current, agentcontract.AgentAttemptRunning)
	}
	updatedAt = normalizedTime(updatedAt)
	result, err := tx.ExecContext(ctx, `
		UPDATE execution_intents
		SET state = 'running', rclone_instance_id = ?, rclone_job_id = ?, updated_at = ?
		WHERE attempt_id = ?`, rcloneInstanceID, rcloneJobID, formatTime(updatedAt), attemptID)
	if err != nil {
		return fmt.Errorf("mark intent running: %w", err)
	}
	if rows, _ := result.RowsAffected(); rows != 1 {
		return ErrAttemptNotFound
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE task_attempts
		SET state = 'running', rclone_instance_id = ?, rclone_job_id = ?, updated_at = ?
		WHERE attempt_id = ?`, rcloneInstanceID, rcloneJobID, formatTime(updatedAt), attemptID); err != nil {
		return fmt.Errorf("mark attempt running: %w", err)
	}
	if err := s.faults.Hit(ctx, faultinject.AgentJobIDBeforeCommit); err != nil {
		return err
	}
	return tx.Commit()
}

// MarkRunningAndEnqueueEvent makes the local rclone Job ID checkpoint and the
// durable job_started event visible together after the RC start side effect.
func (s *Store) MarkRunningAndEnqueueEvent(ctx context.Context, attemptID, rcloneInstanceID string, rcloneJobID int64, event DurableEvent) (uint64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	current, err := attemptState(ctx, tx, attemptID)
	if err != nil {
		return 0, err
	}
	if !agentcontract.CanTransitionAgentAttempt(current, agentcontract.AgentAttemptRunning) {
		return 0, fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, current, agentcontract.AgentAttemptRunning)
	}
	createdAt := normalizedTime(event.CreatedAt)
	result, err := tx.ExecContext(ctx, `
		UPDATE execution_intents
		SET state = 'running', rclone_instance_id = ?, rclone_job_id = ?, updated_at = ?
		WHERE attempt_id = ?`, rcloneInstanceID, rcloneJobID, formatTime(createdAt), attemptID)
	if err != nil {
		return 0, fmt.Errorf("mark intent running: %w", err)
	}
	if rows, _ := result.RowsAffected(); rows != 1 {
		return 0, ErrAttemptNotFound
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE task_attempts SET state = 'running', rclone_instance_id = ?, rclone_job_id = ?, updated_at = ?
		WHERE attempt_id = ?`, rcloneInstanceID, rcloneJobID, formatTime(createdAt), attemptID); err != nil {
		return 0, fmt.Errorf("mark attempt running: %w", err)
	}
	sequence, err := enqueueEvent(ctx, tx, event)
	if err != nil {
		return 0, err
	}
	if err := s.faults.Hit(ctx, faultinject.AgentJobIDBeforeCommit); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit running attempt event: %w", err)
	}
	return sequence, nil
}

type AttemptTransition struct {
	AttemptID string
	// ExpectedFrom, when non-empty, prevents observational updates such as
	// progress from undoing a concurrent stopping transition.
	ExpectedFrom []agentcontract.AgentAttemptState
	To           agentcontract.AgentAttemptState
	Stage        string
	LastError    []byte
	Progress     []byte
	AgentEpoch   string
	EventID      string
	EventType    string
	Payload      []byte
	CreatedAt    time.Time
}

// TransitionAttemptAndEnqueueEvent commits the state and its durable event in
// one transaction. The returned sequence is scoped to AgentEpoch.
func (s *Store) TransitionAttemptAndEnqueueEvent(ctx context.Context, change AttemptTransition) (uint64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	sequence, err := s.transitionAttempt(ctx, tx, change)
	if err != nil {
		return 0, err
	}
	return sequence, tx.Commit()
}

func (s *Store) transitionAttempt(ctx context.Context, tx *sql.Tx, change AttemptTransition) (uint64, error) {
	current, err := attemptState(ctx, tx, change.AttemptID)
	if err != nil {
		return 0, err
	}
	if len(change.ExpectedFrom) > 0 {
		matched := false
		for _, expected := range change.ExpectedFrom {
			matched = matched || current == expected
		}
		if !matched {
			return 0, fmt.Errorf("%w: expected %v, found %s", ErrInvalidTransition, change.ExpectedFrom, current)
		}
	}
	if !agentcontract.CanTransitionAgentAttempt(current, change.To) {
		return 0, fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, current, change.To)
	}
	createdAt := normalizedTime(change.CreatedAt)
	if _, err := tx.ExecContext(ctx, `
		UPDATE task_attempts
		SET state = ?, stage = ?, last_error = ?, progress = ?, updated_at = ?
		WHERE attempt_id = ?`,
		change.To, change.Stage, change.LastError, change.Progress, formatTime(createdAt), change.AttemptID,
	); err != nil {
		return 0, fmt.Errorf("update attempt and event state: %w", err)
	}
	limit := uint64(MaxDurableEventBytes - DurableEventTerminalReserveBytes)
	if isTerminalAttemptState(change.To) {
		limit = MaxDurableEventBytes
	}
	sequence, err := enqueueEventWithLimit(ctx, tx, DurableEvent{
		AgentEpoch: change.AgentEpoch, EventID: change.EventID, AttemptID: change.AttemptID,
		EventType: change.EventType, Payload: change.Payload, CreatedAt: createdAt,
	}, limit)
	if err != nil {
		return 0, err
	}
	if err := s.faults.Hit(ctx, faultinject.AgentDurableEventBeforeCommit); err != nil {
		return 0, err
	}
	return sequence, nil
}

func isTerminalAttemptState(state agentcontract.AgentAttemptState) bool {
	return state == agentcontract.AgentAttemptSucceeded || state == agentcontract.AgentAttemptFailed ||
		state == agentcontract.AgentAttemptCanceled || state == agentcontract.AgentAttemptInterrupted
}

// TransitionAttempt updates the local attempt snapshot without appending an
// event to the durable outbox. It is used for best-effort progress updates:
// the latest state remains available to snapshots, while transient progress
// samples may be dropped when the control stream is unavailable.
func (s *Store) TransitionAttempt(ctx context.Context, change AttemptTransition) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	current, err := attemptState(ctx, tx, change.AttemptID)
	if err != nil {
		return err
	}
	if len(change.ExpectedFrom) > 0 {
		matched := false
		for _, expected := range change.ExpectedFrom {
			matched = matched || current == expected
		}
		if !matched {
			return fmt.Errorf("%w: expected %v, found %s", ErrInvalidTransition, change.ExpectedFrom, current)
		}
	}
	if !agentcontract.CanTransitionAgentAttempt(current, change.To) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, current, change.To)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE task_attempts
		SET state = ?, stage = ?, last_error = ?, progress = ?, updated_at = ?
		WHERE attempt_id = ?`, change.To, change.Stage, change.LastError, change.Progress,
		formatTime(normalizedTime(change.CreatedAt)), change.AttemptID); err != nil {
		return fmt.Errorf("update attempt state: %w", err)
	}
	return tx.Commit()
}

type DurableEvent struct {
	AgentEpoch      string
	DurableSequence uint64
	EventID         string
	AttemptID       string
	EventType       string
	Payload         []byte
	CreatedAt       time.Time
}

type RecoverableAttempt struct {
	Attempt
	CommandPayload         []byte
	IntentRcloneInstanceID string
	RcloneGroup            string
}

// ListRecoverableAttempts returns non-terminal attempts together with their
// original command and optional execution intent for process-start recovery.
func (s *Store) ListRecoverableAttempts(ctx context.Context) ([]RecoverableAttempt, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT a.attempt_id, a.command_id, a.worker_id, a.assignment_version,
		       a.scheduler_epoch, a.rclone_instance_id, a.rclone_job_id, a.state,
		       a.stage, a.last_error, a.progress, a.updated_at, c.payload,
		       COALESCE(i.rclone_instance_id, ''), COALESCE(i.rclone_group, '')
		FROM task_attempts a
		JOIN command_receipts c ON c.command_id = a.command_id
		LEFT JOIN execution_intents i ON i.attempt_id = a.attempt_id
		WHERE a.state NOT IN ('succeeded', 'failed', 'canceled', 'interrupted')
		ORDER BY a.updated_at, a.attempt_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var attempts []RecoverableAttempt
	for rows.Next() {
		var item RecoverableAttempt
		var jobID sql.NullInt64
		var updatedAt string
		if err := rows.Scan(
			&item.AttemptID, &item.CommandID, &item.WorkerID, &item.AssignmentVersion,
			&item.SchedulerEpoch, &item.RcloneInstanceID, &jobID, &item.State,
			&item.Stage, &item.LastError, &item.Progress, &updatedAt, &item.CommandPayload,
			&item.IntentRcloneInstanceID, &item.RcloneGroup,
		); err != nil {
			return nil, err
		}
		if jobID.Valid {
			item.RcloneJobID = &jobID.Int64
		}
		item.UpdatedAt, err = time.Parse(time.RFC3339Nano, updatedAt)
		if err != nil {
			return nil, fmt.Errorf("parse recoverable attempt time %q: %w", updatedAt, err)
		}
		attempts = append(attempts, item)
	}
	return attempts, rows.Err()
}

type txExecer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func enqueueEvent(ctx context.Context, tx txExecer, event DurableEvent) (uint64, error) {
	return enqueueEventWithLimit(ctx, tx, event, MaxDurableEventBytes-DurableEventTerminalReserveBytes)
}

func enqueueEventWithLimit(ctx context.Context, tx txExecer, event DurableEvent, limit uint64) (uint64, error) {
	if event.AgentEpoch == "" || event.EventID == "" || event.EventType == "" {
		return 0, fmt.Errorf("event epoch, ID and type are required")
	}
	var used int64
	if err := tx.QueryRowContext(ctx, "SELECT COALESCE(SUM(length(payload)), 0) FROM event_outbox").Scan(&used); err != nil {
		return 0, fmt.Errorf("measure durable event queue: %w", err)
	}
	if used < 0 || uint64(used)+uint64(len(event.Payload)) > limit {
		return 0, ErrDurableQueueFull
	}
	var sequence uint64
	if err := tx.QueryRowContext(ctx, `
		INSERT INTO event_sequences(agent_epoch, next_sequence) VALUES (?, 2)
		ON CONFLICT(agent_epoch) DO UPDATE SET next_sequence = next_sequence + 1
		RETURNING next_sequence - 1`, event.AgentEpoch).Scan(&sequence); err != nil {
		return 0, fmt.Errorf("allocate durable event sequence: %w", err)
	}
	payload := event.Payload
	if payload == nil {
		payload = []byte{}
	}
	// The attempt_id column is a local denormalized index into task_attempts;
	// the authoritative attempt_id travels inside the proto payload. Worker-scope
	// commands (diff/inventory/list) never create a local task_attempts row yet
	// still carry a server-assigned attempt_id, so writing it here would violate
	// the foreign key and permanently block the command's terminal result —
	// leaving the command stuck executing and redelivered forever. Store the
	// column only when the attempt actually exists locally; otherwise NULL.
	var attemptID any
	if event.AttemptID != "" {
		var exists bool
		if err := tx.QueryRowContext(ctx,
			"SELECT EXISTS(SELECT 1 FROM task_attempts WHERE attempt_id = ?)", event.AttemptID).Scan(&exists); err != nil {
			return 0, fmt.Errorf("check attempt for durable event: %w", err)
		}
		if exists {
			attemptID = event.AttemptID
		}
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO event_outbox(agent_epoch, durable_sequence, event_id, attempt_id, event_type, payload, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`, event.AgentEpoch, sequence, event.EventID,
		attemptID, event.EventType, payload, formatTime(event.CreatedAt)); err != nil {
		return 0, fmt.Errorf("enqueue durable event: %w", err)
	}
	return sequence, nil
}

// EnqueueEvent persists a durable event that does not itself change attempt
// state, such as a command result.
func (s *Store) EnqueueEvent(ctx context.Context, event DurableEvent) (uint64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	sequence, err := enqueueEvent(ctx, tx, event)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit durable event: %w", err)
	}
	return sequence, nil
}

// CompleteCommandAndEnqueueEvent makes a command terminal exactly once. The
// receipt persists the outcome separately — completed on success, failed
// otherwise — so a redelivered command can be ACKed with its true terminal
// state instead of a misleading "completed", and a duplicate delivery never
// produces a second result event.
func (s *Store) CompleteCommandAndEnqueueEvent(ctx context.Context, commandID string, success bool, event DurableEvent) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	changed, err := completeCommand(ctx, tx, commandID, success, event)
	if err != nil {
		return false, err
	}
	if changed {
		if err := s.faults.Hit(ctx, faultinject.AgentDurableEventBeforeCommit); err != nil {
			return false, err
		}
	}
	return changed, tx.Commit()
}

func completeCommand(ctx context.Context, tx *sql.Tx, commandID string, success bool, event DurableEvent) (bool, error) {
	var status string
	if err := tx.QueryRowContext(ctx, "SELECT status FROM command_receipts WHERE command_id = ?", commandID).Scan(&status); err != nil {
		return false, err
	}
	if status == "completed" || status == "failed" {
		return false, nil
	}
	if _, err := enqueueEventWithLimit(ctx, tx, event, MaxDurableEventBytes); err != nil {
		return false, err
	}
	terminal := "completed"
	if !success {
		terminal = "failed"
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE command_receipts SET status = ?, result = ?, updated_at = ?
		WHERE command_id = ?`, terminal, event.Payload, formatTime(time.Now().UTC()), commandID); err != nil {
		return false, err
	}
	return true, nil
}

// ClaimCommandExecution atomically transfers a receipt from received to
// executing. Only the caller that returns true may start the command's
// side-effecting work; duplicate deliveries observe false and must wait for
// the original result.
func (s *Store) ClaimCommandExecution(ctx context.Context, commandID string) (bool, error) {
	if commandID == "" {
		return false, fmt.Errorf("command ID is required")
	}
	result, err := s.db.ExecContext(ctx, `
		UPDATE command_receipts SET status = 'executing', updated_at = ?
		WHERE command_id = ? AND status = 'received'
		AND NOT EXISTS (SELECT 1 FROM deferred_unsubmitted d WHERE d.command_id=command_receipts.command_id)`, formatTime(time.Now().UTC()), commandID)
	if err != nil {
		return false, err
	}
	rows, err := result.RowsAffected()
	return rows == 1, err
}

// ReleaseUpgradeObservation allows the next delivery to read a detached
// upgrade's receipt after a bounded observation returned without a result.
func (s *Store) ReleaseUpgradeObservation(ctx context.Context, commandID string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE command_receipts SET status='received', updated_at=?
		WHERE command_id=? AND status='executing'`, formatTime(time.Now().UTC()), commandID)
	return err
}

// CommandStatus returns the durable receipt state for ACK diagnostics and
// duplicate-delivery handling.
func (s *Store) CommandStatus(ctx context.Context, commandID string) (string, error) {
	var status string
	if err := s.db.QueryRowContext(ctx, "SELECT status FROM command_receipts WHERE command_id = ?", commandID).Scan(&status); err != nil {
		return "", err
	}
	return status, nil
}

// CommandFinished reports whether the command reached any terminal receipt
// state (completed or failed). A finished command must not be re-executed on
// redelivery; the receipt ACK carries the terminal state instead.
func (s *Store) CommandFinished(ctx context.Context, commandID string) (bool, error) {
	var status string
	if err := s.db.QueryRowContext(ctx, "SELECT status FROM command_receipts WHERE command_id = ?", commandID).Scan(&status); err != nil {
		return false, err
	}
	return status == "completed" || status == "failed", nil
}

func (s *Store) ListEventEpochs(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT DISTINCT agent_epoch FROM event_outbox ORDER BY agent_epoch")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var epochs []string
	for rows.Next() {
		var epoch string
		if err := rows.Scan(&epoch); err != nil {
			return nil, err
		}
		epochs = append(epochs, epoch)
	}
	return epochs, rows.Err()
}

func (s *Store) EventSummary(ctx context.Context, currentEpoch string) (lastSequence, pending uint64, err error) {
	return eventSummaryRow(ctx, s.readDB, currentEpoch)
}

func eventSummaryRow(ctx context.Context, q rowQuerier, currentEpoch string) (lastSequence, pending uint64, err error) {
	if err := q.QueryRowContext(ctx, `
		SELECT COALESCE((SELECT next_sequence - 1 FROM event_sequences WHERE agent_epoch = ?), 0),
		       (SELECT COUNT(*) FROM event_outbox)`, currentEpoch).Scan(&lastSequence, &pending); err != nil {
		return 0, 0, fmt.Errorf("read durable event summary: %w", err)
	}
	return lastSequence, pending, nil
}

// StateSummary reads the three heartbeat values from one read-only transaction
// on the dedicated read connection. A long write transaction can no longer
// block the heartbeat, and all three values come from the same snapshot
// instead of three independent autocommit reads.
func (s *Store) StateSummary(ctx context.Context, currentEpoch string) (AgentStateSummary, error) {
	tx, err := s.readDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return AgentStateSummary{}, err
	}
	defer tx.Rollback()
	last, pending, err := eventSummaryRow(ctx, tx, currentEpoch)
	if err != nil {
		return AgentStateSummary{}, fmt.Errorf("state summary: durable events: %w", err)
	}
	highest, err := highestSchedulerEpochRow(ctx, tx)
	if err != nil {
		return AgentStateSummary{}, fmt.Errorf("state summary: highest scheduler epoch: %w", err)
	}
	config, err := remoteConfigStateRow(ctx, tx)
	if err != nil {
		return AgentStateSummary{}, fmt.Errorf("state summary: remote config: %w", err)
	}
	return AgentStateSummary{
		LastDurableSequence:    last,
		PendingDurableEvents:   pending,
		HighestSchedulerEpoch:  highest,
		EffectiveConfigVersion: config.EffectiveVersion,
		PendingConfigVersion:   config.DesiredVersion,
	}, nil
}

// DurableUsage returns the durable event count and encoded payload bytes.
// It runs on the dedicated read connection: the heartbeat's Degraded check
// must not queue behind a long-running write transaction on the single writer.
func (s *Store) DurableUsage(ctx context.Context) (pending, bytes uint64, err error) {
	var count, size int64
	if err := s.readDB.QueryRowContext(ctx, `
		SELECT COUNT(*), COALESCE(SUM(length(payload)), 0) FROM event_outbox`).Scan(&count, &size); err != nil {
		return 0, 0, err
	}
	if count < 0 {
		count = 0
	}
	if size < 0 {
		size = 0
	}
	return uint64(count), uint64(size), nil
}

func (s *Store) ListEventsAfter(ctx context.Context, agentEpoch string, sequence uint64, limit int) ([]DurableEvent, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT agent_epoch, durable_sequence, event_id, COALESCE(attempt_id, ''), event_type, payload, created_at
		FROM event_outbox
		WHERE agent_epoch = ? AND durable_sequence > ?
		ORDER BY durable_sequence
		LIMIT ?`, agentEpoch, sequence, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	events := make([]DurableEvent, 0)
	for rows.Next() {
		var event DurableEvent
		var createdAt string
		if err := rows.Scan(
			&event.AgentEpoch, &event.DurableSequence, &event.EventID, &event.AttemptID,
			&event.EventType, &event.Payload, &createdAt,
		); err != nil {
			return nil, err
		}
		event.CreatedAt, err = time.Parse(time.RFC3339Nano, createdAt)
		if err != nil {
			return nil, fmt.Errorf("parse durable event time %q: %w", createdAt, err)
		}
		events = append(events, event)
	}
	return events, rows.Err()
}

// AckEvents deletes only events from the explicitly acknowledged Agent epoch.
func (s *Store) AckEvents(ctx context.Context, agentEpoch string, lastContiguousSequence uint64) (int64, error) {
	result, err := s.db.ExecContext(ctx,
		"DELETE FROM event_outbox WHERE agent_epoch = ? AND durable_sequence <= ?",
		agentEpoch, lastContiguousSequence,
	)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

func (s *Store) GetAttempt(ctx context.Context, attemptID string) (Attempt, error) {
	var attempt Attempt
	var jobID sql.NullInt64
	var updatedAt string
	err := s.db.QueryRowContext(ctx, `
		SELECT attempt_id, command_id, worker_id, assignment_version, scheduler_epoch,
		       rclone_instance_id, rclone_job_id, state, stage, last_error, progress, updated_at
		FROM task_attempts WHERE attempt_id = ?`, attemptID).Scan(
		&attempt.AttemptID, &attempt.CommandID, &attempt.WorkerID,
		&attempt.AssignmentVersion, &attempt.SchedulerEpoch, &attempt.RcloneInstanceID,
		&jobID, &attempt.State, &attempt.Stage, &attempt.LastError, &attempt.Progress,
		&updatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return Attempt{}, ErrAttemptNotFound
	}
	if err != nil {
		return Attempt{}, err
	}
	if jobID.Valid {
		attempt.RcloneJobID = &jobID.Int64
	}
	attempt.UpdatedAt, err = time.Parse(time.RFC3339Nano, updatedAt)
	if err != nil {
		return Attempt{}, fmt.Errorf("parse attempt update time %q: %w", updatedAt, err)
	}
	return attempt, nil
}

// ListSnapshotAttempts returns the attempts a reconnect snapshot reports: every
// unfinished attempt, plus finished ones whose events are still in event_outbox
// and whose outcome is not already queued for byte-bounded replay.
//
// A finished attempt whose events were ACKed is already known to the Server,
// and re-sending it only costs: the Server re-locks every attempt in the
// snapshot on every reconnect, and a production Worker was sending 1874 of them
// per retry. One with unACKed events is different. If its terminal event keeps
// failing on the Server, the snapshot is the only other path that can close the
// attempt and release the Worker's capacity, so it stays in until the ACK. The
// outbox is byte-capped, which keeps this part of the snapshot bounded too.
func (s *Store) ListSnapshotAttempts(ctx context.Context) ([]Attempt, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT a.attempt_id, a.command_id, a.worker_id, a.assignment_version, a.scheduler_epoch,
		       a.rclone_instance_id, a.rclone_job_id, a.state, a.stage, COALESCE(d.detail, a.last_error),
		       a.progress, a.updated_at, d.command_id IS NOT NULL
		FROM task_attempts a LEFT JOIN deferred_unsubmitted d ON d.command_id=a.command_id AND d.from_state=a.state
		WHERE a.state NOT IN ('succeeded', 'failed', 'canceled', 'interrupted')
		   OR (EXISTS (SELECT 1 FROM event_outbox o WHERE o.attempt_id = a.attempt_id)
		       AND NOT EXISTS (SELECT 1 FROM attempt_outcomes r WHERE r.attempt_id = a.attempt_id))
		ORDER BY a.updated_at, a.attempt_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var attempts []Attempt
	for rows.Next() {
		var attempt Attempt
		var jobID sql.NullInt64
		var updatedAt string
		if err := rows.Scan(
			&attempt.AttemptID, &attempt.CommandID, &attempt.WorkerID,
			&attempt.AssignmentVersion, &attempt.SchedulerEpoch, &attempt.RcloneInstanceID,
			&jobID, &attempt.State, &attempt.Stage, &attempt.LastError, &attempt.Progress, &updatedAt, &attempt.DeferredUnsubmitted,
		); err != nil {
			return nil, err
		}
		if jobID.Valid {
			attempt.RcloneJobID = &jobID.Int64
		}
		attempt.UpdatedAt, err = time.Parse(time.RFC3339Nano, updatedAt)
		if err != nil {
			return nil, fmt.Errorf("parse attempt update time %q: %w", updatedAt, err)
		}
		attempts = append(attempts, attempt)
	}
	return attempts, rows.Err()
}

type txQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func attemptState(ctx context.Context, q txQueryer, attemptID string) (agentcontract.AgentAttemptState, error) {
	var state agentcontract.AgentAttemptState
	if err := q.QueryRowContext(ctx, "SELECT state FROM task_attempts WHERE attempt_id = ?", attemptID).Scan(&state); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", ErrAttemptNotFound
		}
		return "", err
	}
	return state, nil
}

func normalizedTime(value time.Time) time.Time {
	if value.IsZero() {
		return time.Now().UTC()
	}
	return value.UTC()
}

func formatTime(value time.Time) string {
	return normalizedTime(value).Format(time.RFC3339Nano)
}

// PruneTerminalAttempts deletes attempts that reached a terminal state more
// than retention ago, together with the rows that reference them.
//
// Nothing else ever removes task_attempts: the Agent inserts one row per shard
// execution, so the table grows for the lifetime of the installation and slows
// every full scan of it. Finished attempts are only useful for post-mortem
// inspection, so a bounded history is enough.
//
// An attempt that still has rows in event_outbox is never pruned, however old.
// Those rows are exactly the events the Server has not ACKed yet (AckEvents is
// the only thing that deletes them), so dropping one would lose a terminal
// result and leave a hole in the durable sequence that wedges the Server's
// contiguous cursor for every later event. This is what a Worker that was
// offline longer than the retention looks like, so it must stay safe.
//
// execution_intents carries a foreign key to task_attempts and foreign_keys is
// ON, so it is cleared in the same transaction and before the attempts.
// command_receipts is left alone: it is the dedup ledger for redelivered
// commands and has its own lifecycle.
func (s *Store) PruneTerminalAttempts(ctx context.Context, now time.Time, retention time.Duration) (int, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if retention <= 0 {
		return 0, nil
	}
	cutoff := formatTime(now.UTC().Add(-retention))
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	const prunable = `
		state IN ('succeeded', 'failed', 'canceled', 'interrupted') AND updated_at < ?
		AND NOT EXISTS (SELECT 1 FROM event_outbox o WHERE o.attempt_id = task_attempts.attempt_id)
		AND NOT EXISTS (SELECT 1 FROM attempt_outcomes a WHERE a.attempt_id = task_attempts.attempt_id)`
	if _, err := tx.ExecContext(ctx, `DELETE FROM stop_intents WHERE attempt_id IN
		(SELECT attempt_id FROM task_attempts WHERE `+prunable+`)`, cutoff); err != nil {
		return 0, fmt.Errorf("prune stop intents: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM copy_steps WHERE finished=1 AND EXISTS
		(SELECT 1 FROM command_receipts c WHERE c.command_id=copy_steps.command_id AND c.status IN ('completed','failed') AND c.updated_at < ?)`, cutoff); err != nil {
		return 0, fmt.Errorf("prune copy steps: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM manifest_cancel_intents WHERE received_at < ?", cutoff); err != nil {
		return 0, fmt.Errorf("prune manifest cancellation intents: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM execution_intents WHERE attempt_id IN (
			SELECT attempt_id FROM task_attempts WHERE `+prunable+`
		)`, cutoff); err != nil {
		return 0, fmt.Errorf("prune execution_intents: %w", err)
	}
	result, err := tx.ExecContext(ctx, `DELETE FROM task_attempts WHERE `+prunable, cutoff)
	if err != nil {
		return 0, fmt.Errorf("prune task_attempts: %w", err)
	}
	removed, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return int(removed), nil
}

// SetAttemptUpdatedAtForTest rewrites an attempt's updated_at. Retention is the
// only consumer of that column, so a test that exercises a cutoff needs to age
// a row without waiting for wall-clock time to pass.
func (s *Store) SetAttemptUpdatedAtForTest(ctx context.Context, attemptID string, updatedAt time.Time) error {
	_, err := s.db.ExecContext(ctx,
		"UPDATE task_attempts SET updated_at = ? WHERE attempt_id = ?",
		formatTime(updatedAt), attemptID)
	return err
}

// CommandCompletion contains the command receipt and its serialized outbox event.
type CommandCompletion struct {
	CommandID string
	Success   bool
	Event     DurableEvent
}

// FinishAttempt commits the terminal observation, result data and associated
// receipts together. The caller may retry the whole operation after rollback.
func (s *Store) FinishAttempt(ctx context.Context, change AttemptTransition, start CommandCompletion, stop *CommandCompletion, sizeID string, sizeData []byte, report []byte) error {
	if !isTerminalAttemptState(change.To) {
		return fmt.Errorf("expected terminal attempt state, got %s", change.To)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if len(report) > 0 || change.To == agentcontract.AgentAttemptInterrupted {
		var pending string
		var payload []byte
		err := tx.QueryRowContext(ctx, pendingStopQuery, change.AttemptID).Scan(&pending, &payload)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if (pending != "" && (stop == nil || stop.CommandID != pending)) || (pending == "" && stop != nil) {
			return ErrStopIntentChanged
		}
	}
	if sizeID != "" {
		id, err := persistResult(ctx, tx, sizeID, start.CommandID, "size", "application/json", sizeData, time.Now().Add(defaultResultTTL))
		if err != nil {
			return err
		}
		if id != sizeID {
			return fmt.Errorf("size result identity changed for %s", start.CommandID)
		}
	}
	if _, err := s.transitionAttempt(ctx, tx, change); err != nil {
		return err
	}
	if len(report) > 0 {
		if err := requireResultCapacity(ctx, tx, len(report)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO attempt_outcomes(outcome_id,attempt_id,report) VALUES(?,?,?)`, change.EventID, change.AttemptID, report); err != nil {
			return err
		}
	}
	if _, err := completeCommand(ctx, tx, start.CommandID, start.Success, start.Event); err != nil {
		return err
	}
	if stop != nil {
		if _, err := completeCommand(ctx, tx, stop.CommandID, stop.Success, stop.Event); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// PendingOutcomes rotates a bounded page so one unresolved assignment cannot
// prevent newer completions from being delivered. A send attempt never deletes it.
func (s *Store) PendingOutcomes(ctx context.Context) ([][]byte, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT outcome_id,report FROM attempt_outcomes ORDER BY last_sent,outcome_id LIMIT 32`)
	if err != nil {
		return nil, err
	}
	var ids []string
	var reports [][]byte
	for rows.Next() {
		var id string
		var report []byte
		if err := rows.Scan(&id, &report); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, id)
		reports = append(reports, report)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for _, id := range ids {
		if _, err := tx.ExecContext(ctx, "UPDATE attempt_outcomes SET last_sent=? WHERE outcome_id=?", time.Now().UnixMicro(), id); err != nil {
			return nil, err
		}
	}
	return reports, tx.Commit()
}

func (s *Store) ConfirmOutcomes(ctx context.Context, ids []string) error {
	if len(ids) > 32 {
		return fmt.Errorf("too many attempt result confirmations")
	}
	if len(ids) == 0 {
		return nil
	}
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	_, err := s.db.ExecContext(ctx, "DELETE FROM attempt_outcomes WHERE outcome_id IN ("+
		strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")+")", args...)
	return err
}
