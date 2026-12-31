package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/faultinject"
)

const maxServerResultBytes = 512 << 20

func (p *PG) CreateAgentCommand(ctx context.Context, params CreateAgentCommandParams) ([]string, error) {
	epoch, err := uint64ToInt64("scheduler epoch", params.SchedulerEpoch)
	if err != nil {
		return nil, err
	}
	if params.LeaseKey == "" || params.LeaseOwner == "" || epoch <= 0 || params.WorkerID == "" ||
		params.CommandID == "" || params.CommandType == "" || len(params.Payload) == 0 ||
		len(params.PayloadHash) == 0 || !json.Valid(params.Payload) {
		return nil, fmt.Errorf("create Agent command: required field is empty or invalid")
	}
	switch params.CommandScope {
	case "worker", "config", "runtime":
	default:
		return nil, fmt.Errorf("create Agent command: unsupported scope %q", params.CommandScope)
	}
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("begin Agent command transaction: %w", err)
	}
	defer tx.Rollback(ctx)
	isCancel := params.CommandType == "cancel_manifest_operation"
	if isCancel {
		// Reusing a cancellation may update an existing command row. Order
		// this against event reconciliation and the lost-ledger procedure.
		if err := lockWorkerReconcile(ctx, tx, params.WorkerID); err != nil {
			return nil, err
		}
	}
	if err := requireLease(ctx, tx, params.LeaseKey, params.LeaseOwner, epoch); err != nil {
		return nil, err
	}
	var connectionState, nodeUID, ledger string
	if err := tx.QueryRow(ctx, `SELECT connection_state,node_uid,state_store_id FROM workers WHERE id = $1 AND deleted_at IS NULL FOR UPDATE`, params.WorkerID).Scan(&connectionState, &nodeUID, &ledger); err != nil && !(params.UpgradeBatchID != "" && errors.Is(err, pgx.ErrNoRows)) {
		return nil, fmt.Errorf("lock Agent worker %s: %w", params.WorkerID, err)
	}
	var commandIDs []string
	if params.UpgradeBatchID != "" {
		if err := admitBatchUpgrade(ctx, tx, params, epoch, nodeUID, ledger); err != nil {
			return nil, err
		}
	} else if isCancel {
		commandIDs, err = createManifestCancelCommands(ctx, tx, params, epoch, connectionState, nodeUID, ledger)
		if err != nil {
			return nil, err
		}
	} else if params.CommandType == "upgrade_agent" {
		var waiting bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM worker_upgrade_batch_items WHERE worker_id=$1 AND decision='waiting')`, params.WorkerID).Scan(&waiting); err != nil {
			return nil, err
		}
		if waiting {
			return nil, ErrUpgradeConflict
		}
		commandIDs, err = queueWorkerUpgrade(ctx, tx, params, epoch, nodeUID, ledger)
		if err != nil {
			return nil, err
		}
	} else {
		if connectionState != "connected" {
			return nil, fmt.Errorf("worker %s is not connected", params.WorkerID)
		}
		if err := insertAgentCommand(ctx, tx, params, epoch, nodeUID, ledger); err != nil {
			return nil, err
		}
		commandIDs = []string{params.CommandID}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit Agent command transaction: %w", err)
	}
	if err := p.faults.Hit(ctx, faultinject.ServerCommandAfterCommitBeforeSend); err != nil {
		return nil, err
	}
	return commandIDs, nil
}

func insertAgentCommand(ctx context.Context, tx pgx.Tx, params CreateAgentCommandParams, epoch int64, node, ledger string) error {
	if _, err := tx.Exec(ctx, `
		INSERT INTO agent_commands (
			command_id, worker_id, command_scope, resource_type, resource_id,
			scheduler_epoch, command_type, payload, payload_hash, status,
			expires_at, created_at, updated_at, bound_node_uid, bound_state_store_id
		) VALUES ($1, $2, $3, 'worker', $2, $4, $5, $6::jsonb, $7, 'pending', $8, $9, $9, NULLIF($10,''),NULLIF($11,''))`,
		params.CommandID, params.WorkerID, params.CommandScope, epoch, params.CommandType,
		params.Payload, params.PayloadHash, params.Deadline, nonZeroTime(params.CreatedAt), node, ledger); err != nil {
		return commandPersistError(fmt.Errorf("persist Agent command %s: %w", params.CommandID, err))
	}
	return nil
}

const (
	// commandResultEventWait bounds how long a terminal command may wait for
	// its sequenced command_result event before the outcome is reported as
	// missing. It has to outlast a backed-up Agent outbox: on 2026-11-25
	// the event landed 30s after the command was created, at least 18s after
	// the terminal receipt ACK, while the outbox was already backing up.
	// Callers with a shorter budget (the 5s fs/stat probe, a 30s manifest
	// build) never observe this bound: their own deadline ends the wait first
	// and they report a timeout, not a lost event.
	commandResultEventWait = 60 * time.Second

	// commandClosedByServer marks a command the Server closed itself
	// (FailUndeliverableCommand). Such a command never reached the Agent and
	// will never have a command_result event, so the reader must not wait for
	// one.
	commandClosedByServer = "server"
)

// GetAgentCommandOutcome reports the Agent's outcome for one command.
//
// The outcome is the Agent's sequenced command_result event, not the command
// row's status: the two are written by different messages that can arrive in
// either order.
//
//	message               seq?  recorded by                                carries
//	--------------------  ----  -----------------------------------------  -----------------------------
//	receipt ACK (term.)   no    AdvanceCommandFromReconciliation           status only, never the detail
//	command_result event  yes   AcceptDurableEvent, then applyDurableEvent  status + error detail/result
//
// The ACK is an unsequenced reply on the control stream. The event waits in the
// Agent's SQLite outbox behind its durable sequence (docs/agent-data-plane.md
// §4.1), so a backed-up outbox delays the event while the ACK goes straight
// through:
//
//	t0  Server creates the command (pending)
//	t1  Agent executes it and enqueues command_result seq=N
//	t2  Server re-delivers it (its first ACK was lost); the Agent answers with
//	    an ACK carrying its persisted terminal state instead of re-running
//	t3  Server sets status=failed, last_error stays NULL      <- not an outcome
//	t4  command_result seq=N recorded (and applied), last_error written <- the outcome
//
// Treating t3 as an outcome broke single-file scans on 2026-11-25. The scan
// rewrites a source into a file_list task by matching "is a file not a
// directory" in the Agent's error text; the placeholder produced before the
// event arrived did not contain it, so the scan failed instead of copying the
// file (command c560a9f2: the caller was handed the placeholder 12s before the
// detail landed, behind a 30s outbox backlog; 311 scans failed that way).
//
// "Recorded" is not "applied": AcceptDurableEvent inserts the shard_events row
// and applyDurableEvent updates the command from it, but applyDurableEvent
// refuses to move a terminal command to a *different* terminal state. An event
// that arrives after the ACK closed the command in another state therefore
// stays recorded with last_error still empty. That is why the check below only
// proves the event was received; a received-but-stale event leaves the outcome
// exactly as the ACK left it.
//
// Rule: a terminal command is complete for its caller only once its
// command_result event has been received, or once it can no longer arrive —
// the command deadline passed, or commandResultEventWait elapsed since the
// terminal write. The Server writes terminal states without an event only for
// expiry (its own decision) and FailUndeliverableCommand (closed_by='server').
// Ledger-bound manifest cancellation and stopping a settled assignment
// have no result payload. A terminal receipt confirms completion.
func (p *PG) GetAgentCommandOutcome(ctx context.Context, commandID string) (AgentCommandOutcome, error) {
	result := AgentCommandOutcome{CommandID: commandID}
	var status string
	var commandExpired, resultEventReceived, withinResultEventWait bool
	var closedBy, attemptStatus string
	var sizeReport []byte
	var awaitingSize, completeOnReceipt bool
	if err := p.pool.QueryRow(ctx, `
		SELECT c.status, COALESCE(c.last_error, 'null'::jsonb), COALESCE(c.expires_at <= NOW(), false),
		       EXISTS (SELECT 1 FROM shard_events e
		               WHERE e.command_id = c.command_id AND e.event_type = 'command_result'),
		       closed_by,
		       COALESCE(NOW() - c.updated_at < $2::int * interval '1 second', true),
		       a.rcd_outcome, COALESCE(a.status,''),
		       EXISTS(SELECT 1 FROM independent_rcd_assignments WHERE command_id=c.command_id AND c.command_type='start_size'),
		       c.bound_state_store_id IS NOT NULL AND c.command_type='cancel_manifest_operation'
		FROM agent_commands c LEFT JOIN shard_attempts a ON a.attempt_id=c.attempt_id AND c.command_type='start_size'
		WHERE c.command_id = $1`,
		commandID, int(commandResultEventWait/time.Second)).
		Scan(&status, &result.LastError, &commandExpired, &resultEventReceived, &closedBy, &withinResultEventWait, &sizeReport, &attemptStatus, &awaitingSize, &completeOnReceipt); err != nil {
		return result, fmt.Errorf("read Agent command %s: %w", commandID, err)
	}
	result.Status = agentcontract.CommandState(status)

	if awaitingSize {
		return result, nil
	}
	if len(sizeReport) > 0 && attemptStatus == "succeeded" {
		var report outcomeIdentity
		if err := json.Unmarshal(sizeReport, &report); err != nil {
			return result, err
		}
		result.Complete, result.Status = true, agentcontract.CommandCompleted
		result.ResultData, result.ResultID, result.ResultType, result.ContentType = report.SizeOutput, report.ResultID, "size", "application/json"
		return result, nil
	}

	switch result.Status {
	case agentcontract.CommandFailed:
		if !resultEventReceived {
			if closedBy == commandClosedByServer {
				// FailUndeliverableCommand: the command never reached the
				// Agent, so no result event will ever exist. The writer always
				// supplies its own detail; there is nothing to wait for and
				// nothing to synthesize.
				result.Complete = true
				return result, nil
			}
			if !commandExpired && withinResultEventWait {
				// The detail lives only in the event. An empty last_error here
				// means the event is still queued behind the ACK, not that the
				// Agent failed silently.
				result.AwaitingResultEvent = true
				return result, nil
			}
			// The wait window (or the command deadline) expired first. The
			// Agent did produce a result; it is stuck behind its durable outbox
			// or was never delivered, so the outcome is unknown rather than a
			// failure this text can explain.
			if missingCommandError(result.LastError) {
				result.LastError = agentcontract.CommandResultEventWaitExpired(commandID)
			}
			result.ResultEventMissing = true
			result.Complete = true
			return result, nil
		}
		if missingCommandError(result.LastError) {
			// The event was received and carried no usable detail (or was stale;
			// see the doc comment). Say so instead of echoing the bare payload.
			result.LastError = agentcontract.CommandErrorDetailMissing(commandID)
		}
		result.Complete = true
		return result, nil

	case agentcontract.CommandExpired:
		result.Complete = true
		return result, nil

	case agentcontract.CommandCompleted:
		if completeOnReceipt {
			result.Complete = true
			return result, nil
		}
		if !resultEventReceived {
			if !commandExpired && withinResultEventWait {
				// The ACK overtook the result event. Returning now would let
				// the caller act on a zero-value result, so keep polling.
				result.AwaitingResultEvent = true
				return result, nil
			}
			result.Status = agentcontract.CommandFailed
			result.Complete = true
			result.ResultEventMissing = true
			result.LastError = json.RawMessage(`{"error":{"code":"ERROR_CODE_RESULT_LOST","user_message":"结果已丢失，请重试","reason":"` + agentcontract.ReasonCommandResultEventWaitExpired + `","technical_message":"Agent reported the command completed but its command_result event did not arrive within the wait window; it may still be queued behind the Worker's durable outbox"}}`)
			return result, nil
		}

	default:
		// Non-terminal: the Agent has not reported an outcome yet.
		return result, nil
	}

	var payload []byte
	err := p.pool.QueryRow(ctx, `
		SELECT payload FROM shard_events
		WHERE command_id = $1 AND event_type = 'command_result'
		ORDER BY received_at DESC LIMIT 1`, commandID).Scan(&payload)
	if err != nil {
		return result, fmt.Errorf("read Agent command result event %s: %w", commandID, err)
	}
	var event struct {
		ResultID   string `json:"result_id"`
		ResultType string `json:"result_type"`
	}
	if err := json.Unmarshal(payload, &event); err != nil {
		return result, fmt.Errorf("decode Agent command result event %s: %w", commandID, err)
	}
	result.ResultID = event.ResultID
	result.ResultType = event.ResultType
	if result.ResultID == "" {
		result.Complete = true
		return result, nil
	}
	var resultStatus string
	if err := p.pool.QueryRow(ctx, `
		SELECT status, result_type, content_type FROM result_sessions WHERE result_id = $1`,
		result.ResultID).Scan(&resultStatus, &result.ResultType, &result.ContentType); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// Command results use a stream independent from durable control
			// events. The success event can therefore be committed before the
			// first result chunk creates its session. Keep polling until the
			// command deadline instead of treating that ordering window as loss.
			if !commandExpired {
				return result, nil
			}
			result.Status = agentcontract.CommandFailed
			result.Complete = true
			result.LastError = json.RawMessage(`{"error":{"code":"ERROR_CODE_RESULT_LOST","user_message":"结果已丢失，请重试","reason":"result_session_missing"}}`)
			return result, nil
		}
		return result, fmt.Errorf("read Agent result session %s: %w", result.ResultID, err)
	}
	if resultStatus == "lost" || resultStatus == "expired" || resultStatus == "failed" {
		result.Status = agentcontract.CommandFailed
		result.Complete = true
		result.LastError = json.RawMessage(`{"error":{"code":"ERROR_CODE_RESULT_LOST","user_message":"结果已丢失，请重试","reason":"result_session_terminal"}}`)
		return result, nil
	}
	if resultStatus != "complete" {
		return result, nil
	}
	rows, err := p.pool.Query(ctx, `
		SELECT data, chunk_bytes FROM result_chunks WHERE result_id = $1 ORDER BY chunk_index`, result.ResultID)
	if err != nil {
		return result, fmt.Errorf("read Agent result chunks %s: %w", result.ResultID, err)
	}
	defer rows.Close()
	var totalBytes int64
	for rows.Next() {
		var chunk []byte
		var chunkBytes int64
		if err := rows.Scan(&chunk, &chunkBytes); err != nil {
			return result, err
		}
		if chunkBytes < 0 || totalBytes > maxServerResultBytes-chunkBytes {
			return result, fmt.Errorf("Agent result %s exceeds the Server read limit", result.ResultID)
		}
		if int64(len(chunk)) != chunkBytes {
			return result, fmt.Errorf("Agent result chunk size mismatch for %s", result.ResultID)
		}
		totalBytes += chunkBytes
		result.ResultData = append(result.ResultData, chunk...)
	}
	if err := rows.Err(); err != nil {
		return result, err
	}
	result.Complete = true
	return result, nil
}

// missingCommandError reports whether a command's last_error cannot describe
// the failure. The shape is shared with agentserver.commandErrorMessage so the
// store cannot believe a detail exists while the renderer has nothing to show.
func missingCommandError(payload json.RawMessage) bool {
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return true
	}
	detail, ok := agentcontract.ParseCommandErrorDetail(trimmed)
	if !ok {
		// Not a JSON object: let commandErrorMessage show it verbatim.
		return false
	}
	return detail.Empty()
}

// ListAgentCommandsForWorker returns the recent commands for one Worker and one
// manifest job, whatever their state.
//
// The insight resume sweep needs BOTH halves of this set. A non-terminal command
// means the delivery layer is still driving the task, so a sweep that re-dispatched
// it would race a live execution. A terminal command means the Agent finished and
// the result event arrived, but the Server process that was waiting for it is gone
// -- the result is sitting there unapplied, and re-dispatching would throw away
// work that already completed.
//
// The job filter is a JSONB predicate on the payload, because agent_commands
// records resource_id = the WORKER id for worker-scoped commands, not the task id.
func (p *PG) ListAgentCommandsForWorker(ctx context.Context, params ListAgentCommandsForWorkerParams) ([]AgentCommand, error) {
	if params.WorkerID == "" {
		return nil, fmt.Errorf("list Agent commands: worker ID is required")
	}
	if params.JobID == "" {
		return nil, fmt.Errorf("list Agent commands: job ID is required")
	}
	rows, err := p.pool.Query(ctx, `
		SELECT command_id, worker_id, command_scope, COALESCE(attempt_id, ''),
		       COALESCE(assignment_version, 0), scheduler_epoch, command_type,
		       payload, payload_hash, retry_count, expires_at, status,
		       created_at, updated_at
		FROM agent_commands
		WHERE worker_id = $1
		  AND updated_at >= $2
		  AND (payload -> 'build_diff_manifest' ->> 'job_id' = $3
		       OR payload -> 'build_diff_inventory' ->> 'job_id' = $3)
		-- No ORDER BY on purpose. The caller orders the handful of rows by
		-- created_at in Go, so asking PostgreSQL to sort here would only add a sort
		-- node the covering index (worker_id, updated_at) cannot avoid, and would
		-- stop the planner from using it for the time window.
		`, params.WorkerID, nonZeroTime(params.Since), params.JobID)
	if err != nil {
		return nil, fmt.Errorf("list Agent commands for worker: %w", err)
	}
	defer rows.Close()
	commands := make([]AgentCommand, 0, 8)
	for rows.Next() {
		var command AgentCommand
		var assignment, epoch int64
		var deadline *time.Time
		if err := rows.Scan(
			&command.CommandID, &command.WorkerID, &command.CommandScope, &command.AttemptID,
			&assignment, &epoch, &command.CommandType, &command.Payload,
			&command.PayloadHash, &command.RetryCount, &deadline, &command.Status,
			&command.CreatedAt, &command.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan Agent command: %w", err)
		}
		command.AssignmentVersion = uint64(assignment)
		command.SchedulerEpoch = uint64(epoch)
		command.Deadline = deadline
		commands = append(commands, command)
	}
	return commands, rows.Err()
}
