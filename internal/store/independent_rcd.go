package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/encoding/protojson"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/model"
)

var (
	ErrRCDAssignmentResolutionConflict = errors.New("shard assignment is not eligible for this resolution")
	ErrInvalidRCDAssignmentResolution  = errors.New("assignment identity, disposition and verification evidence are required; success also requires verified file and byte totals")
)

type ResolveRCDAssignmentParams struct {
	TaskID, ShardID, AttemptID, Operator, Evidence string
	AssignmentVersion, SchedulerEpoch              uint64
	Disposition                                    model.ShardStatus
	ExecutionFence                                 string
	StateStoreLost                                 bool
	VerifiedFiles, VerifiedBytes                   *int64
}

type moveVerification struct {
	Operator       string             `json:"operator"`
	Evidence       string             `json:"evidence"`
	Disposition    model.ShardStatus  `json:"disposition"`
	ExecutionFence string             `json:"execution_fence,omitempty"`
	StateStoreLost bool               `json:"state_store_lost,omitempty"`
	VerifiedFiles  *int64             `json:"verified_files,omitempty"`
	VerifiedBytes  *int64             `json:"verified_bytes,omitempty"`
	VerifiedAt     time.Time          `json:"verified_at"`
	Execution      *executionIdentity `json:"execution,omitempty"`
}

func (p *PG) ResolveRCDAssignment(ctx context.Context, v ResolveRCDAssignmentParams) (AcceptDurableEventResult, error) {
	result := AcceptDurableEventResult{TaskID: v.TaskID, ShardID: v.ShardID, AttemptID: v.AttemptID,
		AttemptState: agentcontract.ServerAttemptState(v.Disposition), RetryDecided: true}
	v.Evidence = strings.TrimSpace(v.Evidence)
	v.ExecutionFence = strings.TrimSpace(v.ExecutionFence)
	if v.ExecutionFence == "" {
		return result, fmt.Errorf("%w: execution_fence is required", ErrInvalidRCDAssignmentResolution)
	}
	success := v.Disposition == model.ShardStatusSucceeded
	version, versionErr := uint64ToInt64("assignment version", v.AssignmentVersion)
	epoch, epochErr := uint64ToInt64("scheduler epoch", v.SchedulerEpoch)
	if versionErr != nil || epochErr != nil || version == 0 || epoch == 0 || v.TaskID == "" || v.ShardID == "" ||
		v.AttemptID == "" || v.Operator == "" || v.Evidence == "" || len(v.Evidence) > 4096 || len(v.ExecutionFence) > 4096 ||
		(v.Disposition != model.ShardStatusSucceeded && v.Disposition != model.ShardStatusFailed && v.Disposition != model.ShardStatusCanceled) {
		return result, ErrInvalidRCDAssignmentResolution
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return result, err
	}
	defer tx.Rollback(ctx)
	// Same ordering as dispatch and manual retry: task, Worker, attempt, shard.
	var taskStatus model.TaskStatus
	var manifestState model.ManifestState
	if err := tx.QueryRow(ctx, `SELECT status, manifest_state FROM tasks WHERE id=$1 FOR UPDATE`, v.TaskID).Scan(&taskStatus, &manifestState); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return result, ErrTaskNotFound
		}
		return result, err
	}
	const assignment = `a.attempt_id=$1 AND a.shard_id=$2 AND shards.task_id=$3 AND a.assignment_version=$4 AND a.scheduler_epoch=$5`
	args := []any{v.AttemptID, v.ShardID, v.TaskID, version, epoch}
	if err := tx.QueryRow(ctx, `SELECT a.worker_id FROM shard_attempts a JOIN shards ON shards.id=a.shard_id WHERE `+assignment, args...).Scan(&result.WorkerID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return result, ErrRCDAssignmentResolutionConflict
		}
		return result, err
	}
	if err := lockWorkerReconcile(ctx, tx, result.WorkerID); err != nil {
		return result, err
	}
	var stage string
	var audit []byte
	if err := tx.QueryRow(ctx, `SELECT `+rcdResolutionStage+`,a.move_verification
		FROM shard_attempts a JOIN shards ON shards.id=a.shard_id WHERE `+assignment+` FOR UPDATE OF a,shards`, args...).
		Scan(&stage, &audit); err != nil {
		return result, err
	}
	verification := moveVerification{Operator: v.Operator, Evidence: v.Evidence, Disposition: v.Disposition,
		ExecutionFence: v.ExecutionFence, StateStoreLost: v.StateStoreLost, VerifiedFiles: v.VerifiedFiles, VerifiedBytes: v.VerifiedBytes}
	if len(audit) > 0 {
		matches, err := verification.matchesAudit(audit)
		if err != nil {
			return result, err
		}
		if !matches {
			return result, ErrRCDAssignmentResolutionConflict
		}
		result.Duplicate = true
		return result, tx.Commit(ctx)
	}
	if (success && (v.VerifiedFiles == nil || v.VerifiedBytes == nil || *v.VerifiedFiles < 0 || *v.VerifiedBytes < 0)) ||
		(!success && (v.VerifiedFiles != nil || v.VerifiedBytes != nil)) {
		return result, ErrInvalidRCDAssignmentResolution
	}
	taskStopping := taskStatus == model.TaskStatusCanceling || taskStatus == model.TaskStatusCanceled || taskStatus == model.TaskStatusDeleting
	cancelAllowed := taskStopping || (taskStatus == model.TaskStatusFailed && manifestState == model.ManifestStateReverted)
	if stage != "verify_lost_result" ||
		(taskStopping && v.Disposition != model.ShardStatusCanceled) ||
		(!cancelAllowed && v.Disposition == model.ShardStatusCanceled) {
		return result, ErrRCDAssignmentResolutionConflict
	}
	var commandID, action string
	var stopID *string
	var dryRun bool
	execution := executionIdentity{Group: v.AttemptID}
	err = tx.QueryRow(ctx, `SELECT h.command_id,h.stop_command_id,c.command_type,h.state_store_id,h.node_uid,
		h.execute_id,COALESCE(h.observed_execute_id,h.execute_id),COALESCE(h.job_id,0),
		COALESCE(c.payload->c.command_type->'dry_run'='true'::jsonb,false)
		FROM independent_rcd_assignments h JOIN agent_commands c ON c.command_id=h.command_id
		WHERE h.attempt_id=$1 AND h.shard_id=$2 AND h.worker_id=$3 FOR UPDATE OF c`,
		v.AttemptID, v.ShardID, result.WorkerID).
		Scan(&commandID, &stopID, &action, &execution.StateStoreID, &execution.NodeUID, &execution.AssignedExecuteID, &execution.ExecuteID, &execution.JobID, &dryRun)
	if errors.Is(err, pgx.ErrNoRows) {
		return result, ErrRCDAssignmentResolutionConflict
	}
	if err != nil {
		return result, err
	}
	if success && (dryRun || (action != "start_copy" && action != "start_move")) {
		return result, ErrRCDAssignmentResolutionConflict
	}
	if v.StateStoreLost {
		var connected bool
		err := tx.QueryRow(ctx, `SELECT connection_state='connected' AND node_uid=$2 AND state_store_id=$3
			FROM workers WHERE id=$1`, result.WorkerID, execution.NodeUID, execution.StateStoreID).Scan(&connected)
		if err != nil {
			return result, err
		}
		if connected {
			return result, ErrRCDAssignmentResolutionConflict
		}
	}
	verification.Execution = &execution
	if err := recordRCDAssignmentResolution(ctx, tx, v, version, epoch, verification, commandID, stopID); err != nil {
		return result, err
	}
	if _, err := tx.Exec(ctx, "DELETE FROM independent_rcd_assignments WHERE attempt_id=$1", v.AttemptID); err != nil {
		return result, err
	}
	if _, err := tx.Exec(ctx, `UPDATE workers SET active_shards=GREATEST(0,active_shards-1) WHERE id=$1`, result.WorkerID); err != nil {
		return result, err
	}
	if v.Disposition == model.ShardStatusFailed && (action != "start_move" || dryRun) {
		if err := p.decideShardRetry(ctx, tx, v.TaskID, v.ShardID, v.AttemptID); err != nil {
			return result, err
		}
	}
	return result, tx.Commit(ctx)
}

func (v moveVerification) matchesAudit(audit []byte) (bool, error) {
	var prior moveVerification
	if err := json.Unmarshal(audit, &prior); err != nil {
		return false, err
	}
	return prior.Operator == v.Operator && prior.Evidence == v.Evidence && prior.Disposition == v.Disposition &&
		prior.ExecutionFence == v.ExecutionFence && prior.StateStoreLost == v.StateStoreLost &&
		sameCount(prior.VerifiedFiles, v.VerifiedFiles) && sameCount(prior.VerifiedBytes, v.VerifiedBytes), nil
}

func recordRCDAssignmentResolution(ctx context.Context, tx pgx.Tx, v ResolveRCDAssignmentParams, version, epoch int64, verification moveVerification, commandID string, stopID *string) error {
	verification.VerifiedAt = time.Now().UTC()
	success := v.Disposition == model.ShardStatusSucceeded
	audit, err := json.Marshal(verification)
	if err != nil {
		return err
	}
	const failure = "Lost rcd result resolved by operator"
	tag, err := tx.Exec(ctx, `UPDATE shards SET status=$5, finished_at=NOW(), updated_at=NOW(),
		last_error=CASE WHEN $5='failed' THEN $6 ELSE '' END, last_error_detail=NULL,
		files_done=COALESCE($7::bigint,files_done), total_files=COALESCE($7::bigint,total_files),
		bytes_done=COALESCE($8::bigint,bytes_done), total_bytes=COALESCE($8::bigint,total_bytes),
		files_done_prev=CASE WHEN $7 IS NULL THEN files_done_prev ELSE 0 END,
		bytes_done_prev=CASE WHEN $8 IS NULL THEN bytes_done_prev ELSE 0 END,
		avg_speed=CASE WHEN $8 IS NULL THEN avg_speed ELSE 0 END
		WHERE id=$1 AND attempt_id=$2 AND assignment_version=$3 AND scheduler_epoch=$4
		AND status='unknown'`,
		v.ShardID, v.AttemptID, version, epoch, string(v.Disposition), failure, v.VerifiedFiles, v.VerifiedBytes)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrRCDAssignmentResolutionConflict
	}
	if _, err := tx.Exec(ctx, `UPDATE shard_attempts SET status=$2, stage='lost_rcd_result_resolved', move_verification=$3::jsonb,
		final_metrics=CASE WHEN $4::bigint IS NULL THEN final_metrics ELSE jsonb_build_object(
			'completed_files',$4::bigint,'total_files',$4::bigint,'completed_bytes',$5::bigint,'total_bytes',$5::bigint) END,
		finished_at=NOW(), updated_at=NOW() WHERE attempt_id=$1`,
		v.AttemptID, string(v.Disposition), audit, v.VerifiedFiles, v.VerifiedBytes); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE agent_commands SET
			status=CASE WHEN command_id=$2 OR $3 THEN 'completed' ELSE 'failed' END,
			last_error=CASE WHEN command_id=$1 AND NOT $3 THEN jsonb_build_object('user_message',$4::text) ELSE NULL END, updated_at=NOW()
			WHERE command_id IN ($1,$2)`, commandID, stopID, success, failure); err != nil {
		return err
	}
	return nil
}

func sameCount(a, b *int64) bool {
	return (a == nil && b == nil) || (a != nil && b != nil && *a == *b)
}

type executionIdentity struct {
	AssignedExecuteID string `json:"assigned_execute_id,omitempty"`
	StateStoreID      string `json:"state_store_id"`
	NodeUID           string `json:"node_uid"`
	ExecuteID         string `json:"execute_id"`
	Group             string `json:"group"`
	JobID             int64  `json:"job_id,string"`
}

func (e executionIdentity) matches(ledger, node, generation, group string) bool {
	return e.StateStoreID == ledger && e.NodeUID == node && e.ExecuteID == generation && e.Group == group
}

type outcomeIdentity struct {
	State        string            `json:"state"`
	NotSubmitted bool              `json:"not_submitted"`
	Execution    executionIdentity `json:"rclone_execution"`
	OutcomeID    string            `json:"outcome_id"`
	SizeOutput   []byte            `json:"size_output"`
	ResultID     string            `json:"result_id"`
}

func (assigned executionIdentity) acceptsOutcome(report outcomeIdentity, state agentcontract.ServerAttemptState) bool {
	observed := report.Execution
	expected := observed.ExecuteID
	if observed.AssignedExecuteID != "" {
		expected = observed.AssignedExecuteID
	}
	if observed.StateStoreID != assigned.StateStoreID || observed.NodeUID != assigned.NodeUID || observed.Group != assigned.Group || expected != assigned.AssignedExecuteID {
		return false
	}
	if assigned.JobID != 0 && (assigned.JobID != observed.JobID || assigned.ExecuteID != observed.ExecuteID) {
		return false
	}
	if report.NotSubmitted {
		return assigned.JobID == 0 && observed.JobID == 0 && observed.ExecuteID == assigned.AssignedExecuteID &&
			(state == agentcontract.ServerAttemptFailed || state == agentcontract.ServerAttemptCanceled)
	}
	return observed.JobID > 0 && observed.ExecuteID != ""
}

// An outcome for a closed or pruned assignment can leave the outbox after
// identity checks. This acknowledgment never changes shard state or capacity.
func acknowledgeSettledOutcome(ctx context.Context, tx pgx.Tx, worker string, item SnapshotAttempt, version, epoch int64) (string, error) {
	if len(item.Report) == 0 || !isTerminalServerAttempt(item.State) || item.State == agentcontract.ServerAttemptInterrupted {
		return "", nil
	}
	var report outcomeIdentity
	if err := json.Unmarshal(item.Report, &report); err != nil {
		return "", err
	}
	execution := report.Execution
	if version <= 0 || epoch <= 0 || report.OutcomeID == "" || item.AttemptID == "" || execution.Group != item.AttemptID ||
		execution.StateStoreID == "" || execution.NodeUID == "" || execution.ExecuteID == "" ||
		(!report.NotSubmitted && execution.JobID <= 0) ||
		(report.NotSubmitted && (execution.JobID != 0 || item.State == agentcontract.ServerAttemptSucceeded)) {
		return "", nil
	}
	var settled bool
	var audit json.RawMessage
	// The assignment row is already gone, so this outcome can never be
	// applied and the acknowledgment changes no state. Only the attempt's
	// terminal state and fencing fields still matter; rclone_instance_id is
	// deliberately not checked: most paths that close an independent-rcd
	// attempt never write it (it stays ''), and the job generation can move
	// on while the outcome is in flight.
	err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM workers WHERE id=$2 AND node_uid=$5 AND state_store_id=$6)
		AND NOT EXISTS (SELECT 1 FROM independent_rcd_assignments WHERE attempt_id=$1)
		AND NOT EXISTS (SELECT 1 FROM shard_attempts WHERE attempt_id=$1 AND NOT (
			worker_id=$2 AND assignment_version=$3 AND scheduler_epoch=$4
			AND status IN ('succeeded','failed','canceled','interrupted')
		)), (SELECT move_verification->'execution' FROM shard_attempts WHERE attempt_id=$1)`,
		item.AttemptID, worker, version, epoch, execution.NodeUID, execution.StateStoreID).Scan(&settled, &audit)
	if err != nil || !settled {
		return "", err
	}
	if len(audit) != 0 {
		var assigned executionIdentity
		if err := json.Unmarshal(audit, &assigned); err != nil {
			return "", err
		}
		if !assigned.acceptsOutcome(report, item.State) {
			return "", nil
		}
	}
	return report.OutcomeID, nil
}

// The caller holds this attempt FOR UPDATE. Its shard, capacity and the
// disposition of the protected assignment all change in the same transaction.
func applyIndependentReport(ctx context.Context, tx pgx.Tx, worker string, item SnapshotAttempt) (string, bool, error) {
	var report outcomeIdentity
	if err := json.Unmarshal(item.Report, &report); err != nil {
		return "", false, err
	}
	var ledger, node, generation, confirmedGeneration, action string
	var job int64
	if err := tx.QueryRow(ctx, `SELECT h.state_store_id,h.node_uid,h.execute_id,COALESCE(h.observed_execute_id,h.execute_id),COALESCE(h.job_id,0),c.command_type
		FROM independent_rcd_assignments h JOIN agent_commands c ON c.command_id=h.command_id
		WHERE h.attempt_id=$1 AND h.worker_id=$2`, item.AttemptID, worker).Scan(&ledger, &node, &generation, &confirmedGeneration, &job, &action); err != nil {
		return "", false, err
	}
	assigned := executionIdentity{StateStoreID: ledger, NodeUID: node, Group: item.AttemptID,
		AssignedExecuteID: generation, ExecuteID: confirmedGeneration, JobID: job}
	if !assigned.acceptsOutcome(report, item.State) {
		return "", false, nil
	}
	observed := report.Execution
	if !isTerminalServerAttempt(item.State) {
		if item.State != agentcontract.ServerAttemptRunning && item.State != agentcontract.ServerAttemptStopping {
			return "", false, nil
		}
		_, err := tx.Exec(ctx, `WITH confirmed AS (
			UPDATE independent_rcd_assignments SET job_id=$2, observed_execute_id=$3
			WHERE attempt_id=$1 AND job_id IS NULL RETURNING stop_command_id
		) UPDATE agent_commands SET bound_execute_id=$3 FROM confirmed
		  WHERE command_id=confirmed.stop_command_id AND bound_execute_id IS DISTINCT FROM $3`, item.AttemptID, observed.JobID, observed.ExecuteID)
		return "", true, err
	}
	if report.OutcomeID == "" || item.State == agentcontract.ServerAttemptInterrupted {
		return "", false, nil
	}

	if action == "start_size" && item.State == agentcontract.ServerAttemptSucceeded && !validSizeReport(item, report) {
		return "", false, nil
	}
	if _, err := tx.Exec(ctx, `UPDATE shard_attempts SET rcd_outcome=$2::jsonb WHERE attempt_id=$1`, item.AttemptID, []byte(item.Report)); err != nil {
		return "", false, err
	}
	// A confirmed result and the end of command delivery must commit together.
	// The Agent may lose the separate command_result event or its receipt ACK.
	commandState := agentcontract.CommandCompleted
	if item.State != agentcontract.ServerAttemptSucceeded {
		commandState = agentcontract.CommandFailed
	}
	if _, err := tx.Exec(ctx, `
		UPDATE agent_commands c SET
			status=CASE WHEN c.command_id=h.command_id THEN $2 ELSE 'completed' END,
			last_error=CASE WHEN c.command_id=h.command_id THEN $3::jsonb ELSE NULL END,
			updated_at=NOW()
		FROM independent_rcd_assignments h WHERE h.attempt_id=$1
			AND c.command_id IN (h.command_id,h.stop_command_id)`,
		item.AttemptID, string(commandState), nullableJSON(item.LastError)); err != nil {
		return "", false, err
	}
	_, err := tx.Exec(ctx, `DELETE FROM independent_rcd_assignments WHERE attempt_id=$1`, item.AttemptID)
	return report.OutcomeID, true, err
}

// A committed failed attempt must already be either dispatchable again or
// permanently terminal, even if the primary dies before notifying the scheduler.
// The caller holds the task FOR SHARE (before the Worker lock) so cancellation
// cannot finish scanning the task while this transaction is requeuing a shard.
func (p *PG) decideShardRetry(ctx context.Context, tx pgx.Tx, taskID, shardID, attemptID string) error {
	var status model.TaskStatus
	var manifest model.ManifestState
	if err := tx.QueryRow(ctx, `SELECT status,manifest_state FROM tasks WHERE id=$1`, taskID).Scan(&status, &manifest); err != nil {
		return err
	}
	switch {
	case status == model.TaskStatusCanceling || status == model.TaskStatusCanceled || status == model.TaskStatusDeleting:
		return nil
	case manifest == model.ManifestStateReverted:
		_, err := tx.Exec(ctx, `UPDATE shards SET status='canceled',last_error='',last_error_detail=NULL
			WHERE id=$1 AND attempt_id=$2 AND status='failed'`, shardID, attemptID)
		return err
	case status == model.TaskStatusRunning || status == model.TaskStatusImporting || status == model.TaskStatusPending:
		var retries int
		var now time.Time
		err := tx.QueryRow(ctx, `SELECT retries,NOW() FROM shards
			WHERE id=$1 AND attempt_id=$2 AND status='failed' AND retries<$3`, shardID, attemptID, p.maxShardRetries).Scan(&retries, &now)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE shards SET status='pending',retries=retries+1,finished_at=NULL,
			bytes_done_prev=0,files_done_prev=0,bytes_done=0,files_done=0,avg_speed=0,next_retry_at=$4
			WHERE id=$1 AND attempt_id=$2 AND status='failed' AND retries=$3`, shardID, attemptID, retries, now.Add(model.ShardRetryDelay(retries+1)))
		return err
	default:
		return nil
	}
}

// ExpireUnsentIndependentStarts also runs for disconnected Workers. Each
// candidate is rechecked under its command row lock against concurrent claims.
func (p *PG) ExpireUnsentIndependentStarts(ctx context.Context, now time.Time) (int, error) {
	rows, err := p.pool.Query(ctx, `SELECT c.command_id,c.worker_id FROM agent_commands c
		JOIN independent_rcd_assignments h ON h.command_id=c.command_id
		JOIN shard_attempts a ON a.attempt_id=h.attempt_id
		WHERE c.status='pending' AND c.bound_execute_id IS NOT NULL AND c.expires_at <= $1
			AND h.job_id IS NULL AND a.started_at IS NULL AND a.status IN ('assigned','cancel_requested')
		ORDER BY c.expires_at,c.command_id LIMIT 100`, now)
	if err != nil {
		return 0, err
	}
	type candidate struct{ CommandID, WorkerID string }
	candidates, err := pgx.CollectRows(rows, pgx.RowToStructByPos[candidate])
	if err != nil {
		return 0, err
	}
	count := 0
	for _, c := range candidates {
		result, err := p.closeUndeliverableCommand(ctx, expiredStartParams(c.CommandID, c.WorkerID, now), independentStartExpired)
		if err != nil {
			return count, fmt.Errorf("expire start %s: %w", c.CommandID, err)
		}
		if result.AttemptTerminated {
			count++
		}
	}
	return count, nil
}

func validSizeReport(item SnapshotAttempt, report outcomeIdentity) bool {
	if report.ResultID == "" || len(report.SizeOutput) > 64<<10 {
		return false
	}
	var output struct{ Count, Bytes *int64 }
	if json.Unmarshal(report.SizeOutput, &output) != nil || output.Count == nil || output.Bytes == nil || *output.Count < 0 || *output.Bytes < 0 {
		return false
	}
	var progress agentv1.Progress
	if protojson.Unmarshal(item.Progress, &progress) != nil {
		return false
	}
	return progress.TotalFiles == uint64(*output.Count) && progress.CompletedFiles == progress.TotalFiles && progress.TotalBytes == uint64(*output.Bytes) && progress.CompletedBytes == progress.TotalBytes
}
