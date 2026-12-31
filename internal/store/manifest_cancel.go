package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/microyahoo/dataflux/internal/agentcontract"
)

// Keep the lookup expression identical to agent_commands_manifest_operation_idx.
const manifestOperationIDSQL = `CASE
	WHEN command_type IN ('build_list_manifest','split_manifest')
		THEN (payload->command_type->>'task_id') || '/' || (payload->command_type->>'manifest_version')
	WHEN command_type='cancel_manifest_operation' THEN btrim(payload->command_type->>'job_id')
	ELSE payload->command_type->>'job_id'
END`

const manifestProducerHistorySQL = `WITH matching_producers AS (
	SELECT command_id, bound_node_uid, bound_state_store_id, status, created_at,
		(bound_node_uid, bound_state_store_id) IS NOT DISTINCT FROM ($3::text, $4::text) AS current_owner
	FROM agent_commands
	WHERE worker_id=$1 AND bound_state_store_id IS NOT NULL
	  AND command_type IN ('build_diff_inventory','build_diff_manifest','build_list_manifest','split_manifest')
	  AND ` + manifestOperationIDSQL + `=$2
), closed_unsent AS (
	UPDATE agent_commands c SET status='expired', closed_by='server', updated_at=NOW(), next_retry_at=NULL
	FROM matching_producers m
	WHERE c.command_id=m.command_id AND NOT m.current_owner AND c.status='pending'
	RETURNING c.command_id
), producers AS (
	SELECT m.bound_node_uid, m.bound_state_store_id,
		MAX(m.created_at) FILTER (WHERE u.command_id IS NULL AND (m.current_owner OR m.status<>'expired')) AS last_created
	FROM matching_producers m LEFT JOIN closed_unsent u ON u.command_id=m.command_id
	GROUP BY m.bound_node_uid, m.bound_state_store_id
)
SELECT p.bound_node_uid, p.bound_state_store_id, p.last_created, p.last_created IS NULL OR EXISTS (
	SELECT 1 FROM agent_commands c WHERE c.worker_id=$1 AND c.command_type='cancel_manifest_operation'
	  AND c.bound_node_uid=p.bound_node_uid AND c.bound_state_store_id=p.bound_state_store_id
	  AND ` + manifestOperationIDSQL + `=$2
	  AND c.created_at>=p.last_created AND c.status='expired'
	  AND c.last_error->>'reason'='manifest_cancel_state_store_lost')
FROM producers p ORDER BY p.bound_node_uid,p.bound_state_store_id`

var reusableManifestCancelSQL = `WITH reusable AS (
	SELECT command_id FROM agent_commands
	WHERE worker_id=$1 AND bound_node_uid=$2 AND bound_state_store_id=$3
	  AND command_type='cancel_manifest_operation'
	  AND ` + manifestOperationIDSQL + `=$4
	  AND (status IN (` + agentcontract.NonTerminalCommandStatusSQL + `) OR
	       (status='completed' AND ($5::timestamptz IS NULL OR created_at >= $5)))
	ORDER BY (status='completed') DESC,created_at DESC,command_id LIMIT 1
), rearmed AS (
	UPDATE agent_commands c SET retry_count=0,next_retry_at=NULL
	FROM reusable r WHERE c.command_id=r.command_id AND c.retry_count>=3
	  AND c.status IN (` + agentcontract.NonTerminalCommandStatusSQL + `)
)
SELECT command_id FROM reusable`

// The caller holds the Worker reconciliation lock, scheduler lease and Worker row.
func createManifestCancelCommands(ctx context.Context, tx pgx.Tx, params CreateAgentCommandParams, epoch int64, connectionState, nodeUID, ledger string) ([]string, error) {
	type owner struct {
		node, ledger string
		fenced       bool
		lastProducer *time.Time
	}
	owners := []owner{{node: nodeUID, ledger: ledger}}
	var payload struct {
		Cancel struct {
			JobID string `json:"job_id"`
		} `json:"cancel_manifest_operation"`
	}
	if err := json.Unmarshal(params.Payload, &payload); err != nil || strings.TrimSpace(payload.Cancel.JobID) == "" {
		return nil, fmt.Errorf("manifest cancellation requires job_id")
	}
	manifestJobID := strings.TrimSpace(payload.Cancel.JobID)
	// Delivery must claim pending -> sent before writing to the stream.
	// Close pending producers on previous ledgers under the same row lock.
	// Deadline expiry only marks pending commands expired; sent commands
	// instead become unknown and still require cancellation.
	rows, err := tx.Query(ctx, manifestProducerHistorySQL, params.WorkerID, manifestJobID, nodeUID, ledger)
	if err != nil {
		return nil, fmt.Errorf("find original manifest producers: %w", err)
	}
	original, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (owner, error) {
		var target owner
		err := row.Scan(&target.node, &target.ledger, &target.lastProducer, &target.fenced)
		return target, err
	})
	if err != nil {
		return nil, fmt.Errorf("read original manifest producers: %w", err)
	}
	if len(original) > 0 {
		owners = original
	}
	var commandIDs []string
	for _, target := range owners {
		if target.fenced {
			continue
		}
		boundCancellation := target.node != "" && target.ledger != ""
		if connectionState != "connected" && !boundCancellation {
			return nil, fmt.Errorf("worker %s is not connected", params.WorkerID)
		}
		if boundCancellation {
			var existing string
			// Prefer a success covering all producers. Otherwise keep the
			// pending receipt and re-arm delivery if its retries ran out.
			err := tx.QueryRow(ctx, reusableManifestCancelSQL,
				params.WorkerID, target.node, target.ledger, manifestJobID, target.lastProducer).Scan(&existing)
			if err == nil {
				commandIDs = append(commandIDs, existing)
				continue
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return nil, fmt.Errorf("read reusable manifest cancellation: %w", err)
			}
		}
		command := params
		if boundCancellation {
			command.Deadline = nil
		}
		if len(commandIDs) > 0 {
			command.CommandID = fmt.Sprintf("%s:%d", params.CommandID, len(commandIDs))
		}
		if err := insertAgentCommand(ctx, tx, command, epoch, target.node, target.ledger); err != nil {
			return nil, err
		}
		commandIDs = append(commandIDs, command.CommandID)
	}
	return commandIDs, nil
}
