package dbmigrations

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/microyahoo/dataflux/internal/agentcontract"
)

// ResolveLostManifestCancellation records an operator's verification that the
// bound SQLite ledger is permanently lost and the manifest writes are fenced.
func ResolveLostManifestCancellation(ctx context.Context, dsn, commandID, stateStoreID, evidence string, dryRun bool) error {
	return resolveLostCommand(ctx, dsn, commandID, stateStoreID, evidence, dryRun, "cancel_manifest_operation", "manifest cancellation", "manifest_cancel_state_store_lost")
}

// ResolveLostWorkerUpgrade closes a request after the operator has verified
// that the original ledger is lost and its upgrade helper can no longer run.
func ResolveLostWorkerUpgrade(ctx context.Context, dsn, commandID, stateStoreID, evidence string, dryRun bool) error {
	return resolveLostCommand(ctx, dsn, commandID, stateStoreID, evidence, dryRun, "upgrade_agent", "工作节点升级", "worker_upgrade_state_store_lost")
}

func resolveLostCommand(ctx context.Context, dsn, commandID, stateStoreID, evidence string, dryRun bool, commandType, description, reason string) error {
	evidence = strings.TrimSpace(evidence)
	if strings.TrimSpace(commandID) == "" || strings.TrimSpace(stateStoreID) == "" || evidence == "" {
		return errors.New("command ID, lost state store ID and execution evidence are required")
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return err
	}
	defer pool.Close()
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var ledger, connectionState, commandStatus string
	// Serialize with connection takeover before deciding whether this ledger
	// can still receive the command.
	err = tx.QueryRow(ctx, `SELECT w.state_store_id,w.connection_state,c.status
		FROM agent_commands c JOIN workers w ON w.id=c.worker_id
		WHERE c.command_id=$1 AND c.bound_state_store_id=$2 AND c.command_type=$3
		FOR UPDATE OF w`, commandID, stateStoreID, commandType).Scan(&ledger, &connectionState, &commandStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("no %s matches that command ID and state store ID", description)
	}
	if err != nil {
		return fmt.Errorf("lock %s owner: %w", description, err)
	}
	if ledger == stateStoreID && connectionState == "connected" {
		return errors.New("the bound state store is still connected")
	}
	switch commandStatus {
	case "pending", "sent", "acked", "executing", "unknown":
	default:
		return fmt.Errorf("%s is already terminal or no longer exists", description)
	}
	if dryRun {
		return nil
	}
	tag, err := tx.Exec(ctx, `UPDATE agent_commands SET status='expired',closed_by='server',updated_at=NOW(),next_retry_at=NULL,
		last_error=(CASE WHEN jsonb_typeof(last_error)='object' THEN last_error
			ELSE '{}'::jsonb END) || jsonb_strip_nulls(jsonb_build_object('previous_error',last_error)) ||
			jsonb_build_object('reason',$5::text,
			'technical_message',$6::text,
			'execution_fence',$3::text,'resolved_by',session_user::text)
		WHERE command_id=$1 AND bound_state_store_id=$2 AND command_type=$4
		AND status IN (`+agentcontract.NonTerminalCommandStatusSQL+`)`, commandID, stateStoreID, evidence, commandType, reason, description+" closed after operator verification")
	if err != nil {
		return fmt.Errorf("resolve lost %s: %w", description, err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("%s is already terminal or no longer exists", description)
	}
	return tx.Commit(ctx)
}
