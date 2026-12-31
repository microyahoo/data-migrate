package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/microyahoo/dataflux/internal/agentcontract"
)

// observationRetention is how long an observation row is kept after it becomes
// eligible. Every table uses the same window: they describe the same runs and
// are read together, so a diagnostic row outliving the execution it refers to
// would be useless, and one expiring before it would leave dangling history.
const observationRetention = "7 days"

// shardEventRetention keeps durable Agent events long enough for the two reads
// that look back at them: GetAgentCommandOutcome polls them until a command's
// deadline or a received result (minutes), and the task error history
// (ListTaskErrorEvents) lets users inspect a finished task's per-shard errors,
// which they expect to survive well past a week. Rows are never deleted while
// their command is still non-terminal (see the guard below).
const shardEventRetention = "14 days"

func (p *PG) CleanupObservations(ctx context.Context, lease SchedulerLease) (float64, error) {
	// The entries are deleted in order. Each names the expression that decides
	// when its rows become eligible; they all share one retention window, so a
	// run's checkpoints and its execution row expire together instead of one
	// outliving the other.
	tables := []struct {
		name, identity, join, eligible string
		retention                      string
		// tiebreak is appended to ORDER BY for a deterministic batch, or empty
		// to order by the eligible expression alone.
		tiebreak string
		// guard is ANDed onto the eligibility predicate. Used where deleting a
		// row too early would violate a foreign key.
		guard string
		// oldest, when set, replaces eligible in the backlog-age query. Use it
		// when eligibility needs a guard predicate: the age query has no WHERE
		// clause, so the expression itself must yield NULL for ineligible rows.
		oldest string
	}{
		// shard_events is not an observation table, but it shares the same
		// hourly leader-scoped bounded cleanup: it grows unbounded otherwise
		// (only deleted with its task's shard history) and is by far the
		// largest table here. It is listed first so its backlog drains while the
		// process has a full round budget; the observation tables are small and
		// keep up across rounds once the catch-up finishes. The trade-off is
		// explicit: during the catch-up those seven tables share whatever time
		// shard_events and agent_commands leave, so their rows can age a few
		// extra hours. Consolidate the budget split (or give them their own
		// round) if that turns out to matter.
		//
		// Keep it for the longer event retention and never delete an event whose
		// command is still non-terminal: GetAgentCommandOutcome and gap-filling
		// still read it. A command that stays pending with a NULL expires_at is
		// never eligible here, so agent_commands needs its own terminal cleanup
		// before such events can expire.
		//
		// No ctid tiebreak here on purpose: ctid is not an index column, and
		// ordering by it forces a Seq Scan + Sort instead of an ordered walk of
		// shard_events_received_at_idx (measured: 633ms vs 2.4ms on 200k expired
		// rows). Rows sharing a timestamp can be deleted in any order; every
		// round still makes progress.
		{"shard_events", "record.ctid", "", "record.received_at", shardEventRetention, "",
			`AND (record.command_id IS NULL OR NOT EXISTS (SELECT 1 FROM agent_commands c WHERE c.command_id=record.command_id AND c.status IN (` + agentcontract.NonTerminalCommandStatusSQL + `)))`, ""},
		// Terminal agent_commands have no other retention path: worker-scoped
		// rows (query_local_mounts, list_top_level, stat, ...) have attempt_id
		// NULL and are never deleted by the task shard-history cleanup, and
		// attempt-scoped rows only disappear when their task's shard history is
		// deleted. Keep every terminal row for the same 14 days as the events
		// that reference it. upgrade_agent rows are exempt: WorkerUpgrade
		// reports the latest upgrade history from them and
		// worker_upgrade_batch_items cascades from them, so deleting them would
		// erase batch records; there is at most one row per manual upgrade.
		//
		// The guards keep every FK child ahead of the delete: a command is
		// removed only once no shard_events, result_sessions or
		// independent_rcd_assignments row references it. Ordering by updated_at
		// alone lets the partial agent_commands_terminal_updated_idx serve it
		// without a sort.
		{"agent_commands", "record.ctid", "", "record.updated_at", shardEventRetention, "",
			`AND record.status IN (` + agentcontract.TerminalCommandStatusSQL + `)
			 AND record.command_type <> 'upgrade_agent'
			 AND NOT EXISTS (SELECT 1 FROM shard_events event WHERE event.command_id=record.command_id)
			 AND NOT EXISTS (SELECT 1 FROM result_sessions session WHERE session.command_id=record.command_id)
			 AND NOT EXISTS (SELECT 1 FROM independent_rcd_assignments assignment WHERE assignment.command_id=record.command_id OR assignment.stop_command_id=record.command_id)`,
			`CASE WHEN record.status IN (` + agentcontract.TerminalCommandStatusSQL + `) AND record.command_type <> 'upgrade_agent' THEN record.updated_at END`},
		{"observation_unit_checkpoints", "record.ctid", "JOIN observation_executions execution USING(execution_id)", "execution.ended_at", observationRetention, "record.ctid", "", ""},
		{"observation_execution_checkpoints", "record.ctid", "JOIN observation_executions execution USING(execution_id)", "execution.ended_at", observationRetention, "record.ctid", "", ""},
		{"observation_queues", "record.ctid", "", "record.closed_at", observationRetention, "record.ctid", "", ""},
		{"observation_live_progress", "record.ctid", "LEFT JOIN shard_attempts attempt USING(attempt_id)", "CASE WHEN attempt.attempt_id IS NULL OR attempt.status IN ('succeeded','failed','canceled','interrupted') THEN record.received_at ELSE NULL END", observationRetention, "record.ctid", "", ""},
		{"observation_events", "record.ctid", "", "record.processed_at", observationRetention, "record.ctid", "", ""},
		// Only finished executions are eligible: the open row is the run in
		// flight, and observation_executions_active depends on it.
		//
		// The guard skips rows whose checkpoints still exist. Both checkpoint
		// tables reference execution_id with NO ACTION, so deleting such a row
		// would raise and abort the round, stalling every table after this one.
		// They are listed above and share the window, so normally the
		// checkpoints are already gone; the guard covers the case where a
		// checkpoint outlived its execution for some other reason.
		{"observation_executions", "record.ctid", "", "record.ended_at", observationRetention, "record.ctid",
			`AND NOT EXISTS (SELECT 1 FROM observation_execution_checkpoints checkpoint WHERE checkpoint.execution_id=record.execution_id)
                     AND NOT EXISTS (SELECT 1 FROM observation_unit_checkpoints checkpoint WHERE checkpoint.execution_id=record.execution_id)`, ""},
	}
	deadline := time.Now().Add(25 * time.Second)
	for _, table := range tables {
		for time.Now().Before(deadline) {
			limited, cancel := context.WithTimeout(ctx, 5*time.Second)
			tx, err := p.projectionPool.BeginTx(limited, pgx.TxOptions{})
			if err != nil {
				cancel()
				return 0, err
			}
			var deleted int64
			orderBy := "(" + table.eligible + ")"
			if table.tiebreak != "" {
				orderBy += "," + table.tiebreak
			}
			query := fmt.Sprintf(`WITH candidates AS (SELECT %s AS identity FROM %s record %s WHERE (%s)<clock_timestamp()-interval '%s' %s ORDER BY %s LIMIT 1000)
                  DELETE FROM %s WHERE ctid IN (SELECT identity FROM candidates)`, table.identity, table.name, table.join, table.eligible, table.retention, table.guard, orderBy, table.name)
			tag, deleteErr := tx.Exec(limited, query)
			err = deleteErr
			deleted = tag.RowsAffected()
			if err == nil {
				var valid bool
				err = tx.QueryRow(limited, `SELECT expires_at>clock_timestamp() FROM scheduler_leases WHERE lease_key=$1 AND owner=$2 AND epoch=$3 FOR UPDATE`, lease.LeaseKey, lease.Owner, int64(lease.Epoch)).Scan(&valid)
				if errors.Is(err, pgx.ErrNoRows) || (err == nil && !valid) {
					err = ErrLeaseLost
				}
			}
			if err == nil {
				err = tx.Commit(limited)
			} else {
				_ = tx.Rollback(limited)
			}
			cancel()
			if err != nil {
				return 0, err
			}
			if deleted < 1000 {
				break
			}
		}
	}
	var oldest float64
	err := p.ObserveBusiness(ctx, lease, func(transaction *BusinessObservationTx) error {
		oldest = 0
		for _, table := range tables {
			oldestExpr := table.eligible
			if table.oldest != "" {
				oldestExpr = table.oldest
			}
			query := fmt.Sprintf(`SELECT COALESCE(GREATEST(0,EXTRACT(EPOCH FROM clock_timestamp()-interval '%s'-MIN(%s))),0)::float8 FROM %s record %s`, table.retention, oldestExpr, table.name, table.join)
			rows, err := transaction.Query(ctx, query)
			if err != nil {
				return err
			}
			var age float64
			if rows.Next() {
				err = rows.Scan(&age)
			}
			rows.Close()
			if err != nil {
				return err
			}
			if err := rows.Err(); err != nil {
				return err
			}
			oldest = max(oldest, age)
		}
		return nil
	})
	return oldest, err
}
