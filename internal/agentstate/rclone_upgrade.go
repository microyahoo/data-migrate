package agentstate

import (
	"context"
	"time"
)

const rcloneUpgradeKey = "rclone_upgrade:"

// RecordRcloneUpgrade persists the generation before the installer stops rcd.
func (s *Store) RecordRcloneUpgrade(ctx context.Context, generation string) error {
	_, err := s.db.ExecContext(ctx, `INSERT OR IGNORE INTO agent_metadata(key,value,updated_at) VALUES(?,?,?)`,
		rcloneUpgradeKey+generation, generation, formatTime(time.Now().UTC()))
	return err
}

// ReconcileRcloneUpgrade is called before starting the executor. A different
// verified rcd generation proves the previous daemon has stopped.
func (s *Store) ReconcileRcloneUpgrade(ctx context.Context, generation string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// The installer stopped the Agent before recording this marker. Seeing
	// the same daemon at startup means the upgrade did not stop it.
	if _, err := tx.ExecContext(ctx, "DELETE FROM agent_metadata WHERE key=?", rcloneUpgradeKey+generation); err != nil {
		return err
	}
	const stopped = `SELECT value FROM agent_metadata WHERE key GLOB 'rclone_upgrade:*' AND value<>?1`
	const attempts = `SELECT attempt_id,command_id,assignment_version,scheduler_epoch FROM task_attempts
		WHERE rclone_instance_id IN (` + stopped + `)
		AND state IN ('received','starting','running','stopping','unknown')`
	now := formatTime(time.Now().UTC())
	if _, err := tx.ExecContext(ctx, `WITH affected AS (`+attempts+`)
		UPDATE command_receipts SET status='failed', updated_at=?2
		WHERE status IN ('received','executing') AND (command_id IN (SELECT command_id FROM affected)
			OR command_id IN (SELECT i.command_id FROM stop_intents i JOIN affected a
				USING(attempt_id,assignment_version,scheduler_epoch)))`, generation, now); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM deferred_unsubmitted WHERE command_id IN (SELECT command_id FROM (`+attempts+`))`, generation); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE task_attempts SET state='failed',stage='rclone_upgrade',updated_at=?2
		WHERE attempt_id IN (SELECT attempt_id FROM (`+attempts+`))`, generation, now); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE copy_steps SET finished=1,failure='CopyFile interrupted by rclone upgrade'
		WHERE finished=0 AND generation IN (`+stopped+`)`, generation); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) StoppedRcloneGenerations(ctx context.Context, current string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT value FROM agent_metadata WHERE key GLOB 'rclone_upgrade:*' AND value<>? ORDER BY key`, current)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var generations []string
	for rows.Next() {
		var generation string
		if err := rows.Scan(&generation); err != nil {
			return nil, err
		}
		generations = append(generations, generation)
	}
	return generations, rows.Err()
}

func (s *Store) PendingOutcomeAttemptIDs(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT attempt_id FROM attempt_outcomes ORDER BY attempt_id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var attempts []string
	for rows.Next() {
		var attempt string
		if err := rows.Scan(&attempt); err != nil {
			return nil, err
		}
		attempts = append(attempts, attempt)
	}
	return attempts, rows.Err()
}

func (s *Store) AcknowledgeRcloneUpgrade(ctx context.Context, generations []string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, generation := range generations {
		if _, err := tx.ExecContext(ctx, `DELETE FROM agent_metadata WHERE key=?`, rcloneUpgradeKey+generation); err != nil {
			return err
		}
	}
	return tx.Commit()
}
