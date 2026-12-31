DROP INDEX IF EXISTS conflicts_task_id_idx;
DROP TABLE IF EXISTS conflicts;
ALTER TABLE audit_logs DROP COLUMN IF EXISTS conflict_id;
