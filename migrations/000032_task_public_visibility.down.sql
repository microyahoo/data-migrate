DROP INDEX IF EXISTS tasks_public_created_at_idx;
ALTER TABLE diff_manifest_tasks DROP COLUMN is_public;
ALTER TABLE tasks DROP COLUMN is_public;
