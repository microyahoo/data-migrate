ALTER TABLE diff_manifest_tasks
    ADD COLUMN IF NOT EXISTS parent_task_id TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS selection_fs TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS selection_path TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS source_missing_path TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS source_missing_lines BIGINT NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS diff_manifest_tasks_parent_idx
    ON diff_manifest_tasks(parent_task_id)
    WHERE parent_task_id <> '';

ALTER TABLE tasks
    ADD COLUMN IF NOT EXISTS diff_precheck_task_id TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS diff_precheck_missing_path TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS diff_precheck_missing_lines BIGINT NOT NULL DEFAULT 0;
