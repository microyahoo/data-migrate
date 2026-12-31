ALTER TABLE tasks
    DROP COLUMN IF EXISTS diff_precheck_missing_lines,
    DROP COLUMN IF EXISTS diff_precheck_missing_path,
    DROP COLUMN IF EXISTS diff_precheck_task_id;

DROP INDEX IF EXISTS diff_manifest_tasks_parent_idx;

ALTER TABLE diff_manifest_tasks
    DROP COLUMN IF EXISTS source_missing_lines,
    DROP COLUMN IF EXISTS source_missing_path,
    DROP COLUMN IF EXISTS selection_path,
    DROP COLUMN IF EXISTS selection_fs,
    DROP COLUMN IF EXISTS parent_task_id;
