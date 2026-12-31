DROP INDEX IF EXISTS diff_manifest_tasks_non_terminal_idx;

ALTER TABLE diff_manifest_tasks
    DROP COLUMN IF EXISTS attrs_dispatch_version,
    DROP COLUMN IF EXISTS attrs_resume_attempts,
    DROP COLUMN IF EXISTS attrs_interrupted_at,
    DROP COLUMN IF EXISTS attrs_resumed,
    DROP COLUMN IF EXISTS attrs_resumed_row,
    DROP COLUMN IF EXISTS attrs_resume_reason,
    DROP COLUMN IF EXISTS attrs_phase,
    DROP COLUMN IF EXISTS attrs_rows_done,
    DROP COLUMN IF EXISTS attrs_paths_rows,
    DROP COLUMN IF EXISTS selection_paths,
    DROP COLUMN IF EXISTS selection_path_count,
    DROP COLUMN IF EXISTS attrs_issues_status,
    DROP COLUMN IF EXISTS attrs_issues_error;
