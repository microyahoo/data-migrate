CREATE TABLE IF NOT EXISTS diff_manifest_tasks (
    id TEXT PRIMARY KEY, name TEXT NOT NULL DEFAULT '', owner TEXT NOT NULL DEFAULT '',
    source_fs TEXT NOT NULL, source_region TEXT NOT NULL DEFAULT '',
    destination_fs TEXT NOT NULL, destination_region TEXT NOT NULL DEFAULT '',
    manifest_fs TEXT NOT NULL, list_type TEXT NOT NULL,
    source_list_mode TEXT NOT NULL, destination_list_mode TEXT NOT NULL,
    list_concurrency INT NOT NULL DEFAULT 8, sort_parallel INT NOT NULL DEFAULT 32, sort_memory TEXT NOT NULL DEFAULT '4G',
    status TEXT NOT NULL, source_status TEXT NOT NULL, destination_status TEXT NOT NULL,
    source_worker_id TEXT NOT NULL DEFAULT '', destination_worker_id TEXT NOT NULL DEFAULT '', processor_worker_id TEXT NOT NULL DEFAULT '',
    source_raw_path TEXT NOT NULL DEFAULT '', destination_raw_path TEXT NOT NULL DEFAULT '', output_path TEXT NOT NULL DEFAULT '',
    source_lines BIGINT NOT NULL DEFAULT 0, destination_lines BIGINT NOT NULL DEFAULT 0, difference_lines BIGINT NOT NULL DEFAULT 0,
    source_started_at TIMESTAMPTZ, source_completed_at TIMESTAMPTZ, destination_started_at TIMESTAMPTZ, destination_completed_at TIMESTAMPTZ,
    raw_copy_started_at TIMESTAMPTZ, raw_copy_completed_at TIMESTAMPTZ, raw_copy_skipped BOOLEAN NOT NULL DEFAULT FALSE,
    sort_started_at TIMESTAMPTZ, sort_completed_at TIMESTAMPTZ, compare_started_at TIMESTAMPTZ, compare_completed_at TIMESTAMPTZ,
    started_at TIMESTAMPTZ, completed_at TIMESTAMPTZ, last_error TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL, updated_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS diff_manifest_tasks_created_idx ON diff_manifest_tasks(created_at DESC);
CREATE INDEX IF NOT EXISTS diff_manifest_tasks_owner_idx ON diff_manifest_tasks(owner, created_at DESC);
