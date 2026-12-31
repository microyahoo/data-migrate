CREATE TABLE IF NOT EXISTS conflicts (
    id                  TEXT        PRIMARY KEY,
    task_id             TEXT        NOT NULL,
    path                TEXT        NOT NULL,
    side_a_size         BIGINT      NOT NULL DEFAULT 0,
    side_a_mod_time     TIMESTAMPTZ NOT NULL,
    side_b_size         BIGINT      NOT NULL DEFAULT 0,
    side_b_mod_time     TIMESTAMPTZ NOT NULL,
    status              TEXT        NOT NULL,
    resolution          TEXT        NOT NULL DEFAULT '',
    ignored_fingerprint TEXT        NOT NULL DEFAULT '',
    discovered_at       TIMESTAMPTZ NOT NULL,
    resolved_at         TIMESTAMPTZ,
    resolved_by         TEXT        NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS conflicts_task_id_idx ON conflicts(task_id);
ALTER TABLE audit_logs ADD COLUMN IF NOT EXISTS conflict_id TEXT NOT NULL DEFAULT '';
