CREATE TABLE IF NOT EXISTS region_configs (
    region_code  TEXT PRIMARY KEY,
    manifest_dir TEXT NOT NULL DEFAULT '',
    updated_at   TIMESTAMPTZ NOT NULL
);