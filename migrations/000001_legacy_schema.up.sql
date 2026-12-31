BEGIN;

CREATE TABLE IF NOT EXISTS tasks (
    id           TEXT        PRIMARY KEY,
    name         TEXT        NOT NULL,
    side_a_fs    TEXT        NOT NULL,
    side_b_fs    TEXT        NOT NULL,
    direction    TEXT        NOT NULL,
    bw_limit     TEXT        NOT NULL DEFAULT '',
    transfers    INT         NOT NULL DEFAULT 0,
    checkers     INT         NOT NULL DEFAULT 0,
    filter_type  TEXT        NOT NULL DEFAULT 'all',
    filter_paths TEXT        NOT NULL DEFAULT '[]',
    status       TEXT        NOT NULL,
    last_error   TEXT        NOT NULL DEFAULT '',
    created_at   TIMESTAMPTZ NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL
);

ALTER TABLE tasks ADD COLUMN IF NOT EXISTS filter_type TEXT NOT NULL DEFAULT 'all';
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS filter_paths TEXT NOT NULL DEFAULT '[]';
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS bytes_done BIGINT NOT NULL DEFAULT 0;
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS files_done BIGINT NOT NULL DEFAULT 0;
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS avg_speed FLOAT8 NOT NULL DEFAULT 0;
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS dirs_per_shard INT NOT NULL DEFAULT 0;
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS files_per_shard INT NOT NULL DEFAULT 0;
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS conflict_policy TEXT NOT NULL DEFAULT 'overwrite';
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS copy_links BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS owner TEXT NOT NULL DEFAULT '';
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS task_type TEXT NOT NULL DEFAULT 'sync';
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS schedule TEXT NOT NULL DEFAULT '';
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS min_age_date TIMESTAMPTZ;
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS min_age_days INT NOT NULL DEFAULT 0;
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS next_run_at TIMESTAMPTZ;
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS last_run_at TIMESTAMPTZ;
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS priority INT NOT NULL DEFAULT 0;
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS pinned_workers TEXT NOT NULL DEFAULT '[]';
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS owner_display_name TEXT NOT NULL DEFAULT '';
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS last_error TEXT NOT NULL DEFAULT '';
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS manifest_mode BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS manifest_source TEXT NOT NULL DEFAULT '';
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS manifest_file_name TEXT NOT NULL DEFAULT '';
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS manifest_lines BIGINT NOT NULL DEFAULT 0;
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS manifest_shards INT NOT NULL DEFAULT 0;
UPDATE tasks
SET owner_display_name = owner
WHERE owner_display_name = '' AND owner <> '' AND owner NOT LIKE 'iam:%';
CREATE INDEX IF NOT EXISTS tasks_owner_idx ON tasks(owner);

CREATE TABLE IF NOT EXISTS shards (
    id          TEXT        PRIMARY KEY,
    task_id     TEXT        NOT NULL,
    path_prefix TEXT        NOT NULL DEFAULT '',
    direction   TEXT        NOT NULL,
    status      TEXT        NOT NULL,
    worker_id   TEXT        NOT NULL DEFAULT '',
    job_id      BIGINT      NOT NULL DEFAULT 0,
    retries     INT         NOT NULL DEFAULT 0,
    last_error  TEXT        NOT NULL DEFAULT '',
    updated_at  TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS shards_task_id_idx ON shards(task_id);
CREATE INDEX IF NOT EXISTS shards_status_idx ON shards(status);
ALTER TABLE shards ADD COLUMN IF NOT EXISTS bytes_done BIGINT NOT NULL DEFAULT 0;
ALTER TABLE shards ADD COLUMN IF NOT EXISTS files_done BIGINT NOT NULL DEFAULT 0;
ALTER TABLE shards ADD COLUMN IF NOT EXISTS avg_speed FLOAT8 NOT NULL DEFAULT 0;
ALTER TABLE shards ADD COLUMN IF NOT EXISTS paths TEXT NOT NULL DEFAULT '[]';
ALTER TABLE shards ADD COLUMN IF NOT EXISTS dirs TEXT NOT NULL DEFAULT '[]';
ALTER TABLE shards ADD COLUMN IF NOT EXISTS bytes_done_prev BIGINT NOT NULL DEFAULT 0;
ALTER TABLE shards ADD COLUMN IF NOT EXISTS files_done_prev BIGINT NOT NULL DEFAULT 0;
ALTER TABLE shards ADD COLUMN IF NOT EXISTS manifest_path TEXT NOT NULL DEFAULT '';
ALTER TABLE shards ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT NOW();
ALTER TABLE shards ADD COLUMN IF NOT EXISTS finished_at TIMESTAMPTZ;

CREATE TABLE IF NOT EXISTS workers (
    id                  TEXT        PRIMARY KEY,
    rc_addr             TEXT        NOT NULL,
    usr                 TEXT        NOT NULL DEFAULT '',
    pass                TEXT        NOT NULL DEFAULT '',
    status              TEXT        NOT NULL,
    active_shards       INT         NOT NULL DEFAULT 0,
    last_seen           TIMESTAMPTZ NOT NULL,
    scheduling_disabled BOOL        NOT NULL DEFAULT FALSE,
    max_shards          INT         NOT NULL DEFAULT 0
);
ALTER TABLE workers ADD COLUMN IF NOT EXISTS max_shards INT NOT NULL DEFAULT 0;
ALTER TABLE workers ADD COLUMN IF NOT EXISTS scheduling_disabled BOOL NOT NULL DEFAULT FALSE;
ALTER TABLE workers ADD COLUMN IF NOT EXISTS region TEXT NOT NULL DEFAULT 'idc';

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

CREATE TABLE IF NOT EXISTS audit_logs (
    id          TEXT        PRIMARY KEY,
    task_id     TEXT        NOT NULL,
    conflict_id TEXT        NOT NULL DEFAULT '',
    actor       TEXT        NOT NULL,
    action      TEXT        NOT NULL,
    detail      TEXT        NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS audit_logs_task_id_idx ON audit_logs(task_id);

CREATE TABLE IF NOT EXISTS remotes (
    id           TEXT        PRIMARY KEY,
    name         TEXT        NOT NULL UNIQUE,
    type         TEXT        NOT NULL,
    params       TEXT        NOT NULL DEFAULT '{}',
    mount_points TEXT        NOT NULL DEFAULT '[]',
    created_at   TIMESTAMPTZ NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL
);
ALTER TABLE remotes ADD COLUMN IF NOT EXISTS mount_points TEXT NOT NULL DEFAULT '[]';

CREATE TABLE IF NOT EXISTS custom_regions (
    id         TEXT        PRIMARY KEY,
    code       TEXT        NOT NULL UNIQUE,
    name       TEXT        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

INSERT INTO custom_regions (id, code, name, created_at, updated_at)
SELECT 'region_legacy_' || md5(code), code, code, NOW(), NOW()
FROM (
    SELECT DISTINCT BTRIM(region) AS code FROM workers
    UNION
    SELECT DISTINCT BTRIM(params::jsonb ->> 'dm_region') AS code FROM remotes
) referenced_regions
WHERE code <> ''
  AND code NOT IN ('idc', 'volcengine', 'aliyun', 'tencent')
  AND code ~ '^[a-z0-9][a-z0-9._-]{0,63}$'
ON CONFLICT (code) DO NOTHING;

CREATE TABLE IF NOT EXISTS insight_snapshots (
    id          TEXT        PRIMARY KEY,
    task_id     TEXT        NOT NULL,
    shard_id    TEXT        NOT NULL,
    path_prefix TEXT        NOT NULL,
    bytes_done  BIGINT      NOT NULL DEFAULT 0,
    files_done  BIGINT      NOT NULL DEFAULT 0,
    run_at      TIMESTAMPTZ NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_insight_snapshots_task_run
    ON insight_snapshots(task_id, run_at DESC);
CREATE INDEX IF NOT EXISTS idx_insight_snapshots_shard ON insight_snapshots(shard_id);

COMMIT;
