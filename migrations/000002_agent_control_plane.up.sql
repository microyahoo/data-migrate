BEGIN;

CREATE SEQUENCE scheduler_epoch_seq AS BIGINT START WITH 1;

ALTER TABLE workers ADD COLUMN IF NOT EXISTS node_uid TEXT NOT NULL DEFAULT '';
ALTER TABLE workers ADD COLUMN IF NOT EXISTS agent_epoch TEXT NOT NULL DEFAULT '';
ALTER TABLE workers ADD COLUMN IF NOT EXISTS connection_id TEXT NOT NULL DEFAULT '';
ALTER TABLE workers ADD COLUMN IF NOT EXISTS connection_state TEXT NOT NULL DEFAULT 'disconnected';
ALTER TABLE workers ADD COLUMN IF NOT EXISTS scheduling_state TEXT NOT NULL DEFAULT 'disabled';
ALTER TABLE workers ADD COLUMN IF NOT EXISTS health_state TEXT NOT NULL DEFAULT 'unhealthy';
ALTER TABLE workers ADD COLUMN IF NOT EXISTS scheduling_reason TEXT NOT NULL DEFAULT '';
ALTER TABLE workers ADD COLUMN IF NOT EXISTS health_reason TEXT NOT NULL DEFAULT '';
ALTER TABLE workers ADD COLUMN IF NOT EXISTS rclone_instance_id TEXT NOT NULL DEFAULT '';
ALTER TABLE workers ADD COLUMN IF NOT EXISTS metrics_sampled_at TIMESTAMPTZ;

UPDATE workers
SET connection_state = CASE WHEN status = 'online' THEN 'connected' ELSE 'disconnected' END,
    scheduling_state = CASE
        WHEN scheduling_disabled THEN 'disabled'
        WHEN status = 'online' THEN 'enabled'
        ELSE 'disabled'
    END,
    health_state = CASE WHEN status = 'online' THEN 'healthy' ELSE 'unhealthy' END;

ALTER TABLE shards ADD COLUMN IF NOT EXISTS attempt_id TEXT;
ALTER TABLE shards ADD COLUMN IF NOT EXISTS assignment_version BIGINT NOT NULL DEFAULT 0;
ALTER TABLE shards ADD COLUMN IF NOT EXISTS scheduler_epoch BIGINT NOT NULL DEFAULT 0;

CREATE TABLE scheduler_leases (
    lease_key   TEXT PRIMARY KEY,
    owner       TEXT NOT NULL,
    epoch       BIGINT NOT NULL CHECK (epoch > 0),
    expires_at  TIMESTAMPTZ NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE shard_attempts (
    attempt_id          TEXT PRIMARY KEY,
    shard_id            TEXT NOT NULL REFERENCES shards(id) ON DELETE CASCADE,
    attempt_number      INT NOT NULL CHECK (attempt_number > 0),
    worker_id           TEXT NOT NULL REFERENCES workers(id),
    agent_epoch         TEXT NOT NULL DEFAULT '',
    assignment_version  BIGINT NOT NULL CHECK (assignment_version > 0),
    scheduler_epoch     BIGINT NOT NULL CHECK (scheduler_epoch > 0),
    rclone_instance_id  TEXT NOT NULL DEFAULT '',
    status              TEXT NOT NULL,
    stage               TEXT NOT NULL DEFAULT '',
    error_detail        JSONB,
    final_metrics       JSONB,
    started_at          TIMESTAMPTZ,
    finished_at         TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (shard_id, attempt_number),
    CHECK (status IN (
        'assigned', 'starting', 'running', 'cancel_requested', 'stopping',
        'unknown', 'succeeded', 'failed', 'canceled', 'interrupted'
    ))
);
CREATE INDEX shard_attempts_worker_status_idx ON shard_attempts(worker_id, status);

CREATE TABLE agent_commands (
    command_id          TEXT PRIMARY KEY,
    worker_id           TEXT NOT NULL REFERENCES workers(id),
    command_scope       TEXT NOT NULL,
    resource_type       TEXT NOT NULL,
    resource_id         TEXT,
    attempt_id          TEXT REFERENCES shard_attempts(attempt_id),
    assignment_version  BIGINT,
    scheduler_epoch     BIGINT NOT NULL CHECK (scheduler_epoch > 0),
    command_type        TEXT NOT NULL,
    payload             JSONB NOT NULL,
    payload_hash        BYTEA NOT NULL,
    status              TEXT NOT NULL DEFAULT 'pending',
    retry_count         INT NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    next_retry_at       TIMESTAMPTZ,
    expires_at          TIMESTAMPTZ,
    last_error          JSONB,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (command_scope IN ('worker', 'attempt', 'config', 'runtime')),
    CHECK (status IN ('pending', 'sent', 'acked', 'executing', 'unknown', 'completed', 'failed', 'expired')),
    CHECK (command_scope != 'attempt' OR (attempt_id IS NOT NULL AND assignment_version IS NOT NULL))
);
CREATE INDEX agent_commands_non_terminal_idx
    ON agent_commands(worker_id, status, next_retry_at)
    WHERE status IN ('pending', 'sent', 'acked', 'executing', 'unknown');

CREATE TABLE shard_events (
    event_id             TEXT PRIMARY KEY,
    worker_id            TEXT NOT NULL REFERENCES workers(id),
    agent_epoch          TEXT NOT NULL,
    durable_sequence     BIGINT NOT NULL CHECK (durable_sequence > 0),
    event_type           TEXT NOT NULL,
    attempt_id           TEXT REFERENCES shard_attempts(attempt_id),
    assignment_version   BIGINT,
    scheduler_epoch      BIGINT,
    command_id           TEXT REFERENCES agent_commands(command_id),
    payload              JSONB NOT NULL,
    received_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (worker_id, agent_epoch, durable_sequence)
);
CREATE INDEX shard_events_attempt_idx ON shard_events(attempt_id, received_at);

CREATE TABLE worker_event_cursors (
    worker_id                    TEXT NOT NULL REFERENCES workers(id) ON DELETE CASCADE,
    agent_epoch                  TEXT NOT NULL,
    last_contiguous_durable_seq  BIGINT NOT NULL DEFAULT 0 CHECK (last_contiguous_durable_seq >= 0),
    updated_at                   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (worker_id, agent_epoch)
);

CREATE TABLE result_sessions (
    result_id               TEXT PRIMARY KEY,
    worker_id               TEXT NOT NULL REFERENCES workers(id),
    command_id              TEXT REFERENCES agent_commands(command_id),
    last_contiguous_chunk   BIGINT NOT NULL DEFAULT -1,
    total_chunks            BIGINT,
    total_bytes             BIGINT,
    checksum                BYTEA,
    storage_uri             TEXT NOT NULL,
    status                  TEXT NOT NULL,
    expires_at              TIMESTAMPTZ NOT NULL,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (status IN ('receiving', 'complete', 'lost', 'expired', 'failed'))
);
CREATE INDEX result_sessions_expiry_idx ON result_sessions(status, expires_at);

COMMIT;
