package agentstate

const agentSchema = `
BEGIN IMMEDIATE;

CREATE TABLE IF NOT EXISTS schema_migrations (
    version     INTEGER PRIMARY KEY,
    applied_at  TEXT NOT NULL
);

INSERT OR IGNORE INTO schema_migrations(version, applied_at)
VALUES (1, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));

INSERT OR IGNORE INTO schema_migrations(version, applied_at)
VALUES (2, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));

CREATE TABLE IF NOT EXISTS agent_metadata (
    key         TEXT PRIMARY KEY,
    value       BLOB NOT NULL,
    updated_at  TEXT NOT NULL
);

INSERT OR IGNORE INTO agent_metadata(key, value, updated_at)
VALUES ('state_store_id', lower(hex(randomblob(16))), strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));

CREATE TABLE IF NOT EXISTS command_receipts (
    command_id    TEXT PRIMARY KEY,
    payload_hash  BLOB NOT NULL,
    payload       BLOB NOT NULL,
    status        TEXT NOT NULL,
    result         BLOB,
    received_at   TEXT NOT NULL,
    updated_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS task_attempts (
    attempt_id           TEXT PRIMARY KEY,
    command_id           TEXT NOT NULL REFERENCES command_receipts(command_id),
    worker_id            TEXT NOT NULL,
    assignment_version   INTEGER NOT NULL,
    scheduler_epoch      INTEGER NOT NULL,
    rclone_instance_id   TEXT NOT NULL DEFAULT '',
    rclone_job_id        INTEGER,
    state                TEXT NOT NULL,
    stage                TEXT NOT NULL DEFAULT '',
    last_error           BLOB,
    progress             BLOB,
    updated_at           TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS execution_intents (
    attempt_id           TEXT PRIMARY KEY REFERENCES task_attempts(attempt_id),
    command_id           TEXT NOT NULL REFERENCES command_receipts(command_id),
    assignment_version   INTEGER NOT NULL,
    scheduler_epoch      INTEGER NOT NULL,
    rclone_instance_id   TEXT NOT NULL,
    rclone_group         TEXT NOT NULL,
    rclone_job_id        INTEGER,
    state                TEXT NOT NULL,
    created_at           TEXT NOT NULL,
    updated_at           TEXT NOT NULL
);

INSERT OR IGNORE INTO schema_migrations(version, applied_at)
VALUES (3, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));

CREATE TABLE IF NOT EXISTS copy_steps (
    command_id TEXT NOT NULL REFERENCES command_receipts(command_id),
    job_group TEXT PRIMARY KEY,
    generation TEXT NOT NULL,
    job_id INTEGER NOT NULL DEFAULT 0,
    finished INTEGER NOT NULL DEFAULT 0,
    failure TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS copy_steps_command ON copy_steps(command_id);
CREATE TABLE IF NOT EXISTS unsubmitted_copy_steps (
    job_group TEXT PRIMARY KEY REFERENCES copy_steps(job_group) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS generation_bound_copy_steps (
    job_group TEXT PRIMARY KEY REFERENCES copy_steps(job_group) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS copy_step_rechecks (
    job_group TEXT PRIMARY KEY REFERENCES copy_steps(job_group) ON DELETE CASCADE,
    next_check INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS copy_step_rechecks_due ON copy_step_rechecks(next_check,job_group);
CREATE TABLE IF NOT EXISTS deferred_unsubmitted (
    command_id TEXT PRIMARY KEY REFERENCES command_receipts(command_id),
    from_state TEXT NOT NULL,
    stage TEXT NOT NULL,
    detail BLOB NOT NULL
);
CREATE TABLE IF NOT EXISTS manifest_cancel_intents (
    job_id TEXT PRIMARY KEY,
    received_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS stop_intents (
    command_id TEXT PRIMARY KEY REFERENCES command_receipts(command_id),
    attempt_id TEXT NOT NULL,
    assignment_version INTEGER NOT NULL,
    scheduler_epoch INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS stop_intents_attempt ON stop_intents(attempt_id);
CREATE TABLE IF NOT EXISTS attempt_outcomes (
    outcome_id TEXT PRIMARY KEY,
    attempt_id TEXT NOT NULL UNIQUE REFERENCES task_attempts(attempt_id),
    report BLOB NOT NULL,
    last_sent INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS attempt_outcomes_delivery ON attempt_outcomes(last_sent, outcome_id);

CREATE TABLE IF NOT EXISTS event_sequences (
    agent_epoch    TEXT PRIMARY KEY,
    next_sequence INTEGER NOT NULL CHECK (next_sequence > 0)
);

CREATE TABLE IF NOT EXISTS event_outbox (
    agent_epoch       TEXT NOT NULL,
    durable_sequence  INTEGER NOT NULL CHECK (durable_sequence > 0),
    event_id          TEXT NOT NULL UNIQUE,
    attempt_id        TEXT REFERENCES task_attempts(attempt_id),
    event_type        TEXT NOT NULL,
    payload           BLOB NOT NULL,
    created_at        TEXT NOT NULL,
    PRIMARY KEY (agent_epoch, durable_sequence)
);

CREATE INDEX IF NOT EXISTS event_outbox_attempt_idx
ON event_outbox(attempt_id, created_at);

CREATE TABLE IF NOT EXISTS result_outbox (
    result_id       TEXT PRIMARY KEY,
    command_id      TEXT NOT NULL REFERENCES command_receipts(command_id),
    result_type     TEXT NOT NULL,
    content_type    TEXT NOT NULL,
    data            BLOB NOT NULL,
    checksum        BLOB NOT NULL,
    chunk_size      INTEGER NOT NULL CHECK (chunk_size > 0),
    acked_chunk     INTEGER NOT NULL DEFAULT -1,
    created_at      TEXT NOT NULL,
    expires_at      TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS result_outbox_command_idx
ON result_outbox(command_id);

-- The replay round reads pending results ordered by (created_at, result_id).
-- Without this the query sorts the whole table into a temp b-tree on every
-- tick, which is exactly the backlog case the batch exists to drain.
CREATE INDEX IF NOT EXISTS result_outbox_created_idx
ON result_outbox(created_at, result_id);

CREATE TABLE IF NOT EXISTS remote_config_state (
    singleton          INTEGER PRIMARY KEY CHECK (singleton = 1),
    desired_version    TEXT NOT NULL DEFAULT '',
    desired_hash       BLOB,
    desired_payload    BLOB,
    effective_version  TEXT NOT NULL DEFAULT '',
    effective_hash     BLOB,
    effective_payload  BLOB,
    updated_at         TEXT NOT NULL
);

INSERT OR IGNORE INTO remote_config_state(singleton, updated_at)
VALUES (1, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));

COMMIT;
`
