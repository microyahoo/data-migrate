ALTER TABLE workers ADD COLUMN state_store_id TEXT NOT NULL DEFAULT '';
ALTER TABLE agent_commands ADD COLUMN bound_node_uid TEXT,
    ADD COLUMN bound_state_store_id TEXT, ADD COLUMN bound_execute_id TEXT;
ALTER TABLE shard_attempts ADD COLUMN rcd_outcome JSONB,
    ADD COLUMN move_verification JSONB;
ALTER TABLE shards ADD COLUMN next_retry_at TIMESTAMPTZ;
-- The row exists for as long as the original assignment owns the shard.
-- Restrictive FKs retain its evidence even during task/history cleanup.
CREATE TABLE independent_rcd_assignments (
    shard_id TEXT PRIMARY KEY REFERENCES shards(id),
    attempt_id TEXT NOT NULL UNIQUE REFERENCES shard_attempts(attempt_id),
    worker_id TEXT NOT NULL REFERENCES workers(id),
    command_id TEXT NOT NULL UNIQUE REFERENCES agent_commands(command_id),
    stop_command_id TEXT REFERENCES agent_commands(command_id) DEFERRABLE INITIALLY DEFERRED,
    state_store_id TEXT NOT NULL CHECK (state_store_id <> ''),
    node_uid TEXT NOT NULL CHECK (node_uid <> ''),
    execute_id TEXT NOT NULL CHECK (execute_id <> ''),
    job_id BIGINT CHECK (job_id > 0),
    observed_execute_id TEXT
);
CREATE INDEX independent_rcd_assignments_worker_idx ON independent_rcd_assignments(worker_id);
