BEGIN;

CREATE TABLE agent_snapshots (
    snapshot_id        TEXT PRIMARY KEY,
    worker_id          TEXT NOT NULL REFERENCES workers(id) ON DELETE CASCADE,
    agent_epoch        TEXT NOT NULL,
    rclone_instance_id TEXT NOT NULL,
    payload            JSONB NOT NULL,
    received_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX agent_snapshots_worker_received_idx
    ON agent_snapshots(worker_id, received_at DESC);

COMMIT;
