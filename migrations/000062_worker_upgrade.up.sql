ALTER TABLE workers ADD COLUMN available_agent_version TEXT NOT NULL DEFAULT '';

CREATE TABLE worker_upgrade_batch_items (
    batch_id UUID NOT NULL,
    position INTEGER NOT NULL CHECK (position BETWEEN 1 AND 100),
    max_concurrent INTEGER NOT NULL CHECK (max_concurrent BETWEEN 1 AND 10),
    worker_id TEXT NOT NULL,
    target_version TEXT NOT NULL,
    node_uid TEXT NOT NULL,
    state_store_id TEXT NOT NULL,
    decision TEXT NOT NULL DEFAULT 'waiting' CHECK (decision IN ('waiting','submitted','current','skipped','withdrawn','released')),
    command_id TEXT REFERENCES agent_commands(command_id) ON DELETE CASCADE,
    CHECK ((decision IN ('submitted','released')) = (command_id IS NOT NULL)),
    PRIMARY KEY (batch_id, position),
    UNIQUE (batch_id, worker_id)
);
CREATE UNIQUE INDEX worker_upgrade_waiting_idx ON worker_upgrade_batch_items(worker_id) WHERE decision='waiting';
CREATE INDEX worker_upgrade_command_idx ON worker_upgrade_batch_items(command_id) WHERE command_id IS NOT NULL;
