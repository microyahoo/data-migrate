ALTER TABLE tasks ADD COLUMN is_public BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE diff_manifest_tasks ADD COLUMN is_public BOOLEAN NOT NULL DEFAULT FALSE;
CREATE INDEX tasks_public_created_at_idx ON tasks (created_at DESC) WHERE is_public;
