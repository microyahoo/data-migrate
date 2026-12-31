ALTER TABLE tasks ADD COLUMN IF NOT EXISTS feishu_notify BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS owner_email TEXT NOT NULL DEFAULT '';
-- Last notified "<phase>:<progress_epoch>"; a conditional UPDATE on it makes
-- each transition notify exactly once across control-plane replicas.
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS feishu_notified_state TEXT NOT NULL DEFAULT '';
