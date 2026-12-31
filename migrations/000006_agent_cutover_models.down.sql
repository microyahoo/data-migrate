BEGIN;

ALTER TABLE shards DROP COLUMN IF EXISTS last_error_detail;
ALTER TABLE shards DROP COLUMN IF EXISTS agent_epoch;
ALTER TABLE workers DROP COLUMN IF EXISTS pending_config_version;
ALTER TABLE workers DROP COLUMN IF EXISTS effective_config_version;

COMMIT;
