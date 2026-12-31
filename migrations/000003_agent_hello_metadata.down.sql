BEGIN;

ALTER TABLE workers DROP COLUMN IF EXISTS agent_capabilities;
ALTER TABLE workers DROP COLUMN IF EXISTS agent_protocol_version;
ALTER TABLE workers DROP COLUMN IF EXISTS rclone_version;
ALTER TABLE workers DROP COLUMN IF EXISTS agent_version;

COMMIT;
