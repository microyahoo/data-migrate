BEGIN;

DROP TABLE IF EXISTS result_sessions;
DROP TABLE IF EXISTS worker_event_cursors;
DROP TABLE IF EXISTS shard_events;
DROP TABLE IF EXISTS agent_commands;
DROP TABLE IF EXISTS shard_attempts;
DROP TABLE IF EXISTS scheduler_leases;
DROP SEQUENCE IF EXISTS scheduler_epoch_seq;

ALTER TABLE shards DROP COLUMN IF EXISTS scheduler_epoch;
ALTER TABLE shards DROP COLUMN IF EXISTS assignment_version;
ALTER TABLE shards DROP COLUMN IF EXISTS attempt_id;

ALTER TABLE workers DROP COLUMN IF EXISTS metrics_sampled_at;
ALTER TABLE workers DROP COLUMN IF EXISTS rclone_instance_id;
ALTER TABLE workers DROP COLUMN IF EXISTS health_reason;
ALTER TABLE workers DROP COLUMN IF EXISTS scheduling_reason;
ALTER TABLE workers DROP COLUMN IF EXISTS health_state;
ALTER TABLE workers DROP COLUMN IF EXISTS scheduling_state;
ALTER TABLE workers DROP COLUMN IF EXISTS connection_state;
ALTER TABLE workers DROP COLUMN IF EXISTS connection_id;
ALTER TABLE workers DROP COLUMN IF EXISTS agent_epoch;
ALTER TABLE workers DROP COLUMN IF EXISTS node_uid;

COMMIT;
