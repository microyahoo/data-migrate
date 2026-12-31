BEGIN;

ALTER TABLE workers DROP COLUMN IF EXISTS local_mount_check_error;
ALTER TABLE workers DROP COLUMN IF EXISTS local_mount_checked_at;
ALTER TABLE workers DROP COLUMN IF EXISTS local_mount_points;

COMMIT;
