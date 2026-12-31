BEGIN;

ALTER TABLE tasks DROP COLUMN IF EXISTS multi_thread_streams;

COMMIT;
