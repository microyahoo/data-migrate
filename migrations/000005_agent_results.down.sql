BEGIN;

DROP TABLE IF EXISTS result_chunks;
ALTER TABLE result_sessions DROP COLUMN IF EXISTS content_type;
ALTER TABLE result_sessions DROP COLUMN IF EXISTS result_type;

COMMIT;
