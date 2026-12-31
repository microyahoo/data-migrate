BEGIN;

DROP INDEX IF EXISTS workers_visible_id_idx;
ALTER TABLE workers DROP COLUMN IF EXISTS deleted_at;

COMMIT;
