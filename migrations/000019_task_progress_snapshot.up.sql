BEGIN;

ALTER TABLE tasks ADD COLUMN IF NOT EXISTS progress_pct INT NOT NULL DEFAULT 0;
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS progress_epoch BIGINT NOT NULL DEFAULT 0;

-- Completed tasks are authoritative terminal results. Backfill their
-- canonical progress so older rows do not regress on the first API read.
UPDATE tasks SET progress_pct = 100
WHERE status = 'completed' AND progress_pct = 0;

COMMIT;
