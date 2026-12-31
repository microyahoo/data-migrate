BEGIN;

ALTER TABLE workers DROP COLUMN status;
ALTER TABLE workers ADD COLUMN status TEXT NOT NULL DEFAULT 'offline';
UPDATE workers
SET status = CASE WHEN connection_state = 'connected' THEN 'online' ELSE 'offline' END;

COMMIT;
