BEGIN;

-- Repair databases where the migration history says the worker-status
-- refactor was applied but workers.status is still the legacy NOT NULL
-- column. RegisterWorker intentionally omits status because it is derived
-- from connection_state; a stale legacy column rejects new Agent hellos.
ALTER TABLE workers DROP COLUMN status;
ALTER TABLE workers ADD COLUMN status TEXT NOT NULL GENERATED ALWAYS AS (
    CASE WHEN connection_state = 'connected' THEN 'online' ELSE 'offline' END
) STORED;

COMMIT;
