BEGIN;

-- connection_state is now the single source of truth for whether an Agent
-- control stream is alive. The legacy status column becomes a derived,
-- read-compatible view of that state so callers that still read it never
-- observe a value that disagrees with connection_state.
ALTER TABLE workers DROP COLUMN status;
ALTER TABLE workers ADD COLUMN status TEXT NOT NULL GENERATED ALWAYS AS (
    CASE WHEN connection_state = 'connected' THEN 'online' ELSE 'offline' END
) STORED;

COMMIT;
