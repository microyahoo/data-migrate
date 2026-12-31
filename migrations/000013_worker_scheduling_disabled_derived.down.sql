BEGIN;

ALTER TABLE workers DROP COLUMN scheduling_disabled;
ALTER TABLE workers ADD COLUMN scheduling_disabled BOOL NOT NULL DEFAULT FALSE;
UPDATE workers
SET scheduling_disabled = (scheduling_state <> 'enabled');

COMMIT;
