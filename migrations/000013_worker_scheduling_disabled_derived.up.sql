BEGIN;

-- scheduling_disabled is fully redundant with scheduling_state: every writer
-- keeps scheduling_disabled = (scheduling_state <> 'enabled'). Make the bool
-- a derived compatibility column so the two can never diverge.
ALTER TABLE workers DROP COLUMN scheduling_disabled;
ALTER TABLE workers ADD COLUMN scheduling_disabled BOOL NOT NULL GENERATED ALWAYS AS (
    scheduling_state <> 'enabled'
) STORED;

COMMIT;
