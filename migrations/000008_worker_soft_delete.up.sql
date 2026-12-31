BEGIN;

ALTER TABLE workers ADD COLUMN deleted_at TIMESTAMPTZ;

CREATE INDEX workers_visible_id_idx ON workers(id) WHERE deleted_at IS NULL;

COMMIT;
