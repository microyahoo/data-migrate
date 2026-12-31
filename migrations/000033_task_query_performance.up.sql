CREATE INDEX IF NOT EXISTS shards_task_latest_error_idx
    ON shards (task_id, updated_at DESC, id DESC)
    WHERE last_error <> '' OR (last_error_detail IS NOT NULL AND last_error_detail <> 'null'::jsonb AND last_error_detail <> '{}'::jsonb);

CREATE INDEX shards_task_status_idx ON shards (task_id, status);

ALTER TABLE tasks ADD COLUMN filter_paths_count INTEGER NOT NULL DEFAULT 0;

UPDATE tasks SET filter_paths_count = CASE
    WHEN jsonb_typeof(filter_paths::jsonb) = 'array' THEN jsonb_array_length(filter_paths::jsonb)
    ELSE 0 END;

CREATE FUNCTION dataflux_set_filter_paths_count() RETURNS trigger AS $$
BEGIN
    NEW.filter_paths_count := CASE
        WHEN jsonb_typeof(NEW.filter_paths::jsonb) = 'array' THEN jsonb_array_length(NEW.filter_paths::jsonb)
        ELSE 0 END;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER tasks_filter_paths_count
    BEFORE INSERT OR UPDATE OF filter_paths ON tasks
    FOR EACH ROW EXECUTE FUNCTION dataflux_set_filter_paths_count();

CREATE INDEX tasks_type_created_id_idx ON tasks (task_type, created_at DESC, id DESC);
CREATE INDEX tasks_created_id_idx ON tasks (created_at DESC, id DESC);
CREATE INDEX tasks_owner_created_id_idx ON tasks (owner, created_at DESC, id DESC);
DROP INDEX tasks_public_created_at_idx;
CREATE INDEX tasks_public_created_id_idx ON tasks (created_at DESC, id DESC) WHERE is_public;
