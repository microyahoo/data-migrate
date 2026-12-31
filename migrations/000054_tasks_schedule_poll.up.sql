CREATE INDEX CONCURRENTLY tasks_scheduled_created_idx
    ON tasks (created_at)
    WHERE schedule <> '';
