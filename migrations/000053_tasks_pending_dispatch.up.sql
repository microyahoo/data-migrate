CREATE INDEX CONCURRENTLY tasks_pending_dispatch_idx
    ON tasks (priority DESC, created_at ASC)
    WHERE status = 'pending';
