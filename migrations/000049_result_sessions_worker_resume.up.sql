CREATE INDEX CONCURRENTLY result_sessions_worker_status_created_idx
    ON result_sessions (worker_id, status, created_at);
