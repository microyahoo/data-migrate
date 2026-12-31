CREATE INDEX CONCURRENTLY shards_worker_active_idx
    ON shards (worker_id)
    WHERE status IN ('assigned', 'dispatched', 'running', 'unknown');
