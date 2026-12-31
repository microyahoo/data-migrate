ALTER TABLE tasks
    ADD COLUMN IF NOT EXISTS max_shards_per_worker INT NOT NULL DEFAULT 0;

ALTER TABLE tasks
    ADD CONSTRAINT tasks_max_shards_per_worker_check
    CHECK (max_shards_per_worker BETWEEN 0 AND 100000);

CREATE INDEX IF NOT EXISTS tasks_running_dispatch_idx
    ON tasks(priority DESC, created_at, id)
    WHERE status = 'running';

CREATE INDEX IF NOT EXISTS shards_task_worker_active_idx
    ON shards(task_id, worker_id)
    WHERE status IN ('assigned', 'dispatched', 'running', 'unknown');

CREATE INDEX IF NOT EXISTS shards_task_pending_order_idx
    ON shards(task_id, updated_at, id)
    WHERE status = 'pending';
