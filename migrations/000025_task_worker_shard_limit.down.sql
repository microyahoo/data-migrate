DROP INDEX IF EXISTS shards_task_pending_order_idx;
DROP INDEX IF EXISTS shards_task_worker_active_idx;
DROP INDEX IF EXISTS tasks_running_dispatch_idx;

ALTER TABLE tasks
    DROP COLUMN IF EXISTS max_shards_per_worker;
