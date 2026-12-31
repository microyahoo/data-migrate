CREATE INDEX CONCURRENTLY observation_executions_task_started_idx
    ON observation_executions (task_id, started_at DESC NULLS LAST, execution_id DESC);
