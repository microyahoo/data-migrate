CREATE INDEX CONCURRENTLY shard_attempts_monitor_created_idx
    ON shard_attempts(observation_execution_id, observation_task_instance, created_at DESC, attempt_id);
