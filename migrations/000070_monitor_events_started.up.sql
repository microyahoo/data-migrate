CREATE INDEX CONCURRENTLY shard_attempts_monitor_started_idx
    ON shard_attempts(observation_execution_id, observation_task_instance, started_at DESC, attempt_id) WHERE started_at IS NOT NULL;
