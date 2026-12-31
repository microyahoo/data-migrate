CREATE INDEX CONCURRENTLY shard_attempts_monitor_finished_idx
    ON shard_attempts(observation_execution_id, observation_task_instance, finished_at DESC, attempt_id) WHERE finished_at IS NOT NULL;
