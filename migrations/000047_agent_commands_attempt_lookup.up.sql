CREATE INDEX CONCURRENTLY agent_commands_attempt_idx
    ON agent_commands (attempt_id)
    WHERE attempt_id IS NOT NULL;
