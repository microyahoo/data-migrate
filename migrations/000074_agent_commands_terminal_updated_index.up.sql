CREATE INDEX CONCURRENTLY agent_commands_terminal_updated_idx
    ON agent_commands (updated_at)
    WHERE status IN ('completed', 'failed', 'expired');
