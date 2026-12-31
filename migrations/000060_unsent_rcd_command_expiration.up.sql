CREATE INDEX CONCURRENTLY agent_commands_unsent_rcd_expiry_idx
    ON agent_commands (expires_at, command_id)
    WHERE status = 'pending' AND bound_execute_id IS NOT NULL AND expires_at IS NOT NULL;
