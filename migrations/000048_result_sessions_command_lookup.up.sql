CREATE INDEX CONCURRENTLY result_sessions_command_idx
    ON result_sessions (command_id)
    WHERE command_id IS NOT NULL;
