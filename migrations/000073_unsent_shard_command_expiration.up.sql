CREATE INDEX CONCURRENTLY agent_commands_unsent_shard_expiry_idx
    ON agent_commands (expires_at, command_id)
    WHERE status = 'pending' AND command_scope = 'attempt' AND resource_type = 'shard'
      AND command_type IN ('start_copy', 'start_move', 'start_size')
      AND bound_execute_id IS NULL AND bound_state_store_id IS NULL AND bound_node_uid IS NULL
      AND expires_at IS NOT NULL;
