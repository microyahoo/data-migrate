CREATE INDEX CONCURRENTLY agent_commands_worker_upgrade_idx ON agent_commands(worker_id, created_at DESC, command_id DESC) WHERE command_type='upgrade_agent';
