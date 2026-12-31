CREATE INDEX CONCURRENTLY agent_commands_manifest_operation_idx
    ON agent_commands (worker_id, (CASE
        WHEN command_type IN ('build_list_manifest','split_manifest')
            THEN (payload->command_type->>'task_id') || '/' || (payload->command_type->>'manifest_version')
        WHEN command_type='cancel_manifest_operation' THEN btrim(payload->command_type->>'job_id')
        ELSE payload->command_type->>'job_id'
    END))
    WHERE command_type IN ('build_diff_inventory','build_diff_manifest','build_list_manifest','split_manifest','cancel_manifest_operation');
