DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM independent_rcd_assignments) OR EXISTS (
        SELECT 1 FROM agent_commands WHERE bound_state_store_id IS NOT NULL
        AND status NOT IN ('completed','failed','expired')
    ) THEN
        RAISE EXCEPTION 'resolve independent rcd assignments and outstanding ledger-bound Agent commands before downgrading';
    END IF;
END $$;
DROP TABLE independent_rcd_assignments;
ALTER TABLE agent_commands DROP COLUMN bound_node_uid, DROP COLUMN bound_state_store_id, DROP COLUMN bound_execute_id;
ALTER TABLE workers DROP COLUMN state_store_id;
ALTER TABLE shard_attempts DROP COLUMN rcd_outcome, DROP COLUMN move_verification;
ALTER TABLE shards DROP COLUMN next_retry_at;
