ALTER TABLE agent_commands DROP CONSTRAINT IF EXISTS agent_commands_closed_by_check;
ALTER TABLE agent_commands DROP COLUMN IF EXISTS closed_by;