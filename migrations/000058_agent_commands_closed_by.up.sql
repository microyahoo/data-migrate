-- closed_by records which writer closed a terminal command. The reader needs it
-- to tell a command the Server closed itself without an Agent result event
-- (closed_by = 'server', FailUndeliverableCommand) from one whose receipt ACK
-- merely overtook its sequenced command_result event. Inferring that from a
-- non-empty last_error would break as soon as another writer starts recording a
-- reason with the terminal transition.
--
-- ADD COLUMN with a non-null default is metadata-only on PostgreSQL 11+, so the
-- add itself does not rewrite the table. The CHECK is added NOT VALID: it still
-- enforces every new write, while skipping the full-table scan that a validated
-- ADD CONSTRAINT would run under ACCESS EXCLUSIVE on a hot agent_commands
-- table. Every existing row reads '' by construction, so there is nothing to
-- validate; run VALIDATE CONSTRAINT separately if that ever stops being true.
ALTER TABLE agent_commands
    ADD COLUMN IF NOT EXISTS closed_by TEXT NOT NULL DEFAULT '';

ALTER TABLE agent_commands
    ADD CONSTRAINT agent_commands_closed_by_check CHECK (closed_by IN ('', 'server')) NOT VALID;