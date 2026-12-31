-- Agent command results are read by (command_id, event_type) newest-first.
-- Without an index, GetAgentCommandOutcome scans the whole event history
-- (5.1M rows; ~102ms per call in production). Only command events carry a
-- command_id, so a partial index keeps it to the ~13% of rows that can match.
--
-- Keep exactly one statement in this file (see 000044): multiple statements in
-- one Exec run inside an implicit transaction, which rejects CONCURRENTLY.
--
-- No IF NOT EXISTS on purpose (see 000044): an interrupted build leaves an
-- INVALID index that IF NOT EXISTS would silently accept. If that happened,
-- run `DROP INDEX IF EXISTS shard_events_command_lookup_idx;` before re-running.
CREATE INDEX CONCURRENTLY shard_events_command_lookup_idx
  ON shard_events (command_id, event_type, received_at DESC)
  WHERE command_id IS NOT NULL;
