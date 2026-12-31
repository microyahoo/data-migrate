-- Retention pruning in CleanupObservations deletes shard_events oldest-first
-- (ORDER BY received_at, ctid LIMIT 1000). The existing indexes are keyed by
-- command_id or attempt_id, so without this the batched delete seq-scans the
-- whole table on every hourly round.
--
-- Keep exactly one statement in this file (see 000044): the migrator runs a file
-- as a single Exec inside one implicit transaction, which rejects CONCURRENTLY.
-- No IF NOT EXISTS on purpose: an interrupted build leaves an INVALID index that
-- IF NOT EXISTS would silently accept.
CREATE INDEX CONCURRENTLY shard_events_received_at_idx ON shard_events(received_at);
