-- Index the resume sweep's command lookup.
--
-- The sweep asks, for one Worker and one job: "which commands did you run that
-- could still be in flight, or that finished without anyone collecting them?"
-- Without this it scans that Worker's whole command history, which on a Worker
-- serving normal shard traffic is large and grows forever.
--
-- CONCURRENTLY, and therefore its own file with exactly one statement: the
-- migrator runs a file as a single Exec inside one implicit transaction, and
-- CREATE INDEX CONCURRENTLY cannot run in a transaction block. The same rule is
-- why 000047 / 000060 / 000061 / 000063 are one statement each. A plain
-- CREATE INDEX would hold a SHARE lock on agent_commands and block every command
-- insert for the duration of the build.
--
-- Ordered by updated_at, matching the query's time window. That query deliberately
-- has no ORDER BY: the caller sorts the handful of rows by created_at in Go, so
-- the index does not need to cover the output order.
CREATE INDEX CONCURRENTLY agent_commands_worker_updated_idx
    ON agent_commands(worker_id, updated_at DESC);
