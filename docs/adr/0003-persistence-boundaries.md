# ADR 0003: Agent and Server persistence boundaries

- Status: Accepted
- Date: 2026-08-24

## Server

PostgreSQL is authoritative for tasks, shards, attempts, commands, durable
events, leases, cursors, and result-session metadata. Multi-row control-plane
changes use the `store.AgentUnitOfWork` interface; callers must not emulate
these transactions with a sequence of ordinary CRUD calls.

Schema changes are versioned SQL files under `migrations` and are embedded in
the `dataflux-db` binary. The migration Job is the only production schema
writer. Server startup checks that the schema is clean and satisfies its
minimum version; it never applies migrations itself. A newer
expand-compatible schema remains acceptable during a mixed-version rollout or
binary rollback.

## Agent

The Agent uses modernc.org/sqlite with WAL, FULL synchronous mode, foreign keys,
one writer, and explicit schema versions. The database stores command receipts,
execution intents, attempt checkpoints, and unacknowledged durable events.
High-frequency progress and resource samples are not durable rows.

The Server never reads or writes the Agent database. Losing the database cannot
turn an attempt into success or failure; it disables scheduling and triggers
snapshot reconciliation.
