# ADR 0004: PostgreSQL migrations and Server Lease

- Status: Accepted
- Date: 2026-08-24

## Schema lifecycle

PostgreSQL schema changes are embedded, versioned golang-migrate files. The
`dataflux-db` binary is the only production schema writer. It runs under
the PostgreSQL advisory lock provided by the migration driver before a Server
rollout. Server startup only checks that the schema is clean and at least the
minimum version required by that binary. Acceptance of a newer schema checks
the schema version only. Mixed-version operation also requires compatible
execution state.

## Active/standby lifecycle

Every Server process campaigns for `dataflux-server-primary` in PostgreSQL.
Lease acquisition, expiry checks and renewal use `NOW()` in the database.
Renewal by the same owner preserves `scheduler_epoch`; an expired-Lease
takeover obtains a new value from the global sequence.

Only the Lease holder starts Scheduler, Server background work and legacy
Worker management. `/healthz` reports process liveness. `/readyz` and normal
HTTP traffic are gated by current Lease ownership. Any renewal uncertainty
revokes readiness and cancels the leader context before another campaign.
After leader work is canceled and Agent streams are closed, graceful shutdown
conditionally expires the Lease using its owner and epoch. This accelerates a
planned takeover without allowing an old primary to release a newer Lease.
An ungraceful process or node failure cannot run that path, so takeover still
waits for the database-clock TTL.

The standby is intentionally not Ready. Kubernetes replacement may therefore
pass through zero Service endpoints, and deployment verification waits for two
updated replicas plus exactly one Ready primary rather than using the standard
two-Ready rollout condition.

## Transaction boundaries

Shard assignment, attempt creation and command outbox insertion share one
transaction that locks and validates the current Lease. Durable events are
deduplicated by event ID and Agent epoch sequence, applied only in contiguous
sequence order, and commit business state, command state and the ACK cursor in
one transaction. Worker connection cleanup uses `connection_id` compare-and-
set so an old stream cannot overwrite a newer connection.

On reconnect or primary change, delivery resets and recovers commands in every
non-terminal state: `pending`, `sent`, `acked`, `executing`, and `unknown`.
Redelivery preserves the original command ID and fencing fields. A timed-out
never-sent command expires; a timed-out sent command becomes `unknown` and is
reconciled rather than being treated as never delivered.
