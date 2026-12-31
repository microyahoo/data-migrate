# ADR 0001: Worker Agent execution model

- Status: Accepted
- Date: 2026-08-24

## Context

The current control plane talks directly to remote `rclone rcd` processes and
stores rclone job IDs in the Server database. The Worker Agent design needs a
stable process boundary and identifiers that remain meaningful across Server
failover without treating an rclone-local job ID as a distributed identifier.

## Decision

1. Each Worker runs one shared `rclone rcd` supervised by one Agent.
2. Every attempt uses its `attempt_id` as the rclone `_group` value.
3. Server failure, Server failover, and network loss do not restart the Agent or
   rclone. The Agent keeps supervising jobs and persists durable events locally.
4. The Agent and rclone are one execution failure domain. A new Agent process
   never adopts a job from an older rclone process generation. Kubernetes must
   terminate both processes with the container; systemd must clean the unit
   cgroup before restarting the Agent.
5. `rclone_job_id` is stored only in the Agent SQLite database. It may appear in
   bounded diagnostic output, but Server state transitions never depend on it.
6. `rclone_instance_id` identifies one rclone process generation and may be
   stored by the Server for reconciliation and diagnostics.
7. Within a still-running Agent and rclone generation, a lost RC response can
   be reconciled by listing jobs and selecting the unique job whose status
   reports `group == attempt_id`. Zero or multiple matches produce `unknown`;
   the Agent must not blindly repeat the side effect.

## Consequences

- Restarting the shared rclone affects every active attempt on that Worker, so
  planned restarts require draining and impact assessment.
- Agent/rclone generation changes move affected attempts to `interrupted` or
  `unknown`; the Server creates a new attempt only after reconciliation proves
  the old execution cannot continue.
- The implementation provides at-least-once command delivery with idempotent
  state transitions and reconciliation, not exactly-once side effects.

## Verification

`make poc-rclone` runs the real-rclone integration test. The production rclone
baseline is fixed in that test, which verifies that `job/list` plus
`job/status.group` can find the unique job for an attempt.
