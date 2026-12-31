# ADR 0002: Agent protocol and state machine contract

- Status: Accepted
- Date: 2026-08-24

## Protocol

The versioned protocol lives in `proto/dataflux/agent/v1`. Generated Go code is
committed under `gen/dataflux/agent/v1`. `make proto-check` is the drift and
lint gate.

Delivery is at least once. A received command ACK means the Agent has durably
stored the command receipt; it does not mean that the side effect started or
finished. Durable Agent events are acknowledged only with the largest
contiguous sequence committed by the Server.

Large command results use a separate durable chunk stream. The Agent stores
the complete result in SQLite before advertising its `result_id`; each chunk
has a SHA-256 checksum, and the Server acknowledges only its largest persisted
contiguous chunk. Reconnect resumes from that cursor. Result IDs equal command
IDs, making replay idempotent without coupling result chunks to event sequence
numbers.

`agent_epoch` is an Agent process generation. It is generated once when the
Agent process starts and remains stable across control-stream reconnects; a
process restart creates a new value so the Server can fence stale streams and
associate durable-event cursors with the right generation. The persistent
fencing key for an attempt command is `worker_id + attempt_id +
assignment_version + scheduler_epoch + payload_hash`.

## State rules

The executable transition tables are in `internal/agentcontract`.

- Successful, failed, canceled, and interrupted attempts are terminal.
- A snapshot cannot resurrect a terminal attempt.
- Cancellation completes only after a durable canceled event.
- `sent` commands whose deadline passes become `unknown`, not `expired`.
- Only a never-sent `pending` command, or an `unknown` command reconciled as
  never received, can become `expired`.
- Retrying business work creates a new attempt ID. It never reopens the old
  attempt.

## Remote configuration

Remote configuration is an authoritative versioned snapshot. The Agent accepts
only allowlisted S3 and SFTP fields, verifies a deterministic SHA-256 hash,
persists desired state before calling rclone, inventories existing remotes for
full backfill, and records the effective version only after every create/delete
succeeds. Replaying the same version and hash is a no-op; reusing a version with
a different hash is rejected. Credentials remain in the local desired/effective
payload only and are never copied into durable events or error text.
