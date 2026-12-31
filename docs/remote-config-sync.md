# Remote configuration synchronization

Creating or updating a remote validates and stores its configuration, persists a
`sync` operation, and returns without waiting for Worker configuration delivery.
POST retains HTTP 201 and PUT retains HTTP 200. Both return `{ "remote": ... }`;
the old synchronous `push_results` field is removed. SFTP key-file validation and
key materialization still run before saving and can return a validation error.

## State and concurrency

- `running`: background delivery, at most 8 concurrent Workers per operation.
- `succeeded`: every contacted Worker acknowledged the authoritative inventory.
- `failed`: at least one contacted Worker failed.
- `timed_out`: a Worker exceeded its timeout or the operation expired.
- Per-Worker `skipped`: disconnected Workers are not contacted. They receive the
  latest inventory through the existing reconnect flow.

The per-Worker timeout is 15 seconds, including waiting for that Worker's config
serialization gate. Waiting in the batch queue does not consume this timeout.
An operation has a 5-minute overall deadline. Different remote updates still
serialize inventory changes on each Worker; each delivery builds the latest full
inventory after acquiring that Worker's gate.

Local remotes require no rclone configuration delivery and immediately finish;
mount discovery continues through the separate existing refresh path. A batch
with no connected Workers finishes successfully with skipped/empty results,
without claiming those Workers received the configuration.

## Persistence and UI

Migration 25 adds the nullable `remotes.sync` JSONB column. It records the operation
ID, timestamps, deadline and per-Worker status/error. GET/list remote responses
include the latest progress. The management page polls every 2 seconds and shows
a spinner, completed/total counts, offline skips and expandable Worker results.
The editing page also polls and disables editing during synchronization.

Update and delete enforce the running-operation lock atomically in the Store,
including across Server instances. Background progress updates only `sync`, with
an operation-ID fence, so delayed results cannot overwrite a subsequent save.
Failures/timeouts unlock editing; saving again starts a new operation.

If the Server restarts, unfinished operations are not automatically replayed.
At the persisted deadline, read responses report timeout and the Store permits
editing again. This prevents a permanent UI lock without a recovery goroutine.
Timeout means delivery was not confirmed: an Agent may have applied the command
before acknowledgement was lost. Reconnect/save sends the latest inventory again.

Logs include `remote`, `remote_id` (batch start), `operation`, `worker`, status,
elapsed time and failure reason. Search by the operation ID to follow one save.
Deletion retains its existing inventory-removal flow; only deletion of a remote
with a running save operation is rejected.

## Verification

API tests cover immediate save response, mutation locks, offline skips, terminal
results and expired-operation fencing. Frontend tests cover the pending-save
message, disabled controls, progress and unlocking with failure details.
