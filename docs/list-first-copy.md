# List-first Copy

## Purpose

List-first copy lets the source Agent list files and commit copy shards while
listing is still running. It avoids loading a very large path list into the
Server and lets the first completed shard run before the final shard count is
known.

Generated files are stored under `agent.worker_dir`; no generated manifest is
uploaded to a separate rclone artifact remote.

## Flow

```text
Server selects the source-side Agent
  -> Agent lists the source
  -> Agent writes part-000001.txt
  -> Agent emits ManifestShardWritten
  -> Server persists and dispatches shard 1
  -> listing and copying continue concurrently
  -> Agent writes _COMMITTED.json last
  -> Server records the final line and shard counts
```

`manifest_produced_shards` is the number already observed by the Server.
`manifest_shards` is the final count and remains zero until `_COMMITTED.json`
has been written and the completion result has been accepted.

## Directory Layout

```text
<worker_dir>/sync-tasks/<task-id>/manifests/<manifest-version>/
├── metadata.json
├── selection.txt
├── part-000001.txt
├── part-000002.txt
└── _COMMITTED.json
```

- `metadata.json`: task ID, source root, list type and manifest version.
- `selection.txt`: local copy of an optional file or directory selection.
- `part-*.txt`: paths relative to the copy source root, one file per line.
- `_COMMITTED.json`: final checksum, counts and complete part list. It is
  written after all parts.

The manifest version is an immutable producer-attempt namespace. A retry must
use a new version so it cannot overwrite shards already observed from an
older producer.

## Listing Modes

- Local or region-resolved SFTP paths use the Agent's native concurrent local
  walker.
- Other remotes use rclone listing. File selections are processed in bounded
  batches of at most 500,000 entries.
- Missing entries in a file selection are omitted; directories and other
  non-regular source entries remain invalid. Diff precheck additionally writes
  `source-missing.txt` and exposes its missing count and path on the task detail.
- A candidate TXT selected through a named local remote is converted to a
  same-region SFTP remote using the longest matching path prefix. The persisted
  `manifest_source` is therefore network-accessible and is not used as a local
  mount constraint for copy-shard scheduling.
- When the consuming Agent is in that SFTP remote's region, the Server sends
  an optional local-path hint **alongside** the transport address. The Agent
  opens and validates the file before hard-linking (or symlinking) it. If the
  file is unreadable or linking fails, it falls back to asynchronous RC copy.
  The local hint never replaces the transport contract.

List-first is not a filesystem snapshot. Files created, removed or changed
during listing may produce a manifest that represents different points in
time unless the underlying source provides snapshot semantics.

## Copy-side Access

Each Shard stores the absolute path of its `part-*.txt`. A copy Worker in the
producer region may use that path directly. A Worker in another region cannot
assume the path is visible: before copying, the Server requires an SFTP mapping
for the producer `worker_dir`, and the Agent copies the shard through its local
rclone RC client into its own `worker_dir`. The Server does not stream file
contents.

The same explicit transport rule is used by diff precheck: source and
destination Agents generate raw inventories locally, then the selected
processor Worker pulls each raw file through RC copyfile before sorting and
comparing. Region equality is only an optimization for shared worker_dir; it
is not a cross-region visibility guarantee.

For a user-provided remote TXT, the Agent first materializes the single file as
`selection.txt` below `worker_dir/sync-tasks/<task-id>/manifests/<version>/`.
It links a readable local hint or downloads through asynchronous RC copyfile,
then scans the local file to create parts. No `core/command cat` or Server data
relay is used. The TXT location is independent of the data root: its entries
are relative to the transfer source, not relative to the directory holding TXT.

SFTP absolute paths retain the slash (`remote:/mnt/data/list.txt`). Relative
paths (`remote:user/list.txt`) are resolved against the configured remote root.
Older picker values containing the complete configured prefix without its
leading slash are normalized once before resolution, avoiding doubled roots.

## Cancellation And Restart

- Cancellation wins at the Store boundary: a late shard event cannot promote
  a canceled or deleted task.
- The Agent context stops listing and prevents additional shard commits.
- Split, list and diff commands honor the command deadline and manifest cancel
  command. Staging an assigned copy shard also responds to attempt cancellation.
- Split/list cancellation is scoped to `<task-id>/<manifest-version>`; delayed
  cancels cannot poison a new producer version for the same task.
- Best-effort shard events permit early scheduling. The durable final result
  includes the part summaries, which the Server idempotently reconciles before
  committing the final count. Lost events cannot leave uncreated shards waiting.
- Internal diff-to-split admission errors are recorded on the parent task;
  there is no HTTP caller to display these errors during a background handoff.
- Server restart must not blindly restart a producer. Recovery must inspect
  task state, manifest version, committed shards and the marker first.
- Agent-reported line counts and checksums are diagnostic today. A future
  integrity pass should independently verify `_COMMITTED.json` before commit.

## Diagnosis

```bash
base="$WORKER_DIR/sync-tasks/<task-id>/manifests/<version>"
cat "$base/metadata.json"
ls -alh "$base"
cat "$base/_COMMITTED.json"
```

Server log keywords:

```text
list-first task <id>: dispatch source listing
list-first task <id>: listing committed
manifest shard event
```

Agent log keywords:

```text
list-first manifest start
list-first shard committed
list-first manifest complete
```

## Manifest handoff between Workers

Manifest shards are written below the producer Agent's `worker_dir`.

- Workers in the same region may share `worker_dir`. The Agent checks that
  each shard is a readable regular file. A network fallback is provided when
  an SFTP mapping exists, so a missing local mount can still copy the shard.
  TODO: verify regional sharing and cache the result; no mapping plus no local
  visibility is an explicit error, never an unbounded wait.
- For a Worker in another region, the Server maps the producer's absolute
  manifest path to an SFTP remote in the producer region. The transfer Agent
  does not trust a same-named local file in a different region. Its local
  rclone RC copies the shard directly into
  `<worker_dir>/sync-tasks/<task-id>/staged-manifests/parts/part-XXXXXX-<attempt-id>.txt`.
  The sibling `metadata` directory contains one JSON record with the same
  basename for each copy attempt. The globally unique attempt ID isolates
  retries and concurrent shard copies. Manifest bytes do not pass through the
  Server.
- RC `operations/copyfile` is started with `_async=true` and tracked through
  `job/status`. Job submission has a five-minute timeout; each status request
  retains the normal 30-second RC HTTP timeout. Transfer duration is bounded
  by the caller context and a 24-hour backstop (Client.CopyFileTimeout can
  override it). Cancellation, timeout or a failed status request triggers a
  best-effort job stop, with stop failures logged. An uncertain submission is
  tagged with a unique group for cleanup and is never automatically resubmitted.
- Downloads use uniquely named `*.inprogress` files, atomically renamed only
  after successful job completion. Shards and markers are written, synced and
  renamed before publication. Failed partial files remain for diagnosis.
- Cross-region dispatch fails before command persistence when no SFTP mapping
  covers the producer `worker_dir`. Configure an SFTP remote in the producer
  region whose `mount_points` or `local_root` covers that directory.

No automatic cleanup is performed yet.

## Deployment And Regression Checks

Upgrade Server and participating Agents together: the protocol now preserves
local hints and returns final list-first shard summaries. No database migration
is needed. Existing malformed task paths are not rewritten in the database;
recreate them with the corrected picker after deployment.

The shared implementations are `internal/agent/manifest_transport.go` (single
file materialization), `manifest_split.go` (local splitting), and
`manifest_staging.go` (copy-attempt handoff). API completion reconciliation is
in `internal/api/manifest_reconcile.go`.

```bash
go test ./...
DATAFLUX_RCLONE_POC=1 go test ./internal/agent -run TestManifestWorkflowsWithRealRclone -v
```

The opt-in test starts an isolated local rcd and covers file/directory/all-file
listing, export, diff, split, shard staging and actual FilesFromRaw copy. It
does not validate production SFTP credentials, regional mounts or 100 GiB load.
