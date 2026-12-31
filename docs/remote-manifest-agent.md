# Remote Manifest Splitting

## Purpose

`POST /api/tasks/{task_id}/paths-file` accepts a large file or directory list.
The Server sends `SplitManifest` to an Agent so the list can be streamed and
split without putting its contents in gRPC or PostgreSQL.

The input may be a user-selected rclone remote file. Generated parts always go
to the Agent `worker_dir`.

## Protocol

Important `SplitManifest` fields:

| Field | Meaning |
|---|---|
| `fs` + `manifest_path` | Input TXT. Absolute paths are opened locally; named remotes are streamed by rclone. |
| `task_id` | Output task namespace. |
| `manifest_version` | Immutable split-attempt namespace. |
| `list_type` | `file_list` or `dir_list`. |
| `entries_per_shard` | Maximum lines per part. |

`manifest_dir` (the field formerly named `output_dir`) carries the Worker's
region manifest root, an absolute shared directory set on the Server. The Agent
appends `sync-tasks/<task_id>/manifests/<manifest_version>` below it and
requires the root to exist; empty means the output stays below `worker_dir`.

## Output

```text
<worker_dir>/sync-tasks/<task-id>/manifests/<manifest-version>/
├── metadata.json
├── part-000001.txt
├── part-000002.txt
└── _COMMITTED.json
```

Parts are UTF-8 text with one source-root-relative path per line. Empty lines
and `#` comments are ignored. `_COMMITTED.json` is written last and records the
final part list, sizes, line counts and checksum.

The command result contains only metadata and absolute part paths. The large
contents never return through the Agent control stream.

## Scheduling Requirement

The split Agent and every Worker that may copy a generated shard must mount
the same `worker_dir` at the same absolute path. A common NFS/PVC is supported;
different tasks do not collide because task IDs are globally unique, and
retries use new manifest versions.

If a copy Agent cannot see the absolute part path, it fails clearly. There is
no fallback that uploads the generated part to S3 or routes it through the
Server.

## Copy Execution

The Server stores the generated absolute file in `Shard.ManifestPath`. During
`StartCopy`, the Agent passes the visible local file to rclone as
`--files-from-raw`. A remote manifest path is staged by the Agent's local
rclone RC into:

```text
<worker_dir>/sync-tasks/<task-id>/staged-manifests/parts/part-XXXXXX-<attempt-id>.txt
<worker_dir>/sync-tasks/<task-id>/staged-manifests/metadata/part-XXXXXX-<attempt-id>.json
```

For `operations/copyfile`, the transport path is split into a filesystem rooted
at the shard's parent directory and a remote containing only the shard filename.
For example, `producer-sftp:/shared/task/part-000001.txt` becomes
`srcFs=producer-sftp:/shared/task` and `srcRemote=part-000001.txt`. This is
required for absolute SFTP paths so object lookup and object open resolve the
same server-side path.

The source part number is preserved and combined with the attempt ID. Its JSON
record stores both RC parameter pairs and their complete source/destination
paths. That handoff never sends bytes through the Server.

## Progress Denominators

For file-list shards, the Server prefills `Shard.TotalFiles` from valid manifest
lines. Directory-list lines count directories, not files, so their file totals
remain sampled. Task-level weighted progress is withheld until importing has
finished and all shards are known; partially produced shard counts must not be
reported as a complete denominator. Non-manifest directory scans use shard
progress rather than rclone's rolling file/byte samples. Explicit file lists use
prefilled file totals; capacity insights retain their separate statistics.

## Diagnosis

```bash
base="$WORKER_DIR/sync-tasks/<task-id>/manifests/<version>"
cat "$base/metadata.json"
find "$base" -maxdepth 1 -type f -ls
cat "$base/_COMMITTED.json"
```

Agent logs include the input path, output directory, progress line count,
written shard number and commit marker. Files are deliberately retained until
GC is designed and enabled.

## Worker Selection and Mount Validation

User-selected pinned Workers continue to constrain split and copy scheduling.
Named local remotes keep the pinned set unchanged. For user-provided bare paths,
a single Worker is selected and pinned; multiple pinned Workers are rejected.
An internal diff processor can split its generated local output without changing
the original task's pinned set.

Pinned local access is checked for the manifest and transfer destination.
A fresh successful mount snapshot confirming missing mounts returns HTTP 409.
Missing, failed, stale or expired snapshots return HTTP 503 for pinned Workers.
Automatic selection excludes confirmed missing mounts but keeps unknown snapshots
eligible. Remote updates and periodic Agent probes refresh mount information.
