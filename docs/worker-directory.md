# Worker Directory Layout

`worker_dir` is the root for DataFlux task artifacts created by the Server or
Agent. Agent directories may be a local disk or the same NFS mount on several
Workers. The layout uses task, manifest-version, and attempt IDs for isolation;
it does not add Worker names or IP addresses.

```text
<worker_dir>/
├── sync-tasks/<task-id>/manifests/<manifest-version>/
│   ├── metadata.json
│   ├── selection.txt
│   ├── part-000001.txt
│   └── _COMMITTED.json
├── sync-tasks/<task-id>/staged-manifests/
│   ├── parts/
│   │   └── part-000001-<attempt-id>.txt
│   └── metadata/
│       └── part-000001-<attempt-id>.json
├── insight-tasks/<diff-id>/
│   ├── source/
│   ├── destination/
│   └── processor/
└── uploads/<task-id>/
    ├── manifest-<random>.txt
    └── manifest-<random>.txt.metadata.json
```

## Directory Purpose

| Directory | Writer | Purpose |
|---|---|---|
| `sync-tasks/<task-id>/manifests/<version>` | source Agent | List-first shards, source selection, checksums, and commit marker |
| `sync-tasks/<task-id>/staged-manifests/parts` | copy Agent | Remotely stored shards staged for rclone copy attempts; the source part number and attempt ID form each filename |
| `sync-tasks/<task-id>/staged-manifests/metadata` | copy Agent | One source/destination and provenance record for each staged shard attempt |
| `insight-tasks/<diff-id>/source` | source Agent | Source selection and raw inventory |
| `insight-tasks/<diff-id>/destination` | destination Agent | Destination selection and raw inventory |
| `insight-tasks/<diff-id>/processor` | processor Agent | Linked/downloaded raw inventories, sorted inventories, sort temporary runs, and final diff |
| `uploads/<task-id>` | Server | Browser-uploaded manifest and provenance metadata |

When several Workers mount the same `worker_dir`, source, destination, and
processor files remain isolated by the globally unique task ID and their stage
directory. A manifest retry receives a new manifest version, and a copy retry
receives a new attempt ID. No Worker-specific directory is needed.

Generated manifests and inventories are not copied to a separate artifact
remote. Every Agent participating in one task must mount the same `worker_dir`
at the same absolute path. If a generated absolute path is not visible on a
selected Worker, that operation fails and reports the missing shared mount.

The Server does not use a worker_dir. A browser-uploaded manifest is written
once to the Server's upload temp dir (`DATAFLUX_SERVER_UPLOAD_TEMP_DIR`,
default the system temp dir) as `dataflux-manifest-<task-id>-*` and read by the
import. It is currently kept afterwards and only logged; automatic cleanup is
a TODO. At startup the Server logs any such file older than 24 hours but leaves
it in place.

Task IDs isolate different tasks on a shared NFS. Manifest versions isolate
producer retries, and attempt IDs isolate copy retries. The Server must still
serialize operations belonging to the same task and manifest version; two
concurrent producers for the same version would intentionally address the
same files.

## Locating A Task

```bash
find "$WORKER_DIR/sync-tasks/<task-id>" -maxdepth 4 -type f -ls
find "$WORKER_DIR/insight-tasks/<diff-id>" -maxdepth 3 -type f -ls
find "$WORKER_DIR/sync-tasks/<task-id>/staged-manifests" -maxdepth 3 -type f -ls
# On the Server:
find "${DATAFLUX_SERVER_UPLOAD_TEMP_DIR:-${TMPDIR:-/tmp}}" -maxdepth 1 -name 'dataflux-manifest-<task-id>-*' -ls
```

`metadata.json` identifies the source root, input manifest and generated path.
For large diff jobs, compare inode numbers with `ls -li` to determine whether
processor raw inputs are hard links or symbolic links.

## Retention

**The reconciliation loop is off by default.** Deletion is irreversible, so a
deployment enables it explicitly with `DATAFLUX_SERVER_MANIFEST_DIR_GC=true`
once its manifest roots are configured and verified. When enabled, the Server
reconciles every configured root once a day and deletes artifacts no live
record references:

- `sync-tasks/*/manifests/manifest_*`: a version directory is deleted when its
  task row is gone or its `manifest_version` has advanced.
- `insight-tasks/<job>`: a job directory is deleted when its
  `diff_manifest_tasks` row is gone, or when the job has been completed, failed
  or canceled for more than seven days. A job in any other state is never
  swept, however stale its files look.

Because the sweep removes the whole job directory, raw/sorted inventories,
attribute files and the result manifest are all gone once the retention window
passes. The detail page keeps the stored paths as history, but they no longer
resolve on disk.

Cross-region copy attempts stage shard copies under
`sync-tasks/<task>/staged-manifests/`. They are not covered by the manifest-root
sweep: an Agent deletes copies older than its attempt-log retention only when
`DATAFLUX_AGENT_STAGED_MANIFEST_GC=true` is set (off by default).

Regions that keep artifacts below `worker_dir` (no `manifest_dir` configured)
are not swept: those directories are per-Agent local state and remain available
for functional testing and diagnosis. Server-side upload temp files
(`dataflux-manifest-<task-id>-*`) are also still kept; see `keepManifestUploadTemp`.
