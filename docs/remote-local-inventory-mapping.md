# S3 Gateway Local Inventory Mapping Design

- Status: Proposed
- Date: 2026-09-11
- Scope: Diff manifest and manifest export inventory only

## 1. Problem

A storage system can expose the same data through two interfaces:

1. The DataFlux task copies data through an S3 gateway, for example
   `tencent-cos:bucket-a/training`.
2. Workers in the storage region can see the same objects through a mounted
   local filesystem, for example `/mnt/tencent-cos/bucket-a/training`.

For large trees, local traversal can be materially faster and place less load
on the S3 gateway than `rclone lsf`. The copy endpoint must nevertheless stay
as the S3 gateway because that is the user-selected transfer contract.

The current SFTP localization implementation proves the general pattern:
the Server selects a region Worker and rewrites only its list request to an
absolute local path. This design generalizes that idea without treating an S3
remote as a local remote or changing the rclone configuration used for copy.

## 2. Goals

1. A user can explicitly choose local mapped listing for either side of a
   manifest export or diff manifest task.
2. `StartCopy` and all normal sync paths continue to use the selected S3
   remote unchanged.
3. Agent inventory output stays relative to the original task root, so sort,
   `comm -23`, and later `--files-from-raw` work exactly as today.
4. The resolved mapping, Worker, and validation result are persisted for
   diagnosis and reproducibility.
5. Invalid, ambiguous, stale, or unavailable mappings fail clearly. The
   system must never silently list a different local path.

## 3. Non-goals

- Replacing S3 gateway traffic for actual copy, read, write, or delete.
- Automatically inferring that an arbitrary local directory equals an S3
  bucket or prefix.
- Supporting write-through local mappings.
- Promising snapshot consistency between the S3 gateway and the local mount.
- Reusing this mapping for capacity-query insight tasks in the first release.

## 4. Terminology

| Term | Meaning |
|---|---|
| Network remote | The task-facing rclone remote, such as an S3 gateway. |
| Local projection | A configured `local` remote whose mount is visible on Workers in one region. |
| Mapping | An asserted equivalence between one network path prefix and one local path prefix. |
| Inventory endpoint | The path and list implementation used only by `BuildDiffInventory`. |
| Transfer endpoint | The original task `source_fs` or `destination_fs` used by rclone copy. |

For example, one mapping may assert:

```text
Network remote:  tencent-cos:bucket-a/training
Local projection: tencent-cos-local:/mnt/tencent-cos/bucket-a/training
Region:          tencent-shanghai
```

For a task source `tencent-cos:bucket-a/training/run-42`, inventory uses
`/mnt/tencent-cos/bucket-a/training/run-42`, while copy continues to use
`tencent-cos:bucket-a/training/run-42`.

## 5. Configuration Model

### 5.1 Dedicated mapping records

Do not store these mappings in `Remote.Params`:

- `Params` becomes part of the rclone remote configuration and must not carry
  control-plane-only path topology.
- Existing `mount_points` describe selectable roots of one remote. They do not
  assert equivalence between two different access protocols.

Introduce a dedicated persistent resource, initially named
`remote_inventory_mappings`:

```text
id
network_remote_id          required; must reference an S3-compatible remote
local_remote_id            required; must reference a local remote
network_prefix             required; relative to the network remote, e.g. bucket-a/training
local_prefix               required; absolute path under the local remote mount
enabled                    required
created_at, updated_at
```

The mapping region is derived from `local_remote.params.dm_region`, not copied
as independent mutable data. This prevents a mapping from claiming one region
while its local projection is configured in another.

`local_prefix` must be equal to or below a configured mount point of the
referenced local remote. A local projection therefore participates in the
existing Worker local-mount health check.

### 5.2 Constraints

At create/update time, validate all of the following:

1. `network_remote_id` and `local_remote_id` exist and are distinct.
2. The network remote type is one of the explicitly supported object-storage
   types. The first implementation supports `s3`; a future backend must opt
   in rather than inheriting this behavior accidentally.
3. The local remote has a non-empty `dm_region` and at least one mount point.
4. `network_prefix` is a normalized object key prefix: no leading slash,
   no empty path segment, no `.` or `..`, and no path escaping after decoding.
5. `local_prefix` is an absolute normalized POSIX path and lies within a local
   remote mount point on a path-component boundary.
6. The same `(network_remote_id, network_prefix, region)` cannot have two
   enabled mappings. Overlapping prefixes are allowed only when the longest
   network prefix determines a unique winner.
7. A mapping cannot be enabled until at least one connected Worker in the
   derived region has positively reported the required local mount accessible.

Mapping changes must increment the row version or update timestamp. A task
stores the mapping ID and resolved paths at dispatch, so later edits cannot
silently change an already created task's input.

### 5.3 Why reference a local remote

The recommended model references an existing `local` remote rather than
placing a bare host path in the S3 remote. This reuses:

- region ownership (`dm_region`),
- mount point selection and Worker mount validation,
- remote-management RBAC and audit records,
- the existing region -> Worker scheduling rules.

The mapping still stores `local_prefix`, because a single local remote mount
may expose several S3 buckets or prefixes.

## 6. User Experience

### 6.1 Remote management

On an S3 remote detail page, add an **Inventory local mappings** section.
Each row displays:

```text
S3 prefix -> local projection / local prefix -> region -> availability
```

Creating a mapping selects a local remote, then chooses or types a local path
below one of its mount points. The UI must display an explicit warning that
this setting accelerates listing only and does not redirect copy traffic.

Availability is read-only operational state, based on the latest Agent mount
check for Workers in that region. A stale or failed mount check is visibly
different from a verified mount.

### 6.2 Data insight form

For **Export manifest** and **Diff manifest**, each source/destination side
gets an inventory access selector after the task path is chosen:

```text
S3 gateway listing (rclone lsf)
Mapped local path: tencent-shanghai /mnt/tencent-cos/bucket-a/training
```

Only mappings whose network prefix contains the selected task path are shown.
The user must choose one mode explicitly; the first release does not make
local mapping an invisible automatic optimization.

When local mapping is selected, show the resolved local root as read-only and
the target region. Do not expose it as an editable task field. For a diff,
source and destination can independently choose gateway or local mapping.

Capacity query keeps its existing behavior in this release. This avoids
changing its scan semantics and result history without a separate design.

## 7. Task Data Model and API

### 7.1 Request fields

Extend the insight manifest request with one inventory access plan per side:

```json
{
  "source_inventory_access": {
    "mode": "mapped_local",
    "mapping_id": "rim_..."
  },
  "destination_inventory_access": {
    "mode": "gateway"
  }
}
```

Allowed modes are:

- `gateway`: use the original remote through `rclone_lsf`.
- `mapped_local`: require a mapping ID; use the resolved absolute local path
  through `native_local`.

The Server derives `source_region` and `destination_region` from the selected
mapping when mode is `mapped_local`. A caller-provided mismatched region is a
validation error.

### 7.2 Persisted execution plan

`diff_manifest_tasks` should persist immutable per-side fields in addition to
the existing `source_list_mode` and `destination_list_mode`:

```text
source_inventory_access_mode
source_inventory_mapping_id
source_inventory_network_root
source_inventory_local_root
source_inventory_worker_id

destination_inventory_access_mode
destination_inventory_mapping_id
destination_inventory_network_root
destination_inventory_local_root
destination_inventory_worker_id
```

The exact column names may vary, but the stored record must answer:

1. Which user-facing S3 path was requested?
2. Which mapping revision was selected?
3. Which absolute local path did the Agent list?
4. Which Worker performed that listing?
5. Was the inventory endpoint gateway or mapped local?

Do not store credentials, bucket tokens, or arbitrary Agent environment
variables in these fields.

## 8. Resolution and Scheduling

### 8.1 Resolve before dispatch

For every manifest side, the Server resolves an `InventoryAccessPlan` before
creating or dispatching the task:

```text
Task path:       tencent-cos:bucket-a/training/run-42
Mapping prefix:  bucket-a/training
Local prefix:    /mnt/tencent-cos/bucket-a/training
Relative suffix: run-42
Resolved local:  /mnt/tencent-cos/bucket-a/training/run-42
List mode:       native_local
Required region: tencent-shanghai
```

The join must be path-component-aware and reject escape attempts. It must not
use string replacement, and it must preserve an empty suffix as the configured
local prefix itself.

For `gateway`, the plan keeps the existing resolved rclone filesystem and
uses `rclone_lsf`.

### 8.2 Worker selection

Mapped local listing is a hard regional constraint:

1. Select only connected, schedulable Workers in the mapping's region.
2. Select only Workers whose latest successful mount check includes the
   mapping's required local mount point.
3. If none are available, fail creation or dispatch with a specific
   `no verified Worker for mapped inventory` error. Do not fall back to an
   arbitrary Worker or silently change to gateway listing.

If the chosen Worker disconnects before command delivery, the Server may pick
another Worker only in the same region with the same verified mount. It must
persist the new Worker ID and log the retry. It must never cross regions for a
mapped-local plan.

Gateway listing retains current soft-region preference semantics.

### 8.3 Agent command

`BuildDiffInventory.Fs` receives only the inventory endpoint:

- gateway plan: `tencent-cos:bucket-a/training/run-42`, list mode
  `rclone_lsf`;
- mapped plan: `/mnt/tencent-cos/bucket-a/training/run-42`, list mode
  `native_local`.

The Agent's local walker writes paths relative to that root. It therefore
emits `epoch-1/file.bin`, not either absolute local paths or S3 URLs. This is
the key invariant that allows the two sides to be sorted and compared.

No `StartCopy` command uses the local path. The eventual sync task still reads
the final manifest as paths relative to its selected S3 source root.

### 8.4 Processor selection

Processor selection remains independent of inventory endpoint selection.
It should prefer a Worker that avoids raw inventory transfer, then use the
configured shared manifest remote's region and future CPU/memory scoring.
The processor must not assume it can see a data-side local mapping unless it
is the same selected Worker.

## 9. Correctness Requirements

### 9.1 Path equivalence

The mapping is a strong assertion, not a performance hint. For every object
under `network_prefix`, the local projection must expose the same logical
relative path. Operators must account for:

- bucket component inclusion or omission in the local mount;
- case sensitivity;
- Unicode normalization;
- URL escaping and literal `%` characters;
- object keys containing repeated slashes, trailing slashes, or control
  characters;
- directory-marker objects in S3 versus filesystem directories;
- symlinks, special files, and permission-denied files on the local mount.

The mapping implementation must document its object-key normalization. It is
safer to reject unsupported names during local listing than to normalize them
into a different key and produce a false diff.

### 9.2 Snapshot and consistency

Mapped local listing and S3 gateway listing may observe different moments or
different metadata propagation states. A diff using one local side and one
gateway side has no global snapshot guarantee.

The task UI and documentation must retain this warning:

> Diff manifest listing does not provide snapshot consistency unless the
> underlying storage provides a consistent snapshot shared by both endpoints.

For correctness-critical migrations, operators should create a storage
snapshot, freeze writers, or use the same storage-side snapshot identifier for
both views before starting the task.

### 9.3 Permission equivalence

The Worker process's local filesystem permissions can differ from the S3
credential permissions. A local path that is readable by root but not by the
DataFlux Agent service account is invalid. Conversely, a local projection may
contain data not accessible through the S3 credential. Mapping verification
must run under the actual Agent identity.

## 10. Validation and Observability

### 10.1 Mapping verification

Creating a mapping performs a lightweight Agent-side validation on one Worker
in the target region:

1. Verify the local prefix exists and is a directory.
2. Verify the Agent service account can traverse it.
3. Verify the local remote mount health record contains its mount point.
4. Optionally compare a configurable small sample of known paths through both
   interfaces. This is advisory only; it does not prove full equivalence.

The validation result records Worker ID, timestamp, resolved path, and a
bounded error message. It must not enumerate the full tree at configuration
time.

### 10.2 Runtime checks and logs

Before list dispatch, re-check Worker mount freshness. Emit structured logs:

```text
diff manifest <id>: source inventory access=mapped_local
  remote=tencent-cos:bucket-a/training
  mapping=<id> region=tencent-shanghai worker=<id>
  local_root=/mnt/tencent-cos/bucket-a/training mode=native_local
```

Task status should expose the access mode, mapping name or ID, Worker, raw
line count, raw bytes, and failure reason for each side. The UI must make a
mapped-local inventory visually distinct from a gateway inventory.

Metrics to add:

- inventory duration, line count, raw bytes by access mode and remote type;
- local mapping validation success/failure and staleness;
- mapped-local no-eligible-Worker failures;
- local versus gateway listing throughput for the same storage class.

Never put S3 credentials, complete untrusted filenames, or unbounded rclone
output in labels or task table fields.

## 11. Failure, Retry, and Cancellation

| Condition | Required behavior |
|---|---|
| Mapping disabled or deleted before start | Fail before Agent dispatch; require a new task with an explicit plan. |
| Mapped local root missing | Fail that side as non-retryable configuration/storage error; cancel the peer inventory. |
| Worker mount check stale or failed | Do not dispatch; retry only after a fresh successful check. |
| Selected Worker disconnects | Retry only on another verified Worker in the same mapping region. |
| Local listing permission denied | Fail and preserve raw work directory for diagnosis. |
| One diff side fails | Use existing fail-fast cancellation for the peer side. |
| Server restart | Keep existing policy: do not blindly regenerate inventories for a changing source; mark the in-progress manifest task failed and require explicit retry. |

The resolved access plan is immutable once listing starts. Retrying creates a
new manifest task or explicit retry version; it does not mutate a completed or
partially written inventory in place.

## 12. Rollout Plan

1. Add mapping model, migration, remote-management CRUD, and mount validation.
2. Add Server-side plan resolver with unit tests for prefix, overlap, escaping,
   region and mount-health constraints.
3. Add Agent command/result fields only if needed to report the resolved
   endpoint; the existing `Fs` plus `ListMode` is sufficient for execution.
4. Add the explicit selector to insight export/diff UI and persist the plan.
5. Run canary manifests where both sides are listed once through the S3 gateway
   and once through local mapping; compare sorted inventories and investigate
   all differences.
6. Enable the mapping for production tasks only after throughput and result
   equivalence have been observed for representative prefixes.
7. Consider applying the pattern to capacity queries only after their snapshot
   and historical-report semantics have a separate review.

## 13. Test Matrix

At minimum, automate the following cases:

1. An S3 source maps to a local source; copy commands still use the S3 remote.
2. Source local mapping plus destination gateway produces correct relative
   source-minus-destination output.
3. Both sides map locally in different regions.
4. A mapping whose local prefix is not mounted on the selected Worker is
   rejected before dispatch.
5. Longest matching network prefix wins; equal-prefix ambiguity is rejected.
6. A path outside the mapping prefix, `..`, encoded traversal, and malformed
   bucket/key forms are rejected.
7. S3 gateway access remains available when the user explicitly chooses
   gateway mode despite a local mapping existing.
8. A mapped-side failure cancels the peer listing and persists the original
   local path and Worker in diagnostics.
9. A Worker reconnect changes only the Worker assignment, never the mapping
   region or resolved local root.
10. Manifest output remains consumable by a normal S3-backed sync task.

## 14. Open Decisions

1. Whether one mapping record can reference multiple local projections in the
   same region for HA, or whether each projection is an explicit mapping row.
   The recommended first version uses explicit rows and rejects ambiguity.
2. Whether sampling should compare object size/mtime, a key-only listing, or
   a configurable hash subset. Sampling is diagnostic, never a proof.
3. Whether a failed mapped-local dispatch may offer a user-visible action to
   rerun through the S3 gateway. It must be an explicit new execution choice,
   not an automatic fallback.
4. The exact supported S3 key character policy for local traversal. This must
   match the rclone and filesystem behavior of the deployment.
