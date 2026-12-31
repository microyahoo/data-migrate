# Diff Manifest Development Guide

## Purpose

Diff Manifest builds source and destination file inventories, sorts both, then
writes `source - destination`. It supports standalone data insight jobs and the
internal precheck child job used by sync tasks.

Large inventory contents stay on Workers. PostgreSQL stores state, counts,
timings, Worker IDs and file paths only.

## State Machine

The insight list shows completed jobs at 100%; nonterminal jobs show their
actual phase rather than a percentage computed from nonexistent copy shards.
The file count is the final output line count after completion (including zero
for an empty diff), otherwise the available source inventory count. Average
listing speed uses completed inventory lines divided by listing duration;
for two-sided jobs it is weighted by the sum of both listing durations. It is
not a live rate and excludes sorting/comparison time. Agents currently report
counts at listing completion, so the UI shows no invented live count/rate.

Copy opens a prefilled insight creation form and requires confirmation; it
does not restart the original task. Cancel uses
`POST /api/insight/manifests/{id}/cancel`, requires insight execute permission
and ownership (or admin), stops the Server pipeline and sends
`CancelManifestOperation` to the distinct participating Workers. Failed
acknowledgements leave the job `canceling` with an error; cancel can be retried.
Late phase results cannot overwrite cancellation. Temporary files are retained.

```text
# 差异清单（mode=diff）
pending
  -> listing       source and destination Agents list in parallel
  -> sorting       processor sorts and de-duplicates both inventories
  -> comparing     processor computes source minus destination
  -> completed

# 导出清单（mode=export）
pending
  -> listing       source Agent lists the tree (all_files / dir_list only)
  -> attributing   source Agent lstats every path and writes the attribute TSV
  -> completed

# 导出清单 + file_list（用户已给清单，跳过 listing）
pending
  -> materializing drop the selection locally and `sort -u` it
  -> attributing
  -> completed

failed / canceling -> canceled
```

**Export manifests no longer run `sorting`.** `sort_export` exists only for the
diff pipeline, where `comm` requires both sides to be ordered. Export has no
`comm`, so sorting 30M lines (4 GiB of memory, minutes of CPU) bought nothing.

**Passthrough branch.** When an export task requests no attributes, no hash and
`list_type != file_list`, `inventory.raw.txt` is already the artifact: it is
relative to the source root and contains only existing files. The Server points
`output_path` at it directly instead of re-walking the tree (150-600 s for 30M
files) or copying it.

> **The one place `output_path` is not `source-files.txt`.** In that branch
> `output_path` names `.../processor/inventory.raw.txt`. Consumers must read
> `output_path` rather than guessing a filename.

**Row order differs by `list_type`.** `all_files` and `dir_list` are produced by
a concurrent walker, so their order is undefined (the walker's own comment says
so). `file_list` is materialized and `sort -u`-ed, so it is lexicographic. No
consumer requires order; if one ever does, add an explicit sort.

`source_status` and `destination_status` expose each listing side separately.
When one side fails, the Server marks the task failed, cancels the peer command
and records `retryable=true|false` in `last_error`.

Export Manifest is the one-sided form:

```text
pending -> listing -> sorting -> completed
```

## Worker Selection

New insight export and diff jobs default to a listing concurrency of 32 per Agent when
`list_concurrency` is omitted or non-positive. The creation form uses this
Server default; API callers can explicitly override it. Existing jobs retain
their stored concurrency. Sort parallelism is a separate setting.

- Source and destination listing are scheduled by their resolved regions.
- Local and SFTP mappings prefer native local traversal on the matching Agent.
- S3 and other non-local remotes use rclone listing.
- The processor currently prefers the source or destination region. CPU,
  memory, disk and transfer-cost scoring remain a scheduler TODO.

Candidate selection TXT files on a named local remote are always converted to
a covering SFTP remote in the same region before the task is persisted. The
mapping is selected by the longest matching local path prefix. This keeps the
selection transport independent from the listing and processor placement; a
missing mapping fails task creation instead of leaving a task waiting for a
Worker that mounts the original local remote. Absolute SFTP paths are preserved
during selection resolution.

The persisted path remains SFTP so another region can consume it. Before a
same-region inventory command is dispatched, the Server adds its absolute
local equivalent as a hint without dropping the SFTP address. The Agent opens
and validates the candidate TXT, then hard-links it into the side work
directory (or symlinks across filesystems). An unreadable local path or failed
link falls back to asynchronous RC `operations/copyfile` of that single file.

Cross-region inventory copies use asynchronous RC `operations/copyfile` jobs
and poll `job/status`. Copy duration is bounded by the workflow context rather
than the RC client's ordinary 30-second HTTP timeout, with a 24-hour backstop.
Timeout, cancellation and status failures stop the pending RC job; partial
downloads have unique names and are renamed only on success. See
[List-first Copy](list-first-copy.md) for the shared transport implementation,
deployment requirements and opt-in real-rclone regression test.

Same-region Workers try shared `worker_dir` files first, retaining an SFTP
fallback where configured (TODO: verify regional mounts). Different regions
must not reuse a same-named local file and need not share storage:
the processor stages raw inventories through RC copyfile using SFTP mappings,
with transport preflight before listing. Artifacts remain under `worker_dir`.

## Directory Layout

```text
<worker_dir>/insight-tasks/<diff-id>/
├── source/
│   ├── metadata.json
│   ├── selection.txt             # selected-file/dir input only
│   └── inventory.raw.txt
├── destination/
│   ├── metadata.json
│   ├── selection.txt             # selected-file/dir input only
│   └── inventory.raw.txt
└── processor/
    ├── metadata.json
    ├── source.raw.txt
    ├── destination.raw.txt
    ├── source.sorted.txt
    ├── destination.sorted.txt
    ├── diff-files.txt
    ├── source-minus-destination.txt
    └── sort-*                     # possible GNU sort temporary runs
```

For export jobs the processor output is `source-files.txt` instead of the two
diff result files, plus the attribute artifacts:

```text
<worker_dir>/insight-tasks/<export-id>/processor/
├── source-files.txt                 # one existing path per line (not produced by the passthrough branch)
├── source-files.attrs.tsv           # attribute TSV, header + one row per existing file
└── source-files.attrs.meta.json     # reproducibility sidecar (roots, columns, counters)
```

| File | Role |
|---|---|
| `source|destination/metadata.json` | Original root, list mode, list type, selection input and work directory. |
| `selection.txt` | Local copy of the optional user-provided candidate TXT. |
| `inventory.raw.txt` | One relative file path per line as observed on that side. |
| `processor/*.raw.txt` | Hard link to the side inventory; symbolic-link fallback is used across filesystems. |
| `*.sorted.txt` | `LC_ALL=C sort -u` output. |
| `diff-files.txt` | Direct local output of source-minus-destination comparison. |
| `source-minus-destination.txt` | Stable result path exposed by the task. |
| `source-files.txt` | Stable result path for one-sided export. |
| `source-files.attrs.tsv` | Attribute TSV: `path` plus the requested columns, `md5` last. |
| `source-files.attrs.meta.json` | Source roots, column order, time layout and counters for the run. |

The processor links the raw inventories instead of copying multi-gigabyte
files. Failure to resolve the source path means the shared `worker_dir` mount
is absent or mounted at a different absolute path.

## Listing Modes

| `list_type` | Input | Result |
|---|---|---|
| `all_files` | No candidate TXT | Every regular file below the selected root. |
| `file_list` | TXT with file paths: relative to the source root, or absolute under it | Candidate files that exist as regular files. |
| `dir_list` | TXT with relative directories | Files recursively found below every candidate directory. |

Native local traversal writes directly to one inventory file. It does not
create one fragment per directory. For non-local remotes, file selections use
bounded `--files-from` batches and directory selections issue one bounded list
operation per directory with configurable concurrency.

For `file_list`, every valid source-side entry must resolve to a regular file.
A directory, symbolic link, invalid path, or missing source entry fails the
task; the destination side may omit an entry because that absence is a valid
difference. The model reserves `source_missing_path` and
`source_missing_lines` for a future diagnostic report.

## Sort And Compare

The processor runs equivalent operations to:

```bash
LC_ALL=C sort --parallel=<N> -S <memory> -T <processor-dir> -u source.raw.txt -o source.sorted.txt
LC_ALL=C sort --parallel=<N> -S <memory> -T <processor-dir> -u destination.raw.txt -o destination.sorted.txt
LC_ALL=C comm -23 source.sorted.txt destination.sorted.txt > diff-files.txt
```

The Go comparison implementation streams sorted input, so it does not load
either full list into memory. GNU sort temporary runs stay in the processor
directory.

The comparison writes and counts `diff-files.txt`, then publishes
`source-minus-destination.txt`. The Agent flushes, syncs, closes and checks the
byte length before accepting either file. Publication uses explicit buffered
reads/writes (no filesystem copy offload), checks the copied byte and line counts, and
renames a same-directory `.inprogress` file only after the copy is complete.
Manifest export uses the same publication path. Failed partial files are
retained for diagnosis; no automatic cleanup is performed.

If the reported difference count does not match a downloaded result, compare
`wc -lc diff-files.txt source-minus-destination.txt` on the processor Worker.
If only the latter is short, comparison succeeded but result publication failed.
Inspect Agent errors for copied/stored/expected bytes and the retained partial
path. File lengths alone cannot prove content integrity on a faulty filesystem.

## Sync Precheck Handoff

When a sync task enables diff precheck:

1. The Server creates an internal Diff Manifest child task.
2. Both inventories and the result are generated under that child task ID.
3. The processor result is passed as an absolute local input to
   `SplitManifest` on the processor Agent.
4. Copy shards are written under the parent sync task directory.
5. The parent task continues through its existing importing and running states.

No generated file is copied through the Server or an S3 staging bucket.

The processor Worker is also the split Worker. Once the child diff task has
completed, the parent uses the processor-local result directly; it does not
preflight the producer Worker's worker directory again. Generated shards then
follow the ordinary copy scheduler. A pinned Worker may be outside a local
remote's region when a covering same-region SFTP mapping exists, allowing the
local endpoint and its SFTP equivalent to be used as the two sides of the
transfer.

## Consistency And Cancellation

List-first and Diff Manifest do not provide snapshot consistency unless the
underlying storage supplies snapshot semantics. Concurrent source changes may
be observed differently by each listing operation.

`CancelManifestOperation` cancels native walking, rclone listing, sorting and
comparison contexts. The Server Store remains the final fence: late results
must not revive a canceled parent task.

## Diagnosis

```bash
base="$WORKER_DIR/insight-tasks/<diff-id>"
cat "$base/source/metadata.json"
cat "$base/destination/metadata.json"
cat "$base/processor/metadata.json"
ls -alh "$base/source" "$base/destination" "$base/processor"
ls -li "$base/source/inventory.raw.txt" "$base/processor/source.raw.txt"
```

Server log keywords:

```text
processor selected
dispatch source list
dispatch destination list
source list completed
destination list completed
dispatch sorting
dispatch comparison
fail-fast
```

Agent log keywords:

```text
inventory start
raw inventory complete
processor source raw uses hard|symbolic
processor sorting complete
processor comparison complete
retaining temporary files
```

No automatic cleanup runs today. Raw inventories, sorted files, sort runs and
final results are retained for testing and diagnosis.

## Export Attributes

The callers-facing contract (creation fields, list-type choice, artifact format and
the two download paths) is documented on the API reference page at `/api/docs`,
generated from the OpenAPI operations `createInsightManifest` and `createInsightTask`.
This section is the design record.

Export manifests can attach per-file metadata to the result:

```json
{
  "mode": "export",
  "source_fs": "vepfs:data/",
  "list_type": "all_files",
  "export_attrs": ["Type", "Size", "AccessTime", "ChangeTime", "ModifyTime"],
  "export_hash": "md5sum"
}
```

### Selection sources

`file_list` and `dir_list` need a candidate list. It comes from exactly one of:

| 来源 | 字段 | 适用 |
|---|---|---|
| 远端 TXT | `manifest_fs` | 大清单；Worker 可访问的共享存储 |
| 粘贴 | `selection_paths` | 小清单；不想为几行路径建文件 |

两者**互斥**，同时传返回 400。`all_files` 没有候选清单，传 `selection_paths`
也是 400。

粘贴清单直接内联进 `BuildDiffInventory.SelectionPaths`（proto 13 号字段），
不落盘到 Server、不产生中间文件。上限：

| 限制 | 值 | 原因 |
|---|---|---|
| 行数 | 200,000 | Agent 命令体上限（`server.max_envelope_bytes`，默认 4 MiB） |
| 总字节 | 4 MiB | 同上；**这个才是真正的约束** |

> 为什么去重不在 Server 做：30M 条路径全内存去重需要 1.5-3 GB。去重放在
> Worker 的 `materialize` 阶段（`sort -u`，显式传 `--parallel`/`-S`），
> 与远端 TXT 走同一条路径。

### Attribute phase concurrency

`server.export_attr_concurrency` sets how many files the attribute pass
processes at once (default **32**, `0` means "use the default", max 256).

The default is deliberately higher than the diff pipeline's 4. Every `lstat` on
a network filesystem is a metadata RPC, so the phase is latency-bound rather
than CPU-bound:

| workers | lstat throughput (warm local NVMe) | per call |
|---|---|---|
| 1 | 168k stat/s | 5.9 µs |
| 4 | 616k stat/s | 1.6 µs |
| 8 | 1016k stat/s | 1.0 µs |

On vePFS the per-call latency is tens of microseconds instead of 6, so the pool
is the only way to hide it: 30M files serial is roughly 25 minutes of pure
waiting, versus ~3 minutes at 8 workers. Tune down to ~8 for local disks, where
syscall overhead dominates past that point.

Concurrency is **across files only**. A single file's checksum is inherently
serial (Merkle-Damgard), so raising this value cannot speed up one huge file.

### Columns

| `export_attrs` | TSV column | POSIX source |
|---|---|---|
| `Path` | `path` | input (always present) |
| `Type` | `type` | `file` / `dir` / `symlink` / `other` |
| `Size` | `size` | `st_size` (logical size, not allocated blocks) |
| `ModifyTime` | `mtime` | `st_mtim` |
| `AccessTime` | `atime` | `st_atim` |
| `ChangeTime` | `ctime` | `st_ctim` |
| (`export_hash`) | `md5` | file content, 32 lowercase hex chars |

`Name` and `CreationTime` are **not** accepted. `Path` already contains the
basename, and all three production network filesystems return `0` for
`STATX_BTIME`, so `CreationTime` would always be empty. Requesting either is a
400, exactly like any other unknown value.

Column order is fixed regardless of request order; the request only chooses
which columns appear. A consumer must locate columns by header, never by index.

### Artifact row order

Rows follow the candidate list exactly, in its order, anomalies included: the TSV,
the path list and the anomaly file are written by one committer that walks the seq
numbers in order. An entry that produced no file (missing, non_regular, stat_failed,
outside_root) therefore sits where its list line was, not in a block at the top.
Consumers that need a different order sort the artifact; `grep -v "	ok	"` is not a
safe way to find anomalies -- use the `status` column or the anomaly file.

What "the list" is depends on the source: `all_files`/`dir_list` consume the Worker's
inventory, while a `file_list` selection (pasted inline or uploaded as a TXT) is
normalised, de-duplicated and **sorted** during the materialize phase -- `sort -u` is
what makes the list unique, so those rows come out in sorted order rather than the
order they were pasted in.

The checkpoint is the committed prefix of that single stream:

```json
{ "committed_seq": 250000, "committed_offset": 138921,
  "attrs_size": 2891234, "paths_size": 987654, "issues_size": 0,
  "attrs_rows": 250000, "paths_rows": 240000 }
```

`committed_offset` is the candidate-list byte offset just after line `committed_seq`;
the `*_size` values are the bytes written to each artifact. A resumed run seeks the
candidate list there, truncates each artifact to its recorded size, and continues at
`committed_seq + 1`. There is no batch, no part file and no merge step, and no
second read of the candidate list -- one worker stats each file once.

### Task status

Two fields describe where a task is. `status` is the coarse value the task list
renders; `insight_stage` is the precise phase and is what a detail page should
show while the task runs.

| `insight_stage` | `status` | meaning |
|---|---|---|
| `pending` | `pending` | queued; no Worker has claimed it |
| `listing` | `running` | walking the source (and the destination, for `mode=diff`) |
| `sorting` | `running` | sorting the listings (`mode=diff` only) |
| `attributing` | `running` | computing attributes and checksums: an export with `export_attrs`/`export_hash`, or any `file_list` |
| `comparing` | `running` | comparing the two listings (`mode=diff` only) |
| `completed` | `completed` | artifacts written; archiving may still be running |
| `failed` | `failed` | terminal; `last_error` carries the reason |
| `canceling` | `canceling` | cancellation requested, pipeline unwinding |
| `canceled` | `canceled` | terminal |

`progress_pct` is `100` only for `completed`, and `0` when the task has no
denominator: every `mode=diff` task, or an export whose listing has produced no
rows yet. Otherwise it is `attrs_rows_done / source_lines`, capped at `99` so a
bar that has not reached the end still means "not finished" while the artifacts
are finalized and archived.

Two consequences for anyone rendering this:

- **`completed` does not mean the download is ready.** Archiving is a
  post-completion side effect, so `attrs_download_status` and
  `attrs_issues_status` go `uploading` → `ready` (or `failed`) after the task
  reaches `completed`. A download button must keep polling until neither field
  is `uploading`.
- **`attributing` is not always forward progress.** A timeout or an Agent
  restart leaves the task there with `attrs_interrupted_at` set and
  `attrs_resume_reason` explaining why, because the Worker's checkpoint is
  reused rather than the run being restarted. A large export can therefore sit
  in `attributing` across several attempts while `attrs_rows_done` keeps
  climbing.

### Status column

Every attribute TSV has a `status` column immediately after `path`. It is
implicit -- not part of `export_attrs`, and requesting it is a 400 -- and it
answers one question per row: does this line need attention?

Column 1 is always `path`, the same as every other list this product writes
(`inventory.raw.txt`, `source-files.txt`, the diff manifests), so `cut -f1` and
`awk '{print $1}'` keep working unchanged. A row's verdict sits in column 2,
still inside the first screenful, and `awk -F'\t' '$2 != "ok"'` lists the rows
worth looking at.

| `status` | meaning | in the copy list |
|---|---|---|
| `ok` | regular file, attributes present, checksum computed when one was requested | yes |
| `missing` | path does not exist (or vanished between listing and this pass) | no |
| `non_regular` | directory, symlink, socket, FIFO or device | no |
| `stat_failed` | `lstat` failed for a reason other than "not found" (`EACCES`, `EIO`, `ENAMETOOLONG`) | no |
| `outside_root` | resolved outside the source root | no |
| `checksum_unstable` | virtual file: `stat` size and content disagree, so no stable digest exists. Re-running will not help | yes |
| `checksum_changed` | size or mtime moved while the digest was computed | yes |
| `read_failed` | the read failed (`EIO`, `EACCES`, vanished mid-read); the reason is in the anomaly file | yes |

A row that is not `ok` carries the path and leaves the other attribute cells
empty; the checksum rows are the exception, because the file and its attributes
are real. `attrs_lines`, `difference_lines` and the copy list all count rows
with a real file: `ok` plus the three checksum statuses. A single unreadable
entry is never fatal -- only an entire processing window that cannot be `stat`ed
fails the run, because that means the source itself went away.

**An empty `export_attrs` and an empty `export_hash` mean "no attribute
manifest", not "a TSV with one column".** For `all_files` and `dir_list` the
Server then publishes the raw inventory as the result (`output_path` names
`inventory.raw.txt`, no `attrs.tsv` is written, and no `lstat` pass runs). For
`file_list` the pass runs anyway, because the candidate list has to be filtered
down to entries that still exist, and it produces a `path`-only TSV.

Requesting `["Path"]` explicitly is different from requesting nothing: it asks
for the one-column TSV on every `list_type`. The web form only sends the
attributes once at least one non-`Path` column is picked, because the
passthrough artifact already carries the same paths.

### Semantics

- **`ChangeTime` is not creation time.** `chmod`, `rename` and `link` all move
  `ctime`, and a copy creates a new inode, so `ctime` is always newer than the
  data. Use `ModifyTime` for data age.
- **`AccessTime` is advisory.** Linux defaults to `relatime` (updates only when
  atime is older than mtime/ctime or 24h have passed), and `noatime` disables it
  entirely. Hashing reads the file, so the phase stats before it reads; a
  consumer must not use `atime` to decide whether a file was read.
- **Times are fixed-width UTC**: `2006-01-02T15:04:05.000000000Z`. A zero
  nanosecond instant still renders nine fractional digits, so cells are equal
  length and directly comparable as strings. `time.RFC3339Nano` would trim
  trailing zeros and emit two shapes for the same instant.
- **`mtime` compares at second precision.** Nanosecond comparison produces false
  positives across filesystems (NFS is microsecond, ext4 nanosecond).
- **`md5` is only computed for regular files.** Directories and symlinks get an
  empty cell and do not count as errors. Opening a directory yields `EISDIR`,
  and opening a symlink follows it, hashing the target and refreshing the
  target's atime.
- **A per-file read failure writes `ERR:<reason>` and the phase continues.**
  Only infrastructure failures (writing the artifact, a non-`ENOENT` stat
  error) abort. Losing one checksum is recoverable; a truncated list is not.
- **No size threshold.** A 1 TiB file takes ~23 minutes and is hashed
  completely. Skipping it would trade "slow" for "incomplete".

### Path forms

Input may be absolute or relative; the `path` column is the input **stripped to
its form relative to `source_root`**. Absolute input is validated against the
source root (and its display form when a path alias is configured) and stripped;
a line that matches no prefix is skipped and counted in `attrs_skipped`. The
stripping applies to every row, including `missing`, `non_regular` and
`stat_failed`: a list line of `/data/root/a.txt` is reported as `a.txt` whether
or not the file still exists, so one naming convention covers the whole artifact.
`outside_root` is the one exception -- the line has no relative form, so it is
echoed as given. Longest-prefix matching is required: with `display=/mnt/data`
and `actual=/mnt/data/bucket`, an actual path must strip to `x`, not `bucket/x`.

The stripping above happens in the **attribute pass**, so it applies to exports.
A diff manifest compares its candidate list against the other side's inventory
verbatim, so an absolute line there never matches a relative one: keep diff
candidate lists relative.

A line starting with `#` is a comment, as in every other manifest file this
product reads (`docs/remote-manifest-agent.md`). It is never a path, so a file
whose name begins with `#` cannot be expressed in a candidate list and is
skipped by the attribute pass even when a walker listed it. Rename it or exclude
it deliberately -- the tooling cannot tell a comment from such a name.

### Verifying the result

```bash
# Absolute-ize the artifact path first: after cd, the relative name would point
# into source_root instead of the processor directory.
base=$(cd "$(dirname source-files.attrs.meta.json)" && pwd)
root=$(jq -r .source_root "$base/source-files.attrs.meta.json")
cd "$root" && awk -F'\t' '
  NR==1 { for (i=1;i<=NF;i++) { if ($i=="md5") h=i; if ($i=="path") p=i }; next }
  h && p && $h ~ /^[0-9a-f]{32}$/ { print $h "  " $p }
' "$base/source-files.attrs.tsv" | md5sum -c -
```

The `/^[0-9a-f]{32}$/` filter excludes empty cells and `ERR:` prefixes without a
separate test. **Known limitation:** a path containing `TAB`, `LF`, `CR` or a
backslash is escaped in the TSV, so it cannot be fed to `md5sum` verbatim; such
names are rare and require unescaping first.

### Archiving and download

When object storage is configured, the TSV is copied from the Worker straight to
the bucket by rclone (`CopyFile`), never through the Server: reading it back
would cost one round trip per 4 MiB (~900 for 3-5 GiB) and `manager.Uploader`
needs `io.ReaderAt`.

`GET /api/insight/manifests/{id}/attrs-file` authenticates and 302s to the
public object URL. It returns 404 when there is no attribute artifact (including
the passthrough branch) or object storage is unconfigured, and 409 while the
archive is in flight or after it failed.

Archive failure never changes the task's terminal status: the Worker-side path
stays deliverable. `attrs_download_status` records `uploading` / `ready` /
`failed`, and a new primary marks leftover `uploading` rows as failed.

## Diff Manifest With Attributes (not implemented)

Diff manifests will reuse the same `attributing` phase, but in a different
position: `comm` runs first (on pure path columns), then attributes are computed
only for the both-sides set, then the two attribute sets are compared.

`sort_export` stays enabled for diff manifests: `comm` requires ordered input.

The attribute phase is a separate pass over a path list rather than a wider
`lstat` in the listing pass: the listing runs on the source Worker for both
sides of a diff, while attributes are only needed for the both-sides set, and
hashing gigabytes during listing would delay the copy of files that are already
known to differ. See "Export Attributes" above for the column contract.
