# Task scheduling limits

## Purpose

A task with a large shard backlog can otherwise occupy every free Worker slot.
DataFlux therefore supports a task-level per-Worker shard limit as a small,
explicit admission-control mechanism while the broader scoring scheduler is
still under design.

`max_shards_per_worker` is stored on each task:

- `0`: no task-level limit;
- positive value: at most that many active shards from this task may be
  assigned to any one Worker;
- valid range: `0..100000`.

A task created without the field, or with `0`, is stored as `1`. Only `PATCH`
can set `0` (uncapped), and only an administrator may do so. Non-admins may set
`1..scheduler.max_shards_per_worker_user_limit` (default 2).

In the console, choose the limit under 传输选项 for sync, landing and warmup
tasks, or under 执行策略 for capacity insights. You can also change it in
任务配置 on the task detail page while the task accepts scheduling changes.
Export and diff manifests use a separate execution path without this limit.

The effective allowance is the intersection of the Worker total shard limit
and this task limit. Lowering a task limit does not cancel or preempt shards
that are already assigned or running. It only blocks new assignments until
the active count drops below the new value.

## Scheduling path

1. `ListPendingShards` exposes pending shards one task per round. Priority
   orders tasks within the same round, but one large backlog cannot hide every
   other task behind the scheduler fetch limit.
2. `eligibleWorkers` removes Workers that are offline, unhealthy, drained,
   unpinned, missing a required mount, or at their global capacity. It does
   **not** apply the task limit.
3. `buildDispatchCandidates` pairs the remaining Workers with the task's
   transfer plans, then `narrowToUncappedPlacement` keeps only the candidates
   an uncapped task could have been placed on (see below).
4. Only then is the task limit applied: candidates whose Worker already runs
   `max_shards_per_worker` of this task's shards are dropped. If none are left
   the shard waits with `waiting for a slot: task ... shard limit reached`.
5. `selectDispatchCandidate` ranks what is left: best plan rank, then least
   active shards, then round-robin.
6. `CreateAssignmentAndCommand` locks the task, shard, and Worker and repeats
   both capacity checks in the PostgreSQL transaction. This is the final guard
   against concurrent dispatchers exceeding either limit.

## Placement rule: the limit never changes where a shard runs

The task limit only reduces how many shards one Worker runs. It never changes
the transfer mode or the region a shard would have used without it, so a
Worker at the limit makes the shard wait rather than move elsewhere.

`narrowToUncappedPlacement` narrows the candidates before the limit applies:

- if any local plan (`direct_local`, `source_local`, `destination_local`) has a
  Worker, remote candidates are dropped. Remote is rank 3 and would never be
  picked over them;
- if only remote candidates exist and the plan names regions with a Worker,
  candidates outside those regions are dropped. A cross-region S3↔S3 plan names
  two: the destination bucket's region and the source's.

For an uncapped task this is the same choice `selectDispatchCandidate` makes
from the full list, so uncapped scheduling is unchanged. Where a remote plan
exists (S3↔S3, or a pair that is not filesystem↔filesystem), it and other
regions are still used when neither named region has a schedulable Worker
(offline, unhealthy, drained, unpinned, or at global capacity). A
filesystem↔filesystem pair has no remote plan: it always runs local and waits
for a Worker in its own region. A Worker that is only at the task limit still
counts as present, so the shard waits for it.

When the plans are feasible but no Worker matches any of them, the shard stays
pending and its `last_error` reads
`等待调度：waiting for a worker in <region>`. That is an availability/capacity
wait, not a task configuration error; only an empty plan set (a legacy task
created before feasibility validation) reports that no worker can execute it.

Creation rejects a `pinned_workers` set in which no Worker can execute any plan
(`固定的 Worker 都不在传输方案要求的区域（需要 <region> 的 Worker）…`). A pin can
only restrict placement, so such a task could never run. A bare-path manifest
split has no region of its own, so the split Worker is taken from the plans'
region(s) first (the Worker becomes the task's pin); only when none of those
regions has a Worker does the import fail instead of persisting an unusable pin. Related: a filesystem↔filesystem task is local by
construction and needs a Worker in its own region. A region reachable only over
SFTP, with no Agent of its own, is not a supported fallback for this pair — the
SFTP→SFTP path was removed. Tasks created before this rule that depended on it
keep waiting with the message above.

### Examples

The plans each pair produces come from `transferPlans`:

| Task | Plans (rank) |
|---|---|
| Same-region local→local, both SFTP-enabled | `direct_local`@A (2); no remote plan |
| Same-region local→local, `links=true` or no SFTP | `direct_local`@A (2) |
| Cross-region local↔local, both SFTP-enabled | `destination_local`@B (0), `source_local`@A (1); no remote plan |
| S3↔local filesystem, filesystem in A | the local plan only, @A; no remote plan |
| S3↔S3, buckets in A and B | `remote`, preferred region B (destination), second preference A (3) |
| S3↔S3, both buckets in A | `remote`, preferred region A, no second preference (3) |

A cross-region S3↔S3 task keeps **both** endpoint regions as candidates, not just
the destination. `narrowToUncappedPlacement` drops workers outside them, and
`selectDispatchCandidate` then prefers the destination region within what is
left. Narrowing to one region instead would make the task queue on a single busy
Worker while the source region sat idle; keeping both also matches how the
cross-region local↔local pair behaves (`destination_local`@B then
`source_local`@A).

That second preference is still only a preference: when neither endpoint region
has a schedulable Worker the task falls back to any region, exactly as before.
The change narrows how often that happens, it does not remove the fallback.

Placement of the next shard, with region A and region B each having one Worker
unless the row says otherwise, and one shard of the task already running on the
first Worker it chose. "Global cap" is the per-Worker total across all tasks
(`scheduler.max_shards_per_worker`, default 8). "No schedulable Worker" means
offline, disconnected, unhealthy, drained, outside `pinned_workers`, or missing a
required mount. The last column lists the tests that pin each row; "—" marks a
gap to fill.

| Task | Uncapped (`0`) | Limit `1` | Covered by |
|---|---|---|---|
| Same-region local→local, A has one Worker | `direct_local` on A again | waits for A | unit `TestPlacementSameRegionLocalUncappedStaysLocal`, `TestPlacementSameRegionLocalLimitOneWaits`; e2e `TestDefaultLimitSameRegionStaysLocal`, `TestBinaryPayloadCopy` |
| Same-region local→local, A has two Workers | `direct_local` on the less loaded A Worker | `direct_local` on the second A Worker | unit `TestPlacementSameRegionLocalLimitOneUsesSecondRegionWorker`; e2e `TestSameRegionTwoWorkersSpreadShards` |
| Same-region local→local, A's Worker at global cap | waits for A | waits for A | unit `TestPlacementSameRegionLocalGlobalCapWaits`; e2e `TestGlobalCapSameRegionWaitsInsteadOfCrossRegion` |
| Same-region local→local, A has no schedulable Worker | waits for A | waits for A | unit `TestPlacementSameRegionLocalNoRegionWorkerWaits`; e2e `TestSameRegionWorkerDrainedWaitsInsteadOfRemote` |
| Same-region local→local, `links=true` or no SFTP, A busy | waits for A | waits for A | — |
| Cross-region local↔local | `destination_local` on B again | `source_local` on A; once A is busy too, waits | unit `TestPlacementCrossRegionUncappedStaysOnDestination`, `TestPlacementCrossRegionLimitOneSpreads`; e2e `TestDefaultLimitCrossRegionNeverRemote` |
| Cross-region local↔local, B's Worker at global cap or drained | `source_local` on A | `source_local` on A | e2e `TestCrossRegionDestinationDrainedUsesSourceLocal` |
| S3↔local filesystem, A has a free Worker | local plan on A | local plan on A; once its Worker runs one shard, waits | — |
| S3↔local filesystem, A's Worker at global cap | waits for A | waits for A | — |
| S3↔S3, bucket region A has a free Worker | `remote` on A again | waits for A | unit `TestPlacementS3LimitOneWaitsInBucketRegion` |
| S3↔S3, bucket region A's Worker at global cap (**TODO**) | `remote` on B | `remote` on B | — |
| S3↔S3, bucket region A has no schedulable Worker | `remote` on B | `remote` on B | unit `TestPlacementS3NoBucketRegionWorkerFallsBack` |
| Task created before the default of 1 (stored `0`) | uncapped, as above | not applicable: stays uncapped | e2e `TestPatchedUncappedTaskRunsShardsConcurrently` (PATCH `0`, same stored value) |

### TODO: a busy S3 bucket region should wait, not fall back

The remaining **TODO** row is unchanged from before the task limit existed, and
is not the intended behaviour. `eligibleWorkers` drops a Worker at its global cap
the same way it drops an offline one, so `narrowToUncappedPlacement` cannot tell
"A has no Worker" from "A's Workers are all busy", and the shard moves to B.

That fallback is broken: S3↔S3 may not work at all across clouds; for example, a
Worker on Alibaba Cloud cannot resolve a Volcano Engine TOS endpoint.

Intended rule: fall back to another region only when the preferred region has
**no schedulable Worker**; a Worker at its global cap or task limit still counts
as present, and the shard waits for it. Open questions for that change:

- whether a drained Worker should count as present (short maintenance) or absent;
- whether an S3 fallback should be limited to the other bucket's region rather
  than any region.

Filesystem↔filesystem pairs no longer need this rule: `transferPlans` emits no
remote plan for them, so a same-region task waits instead of becoming an
SFTP→SFTP copy from another region.

The cross-region row is the one place the limit spreads a task across regions.
That is allowed because both plans keep one end local and the other over SFTP;
the mode changes from `destination_local` to `source_local`, but the shard
never becomes an SFTP→SFTP copy.

Without a limit the cross-region task stays on the destination region until
that Worker reaches its global capacity (default 8), so the source region is
rarely used. With the default of 1 a task runs at most one shard per Worker:
a same-region task with one Worker in its region runs one shard at a time.
Raise the task's limit when it needs more throughput.

Active task shards are `assigned`, `dispatched`, `running`, and `unknown`.
Terminal and pending shards do not consume the limit.

The PostgreSQL pending query takes a bounded slice per running task before it
interleaves candidates. This avoids applying a window function to an entire
large-manifest backlog on every scheduler tick.

## API and UI

Worker list, detail, scheduling responses and `worker_updated` events include
`effective_max_shards`, calculated by the scheduler from the Worker's positive
`max_shards` override or the configured global limit. The scheduler default is
8; an effective value of `0` means uncapped. The original `max_shards` field
remains unchanged so `0` still means inheriting the global limit.

`dmctl workers list` displays this effective number alongside the Agent and
rclone versions. Uncapped capacity is displayed as `无上限`. Older servers
without `effective_max_shards` can only show a positive Worker override;
inherited limits are shown as `未知`, not guessed. Update the server as well as
the CLI to display inherited capacity.

`POST /api/tasks` accepts:

```json
{
  "max_shards_per_worker": 4
}
```

`PATCH /api/tasks/{id}` accepts the same field while the task is non-terminal.
The task creation page offers `1..N` from a list; the detail page adds
"无限制" (uncapped, sent as `0`) for administrators. A change is effective for
the next assignment and does not require restarting the server or Agent.

Assignment logs include `task_worker_shard_limit`. Expected dispatch waits are
logged at most once per task every 30 seconds; shard placement is still retried
every 3 seconds. The `scheduler: dispatch waiting` record includes the task ID
and name, current shard, transfer plans, effective task limit, matching and
available Worker counts, and rejection counts for task capacity, Worker
capacity, health, drain, pinning, and transfer-plan mismatch. `suppressed`
reports how many duplicate messages were omitted since the previous record.

## Current boundary

This setting is a hard admission limit, not a complete fairness policy. An
uncapped high-priority task may still win a single newly available slot. For
now, operators should cap tasks with large shard backlogs so capacity remains
available for other work.

The next scheduling iteration should keep admission checks separate from a
pluggable score and allocation policy. Candidate inputs should include:

- owner or tenant weight and quota;
- task priority and age;
- pending shard count and proportional allocation under contention;
- current active shard count per task and cluster-wide;
- transfer class: single file, large file, or many small files;
- Worker CPU, memory, disk, network, and transfer-slot pressure;
- a reserved fast lane for small or single-file jobs;
- dynamically reloadable policy values and observability explaining each
  score and rejection.

No temporary-file cleanup or Agent behavior changes are introduced by this
limit.

## Deferred frontend follow-up

The Worker list and configuration dialogs still use `max_shards || 8`, while
the detail page displays a dash for inherited capacity. These are separate
frontend issues, outside the dmctl change. A future MR should use the effective
server limit consistently and preserve `max_shards = 0` when editing other
Worker settings. No frontend source or embedded assets are changed here.
