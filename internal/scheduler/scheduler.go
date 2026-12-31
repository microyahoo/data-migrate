// Package scheduler assigns Shards to connected Worker Agents through the
// durable command outbox.
//
// In an active/standby deployment only the Lease holder calls RunBackground.
// WithRedis keeps the round-robin counter stable across primary generations.
package scheduler

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agent/rcloneclient"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/errtext"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/rclonemodel"
	"github.com/microyahoo/dataflux/internal/store"
)

// defaultMaxRetries is how many times a failed Shard is automatically
// resubmitted before it is left in ShardStatusFailed for manual review.
// Override per-instance with WithMaxRetries (wired from
// scheduler.max_shard_retries in the config file). Setting the override
// to 0 disables shard-level retries entirely — rclone already retries
// internally per transfer, so a failure that surfaces here has usually
// exhausted those retries and re-dispatching the whole shard rarely helps.
const defaultMaxRetries = model.DefaultMaxShardRetries

// TaskRunStartedAt returns the best estimate of when the current run began.
func TaskRunStartedAt(task *model.Task) time.Time {
	if task.LastRunAt != nil {
		return *task.LastRunAt
	}
	if !task.CreatedAt.IsZero() {
		return task.CreatedAt
	}
	return task.UpdatedAt
}

// ComputeTaskAvgSpeed derives mean throughput (bytes/sec) for a finished run.
func ComputeTaskAvgSpeed(bytesDone int64, startedAt, endedAt time.Time) float64 {
	if bytesDone <= 0 {
		return 0
	}
	elapsed := endedAt.Sub(startedAt).Seconds()
	if elapsed < 1 {
		return 0
	}
	return float64(bytesDone) / elapsed
}

// defaultMaxShardsPerWorker is the default maximum number of concurrently
// active shards a single worker may be assigned. Tune with WithMaxShardsPerWorker.
const defaultMaxShardsPerWorker = 8

// rrKey is the Redis key used for the global worker round-robin counter.
const rrKey = "dm:worker:rr"

// backgroundInterval is how often active shard counts are reconciled.
const backgroundInterval = 30 * time.Second

// dispatchWaitLogInterval limits expected capacity-wait messages without
// slowing the dispatcher itself. Pending shards are still retried every
// pendingDispatchInterval so newly released capacity is used promptly.
const dispatchWaitLogInterval = 30 * time.Second

// dispatchWaitLogRetention bounds dispatchWaitLogs. An entry older than this
// belongs to a task that stopped waiting (dispatched, finished or deleted) and
// can be dropped: a task that is still waiting refreshes lastLogged at least
// every dispatchWaitLogInterval. Keep this comfortably above that interval so
// an active waiter is never pruned and never logs a spurious extra line.
const dispatchWaitLogRetention = 10 * time.Minute

// Option is a functional option for configuring a Scheduler.
type Option func(*Scheduler)

type assignmentStore interface {
	CreateAssignmentAndCommand(context.Context, store.CreateAssignmentAndCommandParams) error
	CreateAttemptCommand(context.Context, store.CreateAttemptCommandParams) error
}

type activeStopLookup interface {
	HasActiveStopCommand(context.Context, string) (bool, error)
}

// TransferMode describes which endpoint is local to the selected worker.
// It is deliberately separate from worker selection so future scheduling can
// score the same feasible candidates using worker resources, shard size, file
// count, task priority, and other signals without changing path semantics.
type TransferMode string

const (
	// TransferModeDestinationLocal is the preferred data path: read the source
	// over a network backend and write directly to worker-local storage.
	TransferModeDestinationLocal TransferMode = "destination_local"
	// TransferModeSourceLocal is the fallback data path: read worker-local
	// storage and write the destination over a network backend.
	TransferModeSourceLocal TransferMode = "source_local"
	// TransferModeRemote keeps both endpoints network-accessible.
	TransferModeRemote TransferMode = "remote"
	// TransferModeDirectLocal intentionally uses two local endpoints and is
	// reserved for explicit local remotes in the same region.
	TransferModeDirectLocal TransferMode = "direct_local"
)

type transferPlan struct {
	mode   TransferMode
	region string
	// altRegion is the other bucket's region, used only by remote plans as a
	// second preference: when the task cannot run in region at all, running in
	// the other endpoint's region still beats scattering across unrelated
	// regions. Empty when both endpoints share a region or only one is S3.
	altRegion    string
	strictRegion bool
	rank         int
}

type dispatchCandidate struct {
	worker *model.Worker
	plan   transferPlan
	// pool is the pool the worker was chosen from; empty for pinned tasks.
	pool       string
	overflowed bool
}

const (
	transferRankDestinationLocal = iota
	transferRankSourceLocal
	transferRankDirectLocal
	transferRankRemote
)

// WithRedis enables distributed worker round-robin (via Redis INCR)
// and activates the background goroutines for orphan recovery and
// worker health-checking when RunBackground is called.
func WithRedis(rdb *redis.Client) Option {
	return func(s *Scheduler) { s.rdb = rdb }
}

// WithMaxShardsPerWorker sets the maximum number of concurrently active
// shards a single worker may be assigned before the scheduler skips it.
// Defaults to defaultMaxShardsPerWorker.
func WithMaxShardsPerWorker(n int) Option {
	return func(s *Scheduler) { s.maxShardsPerWorker = n }
}

// WithMaxRetries sets how many times a failed shard is automatically
// resubmitted before it is left failed for manual review. Defaults to
// defaultMaxRetries. A value of 0 disables shard-level retries; negative
// values are clamped to 0.
func WithMaxRetries(n int) Option {
	return func(s *Scheduler) {
		if n < 0 {
			n = 0
		}
		s.maxRetries = n
	}
}

// WithMultiThreadCopy sets rclone multi-thread copy tuning forwarded to
// every shard job via the RC _config block. Pass cutoff="" or streams=0
// to leave that field at rclone defaults.
func WithMultiThreadCopy(cutoff string, streams int) Option {
	return func(s *Scheduler) {
		s.multiThreadCutoff = cutoff
		s.multiThreadStreams = streams
	}
}

// WithCheckersRatio sets checkers = transfers × ratio when a task has no
// explicit checkers value. Default 2 (transfers=8 → checkers=16). Pass 0
// to leave checkers at rclone's built-in default.
func WithCheckersRatio(ratio int) Option {
	return func(s *Scheduler) {
		s.checkersRatio = ratio
	}
}

// WithLogger injects the process logger (etcd-style lg). Without it New panics
// once logging.Setup has run; cmd/server always passes logging.L().
func WithLogger(lg *zap.Logger) Option {
	return func(s *Scheduler) {
		if lg != nil {
			s.lg = lg
		}
	}
}

// Scheduler owns the round-robin worker pool and drives Shard execution by
// persisting commands for the selected Worker Agent. Durable Agent events and
// snapshots, rather than Server-side RC polling, drive completion.
type Scheduler struct {
	unknownMu          sync.Mutex
	unknownAfter       time.Time
	unknownAfterID     string
	lg                 *zap.Logger // injected process logger (etcd-style); see WithLogger
	store              store.Store
	rdb                *redis.Client // nil → single-instance mode
	maxShardsPerWorker int
	maxRetries         int
	multiThreadCutoff  string
	multiThreadStreams int
	checkersRatio      int

	// FsResolver, if set, is called on every srcFs/dstFs before they are
	// forwarded to rclone. Wire this to Server.ResolveFs so that dataflux
	// remote names (e.g. "my-s3:bucket/path") are expanded to rclone
	// filesystem specs at dispatch time. Worker-agnostic by design.
	FsResolver func(fs string) string

	// FsRegionRewriter applies the selected transfer mode after FsResolver and
	// worker selection. Production callers must set it before dispatch. It
	// rewrites both endpoints atomically so a plan cannot accidentally turn both
	// sides into worker-local paths.
	// srcRemote/dstRemote are the remote names of each side (empty for a bare
	// path); the rewriter uses them as the authoritative region/SFTP key instead
	// of reverse-looking-up an ambiguous resolved path.
	FsRegionRewriter func(srcFs, dstFs, srcRemote, dstRemote, workerRegion string, mode TransferMode) (string, string, error)

	// FsChecksumCapability, if set, is applied to the final fs specs when the
	// job compares checksums (conflict policy checksum). rclone cannot create
	// hash capability a backend turned off: --checksum compares the
	// intersection of both sides' Hashes(), and an sftp remote configured with
	// disable_hashcheck=true advertises none, so the comparison silently
	// degrades to size-only and a same-size, same-mtime file with different
	// content is skipped. The hook lets the Server re-enable hashing for this
	// one job (a connection-string override) without rewriting the pushed
	// remote config or slowing down every other task that uses the remote.
	// It runs after FsRegionRewriter, so it sees the fs that actually goes to
	// the Worker rather than the task's original name.
	FsChecksumCapability func(srcFs, dstFs string) (string, string)

	// ManifestStagingResolver converts an Agent-generated absolute manifest
	// path into a network-accessible path for a Worker in another region.
	// Workers in the producer region are assumed to share worker_dir; see the
	// dispatch TODO where that assumption is made.
	ManifestStagingResolver func(manifestPath, producerRegion string) (string, error)

	// OnTaskUpdate, if set, is called whenever the scheduler writes a
	// terminal status to a task (completed or failed). Wire this to
	// Hub.Publish so the UI receives a task_updated SSE event.
	OnTaskUpdate func(t *model.Task)

	// OnTaskDeleted, if set, is called after a deleting task and its execution
	// history have been removed. The snapshot is used to notify readers that
	// the task must be removed from their cached views.
	OnTaskDeleted func(t *model.Task)

	// OnWorkerUpdate, if set, is called with the ID of a worker whose row the
	// scheduler changed; the receiver reads the current snapshot itself.
	OnWorkerUpdate func(workerID string)

	mu      sync.Mutex
	nextIdx int

	// wake coalesces dispatch requests. Buffer 1 + default-drop in Notify so a
	// burst of events collapses into a single drainPending and never blocks the
	// caller. runPendingDispatcher selects on it alongside the safety-net tick.
	wake chan struct{}

	dispatchWaitLogMu sync.Mutex
	dispatchWaitLogs  map[string]dispatchWaitLogState

	// roundPoolMemberships is the username→pool snapshot for the dispatch
	// round in progress, guarded by mu. Nil outside a round.
	roundPoolMemberships    map[string]string
	cachedPoolMemberships   map[string]string
	cachedPoolMembershipsAt time.Time

	agentMu       sync.RWMutex
	agentUOW      assignmentStore
	agentLeaseKey string
	agentOwner    string
	agentEpoch    uint64
}

type dispatchWaitLogState struct {
	lastLogged time.Time
	suppressed int
}

// ConfigureAgentDispatch switches production assignments to the durable Agent
// command path. ActivateAgentDispatch must be called for each acquired Lease.
func (s *Scheduler) ConfigureAgentDispatch(uow assignmentStore) {
	s.agentMu.Lock()
	s.agentUOW = uow
	s.agentMu.Unlock()
}

func (s *Scheduler) ActivateAgentDispatch(lease store.SchedulerLease) {
	s.agentMu.Lock()
	s.agentLeaseKey = lease.LeaseKey
	s.agentOwner = lease.Owner
	s.agentEpoch = lease.Epoch
	s.agentMu.Unlock()
}

func (s *Scheduler) DeactivateAgentDispatch() {
	s.agentMu.Lock()
	s.agentEpoch = 0
	s.agentMu.Unlock()
}

func (s *Scheduler) agentDispatchLease() (assignmentStore, string, string, uint64) {
	s.agentMu.RLock()
	defer s.agentMu.RUnlock()
	return s.agentUOW, s.agentLeaseKey, s.agentOwner, s.agentEpoch
}

// workerShardLimit returns the effective max concurrent shards for a worker.
func (s *Scheduler) workerShardLimit(w *model.Worker) int {
	if w.MaxShards > 0 {
		return w.MaxShards
	}
	if s.maxShardsPerWorker > 0 {
		return s.maxShardsPerWorker
	}
	return 0 // uncapped
}

// taskWorkerShardLimit is a hard admission limit, separate from future
// scheduling scores. Zero keeps the existing uncapped-per-task behavior.
func taskWorkerShardLimit(task *model.Task) int {
	if task == nil || task.MaxShardsPerWorker <= 0 {
		return 0
	}
	return task.MaxShardsPerWorker
}

// HasCapacity reports whether there is at least one worker with free
// concurrency slots (i.e. active_shards < worker shard limit).
func (s *Scheduler) HasCapacity() bool {
	workers := s.store.ListWorkers()
	for _, wk := range workers {
		if wk.Status != model.WorkerStatusOnline || wk.SchedulingDisabled {
			continue
		}
		if s.agentUOW != nil && (wk.ConnectionState != "connected" || wk.SchedulingState != "enabled" || wk.HealthState != "healthy") {
			continue
		}
		limit := s.workerShardLimit(wk)
		if limit <= 0 {
			return true // Uncapped
		}
		if wk.ActiveShards < limit {
			return true
		}
	}
	return false
}

// freeSlots sums spare concurrency across workers that can receive Agent
// commands. It lets the pending dispatcher bound each database read by actual
// capacity instead of the size of the pending backlog.
func (s *Scheduler) freeSlots() int {
	total := 0
	for _, wk := range s.store.ListWorkers() {
		if wk.Status != model.WorkerStatusOnline || wk.SchedulingDisabled {
			continue
		}
		if s.agentUOW != nil && (wk.ConnectionState != "connected" || wk.SchedulingState != "enabled" || wk.HealthState != "healthy") {
			continue
		}
		limit := s.workerShardLimit(wk)
		if limit <= 0 {
			return freeSlotsUncapped
		}
		if wk.ActiveShards < limit {
			total += limit - wk.ActiveShards
		}
	}
	return total
}

// New creates a Scheduler backed by the given Store.
// Pass WithRedis to enable distributed coordination.
// Pass WithMaxShardsPerWorker to tune per-worker concurrency limits.
// Pass WithLogger to inject the process logger. A missing logger panics once
// logging.Setup has run; before Setup (unit tests) it falls back to Nop.
func New(st store.Store, opts ...Option) *Scheduler {
	s := &Scheduler{
		store:              st,
		maxShardsPerWorker: defaultMaxShardsPerWorker,
		maxRetries:         defaultMaxRetries,
		dispatchWaitLogs:   make(map[string]dispatchWaitLogState),
		wake:               make(chan struct{}, 1),
	}
	for _, o := range opts {
		o(s)
	}
	s.lg = logging.ResolveLogger("scheduler", s.lg)
	return s
}

// log returns the injected logger, falling back to a no-op logger so a
// Scheduler built without WithLogger never panics.
func (s *Scheduler) log() *zap.Logger {
	if s.lg == nil {
		return zap.NewNop()
	}
	return s.lg
}

// logCtx returns the injected logger with ctx's request fields attached. A
// logger carried in ctx (WithLogger) still takes precedence inside FromContextOf.
func (s *Scheduler) logCtx(ctx context.Context) *zap.Logger {
	return logging.FromContextOf(ctx, s.log())
}

// schedulerWakeChannel is the Redis pub/sub channel used to wake the primary's
// pending dispatcher from a non-primary replica (e.g. a manual retry/re-scan
// HTTP request landing on a standby). Reuses the existing Redis client.
const schedulerWakeChannel = "dataflux:scheduler:wake"

// Notify requests one pending drain on the local dispatcher. It coalesces:
// buffer 1 + default-drop means a burst of completions collapses into a single
// drain and the call never blocks. Safe to call from any goroutine, and a no-op
// in effect when this replica is not running the dispatcher (standby).
func (s *Scheduler) Notify() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// RequestDispatch wakes the dispatcher for work that may have become dispatchable
// outside the primary's in-process trigger points — specifically HTTP handlers
// that can run on any replica. It wakes the local dispatcher and, when Redis is
// configured, publishes so the primary wakes even if this replica is a standby.
// Both paths are fire-and-forget; the dispatcher's safety-net tick is the durable
// backstop if the signal is lost.
func (s *Scheduler) RequestDispatch() {
	s.Notify()
	if s.rdb != nil {
		if err := s.rdb.Publish(context.Background(), schedulerWakeChannel, "1").Err(); err != nil {
			s.log().Error("scheduler: publishing the dispatch wake failed", logging.Err(err))
		}
	}
}

// taskLocalMountRemotes returns the distinct named local-only remotes
// referenced by either transfer side. These are the remotes a Worker must have
// locally mounted to be eligible, because they have no network path. A
// filesystem remote with SFTP enabled is excluded: it is reachable over SFTP
// from any Worker, so a missing local mount must not hard-exclude a Worker
// (that would strand a cross-region source_local plan whose source-region
// Worker legitimately lacks the destination's mount). ManifestSource is
// provenance for the original selection file; copy shards read
// shard.ManifestPath and stage that artifact separately when it is outside the
// assigned Worker's region.
func (s *Scheduler) taskLocalMountRemotes(task *model.Task) []*model.Remote {
	seen := make(map[string]bool)
	var remotes []*model.Remote
	for _, fs := range []string{task.SourceFS, task.DestinationFS} {
		idx := strings.IndexByte(fs, ':')
		if idx <= 0 {
			continue
		}
		name := fs[:idx]
		if seen[name] {
			continue
		}
		seen[name] = true
		rm, ok := s.store.GetRemoteByName(name)
		if !ok || rm.Type != "local" || rm.FileSystemSFTPEnabled() {
			continue
		}
		remotes = append(remotes, rm)
	}
	return remotes
}

// workerMissingConfirmedLocalMount reports whether the worker's mount
// snapshot proves it lacks a mount point of any of the remotes, and if so
// which remote. A snapshot that is unknown (never probed, last check failed)
// or stale for a remote (taken before its latest update) never counts as
// missing: unconfirmed does not mean absent, so the worker stays schedulable.
func workerMissingConfirmedLocalMount(w *model.Worker, remotes []*model.Remote) (string, bool) {
	for _, rm := range remotes {
		if model.ConfirmedMissingMountForRemote(w, rm) {
			return rm.Name, true
		}
	}
	return "", false
}

// eligibleWorkers returns workers that may receive this task. Feasibility of
// a transfer plan is evaluated separately, after capacity and pinning rules.
// A non-empty pool restricts the result to workers of that pool.
func (s *Scheduler) eligibleWorkers(task *model.Task, pool string) ([]*model.Worker, error) {
	workers := s.store.ListWorkers()
	pinned := make(map[string]bool, len(task.PinnedWorkers))
	for _, id := range task.PinnedWorkers {
		pinned[id] = true
	}
	mountRemotes := s.taskLocalMountRemotes(task)

	var eligible []*model.Worker
	var onlineCount, drainedCount, pinnedOnlineCount, mountExcluded int
	for _, w := range workers {
		if w.Status != model.WorkerStatusOnline {
			continue
		}
		if s.agentUOW != nil && (w.ConnectionState != "connected" || w.SchedulingState != "enabled" || w.HealthState != "healthy") {
			continue
		}
		if pool != "" && model.WorkerPoolOf(w) != pool {
			continue
		}
		onlineCount++
		if len(pinned) > 0 && !pinned[w.ID] {
			continue
		}
		pinnedOnlineCount++
		if w.SchedulingDisabled {
			drainedCount++
			continue
		}
		if _, missing := workerMissingConfirmedLocalMount(w, mountRemotes); missing {
			mountExcluded++
			continue
		}
		limit := s.workerShardLimit(w)
		if limit > 0 && w.ActiveShards >= limit {
			continue
		}
		// The task-level limit is applied in buildDispatchCandidates, after the
		// placement is chosen. Filtering here would remove a same-region worker
		// before plan selection and let the shard fall through to another region.
		eligible = append(eligible, w)
	}
	if len(eligible) > 0 {
		return eligible, nil
	}
	if onlineCount == 0 {
		return nil, fmt.Errorf("no online workers available")
	}
	if len(pinned) > 0 && pinnedOnlineCount == 0 {
		return nil, fmt.Errorf("no online pinned worker for task %s (pinned: %v)", task.ID, task.PinnedWorkers)
	}
	if drainedCount == pinnedOnlineCount {
		return nil, fmt.Errorf("all %d eligible online worker(s) have scheduling disabled", pinnedOnlineCount)
	}
	if mountExcluded > 0 && mountExcluded == pinnedOnlineCount-drainedCount {
		return nil, fmt.Errorf("all %d schedulable worker(s) lack confirmed mounts for the task's local remotes", mountExcluded)
	}
	var loads []string
	for _, w := range workers {
		if w.Status != model.WorkerStatusOnline || w.SchedulingDisabled || (len(pinned) > 0 && !pinned[w.ID]) ||
			(pool != "" && model.WorkerPoolOf(w) != pool) {
			continue
		}
		loads = append(loads, fmt.Sprintf("%s %d/%d", w.ID, w.ActiveShards, s.workerShardLimit(w)))
	}
	return nil, fmt.Errorf("all %d schedulable worker(s) at capacity (%s)",
		pinnedOnlineCount-drainedCount, strings.Join(loads, ", "))
}

// roundRobinIdx atomically increments and returns the next round-robin
// index modulo n. Uses Redis INCR if available, otherwise an in-process
// counter.
func (s *Scheduler) roundRobinIdx(n int) int {
	if n == 1 {
		return 0
	}
	if s.rdb != nil {
		val, err := s.rdb.Incr(context.Background(), rrKey).Result()
		if err == nil {
			return int(val) % n
		}
		s.log().Warn("scheduler: redis INCR failed; using the local round-robin counter",
			zap.String("key", rrKey),
			logging.Err(err))
	}
	s.mu.Lock()
	idx := s.nextIdx % n
	s.nextIdx++
	s.mu.Unlock()
	return idx
}

func (s *Scheduler) notifyWorkerUpdate(workerID string) {
	if workerID == "" || s.OnWorkerUpdate == nil {
		return
	}
	s.OnWorkerUpdate(workerID)
}

// buildDispatchCandidates combines feasible transfer plans with workers that
// can execute them. It does not rank candidates.
func (s *Scheduler) buildDispatchCandidates(task *model.Task, pool string) ([]dispatchCandidate, error) {
	workers, err := s.eligibleWorkers(task, pool)
	if err != nil {
		return nil, err
	}
	plans := s.transferPlans(task)
	var candidates []dispatchCandidate
	missingOwnership := false
	for _, plan := range plans {
		for _, worker := range workers {
			if plan.mode == TransferModeDirectLocal && !task.DryRun && (plan.region == "" || plan.region == strings.TrimSpace(worker.Region)) && !supportsLocalOwnership(worker) {
				missingOwnership = true
			}
			if !workerMatchesTransferPlan(worker, plan, task.DryRun) {
				continue
			}
			candidates = append(candidates, dispatchCandidate{worker: worker, plan: plan})
		}
	}
	if len(candidates) == 0 {
		if missingOwnership {
			return nil, fmt.Errorf("%s with local file ownership support", planWaitMessage(plans))
		}
		if len(plans) == 0 {
			// Legacy tasks created before feasibility was validated can still
			// reach this: there is no transport at all, so it is a real error.
			return nil, fmt.Errorf("no worker can execute task %s: no feasible transfer plan", task.ID)
		}
		// The plan set is feasible (creation rejects an empty one), so an empty
		// candidate list means the region these plans need has no schedulable
		// Worker right now. Say "waiting" instead of "no worker can execute":
		// this text reaches the UI as "等待中（…）" and the old wording read
		// like a task misconfiguration.
		return nil, fmt.Errorf("%s", planWaitMessage(plans))
	}
	candidates = narrowToUncappedPlacement(candidates)

	taskLimit := taskWorkerShardLimit(task)
	if taskLimit <= 0 {
		return candidates, nil
	}
	taskLoads, err := s.store.ListActiveShardCountsByWorker(task.ID)
	if err != nil {
		return nil, fmt.Errorf("list active shard counts for task %s: %w", task.ID, err)
	}
	kept := candidates[:0:0]
	var blocked []string
	for _, candidate := range candidates {
		if taskLoads[candidate.worker.ID] >= taskLimit {
			blocked = append(blocked, fmt.Sprintf("%s task=%d/%d",
				candidate.worker.ID, taskLoads[candidate.worker.ID], taskLimit))
			continue
		}
		kept = append(kept, candidate)
	}
	if len(kept) == 0 {
		// The workers that would run this shard without a task limit are all at
		// the limit. Wait for one of them instead of moving the shard elsewhere.
		return nil, fmt.Errorf("%w: task %s shard limit reached (%s)",
			errTaskShardLimit, task.ID, strings.Join(blocked, ", "))
	}
	return kept, nil
}

// narrowToUncappedPlacement keeps only the candidates an uncapped task could
// have been placed on, so the task-level limit can only drop candidates; it
// never lets a plan take over that the uncapped placement would not have used
// (in particular, never the remote fallback). It does not freeze the mode:
// for a cross-region pair the limit can still move a shard from
// destination_local@B to source_local@A once B runs its share — both are
// plans an uncapped task may use when its preferred Worker is busy.
//
//   - if any local plan (direct_local, source_local, destination_local) has a
//     worker, remote candidates are dropped — selectDispatchCandidate would never
//     pick rank 3 over them;
//   - if only remote candidates exist and their plan has a region with a worker
//     (the S3 bucket region), candidates in other regions are dropped —
//     selectDispatchCandidate would only pick within that region.
//
// For an uncapped task this returns the same choice selectDispatchCandidate
// would make from the full list.
func narrowToUncappedPlacement(candidates []dispatchCandidate) []dispatchCandidate {
	var local, remote []dispatchCandidate
	for _, candidate := range candidates {
		if candidate.plan.mode == TransferModeRemote {
			remote = append(remote, candidate)
		} else {
			local = append(local, candidate)
		}
	}
	if len(local) > 0 {
		return local
	}
	// transferPlans emits at most one remote plan per task, so every remote
	// candidate shares this plan. selectDispatchCandidate relies on the same
	// assumption; change both if a second remote plan is ever added.
	plan := remote[0].plan
	if plan.region == "" {
		return remote
	}
	// Keep both endpoint regions, not just the preferred one. Narrowing to a
	// single region would make a task wait on one busy Worker while the other
	// endpoint's region sat idle; selectDispatchCandidate already prefers
	// plan.region within what it is given, so keeping altRegion here only adds
	// candidates that would have been used anyway once the preferred region ran
	// out.
	var preferred []dispatchCandidate
	for _, candidate := range remote {
		region := strings.TrimSpace(candidate.worker.Region)
		if region == plan.region || (plan.altRegion != "" && region == plan.altRegion) {
			preferred = append(preferred, candidate)
		}
	}
	if len(preferred) > 0 {
		return preferred
	}
	return remote
}

func workerMatchesTransferPlan(worker *model.Worker, plan transferPlan, dryRun bool) bool {
	if worker == nil {
		return false
	}
	if plan.mode == TransferModeDirectLocal && !dryRun && !supportsLocalOwnership(worker) {
		return false
	}
	if plan.region == "" {
		return true
	}
	if plan.mode == TransferModeRemote && !plan.strictRegion {
		return true
	}
	return strings.TrimSpace(worker.Region) == plan.region
}

func supportsLocalOwnership(worker *model.Worker) bool {
	return !slices.Contains(worker.AgentCapabilities, agentcontract.IndependentRCDCapability) ||
		slices.Contains(worker.AgentCapabilities, agentcontract.LocalOwnershipCapability)
}

type dispatchCapacitySnapshot struct {
	totalWorkers       int
	matchingWorkers    int
	availableWorkers   int
	unavailableWorkers int
	unpinnedWorkers    int
	drainedWorkers     int
	wrongPlanWorkers   int
	workerLimitReached int
	taskLimitReached   int
	// pool is the task's home pool ("" when pinned). Workers outside it and
	// outside the default pool are counted in wrongPoolWorkers. A dedicated
	// pool's own free workers are also counted in homePoolAvailable.
	pool              string
	wrongPoolWorkers  int
	homePoolAvailable int
	diagnosticError   string
	// mountRemotes lists the local-only remotes a worker must have mounted to be
	// eligible (SFTP-reachable remotes are excluded). mountExclusions records, per
	// excluded worker, which remote's mount was confirmed missing. Together they
	// make "lack confirmed mounts" diagnosable: whether the culprit is the local
	// source or a remote that should have been reachable over SFTP.
	mountRemotes    []string
	mountExclusions []string
}

// dispatchCapacitySnapshot explains candidate rejection using the same
// operational, pinning, transfer-plan and capacity rules as dispatch. It is
// diagnostic only; the database transaction remains the final capacity guard.
func (s *Scheduler) dispatchCapacitySnapshot(task *model.Task, shard *model.Shard) dispatchCapacitySnapshot {
	var snapshot dispatchCapacitySnapshot
	if task == nil || shard == nil {
		return snapshot
	}
	workers := s.store.ListWorkers()
	snapshot.totalWorkers = len(workers)
	snapshot.pool = s.homePool(task)
	plans := s.transferPlans(task)
	pinned := make(map[string]bool, len(task.PinnedWorkers))
	for _, workerID := range task.PinnedWorkers {
		pinned[workerID] = true
	}
	taskLimit := taskWorkerShardLimit(task)
	taskLoads := make(map[string]int)
	if taskLimit > 0 {
		var err error
		taskLoads, err = s.store.ListActiveShardCountsByWorker(task.ID)
		if err != nil {
			snapshot.diagnosticError = err.Error()
		}
	}
	mountRemotes := s.taskLocalMountRemotes(task)
	for _, rm := range mountRemotes {
		snapshot.mountRemotes = append(snapshot.mountRemotes, rm.Name)
	}
	uow, _, _, _ := s.agentDispatchLease()
	for _, worker := range workers {
		if worker.Status != model.WorkerStatusOnline ||
			(uow != nil && (worker.ConnectionState != "connected" || worker.SchedulingState != "enabled" || worker.HealthState != "healthy")) {
			snapshot.unavailableWorkers++
			continue
		}
		if len(pinned) > 0 && !pinned[worker.ID] {
			snapshot.unpinnedWorkers++
			continue
		}
		workerPool := model.WorkerPoolOf(worker)
		inHomePool := snapshot.pool != "" && workerPool == snapshot.pool
		if snapshot.pool != "" && !inHomePool && workerPool != model.DefaultPool {
			snapshot.wrongPoolWorkers++
			continue
		}
		if worker.SchedulingDisabled {
			snapshot.drainedWorkers++
			continue
		}
		matchesPlan := false
		for _, plan := range plans {
			if workerMatchesTransferPlan(worker, plan, task.DryRun) {
				matchesPlan = true
				break
			}
		}
		if !matchesPlan {
			snapshot.wrongPlanWorkers++
			continue
		}
		// Mirror eligibleWorkers: a worker missing a confirmed mount for a
		// local-only remote is not actually dispatchable. Record which remote so
		// the wait log pinpoints the culprit.
		if missingRemote, missing := workerMissingConfirmedLocalMount(worker, mountRemotes); missing {
			snapshot.mountExclusions = append(snapshot.mountExclusions,
				fmt.Sprintf("%s→%s", worker.ID, missingRemote))
			continue
		}
		snapshot.matchingWorkers++
		workerFull := false
		if limit := s.workerShardLimit(worker); limit > 0 && worker.ActiveShards >= limit {
			snapshot.workerLimitReached++
			workerFull = true
		}
		taskFull := taskLimit > 0 && taskLoads[worker.ID] >= taskLimit
		if taskFull {
			snapshot.taskLimitReached++
		}
		if !workerFull && !taskFull {
			snapshot.availableWorkers++
			if inHomePool && snapshot.pool != model.DefaultPool {
				snapshot.homePoolAvailable++
			}
		}
	}
	return snapshot
}

func (s *Scheduler) logDispatchWait(task *model.Task, shard *model.Shard, dispatchErr error) {
	if task == nil || shard == nil || dispatchErr == nil {
		return
	}
	now := time.Now()
	s.dispatchWaitLogMu.Lock()
	state := s.dispatchWaitLogs[task.ID]
	if !state.lastLogged.IsZero() && now.Sub(state.lastLogged) < dispatchWaitLogInterval {
		state.suppressed++
		s.dispatchWaitLogs[task.ID] = state
		s.dispatchWaitLogMu.Unlock()
		return
	}
	suppressed := state.suppressed
	s.dispatchWaitLogs[task.ID] = dispatchWaitLogState{lastLogged: now}
	s.dispatchWaitLogMu.Unlock()

	snapshot := s.dispatchCapacitySnapshot(task, shard)
	s.log().Warn("scheduler: dispatch waiting",
		zap.String("task_id", task.ID),
		zap.String("task_name", task.Name),
		zap.String("task_type", string(task.TaskType)),
		zap.String("shard_id", shard.ID),
		zap.String("plans", formatTransferPlans(s.transferPlans(task))),
		zap.String("pool", snapshot.pool),
		zap.Int("task_worker_limit", taskWorkerShardLimit(task)),
		zap.Int("workers_total", snapshot.totalWorkers),
		zap.Int("workers_matching", snapshot.matchingWorkers),
		zap.Int("workers_available", snapshot.availableWorkers),
		zap.Int("pool_available", snapshot.homePoolAvailable),
		zap.Int("task_limit_reached", snapshot.taskLimitReached),
		zap.Int("worker_limit_reached", snapshot.workerLimitReached),
		zap.Int("unavailable", snapshot.unavailableWorkers),
		zap.Int("drained", snapshot.drainedWorkers),
		zap.Int("unpinned", snapshot.unpinnedWorkers),
		zap.Int("wrong_pool", snapshot.wrongPoolWorkers),
		zap.Int("wrong_plan", snapshot.wrongPlanWorkers),
		zap.Strings("mount_remotes", snapshot.mountRemotes),
		zap.Strings("mount_excluded", snapshot.mountExclusions),
		zap.Int("suppressed", suppressed),
		zap.String("reason", dispatchErr.Error()),
		logging.OptString("diagnostic_error", snapshot.diagnosticError))
}

// pruneDispatchWaitLogs drops throttle state for tasks that are no longer
// waiting. Without it the map keeps one entry per task that ever waited and
// only ever grows. Only the leader dispatches, so only the leader grows this
// map; pruning here (under the same lock) is enough.
func (s *Scheduler) pruneDispatchWaitLogs(now time.Time) {
	cutoff := now.Add(-dispatchWaitLogRetention)
	s.dispatchWaitLogMu.Lock()
	defer s.dispatchWaitLogMu.Unlock()
	for id, state := range s.dispatchWaitLogs {
		if state.lastLogged.Before(cutoff) {
			delete(s.dispatchWaitLogs, id)
		}
	}
}

// selectDispatchCandidate applies the current fixed policy: transfer rank,
// then least active shards, then round-robin.
func (s *Scheduler) selectDispatchCandidate(candidates []dispatchCandidate) dispatchCandidate {
	bestRank := candidates[0].plan.rank
	for _, candidate := range candidates[1:] {
		if candidate.plan.rank < bestRank {
			bestRank = candidate.plan.rank
		}
	}
	var preferred []dispatchCandidate
	for _, candidate := range candidates {
		if candidate.plan.rank == bestRank {
			preferred = append(preferred, candidate)
		}
	}
	// A remote S3 transfer can run on any worker, but co-locating it with the
	// preferred bucket region usually improves throughput. Fall back to all
	// candidates when that region currently has no schedulable worker.
	if region := preferred[0].plan.region; region != "" {
		var sameRegion []dispatchCandidate
		for _, candidate := range preferred {
			if strings.TrimSpace(candidate.worker.Region) == region {
				sameRegion = append(sameRegion, candidate)
			}
		}
		if len(sameRegion) > 0 {
			preferred = sameRegion
		}
	}
	minShards := preferred[0].worker.ActiveShards
	for _, candidate := range preferred[1:] {
		if candidate.worker.ActiveShards < minShards {
			minShards = candidate.worker.ActiveShards
		}
	}
	var leastLoaded []dispatchCandidate
	for _, candidate := range preferred {
		if candidate.worker.ActiveShards == minShards {
			leastLoaded = append(leastLoaded, candidate)
		}
	}
	return leastLoaded[s.roundRobinIdx(len(leastLoaded))]
}

// errTaskShardLimit marks a shard blocked by its task's MaxShardsPerWorker;
// such shards wait instead of overflowing to another pool.
var errTaskShardLimit = errors.New("waiting for a slot")

func (s *Scheduler) loadPoolMemberships() map[string]string {
	members, err := s.store.ListPoolMemberships()
	if err != nil {
		s.log().Warn("scheduler: listing pool memberships failed; every task uses the default pool this round",
			logging.Err(err))
		return map[string]string{}
	}
	if members == nil {
		members = map[string]string{}
	}
	return members
}

const poolMembershipCacheTTL = 5 * time.Second

// poolMemberships returns the snapshot taken at the start of the current
// dispatch round. Outside a round (diagnostics, metrics) it serves a cached
// copy so observing many tasks does not query the database per task.
func (s *Scheduler) poolMemberships() map[string]string {
	s.mu.Lock()
	if s.roundPoolMemberships != nil {
		members := s.roundPoolMemberships
		s.mu.Unlock()
		return members
	}
	if s.cachedPoolMemberships != nil && time.Since(s.cachedPoolMembershipsAt) < poolMembershipCacheTTL {
		members := s.cachedPoolMemberships
		s.mu.Unlock()
		return members
	}
	s.mu.Unlock()
	members := s.loadPoolMemberships()
	s.mu.Lock()
	s.cachedPoolMemberships = members
	s.cachedPoolMembershipsAt = time.Now()
	s.mu.Unlock()
	return members
}

// taskOwnerUsername returns the username pool membership is keyed by. Legacy
// tasks have no OwnerUsername but their Owner is the username itself.
func taskOwnerUsername(task *model.Task) string {
	if task.OwnerUsername != "" {
		return task.OwnerUsername
	}
	if strings.HasPrefix(task.Owner, "iam:") {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(task.Owner))
}

// homePool returns the pool the task's owner belongs to, or "" for pinned
// tasks, which bypass pools.
func (s *Scheduler) homePool(task *model.Task) string {
	if len(task.PinnedWorkers) > 0 {
		return ""
	}
	return homePoolFrom(task, s.poolMemberships())
}

func homePoolFrom(task *model.Task, members map[string]string) string {
	if len(task.PinnedWorkers) > 0 {
		return ""
	}
	if username := taskOwnerUsername(task); username != "" {
		if pool, ok := members[username]; ok {
			return pool
		}
	}
	return model.DefaultPool
}

// pickDispatchCandidate tries the task's home pool first. A dedicated pool
// that cannot take the shard, for any reason except the task's own shard
// limit, overflows to the default pool. Pinned tasks ignore pools entirely.
func (s *Scheduler) pickDispatchCandidate(task *model.Task) (dispatchCandidate, error) {
	home := s.homePool(task)
	pool := home
	candidates, err := s.buildDispatchCandidates(task, pool)
	if err != nil && home != "" && home != model.DefaultPool && !errors.Is(err, errTaskShardLimit) {
		fallback, fallbackErr := s.buildDispatchCandidates(task, model.DefaultPool)
		if fallbackErr != nil {
			// The error reaches task owners via shard.LastError, and pools are
			// admin-only, so only the default-pool reason is returned. The wait
			// log carries the per-pool breakdown.
			return dispatchCandidate{}, fallbackErr
		}
		candidates, err, pool = fallback, nil, model.DefaultPool
	}
	if err != nil {
		return dispatchCandidate{}, err
	}
	candidate := s.selectDispatchCandidate(candidates)
	candidate.pool = pool
	candidate.overflowed = pool != home
	return candidate, nil
}

// Dispatch assigns a pending Shard to a Worker and persists an asynchronous
// Agent command. The Shard's srcFs/dstFs are taken from the Task's SourceFS/DestinationFS.
func (s *Scheduler) Dispatch(ctx context.Context, task *model.Task, shard *model.Shard) error {
	candidate, err := s.pickDispatchCandidate(task)
	if err != nil {
		return err
	}
	worker := candidate.worker
	plan := candidate.plan
	if candidate.overflowed {
		s.logCtx(ctx).Info("scheduler: shard overflowed to another pool",
			zap.String("shard_id", shard.ID),
			zap.String("task_id", task.ID),
			zap.String("home_pool", s.homePool(task)),
			zap.String("pool", candidate.pool),
			zap.String("worker_id", worker.ID))
	}

	srcFs, dstFs, srcRemote, dstRemote := s.directionFs(task)
	// A destination is always a directory for sync/landing/warmup/diff tasks.
	// Keep its bucket prefix explicit even when the caller omitted the trailing
	// slash, so a same-named destination object cannot shadow the directory.
	dstFs = rcloneclient.WithDirectoryMarker(dstFs)
	// Fold a single directory into the endpoints instead of filtering the
	// parent directory. This avoids traversing every sibling for each shard.
	foldedDir := ""
	if len(shard.Dirs) == 1 && len(shard.Paths) == 0 && shard.ManifestPath == "" {
		if rel := rcloneclient.RelToFsRoot(srcFs, shard.Dirs[0]); rel != "" {
			foldedDir = rel
			srcFs = rcloneclient.WithDirectoryMarker(joinSubPath(srcFs, rel))
			if dstFs != "" {
				dstFs = rcloneclient.WithDirectoryMarker(joinSubPath(dstFs, rel))
			}
		}
	}
	// Fold a single-file source. The shard's only path resolves to srcFs
	// itself (a lone file, not a directory), so rclone would try to list a
	// file and fail with "is a file not a directory". Split it into
	// fs=parent + files-from=[leaf] so the one file copies directly. Regular
	// file_list shards carry paths relative to a directory srcFs, so their
	// resolved path never equals srcFs and they keep their behavior.
	files := shard.Paths
	singleFile := false
	if len(shard.Paths) == 1 && len(shard.Dirs) == 0 && shard.ManifestPath == "" {
		resolvedPath := shard.Paths[0]
		if s.FsResolver != nil {
			resolvedPath = s.FsResolver(resolvedPath)
		}
		if resolvedPath == srcFs {
			if parent, leaf, ok := rcloneclient.SplitSingleFileSource(srcFs); ok {
				srcFs = rcloneclient.WithDirectoryMarker(parent)
				files = []string{leaf}
				singleFile = true
			}
		}
	}
	// Every other shard shape (a directory filter, a relative file list, or a
	// manifest) keeps its source as a directory root. Mark it explicitly so a
	// bucket prefix that shares its name with an object is still traversed as
	// a directory even when the caller omitted the trailing slash.
	if !singleFile {
		srcFs = rcloneclient.WithDirectoryMarker(srcFs)
	}
	// 结合端点角色与 worker 区域选择安全的本地等价形式。
	if s.FsRegionRewriter == nil {
		return fmt.Errorf("transfer plan %s requires FsRegionRewriter", plan.mode)
	}
	srcFs, dstFs, err = s.FsRegionRewriter(srcFs, dstFs, srcRemote, dstRemote, worker.Region, plan.mode)
	if err != nil {
		return fmt.Errorf("apply transfer plan %s on worker %s: %w", plan.mode, worker.ID, err)
	}
	checkers := task.Checkers
	if checkers == 0 && s.checkersRatio > 0 && task.Transfers > 0 {
		checkers = task.Transfers * s.checkersRatio
	}
	// A task may override the global multi-thread streams default; 0 means unset.
	multiStreams := s.multiThreadStreams
	if task.MultiThreadStreams > 0 {
		multiStreams = task.MultiThreadStreams
	}
	dirs := shard.Dirs
	if foldedDir != "" {
		dirs = nil
	}
	jobCfg := rclonemodel.JobConfig{
		BWLimit:            task.BWLimit,
		Transfers:          task.Transfers,
		Checkers:           checkers,
		Files:              files,
		Dirs:               dirs,
		MinAge:             taskMinAge(task),
		MultiThreadCutoff:  s.multiThreadCutoff,
		MultiThreadStreams: multiStreams,
		KnownFiles:         singleFile || shard.KnownFiles,
	}
	// 同名冲突策略映射到 rclone：保持最新=--update，跳过同名=--ignore-existing，
	// 校验和=--checksum，覆盖同名=--ignore-times（无条件覆盖，不比较 size/modtime）。
	switch task.ConflictPolicy {
	case model.ConflictNewest:
		jobCfg.Update = true
	case model.ConflictSkip:
		jobCfg.IgnoreExisting = true
	case model.ConflictChecksum:
		jobCfg.CheckSum = true
	case model.ConflictOverwrite:
		jobCfg.IgnoreTimes = true
	}
	// 目标是本地文件系统时用 --no-update-modtime（保留本地 mtime）；
	// 目标是网络后端（S3/SFTP 等）时不设该 flag，rclone 会正常同步 mtime。
	noUpdateModTime := plan.mode == TransferModeDestinationLocal || plan.mode == TransferModeDirectLocal
	jobCfg.NoUpdateModTime = &noUpdateModTime
	// 源和目标都是本地时启用 --metadata，保留扩展属性/权限/时间戳。
	if plan.mode == TransferModeDirectLocal {
		jobCfg.Metadata = true
	}
	// 拷贝符号链接开关，对应 rclone --links：本地目标还原为真正的符号链接，
	// 非本地目标存成 .rclonelink 文本文件。默认关闭，符号链接被跳过。
	// Only set --links for direct_local, where both sides are local and the
	// symlink can be restored faithfully. Other modes would produce .rclonelink
	// text files or follow links silently, neither of which is what the user
	// expects. The API rejects links for non-same-region-filesystem tasks, but
	// guard here too for defence in depth.
	if plan.mode == TransferModeDirectLocal {
		jobCfg.Links = task.Links
	}
	// 试运行：映射到 rclone --dry-run，只模拟不实际传输。持久化在 task 上，
	// 定时任务每次运行都会 dry-run，直到手动关闭。
	jobCfg.DryRun = task.DryRun
	uow, leaseKey, owner, epoch := s.agentDispatchLease()
	if uow == nil {
		return fmt.Errorf("Agent dispatch is not configured")
	}
	return s.dispatchViaAgent(ctx, uow, leaseKey, owner, epoch, task, shard, worker, plan.mode, srcFs, dstFs, jobCfg)
}

func (s *Scheduler) dispatchViaAgent(
	ctx context.Context,
	uow assignmentStore,
	leaseKey, owner string,
	epoch uint64,
	task *model.Task,
	shard *model.Shard,
	worker *model.Worker,
	mode TransferMode,
	srcFs, dstFs string,
	jobCfg rclonemodel.JobConfig,
) error {
	if epoch == 0 || leaseKey == "" || owner == "" {
		return fmt.Errorf("Agent dispatch is inactive because this Server is not primary")
	}
	attemptID := uuid.NewString()
	commandID := uuid.NewString()
	assignmentVersion := shard.AssignmentVersion + 1
	deadline := time.Now().UTC().Add(5 * time.Minute)
	command := &agentv1.Command{
		Scope:                    agentv1.CommandScope_COMMAND_SCOPE_ATTEMPT,
		Deadline:                 timestamppb.New(deadline),
		SchedulerEpoch:           epoch,
		AssignmentSchedulerEpoch: epoch,
		AssignmentVersion:        assignmentVersion,
		AttemptId:                attemptID,
	}
	commandType := "start_copy"
	switch task.TaskType {
	case model.TaskTypeInsight:
		commandType = "start_size"
		command.Action = &agentv1.Command_StartSize{StartSize: &agentv1.StartSize{
			Fs: srcFs, Paths: append([]string(nil), jobCfg.Files...), Directories: append([]string(nil), jobCfg.Dirs...),
			RemoteConfigVersion: worker.EffectiveConfigVersion,
		}}
	case model.TaskTypeLanding:
		commandType = "start_move"
		manifestType := ""
		if shard.ManifestPath != "" {
			switch task.FilterType {
			case model.FilterDirList:
				manifestType = "dir_list"
			case model.FilterFileList:
				manifestType = "file_list"
			}
		}
		command.Action = &agentv1.Command_StartMove{StartMove: &agentv1.StartMove{
			SourceFs: srcFs, DestinationFs: dstFs,
			Paths: append([]string(nil), jobCfg.Files...), Directories: append([]string(nil), jobCfg.Dirs...),
			BandwidthLimit: jobCfg.BWLimit, Transfers: uint32(jobCfg.Transfers), Checkers: uint32(jobCfg.Checkers),
			MinAge:            jobCfg.MinAge,
			MultiThreadCutoff: jobCfg.MultiThreadCutoff, MultiThreadStreams: uint32(jobCfg.MultiThreadStreams),
			NoUpdateModtime: jobCfg.NoUpdateModTime, Metadata: jobCfg.Metadata, Links: jobCfg.Links,
			RemoteConfigVersion: worker.EffectiveConfigVersion,
			ManifestPath:        shard.ManifestPath,
			ManifestType:        manifestType,
			DryRun:              jobCfg.DryRun,
			KnownFiles:          jobCfg.KnownFiles,
		}}
	default:
		// --checksum 只能使用两端已有的 hash 能力：远端把 sftp 的
		// disable_hashcheck 开成默认值后 Hashes() 是空集，交集为空时 rclone
		// 会静默退化为按大小比较，size/mtime 相同但内容不同的文件会被判为
		// 「未变化」而跳过。这里让 Server 为本次拷贝恢复能力，不动远端配置，
		// 也不影响使用同一远端的其它任务。
		if jobCfg.CheckSum && s.FsChecksumCapability != nil {
			srcFs, dstFs = s.FsChecksumCapability(srcFs, dstFs)
		}
		manifestType := ""
		manifestStagingPath := ""
		manifestLocalAllowed := false
		if shard.ManifestPath != "" {
			// Map task.FilterType to manifest_type for the agent
			switch task.FilterType {
			case model.FilterDirList:
				manifestType = "dir_list"
			case model.FilterFileList:
				manifestType = "file_list"
			}
			producer, producerFound := s.store.GetWorker(task.ManifestProducerWorkerID)
			manifestLocalAllowed = producerFound && (producer.ID == worker.ID || (producer.Region != "" && producer.Region == worker.Region))
			switch {
			case strings.IndexByte(shard.ManifestPath, ':') > 0:
				// Relayed shards are published only after their upload completes.
				// However, if the producer and worker are in the same region, the
				// SFTP path can be localized to a local path, so manifestLocalAllowed
				// should remain true.
				manifestStagingPath = shard.ManifestPath
				if !producerFound || producer.Region != worker.Region {
					manifestLocalAllowed = false
				}
			case !producerFound || strings.TrimSpace(producer.Region) == "":
				s.logCtx(ctx).Warn("scheduler: manifest handoff producer worker or its region is unavailable; the transfer Worker will try the original path",
					zap.String("task_id", task.ID),
					zap.String("shard_id", shard.ID),
					zap.String("producer_worker_id", task.ManifestProducerWorkerID))
			case producer.Region == worker.Region:
				// TODO(manifest-visibility): verify the first manifest shard is
				// visible on every Worker in a region before treating worker_dir (and
				// the configured manifest_dir) as shared. The Agent still stats every
				// assigned shard before use.
				s.logCtx(ctx).Debug("scheduler: manifest handoff assumes a shared worker_dir/manifest_dir",
					zap.String("task_id", task.ID),
					zap.String("shard_id", shard.ID),
					zap.String("producer_worker_id", producer.ID),
					zap.String("worker_id", worker.ID),
					zap.String("region", worker.Region))
				if s.ManifestStagingResolver != nil && producer.ID != worker.ID {
					// Sharing is an optimization, not proof of visibility on this
					// Agent. Keep a network fallback whenever a mapping is available.
					manifestStagingPath, _ = s.ManifestStagingResolver(shard.ManifestPath, producer.Region)
				}
			case s.ManifestStagingResolver == nil:
				return fmt.Errorf("manifest shard %s crosses regions %q -> %q but no staging resolver is configured", shard.ID, producer.Region, worker.Region)
			default:
				var err error
				manifestStagingPath, err = s.ManifestStagingResolver(shard.ManifestPath, producer.Region)
				if err != nil {
					return fmt.Errorf("resolve cross-region manifest staging path for shard %s: %w", shard.ID, err)
				}
				s.logCtx(ctx).Info("scheduler: manifest handoff staging across regions",
					zap.String("task_id", task.ID),
					zap.String("shard_id", shard.ID),
					zap.String("producer_worker_id", producer.ID),
					zap.String("producer_region", producer.Region),
					zap.String("worker_id", worker.ID),
					zap.String("region", worker.Region),
					zap.String("staging_path", manifestStagingPath))
			}
		}
		command.Action = &agentv1.Command_StartCopy{StartCopy: &agentv1.StartCopy{
			TaskId:   task.ID,
			SourceFs: srcFs, DestinationFs: dstFs,
			Paths: append([]string(nil), jobCfg.Files...), Directories: append([]string(nil), jobCfg.Dirs...),
			BandwidthLimit: jobCfg.BWLimit, Transfers: uint32(jobCfg.Transfers), Checkers: uint32(jobCfg.Checkers),
			MinAge: jobCfg.MinAge, Update: jobCfg.Update, IgnoreExisting: jobCfg.IgnoreExisting,
			Checksum: jobCfg.CheckSum, IgnoreTimes: jobCfg.IgnoreTimes,
			MultiThreadCutoff: jobCfg.MultiThreadCutoff, MultiThreadStreams: uint32(jobCfg.MultiThreadStreams),
			NoUpdateModtime: jobCfg.NoUpdateModTime, Metadata: jobCfg.Metadata, Links: jobCfg.Links,
			RemoteConfigVersion:  worker.EffectiveConfigVersion,
			ManifestPath:         shard.ManifestPath,
			ManifestType:         manifestType,
			ManifestStagingPath:  manifestStagingPath,
			ManifestLocalAllowed: manifestLocalAllowed,
			DryRun:               jobCfg.DryRun,
			KnownFiles:           jobCfg.KnownFiles,
		}}
	}
	if slices.Contains(worker.AgentCapabilities, agentcontract.IndependentRCDCapability) {
		command.RcloneExecution = &agentv1.RcloneExecution{NodeUid: worker.NodeUID, StateStoreId: worker.StateStoreID, ExecuteId: worker.RcloneInstanceID, Group: attemptID}
	}
	payload, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(command)
	if err != nil {
		return fmt.Errorf("encode Agent command: %w", err)
	}
	hash := sha256.Sum256(payload)
	if err := uow.CreateAssignmentAndCommand(ctx, store.CreateAssignmentAndCommandParams{
		LeaseKey: leaseKey, LeaseOwner: owner, SchedulerEpoch: epoch,
		ShardID: shard.ID, AttemptID: attemptID, AttemptNumber: int(assignmentVersion),
		WorkerID: worker.ID, WorkerShardLimit: s.workerShardLimit(worker), AssignmentVersion: assignmentVersion,
		RequireLocalOwnership: jobCfg.Metadata && !jobCfg.DryRun,
		CommandID:             commandID, CommandType: commandType, Payload: payload, PayloadHash: hash[:],
		Deadline: &deadline, CreatedAt: time.Now().UTC(),
	}); err != nil {
		return err
	}
	s.notifyWorkerUpdate(worker.ID)
	shard.WorkerID = worker.ID
	shard.AttemptID = attemptID
	shard.AssignmentVersion = assignmentVersion
	shard.SchedulerEpoch = epoch
	shard.Status = model.ShardStatusAssigned
	shard.LastError = ""
	shard.ErrorDetail = nil
	shard.UpdatedAt = time.Now().UTC()
	if task.Status == model.TaskStatusFailed || task.Status == model.TaskStatusCompleted {
		task.Status = model.TaskStatusRunning
		task.UpdatedAt = shard.UpdatedAt
		_ = s.store.UpdateTask(task)
		if s.OnTaskUpdate != nil {
			s.OnTaskUpdate(task)
		}
	}
	// transfer_mode + the rewritten endpoints make the actual transport visible:
	// a bare absolute path is a worker-local read/write, a "remote:path" form is
	// SFTP/S3 over the network. This is the per-shard local-vs-sftp decision.
	s.logCtx(ctx).Info("scheduler: assigned shard via Agent",
		zap.String("shard_id", shard.ID),
		zap.String("task_id", task.ID),
		zap.String("attempt_id", attemptID),
		zap.String("command_id", commandID),
		zap.String("worker_id", worker.ID),
		zap.String("worker_region", worker.Region),
		zap.String("worker_pool", model.WorkerPoolOf(worker)),
		zap.String("transfer_mode", string(mode)),
		zap.String("src_fs", srcFs),
		zap.String("dst_fs", dstFs),
		zap.Int("task_worker_shard_limit", taskWorkerShardLimit(task)),
		zap.Uint64("scheduler_epoch", epoch),
		zap.Uint64("assignment_version", assignmentVersion))
	return nil
}

// IsDirectLocal reports whether the task's endpoints resolve to a same-region
// filesystem pair that will use TransferModeDirectLocal. Used to restrict
// features like --links that only make sense when both sides are local.
func (s *Scheduler) IsDirectLocal(task *model.Task) bool {
	if task == nil {
		return false
	}
	plans := s.transferPlans(task)
	return len(plans) > 0 && plans[0].mode == TransferModeDirectLocal
}

// TaskHasFeasibleTransferPlan reports whether any data path exists for the
// task in the direction it will run. An empty plan set means the two endpoints
// have no common transport: the classic case is two filesystem remotes in
// different regions where neither exposes SFTP, so there is no network bridge
// and no worker can ever execute the shard. Validate this at creation time so
// the task fails fast instead of stalling in dispatch waiting.
func (s *Scheduler) TaskHasFeasibleTransferPlan(task *model.Task) bool {
	if task == nil {
		return true
	}
	return len(s.transferPlans(task)) > 0
}

// TaskPinnableToTransferPlans reports whether at least one pinned Worker can
// execute one of the task's feasible plans. An unpinned task is always
// pinnable. Creation uses this to reject a pin that could only wait forever:
// each plan fixes the region its mode needs, and a filesystem↔filesystem pair
// has no remote fallback that a Worker in another region could run.
func (s *Scheduler) TaskPinnableToTransferPlans(task *model.Task) bool {
	if task == nil || len(task.PinnedWorkers) == 0 {
		return true
	}
	plans := s.transferPlans(task)
	if len(plans) == 0 {
		return false
	}
	for _, id := range task.PinnedWorkers {
		worker, ok := s.store.GetWorker(strings.TrimSpace(id))
		if !ok {
			continue
		}
		for _, plan := range plans {
			if workerMatchesTransferPlan(worker, plan, task.DryRun) {
				return true
			}
		}
	}
	return false
}

// transferPlans builds feasible data paths in policy order for the task.
// Destination-local write is preferred over source-local
// read; a fully remote path is the fallback. Feasibility and policy priority
// live in the candidate rather than being inferred again after worker choice.
func (s *Scheduler) transferPlans(task *model.Task) []transferPlan {
	srcFs, dstFs := task.SourceFS, task.DestinationFS
	src, dst := s.describeFsSide(srcFs), s.describeFsSide(dstFs)
	if task.TaskType == model.TaskTypeInsight {
		var plans []transferPlan
		if src.local {
			plans = append(plans, transferPlan{mode: TransferModeSourceLocal, region: src.region, rank: transferRankSourceLocal})
		}
		if src.network {
			// Insight executes the listing/size operation against the source
			// remote itself. Keep that work in the remote's configured region;
			// unlike a two-sided transfer, cross-region fallback is unsafe here.
			// Pin the plan to the source remote's own region (src.region), not
			// preferredRemoteRegion: that helper only resolves S3 sides and
			// returns "" for a filesystem/SFTP source, which would make the plan
			// region empty and silently bypass the strictRegion check below —
			// letting shards scatter onto other-region workers once same-region
			// capacity is exhausted.
			plans = append(plans, transferPlan{
				mode:         TransferModeRemote,
				region:       src.region,
				strictRegion: src.region != "",
				rank:         transferRankRemote,
			})
		}
		return plans
	}

	// Two filesystem remotes in one region are the only intentional
	// local-to-local path, and it is the only plan offered. A remote fallback
	// would reach both ends over their own SFTP backends (SFTP→SFTP) even
	// though the data never needs to leave the region; it would also bounce the
	// copy through another region whenever no same-region worker is free. Keep
	// every shard direct_local: if no same-region worker is available it waits.
	if src.rtype == "local" && dst.rtype == "local" && src.region == dst.region {
		return []transferPlan{{mode: TransferModeDirectLocal, region: src.region, rank: transferRankDirectLocal}}
	}

	// s3 ↔ filesystem: force the local endpoint and forbid an SFTP fallback. A
	// filesystem remote with SFTP enabled is network-reachable (describeFsSide
	// sets network via FileSystemSFTPEnabled), which would otherwise append a
	// rank-3 remote plan and silently degrade to SFTP when no same-region worker
	// is free. We keep only the local plan; if no same-region worker is available
	// buildDispatchCandidates returns empty and the shard waits (logDispatchWait)
	// instead of converting through SFTP. rtype=="local" is any filesystem remote
	// (plain or SFTP-enabled); both are local to a same-region worker.
	srcIsFilesystem := src.rtype == "local" && src.local
	dstIsFilesystem := dst.rtype == "local" && dst.local
	if dst.rtype == "s3" && srcIsFilesystem {
		return []transferPlan{{mode: TransferModeSourceLocal, region: src.region, rank: transferRankSourceLocal}}
	}
	if src.rtype == "s3" && dstIsFilesystem {
		return []transferPlan{{mode: TransferModeDestinationLocal, region: dst.region, rank: transferRankDestinationLocal}}
	}

	var plans []transferPlan
	if dst.local && src.network {
		plans = append(plans, transferPlan{mode: TransferModeDestinationLocal, region: dst.region, rank: transferRankDestinationLocal})
	}
	if src.local && dst.network {
		plans = append(plans, transferPlan{mode: TransferModeSourceLocal, region: src.region, rank: transferRankSourceLocal})
	}
	if src.network && dst.network {
		// Cross-region filesystem↔filesystem (both SFTP-enabled, each local to its
		// own region) must move as one local + one SFTP endpoint: destination_local
		// reads SFTP-source and writes local-destination, or source_local does the
		// reverse. A rank-3 remote plan would list both endpoints over SFTP
		// (SFTP→SFTP, data bouncing across both regions), which we forbid here —
		// the shard waits for a worker in either endpoint region instead. S3↔S3 and
		// S3↔SFTP-filesystem (not both filesystem) still get the remote plan.
		if !(srcIsFilesystem && dstIsFilesystem) {
			region, altRegion := preferredRemoteRegion(src, dst)
			plans = append(plans, transferPlan{
				mode:      TransferModeRemote,
				region:    region,
				altRegion: altRegion,
				rank:      transferRankRemote,
			})
		}
	}
	return plans
}

// preferredRemoteRegion returns the region a fully-remote transfer should
// prefer, plus the other endpoint's region as a second preference.
//
// The destination wins because the write side benefits most from being close;
// the source is used when only it is S3. altRegion is set only when both ends
// are S3 in *different* regions — otherwise there is no second choice to make.
//
// Both values are soft hints: ordinary remote plans stay feasible anywhere, so a
// task only leaves these regions when neither has a schedulable Worker. Insight
// marks its source plan strict and is unaffected.
func preferredRemoteRegion(src, dst fsSide) (region, altRegion string) {
	dstS3 := dst.rtype == "s3" && dst.region != ""
	srcS3 := src.rtype == "s3" && src.region != ""

	switch {
	case dstS3 && srcS3 && dst.region != src.region:
		return dst.region, src.region
	case dstS3:
		return dst.region, ""
	case srcS3:
		return src.region, ""
	}
	return "", ""
}

// fsSide 描述任务一侧 fs（"remote:path"）对应的远端类型与调度区域。
type fsSide struct {
	rtype   string // 远端类型：local / sftp / s3 …
	region  string // worker-local 访问所需区域；空表示不限定
	path    string // local 侧解析后的绝对路径前缀
	local   bool   // 可由对应区域 worker 直接访问
	network bool   // 可通过 SFTP/S3 等网络后端访问
}

// dmRegionKey 是远端 Params 中调度区域的键（与 api.dmRegionParamKey 一致；
// scheduler 不导入 api 包，避免循环依赖）。
const dmRegionKey = "dm_region"

// describeFsSide 解析一侧 fs 的远端名并查询其类型与区域。
func (s *Scheduler) describeFsSide(fs string) fsSide {
	idx := strings.IndexByte(fs, ':')
	if idx <= 0 {
		return fsSide{rtype: "local", path: fs, local: true}
	}
	rm, ok := s.store.GetRemoteByName(fs[:idx])
	if !ok {
		return fsSide{rtype: "remote", network: true}
	}
	side := fsSide{rtype: rm.Type, region: strings.TrimSpace(rm.Params[dmRegionKey])}
	switch rm.Type {
	case "local":
		side.path = rm.ResolveTaskPath(fs[idx+1:])
		if side.path == "" {
			side.path = "/"
		}
		side.local = true
		// A filesystem remote is network-reachable only when it has SFTP enabled;
		// then a region worker reads/writes it locally while others reach it over
		// the remote's own rclone sftp backend.
		side.network = rm.FileSystemSFTPEnabled()
	default:
		side.network = true
	}
	return side
}

// planWaitRegions names, in plan order, the regions the plan set pins. Plans
// without a region match any eligible worker and contribute nothing.
func planWaitRegions(plans []transferPlan) []string {
	var regions []string
	seen := make(map[string]bool)
	for _, plan := range plans {
		region := strings.TrimSpace(plan.region)
		if region == "" || seen[region] {
			continue
		}
		seen[region] = true
		regions = append(regions, region)
	}
	return regions
}

// planWaitMessage names the regions a task's plans need when no worker matched
// any of them. Local plans pin one region; a remote plan without a region
// matches any eligible worker, so such a plan only reaches this message when no
// worker is schedulable at all.
func planWaitMessage(plans []transferPlan) string {
	if regions := planWaitRegions(plans); len(regions) > 0 {
		return "waiting for a worker in " + strings.Join(regions, " or ")
	}
	return "waiting for an eligible worker"
}

// TransferPlanRegions exposes the regions a task's plans require, in preference
// order, for admission errors and selection that need to tell which region to
// pick (e.g. a pinned_workers set that no plan can run on). Empty means every
// plan matches any Worker.
func (s *Scheduler) TransferPlanRegions(task *model.Task) []string {
	if task == nil {
		return nil
	}
	return planWaitRegions(s.transferPlans(task))
}

func formatTransferPlans(plans []transferPlan) string {
	if len(plans) == 0 {
		return "[]"
	}
	values := make([]string, 0, len(plans))
	for _, plan := range plans {
		values = append(values, fmt.Sprintf("%s@%s", plan.mode, plan.region))
	}
	return "[" + strings.Join(values, ", ") + "]"
}

func joinSubPath(fs, rel string) string {
	rel = strings.TrimLeft(rel, "/")
	if rel == "" {
		return fs
	}
	if strings.HasSuffix(fs, ":") {
		return fs + rel
	}
	return strings.TrimRight(fs, "/") + "/" + rel
}

// directionFs resolves which Task remote is the copy source and which is the
// destination for a given Shard direction. It returns both the resolved fs
// (bare local path or "remote:path") and the remote name parsed from the
// original side. The name is the authoritative key for region / SFTP decisions
// during endpoint rewriting: two remotes in different regions may resolve to the
// same bare mount path (e.g. both mount /tmp), so a path-only reverse lookup is
// ambiguous — the name is not.
func (s *Scheduler) directionFs(task *model.Task) (srcFs, dstFs, srcRemote, dstRemote string) {
	resolve := func(fs string) string {
		if s.FsResolver != nil {
			return s.FsResolver(fs)
		}
		return fs
	}
	return resolve(task.SourceFS), resolve(task.DestinationFS), fsRemoteName(task.SourceFS), fsRemoteName(task.DestinationFS)
}

// fsRemoteName returns the remote name in a "remote:path" fs, or "" for a bare
// local path (no colon prefix).
func fsRemoteName(fs string) string {
	if idx := strings.IndexByte(fs, ':'); idx > 0 {
		return fs[:idx]
	}
	return ""
}

// failOrRetryShard transitions a non-succeeded shard: below s.maxRetries it is
// re-queued as pending (its counters reset to 0 so the next attempt's live
// figures start clean), otherwise it is marked failed and the task is
// finalized. A retry re-runs the same shard over the same file set, so rclone
// re-scans and reports the same absolute totals again — counters must NOT be
// accumulated across attempts or the task would over-count by the retry
// number. The caller is responsible for releasing the worker slot beforehand.
// attemptRetryFencer closes the current attempt before its shard is requeued
// or retired. The PostgreSQL store implements it; the Memory store has no
// attempt rows. Terminalizing the attempt makes AcceptSnapshot and
// applyDurableEvent ignore its late snapshots/events, which is the fencing the
// shard itself cannot express without also blocking a healthy reconnect from
// reclaiming an unknown shard.
type attemptRetryFencer interface {
	InterruptAttemptForRetry(attemptID string, assignmentVersion, schedulerEpoch uint64) (bool, error)
}

// fenceAttemptForShard closes the shard's current attempt, then re-reads the
// shard and reports whether the caller's decision is still valid. The fence
// locks the attempt row, so a reconnect snapshot that started before it may
// have reclaimed the shard after it; in that case the retry must be dropped
// and the reconnect allowed to own the shard. A failed fence also returns
// false, leaving the shard untouched for the next recovery sweep: requeueing
// without the fence would let the old attempt's late update rewrite it.
//
// The fencer's "closed" result is deliberately ignored. False also covers an
// attempt that our own earlier fence already closed (its shard write may have
// failed), and that shard must still be retried. The post-fence re-read is the
// authority: an Agent terminal event updates the attempt and its shard in one
// transaction, so a terminal attempt can never be observed over an unknown
// shard unless the fence itself produced it.
func (s *Scheduler) fenceAttemptForShard(shard *model.Shard) bool {
	originalStatus, originalAttempt := shard.Status, shard.AttemptID
	if originalAttempt != "" {
		if fencer, ok := s.store.(attemptRetryFencer); ok {
			if _, err := fencer.InterruptAttemptForRetry(originalAttempt, shard.AssignmentVersion, shard.SchedulerEpoch); err != nil {
				s.log().Error("scheduler: fencing the attempt before retiring the shard failed",
					zap.String("attempt_id", originalAttempt),
					zap.String("shard_id", shard.ID),
					logging.Err(err))
				return false
			}
		}
	}
	current, ok := s.store.GetShard(shard.ID)
	if !ok || current.Status != originalStatus || current.AttemptID != originalAttempt {
		return false
	}
	return true
}

func (s *Scheduler) retireShard(before, after *model.Shard) bool {
	if pg, ok := s.store.(interface {
		RetireShardIfCurrent(*model.Shard, *model.Shard) (bool, error)
	}); ok {
		changed, err := pg.RetireShardIfCurrent(before, after)
		if err != nil {
			s.log().Warn("scheduler: retire shard", zap.String("shard_id", before.ID), logging.Err(err))
		}
		return changed && err == nil
	}
	return s.fenceAttemptForShard(before) && s.store.UpdateShard(after) == nil
}

func (s *Scheduler) failOrRetryShard(task *model.Task, shard *model.Shard, errMsg string) {
	before := *shard
	shard.LastError = errMsg
	if shard.Retries < s.maxRetries {
		shard.Retries++
		shard.Status = model.ShardStatusPending
		shard.FinishedAt = nil
		// Reset both current and prev buckets to 0: prev accumulation is
		// deprecated (see model.Shard docs). Zeroing prev also self-heals rows
		// left inflated by earlier builds on their next retry.
		shard.BytesDonePrev = 0
		shard.FilesDonePrev = 0
		shard.BytesDone = 0
		shard.FilesDone = 0
		shard.AvgSpeed = 0
		shard.UpdatedAt = time.Now()
		nextRetryAt := shard.UpdatedAt.Add(model.ShardRetryDelay(shard.Retries))
		shard.NextRetryAt = &nextRetryAt
		fields := attemptFailureFields(task, shard, shard.WorkerID, shard.AttemptID)
		fields = append(fields,
			// Kept alongside attemptFailureFields' "retries" for dashboards that
			// already query this line by "retry".
			zap.Int("retry", shard.Retries),
			zap.Time("next_retry_at", nextRetryAt),
			zap.Int("max_retries", s.maxRetries))
		s.log().Warn("scheduler: shard failed; retrying", fields...)
		if !s.retireShard(&before, shard) {
			return
		}
		// Recompute the task's denormalized counters right away so refresh /
		// API fallbacks agree with the live stream (the zeroed shard
		// contributes 0 done, its preserved TotalFiles keeps the denominator)
		// instead of keeping the previous attempt's totals until the next
		// periodic sweep.
		_ = s.store.ReconcileTaskShardCounters(task.ID)
		// Leave pending until its persisted retry deadline.
		return
	}
	finishedAt := time.Now()
	shard.Status = model.ShardStatusFailed
	shard.FinishedAt = &finishedAt
	shard.UpdatedAt = finishedAt
	fields := attemptFailureFields(task, shard, shard.WorkerID, shard.AttemptID)
	fields = append(fields, zap.Int("max_retries", s.maxRetries))
	if s.maxRetries == 0 {
		s.log().Error("scheduler: shard failed permanently; retries disabled", fields...)
	} else {
		s.log().Error("scheduler: shard failed permanently after retries", fields...)
	}
	if !s.retireShard(&before, shard) {
		return
	}
	s.maybeFinalizeTask(task.ID)
}

// cancelStoppedShard makes a retained shard terminal when its run can no
// longer execute it. A scan-manifest rollback leaves the task failed while its
// active attempts are still stopping; if one ends failed/interrupted it must
// not be retried. failOrRetryShard would requeue it to pending, and the
// dispatcher never selects pending shards of a failed task (ListPendingShards
// only joins running tasks), so the row would be live forever and every rescan
// would be rejected.
func (s *Scheduler) cancelStoppedShard(task *model.Task, shard *model.Shard) {
	before := *shard
	finishedAt := time.Now()
	shard.Status = model.ShardStatusCanceled
	shard.LastError = ""
	shard.ErrorDetail = nil
	shard.UpdatedAt = finishedAt
	shard.FinishedAt = &finishedAt
	if !s.retireShard(&before, shard) {
		return
	}
	s.maybeFinalizeTask(task.ID)
}

// StopTask aborts every non-terminal shard of the given task. Pending shards
// have no Agent-side effect and become canceled immediately; active attempts
// receive a durable fenced stop command and remain non-terminal until the
// Agent reports their real result. The caller must persist a status the
// dispatch loop will not pick up before calling this method: TaskStatusCanceling
// for a user cancel, or a terminal non-running status such as failed when the
// run itself has failed, so dispatch and retry cannot race the stop.
//
// It returns the number of shards it stopped and any error that prevented a
// clean stop. A failed active-shard read is returned rather than logged and
// dropped: pending shards have already been canceled, so reporting success on
// an empty read would tell the caller the stop completed while the in-flight
// shards keep running. The caller can retry; StopTask is idempotent.
func (s *Scheduler) StopTask(taskID, reason string) (int, error) {
	// Pending shards have no Agent-side work and become canceled in one
	// statement, so a huge manifest's backlog does not cost one UpdateShard per
	// shard. Only the shards that ever reached a Worker need a per-shard stop,
	// and their count is bounded by workers × dispatch limit.
	stopped := 0
	now := time.Now()
	// A failed pending-bulk cancel is logged, not returned, unlike the active
	// read below: pending shards have a periodic backstop (cancelStoppedTask-
	// PendingShards flips a stopped task's pending shards terminal every
	// recovery tick), whereas active shards have no such sweep and must surface
	// the failure to the caller.
	if n, err := s.store.CancelPendingShardsByTask(taskID, now); err != nil {
		s.log().Error("scheduler: canceling pending shards failed",
			zap.String("task_id", taskID),
			logging.Err(err))
	} else {
		stopped += n
	}
	active, _, err := s.store.ListShardSummariesByTaskPage(taskID, 0, 0,
		model.ShardStatusStrings(model.ActiveShardStatuses()), "", "")
	if err != nil {
		// Do not finalize on an incomplete shard set: the task stays canceling
		// and the error is returned. There is no periodic sweep that re-stops
		// ordinary active shards, so recovery is a later explicit stop request
		// (user cancel), by which point the in-flight shards may also have run
		// to completion on their own.
		return stopped, fmt.Errorf("list active shards of task %s: %w", taskID, err)
	}
	for _, shard := range active {
		if shard.AttemptID != "" {
			if err := s.stopAttemptViaAgent(context.Background(), shard, reason); err != nil {
				s.log().Error("scheduler: queueing the Agent stop command failed",
					zap.String("shard_id", shard.ID),
					zap.String("task_id", taskID),
					logging.Err(err))
				continue
			}
			stopped++
			continue
		}
		// No attempt to stop: cancel the shard directly. Re-read the full row so
		// UpdateShard does not overwrite its paths/dirs with the summary's
		// placeholders. A failed read is returned, not skipped: treating it as
		// a vanished row would report a clean stop while the shard keeps running.
		full, ok, err := s.store.LoadShard(shard.ID)
		if err != nil {
			return stopped, fmt.Errorf("reload active shard %s of task %s: %w", shard.ID, taskID, err)
		}
		if !ok {
			continue
		}
		full.Status = model.ShardStatusCanceled
		full.LastError = ""
		full.UpdatedAt = now
		finishedAt := full.UpdatedAt
		full.FinishedAt = &finishedAt
		_ = s.store.UpdateShard(full)
		stopped++
	}
	s.maybeFinalizeTask(taskID)
	return stopped, nil
}

// CleanupDeletingTasks removes task execution history only after every shard
// has reached a terminal state. Keeping the tombstone until this point lets
// late Agent stop/result events be consumed safely.
func (s *Scheduler) CleanupDeletingTasks() {
	for _, task := range store.FilteredTaskSummaries(s.store, store.TaskSummaryFilter{
		Statuses: []model.TaskStatus{model.TaskStatusDeleting},
	}) {
		snapshot, err := s.store.ShardFinalizeSnapshot(task.ID)
		if err != nil {
			s.log().Error("scheduler: reading the shard finalize snapshot failed",
				zap.String("task_id", task.ID),
				logging.Err(err))
			continue
		}
		if !snapshot.AllTerminal {
			continue
		}
		if err := s.store.DeleteShardsByTask(task.ID); err != nil {
			s.log().Error("scheduler: deleting the task execution history failed",
				zap.String("task_id", task.ID),
				logging.Err(err))
			continue
		}
		if err := s.store.DeleteInsightSnapshotsByTask(task.ID); err != nil {
			s.log().Error("scheduler: deleting the task insight snapshots failed",
				zap.String("task_id", task.ID),
				logging.Err(err))
			continue
		}
		if err := s.store.DeleteTask(task.ID); err != nil {
			s.log().Error("scheduler: deleting the task failed",
				zap.String("task_id", task.ID),
				logging.Err(err))
			continue
		}
		if s.OnTaskDeleted != nil {
			s.OnTaskDeleted(task)
		}
		s.log().Info("scheduler: deleted task after its Agent attempts reached a terminal state",
			zap.String("task_id", task.ID))
	}
}

func (s *Scheduler) stopAttemptViaAgent(ctx context.Context, shard *model.Shard, reason string) error {
	uow, leaseKey, owner, epoch := s.agentDispatchLease()
	if uow == nil || epoch == 0 {
		return fmt.Errorf("Agent dispatch is inactive because this Server is not primary")
	}
	if lookup, ok := uow.(activeStopLookup); ok {
		active, err := lookup.HasActiveStopCommand(ctx, shard.AttemptID)
		if err != nil {
			return fmt.Errorf("check existing Agent stop for attempt %s: %w", shard.AttemptID, err)
		}
		if active {
			return nil
		}
	}
	deadline := time.Now().UTC().Add(time.Minute)
	command := &agentv1.Command{
		Scope:                    agentv1.CommandScope_COMMAND_SCOPE_ATTEMPT,
		Deadline:                 timestamppb.New(deadline),
		SchedulerEpoch:           epoch,
		AssignmentSchedulerEpoch: shard.SchedulerEpoch,
		AssignmentVersion:        shard.AssignmentVersion,
		AttemptId:                shard.AttemptID,
		Action: &agentv1.Command_StopJob{StopJob: &agentv1.StopJob{
			Reason: reason,
		}},
	}
	payload, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(command)
	if err != nil {
		return err
	}
	hash := sha256.Sum256(payload)
	return uow.CreateAttemptCommand(ctx, store.CreateAttemptCommandParams{
		LeaseKey: leaseKey, LeaseOwner: owner, SchedulerEpoch: epoch,
		AssignmentSchedulerEpoch: shard.SchedulerEpoch, ShardID: shard.ID,
		AttemptID: shard.AttemptID, WorkerID: shard.WorkerID, AssignmentVersion: shard.AssignmentVersion,
		CommandID: uuid.NewString(), CommandType: "stop_job", Payload: payload, PayloadHash: hash[:],
		Deadline: &deadline, CreatedAt: time.Now().UTC(),
	})
}

// maybeFinalizeTask aggregates shard stats onto the task and marks it
// completed/failed once every shard for the task is in a terminal state.
// Idempotent: safe if two watch goroutines finalize concurrently.
func (s *Scheduler) maybeFinalizeTask(taskID string) {
	task, ok := s.store.GetTask(taskID)
	if !ok {
		return
	}
	// Streamed manifests publish shards before their producer has reached its
	// commit marker. A fast first shard must not complete the task while later
	// shards are still being listed; ManifestShards is written only at commit.
	if task.ManifestMode && task.ManifestShards == 0 && task.Status != model.TaskStatusCanceling {
		return
	}
	snapshot, err := s.store.ShardFinalizeSnapshot(taskID)
	if err != nil {
		s.log().Error("scheduler: reading the shard finalize snapshot failed",
			zap.String("task_id", taskID),
			logging.Err(err))
		return
	}
	if !snapshot.AllTerminal {
		return // still work in flight
	}
	if snapshot.ShardCount == 0 {
		// A stop issued before scanning/dispatch created any Agent work is
		// already definitive; there is no remote side effect to confirm.
		if task.Status == model.TaskStatusCanceling {
			task.Status = model.TaskStatusCanceled
			task.LastError = ""
			task.UpdatedAt = time.Now()
			_ = s.store.UpdateTaskStatus(task.ID, task.Status, "", task.UpdatedAt)
			// This task never produced shards, so no per-attempt line will ever
			// describe it; the terminal log below is its only record.
			s.logFinalizedTask(task, task.UpdatedAt.Sub(TaskRunStartedAt(task)))
			if s.OnTaskUpdate != nil {
				s.OnTaskUpdate(task)
			}
		}
		return
	}
	bytesDone, filesDone := snapshot.BytesDone, snapshot.FilesDone
	anyFailed := snapshot.FailedShards > 0
	anyCanceled := snapshot.AnyCanceled
	failedShards := snapshot.FailedShards
	interruptedShards := snapshot.InterruptedShards
	firstFailure := ""
	// The snapshot latches the lowest-id failed/interrupted shard that carried
	// a usable reason; an interrupted shard often has an empty LastError, and
	// latching onto it would degrade the task-level message to the generic
	// fallback the way a blind first-shard pick would.
	if snapshot.FirstFailureFound {
		firstFailure = shardFailureReasonFields(snapshot.FirstFailureLastErr, snapshot.FirstFailureUserMsg, snapshot.FirstFailureTechMsg)
	}
	// Once a task reaches a terminal state it must never be re-finalized. When a
	// multi-shard task is canceled, its shards settle into a mix of terminal
	// states (canceled, interrupted/failed from the abort, or succeeded if they
	// won the race) and each arrival re-invokes maybeFinalizeTask. Without this
	// guard the task status would flip between canceled/failed/completed as the
	// aggregate changes. Terminal is authoritative: the first finalize wins.
	if task.Status == model.TaskStatusCanceled || task.Status == model.TaskStatusDeleting ||
		task.Status == model.TaskStatusCompleted || task.Status == model.TaskStatusFailed {
		return
	}
	task.BytesDone = bytesDone
	task.FilesDone = filesDone
	runEnd := time.Now()
	task.AvgSpeed = ComputeTaskAvgSpeed(bytesDone, TaskRunStartedAt(task), runEnd)
	if task.Status == model.TaskStatusCanceling && anyCanceled {
		// The user asked to cancel and at least one shard was actually canceled,
		// so the cancellation took effect. Shards that landed on interrupted/
		// failed are the normal side-effect of aborting in-flight transfers, not
		// a task failure — the task is canceled. (A canceling task with no
		// canceled shard at all falls through: those shards failed on their own.)
		task.Status = model.TaskStatusCanceled
		task.LastError = ""
	} else if anyFailed {
		task.Status = model.TaskStatusFailed
		task.LastError = firstFailure
		if task.LastError == "" {
			// No shard carried a usable reason. Distinguish the all-interrupted
			// case (the Agent vanished mid-run: worker offline, restart or a
			// lost stream) from a plain execution failure so the UI never shows
			// an empty "未记录失败原因".
			if interruptedShards == failedShards {
				task.LastError = "分片执行被中断（工作节点离线或重启）"
			} else {
				task.LastError = "分片执行失败"
			}
		}
		if failedShards > 1 {
			task.LastError += fmt.Sprintf("\n共 %d 个分片失败，请查看分片详情", failedShards)
		}
	} else {
		task.Status = model.TaskStatusCompleted
		task.LastError = ""
	}
	task.UpdatedAt = runEnd

	// Publish a completed insight task only after its complete, idempotent
	// snapshot batch is durable. Failed and interrupted runs produce no history.
	if task.TaskType == model.TaskTypeInsight && !anyFailed {
		runAt := TaskRunStartedAt(task)
		createdAt := time.Now()
		// Snapshot rows need only path_prefix and the transfer totals; the
		// summary query replaces paths/dirs with '[]' so a multi-million-path
		// manifest is not decoded again just to publish insight history.
		// A read failure must not be published as an empty run: an incomplete
		// snapshot set would persist a run with zero directories and no way to
		// regenerate it. Leave the task un-finalized so the sweep retries.
		shards, _, readErr := s.store.ListShardSummariesByTaskPage(task.ID, 0, 0, nil, "", "")
		if readErr != nil {
			s.log().Error("scheduler: reading shards for the insight snapshot failed",
				zap.String("task_id", task.ID),
				logging.Err(readErr))
			return
		}
		snapshots := make([]*model.InsightSnapshot, 0, len(shards))
		for _, sh := range shards {
			snapshots = append(snapshots, &model.InsightSnapshot{
				ID:         fmt.Sprintf("snapshot_%d_%s", runAt.UnixNano(), sh.ID),
				TaskID:     task.ID,
				ShardID:    sh.ID,
				PathPrefix: sh.PathPrefix,
				BytesDone:  sh.BytesDonePrev + sh.BytesDone,
				FilesDone:  sh.FilesDonePrev + sh.FilesDone,
				RunAt:      runAt,
				CreatedAt:  createdAt,
			})
		}
		if err := s.store.CreateInsightSnapshots(snapshots); err != nil {
			s.log().Error("scheduler: persisting insight snapshots failed",
				zap.String("task_id", task.ID),
				logging.Err(err))
			task.Status = model.TaskStatusFailed
			task.LastError = fmt.Sprintf("保存洞察结果失败: %v", err)
		}
	}

	// Force the denormalized shard counters to match the terminal shards now
	// rather than waiting for the 30s background reconcile. Fast tasks (e.g.
	// insight size jobs that finish in milliseconds) otherwise finalize with
	// shards_done still at its scan-time zero, so the detail page shows a stale
	// "0/N" until the next sweep.
	//
	// Reconcile BEFORE writing the terminal status: every shard is terminal
	// here, so the aggregate is already final. A reader that observes the
	// terminal status (API poll, SSE, monitoring hooks) must also observe the
	// final shard counters; reconciling afterwards left a window where the
	// task was completed but shard_files_done/shard_bytes_done were stale.
	// Reconcile reads only the shards table and never touches status, so the
	// order has no other effect.
	if err := s.store.ReconcileTaskShardCounters(task.ID); err != nil {
		s.log().Error("scheduler: reconciling the task shard counters failed",
			zap.String("task_id", task.ID),
			logging.Err(err))
	}
	// Persist via FinalizeTaskResult, never a full UpdateTask: finalize owns
	// only the run-result columns, and a full write of this possibly-stale
	// struct could clobber columns other writers own (e.g. manifest info a
	// concurrent import just filled in). See the Store interface comment.
	if err := s.store.FinalizeTaskResult(task.ID, task.Status, task.LastError,
		task.BytesDone, task.FilesDone, task.AvgSpeed, task.UpdatedAt); err != nil {
		// The task is still live in storage. Announcing a terminal state here
		// would make the very log line operators grep for a lie; leave it to the
		// next settle tick, which re-runs this finalize.
		s.log().Error("scheduler: persisting the task terminal result failed",
			zap.String("task_id", task.ID),
			zap.String("intended_status", string(task.Status)),
			logging.Err(err))
		return
	}
	// Refresh the broadcast copy after both writes so it carries the reconciled
	// counters and FinalizeTaskResult's progress_pct=100 for completed tasks.
	if fresh, ok := s.store.GetTask(task.ID); ok {
		task.ShardsTotal, task.ShardsDone = fresh.ShardsTotal, fresh.ShardsDone
		task.ShardsRunning, task.ShardsFailed = fresh.ShardsRunning, fresh.ShardsFailed
		task.ShardBytesDone, task.ShardFilesDone = fresh.ShardBytesDone, fresh.ShardFilesDone
		task.ProgressPct, task.ProgressEpoch = fresh.ProgressPct, fresh.ProgressEpoch
	}
	// A task reaching a terminal state is the one line an operator greps for
	// after a failed run; without it the outcome exists only in the tasks row.
	// Logged after the counter refresh above so the summary matches what the
	// UI now shows rather than the pre-reconcile snapshot.
	s.logFinalizedTask(task, runEnd.Sub(TaskRunStartedAt(task)))
	if s.OnTaskUpdate != nil {
		s.OnTaskUpdate(task)
	}
}

// shardFailureReasonFields composes the best human-readable failure reason from
// already-extracted shard columns (finalize reads them from the
// ShardFinalizeSnapshot aggregate, not the full rows). The structured
// user_message wins over shards.last_error, which only stores the Agent's
// generic summary for unrecognized errors; composing it with technical_message
// keeps the real cause. Both sources can legitimately be empty — an interrupted
// attempt whose Agent vanished never reports an error — in which case the
// caller falls back to a generic message.
func shardFailureReasonFields(lastError, user, technical string) string {
	lastError = strings.TrimSpace(lastError)
	user = strings.TrimSpace(user)
	// The scheduler can overwrite LastError with its own reason without
	// touching ErrorDetail; only attach technical_message when both describe
	// the same failure.
	if lastError != "" && user != "" && lastError != user {
		return errtext.Redact(lastError)
	}
	if user == "" {
		user = lastError
	}
	return errtext.Compose(user, technical)
}

// logFinalizedTask records one terminal task aggregated by maybeFinalizeTask:
// the normal all-shards-terminal exit and the no-shards cancellation above.
// Task statuses written directly by the API layer (a failed manifest import,
// an empty diff precheck, a replaced import) do not pass through finalize and
// keep their own logging. task.LastError is redacted like any other error:
// most paths build it with shardFailureReasonFields/errtext.Compose, but some
// assign raw error text.
func (s *Scheduler) logFinalizedTask(task *model.Task, elapsed time.Duration) {
	fields := []zap.Field{
		zap.String("task_id", task.ID),
		zap.String("task_name", task.Name),
		zap.String("task_type", string(task.TaskType)),
		zap.String("status", string(task.Status)),
		zap.Int("shards_total", task.ShardsTotal),
		zap.Int("shards_done", task.ShardsDone),
		zap.Int("shards_failed", task.ShardsFailed),
		zap.Int64("bytes_done", task.BytesDone),
		zap.Int64("files_done", task.FilesDone),
		zap.Duration("elapsed", elapsed),
		logging.OptString("last_error", errtext.Redact(task.LastError)),
	}
	if task.Status == model.TaskStatusFailed {
		s.log().Error("scheduler: task finalized as failed", fields...)
		return
	}
	s.log().Info("scheduler: task finalized", fields...)
}

// HandleAgentAttemptUpdate applies task-level retry/finalization after the
// Agent event transaction has committed. Attempt/shard state and capacity are
// already authoritative in PostgreSQL when this method runs.
func (s *Scheduler) HandleAgentAttemptUpdate(result store.AcceptDurableEventResult) {
	if result.ShardID == "" || result.TaskID == "" || !terminalAttemptState(result.AttemptState) {
		return
	}
	shard, ok := s.store.GetShard(result.ShardID)
	if !ok || (result.AttemptID != "" && result.AttemptID != shard.AttemptID) {
		return
	}
	task, ok := s.store.GetTask(result.TaskID)
	if !ok {
		return
	}
	switch shard.Status {
	case model.ShardStatusSucceeded, model.ShardStatusCanceled:
		s.maybeFinalizeTask(task.ID)
	case model.ShardStatusFailed, model.ShardStatusInterrupted:
		switch {
		case result.RetryDecided || task.Status == model.TaskStatusCanceling || task.Status == model.TaskStatusCanceled || task.Status == model.TaskStatusDeleting:
			// The store already applied the retry policy (independent-RCD
			// path) or the task is stopping, so failOrRetryShard never runs
			// and nothing else would log this failure.
			s.logCommittedAttemptOutcome(task, shard, result)
			s.maybeFinalizeTask(task.ID)
		case task.ManifestState == model.ManifestStateReverted:
			s.logCommittedAttemptOutcome(task, shard, result)
			s.cancelStoppedShard(task, shard)
		default:
			s.failOrRetryShard(task, shard, shard.LastError)
		}
	default:
		if result.RetryDecided && shard.Status == model.ShardStatusPending {
			s.logCommittedAttemptOutcome(task, shard, result)
			_ = s.store.ReconcileTaskShardCounters(task.ID)
		} else if s.OnTaskUpdate != nil {
			s.OnTaskUpdate(task)
		}
	}
	s.notifyWorkerUpdate(result.WorkerID)
	// A terminal attempt released worker capacity; wake the dispatcher so a
	// queued shard fills the freed slot without waiting for the safety-net tick.
	s.Notify()
}

// attemptFailureFields are the fields that identify a failed shard attempt.
// Both failure paths log them: failOrRetryShard (the scheduler owns the retry
// decision) and logCommittedAttemptOutcome (the store already decided it, in
// the independent-RCD terminal transaction). shard.ErrorDetail carries the
// Agent's real cause; shards.last_error alone is the generic user summary
// ("工作节点操作失败。") for any error the Agent did not recognize.
//
// Every error-derived string is passed through errtext.Redact, exactly like
// logging.Err: error text reaches here from the Agent (rclone's
// technical_message most of all) and can embed signed URLs or inline
// credentials. Redaction belongs at the log boundary; the stored
// last_error_detail is deliberately not redacted, so the UI and API keep the
// original, and re-redacting here is idempotent.
func attemptFailureFields(task *model.Task, shard *model.Shard, workerID, attemptID string) []zap.Field {
	fields := []zap.Field{
		zap.String("task_id", task.ID),
		zap.String("shard_id", shard.ID),
		zap.String("path_prefix", shard.PathPrefix),
		zap.String("worker_id", workerID),
		zap.String("attempt_id", attemptID),
		zap.Int("retries", shard.Retries),
		logging.OptString("last_error", errtext.Redact(shard.LastError)),
	}
	if user, _ := shard.ErrorDetail["user_message"].(string); user != "" {
		fields = append(fields, zap.String("user_message", errtext.Redact(user)))
	}
	if technical, _ := shard.ErrorDetail["technical_message"].(string); technical != "" {
		fields = append(fields, zap.String("technical_message", errtext.Redact(technical)))
	}
	if code, _ := shard.ErrorDetail["code"].(string); code != "" {
		fields = append(fields, zap.String("error_code", errtext.Redact(code)))
	}
	return fields
}

// logCommittedAttemptOutcome records a terminal Agent attempt whose
// retry/finalize decision was already committed by the store. The
// independent-RCD terminal transaction sets RetryDecided, so
// HandleAgentAttemptUpdate skips failOrRetryShard — which is otherwise the
// only place a shard failure is logged. Without this line the failure exists
// only in shard_events, shards.last_error and shard_attempts.error_detail,
// where the Server log gives an operator nothing to go on (see the 2026-12-07
// incident: 168 attempts failed with "is a file not a directory" and the log
// was silent).
func (s *Scheduler) logCommittedAttemptOutcome(task *model.Task, shard *model.Shard, result store.AcceptDurableEventResult) {
	fields := attemptFailureFields(task, shard, result.WorkerID, result.AttemptID)
	fields = append(fields,
		zap.String("task_name", task.Name),
		zap.String("task_type", string(task.TaskType)),
		zap.String("attempt_state", string(result.AttemptState)),
		zap.String("shard_status", string(shard.Status)),
		zap.Int("max_retries", s.maxRetries),
	)
	switch {
	case task.Status == model.TaskStatusCanceling || task.Status == model.TaskStatusCanceled || task.Status == model.TaskStatusDeleting:
		// Interrupted shards while the user is stopping the task are the normal
		// side effect of the abort, not an incident; keep them out of error.
		s.log().Info("scheduler: Agent attempt ended while task is stopping", fields...)
	case shard.Status == model.ShardStatusFailed || shard.Status == model.ShardStatusInterrupted:
		s.log().Error("scheduler: Agent attempt failed; shard terminal", fields...)
	default:
		s.log().Warn("scheduler: Agent attempt failed; shard requeued", fields...)
	}
}

func terminalAttemptState(state agentcontract.ServerAttemptState) bool {
	return state == agentcontract.ServerAttemptSucceeded || state == agentcontract.ServerAttemptFailed ||
		state == agentcontract.ServerAttemptCanceled || state == agentcontract.ServerAttemptInterrupted
}

// RunBackground starts primary-owned pending dispatch and shard-count
// reconciliation. Agent streams and durable snapshots own liveness and attempt
// recovery; the Server never probes rclone or reattaches RC jobs.
func (s *Scheduler) RunBackground(ctx context.Context) {
	go s.runPendingDispatcher(ctx)
	go s.runWakeSubscriber(ctx)
	go s.runUnknownShardRecovery(ctx)
	go s.runShardCountSync(ctx)
}

// pendingSafetyNetInterval bounds how long a dispatchable shard can sit if every
// wake signal is lost (dropped pub/sub message, Redis down, a missed Notify).
// It is a backstop, not the primary path: in-process events (capacity release,
// task→Running) and the cross-replica wake channel drive dispatch at
// microsecond/sub-second latency. Kept long so idle replicas don't poll the DB.
const pendingSafetyNetInterval = 30 * time.Second

const (
	freeSlotsUncapped      = 1 << 20
	pendingFetchOversample = 4
	pendingFetchCeiling    = 1024
)

// runPendingDispatcher drains ShardStatusPending rows and hands each to Dispatch.
// It runs only on the primary Lease holder; assignment and command creation fence
// the lease and reserve capacity atomically in the database. It drains on an
// explicit wake (s.wake) and on a sparse safety-net tick.
func (s *Scheduler) runPendingDispatcher(ctx context.Context) {
	ticker := time.NewTicker(pendingSafetyNetInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.wake:
			s.drainPending(ctx)
		case <-ticker.C:
			s.drainPending(ctx)
		}
	}
}

// runWakeSubscriber relays cross-replica wake signals: a retry/re-scan HTTP
// request can land on a standby, which publishes to schedulerWakeChannel so the
// primary (the only replica running the dispatcher) drains promptly instead of
// waiting for the safety-net tick. No-op without Redis (single-instance mode
// already wakes in-process). Mirrors EventHub.subscribeRedis.
func (s *Scheduler) runWakeSubscriber(ctx context.Context) {
	if s.rdb == nil {
		return
	}
	pubsub := s.rdb.Subscribe(ctx, schedulerWakeChannel)
	defer pubsub.Close()
	ch := pubsub.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-ch:
			if !ok {
				return
			}
			s.Notify()
		}
	}
}

func (s *Scheduler) shardHasDedicatedPool(shard *model.Shard, getTask func(string) (*model.Task, bool), members map[string]string) bool {
	task, ok := getTask(shard.TaskID)
	if !ok {
		return false
	}
	pool := homePoolFrom(task, members)
	return pool != "" && pool != model.DefaultPool
}

func (s *Scheduler) drainPending(ctx context.Context) {
	free := s.freeSlots()
	if free <= 0 {
		return
	}
	limit := free * pendingFetchOversample
	if free >= freeSlotsUncapped || limit <= 0 || limit > pendingFetchCeiling {
		limit = pendingFetchCeiling
	}
	pending := s.store.ListPendingShards(limit)
	members := s.loadPoolMemberships()
	s.mu.Lock()
	s.roundPoolMemberships = members
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.roundPoolMemberships = nil
		s.mu.Unlock()
	}()
	tasks := make(map[string]*model.Task)
	getTask := func(id string) (*model.Task, bool) {
		if task, ok := tasks[id]; ok {
			return task, task != nil
		}
		task, ok := s.store.GetTask(id)
		if !ok {
			task = nil
		}
		tasks[id] = task
		return task, ok
	}
	if len(members) > 0 {
		// Dedicated-pool shards go first so that, when their own pool is full,
		// they take free default-pool slots ahead of default-pool users.
		sort.SliceStable(pending, func(i, j int) bool {
			return s.shardHasDedicatedPool(pending[i], getTask, members) &&
				!s.shardHasDedicatedPool(pending[j], getTask, members)
		})
	}
	remaining := free
	for _, shard := range pending {
		// Reuse the sort's copy once per task; later shards re-read so a mid-round cancel is seen.
		task, ok := tasks[shard.TaskID]
		if ok {
			delete(tasks, shard.TaskID)
			ok = task != nil
		} else {
			task, ok = s.store.GetTask(shard.TaskID)
		}
		if !ok {
			continue
		}
		if task.Status == model.TaskStatusCanceling || task.Status == model.TaskStatusCanceled || task.Status == model.TaskStatusDeleting {
			// Never dispatch new work for a stopped task; clean the shard
			// up so it does not sit in pending forever.
			shard.Status = model.ShardStatusCanceled
			shard.LastError = ""
			shard.UpdatedAt = time.Now()
			finishedAt := shard.UpdatedAt
			shard.FinishedAt = &finishedAt
			_ = s.store.UpdateShard(shard)
			continue
		}
		if task.Status != model.TaskStatusRunning {
			// Shards may be created incrementally while a manifest is importing.
			// The task transition is the commit point that exposes them.
			continue
		}
		// Skip tasks with scheduled_start_at that haven't reached their start time yet
		if task.ScheduledStartAt != nil && time.Now().Before(*task.ScheduledStartAt) {
			continue
		}
		if remaining <= 0 {
			break
		}
		if err := s.Dispatch(ctx, task, shard); err != nil {
			if errors.Is(err, store.ErrCommandPayloadRejected) {
				s.failUnpersistableShard(task, shard, err)
				continue
			}
			s.logDispatchWait(task, shard, err)
			// Leave in pending and try the next shard: a shard that cannot be
			// placed right now (e.g. its assigned worker went offline and no
			// other worker is eligible) must not block unrelated shards behind
			// it in the queue. Surface the reason on the shard so the UI shows
			// why it is stuck instead of a silent pending. Only write when the
			// message changes, so we don't churn the row every 3s tick.
			msg := "等待调度：" + err.Error()
			if shard.LastError != msg {
				// Conditional update: only if shard is still pending. Avoids
				// racing with Agent updates that may have changed the status.
				_, _ = s.store.UpdateShardErrorIfPending(shard.ID, msg, time.Now())
			}
			continue
		}
		// dispatchViaAgent persists the assignment, command and reservation in
		// one transaction, so this local budget may advance only on success.
		remaining--
	}
}

// failUnpersistableShard closes a shard whose Agent command payload the
// database can never store (a data exception). Retrying the dispatch produces
// the identical error on every tick, so the shard fails with the cause and the
// task finalizes through the normal aggregation path. Other shards of the same
// task keep running: only this payload is invalid.
func (s *Scheduler) failUnpersistableShard(task *model.Task, shard *model.Shard, cause error) {
	failed, err := s.store.FailShardIfPending(shard.ID, "分片无法派发："+cause.Error(), time.Now())
	if err != nil {
		s.log().Error("scheduler: failing an unpersistable shard failed",
			zap.String("task_id", task.ID),
			zap.String("shard_id", shard.ID),
			logging.Err(err))
		return
	}
	if !failed {
		// A concurrent cancel, revert or newer assignment already moved the
		// shard; failing it here would resurrect a terminal state. This is the
		// only path that explains why the error log below is absent, so leave
		// the winning state in the record.
		status := "gone"
		if current, ok := s.store.GetShard(shard.ID); ok && current != nil {
			status = string(current.Status)
		}
		s.log().Debug("scheduler: unpersistable shard was already moved by another transition; leaving it alone",
			zap.String("task_id", task.ID),
			zap.String("shard_id", shard.ID),
			zap.String("status", status),
			logging.Err(cause))
		return
	}
	s.log().Error("scheduler: shard payload can never be persisted; failing the shard instead of retrying",
		zap.String("task_id", task.ID),
		zap.String("shard_id", shard.ID),
		logging.Err(cause))
	s.maybeFinalizeTask(task.ID)
}

const unknownShardRecoveryInterval = 10 * time.Second

// stoppedUnknownShardGrace gives a disconnected Worker time to reconnect and
// consume the queued stop command before a canceling/canceled/deleting task's
// unknown shard is assumed to have ended. The shard became unknown because the
// connection dropped, not because the Agent-side job stopped; finalizing it
// earlier can delete the stop command (together with a deleting task) while
// rclone is still writing. It is a var so tests can shorten it.
var stoppedUnknownShardGrace = 5 * time.Minute

// unknownShardRetryGrace lets a disconnected Worker reconnect and reclaim its
// still-running job before the scheduler abandons the attempt and requeues the
// shard. The Agent keeps rclone running across a stream loss, so retrying
// sooner turns every transient disconnect into a duplicate copy: the old job
// keeps writing while a second assignment starts the same work.
var unknownShardRetryGrace = 5 * time.Minute

// runUnknownShardRecovery periodically checks for shards in "unknown" state
// (worker disconnected) and retries or fails them based on retry limits.
func (s *Scheduler) runUnknownShardRecovery(ctx context.Context) {
	ticker := time.NewTicker(unknownShardRecoveryInterval)
	defer ticker.Stop()
	var stopAfterID string
	var after store.StartExpiryCursor
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			stopAfterID = s.recoverIndependentShardStops(ctx, stopAfterID)
			if expirer, ok := s.store.(interface {
				ExpireUnsentIndependentStarts(context.Context, time.Time) (int, error)
			}); ok {
				count, err := expirer.ExpireUnsentIndependentStarts(ctx, now)
				if err != nil {
					s.log().Warn("scheduler: expire unsent independent rcd starts", logging.Err(err))
				}
				if count > 0 {
					s.Notify()
				}
			}
			after = s.expireUnsentShardStarts(ctx, now, after)
			if ctx.Err() != nil {
				return
			}
			s.recoverUnknownShards()
		}
	}
}

func (s *Scheduler) expireUnsentShardStarts(ctx context.Context, now time.Time, after store.StartExpiryCursor) store.StartExpiryCursor {
	expirer, ok := s.store.(interface {
		ExpireUnsentShardStarts(context.Context, time.Time, store.StartExpiryCursor) ([]store.FailUndeliverableCommandResult, store.StartExpiryCursor, error)
	})
	if !ok {
		return after
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	updates, next, err := expirer.ExpireUnsentShardStarts(ctx, now, after)
	if err != nil {
		s.log().Warn("scheduler: expire unsent shard starts", logging.Err(err))
	}
	// Retry decisions and capacity are already committed. Leave task counters
	// and finalization to syncWorkerShardCounts so recovery does no more SQL.
	for _, update := range updates {
		s.notifyWorkerUpdate(update.WorkerID)
		s.log().Info("scheduler: expired undelivered start",
			zap.String("task_id", update.TaskID), zap.String("shard_id", update.ShardID),
			zap.String("worker_id", update.WorkerID), zap.String("attempt_id", update.AttemptID),
			zap.String("attempt_state", string(update.AttemptState)))
	}
	if len(updates) > 0 {
		s.Notify()
	}
	return next
}

func (s *Scheduler) recoverIndependentShardStops(ctx context.Context, afterID string) string {
	const batch = 100
	uow, _, _, epoch := s.agentDispatchLease()
	finder, ok := uow.(interface {
		ListIndependentShardStops(context.Context, string, int) ([]*model.Shard, error)
	})
	if !ok || epoch == 0 {
		return ""
	}
	shards, err := finder.ListIndependentShardStops(ctx, afterID, batch)
	if err != nil {
		s.log().Warn("scheduler: list independent rcd stops to recover", logging.Err(err))
		return afterID
	}
	for _, shard := range shards {
		if err := s.stopAttemptViaAgent(ctx, shard, "task cancellation recovered by scheduler"); err != nil {
			if errors.Is(err, store.ErrLeaseLost) || errors.Is(err, store.ErrStaleSchedulerEpoch) || ctx.Err() != nil {
				return ""
			}
			s.log().Warn("scheduler: recover stop for shard", zap.String("shard_id", shard.ID), logging.Err(err))
		}
	}
	if len(shards) == batch {
		return shards[len(shards)-1].ID
	}
	return ""
}

func (s *Scheduler) cancelStoppedTaskPendingShards() {
	taskIDs, err := s.store.CancelPendingShardsOfStoppedTasks(time.Now())
	if err != nil {
		s.log().Error("scheduler: canceling orphaned pending shards of stopped tasks failed", logging.Err(err))
		return
	}
	if len(taskIDs) == 0 {
		return
	}
	for _, taskID := range taskIDs {
		s.maybeFinalizeTask(taskID)
	}
	s.log().Info("scheduler: canceled orphaned pending shards for stopped tasks",
		zap.Int("tasks", len(taskIDs)))
}

func (s *Scheduler) recoverUnknownShards() {
	s.cancelStoppedTaskPendingShards()
	const batch = 100
	s.unknownMu.Lock()
	unknown := s.store.ListUnknownShardsAfter(s.unknownAfter, s.unknownAfterID, batch)
	if len(unknown) == batch {
		last := unknown[len(unknown)-1]
		s.unknownAfter, s.unknownAfterID = last.UpdatedAt, last.ID
	} else {
		s.unknownAfter, s.unknownAfterID = time.Time{}, ""
	}
	s.unknownMu.Unlock()
	if len(unknown) == 0 {
		return
	}
	s.log().Warn("scheduler: recovering unknown shards", zap.Int("shards", len(unknown)))
	for _, shard := range unknown {
		task, ok := s.store.GetTask(shard.TaskID)
		if !ok {
			continue
		}
		if task.Status == model.TaskStatusCanceling || task.Status == model.TaskStatusCanceled || task.Status == model.TaskStatusDeleting {
			// Unknown means the 工作节点已断开, not that its job stopped.
			// Give it a grace period to reconnect and receive the queued stop
			// command before assuming the shard ended: deleting a task also
			// deletes those commands, which would leave rclone running.
			if time.Since(shard.UpdatedAt) < stoppedUnknownShardGrace {
				continue
			}
			before := *shard
			shard.Status = model.ShardStatusCanceled
			shard.LastError = ""
			shard.UpdatedAt = time.Now()
			finishedAt := shard.UpdatedAt
			shard.FinishedAt = &finishedAt
			if !s.retireShard(&before, shard) {
				continue
			}
			s.maybeFinalizeTask(task.ID)
			continue
		}
		// The Worker may only have lost its control stream; its rclone job
		// keeps running. Wait for a reconnect to reclaim the shard before
		// abandoning the attempt and dispatching the same work again.
		if time.Since(shard.UpdatedAt) < unknownShardRetryGrace {
			continue
		}
		s.failOrRetryShard(task, shard, shard.LastError)
	}
}

// runShardCountSync periodically refreshes worker.ActiveShards from the
// real shard table so that pickWorker’s least-connections calculation
// uses accurate data even after control-plane restarts or crashes.
func (s *Scheduler) runShardCountSync(ctx context.Context) {
	ticker := time.NewTicker(backgroundInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.syncWorkerShardCounts()
		}
	}
}

func (s *Scheduler) syncWorkerShardCounts() {
	s.pruneDispatchWaitLogs(time.Now())
	// Sweep shard rows whose owning task is gone (deleted before cascading
	// deletes existed, or removed directly in the DB). Cheap on an empty set.
	if removed, err := s.store.DeleteOrphanShards(); err != nil {
		s.log().Error("scheduler: deleting orphan shards failed", logging.Err(err))
	} else if removed > 0 {
		s.log().Info("scheduler: swept orphan shards with no owning task", zap.Int("shards", removed))
	}
	for _, w := range s.store.ListWorkers() {
		count, err := s.store.CountActiveShardsByWorker(w.ID)
		if err != nil {
			s.log().Error("scheduler: counting active shards for worker failed",
				zap.String("worker_id", w.ID),
				logging.Err(err))
			continue
		}
		if w.ActiveShards != count {
			// Authoritative correction of drift; dedicated writer since
			// UpdateWorker no longer touches active_shards.
			if changed, err := s.store.SetWorkerActiveShardsIfCurrent(w.ID, w.Revision, count); err != nil {
				s.log().Error("scheduler: syncing the worker active shard count failed",
					zap.String("worker_id", w.ID),
					logging.Err(err))
			} else if changed {
				s.notifyWorkerUpdate(w.ID)
			}
		}
	}
	// Finalize any task stuck in running whose shards all reached a
	// terminal state but whose watcher goroutine died before it could
	// call maybeFinalizeTask (e.g. control-plane restart mid-flight).
	// maybeFinalizeTask is idempotent: it skips tasks with non-terminal
	// or zero shards, so calling it here for every running task is safe.
	for _, task := range store.FilteredTaskSummaries(s.store, store.TaskSummaryFilter{
		Statuses: []model.TaskStatus{
			model.TaskStatusPending, model.TaskStatusImporting, model.TaskStatusRunning,
			model.TaskStatusCanceling, model.TaskStatusDeleting,
		},
	}) {
		// The store filters terminal tasks in SQL; only non-terminal tasks can
		// still gain shards or completion state.
		if err := s.store.ReconcileTaskShardCounters(task.ID); err != nil {
			s.log().Error("scheduler: reconciling the task shard counters failed",
				zap.String("task_id", task.ID),
				logging.Err(err))
		}
		if task.Status == model.TaskStatusRunning || task.Status == model.TaskStatusCanceling || task.Status == model.TaskStatusDeleting {
			s.maybeFinalizeTask(task.ID)
		}
	}
	s.CleanupDeletingTasks()
}

// taskMinAge returns the rclone --min-age filter for a task. When
// MinAgeDays is set it takes precedence and is evaluated relative to
// the current time at each dispatch (correct for recurring cron tasks).
// Falls back to the legacy MinAgeDate. Returns "" when neither applies.
func taskMinAge(task *model.Task) string {
	if task.MinAgeDays > 0 {
		return fmt.Sprintf("%dd", task.MinAgeDays)
	}
	if task.MinAgeDate == nil {
		return ""
	}
	d := time.Since(*task.MinAgeDate)
	if d <= 0 {
		return ""
	}
	secs := math.Round(d.Seconds())
	return fmt.Sprintf("%.0fs", secs)
}
