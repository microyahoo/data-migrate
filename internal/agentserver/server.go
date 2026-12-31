// Package agentserver owns primary-only Agent gRPC sessions. It persists all
// durable messages through AgentUnitOfWork and keeps only live stream routing
// in memory.
package agentserver

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	resourceStore "github.com/microyahoo/dataflux/internal/resource"
	"github.com/microyahoo/dataflux/internal/store"
)

const ProtocolVersion uint32 = 1

type Server struct {
	agentv1.UnimplementedAgentControlServiceServer

	lg         *zap.Logger // injected process logger (etcd-style); see WithLogger
	uow        store.AgentUnitOfWork
	store      store.Store
	epoch      atomic.Uint64
	leaseMu    sync.RWMutex
	leaseKey   string
	leaseOwner string

	registration      [256]sync.Mutex
	mu                sync.Mutex
	sessions          map[string]*session
	logMu             sync.Mutex
	logQueries        map[string]*logQueryWaiter
	logQueryByKey     map[string]string
	logActiveByWorker map[string]int
	logLastByWorker   map[string]time.Time
	statMu            sync.Mutex
	statQueries       map[string]*statQueryWaiter
	statQueryByKey    map[string]string

	staleLogMu sync.Mutex
	staleLogs  map[string]*staleEventLogState

	OnAttemptUpdate        func(store.AcceptDurableEventResult)
	OnManifestShardWritten func(*agentv1.ManifestShardWritten)
	// OnAttrsProgress receives best-effort progress for an export attribute pass.
	// Best effort on purpose: see AttrsProgress in agent.proto.
	OnAttrsProgress func(*agentv1.AttrsProgress)
	// manifestUploads serves FetchManifest; nil rejects every fetch.
	manifestUploads   ManifestUploadReader
	OnWorkerConnected func(*model.Worker)
	// OnWorkerDisconnected, if set, is called after a worker's persisted
	// connection state is marked disconnected, including by the liveness
	// sweep. The API layer uses it to broadcast worker_updated SSE events.
	OnWorkerDisconnected func(*model.Worker)
	// OnWorkerChanged, if set, is called with the worker ID after a durable
	// event, snapshot or heartbeat committed a visible change to the worker
	// row (config versions, capacity, health or scheduling state).
	OnWorkerChanged func(workerID string)
	// OnMountCheckRetry, if set, is called from the heartbeat path when a
	// connected worker still carries a stale local mount check error. The
	// API layer re-enqueues the async mount query so the error heals once
	// the Agent command channel recovers, instead of sticking until the
	// next reconnect.
	OnMountCheckRetry func(*model.Worker)
	// RegionKnown decides whether a region code reported by an Agent is a
	// known, schedulable region (built-in or operator-defined). Workers whose
	// region is empty or unknown stay connected for observability but are
	// forced unschedulable with an explicit reason. Nil accepts any region.
	RegionKnown func(string) bool
	resources   *resourceStore.Store
	// maxEnvelopeBytes is the Agent control-plane message limit; zero uses
	// DefaultMaxEnvelopeBytes. See MaxEnvelopeBytes.
	maxEnvelopeBytes int
}

// Scheduling reasons persisted on workers whose region cannot be scheduled.
const (
	// schedulingReasonMissingRegion marks a WorkerHello without a region — an
	// Agent older than region reporting, or one started with an empty value.
	schedulingReasonMissingRegion = "missing_region"
	// schedulingReasonUnknownRegion marks a WorkerHello whose region code is
	// not a known region on this Server.
	schedulingReasonUnknownRegion = "unknown_region"
	// schedulingReasonProtocolIncompatible marks an Agent that lacks one of
	// the P0 capabilities required to execute work.
	schedulingReasonProtocolIncompatible = "protocol_incompatible"
)

// Only unresolved regions can become valid without a new WorkerHello.
// Avoid a region lookup on ordinary heartbeats.
func (s *Server) serverForcedUnhealthy(worker *model.Worker) bool {
	switch worker.HealthReason {
	case schedulingReasonUnknownRegion:
		return worker.Region == "" || s.RegionKnown == nil || !s.RegionKnown(worker.Region)
	case schedulingReasonMissingRegion, schedulingReasonProtocolIncompatible:
		return true
	default:
		return false
	}
}

// peerIPFromContext extracts the pod/container IP from the gRPC connection
// that delivered the request. It returns an empty string for non-TCP
// transports (e.g. in-process bufconn tests) or when no peer is attached.
func peerIPFromContext(ctx context.Context) string {
	p, ok := peer.FromContext(ctx)
	if !ok || p == nil || p.Addr == nil {
		return ""
	}
	if tcp, ok := p.Addr.(*net.TCPAddr); ok {
		return tcp.IP.String()
	}
	host, _, err := net.SplitHostPort(p.Addr.String())
	if err != nil {
		return ""
	}
	return host
}

var requiredP0Capabilities = []string{
	"start_copy", "start_size", "list", "list_top_level", "copy_file",
	"read_file", "get_job_status", "get_progress", "ping", "update_remote_config",
	"stop_job", "request_snapshot", "durable_events", "paged_results",
	"result_stream",
}

// Optional capabilities are negotiated, never required: an Agent without one
// still connects and serves every other command. stat_local is optional on
// purpose — making it P0 would mark every pre-upgrade Agent unhealthy during a
// rolling upgrade, and the Server can route the probe through rclone's
// transient stat_query when the Agent supports stat_transient. There is no
// durable stat fallback.
// export_attrs 与 stat_local 一样是 optional：它只影响数据洞察导出清单的
// 属性采集，老 Agent 连上后仍能服务其它所有命令。**但「不参与健康判定」≠
// 「不做门禁」** —— 创建带 export_attrs 的导出任务时是硬 503，运维不要以为
// 滚动升级期间老 Agent 只是「少个功能」。
var supportedCapabilities = append(append([]string(nil), requiredP0Capabilities...),
	"split_manifest", "build_list_manifest", "build_diff_inventory", "build_diff_manifest", "resource_metrics_v2", "attempt_logs",
	"measure_source_size_v2", "split_manifest_plan", "stat_local", "stat_transient", "export_attrs", agentcontract.IndependentRCDCapability, agentcontract.LocalOwnershipCapability, agentcontract.ManifestCancelWaitCapability, agentcontract.AgentUpgradeCapability, agentcontract.RcloneUpgradeCapability,
	agentcontract.ManifestUploadFetchCapability, agentcontract.ManifestDirCapability, agentcontract.ManifestDirGCCapability, agentcontract.InsightDirGCCapability)

type session struct {
	independentRCD bool
	workerID       string
	agentEpoch     string
	connectionID   string
	outbound       chan *agentv1.Envelope
	resultOutbound chan *agentv1.Envelope
	close          chan struct{}
	closeOnce      sync.Once
	// ctx is canceled when the session is stopped, so DB calls and blocking
	// queue writes made on its behalf can exit instead of pinning the Connect
	// or ResultStream handler forever. It is derived from the control stream
	// context in Connect; sessions built in tests may leave it nil.
	ctx        context.Context
	cancel     context.CancelFunc
	dispatchMu sync.Mutex
	// warnedBacklog is the durable-event backlog count last logged for this
	// worker. Zero means no backlog warning is outstanding. It is only
	// touched from the session's single receive loop, so no lock is needed.
	warnedBacklog     int64
	resourceMetricsV2 bool
	attemptLogs       bool
	statTransient     bool
	// progress is nil in sessions built outside Connect; job progress is then
	// written inline.
	progress *progressWriter
}

// progressWriter moves job progress writes off the session receive loop, which
// blocks whenever a durable event or snapshot waits on the Worker reconcile
// lock. Both store writes are latest-wins per attempt, so only the newest
// unwritten sample of each attempt is kept.
type progressWriter struct {
	mu      sync.Mutex
	pending map[string]*agentv1.Progress
	order   []string
	wake    chan struct{}
}

func newProgressWriter() *progressWriter {
	return &progressWriter{pending: make(map[string]*agentv1.Progress), wake: make(chan struct{}, 1)}
}

func (w *progressWriter) offer(attemptID string, progress *agentv1.Progress) {
	w.mu.Lock()
	if _, queued := w.pending[attemptID]; !queued {
		w.order = append(w.order, attemptID)
	}
	w.pending[attemptID] = progress
	w.mu.Unlock()
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *progressWriter) next() (string, *agentv1.Progress, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.order) == 0 {
		return "", nil, false
	}
	attemptID := w.order[0]
	w.order = w.order[1:]
	progress := w.pending[attemptID]
	delete(w.pending, attemptID)
	return attemptID, progress, true
}

func (s *Server) runProgressWriter(ctx context.Context, current *session) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-current.progress.wake:
		}
		for ctx.Err() == nil {
			attemptID, progress, ok := current.progress.next()
			if !ok {
				break
			}
			s.writeJobProgress(ctx, current, attemptID, progress)
		}
	}
}

func (s *Server) writeJobProgress(ctx context.Context, current *session, attemptID string, progress *agentv1.Progress) {
	if progress.GetSampledAt().IsValid() && progress.GetSampleId() != "" {
		if recorder, ok := s.store.(interface {
			RecordLiveProgress(context.Context, string, string, string, string, string, time.Time, *float64, int64, int64, int64) error
		}); ok {
			if err := recorder.RecordLiveProgress(ctx, attemptID, progress.GetSampleId(), current.workerID, current.connectionID, progress.GetObservationPhase(), progress.GetSampledAt().AsTime(), progress.LiveBytesPerSecond, int64(progress.GetCompletedChecks()), int64(progress.GetCompletedBytes()), int64(progress.GetCompletedFiles())); err != nil {
				s.logCtx(ctx).Error("agentserver: recording live progress failed",
					zap.String("attempt_id", attemptID),
					logging.Err(err))
			}
		}
	}
	if updater, ok := s.store.(interface {
		UpdateAttemptProgress(string, int64, int64, int64, int64, float64, time.Time) error
	}); ok {
		if err := updater.UpdateAttemptProgress(attemptID, int64(progress.GetCompletedBytes()), int64(progress.GetCompletedFiles()), int64(progress.GetTotalFiles()), int64(progress.GetTotalBytes()), progress.GetBytesPerSecond(), time.Now().UTC()); err != nil {
			s.logCtx(ctx).Debug("agentserver: best-effort progress update failed",
				zap.String("attempt_id", attemptID),
				logging.Err(err))
		}
	}
}

type logQueryWaiter struct {
	workerID string
	key      string
	result   *agentv1.LogQueryResult
	done     chan struct{}
}

// Option is a functional option for configuring a Server.
type Option func(*Server)

// WithLogger injects the process logger (etcd-style lg). Without it the Server
// constructor panics once logging.Setup has run; cmd/server always passes
// logging.L().
func WithLogger(lg *zap.Logger) Option {
	return func(s *Server) {
		if lg != nil {
			s.lg = lg
		}
	}
}

func New(uow store.AgentUnitOfWork, metadata store.Store, opts ...Option) (*Server, error) {
	return NewWithResourceConfig(uow, metadata, resourceStore.DefaultConfig(), opts...)
}

// NewWithResourceConfig wires the observation-only ResourceStore. Keeping the
// defaulting constructor above preserves embedders and tests that do not load
// the Server TOML configuration. Pass WithLogger to inject the process logger;
// a missing logger panics once logging.Setup has run, and before Setup (unit
// tests) it falls back to Nop.
func NewWithResourceConfig(uow store.AgentUnitOfWork, metadata store.Store, resourceConfig resourceStore.Config, opts ...Option) (*Server, error) {
	if uow == nil || metadata == nil {
		return nil, fmt.Errorf("Agent unit of work and metadata store are required")
	}
	resources, err := resourceStore.NewStoreWithConfig(resourceConfig)
	if err != nil {
		return nil, fmt.Errorf("configure resource store: %w", err)
	}
	s := &Server{uow: uow, store: metadata, resources: resources, sessions: make(map[string]*session),
		logQueries: make(map[string]*logQueryWaiter), logQueryByKey: make(map[string]string), logActiveByWorker: make(map[string]int), logLastByWorker: make(map[string]time.Time),
		statQueries: make(map[string]*statQueryWaiter), statQueryByKey: make(map[string]string),
		staleLogs: make(map[string]*staleEventLogState)}
	for _, o := range opts {
		o(s)
	}
	s.lg = logging.ResolveLogger("agentserver", s.lg)
	return s, nil
}

// log returns the injected logger, falling back to a no-op logger so a Server
// built without WithLogger never panics.
func (s *Server) log() *zap.Logger {
	if s.lg == nil {
		return zap.NewNop()
	}
	return s.lg
}

// logCtx returns the injected logger with ctx's request fields attached. A
// logger carried in ctx (logging.WithLogger) still takes precedence inside
// FromContextOf.
func (s *Server) logCtx(ctx context.Context) *zap.Logger {
	return logging.FromContextOf(ctx, s.log())
}

// staleEventLogInterval is how long one Worker's replayed stale events are
// collected before being reported as a single line. The Agent replays its
// outbox on reconnect and after a cancellation, so the events arrive in bursts:
// cancelling a large production task produced 22 of them inside two seconds.
//
// A timer closes the window, so a burst that ends without further traffic still
// reports every event. Reporting on "the next event" instead would silently
// under-count exactly the tail this exists to measure.
const staleEventLogInterval = 5 * time.Second

// staleEventLogState is one Worker's open reporting window. The entry exists
// only while a window is open — flushing deletes it — which also keeps the map
// bounded to the Workers that are replaying right now.
type staleEventLogState struct {
	epoch     string
	pending   int
	maxCursor uint64
	flush     *time.Timer
	// logger is the request-scoped logger captured when the window opened: the
	// timer that closes the window has no ctx of its own, so without this any
	// fields a caller attached to ctx would be lost. Nothing on the Agent gRPC
	// path populates logging.LogContext today — only the HTTP middleware and the
	// task handlers do — so this captures an empty context for now and starts
	// carrying request_id the moment something fills it in.
	logger *zap.Logger
}

// staleEventReport is a closed window, ready to log. Counts and cursors belong
// to one Agent epoch; they are never mixed across a reconnect.
type staleEventReport struct {
	logger   *zap.Logger
	workerID string
	epoch    string
	events   int
	cursor   uint64
}

func (report *staleEventReport) log(fallback *zap.Logger) {
	if report == nil || report.events <= 0 {
		return
	}
	logger := report.logger
	if logger == nil {
		logger = fallback
	}
	logger.Warn("agentserver: consumed stale durable events",
		zap.String("worker_id", report.workerID),
		zap.String("agent_epoch", report.epoch),
		zap.Int("count", report.events),
		zap.Uint64("cursor", report.cursor))
}

// close ends the window and returns what it collected, if anything. The caller
// holds staleLogMu.
func (state *staleEventLogState) close(workerID string) *staleEventReport {
	if state.flush != nil {
		state.flush.Stop()
		state.flush = nil
	}
	if state.pending == 0 {
		return nil
	}
	report := &staleEventReport{logger: state.logger, workerID: workerID, epoch: state.epoch, events: state.pending, cursor: state.maxCursor}
	state.pending, state.maxCursor = 0, 0
	return report
}

// logStaleEvents queues one replayed stale event for workerID, at most once per
// staleEventLogInterval per Worker. count is how many transitions the event
// carried; cursor is the contiguous cursor after it.
func (s *Server) logStaleEvents(ctx context.Context, workerID, agentEpoch string, count int, cursor uint64) {
	if count <= 0 {
		return
	}
	var closed *staleEventReport

	s.staleLogMu.Lock()
	if s.staleLogs == nil {
		// Only reachable for a Server built as a struct literal; both
		// constructors initialize the map.
		s.staleLogs = make(map[string]*staleEventLogState)
	}
	state := s.staleLogs[workerID]
	if state != nil && state.epoch != agentEpoch {
		// The Worker reconnected, so its cursors restarted and the counts belong
		// to the old assignment. Report that window on its own epoch instead of
		// attributing it to the new one.
		closed = state.close(workerID)
		state = &staleEventLogState{epoch: agentEpoch, logger: s.logCtx(ctx)}
		s.staleLogs[workerID] = state
	} else if state == nil {
		state = &staleEventLogState{epoch: agentEpoch, logger: s.logCtx(ctx)}
		s.staleLogs[workerID] = state
	}
	state.pending += count
	if cursor > state.maxCursor {
		state.maxCursor = cursor
	}
	if state.flush == nil {
		epoch := agentEpoch
		state.flush = time.AfterFunc(staleEventLogInterval, func() { s.flushStaleEvents(workerID, epoch) })
	}
	s.staleLogMu.Unlock()

	closed.log(s.log())
}

// flushStaleEvents closes the window whose timer fired. The epoch guard makes a
// timer that outlived its window harmless: after a reconnect the entry carries
// the new epoch and this call does nothing.
func (s *Server) flushStaleEvents(workerID, agentEpoch string) {
	s.staleLogMu.Lock()
	state := s.staleLogs[workerID]
	if state == nil || state.epoch != agentEpoch {
		s.staleLogMu.Unlock()
		return
	}
	// The timer has already fired; clear the field so a manual flush (tests)
	// does not leave an armed timer pointing at a deleted window.
	state.flush = nil
	delete(s.staleLogs, workerID)
	report := &staleEventReport{logger: state.logger, workerID: workerID, epoch: state.epoch, events: state.pending, cursor: state.maxCursor}
	s.staleLogMu.Unlock()

	report.log(s.log())
}

func (s *Server) Activate(epoch uint64) {
	if epoch == 0 {
		return
	}
	s.epoch.Store(epoch)
}

func (s *Server) ActivateLease(lease store.SchedulerLease) {
	s.leaseMu.Lock()
	s.leaseKey = lease.LeaseKey
	s.leaseOwner = lease.Owner
	s.leaseMu.Unlock()
	s.Activate(lease.Epoch)
}

// Deactivate fails closed and makes every Agent reconnect through the Service
// to whichever Pod next acquires the Lease.
func (s *Server) Deactivate() {
	s.epoch.Store(0)
	s.leaseMu.Lock()
	s.leaseKey = ""
	s.leaseOwner = ""
	s.leaseMu.Unlock()
	s.mu.Lock()
	stopped := make([]*session, 0, len(s.sessions))
	for _, current := range s.sessions {
		current.stop()
		stopped = append(stopped, current)
	}
	s.sessions = make(map[string]*session)
	s.mu.Unlock()
	for _, current := range stopped {
		s.failSessionStatQueries(current)
	}
}

// workerHeartbeatStaleAfter is how long a connected Worker may go without a
// heartbeat before the liveness sweep marks it disconnected. The Agent sends a
// heartbeat every 15 seconds, so three missed intervals is a safe threshold.
const workerHeartbeatStaleAfter = 45 * time.Second

// workerLivenessSweepInterval is how often the primary sweeps persisted Worker
// rows for connections that stopped refreshing last_seen. A process crash or
// kill -9 leaves connection_state='connected' in PostgreSQL because the normal
// stream-teardown path never runs; this sweep repairs those rows.
const workerLivenessSweepInterval = 30 * time.Second

// agentHelloTimeout bounds how long a new control stream may stay open before
// its WorkerHello arrives. Without it a half-open client (or an ingress that
// accepted the stream while the Agent is already gone) pins the handler
// goroutine and its stream forever. It is a var so tests can shorten it.
var agentHelloTimeout = 15 * time.Second

// durableEventBacklogWarnThreshold is the pending durable-event count above
// which a heartbeat logs a backlog warning. The Agent's replay loop drains its
// outbox every second, so a backlog that stays above this level means the
// Server-side cursor stopped advancing — most often because a sequence gap or
// a permanently rejected event blocks the contiguous cursor.
const durableEventBacklogWarnThreshold int64 = 128

// localMountRetryInterval throttles heartbeat-driven retries of a failed
// local mount check. The heartbeat itself arrives every 15 seconds; without
// throttling, a wedged command channel would enqueue a fresh query command
// (and a fresh agent_commands row) on every beat. LocalMountCheckedAt
// records the last attempt time — successful or not — and gates the retry.
const localMountRetryInterval = 5 * time.Minute

// RunLiveness periodically marks connected Workers disconnected when their
// last_seen timestamp stops advancing. It must run only on the primary lease
// holder, just like RunDelivery.
func (s *Server) RunLiveness(ctx context.Context) {
	ticker := time.NewTicker(workerLivenessSweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.sweepStaleWorkers(time.Now().UTC(), workerHeartbeatStaleAfter)
		}
	}
}

func (s *Server) sweepStaleWorkers(now time.Time, staleAfter time.Duration) {
	if s.epoch.Load() == 0 {
		return
	}
	for _, stored := range s.store.ListWorkers() {
		if !stored.LastSeen.IsZero() && now.Sub(stored.LastSeen) <= staleAfter {
			continue
		}
		s.disconnectStaleWorker(stored, now, now.Add(-staleAfter))
	}
}

// disconnectStaleWorker repairs a worker whose last_seen timestamp has not
// advanced past the liveness threshold. The worker row may be in either
// persisted connection shape:
//
//   - A live local session means the control stream is still installed here;
//     close it so remove() performs the CAS and shard cleanup.
//   - Otherwise the row is a crash remnant; the conditional store update only
//     changes it if connection_state is still connected, so an already
//     disconnected or reconnected worker is never clobbered.
func (s *Server) disconnectStaleWorker(w *model.Worker, now, cutoff time.Time) {
	s.mu.Lock()
	current := s.sessions[w.ID]
	s.mu.Unlock()
	if current != nil && (current.connectionID != w.ConnectionID || current.agentEpoch != w.AgentEpoch) {
		return
	}
	s.disconnect(current, store.DisconnectWorkerParams{WorkerID: w.ID, ConnectionID: w.ConnectionID, AgentEpoch: w.AgentEpoch, UpdatedAt: now, StaleBefore: &cutoff, MarkUnhealthy: current != nil})
}

func (s *Server) notifyWorkerChanged(workerID string) {
	if s.OnWorkerChanged != nil && workerID != "" {
		s.OnWorkerChanged(workerID)
	}
}

type workerHeartbeatState struct {
	availableVersion                  string
	healthState, healthReason         string
	schedulingState, schedulingReason string
	schedulingDisabled                bool
	effectiveConfig, pendingConfig    string
}

func heartbeatVisibleState(w *model.Worker) workerHeartbeatState {
	return workerHeartbeatState{
		availableVersion: w.AvailableAgentVersion,
		healthState:      w.HealthState, healthReason: w.HealthReason,
		schedulingState: w.SchedulingState, schedulingReason: w.SchedulingReason,
		schedulingDisabled: w.SchedulingDisabled,
		effectiveConfig:    w.EffectiveConfigVersion, pendingConfig: w.PendingConfigVersion,
	}
}

func (s *Server) prepareWorkerCommand(deadline time.Time, workerID, scope, commandType string, command *agentv1.Command) (store.CreateAgentCommandParams, error) {
	var empty store.CreateAgentCommandParams
	epoch := s.epoch.Load()
	s.leaseMu.RLock()
	leaseKey, leaseOwner := s.leaseKey, s.leaseOwner
	s.leaseMu.RUnlock()
	if epoch == 0 || leaseKey == "" || leaseOwner == "" {
		return empty, status.Error(codes.Unavailable, "Server is not the active primary")
	}
	if workerID == "" || command == nil || command.GetAction() == nil {
		return empty, fmt.Errorf("worker and Agent command action are required")
	}
	command.SchedulerEpoch = epoch
	command.Deadline = timestamppb.New(deadline)
	payload, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(command)
	if err != nil {
		return empty, fmt.Errorf("encode Agent command: %w", err)
	}
	hash := sha256.Sum256(payload)
	commandID := uuid.NewString()
	return store.CreateAgentCommandParams{
		LeaseKey: leaseKey, LeaseOwner: leaseOwner, SchedulerEpoch: epoch,
		WorkerID: workerID, CommandID: commandID, CommandScope: scope, CommandType: commandType,
		Payload: payload, PayloadHash: hash[:], Deadline: &deadline, CreatedAt: time.Now().UTC(),
	}, nil
}

// QueueWorkerUpgrade returns once the primary has durably queued the request.
func (s *Server) QueueWorkerUpgrade(ctx context.Context, worker *model.Worker, target string, includeRclone bool) (string, error) {
	params, err := s.prepareUpgrade(worker, target, includeRclone)
	if err != nil {
		return "", err
	}
	ids, err := s.uow.CreateAgentCommand(ctx, params)
	if err != nil {
		return "", err
	}
	if len(ids) == 0 {
		// Already at the target, with no matching unresolved upgrade on this ledger.
		return "", nil
	}
	if len(ids) != 1 {
		return "", errors.New("expected a single upgrade request")
	}
	return ids[0], nil
}

func (s *Server) prepareUpgrade(worker *model.Worker, target string, includeRclone bool) (store.CreateAgentCommandParams, error) {
	// The HTTP request can finish immediately after commit. Delivery has its own deadline.
	deadline := time.Now().UTC().Add(30 * time.Minute)
	return s.prepareWorkerCommand(deadline, worker.ID, "worker", "upgrade_agent", &agentv1.Command{
		Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_UpgradeAgent{UpgradeAgent: &agentv1.UpgradeAgent{
			TargetVersion: target, NodeUid: worker.NodeUID, StateStoreId: worker.StateStoreID, IncludeRclone: includeRclone,
		}},
	})
}

// RunUpgradeBatches admits waiting upgrades without delaying shard command delivery.
func (s *Server) RunUpgradeBatches(ctx context.Context) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	var nextErrorLog time.Time
	for {
		err := s.advanceWorkerUpgradeBatches(ctx)
		if err == nil {
			nextErrorLog = time.Time{}
		} else if ctx.Err() == nil && !time.Now().Before(nextErrorLog) {
			s.logCtx(ctx).Error("agentserver: advance worker upgrade batches", logging.Err(err))
			nextErrorLog = time.Now().Add(time.Minute)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Server) advanceWorkerUpgradeBatches(ctx context.Context) error {
	if !s.Active() {
		return nil
	}
	targets, err := s.uow.WaitingWorkerUpgrades(ctx)
	if err != nil {
		return err
	}
	var failures []error
	for _, t := range targets {
		if err := ctx.Err(); err != nil {
			return err
		}
		params, err := s.prepareUpgrade(&model.Worker{ID: t.WorkerID, NodeUID: t.NodeUID, StateStoreID: t.StateStoreID}, t.TargetVersion, false)
		if err == nil {
			params.UpgradeBatchID = t.BatchID
			_, err = s.uow.CreateAgentCommand(ctx, params)
		}
		if errors.Is(err, store.ErrLeaseLost) || errors.Is(err, store.ErrStaleSchedulerEpoch) || !s.Active() {
			return err
		}
		if err != nil {
			failures = append(failures, fmt.Errorf("batch %s worker %s: %w", t.BatchID, t.WorkerID, err))
		}
	}
	return errors.Join(failures...)
}

// Execute persists a non-attempt command in the primary outbox and waits for
// its durable result. Delivery may cross reconnects; command completion is
// observed from PostgreSQL rather than from an in-memory stream response.
// Outcome reads an already-recorded command outcome.
//
// Execute is a dispatch-and-wait, so it cannot answer for a command issued by a
// previous Server process. The insight resume sweep uses this to collect a
// result that finished while nobody was waiting for it.
func (s *Server) Outcome(ctx context.Context, commandID string) (store.AgentCommandOutcome, error) {
	return s.uow.GetAgentCommandOutcome(ctx, commandID)
}

func (s *Server) Execute(ctx context.Context, workerID, scope, commandType string, command *agentv1.Command) (result store.AgentCommandOutcome, resultErr error) {
	var empty store.AgentCommandOutcome
	deadline := time.Now().UTC().Add(5 * time.Minute)
	if ctxDeadline, ok := ctx.Deadline(); ok {
		deadline = ctxDeadline.UTC()
	}
	params, err := s.prepareWorkerCommand(deadline, workerID, scope, commandType, command)
	if err != nil {
		return empty, err
	}
	commandID := params.CommandID
	stage := "persist"
	if config := command.GetUpdateRemoteConfig(); config != nil {
		started := time.Now()
		s.logCtx(ctx).Info("remote sync: command start",
			zap.String("worker_id", workerID),
			zap.String("command_id", commandID),
			zap.String("version", config.GetRemoteConfigVersion()),
			zap.Time("deadline", *params.Deadline))
		defer func() {
			s.logCtx(ctx).Info("remote sync: command finished",
				zap.String("worker_id", workerID),
				zap.String("command_id", commandID),
				zap.String("version", config.GetRemoteConfigVersion()),
				zap.String("stage", stage),
				zap.String("status", string(result.Status)),
				zap.Float64("elapsed_ms", float64(time.Since(started))/float64(time.Millisecond)),
				logging.Err(resultErr))
		}()
	}
	commandIDs, err := s.uow.CreateAgentCommand(ctx, params)
	if err != nil {
		return empty, err
	}
	stage = "wait_result"
	if command.GetUpdateRemoteConfig() != nil {
		s.logCtx(ctx).Debug("remote sync: command persisted",
			zap.String("worker_id", workerID),
			zap.String("command_id", commandID),
			zap.String("stage", stage))
	}
	if len(commandIDs) == 0 {
		// The store established that no cancellation acknowledgments are needed.
		return store.AgentCommandOutcome{CommandID: commandID, Complete: true, Status: agentcontract.CommandCompleted}, nil
	}
	for _, id := range commandIDs {
		result, err = s.waitAgentCommandOutcome(ctx, workerID, commandType, id)
		if err != nil {
			return result, err
		}
	}
	return result, nil
}

func (s *Server) waitAgentCommandOutcome(ctx context.Context, workerID, commandType, commandID string) (store.AgentCommandOutcome, error) {
	// The command row can go terminal from the receipt ACK while its result
	// event is still queued (see store.GetAgentCommandOutcome). The event
	// normally follows within milliseconds; a long wait means the Agent's
	// durable outbox is backed up, which operators otherwise only notice after
	// the caller fails. Surface it here, once per command.
	poll := commandPollInitial
	var awaitingSince time.Time
	warnedAwaiting := false
	for {
		outcome, err := s.uow.GetAgentCommandOutcome(ctx, commandID)
		if err != nil {
			return outcome, err
		}
		if outcome.Complete {
			switch {
			case outcome.ResultEventMissing:
				// The wait window ended without the event. This is not a
				// resolution: the Agent's result may still be queued, so the
				// outcome this caller sees is unknown.
				fields := []zap.Field{
					zap.String("worker_id", workerID),
					zap.String("command_type", commandType),
					zap.String("command_id", commandID),
					zap.String("status", string(outcome.Status)),
					zap.String("reason", "the result event did not arrive within the wait window; the Agent durable outbox may still hold it"),
				}
				if !awaitingSince.IsZero() {
					fields = append(fields, zap.Duration("waited", time.Since(awaitingSince)))
				}
				s.logCtx(ctx).Warn("agentserver: Agent command closed without its result event; the outcome is unknown", fields...)
			case warnedAwaiting:
				s.logCtx(ctx).Info("agentserver: Agent command outcome resolved after waiting for its result event",
					zap.String("worker_id", workerID),
					zap.String("command_type", commandType),
					zap.String("command_id", commandID),
					zap.String("status", string(outcome.Status)),
					zap.Duration("lag", time.Since(awaitingSince)))
			}
			if outcome.Status == agentcontract.CommandFailed || outcome.Status == agentcontract.CommandExpired {
				return outcome, fmt.Errorf("Agent command %s %s: %s", commandType, outcome.Status, commandErrorMessage(outcome.LastError))
			}
			return outcome, nil
		}
		if outcome.AwaitingResultEvent {
			if awaitingSince.IsZero() {
				awaitingSince = time.Now()
			}
			if !warnedAwaiting && time.Since(awaitingSince) >= commandResultEventWarnAfter {
				warnedAwaiting = true
				s.logCtx(ctx).Warn("agentserver: Agent command is terminal but its result event is still queued",
					zap.String("worker_id", workerID),
					zap.String("command_type", commandType),
					zap.String("command_id", commandID),
					zap.String("status", string(outcome.Status)),
					zap.Duration("waited", time.Since(awaitingSince)),
					zap.String("reason", "receipt ACK overtook the sequenced command_result event; the Agent durable outbox may be backed up"))
			}
		}
		poll = nextCommandPollInterval(poll, outcome.AwaitingResultEvent)
		timer := time.NewTimer(poll)
		select {
		case <-ctx.Done():
			timer.Stop()
			if !awaitingSince.IsZero() {
				s.logCtx(ctx).Debug("agentserver: caller stopped waiting for the Agent command result event",
					zap.String("worker_id", workerID),
					zap.String("command_type", commandType),
					zap.String("command_id", commandID),
					zap.Duration("waited", time.Since(awaitingSince)),
					logging.Err(ctx.Err()))
			}
			return outcome, ctx.Err()
		case <-timer.C:
		}
	}
}

const (
	// commandPollInitial is the poll cadence while the Agent still owes a
	// terminal state.
	commandPollInitial = 100 * time.Millisecond
	// commandPollMax caps the backoff while a terminal command waits for its
	// queued result event.
	commandPollMax = time.Second
	// commandResultEventWarnAfter is how long a terminal command may wait for
	// its sequenced command_result event before Execute reports it. Healthy
	// Agents deliver the event within a heartbeat; a longer wait means the
	// durable outbox is backed up and callers are about to time out.
	commandResultEventWarnAfter = 2 * time.Second
)

// nextCommandPollInterval keeps the fast cadence while the Agent has not
// reported an outcome and backs off while a terminal command waits for its
// queued result event. That wait can last seconds (bounded by
// store.commandResultEventWait); polling it at 100ms would multiply database
// traffic exactly when the durable outbox is already backed up, which is the
// state that caused the 2026-11-25 pool exhaustion.
func nextCommandPollInterval(current time.Duration, awaiting bool) time.Duration {
	if !awaiting {
		return commandPollInitial
	}
	next := current * 2
	if next < commandPollInitial {
		next = commandPollInitial
	}
	if next > commandPollMax {
		next = commandPollMax
	}
	return next
}

// commandErrorMessage renders the failure text of a command outcome. The
// payload shape is shared with store.GetAgentCommandOutcome through
// agentcontract.CommandErrorDetail: if one side started recognising a new
// field the other did not, the store could treat a detail as present while this
// function renders the bare payload — the placeholder that hid the single-file
// signal on 2026-11-25.
func commandErrorMessage(payload json.RawMessage) string {
	if value := strings.TrimSpace(string(payload)); value == "" || value == "null" || value == "{}" {
		return "Agent command ended without error details; inspect the Worker Agent log"
	}
	if detail, ok := agentcontract.ParseCommandErrorDetail(payload); ok {
		if message := detail.Message(); message != "" {
			return message
		}
	}
	return string(payload)
}

func (s *Server) Active() bool { return s.epoch.Load() != 0 }

// Resources exposes the primary Server's in-memory latest resource view to
// the API and metrics layers. It is intentionally not consumed by Scheduler.
func (s *Server) Resources() *resourceStore.Store { return s.resources }

func (s *Server) Connect(stream agentv1.AgentControlService_ConnectServer) error {
	serverEpoch := s.epoch.Load()
	if serverEpoch == 0 {
		return status.Error(codes.Unavailable, "Server is standby")
	}
	// Recv runs in its own goroutine so the handler can give up on a stream
	// that never delivers WorkerHello. Returning cancels the stream and the
	// goroutine's Recv, so the buffered channel does not leak.
	firstCh := make(chan struct {
		request *agentv1.ConnectRequest
		err     error
	}, 1)
	go func() {
		request, err := stream.Recv()
		firstCh <- struct {
			request *agentv1.ConnectRequest
			err     error
		}{request: request, err: err}
	}()
	var first *agentv1.ConnectRequest
	var err error
	select {
	case got := <-firstCh:
		first, err = got.request, got.err
	case <-time.After(agentHelloTimeout):
		return status.Error(codes.DeadlineExceeded, "WorkerHello timeout")
	case <-stream.Context().Done():
		return status.FromContextError(stream.Context().Err()).Err()
	}
	if err != nil {
		return err
	}
	envelope := first.GetEnvelope()
	if envelope == nil {
		return status.Error(codes.InvalidArgument, "first message must contain an Envelope")
	}
	hello := envelope.GetWorkerHello()
	if hello == nil || envelope.GetWorkerId() == "" || envelope.GetAgentEpoch() == "" {
		return status.Error(codes.InvalidArgument, "first message must be a complete WorkerHello")
	}
	if hello.GetProtocolVersion() < ProtocolVersion || hello.GetMinCompatibleVersion() > ProtocolVersion {
		return status.Error(codes.FailedPrecondition, "Agent protocol version is incompatible")
	}
	if s.epoch.Load() != serverEpoch {
		return status.Error(codes.Unavailable, "primary generation changed")
	}

	workerID := envelope.GetWorkerId()
	worker, exists := s.store.GetWorker(workerID)
	if !exists {
		worker = &model.Worker{ID: workerID, LastSeen: time.Now().UTC()}
	} else {
		worker.LastSeen = time.Now().UTC()
	}
	// Prefer the IP the Agent explicitly advertises (its own pod IP); fall
	// back to the TCP peer observed on this connection, which can be an
	// intermediate NAT/proxy address.
	if advertisedIP := strings.TrimSpace(hello.GetAdvertisedIp()); advertisedIP != "" {
		worker.IPAddress = advertisedIP
	} else if peerIP := peerIPFromContext(stream.Context()); peerIP != "" {
		worker.IPAddress = peerIP
	}
	worker.HealthState = "healthy"
	worker.HealthReason = ""
	worker.ConnectionID = uuid.NewString()
	worker.NodeUID = hello.GetNodeUid()
	worker.AgentEpoch = envelope.GetAgentEpoch()
	worker.ConnectionState = "connected"
	worker.RcloneInstanceID = hello.GetRcloneInstanceId()
	worker.AgentVersion = hello.GetAgentVersion()
	worker.AvailableAgentVersion = agentcontract.ReleaseTag(hello.GetStateSummary().GetAvailableAgentVersion())
	worker.RcloneVersion = hello.GetRcloneVersion()
	worker.AgentProtocolVersion = hello.GetProtocolVersion()
	worker.AgentCapabilities = append([]string(nil), hello.GetCapabilities()...)
	capabilities := make(map[string]struct{}, len(hello.GetCapabilities()))
	for _, capability := range hello.GetCapabilities() {
		capabilities[capability] = struct{}{}
	}
	var missingCapabilities []string
	for _, capability := range requiredP0Capabilities {
		if _, ok := capabilities[capability]; !ok {
			missingCapabilities = append(missingCapabilities, capability)
		}
	}
	if summary := hello.GetStateSummary(); summary != nil {
		worker.EffectiveConfigVersion = summary.GetEffectiveConfigVersion()
		worker.PendingConfigVersion = summary.GetPendingConfigVersion()
	}
	// The Agent is the authoritative source of its own region: whatever it
	// reports now overwrites operator edits so the DB never disagrees with
	// the deployment site.
	region := strings.TrimSpace(hello.GetRegion())
	if region != "" {
		worker.Region = region
	}
	// Scheduling fields only express the operator switch and transient
	// remote-config application. Region and capability problems are health
	// problems and are surfaced through health_state/health_reason below, so
	// they must not leak into scheduling_disabled/scheduling_reason.
	if worker.SchedulingReason != "operator_disabled" && worker.SchedulingReason != "remote_config_pending" {
		worker.SchedulingDisabled = false
		worker.SchedulingState = "enabled"
		worker.SchedulingReason = ""
	}
	// Region enforcement: a worker whose region the Server cannot resolve is
	// marked unhealthy so the operator sees the exact reason in the worker
	// list and the three-state dispatch filter excludes it.
	var healthProblem string
	switch {
	case region == "":
		healthProblem = schedulingReasonMissingRegion
		s.logCtx(stream.Context()).Warn("agentserver: Agent connected without a region; marking unhealthy",
			zap.String("worker_id", workerID),
			zap.String("reason", healthProblem),
			zap.String("hint", "Agents must be deployed with an explicit region (agent.region / DATAFLUX_AGENT_REGION / --region)"))
	case s.RegionKnown != nil && !s.RegionKnown(region):
		healthProblem = schedulingReasonUnknownRegion
		s.logCtx(stream.Context()).Warn("agentserver: Agent reported an unknown region; marking unhealthy",
			zap.String("worker_id", workerID),
			zap.String("region", region),
			zap.String("reason", healthProblem))
	}
	if healthProblem != "" {
		worker.HealthState = "unhealthy"
		worker.HealthReason = healthProblem
	}
	if len(missingCapabilities) > 0 {
		worker.HealthState = "unhealthy"
		worker.HealthReason = schedulingReasonProtocolIncompatible
		s.logCtx(stream.Context()).Warn("agentserver: Agent missing P0 capabilities; keeping it connected but unhealthy",
			zap.String("worker_id", workerID),
			zap.Strings("missing_capabilities", missingCapabilities),
			zap.String("reason", worker.SchedulingReason))
	}

	enabledCapabilities := intersectCapabilities(hello.GetCapabilities(), supportedCapabilities)
	if hasCapability(enabledCapabilities, agentcontract.IndependentRCDCapability) {
		if hello.GetStateStoreId() == "" || worker.NodeUID == "" || worker.RcloneInstanceID == "" {
			return status.Error(codes.FailedPrecondition, "independent rcd requires node, daemon and state store identities")
		}
		worker.StateStoreID = hello.GetStateStoreId()
	} else {
		worker.StateStoreID = ""
	}
	current := &session{
		workerID: workerID, agentEpoch: envelope.GetAgentEpoch(), connectionID: worker.ConnectionID,
		independentRCD: hasCapability(enabledCapabilities, agentcontract.IndependentRCDCapability),
		outbound:       make(chan *agentv1.Envelope, 64), resultOutbound: make(chan *agentv1.Envelope, 64), close: make(chan struct{}),
		resourceMetricsV2: hasCapability(enabledCapabilities, "resource_metrics_v2"),
		attemptLogs:       hasCapability(enabledCapabilities, "attempt_logs"),
		statTransient:     hasCapability(enabledCapabilities, "stat_transient"),
		progress:          newProgressWriter(),
	}
	current.ctx, current.cancel = context.WithCancel(stream.Context())
	defer current.cancel()
	old, err := s.claimSession(stream.Context(), worker, hello, current)
	if err != nil {
		return err
	}
	if old != nil {
		old.stop()
		s.failSessionStatQueries(old)
	}
	defer s.remove(current)
	stopped := hello.GetRcloneUpgradeStoppedGenerations()
	plannedUpgrade := current.independentRCD && len(stopped) > 0
	if plannedUpgrade {
		updates, err := s.uow.FinishRcloneUpgrade(stream.Context(), store.RcloneUpgradeReconcileParams{
			WorkerID: workerID, ConnectionID: current.connectionID, NodeUID: worker.NodeUID, StateStoreID: worker.StateStoreID,
			CurrentGeneration: worker.RcloneInstanceID, StoppedGenerations: stopped,
			PendingOutcomeAttempts: hello.GetRcloneUpgradePendingOutcomeAttempts(),
		})
		if err != nil {
			return status.Errorf(codes.Internal, "reconcile stopped rclone generations: %v", err)
		}
		if s.OnAttemptUpdate != nil {
			for _, update := range updates {
				s.OnAttemptUpdate(update)
			}
		}
	}
	if s.OnWorkerConnected != nil {
		s.OnWorkerConnected(worker)
	}
	if s.resources != nil {
		s.resources.SetNegotiated(workerID, current.agentEpoch, current.resourceMetricsV2)
		s.resources.SetConnected(workerID, current.agentEpoch, true)
	}
	if err := s.uow.ResetWorkerCommandDelivery(stream.Context(), store.ResetWorkerCommandDeliveryParams{
		WorkerID: workerID, UpdatedAt: time.Now().UTC(),
	}); err != nil {
		return status.Errorf(codes.Internal, "reset command delivery after reconnect: %v", err)
	}
	go func() {
		dispatchCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.dispatchWorker(dispatchCtx, workerID); err != nil {
			s.logCtx(dispatchCtx).Debug("agentserver: Agent command dispatch after reconnect failed",
				zap.String("worker_id", workerID),
				logging.Err(err))
		}
	}()

	response := serverHelloEnvelope(workerID, current.agentEpoch, current.connectionID, serverEpoch, hello.GetCapabilities(), s.MaxEnvelopeBytes())
	response.GetServerHello().RcloneUpgradeRecorded = plannedUpgrade
	if err := stream.Send(&agentv1.ConnectResponse{Envelope: response}); err != nil {
		return err
	}
	// ResultResume belongs to the independent ResultStream once the Agent
	// advertises it. Keep the control-stream resume only for older Agents.
	if !hasCapability(hello.GetCapabilities(), "result_stream") {
		if results, ok := s.uow.(store.AgentResultStore); ok {
			cursors, err := results.ListResultResumes(stream.Context(), workerID)
			if err != nil {
				return status.Errorf(codes.Internal, "load result cursors: %v", err)
			}
			for _, cursor := range cursors {
				if err := stream.Send(&agentv1.ConnectResponse{Envelope: &agentv1.Envelope{
					MessageId: uuid.NewString(), WorkerId: workerID, AgentEpoch: current.agentEpoch,
					DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_DURABLE, Timestamp: timestamppb.Now(),
					Payload: &agentv1.Envelope_ResultResume{ResultResume: &agentv1.ResultResume{
						ResultId: cursor.ResultID, LastContiguousChunk: cursor.LastContiguousChunk,
					}},
				}}); err != nil {
					return err
				}
			}
		}
	}

	progressCtx, stopProgress := context.WithCancel(stream.Context())
	defer stopProgress()
	go s.runProgressWriter(progressCtx, current)

	sendErrs := make(chan error, 1)
	go s.connectSendLoop(current, stream, sendErrs)
	received := make(chan receiveResult, 1)
	go receive(stream, received)
	for {
		if s.epoch.Load() != serverEpoch {
			return status.Error(codes.Unavailable, "primary Lease lost")
		}
		select {
		case <-current.close:
			// connectSendLoop records its error before stop() closes the session,
			// so a pending send error is the real cause of this close. Check it
			// first: when close and sendErrs are both ready the select picks one
			// at random, and "connection replaced" would hide a broken stream.
			if err := pendingSendError(sendErrs); err != nil {
				return err
			}
			return status.Error(codes.Aborted, "connection replaced or primary deactivated")
		case <-current.done():
			if err := pendingSendError(sendErrs); err != nil {
				return err
			}
			return current.ctx.Err()
		case sendErr := <-sendErrs:
			return sendErr
		case result := <-received:
			if result.err != nil {
				if errors.Is(result.err, io.EOF) {
					return nil
				}
				return result.err
			}
			if err := s.handleIncoming(current.contextOr(stream.Context()), current, result.request.GetEnvelope()); err != nil {
				return err
			}
			go receive(stream, received)
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
}

// ResultStream carries large command results independently from the control
// stream. The Agent presents the same WorkerHello identity, but this stream
// never replaces or creates a worker session; it attaches to the session
// established by Connect and is fenced by the same primary epoch.
func (s *Server) ResultStream(stream agentv1.AgentControlService_ResultStreamServer) error {
	serverEpoch := s.epoch.Load()
	if serverEpoch == 0 {
		return status.Error(codes.Unavailable, "Server is standby")
	}
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	envelope := first.GetEnvelope()
	hello := envelope.GetWorkerHello()
	if envelope == nil || hello == nil || envelope.GetWorkerId() == "" || envelope.GetAgentEpoch() == "" {
		return status.Error(codes.InvalidArgument, "first result stream message must be a complete WorkerHello")
	}
	if hello.GetProtocolVersion() < ProtocolVersion || hello.GetMinCompatibleVersion() > ProtocolVersion {
		return status.Error(codes.FailedPrecondition, "Agent protocol version is incompatible")
	}
	if s.epoch.Load() != serverEpoch {
		return status.Error(codes.Unavailable, "primary generation changed")
	}
	workerID := envelope.GetWorkerId()
	s.mu.Lock()
	current := s.sessions[workerID]
	s.mu.Unlock()
	if current == nil || current.agentEpoch != envelope.GetAgentEpoch() {
		return status.Error(codes.Unavailable, "control stream is not connected for worker")
	}
	sessionCtx := current.contextOr(stream.Context())
	resultCtx, stopResult := context.WithCancel(sessionCtx)
	defer stopResult()
	resultSend := make(chan *agentv1.Envelope, 64)
	resultSendErrs := make(chan error, 1)
	go s.resultStreamSendLoop(resultCtx, current, stream, resultSend, resultSendErrs)
	if err := s.enqueueResultMessage(sessionCtx, current, resultSend, resultSendErrs, serverHelloEnvelope(workerID, current.agentEpoch, current.connectionID, serverEpoch, hello.GetCapabilities(), s.MaxEnvelopeBytes())); err != nil {
		return err
	}
	if results, ok := s.uow.(store.AgentResultStore); ok {
		cursors, err := results.ListResultResumes(sessionCtx, workerID)
		if err != nil {
			return status.Errorf(codes.Internal, "load result cursors: %v", err)
		}
		for _, cursor := range cursors {
			resume := &agentv1.Envelope{
				MessageId: uuid.NewString(), WorkerId: workerID, AgentEpoch: current.agentEpoch,
				DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_DURABLE, Timestamp: timestamppb.Now(),
				Payload: &agentv1.Envelope_ResultResume{ResultResume: &agentv1.ResultResume{
					ResultId: cursor.ResultID, LastContiguousChunk: cursor.LastContiguousChunk,
				}},
			}
			if err := s.enqueueResultMessage(sessionCtx, current, resultSend, resultSendErrs, resume); err != nil {
				return err
			}
		}
	}
	received := make(chan resultReceiveResult, 1)
	go receiveResultStream(stream, received)
	for {
		if s.epoch.Load() != serverEpoch {
			return status.Error(codes.Unavailable, "primary Lease lost")
		}
		select {
		case <-current.close:
			if err := pendingSendError(resultSendErrs); err != nil {
				return err
			}
			return status.Error(codes.Aborted, "control connection closed")
		case <-current.done():
			if err := pendingSendError(resultSendErrs); err != nil {
				return err
			}
			return sessionCtx.Err()
		case err := <-resultSendErrs:
			return err
		case result := <-received:
			if result.err != nil {
				if errors.Is(result.err, io.EOF) {
					return nil
				}
				return result.err
			}
			envelope := result.request.GetEnvelope()
			if envelope == nil || envelope.GetWorkerId() != workerID || envelope.GetAgentEpoch() != current.agentEpoch || envelope.GetResultChunk() == nil {
				return status.Error(codes.InvalidArgument, "result stream accepts only ResultChunk messages")
			}
			ack, err := s.acceptResultChunk(sessionCtx, current, envelope)
			if err != nil {
				return err
			}
			if ack != nil {
				if err := s.enqueueResultMessage(sessionCtx, current, resultSend, resultSendErrs, ack); err != nil {
					return err
				}
			}
			go receiveResultStream(stream, received)
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
}

func hasCapability(capabilities []string, wanted string) bool {
	for _, capability := range capabilities {
		if capability == wanted {
			return true
		}
	}
	return false
}

type resultReceiveResult struct {
	request *agentv1.ResultStreamRequest
	err     error
}

func receiveResultStream(stream agentv1.AgentControlService_ResultStreamServer, result chan<- resultReceiveResult) {
	request, err := stream.Recv()
	result <- resultReceiveResult{request: request, err: err}
}

func intersectCapabilities(agentCapabilities, serverCapabilities []string) []string {
	agentSet := make(map[string]struct{}, len(agentCapabilities))
	for _, capability := range agentCapabilities {
		agentSet[capability] = struct{}{}
	}
	result := make([]string, 0, len(serverCapabilities))
	seen := make(map[string]struct{}, len(serverCapabilities))
	for _, capability := range serverCapabilities {
		if _, ok := agentSet[capability]; !ok {
			continue
		}
		if _, ok := seen[capability]; ok {
			continue
		}
		seen[capability] = struct{}{}
		result = append(result, capability)
	}
	return result
}

func (s *Server) GetCapabilities(context.Context, *agentv1.GetCapabilitiesRequest) (*agentv1.GetCapabilitiesResponse, error) {
	if s.epoch.Load() == 0 {
		return nil, status.Error(codes.Unavailable, "Server is not primary")
	}
	return &agentv1.GetCapabilitiesResponse{Capabilities: append([]string(nil), supportedCapabilities...)}, nil
}

func serverHelloEnvelope(workerID, agentEpoch, connectionID string, schedulerEpoch uint64, agentCapabilities []string, maxEnvelopeBytes int) *agentv1.Envelope {
	return &agentv1.Envelope{
		MessageId: uuid.NewString(), WorkerId: workerID, AgentEpoch: agentEpoch,
		DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT, Timestamp: timestamppb.Now(),
		Payload: &agentv1.Envelope_ServerHello{ServerHello: &agentv1.ServerHello{
			ProtocolVersion: ProtocolVersion, SchedulerEpoch: schedulerEpoch, ConnectionId: connectionID,
			MaxEnvelopeBytes: uint64(maxEnvelopeBytes), HeartbeatIntervalSeconds: 15,
			EnabledCapabilities: intersectCapabilities(agentCapabilities, supportedCapabilities),
		}},
	}
}

type receiveResult struct {
	request *agentv1.ConnectRequest
	err     error
}

func receive(stream agentv1.AgentControlService_ConnectServer, result chan<- receiveResult) {
	request, err := stream.Recv()
	result <- receiveResult{request: request, err: err}
}

func (s *Server) handleIncoming(ctx context.Context, current *session, envelope *agentv1.Envelope) error {
	if envelope == nil || envelope.GetWorkerId() != current.workerID {
		return status.Error(codes.InvalidArgument, "message worker does not match session")
	}
	// Best-effort health/metrics belong only to the active stream. Durable
	// events intentionally may carry an older Agent epoch for replay.
	if envelope.GetDeliveryClass() == agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT && envelope.GetAgentEpoch() != current.agentEpoch {
		return nil
	}
	if result := envelope.GetLogQueryResult(); result != nil {
		s.resolveLogQuery(result)
		return nil
	}
	if result := envelope.GetStatQueryResult(); result != nil {
		s.resolveStatQuery(result)
		return nil
	}
	if ack := envelope.GetAck(); ack != nil {
		if ack.GetKind() == agentv1.AckKind_ACK_KIND_COMMAND_RECEIVED {
			// A redelivered command the Agent already finished is ACKed with its
			// persisted terminal state instead of a fresh command_result event.
			// The server-side row can sit at any pre-terminal state (sent when
			// the first receipt ACK was lost, acked/executing otherwise), so try
			// each candidate From until one advances the row. ErrInvalidTransition
			// just means the row is already terminal or gone, which is fine for an
			// idempotent reconciliation; the goal is that Execute's PostgreSQL
			// poll observes completion instead of timing out.
			if terminal := agentcontract.CommandState(ack.GetPersistedCommandState()); terminal == agentcontract.CommandCompleted || terminal == agentcontract.CommandFailed {
				for _, from := range []agentcontract.CommandState{
					agentcontract.CommandAcked, agentcontract.CommandSent,
					agentcontract.CommandExecuting, agentcontract.CommandPending, agentcontract.CommandUnknown,
				} {
					err := s.uow.AdvanceCommandFromReconciliation(ctx, store.AdvanceCommandParams{
						WorkerID: current.workerID, ConnectionID: current.connectionID, CommandID: ack.GetCommandId(), From: from, To: terminal,
						UpdatedAt: time.Now().UTC(),
					})
					if err == nil {
						break
					}
					if !errors.Is(err, store.ErrInvalidTransition) {
						return status.Errorf(codes.Internal, "persist terminal command ACK: %v", err)
					}
				}
				return nil
			}
			err := s.uow.AdvanceCommandFromReconciliation(ctx, store.AdvanceCommandParams{
				WorkerID: current.workerID, ConnectionID: current.connectionID, CommandID: ack.GetCommandId(), From: agentcontract.CommandSent, To: agentcontract.CommandAcked,
				UpdatedAt: time.Now().UTC(),
			})
			if err != nil && !errors.Is(err, store.ErrInvalidTransition) {
				return status.Errorf(codes.Internal, "persist command ACK: %v", err)
			}
		}
		return nil
	}
	if chunk := envelope.GetResultChunk(); chunk != nil {
		ack, err := s.acceptResultChunk(ctx, current, envelope)
		if err != nil {
			return err
		}
		if ack == nil {
			return nil
		}
		return s.enqueueAck(ctx, current, ack)
	}
	if snapshot := envelope.GetSnapshot(); snapshot != nil {
		if snapshot.OutcomesOnly {
			if len(snapshot.Attempts) > 32 {
				return status.Error(codes.InvalidArgument, "too many terminal reports")
			}
			for _, item := range snapshot.Attempts {
				if item.GetOutcomeId() == "" || item.GetRcloneExecution() == nil || len(item.GetSizeOutput()) > 64<<10 {
					return status.Error(codes.InvalidArgument, "invalid terminal report")
				}
			}
		}
		payload, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(snapshot)
		if err != nil {
			return status.Errorf(codes.InvalidArgument, "encode Snapshot: %v", err)
		}
		attempts := make([]store.SnapshotAttempt, 0, len(snapshot.GetAttempts()))
		for _, item := range snapshot.GetAttempts() {
			var progress, lastError json.RawMessage
			if item.GetProgress() != nil {
				encoded, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(item.GetProgress())
				if err != nil {
					return status.Errorf(codes.InvalidArgument, "encode snapshot progress: %v", err)
				}
				progress = encoded
			}
			if item.GetLastError() != nil {
				encoded, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(item.GetLastError())
				if err != nil {
					return status.Errorf(codes.InvalidArgument, "encode snapshot error: %v", err)
				}
				lastError = encoded
			}
			state, ok := snapshotAttemptState(item.GetState())
			if !ok {
				return status.Errorf(codes.InvalidArgument, "snapshot attempt %s has unspecified state", item.GetAttemptId())
			}
			var report []byte
			if item.GetRcloneExecution() != nil {
				report, err = (protojson.MarshalOptions{UseProtoNames: true}).Marshal(item)
				if err != nil {
					return err
				}
			}
			attempts = append(attempts, store.SnapshotAttempt{Report: report,
				AttemptID: item.GetAttemptId(), AssignmentVersion: item.GetAssignmentVersion(),
				SchedulerEpoch: item.GetSchedulerEpoch(), State: state,
				Progress: progress, LastError: lastError,
			})
		}
		snapshotID := envelope.GetMessageId()
		if snapshotID == "" {
			return status.Error(codes.InvalidArgument, "Snapshot message ID is required")
		}
		accepted, err := s.uow.AcceptSnapshot(ctx, store.AcceptSnapshotParams{
			OutcomesOnly: snapshot.GetOutcomesOnly(), SnapshotID: snapshotID, WorkerID: current.workerID, AgentEpoch: envelope.GetAgentEpoch(),
			ConnectionID:     current.connectionID,
			RcloneInstanceID: snapshot.GetRcloneInstanceId(), Payload: payload,
			EffectiveConfigVersion: snapshot.GetEffectiveConfigVersion(), PendingConfigVersion: snapshot.GetPendingConfigVersion(),
			Attempts: attempts, ReceivedAt: time.Now().UTC(),
		})
		if err != nil {
			return status.Errorf(codes.FailedPrecondition, "apply Agent Snapshot: %v", err)
		}
		if accepted.WorkerChanged {
			s.notifyWorkerChanged(current.workerID)
		}
		if s.OnAttemptUpdate != nil {
			for _, attempt := range accepted.Attempts {
				if terminalAttemptResult(attempt.AttemptState) {
					s.OnAttemptUpdate(attempt)
				}
			}
		}
		if len(accepted.ConfirmedOutcomes) > 0 {
			return s.enqueueAck(ctx, current, &agentv1.Envelope{WorkerId: current.workerID, AgentEpoch: current.agentEpoch,
				Payload: &agentv1.Envelope_Ack{Ack: &agentv1.Ack{ConfirmedAttemptResults: accepted.ConfirmedOutcomes}}})
		}
		return nil
	}
	event := envelope.GetEvent()
	if event != nil && envelope.GetDeliveryClass() == agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT {
		if metrics := event.GetResourceMetrics(); metrics != nil {
			switch metrics.GetSchemaVersion() {
			case 0:
				// Legacy v1 uses the existing worker heartbeat path below. It
				// intentionally does not enter ResourceStore.
			case 2:
				if !current.resourceMetricsV2 {
					s.logCtx(ctx).Warn("agentserver: ignoring unnegotiated v2 resource sample",
						zap.String("worker_id", current.workerID),
						zap.String("reason", "resource_metrics_v2_not_negotiated"))
					return nil
				}
				if s.resources == nil {
					return status.Error(codes.FailedPrecondition, "resource store is unavailable")
				}
				if _, err := s.resources.Accept(current.workerID, current.agentEpoch, metrics, time.Now().UTC()); err != nil {
					return status.Errorf(codes.InvalidArgument, "accept v2 resource sample: %v", err)
				}
				return nil
			default:
				return status.Errorf(codes.InvalidArgument, "unsupported resource schema_version=%d reason=unsupported_schema", metrics.GetSchemaVersion())
			}
		}
		// A batched manifest_shard_written event carries up to 64 shards, each
		// with its own database work in OnManifestShardWritten. Handle it before
		// taking the worker snapshot below: UpdateWorker writes that snapshot
		// back unconditionally, so a concurrent worker update (an operator
		// scheduling gate, a disconnect marking it unhealthy) that lands during
		// the batch would be reverted when the batch finishes. Batching widened
		// that read-modify-write window from one shard to the whole batch.
		if event.GetEventType() == "manifest_shard_written" {
			s.dispatchManifestShardWritten(event)
		}
		// Attribute progress: dispatch before the worker snapshot for the same
		// reason as the manifest batch above -- it does database work, and holding
		// no worker-state read-modify-write across it keeps a concurrent operator
		// update from being reverted.
		if progress := event.GetAttrsProgress(); progress != nil && s.OnAttrsProgress != nil {
			s.OnAttrsProgress(progress)
		}
		worker, ok := s.store.GetWorker(current.workerID)
		if !ok {
			return status.Error(codes.NotFound, "worker registration disappeared")
		}
		before := heartbeatVisibleState(worker)
		worker.LastSeen = time.Now().UTC()
		if health := event.GetHealthEvent(); health != nil {
			forced := s.serverForcedUnhealthy(worker)
			if !forced {
				worker.HealthState = health.GetHealthState()
				worker.HealthReason = health.GetHealthReason()
				// The Agent only knows about healthy and degraded. Any
				// non-healthy local state (draining, unavailable local
				// storage, ...) is "not usable" from the Server's point of
				// view, so collapse it to unhealthy with the Agent's reason.
				if worker.HealthState != "" && worker.HealthState != "healthy" {
					worker.HealthState = "unhealthy"
				}
			}
			if !forced && worker.SchedulingReason != "operator_disabled" && worker.SchedulingReason != "remote_config_pending" {
				worker.SchedulingState = health.GetSchedulingState()
				worker.SchedulingReason = health.GetSchedulingReason()
				worker.SchedulingDisabled = health.GetSchedulingState() != "enabled"
			}
			// A failed or aging local mount snapshot must not stick until the
			// next reconnect: the worker is heartbeating, so re-enqueue the
			// query through the retry hook once the last attempt (successful
			// or not) is older than the retry interval. A failed probe retries
			// until it succeeds (a successful refresh clears the error and the
			// UI warning heals itself); a successful snapshot is re-probed
			// once per interval, so a mount removed later is reflected within
			// one interval instead of staying trusted until a reconnect.
			// LocalMountCheckedAt remains the sole throttle: at most one
			// re-probe per interval regardless of the last attempt's outcome.
			if s.OnMountCheckRetry != nil {
				if worker.LocalMountCheckedAt == nil || time.Since(*worker.LocalMountCheckedAt) >= localMountRetryInterval {
					s.OnMountCheckRetry(worker)
				}
			}
			if summary := health.GetStateSummary(); summary != nil {
				// Capture the Server-side pending version BEFORE the Agent's report
				// overwrites it: while the remote_config_pending marker is set, that
				// persisted value is the version the Server expects the Agent to apply.
				serverPendingVersion := worker.PendingConfigVersion
				worker.AvailableAgentVersion = agentcontract.ReleaseTag(summary.GetAvailableAgentVersion())
				worker.EffectiveConfigVersion = summary.GetEffectiveConfigVersion()
				worker.PendingConfigVersion = summary.GetPendingConfigVersion()
				// The Agent reports no in-flight config and already applies one. A
				// leftover remote_config_pending marker (e.g. from a restart window
				// that skipped the Execute rollback) is therefore stale and must not
				// keep the Worker unschedulable, which would otherwise show the
				// contradictory "config current but scheduling blocked by config
				// sync" state in the UI. The marker may only clear when the Agent
				// demonstrably applies the version the Server expects — while the
				// delivery command is still stuck in the Server outbox the Agent
				// legitimately reports the OLD effective version with no pending,
				// and clearing then would re-enable scheduling with stale remotes
				// that fail the Agent's RemoteConfigVersion fence. A missing
				// serverPendingVersion means the Server no longer expects any
				// version, so the marker is pure leftover. In-flight commands still
				// resolve through their config_apply_result event, which clears
				// idempotently.
				markerHeld := worker.SchedulingReason == "remote_config_pending" && worker.SchedulingDisabled
				cleared := false
				if summary.GetPendingConfigVersion() == "" && summary.GetEffectiveConfigVersion() != "" &&
					markerHeld &&
					(serverPendingVersion == "" || summary.GetEffectiveConfigVersion() == serverPendingVersion) {
					worker.SchedulingDisabled = false
					worker.SchedulingState = "enabled"
					worker.SchedulingReason = ""
					cleared = true
				}
				if markerHeld && !cleared && summary.GetPendingConfigVersion() == "" {
					// The marker stays and the Server still expects a delivery, but
					// the Agent's empty pending report just wiped that expectation
					// from the persisted row. Restoring it keeps the second
					// heartbeat from seeing an empty serverPendingVersion and
					// wrongly treating the marker as pure leftover — which would
					// re-enable scheduling with stale remotes exactly one heartbeat
					// after this one.
					worker.PendingConfigVersion = serverPendingVersion
				}
				// A persistently non-draining durable backlog means the server-side
				// cursor can no longer advance (gap in the sequence). Surface it in
				// the log so operators can reconcile instead of waiting silently.
				if backlog := int64(summary.GetPendingDurableEvents()); backlog > durableEventBacklogWarnThreshold {
					if current.warnedBacklog == 0 || backlog >= current.warnedBacklog*2 || backlog <= current.warnedBacklog/2 {
						s.logCtx(ctx).Warn("agentserver: Agent durable event backlog growing; the server cursor may be stuck on a sequence gap",
							zap.String("worker_id", current.workerID),
							zap.Int64("pending", backlog),
							zap.Uint64("last_sequence", summary.GetLastDurableSequence()))
						current.warnedBacklog = backlog
					}
				} else if current.warnedBacklog != 0 {
					current.warnedBacklog = 0
				}
			}
		}
		if metrics := event.GetResourceMetrics(); metrics != nil && metrics.GetSampledAt() != nil {
			sampledAt := metrics.GetSampledAt().AsTime()
			worker.MetricsSampledAt = &sampledAt
		}
		if eventType := event.GetEventType(); (eventType == "job_progress" || eventType == "job_running") && event.GetAttemptId() != "" {
			if progress := event.GetJobEvent().GetProgress(); progress != nil {
				if current.progress != nil {
					current.progress.offer(event.GetAttemptId(), progress)
				} else {
					s.writeJobProgress(ctx, current, event.GetAttemptId(), progress)
				}
			}
		}
		if err := s.store.UpdateWorkerHeartbeat(worker, current.connectionID); err != nil {
			return status.Errorf(codes.Internal, "refresh worker heartbeat: %v", err)
		}
		// LastSeen and MetricsSampledAt move on every heartbeat; publishing
		// those alone would turn each heartbeat into a broadcast.
		if heartbeatVisibleState(worker) != before {
			s.notifyWorkerChanged(current.workerID)
		}
		return nil
	}
	if event == nil || envelope.GetDeliveryClass() != agentv1.DeliveryClass_DELIVERY_CLASS_DURABLE || envelope.GetSequence() == 0 {
		return status.Error(codes.InvalidArgument, "expected a sequenced durable Event")
	}
	payload, err := eventPayload(event)
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "encode Event: %v", err)
	}
	commandID := ""
	if result := event.GetCommandResult(); result != nil {
		commandID = result.GetCommandId()
	}
	accepted, err := s.uow.AcceptDurableEvent(ctx, store.AcceptDurableEventParams{
		WorkerID: current.workerID, AgentEpoch: envelope.GetAgentEpoch(), DurableSequence: envelope.GetSequence(),
		EventID: event.GetEventId(), EventType: eventType(event), AttemptID: event.GetAttemptId(),
		AssignmentVersion: event.GetAssignmentVersion(), SchedulerEpoch: event.GetSchedulerEpoch(),
		CommandID: commandID, Payload: json.RawMessage(payload), ReceivedAt: time.Now().UTC(),
	})
	if err != nil {
		return status.Errorf(codes.FailedPrecondition, "persist durable Event: %v", err)
	}
	if accepted.GapSkipped {
		// The store advanced the contiguous cursor past sequences whose events
		// are permanently unavailable (the Agent replays its outbox every
		// second, so a hole still open after the skip threshold never closes).
		// Their effects are lost; surface the range so operators can reconcile.
		s.logCtx(ctx).Warn("agentserver: durable event gap skipped; missing events are unrecoverable and their effects are lost",
			zap.String("worker_id", current.workerID),
			zap.String("agent_epoch", envelope.GetAgentEpoch()),
			zap.Uint64("gap_from", accepted.GapFromSequence),
			zap.Uint64("gap_to", accepted.GapToSequence),
			zap.Uint64("cursor", accepted.LastContiguousSequence))
	}
	if accepted.WorkerChanged {
		s.notifyWorkerChanged(current.workerID)
	}
	if accepted.StaleTransitions > 0 {
		s.logStaleEvents(ctx, current.workerID, envelope.GetAgentEpoch(), accepted.StaleTransitions, accepted.LastContiguousSequence)
	}
	if s.OnAttemptUpdate != nil && !accepted.Duplicate && !accepted.OutcomeAlreadySettled && accepted.AttemptID != "" && terminalJobEvent(eventType(event)) {
		s.OnAttemptUpdate(accepted)
	}
	ack := &agentv1.Envelope{
		MessageId: uuid.NewString(), WorkerId: current.workerID, AgentEpoch: current.agentEpoch,
		DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_DURABLE, Timestamp: timestamppb.Now(),
		Payload: &agentv1.Envelope_Ack{Ack: &agentv1.Ack{
			Kind:            agentv1.AckKind_ACK_KIND_DURABLE_EVENT_CURSOR,
			EventAgentEpoch: envelope.GetAgentEpoch(), LastContiguousSequence: accepted.LastContiguousSequence,
		}},
	}
	select {
	case current.outbound <- ack:
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

// QueryAttemptLogs sends an in-memory best-effort query over a connected
// Agent stream. It deliberately does not use Deliver/Execute because log
// polling must not create durable commands, receipts, or outbox records.
func (s *Server) QueryAttemptLogs(ctx context.Context, workerID string, query *agentv1.QueryRcloneLogs) (*agentv1.LogQueryResult, error) {
	if s.epoch.Load() == 0 {
		return nil, status.Error(codes.Unavailable, "Server is standby")
	}
	if query == nil || query.GetAttemptId() == "" {
		return nil, status.Error(codes.InvalidArgument, "attempt ID is required")
	}
	s.mu.Lock()
	current := s.sessions[workerID]
	s.mu.Unlock()
	if current == nil {
		return nil, status.Error(codes.Unavailable, "worker is not connected")
	}
	if !current.attemptLogs {
		return nil, status.Error(codes.FailedPrecondition, "Agent does not support attempt logs")
	}
	// A reconnect may replace the session between the lookup and publication.
	// Recheck ownership so an old outbound channel cannot turn into a timeout.
	s.mu.Lock()
	stillCurrent := s.sessions[workerID] == current
	s.mu.Unlock()
	if !stillCurrent {
		return nil, status.Error(codes.Unavailable, "worker connection was replaced")
	}
	key := workerID + "\x00" + query.GetAttemptId() + "\x00" + query.GetCursor()
	s.logMu.Lock()
	if queryID, ok := s.logQueryByKey[key]; ok {
		waiter := s.logQueries[queryID]
		s.logMu.Unlock()
		return s.awaitLogQuery(ctx, waiter)
	}
	now := time.Now()
	if s.logActiveByWorker[workerID] >= 2 {
		s.logMu.Unlock()
		return nil, status.Error(codes.ResourceExhausted, "worker log query concurrency limit reached")
	}
	if last := s.logLastByWorker[workerID]; !last.IsZero() && now.Sub(last) < 500*time.Millisecond {
		s.logMu.Unlock()
		return nil, status.Error(codes.ResourceExhausted, "worker log query rate limited")
	}
	queryID := uuid.NewString()
	copyQuery := proto.Clone(query).(*agentv1.QueryRcloneLogs)
	copyQuery.QueryId = queryID
	waiter := &logQueryWaiter{workerID: workerID, key: key, done: make(chan struct{})}
	s.logQueries[queryID] = waiter
	s.logQueryByKey[key] = queryID
	s.logActiveByWorker[workerID]++
	s.logLastByWorker[workerID] = now
	s.logMu.Unlock()
	// A caller may disconnect while another browser is coalesced onto the same
	// query. Keep the shared waiter alive until the Agent answers, then bound a
	// lost response independently of any one HTTP request context.
	time.AfterFunc(5*time.Second, func() { s.finishLogQuery(queryID, nil) })
	envelope := &agentv1.Envelope{MessageId: uuid.NewString(), WorkerId: current.workerID, AgentEpoch: current.agentEpoch,
		DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT, Timestamp: timestamppb.Now(),
		Payload: &agentv1.Envelope_Command{Command: &agentv1.Command{Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER, AttemptId: copyQuery.GetAttemptId(), Action: &agentv1.Command_QueryRcloneLogs{QueryRcloneLogs: copyQuery}}}}
	select {
	case current.outbound <- envelope:
	case <-current.close:
		s.finishLogQuery(queryID, nil)
		return nil, status.Error(codes.Unavailable, "worker connection closed")
	case <-ctx.Done():
		s.finishLogQuery(queryID, nil)
		return nil, ctx.Err()
	}
	return s.awaitLogQuery(ctx, waiter)
}

func (s *Server) awaitLogQuery(ctx context.Context, waiter *logQueryWaiter) (*agentv1.LogQueryResult, error) {
	if waiter == nil {
		return nil, status.Error(codes.Unavailable, "log query is unavailable")
	}
	select {
	case <-waiter.done:
		if waiter.result == nil {
			return nil, status.Error(codes.Unavailable, "log query did not complete")
		}
		return waiter.result, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *Server) resolveLogQuery(result *agentv1.LogQueryResult) {
	if result == nil || result.GetQueryId() == "" {
		return
	}
	s.finishLogQuery(result.GetQueryId(), result)
}

func (s *Server) finishLogQuery(queryID string, result *agentv1.LogQueryResult) {
	s.logMu.Lock()
	defer s.logMu.Unlock()
	s.finishLogQueryLocked(queryID, result)
}

func (s *Server) finishLogQueryLocked(queryID string, result *agentv1.LogQueryResult) {
	waiter, ok := s.logQueries[queryID]
	if !ok {
		return
	}
	delete(s.logQueries, queryID)
	delete(s.logQueryByKey, waiter.key)
	if s.logActiveByWorker[waiter.workerID] > 1 {
		s.logActiveByWorker[waiter.workerID]--
	} else {
		delete(s.logActiveByWorker, waiter.workerID)
	}
	waiter.result = result
	close(waiter.done)
}

func (s *Server) acceptResultChunk(ctx context.Context, current *session, envelope *agentv1.Envelope) (*agentv1.Envelope, error) {
	chunk := envelope.GetResultChunk()
	results, ok := s.uow.(store.AgentResultStore)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "Server result persistence is unavailable")
	}
	accepted, err := results.AcceptResultChunk(ctx, store.AcceptResultChunkParams{
		ResultID: chunk.GetResultId(), WorkerID: current.workerID, CommandID: envelope.GetCommandId(),
		ResultType: chunk.GetResultType(), ContentType: chunk.GetContentType(),
		ChunkIndex: chunk.GetChunkIndex(), Data: append([]byte(nil), chunk.GetData()...),
		Checksum: append([]byte(nil), chunk.GetChecksum()...), EndOfFile: chunk.GetEndOfFile(),
		TotalChunks: chunk.GetTotalChunks(), TotalBytes: chunk.GetTotalBytes(), ReceivedAt: time.Now().UTC(),
	})
	if err != nil {
		// A result whose command or session no longer exists can never be
		// persisted. Failing the stream here wedges the Agent: it replays the
		// same unacked chunk on every reconnect and the session dies each time.
		// Tell it to drop the local result instead.
		if errors.Is(err, store.ErrResultCommandGone) || errors.Is(err, store.ErrResultSessionGone) {
			s.logCtx(ctx).Warn("agentserver: dropping an orphaned result chunk",
				zap.String("worker_id", current.workerID),
				zap.String("result_id", chunk.GetResultId()),
				zap.String("command_id", envelope.GetCommandId()),
				logging.Err(err))
			return &agentv1.Envelope{
				MessageId: uuid.NewString(), CommandId: envelope.GetCommandId(), WorkerId: current.workerID,
				AgentEpoch: current.agentEpoch, DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_DURABLE,
				Timestamp: timestamppb.Now(),
				Payload: &agentv1.Envelope_ResultLost{ResultLost: &agentv1.ResultLost{
					ResultId: chunk.GetResultId(),
					Error: &agentv1.ErrorDetail{
						Code:             agentv1.ErrorCode_ERROR_CODE_RESULT_LOST,
						Category:         "server",
						Stage:            "persist_result",
						TechnicalMessage: err.Error(),
					},
				}},
			}, nil
		}
		return nil, status.Errorf(codes.FailedPrecondition, "persist result chunk: %v", err)
	}
	if !accepted.HasContiguousChunk {
		return nil, nil
	}
	return &agentv1.Envelope{
		MessageId: uuid.NewString(), WorkerId: current.workerID, AgentEpoch: current.agentEpoch,
		DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_DURABLE, Timestamp: timestamppb.Now(),
		Payload: &agentv1.Envelope_ResultAck{ResultAck: &agentv1.ResultAck{
			ResultId: chunk.GetResultId(), LastContiguousChunk: accepted.LastContiguousChunk,
		}},
	}, nil
}

func terminalJobEvent(eventType string) bool {
	return eventType == "job_succeeded" || eventType == "job_failed" ||
		eventType == "job_canceled" || eventType == "job_interrupted"
}

func terminalAttemptResult(state agentcontract.ServerAttemptState) bool {
	return state == agentcontract.ServerAttemptSucceeded || state == agentcontract.ServerAttemptFailed ||
		state == agentcontract.ServerAttemptCanceled || state == agentcontract.ServerAttemptInterrupted
}

// Deliver sends one already-persisted command over the worker's current
// primary-owned stream. Persisting pending->sent happens before publication.
func (s *Server) Deliver(ctx context.Context, workerID, commandID string, command *agentv1.Command) error {
	if s.epoch.Load() == 0 {
		return status.Error(codes.Unavailable, "Server is standby")
	}
	s.mu.Lock()
	current := s.sessions[workerID]
	s.mu.Unlock()
	if current == nil {
		return status.Error(codes.Unavailable, "worker is not connected")
	}
	current.dispatchMu.Lock()
	defer current.dispatchMu.Unlock()
	s.mu.Lock()
	stillCurrent := s.sessions[workerID] == current
	s.mu.Unlock()
	if !stillCurrent {
		return status.Error(codes.Unavailable, "worker connection was replaced")
	}
	now := time.Now().UTC()
	delivered, err := s.uow.RecordCommandDelivery(ctx, store.RecordCommandDeliveryParams{
		CommandID: commandID, ConnectionID: current.connectionID, NextRetryAt: now.Add(time.Second), UpdatedAt: now,
	})
	if err != nil {
		return err
	}
	if !delivered {
		return fmt.Errorf("command %s is not eligible for delivery", commandID)
	}
	return s.publish(ctx, current, commandID, "", command)
}

func (s *Server) publish(ctx context.Context, current *session, commandID, commandType string, command *agentv1.Command) error {
	envelope, err := s.commandEnvelope(current, commandID, commandType, command)
	if err != nil {
		return err
	}
	return current.sendCommand(ctx, envelope)
}

func (s *Server) commandEnvelope(current *session, commandID, commandType string, command *agentv1.Command) (*agentv1.Envelope, error) {
	envelope := &agentv1.Envelope{
		MessageId: uuid.NewString(), CommandId: commandID, WorkerId: current.workerID, AgentEpoch: current.agentEpoch,
		DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_DURABLE, Timestamp: timestamppb.Now(),
		Payload: &agentv1.Envelope_Command{Command: command},
	}
	// A command that exceeds the envelope limit would fail stream.Send, whose
	// error ends the whole Connect session: the Agent reconnects, delivery
	// retries the same command, and the Worker never comes back. One oversized
	// command must cost that command, not the Worker.
	//
	// Measure the message actually sent (ConnectResponse), not just the nested
	// Envelope: the outer tag and length prefix are a few bytes, and at the
	// boundary those bytes are the difference between a delivered command and
	// the ResourceExhausted this guard exists to prevent.
	size := commandResponseBytes(envelope)
	if limit := s.MaxEnvelopeBytes(); size > limit {
		s.log().Error("agentserver: Agent command too large; failing the command instead of dropping the session",
			zap.String("worker_id", current.workerID),
			zap.String("command_id", commandID),
			zap.String("action", describeCommand(command, commandType)),
			zap.Int("size", size),
			zap.Int("limit", limit))
		return nil, errCommandTooLarge
	}
	return envelope, nil
}

func (current *session) sendCommand(ctx context.Context, envelope *agentv1.Envelope) error {
	select {
	case current.outbound <- envelope:
		return nil
	case <-current.close:
		return status.Error(codes.Unavailable, "worker connection closed")
	case <-ctx.Done():
		return ctx.Err()
	}
}

// commandResponseBytes is the encoded size of the message the Server actually
// sends. gRPC enforces MaxSendMsgSize on ConnectResponse, so measuring only the
// nested Envelope would leave the outer tag and length prefix unchecked.
func commandResponseBytes(envelope *agentv1.Envelope) int {
	return proto.Size(&agentv1.ConnectResponse{Envelope: envelope})
}

// DefaultMaxEnvelopeBytes is the gRPC message limit for the Agent control
// plane. It is the single source of truth for three places that must agree:
// the gRPC server options, the value advertised to Agents in ServerHello, and
// the publish-time size check. A mismatch between them is what let a 6 MB
// command reach stream.Send and tear down the session.
const DefaultMaxEnvelopeBytes = 4 << 20

// MaxEnvelopeBytes is the effective limit for this server. Zero means
// DefaultMaxEnvelopeBytes; the composition root sets it from config so an
// operator can raise it for a deployment with unusually large commands.
func (s *Server) MaxEnvelopeBytes() int {
	if s.maxEnvelopeBytes > 0 {
		return s.maxEnvelopeBytes
	}
	return DefaultMaxEnvelopeBytes
}

// SetMaxEnvelopeBytes overrides the limit. Values below 1 are ignored.
func (s *Server) SetMaxEnvelopeBytes(n int) {
	if n > 0 {
		s.maxEnvelopeBytes = n
	}
}

// errCommandTooLarge marks a command that cannot be delivered at all. Callers
// treat it as terminal for that command so the session survives.
var errCommandTooLarge = errors.New("command payload exceeds the envelope limit")

// commandTooLargeUserMessage is shown on the shard and command records.
const commandTooLargeUserMessage = "命令负载超过传输上限，无法下发"

// RunDelivery retries persisted pending/sent/unknown commands while this
// process remains primary. Each reconnect resets a new three-attempt round.
func (s *Server) RunDelivery(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 250 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	cleanupTicker := time.NewTicker(time.Minute)
	defer cleanupTicker.Stop()
	for {
		for _, workerID := range s.connectedWorkers() {
			if err := s.dispatchWorker(ctx, workerID); err != nil && ctx.Err() == nil {
				s.logCtx(ctx).Error("agentserver: Agent command dispatch failed",
					zap.String("worker_id", workerID),
					logging.Err(err))
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-cleanupTicker.C:
			if cleaner, ok := s.uow.(interface {
				CleanupExpiredResults(context.Context, time.Time) (int64, error)
			}); ok {
				if removed, err := cleaner.CleanupExpiredResults(ctx, time.Now().UTC()); err != nil {
					s.logCtx(ctx).Error("agentserver: Agent result TTL cleanup failed", logging.Err(err))
				} else if removed > 0 {
					s.logCtx(ctx).Info("agentserver: Agent result TTL cleanup removed expired sessions",
						zap.Int64("removed", removed))
				}
			}

		}
	}
}

func (s *Server) connectedWorkers() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	workers := make([]string, 0, len(s.sessions))
	for workerID := range s.sessions {
		workers = append(workers, workerID)
	}
	return workers
}

func (s *Server) dispatchWorker(ctx context.Context, workerID string) error {
	if s.epoch.Load() == 0 {
		return nil
	}
	s.mu.Lock()
	dispatchSession := s.sessions[workerID]
	s.mu.Unlock()
	if dispatchSession == nil {
		return nil
	}
	dispatchSession.dispatchMu.Lock()
	var failedAttempts []store.AcceptDurableEventResult
	defer func() {
		dispatchSession.dispatchMu.Unlock()
		if s.OnAttemptUpdate == nil {
			return
		}
		for _, result := range failedAttempts {
			s.OnAttemptUpdate(result)
		}
	}()
	s.mu.Lock()
	stillCurrent := s.sessions[workerID] == dispatchSession
	s.mu.Unlock()
	if !stillCurrent {
		return nil
	}
	commands, err := s.uow.ListCommandsForDelivery(ctx, store.ListCommandsForDeliveryParams{
		WorkerID: workerID, ConnectionID: dispatchSession.connectionID, Now: time.Now().UTC(), Limit: 32,
	})
	if err != nil {
		return err
	}
	for _, persisted := range commands {
		command, err := decodeCommand(persisted)
		if err != nil {
			s.logCtx(ctx).Error("agentserver: decoding the Agent command failed",
				zap.String("worker_id", workerID),
				zap.String("command_id", persisted.CommandID),
				logging.Err(err))
			continue
		}
		s.mu.Lock()
		current := s.sessions[workerID]
		s.mu.Unlock()
		if current != dispatchSession {
			return nil
		}
		now := time.Now().UTC()
		if command.GetRcloneExecution() != nil || (current.independentRCD && (command.GetUpgradeAgent() != nil || command.GetStopJob() != nil || (persisted.BoundToStateStore && (usesCopySteps(command) || command.GetCancelManifestOperation() != nil)))) {
			if generation := s.epoch.Load(); generation >= command.SchedulerEpoch {
				command.SchedulerEpoch = generation
			} else {
				return nil
			}
		}
		// Check before claiming a pending start. After a delivery was recorded
		// another session might already have submitted the same assignment.
		envelope, err := s.commandEnvelope(current, persisted.CommandID, persisted.CommandType, command)
		if err != nil {
			if update, ok := s.failUndeliverableCommand(ctx, current.workerID, persisted.CommandID, err); ok {
				failedAttempts = append(failedAttempts, update)
			}
			continue
		}
		backoff := time.Second << min(persisted.RetryCount, 2)
		if command.GetUpgradeAgent() != nil {
			backoff = time.Second << min(persisted.RetryCount, 6)
		}
		claimed, err := s.uow.RecordCommandDelivery(ctx, store.RecordCommandDeliveryParams{
			CommandID: persisted.CommandID, ConnectionID: dispatchSession.connectionID, NextRetryAt: now.Add(backoff), UpdatedAt: now,
		})
		if err != nil {
			return err
		}
		if !claimed {
			continue
		}
		if err := current.sendCommand(ctx, envelope); err != nil {
			return err
		}
	}
	return nil
}

func usesCopySteps(command *agentv1.Command) bool {
	return command.GetCopyFile() != nil || command.GetSplitManifest() != nil ||
		command.GetBuildListManifest() != nil || command.GetBuildDiffInventory() != nil ||
		command.GetBuildDiffManifest() != nil || command.GetMeasureSourceSize().GetSampleOnly()
}

func decodeCommand(persisted store.AgentCommand) (*agentv1.Command, error) {
	command := &agentv1.Command{}
	if err := protojson.Unmarshal(persisted.Payload, command); err != nil || command.GetAction() == nil {
		switch persisted.CommandType {
		case "start_copy":
			var payload struct {
				SourceFS      string   `json:"source_fs"`
				DestinationFS string   `json:"destination_fs"`
				Source        string   `json:"source"`
				Destination   string   `json:"destination"`
				Paths         []string `json:"paths"`
				Directories   []string `json:"directories"`
				Bandwidth     string   `json:"bandwidth_limit"`
				Transfers     uint32   `json:"transfers"`
				Checkers      uint32   `json:"checkers"`
			}
			if err := json.Unmarshal(persisted.Payload, &payload); err != nil {
				return nil, err
			}
			if payload.SourceFS == "" {
				payload.SourceFS = payload.Source
			}
			if payload.DestinationFS == "" {
				payload.DestinationFS = payload.Destination
			}
			command.Action = &agentv1.Command_StartCopy{StartCopy: &agentv1.StartCopy{
				SourceFs: payload.SourceFS, DestinationFs: payload.DestinationFS,
				Paths: payload.Paths, Directories: payload.Directories,
				BandwidthLimit: payload.Bandwidth, Transfers: payload.Transfers, Checkers: payload.Checkers,
			}}
		case "stop_job":
			var payload struct {
				Reason string `json:"reason"`
			}
			if err := json.Unmarshal(persisted.Payload, &payload); err != nil {
				return nil, err
			}
			command.Action = &agentv1.Command_StopJob{StopJob: &agentv1.StopJob{Reason: payload.Reason}}
		case "request_snapshot":
			command.Action = &agentv1.Command_RequestSnapshot{RequestSnapshot: &agentv1.RequestSnapshot{}}
		case "start_size":
			var payload agentv1.StartSize
			if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(persisted.Payload, &payload); err != nil {
				return nil, err
			}
			command.Action = &agentv1.Command_StartSize{StartSize: &payload}
		case "list":
			var payload agentv1.StartList
			if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(persisted.Payload, &payload); err != nil {
				return nil, err
			}
			command.Action = &agentv1.Command_StartList{StartList: &payload}
		case "list_top_level":
			var payload agentv1.StartListTopLevel
			if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(persisted.Payload, &payload); err != nil {
				return nil, err
			}
			command.Action = &agentv1.Command_StartListTopLevel{StartListTopLevel: &payload}
		case "read_file":
			var payload agentv1.StartList
			if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(persisted.Payload, &payload); err != nil {
				return nil, err
			}
			command.Action = &agentv1.Command_StartList{StartList: &payload}
		case "copy_file":
			var payload agentv1.CopyFile
			if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(persisted.Payload, &payload); err != nil {
				return nil, err
			}
			command.Action = &agentv1.Command_CopyFile{CopyFile: &payload}
		case "stat_path":
			// Legacy durable stat_path payload shape, written before
			// GET /api/fs/stat moved to the transient stat_query path. Current
			// Servers never create this command; decode it only so a command
			// persisted by an older Server can still be replayed after a
			// rolling upgrade or rollback.
			var payload agentv1.StatPath
			if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(persisted.Payload, &payload); err != nil {
				return nil, err
			}
			command.Action = &agentv1.Command_StatPath{StatPath: &payload}
		case "get_job_status":
			command.Action = &agentv1.Command_GetJobStatus{GetJobStatus: &agentv1.GetJobStatus{}}
		case "get_progress":
			command.Action = &agentv1.Command_GetProgress{GetProgress: &agentv1.GetProgress{}}
		case "ping":
			command.Action = &agentv1.Command_Ping{Ping: &agentv1.Ping{}}
		case "split_manifest":
			var payload agentv1.SplitManifest
			if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(persisted.Payload, &payload); err != nil {
				return nil, err
			}
			command.Action = &agentv1.Command_SplitManifest{SplitManifest: &payload}
		case "update_remote_config":
			var payload agentv1.UpdateRemoteConfig
			if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(persisted.Payload, &payload); err != nil {
				return nil, err
			}
			command.Action = &agentv1.Command_UpdateRemoteConfig{UpdateRemoteConfig: &payload}
		default:
			return nil, fmt.Errorf("unsupported persisted command type %q", persisted.CommandType)
		}
	}
	command.Scope = commandScope(persisted.CommandScope)
	command.SchedulerEpoch = persisted.SchedulerEpoch
	if command.GetAssignmentSchedulerEpoch() == 0 {
		command.AssignmentSchedulerEpoch = persisted.SchedulerEpoch
	}
	command.AssignmentVersion = persisted.AssignmentVersion
	command.AttemptId = persisted.AttemptID
	command.PayloadHash = append([]byte(nil), persisted.PayloadHash...)
	if persisted.Deadline != nil {
		command.Deadline = timestamppb.New(*persisted.Deadline)
	}
	return command, nil
}

func snapshotAttemptState(state agentv1.JobState) (agentcontract.ServerAttemptState, bool) {
	switch state {
	case agentv1.JobState_JOB_STATE_RECEIVED:
		return agentcontract.ServerAttemptAssigned, true
	case agentv1.JobState_JOB_STATE_STARTING:
		return agentcontract.ServerAttemptStarting, true
	case agentv1.JobState_JOB_STATE_RUNNING:
		return agentcontract.ServerAttemptRunning, true
	case agentv1.JobState_JOB_STATE_UNKNOWN:
		return agentcontract.ServerAttemptUnknown, true
	case agentv1.JobState_JOB_STATE_STOPPING:
		return agentcontract.ServerAttemptStopping, true
	case agentv1.JobState_JOB_STATE_SUCCEEDED:
		return agentcontract.ServerAttemptSucceeded, true
	case agentv1.JobState_JOB_STATE_FAILED:
		return agentcontract.ServerAttemptFailed, true
	case agentv1.JobState_JOB_STATE_CANCELED:
		return agentcontract.ServerAttemptCanceled, true
	case agentv1.JobState_JOB_STATE_INTERRUPTED:
		return agentcontract.ServerAttemptInterrupted, true
	default:
		return "", false
	}
}

func commandScope(value string) agentv1.CommandScope {
	switch value {
	case "attempt":
		return agentv1.CommandScope_COMMAND_SCOPE_ATTEMPT
	case "config":
		return agentv1.CommandScope_COMMAND_SCOPE_CONFIG
	case "runtime":
		return agentv1.CommandScope_COMMAND_SCOPE_RUNTIME
	default:
		return agentv1.CommandScope_COMMAND_SCOPE_WORKER
	}
}

// Keep the in-process session swap in the same order as database claims,
// including overlapping reconnects from the same Worker.
func (s *Server) claimSession(ctx context.Context, worker *model.Worker, hello *agentv1.WorkerHello, current *session) (*session, error) {
	lock := &s.registration[sha256.Sum256([]byte(worker.ID))[0]]
	lock.Lock()
	defer lock.Unlock()
	if err := s.store.RegisterWorker(worker); err != nil {
		return nil, status.Errorf(codes.Internal, "register worker: %v", err)
	}
	connected, err := s.uow.UpdateConnectionCAS(ctx, store.UpdateConnectionParams{
		WorkerID: worker.ID, ConnectionID: current.connectionID, AgentEpoch: current.agentEpoch,
		AvailableAgentVersion: worker.AvailableAgentVersion,
		NodeUID:               hello.GetNodeUid(), StateStoreID: worker.StateStoreID, AgentVersion: hello.GetAgentVersion(), RcloneVersion: hello.GetRcloneVersion(),
		RcloneInstanceID: hello.GetRcloneInstanceId(), ProtocolVersion: hello.GetProtocolVersion(),
		Capabilities: append([]string(nil), hello.GetCapabilities()...),
		HealthState:  worker.HealthState, HealthReason: worker.HealthReason, Connected: true, UpdatedAt: time.Now().UTC(),
	})
	if err != nil || !connected {
		return nil, status.Errorf(codes.Aborted, "claim worker connection: connected=%t err=%v", connected, err)
	}
	return s.install(current), nil
}

func (s *Server) install(current *session) *session {
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.sessions[current.workerID]
	s.sessions[current.workerID] = current
	return old
}

func (s *Server) remove(current *session) {
	s.disconnect(current, store.DisconnectWorkerParams{WorkerID: current.workerID, ConnectionID: current.connectionID, AgentEpoch: current.agentEpoch, UpdatedAt: time.Now().UTC(), MarkUnhealthy: true})
}

func (s *Server) disconnect(current *session, params store.DisconnectWorkerParams) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	updated, err := s.store.DisconnectWorkerSession(ctx, params)
	if err != nil {
		s.log().Warn("agentserver: disconnect", zap.String("worker_id", params.WorkerID), logging.Err(err))
	}
	// A stream that has actually closed must leave the registry even if PG is
	// unavailable. A sweep can only close the stream its conditional write won.
	if current != nil && (params.StaleBefore == nil || updated) {
		s.mu.Lock()
		removed := s.sessions[params.WorkerID] == current
		if removed {
			delete(s.sessions, params.WorkerID)
		}
		s.mu.Unlock()
		if removed {
			current.stop()
			s.failWorkerLogQueries(params.WorkerID)
			s.failSessionStatQueries(current)
		}
	}
	if !updated {
		return
	}
	if s.resources != nil {
		s.resources.SetConnected(params.WorkerID, params.AgentEpoch, false)
	}
	if s.OnWorkerDisconnected != nil {
		if worker, ok := s.store.GetWorker(params.WorkerID); ok && worker.ConnectionState == "disconnected" {
			s.OnWorkerDisconnected(worker)
		}
	}
}

func (s *Server) failWorkerLogQueries(workerID string) {
	s.logMu.Lock()
	defer s.logMu.Unlock()
	for queryID, waiter := range s.logQueries {
		if waiter.workerID == workerID {
			s.finishLogQueryLocked(queryID, nil)
		}
	}
}

func (s *session) stop() {
	s.closeOnce.Do(func() {
		close(s.close)
		if s.cancel != nil {
			s.cancel()
		}
	})
}

// contextOr returns the session context when one was installed by Connect.
// Tests build sessions directly and pass an explicit context instead.
func (s *session) contextOr(fallback context.Context) context.Context {
	if s.ctx != nil {
		return s.ctx
	}
	return fallback
}

// done returns the session context's Done channel, or nil when no context was
// installed. A nil channel blocks forever in a select, which preserves the
// test-only sessions' behavior.
func (s *session) done() <-chan struct{} {
	if s.ctx != nil {
		return s.ctx.Done()
	}
	return nil
}

// enqueueAck writes a Server acknowledgement to the control outbound queue.
// The queue is drained by connectSendLoop, not by the handler that calls this
// function, so a full queue cannot deadlock the receive loop. stop() and
// context cancellation still unblock it.
func (s *Server) enqueueAck(ctx context.Context, current *session, ack *agentv1.Envelope) error {
	select {
	case current.outbound <- ack:
		return nil
	case <-current.close:
		return status.Error(codes.Aborted, "connection closed")
	case <-ctx.Done():
		return ctx.Err()
	}
}

// pendingSendError returns a send error already recorded by a stream writer, if
// any. Writers report into a one-element channel before tearing the session
// down, so checking it on the close paths keeps the real cause from losing a
// random select against the generic teardown status.
func pendingSendError(errs <-chan error) error {
	select {
	case err := <-errs:
		return err
	default:
		return nil
	}
}

// connectSendLoop is the only writer of the control stream after the initial
// handshake. Keeping stream.Send out of the receive loop means a slow or
// blocked client applies backpressure to this goroutine, not to Recv.
func (s *Server) connectSendLoop(current *session, stream agentv1.AgentControlService_ConnectServer, errs chan<- error) {
	for {
		select {
		case <-current.close:
			return
		case <-current.done():
			return
		case message := <-current.outbound:
			if err := stream.Send(&agentv1.ConnectResponse{Envelope: message}); err != nil {
				select {
				case errs <- err:
				default:
				}
				current.stop()
				return
			}
		}
	}
}

// resultStreamSendLoop is the only writer of the ResultStream after the
// handshake. An ACK must not block the ResultStream receive loop.
func (s *Server) resultStreamSendLoop(ctx context.Context, current *session, stream agentv1.AgentControlService_ResultStreamServer, outbound <-chan *agentv1.Envelope, errs chan<- error) {
	for {
		select {
		case <-current.close:
			return
		case <-current.done():
			return
		case <-ctx.Done():
			return
		case message := <-outbound:
			if err := stream.Send(&agentv1.ResultStreamResponse{Envelope: message}); err != nil {
				select {
				case errs <- err:
				default:
				}
				return
			}
		}
	}
}

func (s *Server) enqueueResultMessage(ctx context.Context, current *session, outbound chan<- *agentv1.Envelope, errs <-chan error, message *agentv1.Envelope) error {
	select {
	case outbound <- message:
		return nil
	case <-current.close:
		return status.Error(codes.Aborted, "connection closed")
	case <-current.done():
		return ctx.Err()
	case err := <-errs:
		return err
	}
}

// dispatchManifestShardWritten forwards either a single shard event or a
// batch. The batch form is what a large split uses to keep its best-effort
// event count bounded.
func (s *Server) dispatchManifestShardWritten(event *agentv1.Event) {
	if event == nil || s.OnManifestShardWritten == nil {
		return
	}
	if written := event.GetManifestShardWritten(); written != nil {
		s.OnManifestShardWritten(written)
	}
	if batch := event.GetManifestShardsWritten(); batch != nil {
		for _, written := range batch.GetShards() {
			if written != nil {
				s.OnManifestShardWritten(written)
			}
		}
	}
}

func eventType(event *agentv1.Event) string {
	if event.GetEventType() != "" {
		return event.GetEventType()
	}
	if event.GetCommandResult() != nil {
		return "command_result"
	}
	job := event.GetJobEvent()
	if job == nil {
		return "event"
	}
	switch job.GetState() {
	case agentv1.JobState_JOB_STATE_RECEIVED:
		return "job_received"
	case agentv1.JobState_JOB_STATE_STARTING:
		return "job_starting"
	case agentv1.JobState_JOB_STATE_RUNNING:
		return "job_running"
	case agentv1.JobState_JOB_STATE_UNKNOWN:
		return "job_unknown"
	case agentv1.JobState_JOB_STATE_STOPPING:
		return "job_stopping"
	case agentv1.JobState_JOB_STATE_SUCCEEDED:
		return "job_succeeded"
	case agentv1.JobState_JOB_STATE_FAILED:
		return "job_failed"
	case agentv1.JobState_JOB_STATE_CANCELED:
		return "job_canceled"
	case agentv1.JobState_JOB_STATE_INTERRUPTED:
		return "job_interrupted"
	default:
		return "job_event"
	}
}

func eventPayload(event *agentv1.Event) ([]byte, error) {
	marshal := protojson.MarshalOptions{UseProtoNames: true}.Marshal
	switch {
	case event.GetJobEvent() != nil:
		return marshal(event.GetJobEvent())
	case event.GetCommandResult() != nil:
		return marshal(event.GetCommandResult())
	case event.GetConfigApplyResult() != nil:
		return marshal(event.GetConfigApplyResult())
	case event.GetHealthEvent() != nil:
		return marshal(event.GetHealthEvent())
	case event.GetResourceMetrics() != nil:
		return marshal(event.GetResourceMetrics())
	default:
		return nil, fmt.Errorf("event body is missing")
	}
}

// describeCommand names a command for logs, preferring the persisted command
// type and falling back to the action carried on the wire.
func describeCommand(command *agentv1.Command, commandType string) string {
	if commandType != "" {
		return commandType
	}
	if command == nil || command.GetAction() == nil {
		return "unknown"
	}
	return fmt.Sprintf("%T", command.GetAction())
}

// failUndeliverableCommand closes a command that can never be sent. For an
// attempt-scoped command the store also terminalizes the attempt and shard and
// releases the worker's capacity in the same transaction; without that the
// shard would sit in "assigned" forever and keep consuming a concurrency slot.
// It returns the scheduler update instead of invoking it: the caller holds the
// per-session dispatch lock, and the scheduler callback runs store and task
// queries that must not block command delivery for every worker.
func (s *Server) failUndeliverableCommand(ctx context.Context, workerID, commandID string, reason error) (store.AcceptDurableEventResult, bool) {
	s.logCtx(ctx).Error("agentserver: Agent command undeliverable",
		zap.String("worker_id", workerID),
		zap.String("command_id", commandID),
		logging.Err(reason))
	// Encoding a map[string]string cannot fail.
	detail, _ := json.Marshal(map[string]string{
		"reason":            "command_too_large",
		"user_message":      commandTooLargeUserMessage,
		"technical_message": reason.Error(),
	})
	result, err := s.uow.FailUndeliverableCommand(ctx, store.FailUndeliverableCommandParams{
		CommandID: commandID, WorkerID: workerID, ErrorDetail: detail,
		UserMessage: commandTooLargeUserMessage, UpdatedAt: time.Now().UTC(),
	})
	if err != nil {
		s.logCtx(ctx).Error("agentserver: marking the undeliverable Agent command failed",
			zap.String("worker_id", workerID),
			zap.String("command_id", commandID),
			logging.Err(err))
		return store.AcceptDurableEventResult{}, false
	}
	if !result.AttemptTerminated {
		return store.AcceptDurableEventResult{}, false
	}
	return store.AcceptDurableEventResult{
		AttemptID: result.AttemptID, ShardID: result.ShardID, TaskID: result.TaskID,
		WorkerID: result.WorkerID, AttemptState: result.AttemptState, RetryDecided: result.RetryDecided,
	}, true
}
