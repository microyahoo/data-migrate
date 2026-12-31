package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/microyahoo/dataflux/internal/agentcontract"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agent/resource"
	"github.com/microyahoo/dataflux/internal/agentstate"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/rclonemodel"
)

const ProtocolVersion uint32 = 1

type ClientConfig struct {
	ReleaseMonitor    *ReleaseMonitor
	ServerAddress     string
	WorkerID          string
	AgentEpoch        string
	NodeUID           string
	Region            string
	AdvertisedIP      string
	AgentVersion      string
	RcloneVersion     string
	RcloneInstanceID  string
	Capabilities      []string
	ReconnectInitial  time.Duration
	ReconnectMax      time.Duration
	ReplayInterval    time.Duration
	HeartbeatInterval time.Duration
	ResourceCollector ResourceCollector
	// RebuildAfterFailures is the number of consecutive sessions that end with
	// an error before the underlying gRPC ClientConn is discarded and rebuilt.
	// A reused HTTP/2 connection can stay pinned to an ingress upstream that
	// has gone bad during a Server restart; only a fresh TCP/TLS connection gets
	// re-balanced onto a healthy route. Zero means the default.
	RebuildAfterFailures int
	DialOptions          []grpc.DialOption
	// MaxEnvelopeBytes is the gRPC receive limit for Server→Agent messages.
	// It must be at least the Server's server.max_envelope_bytes: gRPC's client
	// default is 4 MiB, and a Server configured to send larger commands would
	// otherwise have its message rejected locally and the session dropped.
	// Zero or negative uses the 4 MiB gRPC default.
	MaxEnvelopeBytes int64
	// Logger is the injected process logger (etcd-style). A missing logger panics
	// once logging.Setup has run; before Setup it falls back to Nop. cmd/agent
	// always passes logging.L().
	Logger *zap.Logger
}

type Client struct {
	cfg                    ClientConfig
	lg                     *zap.Logger
	state                  *agentstate.Store
	executor               *Executor
	bestEffort             chan *agentv1.Event
	bestEffortSeq          atomic.Uint64
	bestEffortSent         atomic.Uint64
	bestEffortDropped      atomic.Uint64
	bestEffortDropLoggedAt atomic.Int64
	connected              atomic.Bool
	resourcePending        atomic.Pointer[agentv1.Envelope]
	resourceNotify         chan struct{}
	resourceLatest         atomic.Pointer[agentv1.ResourceMetrics]
	resourceSamples        atomic.Uint64
	resourceErrors         atomic.Uint64
	resourceBytes          atomic.Uint64
	resourceDropped        atomic.Uint64
	statQueriesInFlight    atomic.Int64
	// stubMu guards stub, the current session's control-plane client used by
	// the executor to pull uploaded manifests. It is nil while disconnected.
	stubMu sync.RWMutex
	stub   agentv1.AgentControlServiceClient
}

type ResourceCollector interface {
	Detect(context.Context) (resource.Topology, error)
	Collect(context.Context, resource.Topology) (*agentv1.ResourceMetrics, error)
}

var supportedCapabilities = []string{
	"start_copy", "start_size", "list", "list_top_level", "copy_file",
	"read_file", "get_job_status", "get_progress", "ping", "update_remote_config",
	"stop_job", "request_snapshot", "split_manifest", "build_list_manifest",
	"build_diff_inventory", "build_diff_manifest", "durable_events",
	"paged_results", "result_stream", "resource_metrics_v2", "attempt_logs",
	"measure_source_size_v2", "split_manifest_plan", "stat_local", "stat_transient",
	// export_attrs 是数据洞察导出清单的属性采集阶段（lstat + 可选 MD5）。
	"export_attrs",
	agentcontract.ManifestUploadFetchCapability,
	agentcontract.ManifestDirCapability,
	agentcontract.ManifestDirGCCapability,
	agentcontract.InsightDirGCCapability,
}

// SupportedCapabilities returns the complete capability set advertised by the
// current Agent binary. Return a copy so callers cannot mutate the process-wide
// protocol declaration.
func SupportedCapabilities() []string {
	return append([]string(nil), supportedCapabilities...)
}

func NewClient(cfg ClientConfig, state *agentstate.Store, executor *Executor) (*Client, error) {
	if cfg.ServerAddress == "" || cfg.WorkerID == "" || cfg.AgentEpoch == "" || state == nil || executor == nil {
		return nil, fmt.Errorf("server address, worker identity, state and executor are required")
	}
	if cfg.ReconnectInitial <= 0 {
		cfg.ReconnectInitial = time.Second
	}
	if cfg.ReconnectMax <= 0 {
		cfg.ReconnectMax = 10 * time.Second
	}
	if cfg.ReplayInterval <= 0 {
		cfg.ReplayInterval = time.Second
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 15 * time.Second
	}
	c := &Client{cfg: cfg, lg: logging.ResolveLogger("agent client", cfg.Logger), state: state, executor: executor, bestEffort: make(chan *agentv1.Event, 128), resourceNotify: make(chan struct{}, 1)}
	executor.SetBestEffortSink(c.enqueueBestEffort)
	executor.SetManifestFetcher(c)
	return c, nil
}

// log returns the injected logger, falling back to a no-op logger so a Client
// built without a Config.Logger never panics.
func (c *Client) log() *zap.Logger {
	if c.lg == nil {
		return zap.NewNop()
	}
	return c.lg
}

// logCtx returns the injected logger with ctx's request fields attached. A
// logger carried in ctx (logging.WithLogger) still takes precedence.
func (c *Client) logCtx(ctx context.Context) *zap.Logger {
	return logging.FromContextOf(ctx, c.log())
}

func (c *Client) enqueueBestEffort(event *agentv1.Event) {
	if event == nil {
		return
	}
	select {
	case c.bestEffort <- event:
		return
	default:
	}
	// While the control session is down the queue stays full and every
	// progress event is dropped. Report the first drop and then one summary
	// per interval instead of one line per event: a wedged Agent otherwise
	// wrote >12 MB/hour to the journal.
	c.bestEffortDropped.Add(1)
	now := time.Now().UnixNano()
	last := c.bestEffortDropLoggedAt.Load()
	if now-last < int64(bestEffortDropLogInterval) ||
		!c.bestEffortDropLoggedAt.CompareAndSwap(last, now) {
		return
	}
	// The counter read here can trail the increment above under concurrent
	// drops; it is a diagnostic total, not an exact count.
	droppedTotal := c.bestEffortDropped.Load()
	c.log().Warn("agent best-effort event dropped",
		zap.String("event_type", event.GetEventType()),
		zap.String("attempt_id", event.GetAttemptId()),
		zap.Uint64("dropped_total", droppedTotal))
}

// statQueryExecutionTimeout is a safety cap for one transient stat query on
// the Agent. The Server owns the user-visible probe budget and stops waiting
// much earlier. A query carrying Command.deadline uses the tighter of that
// remaining budget and this default; a query without a deadline falls back to
// this value, keeping an abandoned rclone call from living forever.
const statQueryExecutionTimeout = 30 * time.Second

// defaultRebuildAfterFailures rebuilds the gRPC ClientConn after this many
// consecutive sessions that end with an error.
const defaultRebuildAfterFailures = 3

const resultStreamHandshakeTimeout = 5 * time.Second

// controlStreamHandshakeTimeout bounds the wait for ServerHello after
// WorkerHello. gRPC keepalive only verifies the HTTP/2 transport, so a backend
// that keeps the transport alive but never answers (an ingress accepting the
// stream while the old primary pod is gone) leaves Recv blocked forever. The
// Agent would then stop heartbeating and never retry.
//
// The Server answers only after RegisterWorker, UpdateConnectionCAS and
// ResetWorkerCommandDelivery, so a database that is slow during a primary
// switch must not be mistaken for a dead stream; 30s leaves room for those
// writes. It is a var so tests can shorten it.
var controlStreamHandshakeTimeout = 30 * time.Second

// bestEffortDropLogInterval bounds how often a full best-effort queue is
// reported. The queue fills within seconds when the control session is down
// while attempts keep producing progress events.
const bestEffortDropLogInterval = 30 * time.Second

// defaultRecvEnvelopeBytes is gRPC's default client receive limit.
const defaultRecvEnvelopeBytes = 4 << 20

// maxEnvelopeBytes is the receive limit actually in force. A zero or negative
// configuration falls back to the gRPC default, so the ServerHello comparison
// and the dial options cannot disagree about what the Agent accepts.
func (c *Client) maxEnvelopeBytes() int64 {
	if c.cfg.MaxEnvelopeBytes > 0 {
		return c.cfg.MaxEnvelopeBytes
	}
	return defaultRecvEnvelopeBytes
}

// envelopeLimitWarning reports a Server limit the Agent cannot accept. The
// caller must pass the effective (not configured) Agent limit.
func receiveLimitTooSmall(advertised, configured int64) bool {
	return advertised > configured
}

// dialOptions returns the configured dial options plus the receive limit the
// Server's commands require. Keeping this in one place means the initial dial
// and the post-failure rebuild cannot disagree.
func (c *Client) dialOptions() []grpc.DialOption {
	options := append([]grpc.DialOption(nil), c.cfg.DialOptions...)
	if len(options) == 0 {
		options = append(options, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	options = append(options, grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(int(c.maxEnvelopeBytes()))))
	return options
}

// Run reconnects until ctx is canceled. A stream failure never cancels local
// execution; durable events remain in SQLite and are replayed after reconnect.
func (c *Client) Run(ctx context.Context) error {
	options := c.dialOptions()
	rebuildAfter := c.cfg.RebuildAfterFailures
	if rebuildAfter <= 0 {
		rebuildAfter = defaultRebuildAfterFailures
	}
	conn, err := grpc.NewClient(c.cfg.ServerAddress, options...)
	if err != nil {
		return fmt.Errorf("configure Server connection: %w", err)
	}
	defer func() { _ = conn.Close() }()
	stub := agentv1.NewAgentControlServiceClient(conn)
	go c.resultCleanupLoop(ctx)
	go c.attemptPruneLoop(ctx)
	backoff := c.cfg.ReconnectInitial
	failedSessions := 0
	for ctx.Err() == nil {
		connected, sessionErr := c.runSession(ctx, stub)
		if ctx.Err() != nil {
			return nil
		}
		if sessionErr != nil {
			failedSessions++
		} else {
			failedSessions = 0
		}
		window, nextBackoff := reconnectWindow(backoff, c.cfg.ReconnectInitial, c.cfg.ReconnectMax, connected)
		delay := time.Duration(rand.Int63n(int64(window) + 1))
		if sessionErr != nil {
			c.logCtx(ctx).Warn("agent control connection ended; retrying",
				zap.String("server", c.cfg.ServerAddress),
				zap.Int("failed_sessions", failedSessions),
				zap.Float64("retry_delay_ms", float64(delay.Round(time.Millisecond))/float64(time.Millisecond)),
				logging.Err(sessionErr))
			// 404/text/plain from an ingress default backend is the signature of
			// a request that missed the gRPC route; make that actionable in logs.
			if status.Code(sessionErr) == codes.Unimplemented {
				c.logCtx(ctx).Warn("agent control connection got an HTTP 404/Unimplemented route hint",
					zap.String("server", c.cfg.ServerAddress),
					zap.Int("rebuild_after_failures", rebuildAfter))
			}
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
		backoff = nextBackoff
		// A pinned HTTP/2 connection can keep serving every retry from a bad
		// ingress upstream (404 from a plain-HTTP backend is a stream-level
		// error, so gRPC considers the transport healthy and never re-dials).
		// After repeated session failures discard the ClientConn so the next
		// attempt forces a fresh TCP/TLS connection and gets re-balanced.
		if failedSessions >= rebuildAfter {
			failedSessions = 0
			_ = conn.Close()
			conn, err = grpc.NewClient(c.cfg.ServerAddress, c.dialOptions()...)
			if err != nil {
				return fmt.Errorf("rebuild Server connection: %w", err)
			}
			stub = agentv1.NewAgentControlServiceClient(conn)
			c.logCtx(ctx).Warn("agent control connection rebuilt; forcing a fresh connection",
				zap.String("server", c.cfg.ServerAddress),
				zap.Int("failed_sessions", rebuildAfter))
		}
	}
	return nil
}

func reconnectWindow(current, initial, maximum time.Duration, connected bool) (time.Duration, time.Duration) {
	if connected {
		current = initial
	}
	next := current * 2
	if next > maximum {
		next = maximum
	}
	return current, next
}

func (c *Client) runSession(ctx context.Context, stub agentv1.AgentControlServiceClient) (bool, error) {
	c.setStub(stub)
	defer c.setStub(nil)
	c.connected.Store(false)
	c.logCtx(ctx).Debug("agent control stream opening",
		zap.String("server", c.cfg.ServerAddress),
		zap.String("worker_id", c.cfg.WorkerID))
	// Every stream opened for this session hangs off sessionCtx. The handshake
	// timer cancels it when ServerHello does not arrive, which also unblocks
	// the pending Recv so the reconnect loop can run again.
	sessionCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := stub.Connect(sessionCtx)
	if err != nil {
		return false, err
	}
	summary, err := c.stateSummary(ctx)
	if err != nil {
		return false, err
	}
	var stoppedGenerations, pendingOutcomeAttempts []string
	if c.executor.cfg.IndependentRCD {
		stoppedGenerations, err = c.state.StoppedRcloneGenerations(ctx, c.cfg.RcloneInstanceID)
		if err != nil {
			return false, err
		}
		if len(stoppedGenerations) > 0 {
			pendingOutcomeAttempts, err = c.state.PendingOutcomeAttemptIDs(ctx)
			if err != nil {
				return false, err
			}
		}
	}
	hello := &agentv1.Envelope{
		MessageId: uuid.NewString(), WorkerId: c.cfg.WorkerID, AgentEpoch: c.cfg.AgentEpoch,
		DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT, Timestamp: timestamppb.Now(),
		Payload: &agentv1.Envelope_WorkerHello{WorkerHello: &agentv1.WorkerHello{
			ProtocolVersion: ProtocolVersion, MinCompatibleVersion: ProtocolVersion,
			AgentVersion: c.cfg.AgentVersion, RcloneVersion: c.cfg.RcloneVersion,
			Capabilities: c.cfg.Capabilities, NodeUid: c.cfg.NodeUID, Region: c.cfg.Region,
			AdvertisedIp:     c.cfg.AdvertisedIP,
			RcloneInstanceId: c.cfg.RcloneInstanceID, StateSummary: summary, StateStoreId: c.executor.cfg.StateStoreID,
			RcloneUpgradeStoppedGenerations:     stoppedGenerations,
			RcloneUpgradePendingOutcomeAttempts: pendingOutcomeAttempts,
		}},
	}
	request := &agentv1.ConnectRequest{Envelope: hello}
	// The Server's limit arrives with ServerHello. If the upgrade report
	// would exceed the minimum supported limit, replay the outbox on this
	// connection and report the stopped generations on the next one.
	deferUpgrade := len(stoppedGenerations) > 0 && proto.Size(request) > agentcontract.MinServerEnvelopeBytes
	if deferUpgrade {
		hello.GetWorkerHello().RcloneUpgradeStoppedGenerations = nil
		hello.GetWorkerHello().RcloneUpgradePendingOutcomeAttempts = nil
	}
	if err := stream.Send(request); err != nil {
		return false, err
	}
	c.logCtx(ctx).Debug("agent WorkerHello sent",
		zap.String("worker_id", c.cfg.WorkerID),
		zap.String("agent_epoch", c.cfg.AgentEpoch),
		zap.String("rclone_instance", c.cfg.RcloneInstanceID),
		zap.Uint64("pending_events", summary.GetPendingDurableEvents()),
		zap.String("effective_config_version", summary.GetEffectiveConfigVersion()),
		zap.String("pending_config_version", summary.GetPendingConfigVersion()))
	handshake := time.AfterFunc(controlStreamHandshakeTimeout, cancel)
	first, err := stream.Recv()
	if !handshake.Stop() {
		c.logCtx(ctx).Error("agent ServerHello timed out after WorkerHello",
			zap.String("worker_id", c.cfg.WorkerID),
			zap.Float64("timeout_ms", float64(controlStreamHandshakeTimeout)/float64(time.Millisecond)))
		return false, fmt.Errorf("control stream handshake timed out after %s", controlStreamHandshakeTimeout)
	}
	if err != nil {
		c.logCtx(ctx).Error("agent ServerHello receive failed after WorkerHello",
			zap.String("worker_id", c.cfg.WorkerID),
			logging.Err(err))
		return false, err
	}
	serverEnvelope := first.GetEnvelope()
	serverHello := serverEnvelope.GetServerHello()
	if serverHello == nil {
		return false, fmt.Errorf("Server did not answer WorkerHello with ServerHello")
	}
	if c.executor.cfg.IndependentRCD {
		if !capabilityEnabled(serverHello.GetEnabledCapabilities(), agentcontract.IndependentRCDCapability) || serverHello.ConnectionId == "" {
			return false, fmt.Errorf("server does not support independent rcd assignments")
		}
		c.executor.connectionID.Store(&serverHello.ConnectionId)
		defer c.executor.connectionID.Store(nil)
	}
	if !deferUpgrade && len(stoppedGenerations) != 0 && serverHello.GetRcloneUpgradeRecorded() {
		if err := c.state.AcknowledgeRcloneUpgrade(ctx, stoppedGenerations); err != nil {
			return false, err
		}
	}
	c.connected.Store(true)
	defer c.connected.Store(false)
	c.logCtx(ctx).Info("agent control connection established",
		zap.String("worker_id", c.cfg.WorkerID),
		zap.String("server", c.cfg.ServerAddress),
		zap.Uint64("scheduler_epoch", serverHello.GetSchedulerEpoch()),
		zap.Uint32("heartbeat_interval_seconds", serverHello.GetHeartbeatIntervalSeconds()),
		zap.Int("enabled_capabilities", len(serverHello.GetEnabledCapabilities())))
	// The two sides must agree on the envelope limit: the Server uses it to
	// decide what to send, and the Agent's gRPC client uses its own value to
	// decide what it will accept. A Server value above the Agent's limit means
	// the Agent drops the over-limit response and the session restarts.
	if receiveLimitTooSmall(int64(serverHello.GetMaxEnvelopeBytes()), c.maxEnvelopeBytes()) {
		c.logCtx(ctx).Warn("agent receive limit is smaller than the Server's advertised envelope limit; raise agent.max_envelope_bytes",
			zap.Uint64("server_max_envelope_bytes", serverHello.GetMaxEnvelopeBytes()),
			zap.Int64("agent_max_envelope_bytes", c.maxEnvelopeBytes()))
	}
	if timestamp := serverEnvelope.GetTimestamp(); timestamp != nil && timestamp.IsValid() {
		c.executor.SetServerTime(timestamp.AsTime(), time.Now())
	}
	heartbeatInterval := c.cfg.HeartbeatInterval
	if serverHello.GetHeartbeatIntervalSeconds() > 0 {
		heartbeatInterval = time.Duration(serverHello.GetHeartbeatIntervalSeconds()) * time.Second
	}

	outbound := make(chan *agentv1.Envelope, 128)
	resultOutbound := make(chan *agentv1.Envelope, 128)
	// Watchdog timestamps for this session. lastSend advances only when the
	// control stream accepts an envelope; that is the only signal that proves
	// the session is still usable, so it alone triggers the watchdog. A full
	// outbound queue stops heartbeats from enqueueing while sends keep
	// succeeding, so heartbeatIdle is diagnostic only: treating it as a
	// trigger would tear down a busy but healthy session. lastInbound is
	// diagnostic for the same reason.
	var lastSend, lastHeartbeat, lastInbound atomic.Int64
	// stalled records why the watchdog canceled the session so runSession can
	// report a failure instead of a clean disconnect. That keeps Run's
	// failedSessions counter (and its ClientConn rebuild) working when a
	// session ends this way.
	stalled := make(chan error, 1)
	now := time.Now().UnixNano()
	lastSend.Store(now)
	lastHeartbeat.Store(now)
	lastInbound.Store(now)
	resultStream, resultErr := c.openResultStream(sessionCtx, stub, hello)
	// ResultStream is an optimization, not a prerequisite for the control
	// plane. During a Server restart or primary switch, the control RPC may
	// reach the new primary while the independent result RPC is briefly routed
	// elsewhere. Keep the established control session and send result chunks
	// over it until the next reconnect gets a usable ResultStream.
	if resultErr != nil {
		c.logCtx(ctx).Warn("agent result stream unavailable; falling back to control stream",
			zap.String("worker_id", c.cfg.WorkerID),
			logging.Err(resultErr))
	}
	errCh := make(chan error, 4)
	go c.sendLoop(sessionCtx, stream, outbound, errCh, &lastSend)
	go c.bestEffortLoop(sessionCtx, outbound)
	go c.resultForwardLoop(sessionCtx, resultStream, resultOutbound, outbound)
	if resultStream != nil {
		go c.resultReceiveLoop(sessionCtx, resultStream)
	}
	go c.heartbeatLoop(sessionCtx, heartbeatInterval, outbound, &lastHeartbeat)
	go c.receiveLoop(sessionCtx, stream, outbound, errCh, &lastInbound)
	go c.watchdogLoop(sessionCtx, cancel, stalled, heartbeatInterval, &lastSend, &lastHeartbeat, &lastInbound)
	if c.cfg.ResourceCollector != nil && capabilityEnabled(serverHello.GetEnabledCapabilities(), "resource_metrics_v2") {
		go c.resourceSampleLoop(sessionCtx)
		go c.resourceSendLoop(sessionCtx, outbound)
	} else if c.cfg.ResourceCollector != nil {
		c.logCtx(ctx).Warn("agent resource metrics disabled; Server did not enable resource_metrics_v2",
			zap.String("worker_id", c.cfg.WorkerID))
	}
	if err := c.enqueueSnapshot(sessionCtx, outbound); err != nil {
		return true, err
	}
	// The snapshot is the recovery baseline. Queue it before starting replay so
	// the first messages from a new session cannot race and apply an old durable
	// event against a stale Server view. Server-side stale-event handling remains
	// mandatory because an already queued message can still overtake the
	// snapshot in the transport, but this ordering removes the common race.
	go c.replayLoop(sessionCtx, outbound, resultOutbound, errCh, int64(serverHello.GetMaxEnvelopeBytes()), deferUpgrade)
	select {
	case <-ctx.Done():
		return true, nil
	case <-sessionCtx.Done():
		// The watchdog (or a handshake failure) canceled this session. The
		// stream and its loops are torn down; reconnect instead of waiting
		// for an errCh report that a blocked goroutine may never send.
		// A watchdog cancellation is a failure, not a clean disconnect: Run
		// must count it so RebuildAfterFailures can eventually replace a
		// ClientConn that keeps producing wedged streams.
		select {
		case err := <-stalled:
			return true, err
		default:
		}
		return true, nil
	case err := <-errCh:
		return true, err
	}
}

func (c *Client) openResultStream(ctx context.Context, stub agentv1.AgentControlServiceClient, hello *agentv1.Envelope) (resultClientStream, error) {
	resultCtx, cancel := context.WithCancel(ctx)
	opened := make(chan struct {
		stream resultClientStream
		err    error
	}, 1)
	go func() {
		candidate, err := stub.ResultStream(resultCtx)
		if err == nil {
			err = candidate.Send(&agentv1.ResultStreamRequest{Envelope: hello})
		}
		if err == nil {
			var response *agentv1.ResultStreamResponse
			response, err = candidate.Recv()
			if err == nil && response.GetEnvelope().GetServerHello() == nil {
				err = fmt.Errorf("Server did not answer ResultStream WorkerHello with ServerHello")
			}
		}
		if err != nil {
			cancel()
		}
		opened <- struct {
			stream resultClientStream
			err    error
		}{stream: candidate, err: err}
	}()
	timer := time.NewTimer(resultStreamHandshakeTimeout)
	defer timer.Stop()
	select {
	case result := <-opened:
		if result.err != nil {
			return nil, result.err
		}
		c.logCtx(ctx).Info("agent result stream established",
			zap.String("worker_id", c.cfg.WorkerID))
		return result.stream, nil
	case <-timer.C:
		cancel()
		return nil, fmt.Errorf("ResultStream handshake timed out after %s", resultStreamHandshakeTimeout)
	case <-ctx.Done():
		cancel()
		return nil, ctx.Err()
	}
}

func (c *Client) resourceSampleLoop(ctx context.Context) {
	topology, err := c.cfg.ResourceCollector.Detect(ctx)
	if err != nil {
		c.logCtx(ctx).Warn("agent resource topology detection failed",
			logging.Err(err))
		c.resourceErrors.Add(1)
		// Preserve the explicit environment returned by the collector. A
		// cgroup detection failure must not turn a declared container into a
		// bare-metal fallback (or erase the declared environment entirely).
		if topology.Environment == agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_UNSPECIFIED {
			topology.Environment = resourceEnvironmentUnknown()
		}
		topology.CgroupMode = resourceCgroupModeUnknown()
		topology.Generation = "topology-detection-error"
		topology.DetectionErrorCode = resourceCollectionErrorUnknown()
		topology.DetectionErrorMessage = err.Error()
	}
	collect := func() {
		metrics, collectErr := c.cfg.ResourceCollector.Collect(ctx, topology)
		if collectErr != nil || metrics == nil {
			c.resourceErrors.Add(1)
			if collectErr != nil {
				c.logCtx(ctx).Warn("agent resource collection failed",
					logging.Err(collectErr))
			}
			return
		}
		c.resourceLatest.Store(metrics)
		c.resourceSamples.Add(1)
		c.resourceBytes.Store(uint64(proto.Size(metrics)))
		event := &agentv1.Event{EventType: "resource_update", Body: &agentv1.Event_ResourceMetrics{ResourceMetrics: metrics}}
		envelope := &agentv1.Envelope{
			MessageId: uuid.NewString(), WorkerId: c.cfg.WorkerID, AgentEpoch: c.cfg.AgentEpoch,
			DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT,
			Sequence:      c.bestEffortSeq.Add(1), Timestamp: timestamppb.Now(),
			Payload: &agentv1.Envelope_Event{Event: event},
		}
		c.queueResourceEnvelope(envelope)
	}
	collect()
	interval := resource.DefaultSampleInterval
	if configured, ok := c.cfg.ResourceCollector.(interface{ SampleInterval() time.Duration }); ok && configured.SampleInterval() > 0 {
		interval = configured.SampleInterval()
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	refreshInterval := resource.DefaultTopologyRefreshInterval
	if configured, ok := c.cfg.ResourceCollector.(interface{ TopologyRefreshInterval() time.Duration }); ok && configured.TopologyRefreshInterval() > 0 {
		refreshInterval = configured.TopologyRefreshInterval()
	}
	refreshTicker := time.NewTicker(refreshInterval)
	defer refreshTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			collect()
		case <-refreshTicker.C:
			refreshed, refreshErr := c.cfg.ResourceCollector.Detect(ctx)
			if refreshErr != nil {
				c.resourceErrors.Add(1)
				c.logCtx(ctx).Warn("agent resource topology refresh failed",
					logging.Err(refreshErr))
				topology.DetectionErrorCode = resourceCollectionErrorUnknown()
				topology.DetectionErrorMessage = refreshErr.Error()
				continue
			}
			topology = refreshed
		}
	}
}

func (c *Client) queueResourceEnvelope(envelope *agentv1.Envelope) {
	if previous := c.resourcePending.Swap(envelope); previous != nil {
		c.resourceDropped.Add(1)
	}
	select {
	case c.resourceNotify <- struct{}{}:
	default:
	}
}

// Keep the fallback topology construction in this package independent of the
// generated enum names used by callers and make the degraded path explicit.
func resourceEnvironmentUnknown() agentv1.ResourceEnvironment {
	return agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_UNKNOWN
}
func resourceCgroupModeUnknown() agentv1.CgroupMode { return agentv1.CgroupMode_CGROUP_MODE_UNKNOWN }
func resourceCollectionErrorUnknown() agentv1.CollectionErrorCode {
	return agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_UNKNOWN
}

// MetricsHandler exposes local Agent observation metrics. The admin listener
// should remain localhost-only or on a controlled cluster network.
func (c *Client) MetricsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		if monitor := c.cfg.ReleaseMonitor; monitor != nil {
			_, _ = io.WriteString(w, "# TYPE dataflux_agent_release_check_failures_total counter\n")
			_, _ = io.WriteString(w, "dataflux_agent_release_check_failures_total "+strconv.FormatUint(monitor.failures.Load(), 10)+"\n")
		}
		_, _ = io.WriteString(w, "# TYPE dataflux_agent_resource_samples_total counter\n")
		_, _ = io.WriteString(w, "dataflux_agent_resource_samples_total "+strconv.FormatUint(c.resourceSamples.Load(), 10)+"\n")
		_, _ = io.WriteString(w, "# TYPE dataflux_agent_resource_collection_errors_total counter\n")
		_, _ = io.WriteString(w, "dataflux_agent_resource_collection_errors_total "+strconv.FormatUint(c.resourceErrors.Load(), 10)+"\n")
		_, _ = io.WriteString(w, "# TYPE dataflux_agent_resource_snapshot_size_bytes gauge\n")
		_, _ = io.WriteString(w, "dataflux_agent_resource_snapshot_size_bytes "+strconv.FormatUint(c.resourceBytes.Load(), 10)+"\n")
		_, _ = io.WriteString(w, "# TYPE dataflux_agent_resource_samples_dropped_total counter\n")
		_, _ = io.WriteString(w, "dataflux_agent_resource_samples_dropped_total{reason=\"pending_overwritten\"} "+strconv.FormatUint(c.resourceDropped.Load(), 10)+"\n")
		_, _ = io.WriteString(w, "# TYPE dataflux_agent_log_lines_dropped_total counter\n")
		_, _ = io.WriteString(w, "dataflux_agent_log_lines_dropped_total "+strconv.FormatUint(logging.DroppedLogLines(), 10)+"\n")
		metrics := c.resourceLatest.Load()
		if metrics == nil {
			return
		}
		if metrics.GetSampledAt() != nil {
			_, _ = io.WriteString(w, "# TYPE dataflux_agent_resource_sample_timestamp_seconds gauge\n")
			_, _ = io.WriteString(w, "dataflux_agent_resource_sample_timestamp_seconds "+strconv.FormatFloat(float64(metrics.GetSampledAt().AsTime().UnixNano())/1e9, 'f', 6, 64)+"\n")
		}
		writeAgentCollectionState(w, "cpu", metrics.GetServiceCgroup().GetCpuStatus().GetState())
		writeAgentCollectionState(w, "memory", metrics.GetServiceCgroup().GetMemoryStatus().GetState())
		if metrics.GetRcloneProcess() != nil {
			writeAgentCollectionState(w, "process", metrics.GetRcloneProcess().GetProcessStatus().GetState())
		}
	})
}

func writeAgentCollectionState(w io.Writer, domain string, current agentv1.CollectionState) {
	for _, state := range []agentv1.CollectionState{agentv1.CollectionState_COLLECTION_STATE_AVAILABLE, agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE, agentv1.CollectionState_COLLECTION_STATE_NOT_APPLICABLE} {
		value := 0
		if state == current {
			value = 1
		}
		_, _ = io.WriteString(w, "dataflux_agent_resource_collection_state{domain=\""+domain+"\",state=\""+stateName(state)+"\"} "+strconv.Itoa(value)+"\n")
	}
}

func stateName(state agentv1.CollectionState) string {
	switch state {
	case agentv1.CollectionState_COLLECTION_STATE_AVAILABLE:
		return "available"
	case agentv1.CollectionState_COLLECTION_STATE_NOT_APPLICABLE:
		return "not_applicable"
	default:
		return "unavailable"
	}
}

func capabilityEnabled(capabilities []string, wanted string) bool {
	for _, capability := range capabilities {
		if capability == wanted {
			return true
		}
	}
	return false
}

func (c *Client) resourceSendLoop(ctx context.Context, outbound chan<- *agentv1.Envelope) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.resourceNotify:
			envelope := c.resourcePending.Swap(nil)
			if envelope == nil {
				continue
			}
			select {
			case outbound <- envelope:
			case <-ctx.Done():
				return
			}
		}
	}
}

func (c *Client) bestEffortLoop(ctx context.Context, outbound chan<- *agentv1.Envelope) {
	for {
		select {
		case <-ctx.Done():
			return
		case event := <-c.bestEffort:
			if event == nil {
				continue
			}
			sequence := c.bestEffortSeq.Add(1)
			envelope := &agentv1.Envelope{
				MessageId: uuid.NewString(), WorkerId: c.cfg.WorkerID, AgentEpoch: c.cfg.AgentEpoch,
				DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT,
				Sequence:      sequence, Timestamp: timestamppb.Now(),
				Payload: &agentv1.Envelope_Event{Event: event},
			}
			select {
			case outbound <- envelope:
				c.bestEffortSent.Add(1)
			case <-ctx.Done():
				return
			}
		}
	}
}

// errControlStreamStalled marks a session the watchdog canceled because no
// envelope reached the control stream for two heartbeat intervals. It is a
// failure (not a clean disconnect) so Run's failedSessions counter and
// ClientConn rebuild still apply.
var errControlStreamStalled = errors.New("control stream stalled")

// watchdogLoop tears down a control session whose outbound path has stopped
// making progress. gRPC keepalive only proves the transport is alive: a
// blocked Server handler or a wedged HTTP/2 stream can leave the session
// half-open for hours while sends sit blocked. Only lastSend is a valid
// trigger: while the outbound queue is full, heartbeats cannot enqueue, but
// the stream is still actively sending, so heartbeatIdle alone would tear
// down a busy but healthy session. The other two timestamps are logged to
// help diagnose a trigger.
func (c *Client) watchdogLoop(ctx context.Context, cancel context.CancelFunc, stalled chan<- error, interval time.Duration, lastSend, lastHeartbeat, lastInbound *atomic.Int64) {
	if interval <= 0 {
		interval = 15 * time.Second
	}
	threshold := 2 * interval
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			now := time.Now()
			sendIdle := now.Sub(time.Unix(0, lastSend.Load()))
			heartbeatIdle := now.Sub(time.Unix(0, lastHeartbeat.Load()))
			inboundIdle := now.Sub(time.Unix(0, lastInbound.Load()))
			if sendIdle <= threshold {
				continue
			}
			c.logCtx(ctx).Warn("agent control stream watchdog triggered; reconnecting",
				zap.Float64("send_idle_ms", float64(sendIdle.Round(time.Millisecond))/float64(time.Millisecond)),
				zap.Float64("heartbeat_idle_ms", float64(heartbeatIdle.Round(time.Millisecond))/float64(time.Millisecond)),
				zap.Float64("inbound_idle_ms", float64(inboundIdle.Round(time.Millisecond))/float64(time.Millisecond)),
				zap.Float64("threshold_ms", float64(threshold)/float64(time.Millisecond)))
			select {
			case stalled <- errControlStreamStalled:
			default:
			}
			cancel()
			return
		}
	}
}

func (c *Client) Connected() bool { return c.connected.Load() }

// attemptPruneInterval bounds how often attemptPruneLoop runs
// PruneFinishedAttempts and PruneStagedManifests. The loop is process-scoped
// like resultCleanupLoop: these cleanups take the SQLite writer connection and
// walk WorkerDir, so they must never run inside the heartbeat loop or depend on
// a control session being established.
const attemptPruneInterval = time.Hour

// resultCleanupInterval bounds how often expired results are swept. The sweep
// is process-scoped rather than running inside a control session on purpose: a
// flapping session used to starve it, so unacked results never expired and a
// chunk the Server no longer knows about could wedge every reconnect forever.
// It is a var so tests can shorten it.
var resultCleanupInterval = time.Minute

func (c *Client) resultCleanupLoop(ctx context.Context) {
	ticker := time.NewTicker(resultCleanupInterval)
	defer ticker.Stop()
	for {
		c.cleanupExpiredResults(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (c *Client) cleanupExpiredResults(ctx context.Context) {
	removed, err := c.state.CleanupExpiredResults(ctx, time.Now().UTC())
	if err != nil {
		c.logCtx(ctx).Error("agent result TTL cleanup failed", logging.Err(err))
	} else if removed > 0 {
		c.logCtx(ctx).Info("agent result TTL cleanup removed expired results",
			zap.Int64("removed", removed))
	}
}

func (c *Client) attemptPruneLoop(ctx context.Context) {
	ticker := time.NewTicker(attemptPruneInterval)
	defer ticker.Stop()
	for {
		c.pruneAttempts(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// pruneAttempts runs the hourly retention cleanups outside the heartbeat and
// session lifecycle. Finished attempts are never removed on their own; keep a
// bounded history. Attempts with unACKed events are always kept. Retention is
// measured in days, so once an hour is plenty.
func (c *Client) pruneAttempts(ctx context.Context) {
	if removed, err := c.executor.PruneFinishedAttempts(ctx); err != nil {
		c.logCtx(ctx).Error("agent attempt retention cleanup failed", logging.Err(err))
	} else if removed > 0 {
		c.logCtx(ctx).Info("agent attempt retention cleanup removed attempts",
			zap.Int("removed", removed))
	}
	// Runs on the same hourly cadence; a no-op unless the Agent opted in with
	// DATAFLUX_AGENT_STAGED_MANIFEST_GC.
	if removed, err := c.executor.PruneStagedManifests(ctx, time.Now().UTC()); err != nil {
		c.logCtx(ctx).Error("agent staged manifest cleanup failed", logging.Err(err))
	} else if removed > 0 {
		c.logCtx(ctx).Info("agent staged manifest cleanup removed files",
			zap.Int("removed", removed))
	}
}

func (c *Client) heartbeatLoop(ctx context.Context, interval time.Duration, outbound chan<- *agentv1.Envelope, lastHeartbeat *atomic.Int64) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			summary, err := c.stateSummary(ctx)
			if err != nil {
				c.logCtx(ctx).Error("agent heartbeat state collection failed", logging.Err(err))
				continue
			}
			healthState := "healthy"
			healthReason := "Agent control stream is active"
			schedulingState := "enabled"
			schedulingReason := "工作节点可接收新命令"
			if c.executor.IsDraining() {
				schedulingState = "draining"
				schedulingReason = "Local drain was requested"
			}
			if degraded, reason, healthErr := c.executor.Degraded(ctx); healthErr != nil {
				healthState = "degraded"
				healthReason = healthErr.Error()
				schedulingState = "draining"
				schedulingReason = "local_state_unavailable"
			} else if degraded {
				healthState = "degraded"
				healthReason = reason
				schedulingState = "draining"
				schedulingReason = reason
			}
			heartbeat := &agentv1.Envelope{
				MessageId: uuid.NewString(), WorkerId: c.cfg.WorkerID, AgentEpoch: c.cfg.AgentEpoch,
				DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT, Timestamp: timestamppb.Now(),
				Sequence: c.bestEffortSeq.Add(1),
				Payload: &agentv1.Envelope_Event{Event: &agentv1.Event{
					EventId: uuid.NewString(), RcloneInstanceId: c.cfg.RcloneInstanceID,
					Body: &agentv1.Event_HealthEvent{HealthEvent: &agentv1.HealthEvent{
						HealthState: healthState, SchedulingState: schedulingState,
						HealthReason:     healthReason,
						SchedulingReason: schedulingReason,
						StateSummary:     summary, BestEffortEventsSent: c.bestEffortSent.Load(),
					}},
				}},
			}
			if lastHeartbeat != nil {
				lastHeartbeat.Store(time.Now().UnixNano())
			}
			select {
			case outbound <- heartbeat:
				c.bestEffortSent.Add(1)
			case <-ctx.Done():
				return
			}
		}
	}
}

type clientStream interface {
	Send(*agentv1.ConnectRequest) error
	Recv() (*agentv1.ConnectResponse, error)
}

func (c *Client) sendLoop(ctx context.Context, stream clientStream, outbound <-chan *agentv1.Envelope, errCh chan<- error, lastSend *atomic.Int64) {
	for {
		select {
		case <-ctx.Done():
			return
		case envelope := <-outbound:
			if err := stream.Send(&agentv1.ConnectRequest{Envelope: envelope}); err != nil {
				// Name the message and its size: a ResourceExhausted here is a
				// size problem, and without this line the failing message is
				// invisible (only snapshots, heartbeats and receipt ACKs log).
				c.logCtx(ctx).Error("agent control send failed",
					zap.String("worker_id", c.cfg.WorkerID),
					zap.String("kind", envelopeKind(envelope)),
					zap.Int("size_bytes", proto.Size(envelope)),
					logging.Err(err))
				reportSessionError(ctx, errCh, fmt.Errorf("send %s: %w", envelopeKind(envelope), err))
				return
			}
			if lastSend != nil {
				lastSend.Store(time.Now().UnixNano())
			}
			c.logSentEnvelope(ctx, envelope)
		}
	}
}

type resultClientStream interface {
	Send(*agentv1.ResultStreamRequest) error
	Recv() (*agentv1.ResultStreamResponse, error)
}

func (c *Client) resultForwardLoop(ctx context.Context, resultStream resultClientStream, resultOutbound <-chan *agentv1.Envelope, controlOutbound chan<- *agentv1.Envelope) {
	for {
		select {
		case <-ctx.Done():
			return
		case envelope := <-resultOutbound:
			if resultStream != nil {
				if err := resultStream.Send(&agentv1.ResultStreamRequest{Envelope: envelope}); err == nil {
					c.logCtx(ctx).Debug("agent result chunk sent",
						zap.String("result_id", envelope.GetResultChunk().GetResultId()),
						zap.Uint64("chunk_index", envelope.GetResultChunk().GetChunkIndex()))
					continue
				} else {
					c.logCtx(ctx).Warn("agent result stream send failed; falling back to control stream",
						zap.String("result_id", envelope.GetResultChunk().GetResultId()),
						zap.Uint64("chunk_index", envelope.GetResultChunk().GetChunkIndex()),
						logging.Err(err))
					resultStream = nil
				}
			}
			select {
			case controlOutbound <- envelope:
			case <-ctx.Done():
				return
			}
		}
	}
}

func (c *Client) logSentEnvelope(ctx context.Context, envelope *agentv1.Envelope) {
	if event := envelope.GetEvent(); event != nil {
		if health := event.GetHealthEvent(); health != nil {
			summary := health.GetStateSummary()
			c.logCtx(ctx).Info("agent heartbeat sent",
				zap.String("worker_id", c.cfg.WorkerID),
				zap.String("scheduling_state", health.GetSchedulingState()),
				zap.String("health_state", health.GetHealthState()),
				zap.Uint64("pending_events", summary.GetPendingDurableEvents()),
				zap.String("effective_config_version", summary.GetEffectiveConfigVersion()),
				zap.String("pending_config_version", summary.GetPendingConfigVersion()))
		}
		return
	}
	if ack := envelope.GetAck(); ack != nil && ack.GetKind() == agentv1.AckKind_ACK_KIND_COMMAND_RECEIVED {
		c.logCtx(ctx).Info("agent command receipt ACK sent",
			zap.String("command_id", ack.GetCommandId()),
			zap.Bool("duplicate", ack.GetDuplicate()),
			zap.String("persisted_command_state", ack.GetPersistedCommandState()),
			zap.Int32("persisted_attempt_state", int32(ack.GetPersistedAttemptState())))
		return
	}
	if snapshot := envelope.GetSnapshot(); snapshot != nil {
		c.logCtx(ctx).Info("agent snapshot sent",
			zap.Int("attempts", len(snapshot.GetAttempts())),
			zap.String("effective_config_version", snapshot.GetEffectiveConfigVersion()),
			zap.String("pending_config_version", snapshot.GetPendingConfigVersion()))
	}
}

func envelopeKind(envelope *agentv1.Envelope) string {
	if envelope == nil {
		return "empty envelope"
	}
	switch {
	case envelope.GetWorkerHello() != nil:
		return "WorkerHello"
	case envelope.GetEvent() != nil:
		return "event"
	case envelope.GetAck() != nil:
		return "ACK"
	case envelope.GetSnapshot() != nil:
		return "snapshot"
	case envelope.GetResultChunk() != nil:
		return "result chunk"
	default:
		return "envelope"
	}
}

func (c *Client) receiveLoop(ctx context.Context, stream clientStream, outbound chan<- *agentv1.Envelope, errCh chan<- error, lastInbound *atomic.Int64) {
	var waitingForCapacity bool
	sentSnapshots := make(map[string]struct{})
	for {
		response, err := stream.Recv()
		if err != nil {
			if !errors.Is(err, io.EOF) {
				reportSessionError(ctx, errCh, err)
			} else {
				reportSessionError(ctx, errCh, io.EOF)
			}
			return
		}
		if lastInbound != nil {
			lastInbound.Store(time.Now().UnixNano())
		}
		envelope := response.GetEnvelope()
		if envelope == nil {
			continue
		}
		if ids := envelope.GetAck().GetConfirmedAttemptResults(); len(ids) > 0 {
			if err := c.state.ConfirmOutcomes(ctx, ids); err != nil {
				reportSessionError(ctx, errCh, err)
				return
			}
			continue
		}
		if ack := envelope.GetAck(); ack != nil && ack.GetKind() == agentv1.AckKind_ACK_KIND_DURABLE_EVENT_CURSOR {
			_, err := c.state.AckEvents(ctx, ack.GetEventAgentEpoch(), ack.GetLastContiguousSequence())
			if err != nil {
				reportSessionError(ctx, errCh, err)
				return
			}
			continue
		}
		if ack := envelope.GetResultAck(); ack != nil {
			if err := c.state.AckResult(ctx, ack.GetResultId(), ack.GetLastContiguousChunk()); err != nil {
				reportSessionError(ctx, errCh, err)
				return
			}
			continue
		}
		if resume := envelope.GetResultResume(); resume != nil {
			if err := c.state.AckResult(ctx, resume.GetResultId(), resume.GetLastContiguousChunk()); err != nil {
				reportSessionError(ctx, errCh, err)
				return
			}
			continue
		}
		if lost := envelope.GetResultLost(); lost != nil {
			// The Server deleted the command (task cleanup) or expired the
			// result session. Replaying the chunk can never succeed, so drop
			// the local copy instead of wedging every future session.
			if err := c.state.DropResult(ctx, lost.GetResultId()); err != nil {
				c.logCtx(ctx).Error("agent result drop persistence failed",
					zap.String("result_id", lost.GetResultId()),
					logging.Err(err))
				continue
			}
			c.logCtx(ctx).Warn("agent result dropped by server",
				zap.String("result_id", lost.GetResultId()),
				zap.String("reason", lost.GetError().GetTechnicalMessage()))
			continue
		}
		command := envelope.GetCommand()
		if command == nil {
			c.logCtx(ctx).Debug("agent ignored unsupported Server envelope",
				zap.String("message_id", envelope.GetMessageId()))
			continue
		}
		if query := command.GetQueryRcloneLogs(); query != nil && envelope.GetDeliveryClass() == agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT {
			result, queryErr := c.executor.QueryAttemptLogs(ctx, query)
			if queryErr != nil {
				result = &agentv1.LogQueryResult{QueryId: query.GetQueryId(), AttemptId: query.GetAttemptId(), Error: queryErr.Error()}
			}
			response := &agentv1.Envelope{MessageId: uuid.NewString(), WorkerId: c.cfg.WorkerID, AgentEpoch: c.cfg.AgentEpoch,
				DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT, Timestamp: timestamppb.Now(),
				Payload: &agentv1.Envelope_LogQueryResult{LogQueryResult: result}}
			select {
			case outbound <- response:
			case <-ctx.Done():
				return
			}
			continue
		}
		// Stat queries are transient too. Run the probe off the receive loop so
		// a burst of path probes cannot serialize heartbeats or durable command
		// receipts behind one another. Unlike the durable Command_Stat and
		// Command_StatPath paths this never writes a receipt or result outbox.
		if query := command.GetStatQuery(); query != nil && envelope.GetDeliveryClass() == agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT {
			go c.handleStatQuery(ctx, outbound, query, command.GetDeadline())
			continue
		}
		c.logCtx(ctx).Debug("agent command received",
			zap.String("command_id", envelope.GetCommandId()),
			zap.String("action", commandActionName(command)),
			zap.String("attempt_id", command.GetAttemptId()),
			zap.Uint64("scheduler_epoch", command.GetSchedulerEpoch()),
			zap.Uint64("assignment_version", command.GetAssignmentVersion()))
		duplicate, err := c.executor.HandleCommand(ctx, envelope.GetCommandId(), command)
		if err != nil {
			var backlog *commandResultBacklog
			if errors.As(err, &backlog) {
				// Keep reading durable cursor ACKs while full. A new session
				// re-arms all deferred commands using the existing handshake.
				if !waitingForCapacity {
					waitingForCapacity = true
					go func() {
						select {
						case <-backlog.resumed:
							reportSessionError(ctx, errCh, errors.New("command admission resumed; reconnect for deferred deliveries"))
						case <-ctx.Done():
						}
					}()
				}
				continue
			}
			c.logCtx(ctx).Error("agent command rejected",
				zap.String("command_id", envelope.GetCommandId()),
				zap.String("action", commandActionName(command)),
				zap.String("attempt_id", command.GetAttemptId()),
				logging.Err(err))
			if !errors.Is(err, agentstate.ErrStaleSchedulerEpoch) {
				// Validation and local-state failures are not receipt failures: the
				// Server must retain them for reconciliation rather than mistaking a
				// rejection for successful delivery.
				continue
			}
			// A command from an older Server primary is fenced by the Agent and
			// must never execute. Unlike a transient validation error, this is a
			// terminal delivery outcome: ACK it as failed so the old Server command
			// does not remain in the retry queue forever. The command's attempt is
			// reconciled by the Server scheduler using the failed command outcome.
			staleAck := &agentv1.Envelope{
				MessageId: uuid.NewString(), CommandId: envelope.GetCommandId(), WorkerId: c.cfg.WorkerID,
				AgentEpoch: c.cfg.AgentEpoch, DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_DURABLE,
				Timestamp: timestamppb.Now(), Payload: &agentv1.Envelope_Ack{Ack: &agentv1.Ack{
					Kind: agentv1.AckKind_ACK_KIND_COMMAND_RECEIVED, CommandId: envelope.GetCommandId(),
					PersistedCommandState: "failed",
				}},
			}
			select {
			case outbound <- staleAck:
				c.logCtx(ctx).Debug("agent stale command terminal ACK queued",
					zap.String("command_id", envelope.GetCommandId()),
					zap.Uint64("scheduler_epoch", command.GetSchedulerEpoch()))
			case <-ctx.Done():
				return
			}
			continue
		}
		ackPayload := &agentv1.Ack{
			Kind: agentv1.AckKind_ACK_KIND_COMMAND_RECEIVED, CommandId: envelope.GetCommandId(),
			PersistedCommandState: "received", Duplicate: duplicate,
		}
		if commandState, stateErr := c.state.CommandStatus(ctx, envelope.GetCommandId()); stateErr == nil {
			ackPayload.PersistedCommandState = commandState
		} else if command.GetRequestSnapshot() != nil {
			reportSessionError(ctx, errCh, stateErr)
			return
		}
		if command.GetAttemptId() != "" {
			if attempt, getErr := c.state.GetAttempt(ctx, command.GetAttemptId()); getErr == nil {
				ackPayload.PersistedAttemptState = jobState(attempt.State)
			}
		}
		ack := &agentv1.Envelope{
			MessageId: uuid.NewString(), CommandId: envelope.GetCommandId(), WorkerId: c.cfg.WorkerID,
			AgentEpoch: c.cfg.AgentEpoch, DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_DURABLE,
			Timestamp: timestamppb.Now(), Payload: &agentv1.Envelope_Ack{Ack: ackPayload},
		}
		select {
		case outbound <- ack:
			c.logCtx(ctx).Debug("agent command receipt ACK queued",
				zap.String("command_id", envelope.GetCommandId()),
				zap.String("action", commandActionName(command)),
				zap.Bool("duplicate", duplicate))
		case <-ctx.Done():
			return
		}
		if command.GetRequestSnapshot() != nil && ackPayload.PersistedCommandState == "executing" {
			id := envelope.GetCommandId()
			if _, sent := sentSnapshots[id]; sent {
				continue
			}
			if command.Deadline != nil && c.executor.serverNow().After(command.Deadline.AsTime()) {
				detail := workerError(agentv1.ErrorCode_ERROR_CODE_COMMAND_DEADLINE_EXCEEDED, "command_deadline", errors.New("snapshot request expired"))
				c.executor.CompleteCommand(envelope.GetCommandId(), command, false, detail)
				continue
			}
			if err := c.enqueueSnapshot(ctx, outbound); err != nil {
				reportSessionError(ctx, errCh, err)
				return
			}
			c.executor.CompleteCommand(id, command, true, nil)
			// Only snapshots awaiting a terminal write need a session-local
			// marker. A reconnect gets a fresh set and may send them again.
			c.executor.resultMu.Lock()
			for previous := range sentSnapshots {
				if _, pending := c.executor.pendingResultIDs[previous]; !pending {
					delete(sentSnapshots, previous)
				}
			}
			if _, pending := c.executor.pendingResultIDs[id]; pending {
				sentSnapshots[id] = struct{}{}
			}
			c.executor.resultMu.Unlock()
		}
	}
}

func (c *Client) handleStatQuery(ctx context.Context, outbound chan<- *agentv1.Envelope, query *agentv1.StatQuery, deadline *timestamppb.Timestamp) {
	if c.executor == nil {
		c.sendStatQueryResult(ctx, outbound, statQueryResultFromError(query.GetQueryId(), errors.New("Agent stat executor is not configured")))
		return
	}
	timeout := statQueryExecutionTimeout
	if deadline != nil {
		if remaining := deadline.AsTime().Sub(c.executor.serverNow()); remaining < timeout {
			timeout = remaining
		}
	}
	if timeout <= 0 {
		return
	}
	started := time.Now()
	inFlight := c.statQueriesInFlight.Add(1)
	defer c.statQueriesInFlight.Add(-1)
	fields := []zap.Field{
		zap.String("query_id", query.GetQueryId()),
		zap.String("route", statQueryRoute(query)),
	}
	if path := query.GetLocalPath(); path != "" {
		fields = append(fields, zap.String("local_path", path))
	} else {
		fields = append(fields, zap.String("fs", query.GetFs()), zap.String("remote", query.GetRemote()))
	}
	logger := c.logCtx(ctx)
	logger.Debug("agent stat query started", append(fields, zap.Int64("in_flight", inFlight))...)
	queryCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	result, err := c.executor.StatQuery(queryCtx, query)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && queryCtx.Err() != nil {
			// The Server owns the probe deadline and its waiter times out too.
			// Dropping this late answer lets the Server report its 504 instead
			// of racing it with a 502-built UNKNOWN result.
			logger.Debug("agent stat query abandoned",
				append(fields, zap.Float64("elapsed_ms", elapsedMilliseconds(started)),
					zap.Int64("in_flight", c.statQueriesInFlight.Load()), logging.Err(err))...)
			return
		}
		result = statQueryResultFromError(query.GetQueryId(), err)
	}
	logger.Debug("agent stat query finished",
		append(fields, zap.Float64("elapsed_ms", elapsedMilliseconds(started)),
			zap.Int64("in_flight", c.statQueriesInFlight.Load()),
			zap.String("state", result.GetState().String()),
			zap.Bool("is_dir", result.GetIsDir()), logging.Err(err))...)
	c.sendStatQueryResult(ctx, outbound, result)
}

func statQueryRoute(query *agentv1.StatQuery) string {
	if query.GetLocalPath() != "" {
		return "local"
	}
	return "rclone"
}

func elapsedMilliseconds(started time.Time) float64 {
	return float64(time.Since(started)) / float64(time.Millisecond)
}

func statQueryResultFromError(queryID string, err error) *agentv1.StatQueryResult {
	result := &agentv1.StatQueryResult{
		QueryId: queryID,
		State:   agentv1.StatPathState_STAT_PATH_STATE_UNKNOWN,
		Error:   err.Error(),
	}
	var httpErr *rclonemodel.HTTPError
	if errors.As(err, &httpErr) {
		result.HttpStatus = int32(httpErr.StatusCode)
	}
	return result
}

func (c *Client) sendStatQueryResult(ctx context.Context, outbound chan<- *agentv1.Envelope, result *agentv1.StatQueryResult) {
	response := &agentv1.Envelope{
		MessageId:     uuid.NewString(),
		WorkerId:      c.cfg.WorkerID,
		AgentEpoch:    c.cfg.AgentEpoch,
		DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT,
		Timestamp:     timestamppb.Now(),
		Payload:       &agentv1.Envelope_StatQueryResult{StatQueryResult: result},
	}
	select {
	case outbound <- response:
	case <-ctx.Done():
	}
}

func (c *Client) enqueueSnapshot(ctx context.Context, outbound chan<- *agentv1.Envelope) error {
	snapshot, err := c.executor.Snapshot(ctx)
	if err != nil {
		return fmt.Errorf("build Agent snapshot: %w", err)
	}
	return c.sendSnapshot(ctx, outbound, snapshot)
}
func (c *Client) sendSnapshot(ctx context.Context, outbound chan<- *agentv1.Envelope, snapshot *agentv1.Snapshot) error {
	return c.queueSnapshot(ctx, outbound, c.snapshotEnvelope(snapshot))
}

func (c *Client) snapshotEnvelope(snapshot *agentv1.Snapshot) *agentv1.Envelope {
	return &agentv1.Envelope{
		MessageId: uuid.NewString(), WorkerId: c.cfg.WorkerID, AgentEpoch: c.cfg.AgentEpoch,
		DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT, Timestamp: timestamppb.Now(),
		Payload: &agentv1.Envelope_Snapshot{Snapshot: snapshot},
	}
}

func (c *Client) queueSnapshot(ctx context.Context, outbound chan<- *agentv1.Envelope, envelope *agentv1.Envelope) error {
	select {
	case outbound <- envelope:
		snapshot := envelope.GetSnapshot()
		c.logCtx(ctx).Debug("agent snapshot queued",
			zap.String("worker_id", c.cfg.WorkerID),
			zap.Int("attempts", len(snapshot.GetAttempts())),
			zap.String("effective_config_version", snapshot.GetEffectiveConfigVersion()),
			zap.String("pending_config_version", snapshot.GetPendingConfigVersion()))
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) sendOutcomes(ctx context.Context, outbound chan<- *agentv1.Envelope, reports [][]byte, limit int64) error {
	if limit <= 0 {
		limit = defaultRecvEnvelopeBytes
	}
	newBatch := func() *agentv1.Envelope {
		return c.snapshotEnvelope(&agentv1.Snapshot{OutcomesOnly: true, RcloneInstanceId: c.cfg.RcloneInstanceID})
	}
	envelope := newBatch()
	for _, encoded := range reports {
		item := new(agentv1.AttemptSnapshot)
		if err := proto.Unmarshal(encoded, item); err != nil {
			return err
		}
		batch := envelope.GetSnapshot()
		batch.Attempts = append(batch.Attempts, item)
		if int64(proto.Size(&agentv1.ConnectRequest{Envelope: envelope})) <= limit {
			continue
		}
		batch.Attempts = batch.Attempts[:len(batch.Attempts)-1]
		if len(batch.Attempts) > 0 {
			if err := c.queueSnapshot(ctx, outbound, envelope); err != nil {
				return err
			}
			envelope = newBatch()
			batch = envelope.GetSnapshot()
		}
		batch.Attempts = []*agentv1.AttemptSnapshot{item}
		if int64(proto.Size(&agentv1.ConnectRequest{Envelope: envelope})) > limit {
			if detail := item.LastError; detail != nil {
				detail.TechnicalMessage, detail.Metadata = "", nil
			}
			if int64(proto.Size(&agentv1.ConnectRequest{Envelope: envelope})) > limit {
				c.log().Warn("outcome exceeds Server envelope limit after removing diagnostics", zap.String("outcome_id", item.OutcomeId), zap.Int64("limit", limit))
				batch.Attempts = nil
			}
		}
	}
	if len(envelope.GetSnapshot().Attempts) > 0 {
		return c.queueSnapshot(ctx, outbound, envelope)
	}
	return nil
}

func (c *Client) replayLoop(ctx context.Context, outbound chan<- *agentv1.Envelope, resultOutbound chan<- *agentv1.Envelope, errCh chan<- error, limit int64, reconnectAfterOutcomes bool) {
	ticker := time.NewTicker(c.cfg.ReplayInterval)
	defer ticker.Stop()
	for {
		if c.executor.cfg.IndependentRCD {
			reports, err := c.state.PendingOutcomes(ctx)
			if err != nil {
				reportSessionError(ctx, errCh, err)
				return
			}
			if len(reports) == 0 && reconnectAfterOutcomes {
				reportSessionError(ctx, errCh, errors.New("reconnect to reconcile stopped rclone generations after outcome replay"))
				return
			}
			if len(reports) > 0 {
				if err := c.sendOutcomes(ctx, outbound, reports, limit); err != nil {
					reportSessionError(ctx, errCh, err)
					return
				}
			}
		}
		if err := c.replayEventsOnce(ctx, outbound); err != nil {
			reportSessionError(ctx, errCh, err)
			return
		}
		if err := c.replayResultsOnce(ctx, outbound, resultOutbound); err != nil {
			reportSessionError(ctx, errCh, err)
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (c *Client) replayEventsOnce(ctx context.Context, outbound chan<- *agentv1.Envelope) error {
	epochs, err := c.state.ListEventEpochs(ctx)
	if err != nil {
		return err
	}
	for _, epoch := range epochs {
		events, err := c.state.ListEventsAfter(ctx, epoch, 0, 100)
		if err != nil {
			return err
		}
		for _, durable := range events {
			var event agentv1.Event
			if err := proto.Unmarshal(durable.Payload, &event); err != nil {
				return fmt.Errorf("decode durable event %s: %w", durable.EventID, err)
			}
			envelope := &agentv1.Envelope{
				MessageId: uuid.NewString(), WorkerId: c.cfg.WorkerID, AgentEpoch: durable.AgentEpoch,
				DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_DURABLE,
				Sequence:      durable.DurableSequence, Timestamp: timestamppb.New(durable.CreatedAt),
				Payload: &agentv1.Envelope_Event{Event: &event},
			}
			select {
			case outbound <- envelope:
			case <-ctx.Done():
				return nil
			}
		}
	}
	return nil
}

// replayResultsOnce forwards one batch of pending result chunks. The ceiling
// lives in agentstate.MaxResultReplayBatch so this caller and the SQL clamp
// cannot drift apart: a mismatch would silently shrink the batch.
func (c *Client) replayResultsOnce(ctx context.Context, controlOutbound chan<- *agentv1.Envelope, resultOutbound chan<- *agentv1.Envelope) error {
	// Read only what the channel can take. Reading the full cap while the
	// channel is full would materialize the whole batch (up to
	// MaxResultReplayBatch chunks, each up to 256 KiB) and then drop nearly all
	// of it — every second, for as long as the result stream is stuck, which is
	// exactly when the extra allocation hurts most.
	//
	// A zero free capacity must return before the read: a limit of 0 falls back
	// to the small default, so the guard cannot be left to
	// ListPendingResultChunks. This also means resultOutbound must be buffered —
	// an unbuffered channel has no free capacity ever, so this would return
	// every round and results would silently stop being delivered. The session
	// builds it with a non-zero capacity for that reason.
	limit := agentstate.MaxResultReplayBatch
	if resultOutbound != nil {
		free := cap(resultOutbound) - len(resultOutbound)
		if free <= 0 {
			return nil
		}
		// The consumer drains concurrently, so free capacity only grows within
		// this round. Taking a snapshot here is conservative and safe.
		limit = min(limit, free)
	}
	chunks, err := c.state.ListPendingResultChunks(ctx, limit)
	if err != nil {
		return err
	}
	for _, chunk := range chunks {
		envelope := &agentv1.Envelope{
			MessageId: uuid.NewString(), CommandId: chunk.CommandID, WorkerId: c.cfg.WorkerID,
			AgentEpoch: c.cfg.AgentEpoch, DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_DURABLE,
			Timestamp: timestamppb.Now(), Payload: &agentv1.Envelope_ResultChunk{ResultChunk: &agentv1.ResultChunk{
				ResultId: chunk.ResultID, ChunkIndex: chunk.ChunkIndex, Data: chunk.Data,
				Checksum: chunk.Checksum, EndOfFile: chunk.EndOfFile,
				TotalChunks: chunk.TotalChunks, TotalBytes: chunk.TotalBytes,
				ResultType: chunk.ResultType, ContentType: chunk.ContentType,
			}},
		}
		// Never block on the result path: replayLoop runs events and results in
		// one goroutine, so a stalled result stream would also stall durable
		// events. Dropping nothing is safe here because a chunk stays in
		// result_outbox until a Server ACK advances its acked_chunk, so any
		// chunk left unqueued is simply picked up by the next round.
		if resultOutbound != nil {
			select {
			case resultOutbound <- envelope:
				continue
			case <-ctx.Done():
				return nil
			default:
				return nil
			}
		}
		// Unreachable in production: the caller always builds resultOutbound
		// (session setup makes it unconditionally). Kept so a future caller that
		// passes nil still delivers results instead of silently dropping them.
		select {
		case controlOutbound <- envelope:
		case <-ctx.Done():
			return nil
		}
	}
	return nil
}

func (c *Client) resultReceiveLoop(ctx context.Context, stream resultClientStream) {
	for {
		response, err := stream.Recv()
		if err != nil {
			c.logCtx(ctx).Warn("agent result stream receive ended; control stream remains active",
				zap.String("worker_id", c.cfg.WorkerID),
				logging.Err(err))
			return
		}
		envelope := response.GetEnvelope()
		if envelope == nil {
			continue
		}
		if ack := envelope.GetResultAck(); ack != nil {
			if err := c.state.AckResult(ctx, ack.GetResultId(), ack.GetLastContiguousChunk()); err != nil {
				c.logCtx(ctx).Error("agent result ACK persistence failed",
					zap.String("result_id", ack.GetResultId()),
					logging.Err(err))
				return
			}
			continue
		}
		if resume := envelope.GetResultResume(); resume != nil {
			if err := c.state.AckResult(ctx, resume.GetResultId(), resume.GetLastContiguousChunk()); err != nil {
				c.logCtx(ctx).Error("agent result resume persistence failed",
					zap.String("result_id", resume.GetResultId()),
					logging.Err(err))
				return
			}
			continue
		}
		if lost := envelope.GetResultLost(); lost != nil {
			if err := c.state.DropResult(ctx, lost.GetResultId()); err != nil {
				c.logCtx(ctx).Error("agent result drop persistence failed",
					zap.String("result_id", lost.GetResultId()),
					logging.Err(err))
				continue
			}
			c.logCtx(ctx).Warn("agent result dropped by server",
				zap.String("result_id", lost.GetResultId()),
				zap.String("reason", lost.GetError().GetTechnicalMessage()))
			continue
		}
		c.logCtx(ctx).Debug("agent result stream ignored unsupported Server envelope",
			zap.String("message_id", envelope.GetMessageId()))
	}
}

func (c *Client) stateSummary(ctx context.Context) (*agentv1.AgentStateSummary, error) {
	summary, err := c.state.StateSummary(ctx, c.cfg.AgentEpoch)
	if err != nil {
		return nil, err
	}
	return &agentv1.AgentStateSummary{
		AvailableAgentVersion:     c.cfg.ReleaseMonitor.Version(),
		LastDurableSequence:       summary.LastDurableSequence,
		PendingDurableEvents:      summary.PendingDurableEvents,
		HighestSeenSchedulerEpoch: summary.HighestSchedulerEpoch,
		EffectiveConfigVersion:    summary.EffectiveConfigVersion,
		PendingConfigVersion:      summary.PendingConfigVersion,
	}, nil
}

func reportSessionError(ctx context.Context, errCh chan<- error, err error) {
	select {
	case errCh <- err:
	case <-ctx.Done():
	}
}
