// Package agent implements the worker-side durable command executor and
// control-plane client.
package agent

import (
	"bufio"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agent/rcloneclient"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/agentstate"
	"github.com/microyahoo/dataflux/internal/errtext"
	"github.com/microyahoo/dataflux/internal/faultinject"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/rclonemodel"
)

// Rclone is the RC surface owned by the Agent control path.
type Rclone interface {
	AsyncCopy(context.Context, string, string, string, string, rcloneclient.JobConfig) (int64, error)
	AsyncMove(context.Context, string, string, string, string, rcloneclient.JobConfig) (int64, error)
	AsyncSize(context.Context, string, string, string, rcloneclient.JobConfig) (int64, error)
	CopyFile(context.Context, string, string, string, string) error
	List(context.Context, string, string) ([]rcloneclient.ListItem, error)
	ListTopLevel(context.Context, string, string) (rclonemodel.TopLevelListing, error)
	FsInfo(context.Context, string) error
	Stat(context.Context, string, string) (*rcloneclient.ListItem, error)
	JobStatus(context.Context, int64) (*rcloneclient.JobStatus, error)
	JobStop(context.Context, int64) error
	Progress(context.Context, string) (*rcloneclient.Progress, error)
	DeleteStats(context.Context, string) error
	Transferred(context.Context, string) ([]string, error)
	UniqueJobByGroup(context.Context, string) (*rcloneclient.JobStatus, error)
	Ping(context.Context) error
	ConfigCreate(context.Context, string, string, map[string]string) error
	ConfigDelete(context.Context, string) error
	ConfigListRemotes(context.Context) ([]string, error)
}

// manifestRclone is intentionally optional so existing test doubles and
// lightweight Agent integrations that only provide the normal RC surface do
// not need to implement large-manifest storage operations.
type manifestRclone interface {
	CatStream(context.Context, string) (io.ReadCloser, error)
	PutContent(context.Context, string, string, string) error
}

type ExecutorConfig struct {
	Upgrade          *AgentUpgrade
	IndependentRCD   bool
	StateStoreID     string
	NodeUID          string
	WorkerID         string
	AgentEpoch       string
	RcloneInstanceID string
	WorkerDir        string
	RcloneBinary     string
	RcloneConfigFile string
	PollInterval     time.Duration
	// BestEffortSink receives transient progress events. Implementations must
	// be non-blocking; a full or unavailable sink may drop the sample.
	BestEffortSink      func(*agentv1.Event)
	AttemptLogDir       string
	AttemptLogMaxBytes  int64
	AttemptLogRetention time.Duration
	AttemptLogsMaxBytes int64
	// StagedManifestGC enables PruneStagedManifests, which deletes staged
	// manifest copies older than AttemptLogRetention. Off by default; see
	// agentconfig.AgentConfig.StagedManifestGC.
	StagedManifestGC bool
	// AttrResumeMaxAge is how long an export_attrs checkpoint may be trusted.
	// Zero disables resume; a negative value means "use the built-in 48h
	// default" (agentconfig maps its hours field here, defaulting to 48).
	//
	// It is an AGENT option, not a Server one: the checkpoint is a local judgement
	// ("do I still believe these part files"), so an operator who finds a
	// checkpoint colliding with something on that Worker needs to turn it off
	// without a Server deploy.
	AttrResumeMaxAge time.Duration
	// Logger is the injected process logger (etcd-style). A missing logger panics
	// once logging.Setup has run; before Setup it falls back to Nop. cmd/agent
	// always passes logging.L().
	Logger *zap.Logger
}

type Executor struct {
	ctx    context.Context
	lg     *zap.Logger
	store  *agentstate.Store
	rclone Rclone
	cfg    ExecutorConfig

	mu           sync.Mutex
	watching     map[string]struct{}
	executing    map[string]struct{}
	stopCommands map[string]pendingCommand
	diffCancels  map[string]map[string]context.CancelFunc
	// attrsRunning guards one export_attrs execution per (job_id, phase).
	//
	// diffCancels cannot serve this purpose: it records HOW TO STOP a job, not
	// WHO OWNS it, so two deliveries of the same phase would both register and
	// both run, writing the same part files and checkpoint.
	attrsRunning   map[string]struct{}
	diffCanceled   map[string]time.Time
	discovering    map[string]pendingDiscovery
	sinkMu         sync.RWMutex
	bestEffortSink func(*agentv1.Event)
	attemptLogs    *attemptLogStore
	draining       atomic.Bool
	serverOffset   atomic.Int64
	connectionID   atomic.Pointer[string]
	unknownMu      sync.Mutex

	resultMu         sync.Mutex
	pendingResults   []pendingResultWrite
	pendingResultIDs map[string]struct{}
	resultBacklog    atomic.Pointer[commandResultBacklog]

	// manifestFetcher streams uploaded manifests from the Server. Client wires
	// it once at construction; while disconnected its underlying session stub
	// is nil and FetchManifest fails.
	manifestFetcher ManifestFetcher

	copySubmissions  sync.Map             // groups whose RC start or checkpoint is still in flight
	copyMissingSince map[string]time.Time // owned by the copy recheck loop
}

// Stop admitting new commands at this backlog. Already accepted commands
// can still finish and keep their original result for the shared writer.
const resultBacklogLimit = 32
const resultRetryBatch = 16

// A stream which deferred a delivery reconnects once resumed closes so the
// Server resets even an exhausted delivery budget.
type commandResultBacklog struct {
	resumed chan struct{}
}

func (commandResultBacklog) Error() string {
	return "command admission paused while terminal results await persistence"
}

type pendingResultWrite struct {
	id    string
	write func() error
}

type pendingCommand struct {
	id      string
	command *agentv1.Command
}

type pendingDiscovery struct {
	pendingCommand
	group         string
	next          time.Time
	delay         time.Duration
	warnedMissing bool
}

func NewExecutor(ctx context.Context, state *agentstate.Store, rclone Rclone, cfg ExecutorConfig) (*Executor, error) {
	if ctx == nil || state == nil || rclone == nil || cfg.WorkerID == "" || cfg.AgentEpoch == "" || cfg.RcloneInstanceID == "" {
		return nil, fmt.Errorf("executor context, state, rclone and identities are required")
	}
	if cfg.IndependentRCD {
		id, err := state.StateStoreID(ctx)
		if err != nil || id == "" {
			return nil, fmt.Errorf("invalid independent rcd state store identity %q: %v", id, err)
		}
		cfg.StateStoreID = id
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = time.Second
	}
	attemptLogDir := cfg.AttemptLogDir
	if attemptLogDir == "" {
		attemptLogDir = filepath.Join(cfg.WorkerDir, "logs", "attempts")
		if cfg.WorkerDir == "" {
			attemptLogDir = filepath.Join(os.TempDir(), "dataflux-agent-attempt-logs")
		}
	}
	attemptLogs, err := newAttemptLogStore(attemptLogConfig{Dir: attemptLogDir, MaxBytesPerLog: cfg.AttemptLogMaxBytes, MaxBytesTotal: cfg.AttemptLogsMaxBytes, Retention: cfg.AttemptLogRetention})
	if err != nil {
		return nil, err
	}
	executor := &Executor{
		ctx: ctx, lg: logging.ResolveLogger("agent executor", cfg.Logger), store: state, rclone: rclone, cfg: cfg,
		watching: make(map[string]struct{}), executing: make(map[string]struct{}),
		stopCommands: make(map[string]pendingCommand), diffCancels: make(map[string]map[string]context.CancelFunc),
		diffCanceled: make(map[string]time.Time), discovering: make(map[string]pendingDiscovery),
		bestEffortSink: cfg.BestEffortSink, attemptLogs: attemptLogs,
	}
	if !cfg.IndependentRCD {
		executor.cleanupStaleFilesFrom()
	} else {
		go executor.reconcilePeriodically(func() { executor.recheckDiscovery(time.Now()) })
		if rc, ok := rclone.(copyFileRC); ok {
			go executor.reconcilePeriodically(func() {
				if err := executor.recheckCopy(rc, time.Now()); err != nil {
					executor.log().Warn("copyfile background reconciliation", logging.Err(err))
				}
				if err := executor.completeDeferredUnsubmitted(); err != nil {
					executor.log().Warn("deferred attempt completion", logging.Err(err))
				}
			})
		}
	}
	return executor, nil
}

// log returns the injected logger, falling back to a no-op logger so an
// Executor built without a Config.Logger never panics.
func (e *Executor) log() *zap.Logger {
	if e.lg == nil {
		return zap.NewNop()
	}
	return e.lg
}

// logCtx returns the injected logger with ctx's request fields attached. A
// logger carried in ctx (logging.WithLogger) still takes precedence.
func (e *Executor) logCtx(ctx context.Context) *zap.Logger {
	return logging.FromContextOf(ctx, e.log())
}

// filesFromPrefix isolates one Worker's temporary --files-from-raw lists. The
// worker_dir may be shared by several Workers in a region, so startup cleanup
// must never remove another Worker's live file.
func filesFromPrefix(workerID string) string {
	sum := sha256.Sum256([]byte(workerID))
	return fmt.Sprintf("files-from-%x-", sum[:8])
}

func (e *Executor) filesFromDir() string {
	if e.cfg.WorkerDir != "" {
		return e.cfg.WorkerDir
	}
	return os.TempDir()
}

// cleanupStaleFilesFrom removes lists left behind by a crashed previous
// process. It runs before this Executor accepts a command, so any matching
// file necessarily belongs to an earlier run.
func (e *Executor) cleanupStaleFilesFrom() {
	matches, err := filepath.Glob(filepath.Join(e.filesFromDir(), filesFromPrefix(e.cfg.WorkerID)+"*.txt"))
	if err != nil || len(matches) == 0 {
		return
	}
	removed := 0
	for _, path := range matches {
		if err := os.Remove(path); err == nil {
			removed++
		}
	}
	if removed > 0 {
		e.logCtx(e.ctx).Info("removed stale files-from lists from a previous run",
			zap.String("worker_id", e.cfg.WorkerID),
			zap.Int("removed", removed))
	}
}

// emitBestEffort hands one event to the transient channel.
//
// Nil-safe: an Executor built in a test, or before the client is attached, simply
// drops it. Progress is a courtesy, never a correctness input.
func (e *Executor) emitBestEffort(event *agentv1.Event) {
	if e == nil || event == nil {
		return
	}
	e.sinkMu.RLock()
	sink := e.bestEffortSink
	e.sinkMu.RUnlock()
	if sink == nil {
		return
	}
	sink(event)
}

// SetBestEffortSink updates the transient progress destination used by the
// control client. It is safe to replace while a reconnecting session runs.
func (e *Executor) SetBestEffortSink(sink func(*agentv1.Event)) {
	e.sinkMu.Lock()
	e.bestEffortSink = sink
	e.sinkMu.Unlock()
}

// QueryAttemptLogs serves an ephemeral control-stream request. It never
// records a command receipt or writes a durable result: callers are expected
// to retry a lost query using the returned cursor.
func (e *Executor) QueryAttemptLogs(ctx context.Context, query *agentv1.QueryRcloneLogs) (*agentv1.LogQueryResult, error) {
	if query == nil || query.GetAttemptId() == "" {
		return nil, fmt.Errorf("attempt ID is required")
	}
	if _, err := e.store.GetAttempt(ctx, query.GetAttemptId()); err != nil {
		if errors.Is(err, agentstate.ErrAttemptNotFound) {
			// The row is gone, so its log is unreachable whether or not the
			// file survives: PruneFinishedAttempts ages both on the same
			// retention, and this check runs first.
			e.logCtx(ctx).Warn("agent attempt log query for a pruned attempt",
				zap.String("attempt_id", query.GetAttemptId()),
				zap.String("query_id", query.GetQueryId()))
			return &agentv1.LogQueryResult{QueryId: query.GetQueryId(), AttemptId: query.GetAttemptId(), Expired: true}, nil
		}
		return nil, err
	}
	if e.attemptLogs == nil {
		return nil, fmt.Errorf("attempt logs are unavailable")
	}
	result, err := e.attemptLogs.query(query.GetAttemptId(), query.GetCursor(), int(query.GetPageLines()), int(query.GetPageBytes()))
	if err != nil {
		return nil, err
	}
	result.QueryId = query.GetQueryId()
	return result, nil
}

// StatQuery serves an ephemeral control-stream probe. It uses the same
// three-valued POSIX lstat as the durable stat_path command for local paths,
// and one rclone operations/stat call for everything else, but never writes a
// command receipt, result outbox entry, or durable event. The Server keeps the
// two-phase directory policy and asks again with the root form when needed.
func (e *Executor) StatQuery(ctx context.Context, query *agentv1.StatQuery) (*agentv1.StatQueryResult, error) {
	if query == nil {
		return nil, fmt.Errorf("stat query is required")
	}
	if query.GetLocalPath() != "" {
		result, err := statLocalPath(query.GetLocalPath())
		if err != nil {
			return nil, err
		}
		return statQueryResult(query.GetQueryId(), result), nil
	}
	if query.GetFs() == "" {
		return nil, fmt.Errorf("stat query fs or local path is required")
	}
	if err := e.requireRemoteConfig(ctx, query.GetRemoteConfigVersion()); err != nil {
		return nil, err
	}
	item, err := e.rclone.Stat(ctx, query.GetFs(), query.GetRemote())
	if err != nil {
		return nil, err
	}
	state := agentv1.StatPathState_STAT_PATH_STATE_ABSENT
	isDir := false
	if item != nil {
		state = agentv1.StatPathState_STAT_PATH_STATE_PRESENT
		isDir = item.IsDir
	}
	return statQueryResult(query.GetQueryId(), &agentv1.StatPathResult{
		State: state,
		IsDir: isDir,
	}), nil
}

func statQueryResult(queryID string, result *agentv1.StatPathResult) *agentv1.StatQueryResult {
	return &agentv1.StatQueryResult{
		QueryId: queryID,
		State:   result.GetState(),
		IsDir:   result.GetIsDir(),
		Error:   result.GetError(),
	}
}

// HandleCommand returns only after the command receipt is durable. The caller
// may then send ACK_KIND_COMMAND_RECEIVED; execution continues independently
// of the Server stream.
func (e *Executor) HandleCommand(ctx context.Context, commandID string, command *agentv1.Command) (bool, error) {
	if commandID == "" || command == nil {
		return false, fmt.Errorf("command ID and command are required")
	}
	e.logCtx(ctx).Info("agent command processing",
		zap.String("command_id", commandID),
		zap.String("action", commandActionName(command)),
		zap.String("attempt_id", command.GetAttemptId()),
		zap.Uint64("scheduler_epoch", command.GetSchedulerEpoch()),
		zap.Uint64("assignment_version", command.GetAssignmentVersion()))
	receivedAt := e.serverNow()
	deadlineExceeded := command.GetDeadline() != nil && receivedAt.After(command.GetDeadline().AsTime())
	independentStart := e.cfg.IndependentRCD && command.GetRcloneExecution() != nil
	isCancellation := command.GetStopJob() != nil || command.GetCancelManifestOperation() != nil
	if e.cfg.IndependentRCD && isCancellation {
		deadlineExceeded = false
	}
	if !deadlineExceeded || independentStart {
		if err := e.store.ObserveSchedulerEpoch(ctx, command.GetSchedulerEpoch()); err != nil {
			return false, err
		}
	}
	// Leave new work for redelivery, but persist stops and cancellations before
	// acknowledging them so running work can still be stopped under backpressure.
	if backlog := e.resultBacklog.Load(); backlog != nil && !isCancellation {
		if _, err := e.store.CommandStatus(ctx, commandID); errors.Is(err, sql.ErrNoRows) {
			return false, backlog
		} else if err != nil {
			return false, err
		}
	}
	payload, err := proto.Marshal(command)
	if err != nil {
		return false, fmt.Errorf("marshal command: %w", err)
	}
	payloadHash := command.GetPayloadHash()
	if len(payloadHash) == 0 {
		hash := sha256.Sum256(payload)
		payloadHash = hash[:]
	}

	var attempt *agentstate.Attempt
	if command.GetStartCopy() != nil || command.GetStartSize() != nil || command.GetStartMove() != nil {
		if command.GetAttemptId() == "" || command.GetAssignmentVersion() == 0 {
			return false, fmt.Errorf("start command requires attempt ID and assignment version")
		}
		id := command.GetRcloneExecution()
		if e.cfg.IndependentRCD != (id != nil) || (id != nil && (id.StateStoreId != e.cfg.StateStoreID || id.NodeUid != e.cfg.NodeUID || id.ExecuteId != e.cfg.RcloneInstanceID || id.Group != command.AttemptId || id.JobId != 0)) {
			return false, fmt.Errorf("assignment does not match this rcd execution identity")
		}
		attempt = &agentstate.Attempt{
			AttemptID: command.GetAttemptId(), CommandID: commandID, WorkerID: e.cfg.WorkerID,
			AssignmentVersion: command.GetAssignmentVersion(), SchedulerEpoch: attemptSchedulerEpoch(command),
			RcloneInstanceID: e.cfg.RcloneInstanceID, State: agentcontract.AgentAttemptReceived,
		}
	}
	var stopIntent *agentstate.StopIntent
	if e.cfg.IndependentRCD && command.GetStopJob() != nil {
		stopIntent = &agentstate.StopIntent{AttemptID: command.AttemptId, AssignmentVersion: command.AssignmentVersion, SchedulerEpoch: attemptSchedulerEpoch(command)}
	}
	var manifestCancel string
	if e.cfg.IndependentRCD && !deadlineExceeded {
		manifestCancel = strings.TrimSpace(command.GetCancelManifestOperation().GetJobId())
	}
	receipt := agentstate.CommandReceipt{Stop: stopIntent, ManifestCancelJobID: manifestCancel,
		CommandID: commandID, PayloadHash: payloadHash, Payload: payload}
	if independentStart {
		receipt.ReceivedAt = receivedAt
	}
	result, err := e.store.ReceiveCommand(ctx, receipt, attempt)
	if err != nil {
		return false, err
	}
	if result.Duplicate {
		finished, err := e.store.CommandFinished(ctx, commandID)
		if err != nil || finished {
			return true, err
		}
	}
	// The control client generates a snapshot after the ACK. A read-only snapshot
	// can resume on the next stream if its previous session ended mid-request.
	if command.GetRequestSnapshot() != nil {
		_, err := e.store.ClaimCommandExecution(ctx, commandID)
		return result.Duplicate, err
	}
	// An independent start received on time keeps its preparation budget on
	// redelivery. For starts past received, always reconcile the original job.
	if result.Duplicate && independentStart && command.GetDeadline() != nil {
		deadlineExceeded = result.ReceivedAt.After(command.GetDeadline().AsTime())
	}
	if deadlineExceeded && result.Duplicate && attempt != nil {
		persisted, err := e.store.GetAttempt(ctx, attempt.AttemptID)
		if err != nil {
			return true, err
		}
		deadlineExceeded = persisted.State == agentcontract.AgentAttemptReceived
	}
	if deadlineExceeded && !(command.GetUpgradeAgent() != nil && result.Duplicate && e.cfg.Upgrade.recorded(commandID)) {
		if claimed, claimErr := e.store.ClaimCommandExecution(ctx, commandID); claimErr != nil {
			return result.Duplicate, claimErr
		} else if claimed {
			go e.failExpiredCommand(commandID, command)
		}
		return result.Duplicate, nil
	}
	if e.cfg.IndependentRCD && command.GetStopJob() != nil {
		// The stop intent is already durable. The attempt owns rcd cancellation
		// and completes the receipt when it reaches a terminal state.
		go e.stopJob(commandID, command)
		return result.Duplicate, nil
	}
	if result.Duplicate {
		e.logCtx(ctx).Info("agent command duplicate",
			zap.String("command_id", commandID),
			zap.String("action", commandActionName(command)),
			zap.String("attempt_id", command.GetAttemptId()))
		if command.GetStartCopy() != nil || command.GetStartSize() != nil || command.GetStartMove() != nil {
			attempt, getErr := e.store.GetAttempt(ctx, command.GetAttemptId())
			if getErr == nil && attempt.State == agentcontract.AgentAttemptReceived && !e.draining.Load() {
				if claimed, claimErr := e.store.ClaimCommandExecution(ctx, commandID); claimErr != nil {
					e.logCtx(ctx).Warn("agent duplicate start command claim failed",
						zap.String("command_id", commandID),
						zap.String("action", commandActionName(command)),
						logging.Err(claimErr))
				} else if claimed {
					e.launchStart(commandID, command)
				}
			} else if getErr == nil && attempt.State == agentcontract.AgentAttemptSucceeded {
				if command.GetStartSize() != nil {
					resultID, resultErr := e.store.ResultIDForCommand(ctx, commandID)
					if resultErr != nil {
						e.logCtx(ctx).Error("agent duplicate size result lookup failed",
							zap.String("command_id", commandID),
							logging.Err(resultErr))
						if errors.Is(resultErr, sql.ErrNoRows) {
							e.emitCommandResult(commandID, command, false, workerError(agentv1.ErrorCode_ERROR_CODE_RESULT_LOST, "result_recovery", resultErr))
						}
						return true, nil
					}
					e.emitCommandResultWithResult(commandID, command, true, nil, resultID, "size")
				} else {
					e.emitCommandResult(commandID, command, true, nil)
				}
			} else if getErr == nil && (attempt.State == agentcontract.AgentAttemptFailed ||
				attempt.State == agentcontract.AgentAttemptCanceled || attempt.State == agentcontract.AgentAttemptInterrupted) {
				detail := &agentv1.ErrorDetail{Code: agentv1.ErrorCode_ERROR_CODE_INTERNAL, Category: "worker",
					Stage: attempt.Stage, UserMessage: "The worker operation did not complete successfully."}
				if len(attempt.LastError) > 0 {
					_ = proto.Unmarshal(attempt.LastError, detail)
				}
				e.emitCommandResult(commandID, command, false, detail)
			}
		} else if command.GetStopJob() != nil {
			if claimed, claimErr := e.store.ClaimCommandExecution(ctx, commandID); claimErr != nil {
				e.logCtx(ctx).Warn("agent duplicate stop command claim failed",
					zap.String("command_id", commandID),
					logging.Err(claimErr))
			} else if claimed {
				go e.stopJob(commandID, command)
			}
		} else if command.GetCancelManifestOperation() != nil {
			if claimed, claimErr := e.store.ClaimCommandExecution(ctx, commandID); claimErr != nil {
				e.logCtx(ctx).Warn("agent duplicate diff cancellation command claim failed",
					zap.String("command_id", commandID),
					logging.Err(claimErr))
			} else if claimed {
				go e.cancelManifestOperation(commandID, command)
			}
		} else {
			if claimed, claimErr := e.store.ClaimCommandExecution(ctx, commandID); claimErr != nil {
				e.logCtx(ctx).Warn("agent duplicate command claim failed",
					zap.String("command_id", commandID),
					zap.String("action", commandActionName(command)),
					logging.Err(claimErr))
			} else if claimed {
				e.launchCommand(commandID, command)
			}
		}
		return true, nil
	}
	e.logCtx(ctx).Info("agent command persisted",
		zap.String("command_id", commandID),
		zap.String("action", commandActionName(command)),
		zap.String("attempt_id", command.GetAttemptId()))

	switch {
	case command.GetStartCopy() != nil || command.GetStartSize() != nil || command.GetStartMove() != nil:
		if degraded, reason, err := e.storageDegraded(ctx); err != nil {
			return false, err
		} else if degraded {
			e.logCtx(ctx).Warn("agent rejected start command while degraded",
				zap.String("command_id", commandID),
				zap.String("reason", reason))
			if claimed, claimErr := e.store.ClaimCommandExecution(ctx, commandID); claimErr != nil {
				return false, claimErr
			} else if claimed {
				go e.failAttempt(commandID, command, "local_state", agentv1.ErrorCode_ERROR_CODE_RESOURCE_EXHAUSTED, errors.New(reason))
			}
			return false, nil
		}
		if claimed, err := e.store.ClaimCommandExecution(ctx, commandID); err != nil {
			return false, err
		} else if !claimed {
			return false, nil
		}
		if e.draining.Load() {
			go e.failAttempt(commandID, command, "worker_draining", agentv1.ErrorCode_ERROR_CODE_RESOURCE_EXHAUSTED, errors.New("worker is draining"))
			return false, nil
		}
		e.launchStart(commandID, command)
	case command.GetStopJob() != nil:
		if claimed, err := e.store.ClaimCommandExecution(ctx, commandID); err != nil {
			return false, err
		} else if claimed {
			go e.stopJob(commandID, command)
		}
	case command.GetCancelManifestOperation() != nil:
		if claimed, err := e.store.ClaimCommandExecution(ctx, commandID); err != nil {
			return false, err
		} else if claimed {
			go e.cancelManifestOperation(commandID, command)
		}
	case command.GetStartList() != nil, command.GetStartListTopLevel() != nil,
		command.GetCopyFile() != nil, command.GetGetJobStatus() != nil,
		command.GetGetProgress() != nil, command.GetPing() != nil, command.GetUpgradeAgent() != nil,
		command.GetUpdateRemoteConfig() != nil, command.GetSplitManifest() != nil,
		command.GetMeasureSourceSize() != nil,
		command.GetQueryLocalMounts() != nil, command.GetBuildDiffInventory() != nil,
		command.GetBuildDiffManifest() != nil, command.GetBuildListManifest() != nil,
		// Command_StatPath is kept for rollback compatibility with Servers that
		// predate the transient stat_query path; current GET /api/fs/stat
		// probes never create it. Command_Stat is still used by scan-time
		// single-file confirmation.
		command.GetStatPath() != nil, command.GetStat() != nil, command.GetReadFile() != nil,
		command.GetScanManifestDirs() != nil, command.GetDeleteManifestDir() != nil,
		command.GetScanInsightTaskDirs() != nil, command.GetDeleteInsightTaskDir() != nil:
		if claimed, err := e.store.ClaimCommandExecution(ctx, commandID); err != nil {
			return false, err
		} else if claimed {
			e.launchCommand(commandID, command)
		}
	default:
		go e.emitCommandResult(commandID, command, false, &agentv1.ErrorDetail{
			Code: agentv1.ErrorCode_ERROR_CODE_UNSUPPORTED_CAPABILITY, Category: "unsupported_command",
			UserMessage: "The worker does not support this command yet.",
		})
	}
	return false, nil
}

// startDiffManifest is the Agent-side job context for long-running work:
// manifest builds and shard copies/moves. Manifest commands normally carry the
// Server's own build budget as the command deadline, which startManifestCommand
// applies on top of this context; the 24h here is the fallback cap when a
// command arrives without one (and the cap for copy/move, which the Server
// monitors through events rather than a command deadline).
type copyOperationKey struct{}

func (e *Executor) startDiffManifest(commandID, jobID string) (context.Context, func()) {
	jobID = strings.TrimSpace(jobID)
	commandCtx := context.WithValue(e.ctx, copyCommandKey{}, commandID)
	ctx, cancel := context.WithTimeout(context.WithValue(commandCtx, copyOperationKey{}, jobID), 24*time.Hour)
	if jobID == "" {
		return ctx, cancel
	}
	var persistedCancel bool
	if e.cfg.IndependentRCD {
		persisted, err := e.store.ManifestCanceled(e.ctx, jobID)
		persistedCancel = persisted || err != nil
	}
	e.mu.Lock()
	// Cancellation persists its intent before taking this lock. It either
	// appears here or sees the operation registered below.
	_, canceled := e.diffCanceled[jobID]
	canceled = canceled || persistedCancel
	if !canceled {
		if e.diffCancels[jobID] == nil {
			e.diffCancels[jobID] = make(map[string]context.CancelFunc)
		}
		e.diffCancels[jobID][commandID] = cancel
	}
	e.mu.Unlock()
	if canceled {
		cancel()
	}
	return ctx, func() {
		cancel()
		e.mu.Lock()
		if active := e.diffCancels[jobID]; active != nil {
			delete(active, commandID)
			if len(active) == 0 {
				delete(e.diffCancels, jobID)
			}
		}
		e.mu.Unlock()
	}
}

func (e *Executor) startManifestCommand(commandID, jobID string, command *agentv1.Command) (context.Context, func()) {
	ctx, done := e.startDiffManifest(commandID, jobID)
	if command.GetDeadline() == nil {
		return ctx, done
	}
	bounded, cancel := context.WithTimeout(ctx, command.GetDeadline().AsTime().Sub(e.serverNow()))
	return bounded, func() { cancel(); done() }
}

// commandScopedContext derives a context for a query command (list, stat) that
// expires with the command's own deadline. Long listings are normal for huge
// directories, so the Agent's process-lifetime context is too weak a bound;
// the Server, which knows how long it is willing to wait, sets the deadline.
// A command without one falls back to the process context.
func (e *Executor) commandScopedContext(command *agentv1.Command) (context.Context, func()) {
	ctx, cancel := context.WithCancel(e.ctx)
	if deadline := command.GetDeadline(); deadline != nil {
		var stop context.CancelFunc
		ctx, stop = context.WithTimeout(ctx, deadline.AsTime().Sub(e.serverNow()))
		return ctx, func() { stop(); cancel() }
	}
	return ctx, cancel
}

func (e *Executor) cancelManifestOperation(commandID string, command *agentv1.Command) {
	action := command.GetCancelManifestOperation()
	jobID := strings.TrimSpace(action.GetJobId())
	if jobID == "" {
		e.emitCommandResult(commandID, command, false, workerError(agentv1.ErrorCode_ERROR_CODE_PROTOCOL_VIOLATION, "cancel_manifest_operation", errors.New("job_id is required")))
		return
	}
	e.mu.Lock()
	now := time.Now()
	for canceledJobID, canceledAt := range e.diffCanceled {
		if canceledAt.Before(now.Add(-24 * time.Hour)) {
			delete(e.diffCanceled, canceledJobID)
		}
	}
	e.diffCanceled[jobID] = now
	cancels := make([]context.CancelFunc, 0, len(e.diffCancels[jobID]))
	for _, cancel := range e.diffCancels[jobID] {
		cancels = append(cancels, cancel)
	}
	e.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	e.log().Info("diff manifest: cancellation requested",
		zap.String("job_id", jobID),
		zap.String("command_id", commandID),
		zap.Int("active_operations", len(cancels)),
		zap.String("reason", action.GetReason()))
	if e.cfg.IndependentRCD {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for e.ctx.Err() == nil {
			e.mu.Lock()
			active := len(e.diffCancels[jobID]) > 0
			e.mu.Unlock()

			// After the in-process producers exit, the durable intent prevents
			// redeliveries from submitting new RC writes for this operation.
			if !active {
				pending, err := e.parkManifestCopies(jobID)
				if err != nil {
					e.log().Warn("reconcile canceled manifest copies", zap.String("job_id", jobID), logging.Err(err))
				} else if !pending {
					e.emitCommandResult(commandID, command, true, nil)
					return
				}
			}
			select {
			case <-e.ctx.Done():
			case <-ticker.C:
			}
		}
		return
	}

	e.emitCommandResult(commandID, command, true, nil)
}

func (e *Executor) failExpiredCommand(commandID string, command *agentv1.Command) {
	cause := errors.New("command deadline exceeded before execution")
	if e.cfg.IndependentRCD && command.GetRcloneExecution() == nil {
		if err := e.finishOutstandingCopies(commandID); err != nil {
			if !errors.Is(err, errCopyRecheck) {
				e.log().Warn("recover expired command", zap.String("command_id", commandID), logging.Err(err))
				return
			}
			cause = err
		}
	}
	detail := workerError(agentv1.ErrorCode_ERROR_CODE_COMMAND_DEADLINE_EXCEEDED, "command_deadline", cause)
	e.log().Warn("agent command deadline exceeded",
		zap.String("command_id", commandID),
		zap.String("action", commandActionName(command)),
		zap.String("attempt_id", command.GetAttemptId()))
	if command.GetStartCopy() != nil || command.GetStartSize() != nil || command.GetStartMove() != nil {
		if command.GetRcloneExecution() != nil {
			e.finishUnsubmitted(commandID, command, agentcontract.AgentAttemptReceived, "command_deadline", detail)
			return
		}
		if err := e.emitAttempt(command, agentcontract.AgentAttemptFailed, "job_failed", "command_deadline", nil, detail, 0); err != nil {
			e.log().Error("expired Agent attempt failure persistence failed",
				zap.String("command_id", commandID),
				zap.String("attempt_id", command.GetAttemptId()),
				logging.Err(err))
		}
	}
	e.emitCommandResult(commandID, command, false, detail)
}

// SetServerTime aligns command deadline checks with the clock that created the
// deadline. Worker and Server wall clocks can differ even when the stream is
// healthy; using the ServerHello timestamp prevents valid commands from being
// rejected solely because the Worker node is ahead.
func (e *Executor) SetServerTime(serverTime, observedAt time.Time) {
	e.serverOffset.Store(int64(serverTime.Sub(observedAt)))
}

// PruneFinishedAttempts drops attempts that finished longer ago than the
// attempt-log retention.
//
// It shares that retention on purpose: the two records answer the same
// question ("what happened in this shard"), so keeping one alive after the
// other dies only produces artifacts an operator cannot read. QueryAttemptLogs
// also resolves an attempt row before reading its log file, so a log that
// outlives its row is unreachable by construction.
func (e *Executor) PruneFinishedAttempts(ctx context.Context) (int, error) {
	if e.cfg.AttemptLogRetention <= 0 {
		return 0, nil
	}
	return e.store.PruneTerminalAttempts(ctx, time.Now().UTC(), e.cfg.AttemptLogRetention)
}

func (e *Executor) serverNow() time.Time {
	return time.Now().Add(time.Duration(e.serverOffset.Load()))
}

func (e *Executor) CompleteCommand(commandID string, command *agentv1.Command, success bool, detail *agentv1.ErrorDetail) {
	e.emitCommandResult(commandID, command, success, detail)
}

func (e *Executor) Snapshot(ctx context.Context) (*agentv1.Snapshot, error) {
	// Unfinished attempts, plus finished ones the Server has not ACKed yet; see
	// ListSnapshotAttempts. The Server re-locks every attempt it is sent on
	// each reconnect, so the long tail of ACKed history stays out.
	// After the new connection is installed, include any unknown observation
	// still being committed by a producer that used the previous connection.
	e.unknownMu.Lock()
	attempts, err := e.store.ListSnapshotAttempts(ctx)
	e.unknownMu.Unlock()
	if err != nil {
		return nil, err
	}
	configState, err := e.store.RemoteConfigState(ctx)
	if err != nil {
		return nil, err
	}
	result := &agentv1.Snapshot{
		RcloneInstanceId:       e.cfg.RcloneInstanceID,
		EffectiveConfigVersion: configState.EffectiveVersion,
		PendingConfigVersion:   configState.DesiredVersion,
	}
	for _, attempt := range attempts {
		item := &agentv1.AttemptSnapshot{
			AttemptId: attempt.AttemptID, AssignmentVersion: attempt.AssignmentVersion,
			SchedulerEpoch: attempt.SchedulerEpoch, State: jobState(attempt.State),
		}
		if len(attempt.Progress) > 0 {
			var progress agentv1.Progress
			if proto.Unmarshal(attempt.Progress, &progress) == nil {
				item.Progress = &progress
			}
		}
		if len(attempt.LastError) > 0 {
			var detail agentv1.ErrorDetail
			if proto.Unmarshal(attempt.LastError, &detail) == nil {
				item.LastError = &detail
			}
		}
		if e.cfg.IndependentRCD && (attempt.DeferredUnsubmitted || attempt.State == agentcontract.AgentAttemptUnknown) {
			item.State = agentv1.JobState_JOB_STATE_UNKNOWN
			item.RcloneExecution = &agentv1.RcloneExecution{NodeUid: e.cfg.NodeUID, StateStoreId: e.cfg.StateStoreID,
				ExecuteId: e.cfg.RcloneInstanceID, Group: attempt.AttemptID}
		}
		result.Attempts = append(result.Attempts, item)
	}
	return result, nil
}

func (e *Executor) Drain() {
	e.draining.Store(true)
	e.log().Info("agent scheduling state changed", zap.String("state", "draining"))
}
func (e *Executor) IsDraining() bool { return e.draining.Load() || e.resultBacklog.Load() != nil }

// Degraded reports whether local durable state reached a protection limit.
// The Agent keeps supervising rclone but stops accepting new work.
func (e *Executor) Degraded(ctx context.Context) (bool, string, error) {
	if e.resultBacklog.Load() != nil {
		return true, "command_result_backlog", nil
	}
	return e.storageDegraded(ctx)
}

func (e *Executor) storageDegraded(ctx context.Context) (bool, string, error) {
	_, eventBytes, err := e.store.DurableUsage(ctx)
	if err != nil {
		return false, "", err
	}
	if eventBytes >= agentstate.MaxDurableEventBytes-agentstate.DurableEventTerminalReserveBytes {
		e.draining.Store(true)
		return true, "durable_event_queue_full", nil
	}
	_, resultBytes, err := e.store.ResultUsage(ctx)
	if err != nil {
		return false, "", err
	}
	if resultBytes >= agentstate.MaxResultOutboxBytes {
		e.draining.Store(true)
		return true, "result_outbox_full", nil
	}
	return false, "", nil
}

func (e *Executor) launchStart(commandID string, command *agentv1.Command) {
	e.mu.Lock()
	if _, exists := e.executing[command.GetAttemptId()]; exists {
		e.mu.Unlock()
		return
	}
	e.executing[command.GetAttemptId()] = struct{}{}
	e.mu.Unlock()
	go func() {
		defer func() {
			e.mu.Lock()
			delete(e.executing, command.GetAttemptId())
			e.mu.Unlock()
		}()
		if command.GetStartSize() != nil {
			e.startSize(commandID, command)
		} else if command.GetStartMove() != nil {
			e.startMove(commandID, command)
		} else {
			e.startCopy(commandID, command)
		}
	}()
}

func (e *Executor) launchCommand(commandID string, command *agentv1.Command) {
	go e.executeCommand(commandID, command)
}

// Recover resumes observation only within the current rclone process
// generation. It never adopts a Job created by an older generation.
func (e *Executor) Recover(ctx context.Context) error {
	attempts, err := e.store.ListRecoverableAttempts(ctx)
	if err != nil {
		return err
	}
	e.logCtx(ctx).Info("agent recovery started",
		zap.Int("recoverable_attempts", len(attempts)),
		zap.String("rclone_instance", e.cfg.RcloneInstanceID))
	for _, persisted := range attempts {
		if e.attemptLogs != nil {
			switch persisted.State {
			case agentcontract.AgentAttemptSucceeded, agentcontract.AgentAttemptFailed, agentcontract.AgentAttemptCanceled, agentcontract.AgentAttemptInterrupted:
				e.attemptLogs.setActive(persisted.AttemptID, false)
			default:
				e.attemptLogs.setActive(persisted.AttemptID, true)
			}
		}
		var command agentv1.Command
		if err := proto.Unmarshal(persisted.CommandPayload, &command); err != nil {
			return fmt.Errorf("decode command for attempt %s: %w", persisted.AttemptID, err)
		}
		if e.cfg.IndependentRCD || command.GetRcloneExecution() != nil {
			id := command.GetRcloneExecution()
			if !e.cfg.IndependentRCD || id == nil || id.StateStoreId != e.cfg.StateStoreID || id.NodeUid != e.cfg.NodeUID || id.Group != persisted.AttemptID || persisted.WorkerID != e.cfg.WorkerID {
				e.log().Warn("holding unresolved rcd assignment", zap.String("attempt_id", persisted.AttemptID))
				continue
			}
			if persisted.RcloneInstanceID != e.cfg.RcloneInstanceID {
				// BeginExecution commits the intent and starting state together,
				// before the RC start. A matching receipt alone proves no start.
				if persisted.State == agentcontract.AgentAttemptReceived && persisted.IntentRcloneInstanceID == "" &&
					persisted.RcloneJobID == nil && id.ExecuteId == persisted.RcloneInstanceID &&
					command.GetAttemptId() == persisted.AttemptID && command.GetAssignmentVersion() == persisted.AssignmentVersion &&
					attemptSchedulerEpoch(&command) == persisted.SchedulerEpoch {
					detail := workerError(agentv1.ErrorCode_ERROR_CODE_RCLONE_UNAVAILABLE, "agent_restart", errors.New("assigned rcd was replaced before submission"))
					go e.finishUnsubmitted(persisted.CommandID, &command, agentcontract.AgentAttemptReceived, "agent_restart", detail)
					continue
				}
				if persisted.RcloneJobID != nil {
					go e.failReplacedRcloneJob(persisted.CommandID, &command, *persisted.RcloneJobID, persisted.RcloneInstanceID)
					continue
				}
				// Only an intent without a confirmed job may have crossed a restart.
				// Its unique group can be rediscovered, but must never be submitted again.
				if persisted.RcloneGroup == id.Group && (persisted.State == agentcontract.AgentAttemptStarting || persisted.State == agentcontract.AgentAttemptUnknown) {
					e.discoverJob(persisted.CommandID, &command, id.Group)
				}
				continue
			}
		}
		switch persisted.State {
		case agentcontract.AgentAttemptReceived:
			// The Server re-arms delivery for this receipt when the session
			// reconnects. It supplies the primary epoch and Server clock
			// before the executor decides whether preparation may resume.
			continue
		case agentcontract.AgentAttemptStarting, agentcontract.AgentAttemptUnknown:
			if persisted.IntentRcloneInstanceID != e.cfg.RcloneInstanceID {
				e.logCtx(ctx).Warn("agent recovery interrupted stale attempt",
					zap.String("attempt_id", persisted.AttemptID),
					zap.String("old_rclone_instance", persisted.IntentRcloneInstanceID),
					zap.String("current_rclone_instance", e.cfg.RcloneInstanceID))
				_ = e.emitAttempt(&command, agentcontract.AgentAttemptInterrupted, "job_interrupted", "agent_restart", nil,
					workerError(agentv1.ErrorCode_ERROR_CODE_RESULT_LOST, "agent_restart", errors.New("execution belongs to an older rclone generation")), 0)
				continue
			}
			if persisted.RcloneJobID != nil {
				e.logCtx(ctx).Info("agent recovery resumed rclone watch",
					zap.String("attempt_id", persisted.AttemptID),
					zap.Int64("rclone_job_id", *persisted.RcloneJobID))
				go e.watch(persisted.CommandID, &command, *persisted.RcloneJobID)
				continue
			}
			e.discoverJob(persisted.CommandID, &command, persisted.RcloneGroup)
		case agentcontract.AgentAttemptRunning, agentcontract.AgentAttemptStopping:
			if persisted.RcloneInstanceID != e.cfg.RcloneInstanceID || persisted.RcloneJobID == nil {
				e.logCtx(ctx).Warn("agent recovery interrupted unowned rclone job",
					zap.String("attempt_id", persisted.AttemptID),
					zap.String("persisted_rclone_instance", persisted.RcloneInstanceID),
					zap.String("current_rclone_instance", e.cfg.RcloneInstanceID))
				_ = e.emitAttempt(&command, agentcontract.AgentAttemptInterrupted, "job_interrupted", "agent_restart", nil,
					workerError(agentv1.ErrorCode_ERROR_CODE_RESULT_LOST, "agent_restart", errors.New("running Job belongs to an older or unknown rclone generation")), 0)
				continue
			}
			e.logCtx(ctx).Info("agent recovery resumed rclone watch",
				zap.String("attempt_id", persisted.AttemptID),
				zap.Int64("rclone_job_id", *persisted.RcloneJobID))
			go e.watch(persisted.CommandID, &command, *persisted.RcloneJobID)
		}
	}
	e.logCtx(ctx).Info("agent recovery completed", zap.Int("recoverable_attempts", len(attempts)))
	return nil
}

// discoverJob never submits a job. The persisted intent remains authoritative
// when the start response or the local running checkpoint was lost.
func (e *Executor) discoverJob(id string, command *agentv1.Command, group string) {
	if !e.cfg.IndependentRCD {
		go e.recoverByGroup(id, command, group)
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	attemptID := command.GetAttemptId()
	if _, exists := e.discovering[attemptID]; !exists {
		e.discovering[attemptID] = pendingDiscovery{
			pendingCommand: pendingCommand{id: id, command: command},
			group:          group, next: time.Now(), delay: e.cfg.PollInterval,
		}
	}
}

func (e *Executor) recheckDiscovery(now time.Time) {
	e.mu.Lock()
	var due pendingDiscovery
	for _, item := range e.discovering {
		if !item.next.After(now) && (due.command == nil || item.next.Before(due.next)) {
			due = item
		}
	}
	e.mu.Unlock()
	if due.command == nil {
		return
	}
	attemptID := due.command.GetAttemptId()
	var err error
	if e.keepObservingAttempt(attemptID) {
		err = e.recoverByGroup(due.id, due.command, due.group)
	}
	if !due.warnedMissing && errors.Is(err, rcloneclient.ErrJobGroupNotFound) {
		e.log().Warn("rclone job group missing; assignment held pending execution evidence", zap.String("worker_id", e.cfg.WorkerID), zap.String("attempt_id", attemptID), zap.String("group", due.group))
		due.warnedMissing = true
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if err == nil {
		delete(e.discovering, attemptID)
		return
	}
	if errors.Is(err, rcloneclient.ErrDiscoveryPending) {
		due.delay = time.Second
	}
	due.next = time.Now().Add(due.delay)
	due.delay = min(due.delay*2, time.Minute)
	e.discovering[attemptID] = due
}

// Check the durable state before resuming a watch or discovery.
func (e *Executor) keepObservingAttempt(attemptID string) bool {
	attempt, err := e.store.GetAttempt(e.ctx, attemptID)
	if err != nil {
		return !errors.Is(err, agentstate.ErrAttemptNotFound)
	}
	switch attempt.State {
	case agentcontract.AgentAttemptInterrupted, agentcontract.AgentAttemptSucceeded, agentcontract.AgentAttemptFailed, agentcontract.AgentAttemptCanceled:
		return false
	default:
		return true
	}
}

// The daemon monitor restarts this Agent after a generation change. Persist the
// acknowledged identity for its successor while retaining the immutable start
// command with the originally assigned generation.
func (e *Executor) reconcileStartError(commandID string, command *agentv1.Command, err error) {
	if rcloneclient.StartNotSubmitted(err) {
		detail := workerError(agentv1.ErrorCode_ERROR_CODE_RCLONE_UNAVAILABLE, "start_rclone_job", err)
		e.finishUnsubmitted(commandID, command, agentcontract.AgentAttemptStarting, "start_rclone_job", detail)
		return
	}
	var accepted *rcloneclient.AcceptedInNewGeneration
	if !errors.As(err, &accepted) {
		e.markUncertain(command, "submission_unknown", err, 0)
		e.discoverJob(commandID, command, command.AttemptId)
		return
	}
	for e.ctx.Err() == nil {
		if err := e.store.MarkRunning(e.ctx, command.AttemptId, accepted.ExecuteID, accepted.JobID, time.Now()); err == nil || !e.keepObservingAttempt(command.AttemptId) {
			return
		} else {
			e.log().Warn("checkpoint replacement rcd job", zap.String("attempt_id", command.AttemptId), logging.Err(err))
		}
		select {
		case <-e.ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (e *Executor) markUncertain(command *agentv1.Command, stage string, cause error, jobID int64) {
	_ = e.emitAttempt(command, agentcontract.AgentAttemptUnknown, "job_unknown", stage, nil, workerError(agentv1.ErrorCode_ERROR_CODE_RCLONE_UNAVAILABLE, stage, cause), jobID)
}

func (e *Executor) recoverByGroup(commandID string, command *agentv1.Command, group string) error {
	if group == "" {
		group = command.GetAttemptId()
	}
	connection := e.connectionID.Load()
	status, err := e.rclone.UniqueJobByGroup(e.ctx, group)
	if e.cfg.IndependentRCD && err == nil && (status.ExecuteID != e.cfg.RcloneInstanceID || status.Group != group || status.ID <= 0) {
		err = fmt.Errorf("discovered rclone job has different identity")
	}
	if err != nil {
		if e.cfg.IndependentRCD {
			switch {
			case errors.Is(err, rcloneclient.ErrJobGroupNotFound):
				// An in-flight start can register after this scan, even on
				// a replacement daemon.
				e.markUncertain(command, "rclone_group_missing", err, 0)
			case !errors.Is(err, rcloneclient.ErrDiscoveryPending):
				e.markUncertain(command, "discover_rclone_job", err, 0)
			}
			return err
		}
		e.log().Error("rclone job recovery failed",
			zap.String("command_id", commandID),
			zap.String("attempt_id", command.GetAttemptId()),
			zap.String("group", group),
			logging.Err(err))
		if errors.Is(err, rcloneclient.ErrJobGroupNotFound) {
			// The job table has no job for this attempt: rclone restarted, or
			// the finished result outlived --rc-job-expire-duration. Neither
			// can be recovered by retrying, so close the attempt as
			// interrupted (like watch's reportLostJob) instead of leaving a
			// non-terminal unknown attempt in every reconnect snapshot.
			detail := workerError(agentv1.ErrorCode_ERROR_CODE_RESULT_LOST, "discover_rclone_job", err)
			_ = e.emitAttempt(command, agentcontract.AgentAttemptInterrupted, "job_interrupted", "discover_rclone_job", nil, detail, 0)
			e.emitCommandResult(commandID, command, false, detail)
			return err
		}
		code := agentv1.ErrorCode_ERROR_CODE_RCLONE_JOB_NOT_FOUND
		if errors.Is(err, rcloneclient.ErrJobGroupAmbiguous) {
			code = agentv1.ErrorCode_ERROR_CODE_RCLONE_JOB_AMBIGUOUS
		}
		_ = e.emitAttempt(command, agentcontract.AgentAttemptUnknown, "job_unknown", "discover_rclone_job", nil,
			workerError(code, "discover_rclone_job", err), 0)
		return err
	}
	e.log().Info("rclone job recovered",
		zap.String("command_id", commandID),
		zap.String("attempt_id", command.GetAttemptId()),
		zap.String("group", group),
		zap.Int64("rclone_job_id", status.ID))
	if err := e.checkpointStartedJob(command, status.ID, runningStage(command), connection); err != nil {
		e.log().Error("rclone recovered job checkpoint failed",
			zap.String("command_id", commandID),
			zap.String("attempt_id", command.GetAttemptId()),
			zap.Int64("rclone_job_id", status.ID),
			logging.Err(err))
		return err
	}
	go e.watch(commandID, command, status.ID)
	return nil
}

// spillKnownFiles writes an inline list of confirmed regular files to a
// temporary --files-from-raw list.
//
// rclone evaluates inline paths as one IncludeRule per path and tests every
// source entry against every rule: an 80k-path shard over a 500k-entry root is
// tens of billions of glob matches and never reaches a transfer. A files-from
// list is a hash lookup, so the cost is linear in the listed paths. The spill
// is only valid for confirmed files: a files-from entry that names a directory
// does not recurse, while the "/dir/**" include rule does.
//
// rclone reads the whole list while building the job filter, before the RC
// sync/copy call returns (verified against rclone v1.75), so the caller may
// remove the file on any early return; cleanupStaleFilesFrom covers crash
// residue from a previous process.
func (e *Executor) independentFilesFrom(attemptID string) string {
	return filepath.Join(e.filesFromDir(), fmt.Sprintf("independent-%s%x.txt", filesFromPrefix(e.cfg.WorkerID), sha256.Sum256([]byte(attemptID))))
}

func (e *Executor) spillKnownFiles(attemptID, srcFs string, paths []string) (string, func(), error) {
	file, err := os.CreateTemp(e.filesFromDir(), filesFromPrefix(e.cfg.WorkerID)+"*.txt")
	if err != nil {
		return "", nil, fmt.Errorf("create files-from list: %w", err)
	}
	remove := func() { _ = os.Remove(file.Name()) }
	fail := func(err error) (string, func(), error) {
		_ = file.Close()
		remove()
		return "", nil, err
	}
	if e.cfg.IndependentRCD {
		if err := file.Chmod(0640); err != nil {
			return fail(err)
		}
	}
	w := bufio.NewWriter(file)
	for _, p := range paths {
		rel := strings.TrimPrefix(rcloneclient.RelToFsRoot(srcFs, p), "/")
		if rel == "" {
			continue
		}
		if _, err := w.WriteString(rel); err != nil {
			return fail(err)
		}
		if err := w.WriteByte('\n'); err != nil {
			return fail(err)
		}
	}
	if err := w.Flush(); err != nil {
		return fail(err)
	}
	if err := file.Close(); err != nil {
		remove()
		return "", nil, err
	}
	if e.cfg.IndependentRCD {
		target := e.independentFilesFrom(attemptID)
		if err := os.Rename(file.Name(), target); err != nil {
			remove()
			return "", nil, err
		}
		return target, func() {}, nil
	}
	return file.Name(), remove, nil
}

func (e *Executor) beginSubmission(commandID string, command *agentv1.Command, stage string) bool {
	if e.cfg.IndependentRCD {
		bw := command.GetStartCopy().GetBandwidthLimit()
		if command.GetStartMove() != nil {
			bw = command.GetStartMove().GetBandwidthLimit()
		}
		if err := rcloneclient.ValidateBandwidthLimit(bw); err != nil {
			e.failAttempt(commandID, command, "bandwidth_limit", agentv1.ErrorCode_ERROR_CODE_PROTOCOL_VIOLATION, err)
			return false
		}
	}
	intent := agentstate.ExecutionIntent{
		AttemptID: command.GetAttemptId(), CommandID: commandID,
		AssignmentVersion: command.GetAssignmentVersion(), SchedulerEpoch: attemptSchedulerEpoch(command),
		RcloneInstanceID: e.cfg.RcloneInstanceID, RcloneGroup: command.GetAttemptId(),
	}
	change, _, err := e.attemptEvent(command, agentcontract.AgentAttemptStarting, "job_starting", stage, nil, nil, 0, e.connectionID.Load())
	if err != nil {
		e.failAttempt(commandID, command, "encode_starting", agentv1.ErrorCode_ERROR_CODE_INTERNAL, err)
		return false
	}
	intent.Starting = &change
	if err := e.store.BeginExecution(e.ctx, intent); err != nil {
		e.failAttempt(commandID, command, "persist_intent", agentv1.ErrorCode_ERROR_CODE_LOCAL_STATE_UNAVAILABLE, err)
		return false
	}
	if e.attemptLogs != nil {
		e.attemptLogs.setActive(command.AttemptId, true)
		e.attemptLogs.append(command.AttemptId, "info", stage, "job_starting", false)
	}
	return true
}

func (e *Executor) startCopy(commandID string, command *agentv1.Command) {
	action := command.GetStartCopy()
	copyCtx, finishPreparation := e.startDiffManifest(commandID, command.GetAttemptId())
	defer finishPreparation()
	e.log().Info("rclone copy starting",
		zap.String("command_id", commandID),
		zap.String("attempt_id", command.GetAttemptId()),
		zap.String("source", redactedFS(action.GetSourceFs())),
		zap.String("destination", redactedFS(action.GetDestinationFs())),
		zap.Int("files", len(action.GetPaths())),
		zap.Int("directories", len(action.GetDirectories())),
		zap.Uint32("transfers", action.GetTransfers()),
		zap.Uint32("checkers", action.GetCheckers()),
		zap.String("remote_config_version", action.GetRemoteConfigVersion()))
	if err := e.requireRemoteConfig(e.ctx, action.GetRemoteConfigVersion()); err != nil {
		e.failAttempt(commandID, command, "remote_config", agentv1.ErrorCode_ERROR_CODE_REMOTE_CONFIG_INVALID, err)
		return
	}
	if !e.cfg.IndependentRCD && !e.beginSubmission(commandID, command, "starting") {
		return
	}
	filesFrom := ""
	var manifestDirs []string
	if action.GetManifestPath() != "" {
		manifestPath := action.GetManifestPath()
		manifestType := action.GetManifestType()
		availableManifest, manifestErr := e.ensureManifestAvailable(copyCtx, manifestPath, action.GetManifestStagingPath(), action.GetTaskId(), command.GetAttemptId(), action.GetManifestLocalAllowed())
		if manifestErr != nil {
			e.log().Error("manifest availability check failed",
				zap.String("command_id", commandID),
				zap.String("attempt_id", command.GetAttemptId()),
				zap.String("manifest", manifestPath),
				zap.String("staging", action.GetManifestStagingPath()),
				logging.Err(manifestErr))
			e.failAttempt(commandID, command, "stage_manifest", agentv1.ErrorCode_ERROR_CODE_RCLONE_UNAVAILABLE, manifestErr)
			return
		}

		// For directory manifests, read the manifest content and populate Directories
		// instead of using FilesFromRaw, since rclone's --files-from doesn't handle
		// directories well.
		if manifestType == "dir_list" {
			e.log().Info("manifest is dir_list; reading directories",
				zap.String("command_id", commandID),
				zap.String("attempt_id", command.GetAttemptId()),
				zap.String("manifest", availableManifest))
			dirs, readErr := e.readManifestAsDirs(availableManifest)
			if readErr != nil {
				e.log().Error("manifest dir reading failed",
					zap.String("command_id", commandID),
					zap.String("attempt_id", command.GetAttemptId()),
					zap.String("manifest", availableManifest),
					logging.Err(readErr))
				e.failAttempt(commandID, command, "read_manifest", agentv1.ErrorCode_ERROR_CODE_RCLONE_UNAVAILABLE, readErr)
				return
			}
			manifestDirs = dirs
			e.log().Info("manifest loaded directories",
				zap.Int("directories", len(dirs)),
				zap.String("command_id", commandID),
				zap.String("attempt_id", command.GetAttemptId()))
		} else {
			filesFrom = availableManifest
		}
	}
	// Merge manifest directories with explicit directories from the command
	dirs := append([]string(nil), action.GetDirectories()...)
	if len(manifestDirs) > 0 {
		dirs = append(dirs, manifestDirs...)
	}

	if err := copyCtx.Err(); err != nil {
		e.failAttempt(commandID, command, "prepare_copy", agentv1.ErrorCode_ERROR_CODE_RCLONE_UNAVAILABLE, err)
		return
	}
	files := append([]string(nil), action.GetPaths()...)
	// rclone rejects --files-from-raw combined with any other filter (min-age),
	// and a real-name list does not select the --links virtual .rclonelink
	// entries. Keep IncludeRule for those two modes.
	if filesFrom == "" && action.GetKnownFiles() && !action.GetLinks() && action.GetMinAge() == "" && len(dirs) == 0 && len(files) > 0 {
		spill, cleanup, spillErr := e.spillKnownFiles(command.AttemptId, action.GetSourceFs(), files)
		if spillErr != nil {
			e.log().Error("files-from spill failed",
				zap.String("command_id", commandID),
				zap.String("attempt_id", command.GetAttemptId()),
				zap.Int("files", len(files)),
				logging.Err(spillErr))
			e.failAttempt(commandID, command, "spill_files_from", agentv1.ErrorCode_ERROR_CODE_RCLONE_UNAVAILABLE, spillErr)
			return
		}
		// e.watch blocks until the job is terminal, so the list outlives the
		// rclone filter setup and is removed with the job.
		defer cleanup()
		e.log().Info("rclone copy files-from spill",
			zap.String("command_id", commandID),
			zap.String("attempt_id", command.GetAttemptId()),
			zap.Int("files", len(files)),
			zap.String("path", spill))
		filesFrom = spill
		files = nil
	}
	if e.cfg.IndependentRCD && !e.beginSubmission(commandID, command, "starting") {
		return
	}
	connection := e.connectionID.Load()
	jobID, err := e.rclone.AsyncCopy(copyCtx, action.GetSourceFs(), action.GetDestinationFs(), "", command.GetAttemptId(), rcloneclient.JobConfig{
		BWLimit:            action.GetBandwidthLimit(),
		Transfers:          int(action.GetTransfers()),
		Checkers:           int(action.GetCheckers()),
		Files:              files,
		Dirs:               dirs,
		MinAge:             action.GetMinAge(),
		Update:             action.GetUpdate(),
		IgnoreExisting:     action.GetIgnoreExisting(),
		CheckSum:           action.GetChecksum(),
		IgnoreTimes:        action.GetIgnoreTimes(),
		MultiThreadCutoff:  action.GetMultiThreadCutoff(),
		MultiThreadStreams: int(action.GetMultiThreadStreams()),
		NoUpdateModTime:    action.NoUpdateModtime,
		Metadata:           action.GetMetadata(),
		Links:              action.GetLinks(),
		FilesFromRaw:       filesFrom,
		NoTraverse:         filesFrom != "",
		DryRun:             action.GetDryRun(),
		KnownFiles:         action.GetKnownFiles(),
	})
	if err != nil {
		e.log().Error("rclone copy start failed",
			zap.String("command_id", commandID),
			zap.String("attempt_id", command.GetAttemptId()),
			zap.String("source", redactedFS(action.GetSourceFs())),
			zap.String("destination", redactedFS(action.GetDestinationFs())),
			logging.Err(err))
		if e.cfg.IndependentRCD {
			e.reconcileStartError(commandID, command, err)
		} else {
			e.failAttempt(commandID, command, "start_rclone", agentv1.ErrorCode_ERROR_CODE_RCLONE_UNAVAILABLE, err)
		}
		return
	}
	e.log().Info("rclone copy accepted",
		zap.String("command_id", commandID),
		zap.String("attempt_id", command.GetAttemptId()),
		zap.Int64("rclone_job_id", jobID))
	if err := e.store.HitFault(e.ctx, faultinject.AgentRcloneAcceptedBeforeJobIDPersist); err != nil {
		e.log().Error("rclone copy checkpoint interrupted",
			zap.String("command_id", commandID),
			zap.String("attempt_id", command.GetAttemptId()),
			zap.Int64("rclone_job_id", jobID),
			logging.Err(err))
		return
	}
	if err := e.checkpointStartedJob(command, jobID, "copying", connection); err != nil {
		// The RC side effect may have succeeded while its local Job ID checkpoint
		// failed. Never start a second copy; reconciliation must resolve the group.
		_ = e.emitAttempt(command, agentcontract.AgentAttemptUnknown, "job_unknown", "reconciling", nil,
			workerError(agentv1.ErrorCode_ERROR_CODE_LOCAL_STATE_UNAVAILABLE, "checkpoint_rclone_job", err), jobID)
		e.discoverJob(commandID, command, command.GetAttemptId())
		return
	}
	e.watch(commandID, command, jobID)
}

func (e *Executor) startMove(commandID string, command *agentv1.Command) {
	action := command.GetStartMove()
	moveCtx, finishPreparation := e.startDiffManifest(commandID, command.GetAttemptId())
	defer finishPreparation()
	e.log().Info("rclone move starting",
		zap.String("command_id", commandID),
		zap.String("attempt_id", command.GetAttemptId()),
		zap.String("source", redactedFS(action.GetSourceFs())),
		zap.String("destination", redactedFS(action.GetDestinationFs())),
		zap.Int("files", len(action.GetPaths())),
		zap.Int("directories", len(action.GetDirectories())),
		zap.Uint32("transfers", action.GetTransfers()),
		zap.Uint32("checkers", action.GetCheckers()),
		zap.String("remote_config_version", action.GetRemoteConfigVersion()))
	if err := e.requireRemoteConfig(e.ctx, action.GetRemoteConfigVersion()); err != nil {
		e.failAttempt(commandID, command, "remote_config", agentv1.ErrorCode_ERROR_CODE_REMOTE_CONFIG_INVALID, err)
		return
	}
	if !e.cfg.IndependentRCD && !e.beginSubmission(commandID, command, "starting") {
		return
	}
	filesFrom := ""
	var manifestDirs []string
	if action.GetManifestPath() != "" {
		manifestPath := action.GetManifestPath()
		manifestType := action.GetManifestType()
		// StartMove carries no cross-region staging path, so the manifest must be
		// locally readable on this Worker (same-region shared worker_dir).
		if err := readableManifestFile(manifestPath); err != nil {
			e.log().Error("manifest not locally readable",
				zap.String("command_id", commandID),
				zap.String("attempt_id", command.GetAttemptId()),
				zap.String("manifest", manifestPath),
				logging.Err(err))
			e.failAttempt(commandID, command, "stage_manifest", agentv1.ErrorCode_ERROR_CODE_RCLONE_UNAVAILABLE, err)
			return
		}
		if manifestType == "dir_list" {
			e.log().Info("manifest is dir_list; reading directories",
				zap.String("command_id", commandID),
				zap.String("attempt_id", command.GetAttemptId()),
				zap.String("manifest", manifestPath))
			dirs, readErr := e.readManifestAsDirs(manifestPath)
			if readErr != nil {
				e.log().Error("manifest dir reading failed",
					zap.String("command_id", commandID),
					zap.String("attempt_id", command.GetAttemptId()),
					zap.String("manifest", manifestPath),
					logging.Err(readErr))
				e.failAttempt(commandID, command, "read_manifest", agentv1.ErrorCode_ERROR_CODE_RCLONE_UNAVAILABLE, readErr)
				return
			}
			manifestDirs = dirs
			e.log().Info("manifest loaded directories",
				zap.Int("directories", len(dirs)),
				zap.String("command_id", commandID),
				zap.String("attempt_id", command.GetAttemptId()))
		} else {
			filesFrom = manifestPath
		}
	}
	dirs := append([]string(nil), action.GetDirectories()...)
	if len(manifestDirs) > 0 {
		dirs = append(dirs, manifestDirs...)
	}

	if err := moveCtx.Err(); err != nil {
		e.failAttempt(commandID, command, "prepare_move", agentv1.ErrorCode_ERROR_CODE_RCLONE_UNAVAILABLE, err)
		return
	}
	files := append([]string(nil), action.GetPaths()...)
	if filesFrom == "" && action.GetKnownFiles() && !action.GetLinks() && action.GetMinAge() == "" && len(dirs) == 0 && len(files) > 0 {
		spill, cleanup, spillErr := e.spillKnownFiles(command.AttemptId, action.GetSourceFs(), files)
		if spillErr != nil {
			e.log().Error("files-from spill failed",
				zap.String("command_id", commandID),
				zap.String("attempt_id", command.GetAttemptId()),
				zap.Int("files", len(files)),
				logging.Err(spillErr))
			e.failAttempt(commandID, command, "spill_files_from", agentv1.ErrorCode_ERROR_CODE_RCLONE_UNAVAILABLE, spillErr)
			return
		}
		defer cleanup()
		e.log().Info("rclone move files-from spill",
			zap.String("command_id", commandID),
			zap.String("attempt_id", command.GetAttemptId()),
			zap.Int("files", len(files)),
			zap.String("path", spill))
		filesFrom = spill
		files = nil
	}
	if e.cfg.IndependentRCD && !e.beginSubmission(commandID, command, "starting") {
		return
	}
	connection := e.connectionID.Load()
	jobID, err := e.rclone.AsyncMove(moveCtx, action.GetSourceFs(), action.GetDestinationFs(), "", command.GetAttemptId(), rcloneclient.JobConfig{
		BWLimit:            action.GetBandwidthLimit(),
		Transfers:          int(action.GetTransfers()),
		Checkers:           int(action.GetCheckers()),
		Files:              files,
		Dirs:               dirs,
		MinAge:             action.GetMinAge(),
		MultiThreadCutoff:  action.GetMultiThreadCutoff(),
		MultiThreadStreams: int(action.GetMultiThreadStreams()),
		NoUpdateModTime:    action.NoUpdateModtime,
		Metadata:           action.GetMetadata(),
		Links:              action.GetLinks(),
		FilesFromRaw:       filesFrom,
		NoTraverse:         filesFrom != "",
		DryRun:             action.GetDryRun(),
	})
	if err != nil {
		e.log().Error("rclone move start failed",
			zap.String("command_id", commandID),
			zap.String("attempt_id", command.GetAttemptId()),
			zap.String("source", redactedFS(action.GetSourceFs())),
			zap.String("destination", redactedFS(action.GetDestinationFs())),
			logging.Err(err))
		if e.cfg.IndependentRCD {
			e.reconcileStartError(commandID, command, err)
		} else {
			e.failAttempt(commandID, command, "start_rclone", agentv1.ErrorCode_ERROR_CODE_RCLONE_UNAVAILABLE, err)
		}
		return
	}
	e.log().Info("rclone move accepted",
		zap.String("command_id", commandID),
		zap.String("attempt_id", command.GetAttemptId()),
		zap.Int64("rclone_job_id", jobID))
	if err := e.store.HitFault(e.ctx, faultinject.AgentRcloneAcceptedBeforeJobIDPersist); err != nil {
		e.log().Error("rclone move checkpoint interrupted",
			zap.String("command_id", commandID),
			zap.String("attempt_id", command.GetAttemptId()),
			zap.Int64("rclone_job_id", jobID),
			logging.Err(err))
		return
	}
	if err := e.checkpointStartedJob(command, jobID, "moving", connection); err != nil {
		_ = e.emitAttempt(command, agentcontract.AgentAttemptUnknown, "job_unknown", "reconciling", nil,
			workerError(agentv1.ErrorCode_ERROR_CODE_LOCAL_STATE_UNAVAILABLE, "checkpoint_rclone_job", err), jobID)
		e.discoverJob(commandID, command, command.GetAttemptId())
		return
	}
	e.watch(commandID, command, jobID)
}

// readManifestAsDirs reads a manifest file (either local or remote) and returns
// the list of directory paths. Each line in the manifest is treated as a directory.
// Trailing slashes are normalized: added if missing.
func (e *Executor) readManifestAsDirs(manifestPath string) ([]string, error) {
	var reader io.ReadCloser
	var err error

	// Check if manifest is locally accessible
	if _, statErr := os.Stat(manifestPath); statErr == nil {
		// Local file
		reader, err = os.Open(manifestPath)
		if err != nil {
			return nil, fmt.Errorf("open local manifest %s: %w", manifestPath, err)
		}
	} else {
		// Remote file - stage via rclone
		rc, ok := e.rclone.(manifestRclone)
		if !ok {
			return nil, fmt.Errorf("rclone client does not support manifest staging")
		}
		reader, err = rc.CatStream(e.ctx, manifestPath)
		if err != nil {
			return nil, fmt.Errorf("open remote manifest %s: %w", manifestPath, err)
		}
	}
	defer reader.Close()

	var dirs []string
	scanner := bufio.NewScanner(reader)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		// Ensure directory paths end with /
		if !strings.HasSuffix(line, "/") {
			line += "/"
		}
		dirs = append(dirs, line)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read manifest %s: %w", manifestPath, err)
	}
	return dirs, nil
}

func (e *Executor) startSize(commandID string, command *agentv1.Command) {
	action := command.GetStartSize()
	e.log().Info("rclone size starting",
		zap.String("command_id", commandID),
		zap.String("attempt_id", command.GetAttemptId()),
		zap.String("filesystem", redactedFS(action.GetFs())),
		zap.Int("files", len(action.GetPaths())),
		zap.Int("directories", len(action.GetDirectories())),
		zap.String("remote_config_version", action.GetRemoteConfigVersion()))
	if err := e.requireRemoteConfig(e.ctx, action.GetRemoteConfigVersion()); err != nil {
		e.failAttempt(commandID, command, "remote_config", agentv1.ErrorCode_ERROR_CODE_REMOTE_CONFIG_INVALID, err)
		return
	}
	if !e.beginSubmission(commandID, command, "measuring") {
		return
	}
	connection := e.connectionID.Load()
	jobID, err := e.rclone.AsyncSize(e.ctx, action.GetFs(), "", command.GetAttemptId(), rcloneclient.JobConfig{
		Files: append([]string(nil), action.GetPaths()...), Dirs: append([]string(nil), action.GetDirectories()...),
	})
	if err != nil {
		e.log().Error("rclone size start failed",
			zap.String("command_id", commandID),
			zap.String("attempt_id", command.GetAttemptId()),
			zap.String("filesystem", redactedFS(action.GetFs())),
			logging.Err(err))
		if e.cfg.IndependentRCD {
			e.reconcileStartError(commandID, command, err)
		} else {
			e.failAttempt(commandID, command, "start_rclone", agentv1.ErrorCode_ERROR_CODE_RCLONE_UNAVAILABLE, err)
		}
		return
	}
	e.log().Info("rclone size accepted",
		zap.String("command_id", commandID),
		zap.String("attempt_id", command.GetAttemptId()),
		zap.Int64("rclone_job_id", jobID))
	if err := e.store.HitFault(e.ctx, faultinject.AgentRcloneAcceptedBeforeJobIDPersist); err != nil {
		e.log().Error("rclone size checkpoint interrupted",
			zap.String("command_id", commandID),
			zap.String("attempt_id", command.GetAttemptId()),
			zap.Int64("rclone_job_id", jobID),
			logging.Err(err))
		return
	}
	if err := e.checkpointStartedJob(command, jobID, "measuring", connection); err != nil {
		_ = e.emitAttempt(command, agentcontract.AgentAttemptUnknown, "job_unknown", "reconciling", nil,
			workerError(agentv1.ErrorCode_ERROR_CODE_LOCAL_STATE_UNAVAILABLE, "checkpoint_rclone_job", err), jobID)
		e.discoverJob(commandID, command, command.GetAttemptId())
		return
	}
	e.watch(commandID, command, jobID)
}

// Always checkpoint an accepted or rediscovered job, even while disconnected.
// A running observation belongs to the session in which the RC call began.
// After a new handshake watch verifies the job again for that connection.
func (e *Executor) checkpointStartedJob(command *agentv1.Command, jobID int64, stage string, connection *string) error {
	if e.cfg.IndependentRCD && (connection == nil || connection != e.connectionID.Load()) {
		return e.store.MarkRunning(e.ctx, command.GetAttemptId(), e.cfg.RcloneInstanceID, jobID, time.Now())
	}
	event := e.jobEvent(command, agentv1.JobState_JOB_STATE_RUNNING, stage, nil, nil, jobID, connection)
	event.EventType = "job_started"
	payload, err := proto.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode job_started: %w", err)
	}
	_, err = e.store.MarkRunningAndEnqueueEvent(e.ctx, command.GetAttemptId(), e.cfg.RcloneInstanceID, jobID, agentstate.DurableEvent{
		AgentEpoch: e.cfg.AgentEpoch, EventID: event.GetEventId(), AttemptID: command.GetAttemptId(),
		EventType: "job_started", Payload: payload,
	})
	return err
}

func (e *Executor) watch(commandID string, command *agentv1.Command, jobID int64) {
	attemptID := command.GetAttemptId()
	e.mu.Lock()
	if _, exists := e.watching[attemptID]; exists {
		e.mu.Unlock()
		return
	}
	e.watching[attemptID] = struct{}{}
	e.mu.Unlock()
	defer func() {
		e.mu.Lock()
		delete(e.watching, attemptID)
		e.mu.Unlock()
	}()

	var reportedConnection *string
	pollDelay := e.cfg.PollInterval
	ticker := time.NewTicker(e.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-e.ctx.Done():
			return
		case <-ticker.C:
		}
		if e.cfg.IndependentRCD && !e.keepObservingAttempt(attemptID) {
			e.releaseStats(attemptID)
			return
		}
		connection := e.connectionID.Load()
		status, err := e.rclone.JobStatus(e.ctx, jobID)
		if e.cfg.IndependentRCD {
			if errors.Is(err, rcloneclient.ErrJobNotFound) && e.confirmMissingRcloneJob(e.ctx, e.cfg.RcloneInstanceID, jobID) {
				if persistErr := e.finishLostIndependentJob(commandID, command, jobID, e.cfg.RcloneInstanceID, err); persistErr == nil {
					e.releaseStats(attemptID)
					return
				} else {
					err = fmt.Errorf("persist lost rclone result: %w", persistErr)
				}
			}
			if err == nil && (status.ExecuteID != e.cfg.RcloneInstanceID || status.Group != attemptID || status.ID != jobID) {
				err = fmt.Errorf("rclone job identity changed")
			}
			if err != nil {
				e.markUncertain(command, "poll_rclone", err, jobID)
				reportedConnection = nil
				pollDelay = min(2*pollDelay, time.Minute)
				ticker.Reset(pollDelay)
				continue
			}
		}
		if err != nil {
			e.log().Error("rclone job status failed",
				zap.String("command_id", commandID),
				zap.String("attempt_id", attemptID),
				zap.Int64("rclone_job_id", jobID),
				logging.Err(err))
			if errors.Is(err, rcloneclient.ErrJobNotFound) {
				// The job is permanently gone (its finished result outlived
				// --rc-job-expire-duration, or rclone restarted), so no later
				// poll can recover the terminal status. Report the lost result
				// once and stop; retrying forever would enqueue a durable
				// job_unknown event on every tick, flooding the journal and
				// starving progress events.
				e.reportLostJob(commandID, command, jobID, err)
				return
			}
			_ = e.emitAttempt(command, agentcontract.AgentAttemptUnknown, "job_unknown", "polling", nil,
				workerError(agentv1.ErrorCode_ERROR_CODE_RCLONE_UNAVAILABLE, "poll_rclone", err), jobID)
			continue
		}
		if pollDelay != e.cfg.PollInterval {
			pollDelay = e.cfg.PollInterval
			ticker.Reset(pollDelay)
		}
		progress, progressErr := e.rclone.Progress(e.ctx, attemptID)
		if progressErr != nil {
			e.log().Debug("rclone job progress failed",
				zap.String("command_id", commandID),
				zap.String("attempt_id", attemptID),
				zap.Int64("rclone_job_id", jobID),
				logging.Err(progressErr))
		}
		protoProgress := progressMessage(progress)
		if !status.Finished {
			if e.cfg.IndependentRCD {
				_, _, stopErr := e.store.PendingStop(e.ctx, attemptID)
				if stopErr == nil {
					connection := e.connectionID.Load()
					attempt, err := e.store.GetAttempt(e.ctx, attemptID)
					if err != nil {
						continue
					}
					if attempt.State != agentcontract.AgentAttemptStopping || (connection != nil && reportedConnection != connection) {
						if err := e.emitAttempt(command, agentcontract.AgentAttemptStopping, "job_stopping", "stopping", protoProgress, nil, jobID); err != nil {
							continue
						}
						reportedConnection = connection
					}
					if stopper, ok := e.rclone.(interface {
						StopGroup(context.Context, string) error
					}); ok {
						if err := stopper.StopGroup(e.ctx, attemptID); err != nil {
							e.log().Warn("stop rclone", zap.String("attempt_id", attemptID), logging.Err(err))
						}
					}
					continue
				}
			}
			if e.cfg.IndependentRCD && connection != nil && reportedConnection != connection && connection == e.connectionID.Load() {
				// Re-observe after reconnect. A persisted running row alone cannot
				// prove the job still exists in this daemon.
				change, _, err := e.attemptEvent(command, agentcontract.AgentAttemptRunning, "job_started", runningStage(command), protoProgress, nil, jobID, connection)
				change.ExpectedFrom = []agentcontract.AgentAttemptState{agentcontract.AgentAttemptUnknown, agentcontract.AgentAttemptRunning}
				if err == nil {
					_, err = e.store.TransitionAttemptAndEnqueueEvent(e.ctx, change)
				}
				if err == nil {
					reportedConnection = connection
				}
			}
			var transferring []string
			if progress != nil {
				transferring = progress.Transferring
			}
			_ = e.emitAttempt(command, agentcontract.AgentAttemptRunning, "job_running", runningStage(command), protoProgress, nil, jobID, transferring...)
			continue
		}
		var transferred []string
		if status.Success && command.GetStartSize() == nil {
			names, err := e.rclone.Transferred(e.ctx, attemptID)
			if err != nil {
				e.log().Warn("rclone transferred lookup failed", zap.String("attempt_id", attemptID), logging.Err(err))
			}
			transferred = capNames(names, maxLoggedTransferredNames)
		}
		// Keep the observed RC result while SQLite is unavailable. A subsequent
		// RC poll could outlive the daemon's finished-job retention.
		for {
			if err := e.finishObservedJob(commandID, command, status, protoProgress, transferred, nil); err == nil {
				e.releaseStats(attemptID)
				return
			} else if e.cfg.IndependentRCD && !e.keepObservingAttempt(attemptID) {
				e.releaseStats(attemptID)
				return
			} else {
				e.log().Warn("persist rclone result", zap.String("attempt_id", attemptID), zap.Int64("rclone_job_id", jobID), logging.Err(err))
			}
			select {
			case <-e.ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}
}

func (e *Executor) finishObservedJob(commandID string, command *agentv1.Command, status *rcloneclient.JobStatus, progress *agentv1.Progress, transferred []string, lostResult error) error {
	attempt, err := e.store.GetAttempt(e.ctx, command.GetAttemptId())
	if err != nil {
		return err
	}
	state, eventType, stage := agentcontract.AgentAttemptSucceeded, "job_succeeded", "completed"
	var detail *agentv1.ErrorDetail
	var sizeID string
	if lostResult != nil {
		state, eventType, stage = agentcontract.AgentAttemptFailed, "job_failed", "result_lost"
		detail = workerError(agentv1.ErrorCode_ERROR_CODE_RESULT_LOST, stage, lostResult)
		if attempt.State == agentcontract.AgentAttemptStopping {
			state, eventType = agentcontract.AgentAttemptCanceled, "job_canceled"
		}
	} else if attempt.State == agentcontract.AgentAttemptStopping && status.Success {
		// A graceful stop exits 0. Treating that as a completion is what let a
		// cancelled task finish as "completed": the attempt was asked to stop,
		// so it is canceled regardless of rclone's exit code.
		state, eventType, stage = agentcontract.AgentAttemptCanceled, "job_canceled", "canceled"
	} else if !status.Success {
		if attempt.State == agentcontract.AgentAttemptStopping && isCancellation(status.Error) {
			state, eventType, stage = agentcontract.AgentAttemptCanceled, "job_canceled", "canceled"
		} else {
			state, eventType, stage = agentcontract.AgentAttemptFailed, "job_failed", runningStage(command)
			detail = workerError(agentv1.ErrorCode_ERROR_CODE_INTERNAL, "rclone_job", errors.New(status.Error))
		}
	} else if command.GetStartSize() != nil {
		sizeProgress, err := sizeResultProgress(status.Output)
		if err != nil {
			state, eventType, stage = agentcontract.AgentAttemptFailed, "job_failed", "decode_size_result"
			detail = workerError(agentv1.ErrorCode_ERROR_CODE_INTERNAL, stage, err)
		} else {
			progress = sizeProgress
			// A pre-upgrade process may have persisted the size output in its
			// separate transaction immediately before it died.
			sizeID, err = e.store.ResultIDForCommand(e.ctx, commandID)
			if errors.Is(err, sql.ErrNoRows) {
				sizeID = uuid.NewString()
			} else if err != nil {
				return err
			}
		}
	}
	change, _, err := e.attemptEvent(command, state, eventType, stage, progress, detail, status.ID, e.connectionID.Load())
	if err != nil {
		return err
	}
	resultType := ""
	if sizeID != "" {
		resultType = "size"
	}
	// A canceled command is not a failed command: the work stopped because we
	// asked it to. Keep the command result successful for both succeeded and
	// canceled outcomes, but not for an outcome that still carries an error
	// (a lost result while stopping must remain a failed command).
	commandOK := state != agentcontract.AgentAttemptFailed && detail == nil
	start, err := e.commandCompletion(commandID, command, commandOK, detail, sizeID, resultType)
	if err != nil {
		return err
	}
	var stop *agentstate.CommandCompletion
	e.mu.Lock()
	pending, hasStop := e.stopCommands[attempt.AttemptID]
	e.mu.Unlock()
	if e.cfg.IndependentRCD {
		pending, hasStop, err = e.pendingStop(attempt.AttemptID)
		if err != nil {
			return err
		}
	}
	if hasStop {
		completion, err := e.commandCompletion(pending.id, pending.command, true, nil, "", "")
		if err != nil {
			return err
		}
		stop = &completion
	}
	var report []byte
	if identity := command.RcloneExecution; identity != nil {
		item := &agentv1.AttemptSnapshot{AttemptId: attempt.AttemptID, AssignmentVersion: attempt.AssignmentVersion, SchedulerEpoch: attempt.SchedulerEpoch, State: jobState(state), Progress: progress, LastError: detail, OutcomeId: change.EventID, RcloneExecution: observedExecution(identity, status.ExecuteID, status.ID)}
		if sizeID != "" {
			item.SizeOutput = status.Output
			item.ResultId = sizeID
		}
		report, err = proto.Marshal(item)
		if err != nil {
			return err
		}
	}
	if err := e.store.FinishAttempt(e.ctx, change, start, stop, sizeID, status.Output, report); err != nil {
		return err
	}
	logger := e.log().With(zap.String("command_id", commandID), zap.String("attempt_id", attempt.AttemptID), zap.Int64("rclone_job_id", status.ID))
	if source := startCommandSourceFs(command); source != "" {
		// The job's terminal error alone rarely identifies the remote in a
		// multi-hop task; keep the endpoints on every terminal line. A size job
		// has no destination, so omit the field rather than log it empty.
		// rclone accepts inline credentials in connection strings
		// (":s3,access_key_id=...:bucket"), so redact them like any error text.
		logger = logger.With(zap.String("source", redactedFS(source)))
		if destination := startCommandDestinationFs(command); destination != "" {
			logger = logger.With(zap.String("destination", redactedFS(destination)))
		}
	}
	switch state {
	case agentcontract.AgentAttemptCanceled:
		logger.Info("rclone job canceled")
	case agentcontract.AgentAttemptFailed:
		logger.Error("rclone job failed", logging.Err(errors.New(detail.GetTechnicalMessage())))
	default:
		logger.Info("rclone job succeeded")
	}
	if e.cfg.IndependentRCD {
		_ = os.Remove(e.independentFilesFrom(attempt.AttemptID))
	}
	if hasStop {
		e.takeStopCommand(attempt.AttemptID)
	}
	if e.attemptLogs != nil {
		e.attemptLogs.setActive(attempt.AttemptID, false)
		e.attemptLogs.append(attempt.AttemptID, "info", stage, attemptLogMessage(eventType, progress, detail, transferred), false)
	}
	return nil
}

// isCancellation reports whether rclone's terminal error is the result of
// canceling its context. The cause is usually wrapped: rclone's multi-thread
// copy and the AWS SDK v2 join causes with commas, producing messages such as
// "..., canceled, context canceled". Matching only the bare cause or a
// ": context canceled" suffix misclassified those stops as real failures.
func isCancellation(message string) bool {
	message = strings.ToLower(strings.TrimSpace(message))
	if message == "" {
		return false
	}
	if strings.Contains(message, "context canceled") {
		return true
	}
	// rclone can also surface only the AWS SDK's RequestCanceledError text.
	return message == "canceled" ||
		strings.HasSuffix(message, ": canceled") ||
		strings.HasSuffix(message, ", canceled")
}

func (e *Executor) confirmMissingRcloneJob(ctx context.Context, generation string, jobID int64) bool {
	lister, ok := e.rclone.(interface {
		ListJobs(context.Context) (*rcloneclient.JobList, error)
	})
	if !ok || generation == "" {
		return false
	}
	list, err := lister.ListJobs(ctx)
	return err == nil && list.ExecuteID == generation && !slices.Contains(list.JobIDs, jobID)
}

func (e *Executor) failReplacedRcloneJob(commandID string, command *agentv1.Command, jobID int64, previous string) {
	cause := fmt.Errorf("rclone job %d belongs to replaced generation %q", jobID, previous)
	for e.ctx.Err() == nil {
		if err := e.finishLostIndependentJob(commandID, command, jobID, previous, cause); err == nil || !e.keepObservingAttempt(command.GetAttemptId()) {
			return
		} else {
			e.log().Warn("persist lost rclone result", zap.String("attempt_id", command.AttemptId), logging.Err(err))
		}
		select {
		case <-e.ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (e *Executor) finishLostIndependentJob(commandID string, command *agentv1.Command, jobID int64, generation string, cause error) error {
	// Preserve the original job identity in the durable outcome even if the
	// current rcd has already reused its numeric job ID.
	return e.finishObservedJob(commandID, command, &rcloneclient.JobStatus{ID: jobID, ExecuteID: generation}, nil, nil, cause)
}

// reportLostJob closes out a watch whose rclone Job no longer exists. rclone
// keeps a finished async Job only for --rc-job-expire-duration, so a poll gap
// longer than that removes the only source of the terminal status; the result
// is unrecoverable and polling again is guaranteed to fail the same way. A
// stop that raced the expiry still resolves as canceled, like the normal
// stopping path in watch.
func (e *Executor) reportLostJob(commandID string, command *agentv1.Command, jobID int64, cause error) {
	attemptID := command.GetAttemptId()
	defer e.releaseStats(attemptID)
	attempt, err := e.store.GetAttempt(e.ctx, attemptID)
	if err != nil {
		e.log().Error("agent lost job attempt lookup failed",
			zap.String("command_id", commandID),
			zap.String("attempt_id", attemptID),
			zap.Int64("rclone_job_id", jobID),
			logging.Err(err))
	} else if attempt.State == agentcontract.AgentAttemptStopping {
		e.log().Info("rclone job canceled after result expired",
			zap.String("command_id", commandID),
			zap.String("attempt_id", attemptID),
			zap.Int64("rclone_job_id", jobID))
		_ = e.emitAttempt(command, agentcontract.AgentAttemptCanceled, "job_canceled", "canceled", nil, nil, jobID)
		if stop, ok := e.takeStopCommand(attemptID); ok {
			e.emitCommandResult(stop.id, stop.command, true, nil)
		}
		return
	}
	e.log().Warn("rclone job result lost",
		zap.String("command_id", commandID),
		zap.String("attempt_id", attemptID),
		zap.Int64("rclone_job_id", jobID))
	detail := workerError(agentv1.ErrorCode_ERROR_CODE_RESULT_LOST, "poll_rclone", cause)
	// Interrupted, not unknown: the result is gone for good, so the attempt
	// must become terminal. A non-terminal unknown attempt stays in every
	// reconnect snapshot, and AcceptSnapshot can then reconcile it back onto a
	// shard that failOrRetryShard has already requeued (pending -> unknown),
	// counting the retry again. Terminal also releases capacity on the Server
	// and makes HandleAgentAttemptUpdate run the retry immediately.
	_ = e.emitAttempt(command, agentcontract.AgentAttemptInterrupted, "job_interrupted", "polling", nil, detail, jobID)
	e.emitCommandResult(commandID, command, false, detail)
}

func (e *Executor) releaseStats(group string) {
	if group == "" {
		return
	}
	if err := e.rclone.DeleteStats(e.ctx, group); err != nil {
		e.log().Warn("rclone stats group release failed",
			zap.String("group", group),
			logging.Err(err))
	}
}

func (e *Executor) executeCommand(commandID string, command *agentv1.Command) {
	e.log().Info("agent command execution started",
		zap.String("command_id", commandID),
		zap.String("action", commandActionName(command)),
		zap.String("attempt_id", command.GetAttemptId()))
	var (
		resultType string
		result     any
		err        error
	)
	switch action := command.GetAction().(type) {
	case *agentv1.Command_StartList:
		// Listing is the one query that runs for as long as the source tree
		// demands: a directory with millions of entries takes minutes. Bind it
		// to the command deadline so a hung listing still terminates, and so a
		// single huge directory cannot pin the Agent forever.
		listCtx, done := e.commandScopedContext(command)
		defer done()
		if err = e.requireRemoteConfig(listCtx, action.StartList.GetRemoteConfigVersion()); err == nil {
			resultType = "list"
			result, err = e.rclone.List(listCtx, action.StartList.GetFs(), action.StartList.GetRemote())
		}
	case *agentv1.Command_StartListTopLevel:
		// Same reasoning as StartList: "top level" is non-recursive but still
		// enumerates every entry of the root, which is exactly the shape that
		// blows past the RC client's own 30s timeout on multi-million-file
		// directories.
		listCtx, done := e.commandScopedContext(command)
		defer done()
		if err = e.requireRemoteConfig(listCtx, action.StartListTopLevel.GetRemoteConfigVersion()); err == nil {
			resultType = "list_top_level"
			var listing rclonemodel.TopLevelListing
			// Only a scan sets the first-entry bound; browse listings wait for
			// the whole directory as before.
			firstEntryTimeout := time.Duration(action.StartListTopLevel.GetFirstEntryTimeoutMs()) * time.Millisecond
			listing, err = e.listTopLevel(listCtx, action.StartListTopLevel.GetFs(), action.StartListTopLevel.GetRemote(), firstEntryTimeout)
			result = struct {
				Directories        []string `json:"directories"`
				Files              []string `json:"files"`
				Truncated          bool     `json:"truncated,omitempty"`
				FirstEntryTimedOut bool     `json:"first_entry_timed_out,omitempty"`
			}{Directories: listing.Directories, Files: listing.Files, Truncated: listing.Truncated, FirstEntryTimedOut: listing.FirstEntryTimedOut}
		}
	case *agentv1.Command_Stat:
		resultType = "stat"
		statCtx, done := e.commandScopedContext(command)
		defer done()
		if err = e.requireRemoteConfig(statCtx, action.Stat.GetRemoteConfigVersion()); err == nil {
			var item *rcloneclient.ListItem
			item, err = e.rclone.Stat(statCtx, action.Stat.GetFs(), action.Stat.GetRemote())
			result = struct {
				Item *rcloneclient.ListItem `json:"item"`
			}{Item: item}
		}
	case *agentv1.Command_ReadFile:
		resultType = "read_file"
		readCtx, done := e.commandScopedContext(command)
		defer done()
		if err = e.requireRemoteConfig(readCtx, action.ReadFile.GetRemoteConfigVersion()); err == nil {
			result, err = e.readFileChunk(readCtx, action.ReadFile)
		}
	case *agentv1.Command_SplitManifest:
		resultType = "split_manifest"
		splitCtx, done := e.startManifestCommand(commandID, agentcontract.ManifestOperationID(action.SplitManifest.GetTaskId(), action.SplitManifest.GetManifestVersion()), command)
		defer done()
		if err = e.requireRemoteConfig(splitCtx, action.SplitManifest.GetRemoteConfigVersion()); err == nil {
			result, err = e.splitManifest(splitCtx, action.SplitManifest)
		}
	case *agentv1.Command_MeasureSourceSize:
		resultType = "measure_source_size"
		measureCtx, done := e.startManifestCommand(commandID, "", command)
		defer done()
		if err = e.requireRemoteConfig(measureCtx, action.MeasureSourceSize.GetRemoteConfigVersion()); err == nil {
			result, err = e.measureSourceSize(measureCtx, action.MeasureSourceSize)
		}
	case *agentv1.Command_BuildListManifest:
		resultType = "build_list_manifest"
		listCtx, done := e.startManifestCommand(commandID, agentcontract.ManifestOperationID(action.BuildListManifest.GetTaskId(), action.BuildListManifest.GetManifestVersion()), command)
		defer done()
		if err = e.requireRemoteConfig(listCtx, action.BuildListManifest.GetRemoteConfigVersion()); err == nil {
			result, err = e.buildListManifest(listCtx, action.BuildListManifest)
		}
	case *agentv1.Command_BuildDiffInventory:
		resultType = "build_diff_inventory"
		diffCtx, done := e.startManifestCommand(commandID, action.BuildDiffInventory.GetJobId(), command)
		defer done()
		if err = e.requireRemoteConfig(diffCtx, action.BuildDiffInventory.GetRemoteConfigVersion()); err == nil {
			result, err = e.buildDiffInventoryContext(diffCtx, action.BuildDiffInventory)
		}
	case *agentv1.Command_BuildDiffManifest:
		resultType = "build_diff_manifest"
		diffCtx, done := e.startManifestCommand(commandID, action.BuildDiffManifest.GetJobId(), command)
		defer done()
		if err = e.requireRemoteConfig(diffCtx, action.BuildDiffManifest.GetRemoteConfigVersion()); err == nil {
			result, err = e.buildDiffManifestContext(diffCtx, action.BuildDiffManifest)
		}
	case *agentv1.Command_CopyFile:
		// job_id 让这次拷贝登记进 manifest 操作表，使 CancelManifestOperation
		// 能打断它（数据洞察的属性清单归档依赖这一点）。空串保持旧行为。
		copyCtx, done := e.startManifestCommand(commandID, action.CopyFile.GetJobId(), command)
		defer done()
		if err = e.requireRemoteConfig(copyCtx, action.CopyFile.GetRemoteConfigVersion()); err == nil {
			resultType = "copy_file"
			err = e.copyFile(copyCtx, action.CopyFile.GetSourceFs(), action.CopyFile.GetSourceRemote(),
				action.CopyFile.GetDestinationFs(), action.CopyFile.GetDestinationRemote())
			result = struct{}{}
		}
	case *agentv1.Command_GetJobStatus:
		resultType = "job_status"
		var attempt agentstate.Attempt
		attempt, err = e.commandAttempt(command)
		if err == nil {
			if attempt.RcloneJobID == nil {
				err = fmt.Errorf("attempt has no rclone job ID")
			} else {
				var status *rcloneclient.JobStatus
				status, err = e.rclone.JobStatus(e.ctx, *attempt.RcloneJobID)
				if err == nil && e.cfg.IndependentRCD && (status.ExecuteID != e.cfg.RcloneInstanceID || status.Group != attempt.AttemptID || status.ID != *attempt.RcloneJobID) {
					err = errors.New("job status belongs to another execution")
				}
				result = status
			}
		}
	case *agentv1.Command_GetProgress:
		resultType = "progress"
		if _, err = e.commandAttempt(command); err == nil {
			result, err = e.rclone.Progress(e.ctx, command.GetAttemptId())
		}
	case *agentv1.Command_UpgradeAgent:
		u := action.UpgradeAgent
		if !e.cfg.IndependentRCD || u.NodeUid != e.cfg.NodeUID || u.StateStoreId != e.cfg.StateStoreID {
			err = errors.New("upgrade targets a different Agent installation")
		} else {
			err = e.cfg.Upgrade.run(e.ctx, commandID, u.TargetVersion, u.IncludeRclone, command.Deadline != nil && e.serverNow().Before(command.Deadline.AsTime()))
		}
		if errors.Is(err, errUpgradePending) {
			e.retryCommandWrite(func() bool {
				if releaseErr := e.store.ReleaseUpgradeObservation(e.ctx, commandID); releaseErr != nil {
					e.log().Error("release pending upgrade observation", zap.String("command_id", commandID), logging.Err(releaseErr))
					return false
				}
				return true
			})
			return
		}
		var detail *agentv1.ErrorDetail
		if err != nil {
			detail = workerError(agentv1.ErrorCode_ERROR_CODE_INTERNAL, "upgrade_agent", err)
			var outcome *upgradeResultError
			if errors.As(err, &outcome) {
				detail.Metadata = map[string]string{"upgrade_status": outcome.status}
			}
		}
		e.emitCommandResult(commandID, command, detail == nil, detail)
		return
	case *agentv1.Command_Ping:
		resultType = "ping"
		err = e.rclone.Ping(e.ctx)
		result = struct{}{}
	case *agentv1.Command_QueryLocalMounts:
		resultType = "local_mounts"
		result = queryLocalMounts(action.QueryLocalMounts.GetCandidatePaths())
	case *agentv1.Command_StatPath:
		// Legacy durable stat_path handling. GET /api/fs/stat now uses the
		// transient StatQuery path; keep this branch so commands from a
		// pre-stat_query Server still work during a rolling upgrade/rollback.
		resultType = "stat_path"
		// No requireRemoteConfig: a POSIX stat never touches rclone's remote
		// configuration, so an unrelated config push must not fail the probe.
		result, err = statLocalPath(action.StatPath.GetPath())
	case *agentv1.Command_ScanManifestDirs:
		resultType = "scan_manifest_dirs"
		result, err = e.scanManifestDirs(action.ScanManifestDirs)
	case *agentv1.Command_DeleteManifestDir:
		resultType = "delete_manifest_dir"
		result, err = e.deleteManifestDir(action.DeleteManifestDir)
	case *agentv1.Command_ScanInsightTaskDirs:
		resultType = "scan_insight_task_dirs"
		result, err = e.scanInsightTaskDirs(action.ScanInsightTaskDirs)
	case *agentv1.Command_DeleteInsightTaskDir:
		resultType = "delete_insight_task_dir"
		result, err = e.deleteInsightTaskDir(action.DeleteInsightTaskDir)
	case *agentv1.Command_UpdateRemoteConfig:
		e.applyRemoteConfig(commandID, command, action.UpdateRemoteConfig)
		return
	default:
		err = fmt.Errorf("unsupported command action %T", action)
	}
	if err != nil {
		// A replay can fail before reaching copyFile (for example, the
		// manifest cancellation already exists in SQLite).
		if e.cfg.IndependentRCD && e.ctx.Err() == nil {
			err = errors.Join(err, e.finishOutstandingCopies(commandID))
		}
		e.log().Error("agent command execution failed",
			zap.String("command_id", commandID),
			zap.String("action", commandActionName(command)),
			zap.String("attempt_id", command.GetAttemptId()),
			zap.String("stage", resultType),
			logging.Err(err))
		code := agentv1.ErrorCode_ERROR_CODE_RCLONE_UNAVAILABLE
		if errors.Is(err, agentstate.ErrAttemptNotFound) {
			code = agentv1.ErrorCode_ERROR_CODE_ATTEMPT_MISMATCH
		}
		if resultType == "" {
			code = agentv1.ErrorCode_ERROR_CODE_UNSUPPORTED_CAPABILITY
		}
		e.emitCommandResult(commandID, command, false, workerError(code, resultType, err))
		return
	}
	data, err := json.Marshal(result)
	if err != nil {
		e.log().Error("agent command result encoding failed",
			zap.String("command_id", commandID),
			zap.String("action", commandActionName(command)),
			logging.Err(err))
		e.emitCommandResult(commandID, command, false, workerError(agentv1.ErrorCode_ERROR_CODE_INTERNAL, "encode_result", err))
		return
	}
	resultID, err := e.persistJSONResult(commandID, resultType, data)
	if err != nil {
		e.log().Error("agent command result persistence failed",
			zap.String("command_id", commandID),
			zap.String("action", commandActionName(command)),
			zap.String("result_type", resultType),
			logging.Err(err))
		e.emitCommandResult(commandID, command, false, workerError(agentv1.ErrorCode_ERROR_CODE_LOCAL_STATE_UNAVAILABLE, "persist_result", err))
		return
	}
	e.emitCommandResultWithResult(commandID, command, true, nil, resultID, resultType)
}

const readFileChunkSize int64 = 4 << 20

func joinRemotePath(fs, rel string) string {
	if strings.HasSuffix(fs, ":") {
		// SFTP distinguishes remote:path from remote:/absolute/path. The Server
		// resolves local manifest mappings to the latter, so preserve the slash.
		return fs + rel
	}
	if filepath.IsAbs(rel) {
		return rel
	}
	return path.Join(fs, rel)
}

type streamingRclone interface {
	CatStreamOffset(context.Context, string, int64, int64) (io.ReadCloser, error)
}

type readFileChunkResult struct {
	Data       []byte `json:"data"`
	NextOffset int64  `json:"next_offset"`
	EOF        bool   `json:"eof"`
}

func readLocalFileChunk(ctx context.Context, filePath string, offset int64) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	file, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("open local file %q: %w", filePath, err)
	}
	defer file.Close()
	if _, err := file.Seek(offset, io.SeekStart); err != nil {
		return nil, fmt.Errorf("seek local file %q at offset %d: %w", filePath, offset, err)
	}
	data, err := io.ReadAll(io.LimitReader(file, readFileChunkSize+1))
	if err != nil {
		return nil, fmt.Errorf("read local file %q at offset %d: %w", filePath, offset, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if int64(len(data)) > readFileChunkSize {
		return nil, fmt.Errorf("local file %q returned more than requested read-file chunk", filePath)
	}
	return readFileChunkResult{Data: data, NextOffset: offset + int64(len(data)), EOF: int64(len(data)) < readFileChunkSize}, nil
}

func (e *Executor) readFileChunk(ctx context.Context, request *agentv1.ReadFile) (any, error) {
	offset := request.GetOffset()
	fs := request.GetFs()
	if offset < 0 || strings.TrimSpace(fs) == "" {
		return nil, fmt.Errorf("read-file requires a filesystem and non-negative offset")
	}
	fsPath := fs
	if request.GetPath() != "" {
		fsPath = strings.TrimRight(fs, "/") + "/" + strings.TrimLeft(request.GetPath(), "/")
	}
	// A root filesystem path is a Worker-local file (for example an SFTP
	// key_file in /root). Read it in the Agent process instead of routing
	// through rclone rcd so the Agent's own permissions govern local file
	// access and the key never depends on rcd configuration.
	if strings.TrimSpace(fs) == "/" {
		return readLocalFileChunk(ctx, fsPath, offset)
	}
	streamer, ok := e.rclone.(streamingRclone)
	if !ok {
		return nil, fmt.Errorf("rclone client does not support remote file streaming")
	}
	reader, err := streamer.CatStreamOffset(ctx, fsPath, offset, readFileChunkSize)
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	data, err := io.ReadAll(io.LimitReader(reader, readFileChunkSize+1))
	if err != nil {
		return nil, fmt.Errorf("read remote file at offset %d: %w", offset, err)
	}
	if int64(len(data)) > readFileChunkSize {
		return nil, fmt.Errorf("rclone returned more than requested read-file chunk")
	}
	return readFileChunkResult{Data: data, NextOffset: offset + int64(len(data)), EOF: int64(len(data)) < readFileChunkSize}, nil
}

func (e *Executor) commandAttempt(command *agentv1.Command) (agentstate.Attempt, error) {
	if command.GetAttemptId() == "" {
		return agentstate.Attempt{}, fmt.Errorf("attempt ID is required")
	}
	attempt, err := e.store.GetAttempt(e.ctx, command.GetAttemptId())
	if err != nil {
		return agentstate.Attempt{}, err
	}
	if attempt.AssignmentVersion != command.GetAssignmentVersion() || attempt.SchedulerEpoch != attemptSchedulerEpoch(command) || (e.cfg.IndependentRCD && attempt.RcloneInstanceID != e.cfg.RcloneInstanceID) {
		return agentstate.Attempt{}, fmt.Errorf("attempt fencing fields do not match")
	}
	return attempt, nil
}

func (e *Executor) persistJSONResult(commandID, resultType string, data []byte) (string, error) {
	if len(data) == 0 {
		data = []byte("null")
	}
	if !json.Valid(data) {
		return "", fmt.Errorf("%s result is not valid JSON", resultType)
	}
	return e.store.PersistResult(e.ctx, commandID, resultType, "application/json", data, time.Time{})
}

func (e *Executor) requireRemoteConfig(ctx context.Context, required string) error {
	if required == "" {
		return nil
	}
	state, err := e.store.RemoteConfigState(ctx)
	if err != nil {
		return err
	}
	if state.EffectiveVersion != required {
		return fmt.Errorf("remote config version %q is required but %q is effective", required, state.EffectiveVersion)
	}
	return nil
}

const maxRemoteNameRunes = 127

func validRemoteName(name string) bool {
	if name == "" || !utf8.ValidString(name) || utf8.RuneCountInString(name) > maxRemoteNameRunes {
		return false
	}
	runes := []rune(name)
	if runes[0] == '-' || runes[0] == ' ' || runes[len(runes)-1] == ' ' {
		return false
	}
	for _, value := range runes {
		if unicode.IsLetter(value) || unicode.IsNumber(value) {
			continue
		}
		switch value {
		case '_', '-', '.', '+', '@', ' ':
			continue
		default:
			return false
		}
	}
	return true
}

func validateRemoteConfig(action *agentv1.UpdateRemoteConfig) ([]byte, error) {
	if action.GetRemoteConfigVersion() == "" || len(action.GetConfigHash()) != sha256.Size {
		return nil, fmt.Errorf("remote config version and SHA-256 hash are required")
	}
	seen := make(map[string]struct{}, len(action.GetRemotes()))
	for _, remote := range action.GetRemotes() {
		if !validRemoteName(remote.GetName()) {
			return nil, fmt.Errorf("remote name %q is invalid", remote.GetName())
		}
		if _, duplicate := seen[remote.GetName()]; duplicate {
			return nil, fmt.Errorf("remote name %q is duplicated", remote.GetName())
		}
		seen[remote.GetName()] = struct{}{}
		allowed, ok := rclonemodel.RemoteParameterKeys(remote.GetType())
		if !ok {
			return nil, fmt.Errorf("remote %q has unsupported type %q", remote.GetName(), remote.GetType())
		}
		for key := range remote.GetParameters() {
			if _, ok := allowed[key]; !ok {
				return nil, fmt.Errorf("remote %q contains unsupported field %q", remote.GetName(), key)
			}
		}
	}
	canonical := proto.Clone(action).(*agentv1.UpdateRemoteConfig)
	canonical.ConfigHash = nil
	payload, err := (proto.MarshalOptions{Deterministic: true}).Marshal(canonical)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256(payload)
	if !equalBytes(hash[:], action.GetConfigHash()) {
		return nil, fmt.Errorf("remote config hash does not match the canonical snapshot")
	}
	return payload, nil
}

func equalBytes(left, right []byte) bool {
	if len(left) != len(right) {
		return false
	}
	var different byte
	for index := range left {
		different |= left[index] ^ right[index]
	}
	return different == 0
}

func (e *Executor) applyRemoteConfig(commandID string, command *agentv1.Command, action *agentv1.UpdateRemoteConfig) {
	e.log().Info("rclone remote config apply started",
		zap.String("command_id", commandID),
		zap.String("desired_version", action.GetRemoteConfigVersion()),
		zap.Int("remotes", len(action.GetRemotes())))
	payload, err := validateRemoteConfig(action)
	if err != nil {
		e.log().Error("rclone remote config validation failed",
			zap.String("command_id", commandID),
			zap.String("desired_version", action.GetRemoteConfigVersion()),
			logging.Err(err))
		detail := workerError(agentv1.ErrorCode_ERROR_CODE_REMOTE_CONFIG_INVALID, "validate_remote_config", err)
		e.emitConfigApplyResult(command, action.GetRemoteConfigVersion(), "", false, detail)
		e.emitCommandResult(commandID, command, false, detail)
		return
	}
	idempotent, err := e.store.StageRemoteConfig(e.ctx, action.GetRemoteConfigVersion(), action.GetConfigHash(), payload)
	if err != nil {
		e.log().Error("rclone remote config staging failed",
			zap.String("command_id", commandID),
			zap.String("desired_version", action.GetRemoteConfigVersion()),
			logging.Err(err))
		detail := workerError(agentv1.ErrorCode_ERROR_CODE_REMOTE_CONFIG_INVALID, "stage_remote_config", err)
		e.emitConfigApplyResult(command, action.GetRemoteConfigVersion(), "", false, detail)
		e.emitCommandResult(commandID, command, false, detail)
		return
	}
	if idempotent {
		e.log().Info("rclone remote config already effective",
			zap.String("command_id", commandID),
			zap.String("desired_version", action.GetRemoteConfigVersion()))
	}
	if !idempotent {
		currentRemotes, listErr := e.rclone.ConfigListRemotes(e.ctx)
		if listErr != nil {
			e.log().Error("rclone remote inventory failed",
				zap.String("command_id", commandID),
				zap.String("desired_version", action.GetRemoteConfigVersion()),
				logging.Err(listErr))
			e.failConfigApply(commandID, command, action, errors.New("rclone remote inventory is unavailable"))
			return
		}
		for _, remote := range action.GetRemotes() {
			if err := e.rclone.ConfigCreate(e.ctx, remote.GetName(), remote.GetType(), remote.GetParameters()); err != nil {
				e.log().Error("rclone remote apply failed",
					zap.String("command_id", commandID),
					zap.String("desired_version", action.GetRemoteConfigVersion()),
					zap.String("remote", remote.GetName()),
					zap.String("type", remote.GetType()),
					logging.Err(err))
				e.failConfigApply(commandID, command, action, errors.New("rclone rejected a remote configuration"))
				return
			}
			e.log().Info("rclone remote applied",
				zap.String("command_id", commandID),
				zap.String("desired_version", action.GetRemoteConfigVersion()),
				zap.String("remote", remote.GetName()),
				zap.String("type", remote.GetType()))
		}
		desired := make(map[string]struct{}, len(action.GetRemotes()))
		for _, remote := range action.GetRemotes() {
			desired[remote.GetName()] = struct{}{}
		}
		for _, name := range currentRemotes {
			if _, keep := desired[name]; keep {
				continue
			}
			if err := e.rclone.ConfigDelete(e.ctx, name); err != nil {
				e.log().Error("rclone stale remote removal failed",
					zap.String("command_id", commandID),
					zap.String("desired_version", action.GetRemoteConfigVersion()),
					zap.String("remote", name),
					logging.Err(err))
				e.failConfigApply(commandID, command, action, errors.New("rclone rejected removal of a stale remote"))
				return
			}
			e.log().Info("rclone stale remote removed",
				zap.String("command_id", commandID),
				zap.String("desired_version", action.GetRemoteConfigVersion()),
				zap.String("remote", name))
		}
		if err := e.store.CompleteRemoteConfig(e.ctx, action.GetRemoteConfigVersion(), action.GetConfigHash(), payload); err != nil {
			e.log().Error("rclone remote config checkpoint failed",
				zap.String("command_id", commandID),
				zap.String("desired_version", action.GetRemoteConfigVersion()),
				logging.Err(err))
			e.failConfigApply(commandID, command, action, err)
			return
		}
	}
	e.log().Info("rclone remote config apply completed",
		zap.String("command_id", commandID),
		zap.String("effective_version", action.GetRemoteConfigVersion()),
		zap.Int("remotes", len(action.GetRemotes())))
	e.emitConfigApplyResult(command, action.GetRemoteConfigVersion(), action.GetRemoteConfigVersion(), true, nil)
	e.emitCommandResult(commandID, command, true, nil)
}

func (e *Executor) failConfigApply(commandID string, command *agentv1.Command, action *agentv1.UpdateRemoteConfig, err error) {
	e.log().Error("rclone remote config apply failed",
		zap.String("command_id", commandID),
		zap.String("desired_version", action.GetRemoteConfigVersion()),
		logging.Err(err))
	detail := workerError(agentv1.ErrorCode_ERROR_CODE_REMOTE_CONFIG_INVALID, "apply_remote_config", err)
	e.emitConfigApplyResult(command, action.GetRemoteConfigVersion(), "", false, detail)
	e.emitCommandResult(commandID, command, false, detail)
}

func (e *Executor) emitConfigApplyResult(command *agentv1.Command, desired, effective string, applied bool, detail *agentv1.ErrorDetail) {
	event := &agentv1.Event{
		EventId: uuid.NewString(), SchedulerEpoch: attemptSchedulerEpoch(command), RcloneInstanceId: e.cfg.RcloneInstanceID,
		EventType: "config_apply_result", Body: &agentv1.Event_ConfigApplyResult{ConfigApplyResult: &agentv1.ConfigApplyResult{
			DesiredVersion: desired, EffectiveVersion: effective, Applied: applied, Error: detail,
		}},
	}
	payload, err := proto.Marshal(event)
	if err != nil {
		e.log().Error("agent config result encoding failed",
			zap.String("desired_version", desired),
			zap.Bool("applied", applied),
			logging.Err(err))
		return
	}
	if _, err := e.store.EnqueueEvent(e.ctx, agentstate.DurableEvent{
		AgentEpoch: e.cfg.AgentEpoch, EventID: event.GetEventId(), EventType: event.GetEventType(), Payload: payload,
	}); err != nil {
		e.log().Error("agent config result persistence failed",
			zap.String("desired_version", desired),
			zap.String("effective_version", effective),
			zap.Bool("applied", applied),
			logging.Err(err))
	}
}

func runningStage(command *agentv1.Command) string {
	if command.GetStartSize() != nil {
		return "measuring"
	}
	return "copying"
}

// redactedFS is the single redaction point for rclone fs strings in Agent
// logs. ResolveFs normally keeps a registered remote as "name:path" (the
// credentials live in the pushed rclone.conf), but rclone also accepts inline
// connection strings (":s3,access_key_id=...:bucket"), so treat every fs
// string at the log boundary the same way error text is treated.
func redactedFS(fs string) string { return errtext.Redact(fs) }

// startCommandSourceFs returns the source fs of a transfer start command, or
// "" for any other action.
func startCommandSourceFs(command *agentv1.Command) string {
	switch {
	case command.GetStartCopy() != nil:
		return command.GetStartCopy().GetSourceFs()
	case command.GetStartMove() != nil:
		return command.GetStartMove().GetSourceFs()
	case command.GetStartSize() != nil:
		return command.GetStartSize().GetFs()
	}
	return ""
}

// startCommandDestinationFs returns the destination fs of a copy/move start
// command, or "" for any other action.
func startCommandDestinationFs(command *agentv1.Command) string {
	switch {
	case command.GetStartCopy() != nil:
		return command.GetStartCopy().GetDestinationFs()
	case command.GetStartMove() != nil:
		return command.GetStartMove().GetDestinationFs()
	}
	return ""
}

func (e *Executor) stopJob(commandID string, command *agentv1.Command) {
	e.log().Info("rclone job stop requested",
		zap.String("command_id", commandID),
		zap.String("attempt_id", command.GetAttemptId()),
		zap.String("reason", command.GetStopJob().GetReason()))
	attempt, err := e.store.GetAttempt(e.ctx, command.GetAttemptId())
	if err != nil {
		if e.cfg.IndependentRCD && errors.Is(err, agentstate.ErrAttemptNotFound) {
			// The durable stop intent fences any later start. Leave its receipt
			// received so it does not hold up draining if the start never arrives.
			return
		}
		e.emitCommandResult(commandID, command, false, workerError(agentv1.ErrorCode_ERROR_CODE_ATTEMPT_MISMATCH, "stop_job", err))
		return
	}
	if attempt.AssignmentVersion != command.GetAssignmentVersion() || attempt.SchedulerEpoch != attemptSchedulerEpoch(command) {
		e.emitCommandResult(commandID, command, false, workerError(agentv1.ErrorCode_ERROR_CODE_STALE_ASSIGNMENT, "stop_job", errors.New("attempt fencing fields do not match")))
		return
	}
	if e.cfg.IndependentRCD {
		// BeginExecution checks the persisted stop in the same transaction
		// as claiming the start. Watches retry cancellation by group only.
		switch attempt.State {
		case agentcontract.AgentAttemptSucceeded, agentcontract.AgentAttemptFailed, agentcontract.AgentAttemptCanceled:
			e.emitCommandResult(commandID, command, true, nil)
		case agentcontract.AgentAttemptInterrupted:
			e.emitCommandResult(commandID, command, false, workerError(agentv1.ErrorCode_ERROR_CODE_RESULT_LOST, "stop_job", errors.New("rclone job result is unavailable")))
		case agentcontract.AgentAttemptReceived:
			if attempt.RcloneInstanceID != e.cfg.RcloneInstanceID {
				return
			}
			e.mu.Lock()
			e.diffCanceled[command.AttemptId] = time.Now()
			for _, cancel := range e.diffCancels[command.AttemptId] {
				cancel()
			}
			e.mu.Unlock()
		}
		return
	}
	// A copy attempt may still be staging its manifest, before its data-copy
	// Job ID exists. Stop that RC job too, and fence delayed preparation.
	e.mu.Lock()
	e.diffCanceled[command.GetAttemptId()] = time.Now()
	for _, cancel := range e.diffCancels[command.GetAttemptId()] {
		cancel()
	}
	e.mu.Unlock()
	if attempt.RcloneJobID == nil {
		attempt, err = e.waitForRcloneJob(command)
		if err != nil {
			e.emitCommandResult(commandID, command, false, workerError(agentv1.ErrorCode_ERROR_CODE_RCLONE_JOB_NOT_FOUND, "stop_job", err))
			return
		}
		if attempt.RcloneJobID == nil {
			e.emitCommandResult(commandID, command, true, nil)
			return
		}
	}
	if err := e.emitAttempt(command, agentcontract.AgentAttemptStopping, "job_stopping", "stopping", nil, nil, *attempt.RcloneJobID); err != nil {
		e.emitCommandResult(commandID, command, false, workerError(agentv1.ErrorCode_ERROR_CODE_INTERNAL, "persist_stopping", err))
		return
	}
	e.mu.Lock()
	e.stopCommands[command.GetAttemptId()] = pendingCommand{id: commandID, command: command}
	e.mu.Unlock()
	if err := e.rclone.JobStop(e.ctx, *attempt.RcloneJobID); err != nil {
		e.log().Error("rclone job stop failed",
			zap.String("command_id", commandID),
			zap.String("attempt_id", command.GetAttemptId()),
			zap.Int64("rclone_job_id", *attempt.RcloneJobID),
			logging.Err(err))
		e.takeStopCommand(command.GetAttemptId())
		target := agentcontract.AgentAttemptUnknown
		if _, statusErr := e.rclone.JobStatus(e.ctx, *attempt.RcloneJobID); statusErr == nil {
			target = agentcontract.AgentAttemptRunning
		}
		_ = e.emitAttempt(command, target, "cancel_failed", "stop_rclone", nil,
			workerError(agentv1.ErrorCode_ERROR_CODE_RCLONE_UNAVAILABLE, "stop_rclone", err), *attempt.RcloneJobID)
		e.emitCommandResult(commandID, command, false, workerError(agentv1.ErrorCode_ERROR_CODE_RCLONE_UNAVAILABLE, "stop_rclone", err))
	}
}

func (e *Executor) waitForRcloneJob(command *agentv1.Command) (agentstate.Attempt, error) {
	wait := 30 * time.Second
	if deadline := command.GetDeadline(); deadline != nil {
		if remaining := time.Until(deadline.AsTime()); remaining < wait {
			wait = remaining
		}
	}
	if wait <= 0 {
		return agentstate.Attempt{}, fmt.Errorf("stop deadline exceeded before rclone job was checkpointed")
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		attempt, err := e.store.GetAttempt(e.ctx, command.GetAttemptId())
		if err != nil {
			return agentstate.Attempt{}, err
		}
		if attempt.RcloneJobID != nil {
			return attempt, nil
		}
		switch attempt.State {
		case agentcontract.AgentAttemptFailed, agentcontract.AgentAttemptCanceled, agentcontract.AgentAttemptInterrupted:
			return attempt, nil
		case agentcontract.AgentAttemptSucceeded:
			return agentstate.Attempt{}, fmt.Errorf("attempt completed before it could be stopped")
		}
		select {
		case <-e.ctx.Done():
			return agentstate.Attempt{}, e.ctx.Err()
		case <-timer.C:
			return agentstate.Attempt{}, fmt.Errorf("rclone job was not checkpointed within %s", wait)
		case <-ticker.C:
		}
	}
}

func (e *Executor) takeStopCommand(attemptID string) (pendingCommand, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	command, ok := e.stopCommands[attemptID]
	delete(e.stopCommands, attemptID)
	return command, ok
}

// The received state is the only checkpoint that proves the main job was
// never sent. A crash after BeginExecution must be reconciled by group.
func (e *Executor) pendingStop(attempt string) (pendingCommand, bool, error) {
	id, encoded, err := e.store.PendingStop(e.ctx, attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return pendingCommand{}, false, nil
	}
	if err != nil {
		return pendingCommand{}, false, err
	}
	cmd := new(agentv1.Command)
	if err := proto.Unmarshal(encoded, cmd); err != nil {
		return pendingCommand{}, false, err
	}
	return pendingCommand{id, cmd}, true, nil
}

func (e *Executor) finishUnsubmitted(id string, cmd *agentv1.Command, from agentcontract.AgentAttemptState, stage string, detail *agentv1.ErrorDetail) {
	for e.ctx.Err() == nil {
		err := func() error {
			// A crashed preparation can have a live copyfile even when the main
			// shard was never submitted. Resolve it before releasing the assignment.
			if err := e.finishOutstandingCopies(id); err != nil {
				if errors.Is(err, errCopyRecheck) {
					if err := e.deferUnsubmitted(id, cmd, from, stage, detail); err != nil {
						return err
					}
				}
				return err
			}
			return e.persistUnsubmitted(id, cmd, from, stage, detail)
		}()
		if err == nil || errors.Is(err, agentstate.ErrInvalidTransition) || errors.Is(err, errCopyRecheck) {
			return
		}
		e.log().Warn("persist pre-submission failure", zap.String("attempt_id", cmd.AttemptId), logging.Err(err))
		select {
		case <-e.ctx.Done():
			return
		case <-time.After(e.cfg.PollInterval):
		}
	}
}

func (e *Executor) deferUnsubmitted(id string, cmd *agentv1.Command, from agentcontract.AgentAttemptState, stage string, detail *agentv1.ErrorDetail) error {
	// Keep the local pre-submission checkpoint for the eventual NotSubmitted
	// report. Publish unknown while the staging write remains unresolved.
	e.unknownMu.Lock()
	defer e.unknownMu.Unlock()
	connection := e.connectionID.Load()
	change, _, err := e.attemptEvent(cmd, agentcontract.AgentAttemptUnknown, "job_unknown", stage, nil, detail, 0, connection)
	if err != nil {
		return err
	}
	var event *agentstate.DurableEvent
	if connection != nil {
		event = &agentstate.DurableEvent{AgentEpoch: change.AgentEpoch, EventID: change.EventID, AttemptID: change.AttemptID, EventType: change.EventType, Payload: change.Payload}
	}
	return e.store.DeferUnsubmitted(e.ctx, id, from, stage, change.LastError, event)
}

func (e *Executor) persistUnsubmitted(id string, cmd *agentv1.Command, from agentcontract.AgentAttemptState, stage string, detail *agentv1.ErrorDetail) error {
	state, kind := agentcontract.AgentAttemptFailed, "job_failed"
	var stop *agentstate.CommandCompletion
	pending, exists, err := e.pendingStop(cmd.AttemptId)
	if err != nil {
		return err
	}
	if exists {
		state, kind = agentcontract.AgentAttemptCanceled, "job_canceled"
		done, err := e.commandCompletion(pending.id, pending.command, true, nil, "", "")
		if err != nil {
			return err
		}
		stop = &done
	}
	change, _, err := e.attemptEvent(cmd, state, kind, stage, nil, detail, 0, e.connectionID.Load())
	if err != nil {
		return err
	}
	change.ExpectedFrom = []agentcontract.AgentAttemptState{from}
	receipt, err := e.commandCompletion(id, cmd, false, detail, "", "")
	if err != nil {
		return err
	}
	item := &agentv1.AttemptSnapshot{AttemptId: cmd.AttemptId, AssignmentVersion: cmd.AssignmentVersion, SchedulerEpoch: attemptSchedulerEpoch(cmd), State: jobState(change.To), OutcomeId: change.EventID, RcloneExecution: cmd.RcloneExecution, NotSubmitted: true, LastError: detail}
	report, err := proto.Marshal(item)
	if err != nil {
		return err
	}
	if err := e.store.FinishAttempt(e.ctx, change, receipt, stop, "", nil, report); err != nil {
		return err
	}
	_ = os.Remove(e.independentFilesFrom(cmd.AttemptId))
	return nil
}

func (e *Executor) failAttempt(commandID string, command *agentv1.Command, stage string, code agentv1.ErrorCode, cause error) {
	e.log().Error("agent attempt failed",
		zap.String("command_id", commandID),
		zap.String("action", commandActionName(command)),
		zap.String("attempt_id", command.GetAttemptId()),
		zap.String("stage", stage),
		zap.String("code", code.String()),
		logging.Err(cause))
	detail := workerError(code, stage, cause)
	if command.GetRcloneExecution() != nil {
		e.finishUnsubmitted(commandID, command, agentcontract.AgentAttemptReceived, stage, detail)
		return
	}
	_ = e.emitAttempt(command, agentcontract.AgentAttemptFailed, "job_failed", stage, nil, detail, 0)
	e.emitCommandResult(commandID, command, false, detail)
}

func (e *Executor) emitAttempt(command *agentv1.Command, state agentcontract.AgentAttemptState, eventType, stage string, progress *agentv1.Progress, detail *agentv1.ErrorDetail, jobID int64, transferring ...string) error {
	unknown := e.cfg.IndependentRCD && state == agentcontract.AgentAttemptUnknown
	if unknown {
		// Serialize the connection read and checkpoint with the handshake snapshot.
		// Either the snapshot sees the offline observation or we journal it for the live session.
		e.unknownMu.Lock()
		defer e.unknownMu.Unlock()
		attempt, err := e.store.GetAttempt(e.ctx, command.GetAttemptId())
		if err != nil {
			return err
		}
		if attempt.State == agentcontract.AgentAttemptStopping || (attempt.State == state && attempt.Stage == stage) {
			return nil
		}
	}
	if e.attemptLogs != nil && command.GetAttemptId() != "" {
		terminal := state == agentcontract.AgentAttemptSucceeded || state == agentcontract.AgentAttemptFailed || state == agentcontract.AgentAttemptCanceled || state == agentcontract.AgentAttemptInterrupted
		e.attemptLogs.setActive(command.GetAttemptId(), !terminal)
		message := attemptLogMessage(eventType, progress, detail, transferring)
		e.attemptLogs.append(command.GetAttemptId(), "info", stage, message, eventType == "job_running")
	}
	connection := e.connectionID.Load()
	change, event, err := e.attemptEvent(command, state, eventType, stage, progress, detail, jobID, connection)
	if err != nil {
		return err
	}
	if unknown && connection == nil {
		return e.store.TransitionAttempt(e.ctx, change)
	}
	if eventType == "job_running" {
		change.ExpectedFrom = []agentcontract.AgentAttemptState{
			agentcontract.AgentAttemptRunning, agentcontract.AgentAttemptUnknown,
		}
		// Persist the latest snapshot but keep high-frequency progress out of
		// the durable journal. The event is sent through the bounded in-memory
		// best-effort channel below and may be dropped during reconnects.
		if err := e.store.TransitionAttempt(e.ctx, change); err != nil {
			e.log().Error("agent attempt progress persistence failed",
				zap.String("attempt_id", command.GetAttemptId()),
				logging.Err(err))
			return err
		}
		e.sinkMu.RLock()
		sink := e.bestEffortSink
		e.sinkMu.RUnlock()
		if sink != nil {
			event.EventType = "job_progress"
			sink(event)
		}
		return nil
	}
	_, err = e.store.TransitionAttemptAndEnqueueEvent(e.ctx, change)
	if err != nil {
		e.log().Error("agent attempt event persistence failed",
			zap.String("attempt_id", command.GetAttemptId()),
			zap.String("event_type", eventType),
			zap.String("stage", stage),
			logging.Err(err))
	} else if eventType != "job_running" {
		e.log().Info("agent attempt state changed",
			zap.String("attempt_id", command.GetAttemptId()),
			zap.String("event_type", eventType),
			zap.String("state", string(state)),
			zap.String("stage", stage),
			zap.Int64("rclone_job_id", jobID))
	}
	return err
}

func (e *Executor) attemptEvent(command *agentv1.Command, state agentcontract.AgentAttemptState, eventType, stage string, progress *agentv1.Progress, detail *agentv1.ErrorDetail, jobID int64, connection *string) (agentstate.AttemptTransition, *agentv1.Event, error) {
	event := e.jobEvent(command, jobState(state), stage, progress, detail, jobID, connection)
	event.EventType = eventType
	payload, err := proto.Marshal(event)
	if err != nil {
		return agentstate.AttemptTransition{}, nil, err
	}
	change := agentstate.AttemptTransition{
		AttemptID: command.GetAttemptId(), To: state, Stage: stage,
		AgentEpoch: e.cfg.AgentEpoch, EventID: event.GetEventId(), EventType: eventType, Payload: payload,
	}
	if progress != nil {
		change.Progress, _ = proto.Marshal(progress)
	}
	if detail != nil {
		change.LastError, _ = proto.Marshal(detail)
	}
	return change, event, nil
}

func attemptLogMessage(eventType string, progress *agentv1.Progress, detail *agentv1.ErrorDetail, transferring []string) string {
	message := eventType
	if detail != nil && detail.GetUserMessage() != "" {
		message = detail.GetUserMessage()
		if detail.GetTechnicalMessage() != "" {
			message += ": " + detail.GetTechnicalMessage()
		}
	}
	if progress == nil {
		return message
	}
	progressMessage := fmt.Sprintf("progress: bytes=%d files=%d", progress.GetCompletedBytes(), progress.GetCompletedFiles())
	if len(transferring) > 0 {
		label := "files"
		if eventType == "job_running" {
			label = "current"
		}
		progressMessage += fmt.Sprintf(" %s=[%s]", label, strings.Join(transferring, ", "))
	}
	if eventType == "job_running" {
		return progressMessage
	}
	return message + "; " + progressMessage
}

// maxLoggedTransferredNames caps how many completed filenames are rendered in a
// terminal attempt log line so shards transferring thousands of files don't
// produce an unbounded message.
const maxLoggedTransferredNames = 50

// capNames truncates names to at most max entries, appending a "+N more" marker
// when the list is longer so the count is still visible.
func capNames(names []string, max int) []string {
	if len(names) <= max {
		return names
	}
	capped := make([]string, 0, max+1)
	capped = append(capped, names[:max]...)
	capped = append(capped, fmt.Sprintf("+%d more", len(names)-max))
	return capped
}

func (e *Executor) emitCommandResult(commandID string, command *agentv1.Command, success bool, detail *agentv1.ErrorDetail) {
	e.emitCommandResultWithResult(commandID, command, success, detail, "", "")
}

func (e *Executor) retryCommandWrite(write func() bool) {
	for e.ctx.Err() == nil {
		if write() {
			return
		}
		select {
		case <-e.ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (e *Executor) emitCommandResultWithResult(commandID string, command *agentv1.Command, success bool, detail *agentv1.ErrorDetail, resultID, resultType string) {
	result, err := e.commandCompletion(commandID, command, success, detail, resultID, resultType)
	if err != nil {
		e.log().Error("agent command result encoding failed", zap.String("command_id", commandID), logging.Err(err))
		return
	}
	fields := []zap.Field{zap.String("command_id", commandID), zap.String("action", commandActionName(command)),
		zap.String("attempt_id", command.GetAttemptId()), zap.Bool("success", success)}
	if detail != nil {
		fields = append(fields, zap.String("stage", detail.GetStage()), zap.String("code", detail.GetCode().String()),
			zap.String("technical_message", detail.GetTechnicalMessage()))
	} else {
		fields = append(fields, zap.String("result_type", resultType), zap.String("result_id", resultID))
	}
	write := func() error {
		changed, err := e.store.CompleteCommandAndEnqueueEvent(e.ctx, commandID, success, result.Event)
		if changed && err == nil {
			e.log().Info("agent command completed", fields...)
		}
		return err
	}

	e.resultMu.Lock()
	defer e.resultMu.Unlock()
	if _, exists := e.pendingResultIDs[commandID]; exists {
		return
	}
	// Each command gets its own durable first attempt, even if another result
	// is retrying. A healthy ledger must survive an immediate process restart.
	if err := write(); err == nil {
		return
	} else {
		e.log().Error("agent command result persistence failed", zap.String("command_id", commandID), logging.Err(err))
	}
	if len(e.pendingResults) == 0 {
		e.pendingResultIDs = make(map[string]struct{})
		go e.retryCommandWrite(e.flushCommandResults)
	}
	e.pendingResultIDs[commandID] = struct{}{}
	e.pendingResults = append(e.pendingResults, pendingResultWrite{id: commandID, write: write})
	if len(e.pendingResults) == resultBacklogLimit && e.resultBacklog.Load() == nil {
		e.resultBacklog.Store(&commandResultBacklog{resumed: make(chan struct{})})
	}
}

// One worker retries immutable terminal events. A failed write ends the round
// and moves to the tail so a bad receipt cannot starve the remaining results.
func (e *Executor) flushCommandResults() bool {
	for range resultRetryBatch {
		e.resultMu.Lock()
		next := e.pendingResults[0]
		e.resultMu.Unlock()
		err := next.write()

		e.resultMu.Lock()
		e.pendingResults[0] = pendingResultWrite{}
		e.pendingResults = e.pendingResults[1:]
		if err != nil {
			e.pendingResults = append(e.pendingResults, next)
			e.resultMu.Unlock()
			return false
		}
		delete(e.pendingResultIDs, next.id)
		if backlog := e.resultBacklog.Load(); backlog != nil && len(e.pendingResults) <= resultBacklogLimit/2 {
			e.resultBacklog.Store(nil)
			close(backlog.resumed)
		}
		empty := len(e.pendingResults) == 0
		if empty {
			e.pendingResults = nil
			e.pendingResultIDs = nil
		}
		e.resultMu.Unlock()
		if empty {
			return true
		}
	}
	return false
}

func (e *Executor) commandCompletion(commandID string, command *agentv1.Command, success bool, detail *agentv1.ErrorDetail, resultID, resultType string) (agentstate.CommandCompletion, error) {
	event := &agentv1.Event{
		EventId: uuid.NewString(), AttemptId: command.GetAttemptId(), AssignmentVersion: command.GetAssignmentVersion(),
		SchedulerEpoch: attemptSchedulerEpoch(command), RcloneInstanceId: e.cfg.RcloneInstanceID,
		EventType: "command_result",
		Body: &agentv1.Event_CommandResult{CommandResult: &agentv1.CommandResult{
			CommandId: commandID, Success: success, Error: detail, ResultId: resultID, ResultType: resultType,
		}},
	}
	payload, err := proto.Marshal(event)
	if err != nil {
		return agentstate.CommandCompletion{}, err
	}
	return agentstate.CommandCompletion{CommandID: commandID, Success: success, Event: agentstate.DurableEvent{
		AgentEpoch: e.cfg.AgentEpoch, EventID: event.EventId, AttemptID: command.GetAttemptId(), EventType: "command_result", Payload: payload,
	}}, nil
}

func queryLocalMounts(candidatePaths []string) *agentv1.LocalMountsResult {
	mountPoints := parseProcessMountPoints()
	seen := make(map[string]struct{}, len(mountPoints))
	for _, mountPoint := range mountPoints {
		seen[normalizeAgentLocalPath(mountPoint)] = struct{}{}
	}
	result := &agentv1.LocalMountsResult{MountPoints: mountPoints}
	for _, candidatePath := range candidatePaths {
		candidatePath = normalizeAgentLocalPath(candidatePath)
		if candidatePath == "" {
			continue
		}
		if _, ok := seen[candidatePath]; ok {
			continue
		}
		if info, err := os.Stat(candidatePath); err == nil && info.IsDir() {
			result.AccessiblePaths = append(result.AccessiblePaths, candidatePath)
			seen[candidatePath] = struct{}{}
		}
	}
	return result
}

func parseProcessMountPoints() []string {
	file, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return nil
	}
	defer file.Close()

	var mountPoints []string
	seen := make(map[string]struct{})
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()
		start := 0
		for range 4 {
			idx := strings.IndexByte(line[start:], ' ')
			if idx < 0 {
				start = -1
				break
			}
			start += idx + 1
		}
		if start < 0 || start >= len(line) {
			continue
		}
		rest := line[start:]
		end := strings.IndexByte(rest, ' ')
		if end < 0 {
			end = len(rest)
		}
		mountPoint := unescapeMountInfo(rest[:end])
		mountPoint = normalizeAgentLocalPath(mountPoint)
		if mountPoint == "" {
			continue
		}
		if _, ok := seen[mountPoint]; ok {
			continue
		}
		seen[mountPoint] = struct{}{}
		mountPoints = append(mountPoints, mountPoint)
	}
	// A scan error (I/O failure, or a line exceeding bufio.Scanner's 64KB
	// cap) leaves mountPoints truncated. A partial list is worse than none:
	// it can make a worker look like it is missing a mount it actually has,
	// so discard it and let the caller's os.Stat fallback probe candidates.
	if err := scanner.Err(); err != nil {
		return nil
	}
	return mountPoints
}

func normalizeAgentLocalPath(value string) string {
	value = strings.TrimSpace(value)
	if value == "/" {
		return "/"
	}
	return strings.TrimRight(value, "/")
}

func unescapeMountInfo(value string) string {
	value = strings.ReplaceAll(value, `\040`, " ")
	value = strings.ReplaceAll(value, `\011`, "\t")
	value = strings.ReplaceAll(value, `\012`, "\n")
	value = strings.ReplaceAll(value, `\134`, `\`)
	return value
}

func commandActionName(command *agentv1.Command) string {
	if command == nil {
		return "unknown"
	}
	switch command.GetAction().(type) {
	case *agentv1.Command_StartCopy:
		return "start_copy"
	case *agentv1.Command_StartMove:
		return "start_move"
	case *agentv1.Command_StartSize:
		return "start_size"
	case *agentv1.Command_StopJob:
		return "stop_job"
	case *agentv1.Command_GetJobStatus:
		return "get_job_status"
	case *agentv1.Command_RequestSnapshot:
		return "request_snapshot"
	case *agentv1.Command_UpdateRemoteConfig:
		return "update_remote_config"
	case *agentv1.Command_DrainWorker:
		return "drain_worker"
	case *agentv1.Command_ResumeWorker:
		return "resume_worker"
	case *agentv1.Command_RestartRclone:
		return "restart_rclone"
	case *agentv1.Command_QueryRcloneLogs:
		return "query_rclone_logs"
	case *agentv1.Command_StartList:
		return "start_list"
	case *agentv1.Command_StartListTopLevel:
		return "start_list_top_level"
	case *agentv1.Command_CopyFile:
		return "copy_file"
	case *agentv1.Command_GetProgress:
		return "get_progress"
	case *agentv1.Command_UpgradeAgent:
		return "upgrade_agent"
	case *agentv1.Command_Ping:
		return "ping"
	case *agentv1.Command_SplitManifest:
		return "split_manifest"
	case *agentv1.Command_MeasureSourceSize:
		return "measure_source_size"
	case *agentv1.Command_QueryLocalMounts:
		return "query_local_mounts"
	case *agentv1.Command_StatPath:
		// Legacy name for the deprecated durable stat_path command.
		return "stat_path"
	case *agentv1.Command_Stat:
		return "stat"
	case *agentv1.Command_ReadFile:
		return "read_file"
	case *agentv1.Command_BuildListManifest:
		return "build_list_manifest"
	case *agentv1.Command_BuildDiffInventory:
		return "build_diff_inventory"
	case *agentv1.Command_BuildDiffManifest:
		return "build_diff_manifest"
	case *agentv1.Command_CancelManifestOperation:
		return "cancel_manifest_operation"
	default:
		return "unknown"
	}
}

func observedExecution(assigned *agentv1.RcloneExecution, generation string, jobID int64) *agentv1.RcloneExecution {
	observed := &agentv1.RcloneExecution{NodeUid: assigned.NodeUid, StateStoreId: assigned.StateStoreId, ExecuteId: generation, Group: assigned.Group, JobId: jobID}
	if generation != assigned.ExecuteId {
		observed.AssignedExecuteId = assigned.ExecuteId
	}
	return observed
}

func (e *Executor) jobEvent(command *agentv1.Command, state agentv1.JobState, stage string, progress *agentv1.Progress, detail *agentv1.ErrorDetail, jobID int64, connection *string) *agentv1.Event {
	var identity *agentv1.RcloneExecution
	var connectionID string
	if connection != nil {
		connectionID = *connection
	}
	if assigned := command.GetRcloneExecution(); assigned != nil {
		switch state {
		case agentv1.JobState_JOB_STATE_UNKNOWN:
			jobID = 0
			identity = observedExecution(assigned, e.cfg.RcloneInstanceID, 0)
		case agentv1.JobState_JOB_STATE_RUNNING, agentv1.JobState_JOB_STATE_STOPPING:
			if jobID > 0 {
				identity = observedExecution(assigned, e.cfg.RcloneInstanceID, jobID)
			}
		}
	}
	return &agentv1.Event{
		EventId: uuid.NewString(), AttemptId: command.GetAttemptId(), AssignmentVersion: command.GetAssignmentVersion(),
		SchedulerEpoch: attemptSchedulerEpoch(command), RcloneInstanceId: e.cfg.RcloneInstanceID,
		Body: &agentv1.Event_JobEvent{JobEvent: &agentv1.JobEvent{ConnectionId: connectionID, RcloneExecution: identity, State: state, Stage: stage, Progress: progress, Error: detail, RcloneJobId: jobID}},
	}
}

func attemptSchedulerEpoch(command *agentv1.Command) uint64 {
	if command.GetAssignmentSchedulerEpoch() != 0 {
		return command.GetAssignmentSchedulerEpoch()
	}
	return command.GetSchedulerEpoch()
}

func workerError(code agentv1.ErrorCode, stage string, err error) *agentv1.ErrorDetail {
	message := "工作节点操作失败。"
	technical := ""
	if err != nil {
		technical = err.Error()
		if len(technical) > 16<<10 {
			technical = technical[:16<<10] + "..."
		}
		technical = strings.ToValidUTF8(technical, "?")
		normalized := strings.ToLower(technical)
		switch {
		case strings.Contains(normalized, "read-only file system"):
			message = "Destination storage is read-only."
		case strings.Contains(normalized, "permission denied") || strings.Contains(normalized, "access denied"):
			message = "工作节点无权访问源端或目标端。"
		case strings.Contains(normalized, "no such file or directory") || strings.Contains(normalized, "directory not found"):
			message = "The source or destination path does not exist."
		case strings.Contains(normalized, "no space left on device") || strings.Contains(normalized, "disk quota exceeded"):
			message = "Destination storage has insufficient free space."
		}
	}
	retryable := code == agentv1.ErrorCode_ERROR_CODE_RCLONE_UNAVAILABLE || code == agentv1.ErrorCode_ERROR_CODE_RESOURCE_EXHAUSTED
	return &agentv1.ErrorDetail{Code: code, Category: "worker", Stage: stage, UserMessage: message, TechnicalMessage: technical, Retryable: retryable}
}

func progressMessage(progress *rcloneclient.Progress) *agentv1.Progress {
	if progress == nil {
		return nil
	}
	message := &agentv1.Progress{
		CompletedBytes: uint64(max(progress.BytesDone, 0)), TotalBytes: uint64(max(progress.BytesTotal, 0)),
		CompletedFiles: uint64(max(progress.Transfers, 0)), TotalFiles: uint64(max(progress.TotalTransfers, 0)),
		BytesPerSecond:   progress.Speed,
		SampledAt:        timestamppb.Now(),
		SampleId:         uuid.NewString(),
		CompletedChecks:  proto.Uint64(uint64(max(progress.Checks, 0))),
		ObservationPhase: progress.ObservationPhase,
	}
	if progress.SpeedValid {
		message.LiveBytesPerSecond = &progress.Speed
	}
	return message
}

// sizeResultProgress converts the authoritative operations/size output into
// the terminal metrics persisted for an insight shard. core/stats describes
// transfer activity and may report zero for size jobs, especially when a shard
// contains only exact root-level files.
func sizeResultProgress(output json.RawMessage) (*agentv1.Progress, error) {
	var result struct {
		Count *int64
		Bytes *int64
	}
	if len(output) == 0 || len(output) > 64<<10 {
		return nil, errors.New("rclone size returned an empty or oversized result")
	}
	if err := json.Unmarshal(output, &result); err != nil {
		return nil, fmt.Errorf("decode rclone size result: %w", err)
	}
	if result.Count == nil || result.Bytes == nil || *result.Count < 0 || *result.Bytes < 0 {
		return nil, errors.New("rclone size returned missing or negative metrics")
	}
	return &agentv1.Progress{
		CompletedBytes: uint64(*result.Bytes),
		TotalBytes:     uint64(*result.Bytes),
		CompletedFiles: uint64(*result.Count),
		TotalFiles:     uint64(*result.Count),
	}, nil
}

func jobState(state agentcontract.AgentAttemptState) agentv1.JobState {
	switch state {
	case agentcontract.AgentAttemptReceived:
		return agentv1.JobState_JOB_STATE_RECEIVED
	case agentcontract.AgentAttemptStarting:
		return agentv1.JobState_JOB_STATE_STARTING
	case agentcontract.AgentAttemptRunning:
		return agentv1.JobState_JOB_STATE_RUNNING
	case agentcontract.AgentAttemptUnknown:
		return agentv1.JobState_JOB_STATE_UNKNOWN
	case agentcontract.AgentAttemptStopping:
		return agentv1.JobState_JOB_STATE_STOPPING
	case agentcontract.AgentAttemptSucceeded:
		return agentv1.JobState_JOB_STATE_SUCCEEDED
	case agentcontract.AgentAttemptFailed:
		return agentv1.JobState_JOB_STATE_FAILED
	case agentcontract.AgentAttemptCanceled:
		return agentv1.JobState_JOB_STATE_CANCELED
	default:
		return agentv1.JobState_JOB_STATE_INTERRUPTED
	}
}
