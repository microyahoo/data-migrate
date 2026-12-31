// Package api exposes the control plane's HTTP surface: Task and
// Worker CRUD, triggering scans, and reading Shard progress. It is
// deliberately framework-free (stdlib net/http, Go 1.22 ServeMux
// patterns) so the reference implementation has no extra module
// dependencies.
package api

import (
	"bufio"
	"context"
	cryptorand "crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/danielgtaylor/huma/v2"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agent/rcloneclient"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/baseline"
	"github.com/microyahoo/dataflux/internal/config"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/manifeststore"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/monitoring"
	"github.com/microyahoo/dataflux/internal/observability"
	"github.com/microyahoo/dataflux/internal/rclonemodel"
	resourceStore "github.com/microyahoo/dataflux/internal/resource"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
	"github.com/microyahoo/dataflux/internal/util"
)

// Server holds the dependencies needed to serve the control plane API.
type Server struct {
	// lg is the injected process logger (etcd-style); see WithLogger. NewServer
	// resolves it via logging.ResolveLogger: Nop before Setup, panic after Setup
	// when nothing was injected.
	lg               *zap.Logger
	Store            store.Store
	ResourceStore    *resourceStore.Store
	Scheduler        *scheduler.Scheduler
	Hub              *EventHub
	AgentCommands    AgentCommandExecutor
	AgentHistory     store.AgentHistoryStore
	AttemptHistory   store.ShardAttemptHistoryStore
	AgentLogQueries  AgentLogQuerier
	AgentStatQueries AgentStatQuerier
	// UploadTempDir holds browser-uploaded manifests during import. Empty means
	// os.TempDir(); see uploadTempDir.
	UploadTempDir string
	// ManifestDirGCEnabled starts the scheduled manifest-root reconciliation,
	// which deletes data. Off by default; config.ServerConfig.ManifestDirGC
	// explains the switch.
	ManifestDirGCEnabled bool
	// ManifestStore archives locally uploaded manifests for download. nil
	// disables the feature and every download entry point.
	ManifestStore manifeststore.Store
	// ManifestKeyPrefix is the object-key prefix configured at startup.
	ManifestKeyPrefix string
	// ManifestPublicBaseURL is the public/CDN base for object links.
	ManifestPublicBaseURL string
	// ManifestACL is the canned ACL applied to uploaded objects. Empty relies
	// on the bucket policy instead.
	ManifestACL string
	// ExportAttrConcurrency is how many files the export_attrs phase processes at
	// once. Zero falls back to config.DefaultExportAttrConcurrency (32).
	ExportAttrConcurrency int
	// ManifestArchiveRemote is the internal rclone S3 remote every Worker gets
	// in its config snapshot so it can copy an artifact straight to the object
	// store. It is not in Store.ListRemotes() and no user-facing API can read it.
	//
	// Pushing it is what makes archiving possible at all: the copy command names
	// dm-manifest-archive, and without a matching rclone section the Worker fails
	// with "didn't find section in config file".
	ManifestArchiveRemote *agentv1.RemoteConfig

	// ManifestArchiveBucket is the bucket name the internal archive remote
	// writes into. It appears in destination_remote's first path segment
	// because rclone's s3 backend has no bucket parameter; the remote itself is
	// configured only up to endpoint/region.
	ManifestArchiveBucket string
	// manifestUploads tracks in-flight archive uploads by task ID. Value type:
	// manifestUploadEntry.
	manifestUploads sync.Map
	// manifestUploadSources tracks uploads the Split Worker may fetch through
	// FetchManifest, keyed by upload ID. Value type: *manifestUploadSource.
	manifestUploadSources sync.Map
	// manifestUploadBackoff is a test seam for retry delays. nil uses the
	// production schedule.
	manifestUploadBackoff []time.Duration
	// manifestUploadBudget is a test seam for the whole-upload deadline. Zero
	// uses manifestUploadTimeout.
	manifestUploadBudget time.Duration
	scanQueueMu          sync.Mutex

	// userMaxShardsPerWorker is the largest per-task shard limit a non-admin may
	// set. Zero means the built-in default applies. Injected at startup from
	// scheduler.max_shards_per_worker_user_limit so this package does not depend
	// on the scheduler's config struct.
	userMaxShardsPerWorker int
	// smartShard holds the resolved [scheduler] smart_shard_* settings. nil
	// means the built-in defaults (enabled, 400 GiB, 2000 shards, K=2048).
	smartShard *config.SmartShardSettings
	// remoteDefaults holds the resolved [remote_defaults.*] candidates offered
	// when a remote is created. The zero value keeps the built-in defaults, so a
	// Server built without SetRemoteDefaults behaves as before.
	remoteDefaults config.RemoteDefaultsConfig
	// smartShardMeasure is a test seam for the Worker measure_source_size
	// command; nil uses AgentCommands.
	smartShardMeasure func(context.Context, *model.Worker, *agentv1.MeasureSourceSize) (*agentv1.MeasureSourceSizeResult, error)
	remoteConfigLocks sync.Map // Worker ID -> context-aware config serialization gate.
	taskQueryMetrics  taskQueryMetrics
	taskSummaryCache  *taskSummaryCache
	fsStatCache       *fsStatCache
	metrics           *observability.Exporter
	businessMetrics   *observability.BusinessExporter
	inventoryMetrics  *observability.BusinessExporter
	businessCollector *businessCollector
	// metricsPublicURL is the normalized base URL used to build worker_url
	// metric labels; empty when unset, in which case worker_url labels are
	// exported with empty values.
	metricsPublicURL   string
	monitoring         monitoringResponse
	history            *monitoring.Client
	historyProbeFailed atomic.Bool
	// workerOperationsFactory is an internal test seam for API routing tests.
	// Production startup always configures AgentCommands and leaves this nil.
	workerOperationsFactory func(*model.Worker) workerOperations

	// Baselines persists the per-task file baseline map. In single-node
	// deployments this is backed by an in-memory store; in distributed
	// mode it is backed by Redis so all instances share the same state.
	Baselines baseline.Store

	// Locker provides distributed mutual exclusion for scan operations
	// so that two control-plane instances cannot scan the same task
	// concurrently. When nil, no locking is applied.
	Locker baseline.Locker
	// remoteBindingsMu serializes in-process changes to the region default
	// landing target bindings (stored in remote params) together with remote
	// edits, so a read-modify-write on one remote cannot drop a binding
	// written concurrently by another request. Cross-replica mutual exclusion
	// is layered on top through Locker with a namespaced key.
	remoteBindingsMu sync.Mutex
	// AuthorizeShardRetry checks the parent task's Create action for a
	// non-admin shard retry (in addition to the shard:Retry route permission
	// enforced by the Guard). Injected by main from the IAM guard; nil keeps
	// the legacy owner-only check for bare test servers.
	AuthorizeShardRetry func(ctx context.Context, r *http.Request, user *auth.User, task *model.Task) (allowed bool, err error)

	// ResolveOwnerNames returns a deduplicated map of ownershipID →
	// displayName for every active session. When non-nil, the admin
	// task list view uses it to backfill owner_display_name for tasks
	// whose creators have not logged in since the field was added.
	ResolveOwnerNames func(ctx context.Context) map[string]string

	// Debug enables verbose diagnostic logging.
	Debug bool

	// TaskNotifier, when non-nil, messages creators of feishu_notify tasks
	// on running/terminal transitions. PublicURL builds the task link.
	TaskNotifier TaskNotifier
	PublicURL    string
	notifyWG     sync.WaitGroup

	// MaxShardsPerScan caps the shard count an auto dir_list scan produces by
	// batching top-level directories when they exceed it. 0 means the default
	// (defaultMaxShardsPerScan). A task's explicit DirsPerShard overrides it.
	MaxShardsPerScan int

	// ScanFirstEntryTimeout bounds how long a scan waits for the first line of
	// the source root's top-level listing. rclone prints nothing for a
	// directory until it has read all of it (15.8 minutes on a million-entry
	// SFTP root), so a root still silent after this bound is listed into a
	// recursive manifest instead of being read twice. Zero means
	// defaultScanFirstEntryTimeout.
	ScanFirstEntryTimeout time.Duration

	// ShuttingDown, when set, causes the healthz endpoint to return 503
	// so Kubernetes removes this pod from Service endpoints during
	// graceful shutdown. nil means always healthy.
	ShuttingDown *atomic.Bool

	// manifestImports tracks in-flight async manifest-import goroutines so
	// that a concurrent DELETE or Stop can cancel the import and wait for the
	// goroutine to fully exit before cleaning up shard/task rows.
	// Value type: *manifestImportEntry. Entries are pointers so a producer can
	// CompareAndDelete only its own registration; an unconditional Delete
	// would let a superseded goroutine unregister a newer import and expose it
	// to the orphan sweep.
	manifestImports   sync.Map
	insightManifestMu sync.Mutex // Serializes standalone cancellation and lifecycle persistence.
	// insightTakeoverWaits counts consecutive resume sweeps that found a finished
	// command whose result event had not arrived yet, per task.
	insightTakeoverWaits sync.Map

	// HumaAPI is set by Routes() so cmd/server can register additional
	// operations (auth.Guard's POST /api/tokens) on the same spec.
	HumaAPI huma.API

	// mountQueries prevents duplicate mount-point refresh goroutines per
	// worker. A value of "pending" means a refresh is already running and at
	// least one newer trigger arrived while it was in flight; the running
	// goroutine performs one trailing refresh after it finishes.
	mountQueries sync.Map
	// workerPublishPending holds worker IDs with a scheduled coalesced
	// worker_updated publish; see PublishWorkerUpdated.
	workerPublishMu      sync.Mutex
	workerPublishPending map[string]struct{}
	// Ready reports whether this Pod currently owns the Server Lease and has
	// initialized leader-only services. nil preserves single-process behavior.
	Ready func() bool
}

// manifestImportEntry is the value stored in Server.manifestImports.
type manifestImportEntry struct {
	cancel      context.CancelFunc
	done        <-chan struct{} // closed when the goroutine has fully exited
	workerIDs   []string
	operationID string // producer-version-specific cancellation fence
	local       bool   // local uploads own a control-plane temp file
	tmpPath     string
	// claimVersion marks a sweep restart placeholder. The restart must
	// CompareAndSwap this exact entry before registering, so a Stop or upload
	// that removed it during admission aborts the restart instead of letting
	// it start a split nothing owns.
	claimVersion string
}

const (
	manifestTempPattern = "dataflux-manifest-*"
	manifestTempMaxAge  = 24 * time.Hour

	// Inline filter paths are intended for small, directly pasted lists. Large
	// lists must use the streaming manifest upload path instead.
	maxInlineTaskRequestBytes       = 12 << 20
	maxInlineFilterPathLines        = 50_000
	maxInlineFilterPathBytes        = 10 << 20
	maxInlineFilterPathBytesPerLine = 4 << 10
)

// maxManifestLineBytes bounds one manifest line before it is buffered whole.
// A path cannot be longer than the filesystem or object-key limits (POSIX
// PATH_MAX is 4096 bytes, an S3 key is at most 1024), so a longer line is a
// binary file uploaded by mistake. Reading it whole would buffer that file in
// memory and produce a shard path PostgreSQL's JSONB cannot store: a NUL byte
// is rejected with SQLSTATE 22P05 and the dispatcher would retry it forever.
//
// It is deliberately wider than maxInlineFilterPathBytesPerLine: this bound
// applies to the raw line, which may carry the source root prefix before
// relativization, while the 4 KiB limit applies to the path that is stored and
// dispatched.
const maxManifestLineBytes = rclonemodel.MaxManifestLineBytes

// errManifestLineTooLong marks a manifest line above maxManifestLineBytes. It
// carries no text of its own: callers format the line number and the limit.
var errManifestLineTooLong = errors.New("manifest line exceeds the line limit")

// readManifestLine reads one newline-terminated line, bounded by
// maxManifestLineBytes. An oversized line is reported while reading instead of
// being buffered whole.
func readManifestLine(br *bufio.Reader) (string, error) {
	line, err := br.ReadSlice('\n')
	switch {
	case errors.Is(err, bufio.ErrBufferFull):
		return "", errManifestLineTooLong
	case errors.Is(err, io.EOF):
		return string(line), io.EOF
	case err != nil:
		return "", err
	default:
		return string(line), nil
	}
}

// validateTransferPath rejects a path the manifest/command protocol cannot
// carry. It is the single check shared by inline filter_paths and manifest
// ingestion: JSONB rejects U+0000, a non-UTF-8 name cannot round-trip through
// the protocol, and a value above the per-line limit is not a path.
func validateTransferPath(path string) error {
	if !utf8.ValidString(path) {
		return errors.New("path is not valid UTF-8")
	}
	if strings.IndexByte(path, 0) >= 0 {
		return errors.New("path contains a NUL byte")
	}
	if len(path) > maxInlineFilterPathBytesPerLine {
		return fmt.Errorf("path exceeds %d bytes", maxInlineFilterPathBytesPerLine)
	}
	return nil
}

// ReportOrphanManifestTemps logs local-upload temp files older than
// manifestTempMaxAge, left behind by a crashed or forcibly terminated Server.
// It deliberately does not delete them yet.
func (s *Server) ReportOrphanManifestTemps() (int, error) {
	return reportOrphanManifestTemps(s.log(), s.uploadTempDir(), time.Now(), manifestTempMaxAge)
}

func reportOrphanManifestTemps(lg *zap.Logger, dir string, now time.Time, maxAge time.Duration) (int, error) {
	if lg == nil {
		lg = zap.NewNop()
	}
	paths, err := filepath.Glob(filepath.Join(dir, manifestTempPattern))
	if err != nil {
		return 0, fmt.Errorf("find orphan manifest temps: %w", err)
	}
	found := 0
	for _, filePath := range paths {
		info, statErr := os.Stat(filePath)
		if statErr != nil {
			if errors.Is(statErr, os.ErrNotExist) {
				continue
			}
			return found, fmt.Errorf("stat orphan manifest temp %s: %w", filePath, statErr)
		}
		age := now.Sub(info.ModTime())
		if !info.Mode().IsRegular() || age < maxAge {
			continue
		}
		lg.Warn("orphan manifest upload temp left in place",
			zap.String("path", filePath),
			zap.Int64("size", info.Size()),
			zap.String("age", age.Truncate(time.Second).String()),
		)
		found++
	}
	return found, nil
}

// orphanedManifestFaler fails a manifest listing that was promoted to running
// by its first streamed shard and then lost its in-process producer (a Server
// restart or primary handover). FailImportingTask only matches importing
// tasks, so the promoted shape needs a separate, narrow transition: running +
// still listing + no committed shards.
type orphanedManifestFaler interface {
	FailOrphanedManifest(id string, expectedEpoch *int64, lastError string, updatedAt time.Time) (bool, error)
}

// failManifestImport marks a task whose background manifest import broke down
// as failed, recording the reason. Without this the task sits in "importing"
// forever: the import goroutine is gone, no shard events will ever arrive for
// it, and the UI shows a perpetual 「导入中…」 with no error recorded.
//
// The first write is conditional on the task still being importing. Callers
// often act on a snapshot read earlier (the dispatcher sweep reads ListTasks
// before it decides), and the producer can promote the task to running in
// between. Any state that left importing for a real run, a cancel or a delete
// is newer than this failure and wins. The promoted-orphan shape (running,
// still listing, no committed shards) is not a newer run: it is the same
// broken import and is handled by FailOrphanedManifest.
func (s *Server) failManifestImport(taskID string, err error) {
	s.failManifestImportEpoch(taskID, nil, err)
}

// failManifestImportAt uses the task snapshot the caller decided on, so a
// retry that started a new progress epoch between that decision and the write
// cannot be failed by the stale orphan transition.
func (s *Server) failManifestImportAt(task *model.Task, err error) {
	if task == nil {
		return
	}
	s.failManifestImportEpoch(task.ID, &task.ProgressEpoch, err)
}

// failManifestImportIfCurrent fails the task only while it still carries the
// producer's manifest version. A split that was superseded (a replacing upload
// or another producer won) must not mark the new owner failed. The store
// transition itself is status-only, so this is a best-effort guard in front of
// it for late failures from an old producer.
func (s *Server) failManifestImportIfCurrent(taskID, manifestVersion string, err error) {
	if current, ok := s.Store.GetTask(taskID); ok && current.ManifestVersion != manifestVersion {
		s.log().Warn("manifest import: failure from superseded version ignored",
			zap.String("task_id", taskID),
			zap.String("manifest_version", manifestVersion),
			zap.String("current_manifest_version", current.ManifestVersion),
			logging.Err(err),
		)
		return
	}
	s.failManifestImport(taskID, err)
}

func (s *Server) failManifestImportEpoch(taskID string, expectedEpoch *int64, err error) {
	now := time.Now()
	failed, updateErr := s.Store.FailImportingTask(taskID, err.Error(), now)
	if updateErr == nil && !failed {
		if faler, ok := s.Store.(orphanedManifestFaler); ok {
			failed, updateErr = faler.FailOrphanedManifest(taskID, expectedEpoch, err.Error(), now)
		}
	}
	if updateErr != nil {
		s.log().Error("manifest import: mark failed",
			zap.String("task_id", taskID),
			logging.Err(updateErr),
		)
		return
	}
	if !failed {
		s.log().Warn("manifest import: failure ignored because the task is no longer an active import or orphaned listing",
			zap.String("task_id", taskID),
			logging.Err(err),
		)
		return
	}
	if cur, ok := s.Store.GetTask(taskID); ok {
		s.publishTaskUpdated(cur)
	}
}

// cancelAndWaitManifestImport cancels any in-flight import goroutine and blocks
// until it has fully exited (or the deadline elapses). Call this instead of
// cancelManifestImport when the caller is about to delete the task's DB rows,
// so no CreateShard calls race against the DELETE.
// hasManifestImport reports whether an import goroutine is currently running
// for the task, as opposed to the task merely sitting in 'importing'.
func (s *Server) hasManifestImport(taskID string) bool {
	_, active := s.manifestImports.Load(taskID)
	return active
}

func (s *Server) cancelAndWaitManifestImport(taskID string) {
	v, ok := s.manifestImports.LoadAndDelete(taskID)
	if !ok {
		return
	}
	entry, ok := v.(*manifestImportEntry)
	if !ok {
		return
	}
	entry.cancel()
	if len(entry.workerIDs) > 0 {
		operationID := entry.operationID
		if operationID == "" {
			operationID = taskID
		}
		go s.cancelManifestOperationWorkers(operationID, "sync manifest import canceled", entry.workerIDs...)
	}
	// Give the goroutine up to 10 s to drain; if it overshoots (e.g. a
	// blocking network write) we proceed anyway — orphan shards will be
	// cleaned up by the scheduler's periodic orphan sweep.
	select {
	case <-entry.done:
	case <-time.After(10 * time.Second):
		s.log().Warn("manifest import: goroutine did not stop within 10s; proceeding with delete", zap.String("task_id", taskID))
	}
}

// StopLocalManifestImports cancels local upload imports and waits for their
// goroutines. Remote manifest imports are intentionally left alone: they have
// a durable source and are recovered by the background dispatcher after the
// next primary starts.
func (s *Server) StopLocalManifestImports(ctx context.Context, reason string) int {
	type pendingImport struct {
		taskID string
		entry  *manifestImportEntry
	}
	var imports []pendingImport
	s.manifestImports.Range(func(key, value any) bool {
		entry, ok := value.(*manifestImportEntry)
		if !ok || !entry.local {
			return true
		}
		taskID, ok := key.(string)
		if !ok {
			return true
		}
		entry.cancel()
		// Unlink immediately so cleanup does not depend on the goroutine
		// reaching its defer before the process is terminated.
		if entry.tmpPath != "" {
			_ = os.Remove(entry.tmpPath)
		}
		imports = append(imports, pendingImport{taskID: taskID, entry: entry})
		return true
	})

	for _, item := range imports {
		select {
		case <-item.entry.done:
		case <-ctx.Done():
		}
		s.markInterruptedLocalManifest(item.taskID, reason)
	}
	return len(imports)
}

// ShutdownManifestImports cancels local imports during process shutdown.
func (s *Server) ShutdownManifestImports(ctx context.Context) int {
	return s.StopLocalManifestImports(ctx, "local manifest import interrupted by server shutdown; please upload the manifest again")
}

func (s *Server) markInterruptedLocalManifest(taskID, reason string) {
	task, ok := s.Store.GetTask(taskID)
	if !ok || task.Status != model.TaskStatusImporting || task.ManifestSource != "" {
		return
	}
	if err := s.Store.DeleteShardsByTask(taskID); err != nil {
		s.log().Error("manifest import: remove partial local shards failed",
			zap.String("task_id", taskID),
			logging.Err(err),
		)
	} else {
		_ = s.Store.ReconcileTaskShardCounters(taskID)
	}
	if reason == "" {
		reason = "local manifest import interrupted; please upload the manifest again"
	}
	errText := reason
	now := time.Now()
	if err := s.Store.UpdateTaskStatus(taskID, model.TaskStatusFailed, errText, now); err != nil {
		s.log().Error("manifest import: mark interrupted local upload failed",
			zap.String("task_id", taskID),
			logging.Err(err),
		)
		return
	}
	task.Status = model.TaskStatusFailed
	task.LastError = errText
	task.UpdatedAt = now
	s.publishTaskUpdated(task)
}

// RecoverInterruptedLocalManifestImports makes a local upload that was
// interrupted by a previous process lifecycle visible as failed. An initial
// manifest task waiting for its first upload has no ManifestFileName and is
// deliberately left in importing so the client can still submit it.
func (s *Server) RecoverInterruptedLocalManifestImports() int {
	recovered := 0
	for _, task := range store.FilteredTaskSummaries(s.Store, store.TaskSummaryFilter{
		ManifestOnly: true,
		Statuses:     []model.TaskStatus{model.TaskStatusImporting},
	}) {
		if !task.ManifestMode || task.ManifestSource != "" || task.ManifestFileName == "" {
			continue
		}
		s.markInterruptedLocalManifest(task.ID, "local manifest import interrupted by previous primary loss; please upload the manifest again")
		recovered++
	}
	return recovered
}

// ServerOption configures a Server at construction time.
type ServerOption func(*Server)

// WithLogger injects the process logger. Without it the server is silent.
func WithLogger(lg *zap.Logger) ServerOption {
	return func(s *Server) {
		if lg != nil {
			s.lg = lg
		}
	}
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
// logger carried in ctx (WithLogger) still takes precedence inside FromContextOf.
func (s *Server) logCtx(ctx context.Context) *zap.Logger {
	return logging.FromContextOf(ctx, s.log())
}

// NewServer wires a Server against the given Store/Scheduler.
// bl is used for baseline persistence; lk (optional) for distributed
// scan locking. rdb (optional) enables Redis Pub/Sub for cross-instance
// SSE event broadcasting, required for multi-replica deployment.
// Pass WithLogger to inject the process logger. A missing logger panics once
// logging.Setup has run; before Setup (unit tests) it falls back to Nop.
func NewServer(st store.Store, sch *scheduler.Scheduler, bl baseline.Store, lk baseline.Locker, rdb *redis.Client, opts ...ServerOption) *Server {
	srv := &Server{
		Store:            st,
		Scheduler:        sch,
		Baselines:        bl,
		Locker:           lk,
		Hub:              NewEventHub(rdb, ""),
		taskSummaryCache: newTaskSummaryCache(),
		fsStatCache:      newFsStatCache(),
	}
	for _, o := range opts {
		o(srv)
	}
	srv.lg = logging.ResolveLogger("api server", srv.lg)
	// Share the Server's resolved logger with the hub so its Redis Pub/Sub
	// diagnostics go to the same sink.
	srv.Hub.lg = srv.log()
	srv.Hub.invalidateTasks = srv.taskSummaryCache.invalidate
	sch.OnTaskUpdate = func(t *model.Task) {
		srv.publishTaskUpdated(t)
	}
	sch.OnTaskDeleted = func(t *model.Task) {
		// The task row is already gone; delete its archived manifest while the
		// scheduler's snapshot still carries the object key and temp path.
		srv.deleteManifestArtifacts(t)
		srv.publishTaskDeleted(t.ID, t.Owner, taskIsPubliclyVisible(t))
	}
	sch.OnWorkerUpdate = srv.PublishWorkerUpdated
	srv.initMetrics(rdb)
	return srv
}

// Routes builds the *http.ServeMux with all API endpoints registered.
func (s *Server) Routes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/admin/monitoring", s.handleMonitoring)
	mux.HandleFunc("GET /api/tasks/{id}/monitoring", s.handleTaskMonitoring)
	mux.HandleFunc("GET /api/admin/monitoring/server/{view}", s.handleServerMetrics)
	mux.HandleFunc("GET /api/admin/monitoring/window", s.handleMonitoringWindow)
	mux.HandleFunc("GET /api/admin/monitoring/workers/{id}/history", s.handleWorkerHistory)
	mux.HandleFunc("GET /api/admin/monitoring/workers/{id}/interfaces", s.handleWorkerInterfaces)
	mux.HandleFunc("GET /api/admin/log-level", s.handleGetLogLevel)
	mux.HandleFunc("PUT /api/admin/log-level", s.handlePutLogLevel)
	// Kubernetes liveness / readiness probe
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /readyz", s.handleReadyz)
	// All /api/tasks routes are served by Huma (auto-generated OpenAPI),
	// registered via s.NewHumaAPI(mux) below. See openapi.go.
	mux.HandleFunc("GET /api/shards/{id}/progress", s.handleShardProgress)
	mux.HandleFunc("GET /api/shards/{id}/logs", s.handleShardLogs)
	mux.HandleFunc("POST /api/shards/{id}/retry", s.handleRetryShard)
	mux.HandleFunc("POST /api/shards/{id}/resolve-rcd-assignment", s.handleResolveRCDAssignment)
	mux.HandleFunc("POST /api/shards/progress", s.handleBatchShardProgress)

	mux.HandleFunc("GET /api/workers", s.handleListWorkers)
	mux.HandleFunc("GET /api/workers/{id}", s.handleGetWorker)
	mux.HandleFunc("GET /api/workers/{id}/resources", s.handleWorkerResources)
	mux.HandleFunc("/metrics", http.NotFound)
	mux.HandleFunc("/metrics/", http.NotFound)
	mux.HandleFunc("POST /api/workers/{id}/scheduling", s.handleSetWorkerScheduling)
	mux.HandleFunc("DELETE /api/workers/{id}", s.handleDeleteWorker)

	mux.HandleFunc("GET /api/regions", s.handleListRegions)
	mux.HandleFunc("POST /api/regions", s.handleCreateRegion)
	mux.HandleFunc("PUT /api/regions/{id}", s.handleUpdateRegion)
	mux.HandleFunc("DELETE /api/regions/{id}", s.handleDeleteRegion)
	mux.HandleFunc("PUT /api/regions/{code}/landing-target", s.handleSetRegionLandingTarget)
	mux.HandleFunc("DELETE /api/regions/{code}/landing-target", s.handleClearRegionLandingTarget)

	mux.HandleFunc("GET /api/pools", s.handleListPools)
	mux.HandleFunc("GET /api/pools/{id}", s.handleGetPool)
	mux.HandleFunc("POST /api/pools", s.handleCreatePool)
	mux.HandleFunc("PUT /api/pools/{id}", s.handleUpdatePool)
	mux.HandleFunc("DELETE /api/pools/{id}", s.handleDeletePool)
	mux.HandleFunc("PUT /api/pools/{id}/members", s.handleSetPoolMembers)
	mux.HandleFunc("PUT /api/pools/{id}/workers", s.handleSetPoolWorkers)

	mux.HandleFunc("POST /api/remotes", s.handleCreateRemote)
	mux.HandleFunc("POST /api/remotes/confirm", s.handleConfirmRemote)
	mux.HandleFunc("PUT /api/remotes/{id}", s.handleUpdateRemote)
	mux.HandleFunc("DELETE /api/remotes/{id}", s.handleDeleteRemote)
	mux.HandleFunc("GET /api/users", s.handleListUsers)

	mux.HandleFunc("GET /api/fs/list-dirs", s.handleFsListDirs)
	mux.HandleFunc("GET /api/fs/list-files", s.handleFsListFiles)
	// GET /api/fs/stat is a Huma operation (see registerFsOperations).
	mux.HandleFunc("POST /api/insight/manifests/{id}/cancel", s.handleCancelInsightManifest)
	mux.HandleFunc("DELETE /api/insight/manifests/{id}", s.handleDeleteInsightManifest)
	mux.HandleFunc("GET /api/insight/tasks", s.handleListInsightTasks)
	mux.HandleFunc("POST /api/admin/diff-manifests", s.handleBuildDiffManifest)
	mux.HandleFunc("GET /api/admin/diff-manifests", s.handleListDiffManifests)
	mux.HandleFunc("GET /api/admin/diff-manifests/{id}", s.handleGetDiffManifest)

	// Server-Sent Events – 实时推送状态变更通知
	mux.HandleFunc("GET /api/events", s.handleEvents)

	// Mount the Huma adapter, which registers all /api/tasks routes and serves
	// the auto-generated OpenAPI spec at /openapi.json and docs at /api/docs.
	s.HumaAPI = s.NewHumaAPI(mux)
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		observability.RecordResponseEncodingError(w, err)
	}
}

func writeError(w http.ResponseWriter, status int, err error) {
	if status >= 500 {
		observability.RecordResponseError(w, err)
	}
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

// remoteRef is the non-sensitive slice of a remote that a task view carries.
// Readers of a public task are not necessarily allowed to USE the remote, so
// they never see its credentials or whitelist; they do need to know which
// remote a source/destination refers to, otherwise the task's basic
// description disappears for them. Only name/type/region travel, all of which
// remoteForViewerCtx already exposes to non-admins.
type remoteRef struct {
	Name   string `json:"name" doc:"Remote name as it appears in the task's fs spec, e.g. 'prod-s3' in 'prod-s3:path'."`
	Type   string `json:"type,omitempty" doc:"Backend type of the remote (s3, local, sftp, …). Empty when the remote no longer exists."`
	Region string `json:"region,omitempty" doc:"Region code from the remote's params.dm_region. Empty when unknown."`
}

// taskEventView keeps task_updated compatible with existing consumers while
// preventing inline path lists from being re-encoded into every list/SSE
// response. Task detail and copy workflows use the same summary plus the
// dedicated filter-paths endpoint for bounded access.
type taskEventView struct {
	*model.Task
	FilterPathsCount int  `json:"filter_paths_count,omitempty" doc:"How many paths the task's filter selects. Populated when filter_paths itself is omitted or truncated, so a list view can still show the count."`
	ReadOnly         bool `json:"read_only" doc:"True when the caller may read this task but not modify it (a public task they do not own, or a share-link visitor). Poll it together with status before offering stop/delete actions."`
	// SourceRemote / DestinationRemote describe the remotes the task's fs specs
	// point at. They are resolved server-side against the whole remote table,
	// deliberately bypassing the viewer filter: a published task stays readable
	// to users who may not use its remotes, and its endpoints must stay legible
	// for them (and after the remote is deleted, from the fs spec alone).
	SourceRemote      *remoteRef `json:"source_remote,omitempty" doc:"Remote referenced by source_fs, if any. Present even when the caller may not use that remote."`
	DestinationRemote *remoteRef `json:"destination_remote,omitempty" doc:"Remote referenced by destination_fs, if any. Present even when the caller may not use that remote."`
	// DestinationFromDefault 仅用于前端展示（默认解析出的归档目标端默认隐藏，
	// 点击后才查看）。它按当前绑定实时计算，不持久化，也不参与任何权限判断。
	DestinationFromDefault bool `json:"destination_from_default,omitempty" doc:"True when destination_fs currently equals the path resolved from the source region's default landing target. Derived on every read, display-only; never an access-control exemption."`
}

func (s *Server) stripFilterPaths(task *model.Task) taskEventView {
	return s.stripFilterPathsWithCatalog(s.newRemoteCatalog(), task, true)
}

// stripFilterPathsEvent is the compact task view published over SSE. The
// console only uses the event to invalidate and refetch, so the display-only
// destination_from_default hint (which would resolve the default landing
// target and read the remote table) is omitted from the event payload.
func (s *Server) stripFilterPathsEvent(task *model.Task) taskEventView {
	return s.stripFilterPathsWithCatalog(s.newRemoteCatalog(), task, false)
}

// stripFilterPathsWithCatalog builds the compact task view against one
// request-scoped remote catalog. Every remote lookup in this function reads
// that snapshot; without it a page of N tasks issued several queries per task
// (source/destination remote refs, alias restoration and the derived
// destination_from_default hint).
func (s *Server) stripFilterPathsWithCatalog(c *remoteCatalog, task *model.Task, includeDefaultHint bool) taskEventView {
	if task == nil {
		return taskEventView{}
	}
	view := *task
	// 出口还原（D6）：只改本函数持有的视图副本，store/调度器对象不受影响。
	// 只有来源标记（入口以 alias 形态创建）命中的路径才还原为 alias 形态。
	s.aliasTaskViewWithCatalog(c, &view)
	count := view.FilterPathsCount
	if count == 0 {
		count = len(view.FilterPaths)
	}
	view.FilterPaths = nil
	view.ShareToken = ""
	return taskEventView{
		Task:                   &view,
		FilterPathsCount:       count,
		SourceRemote:           s.remoteRefForFSFrom(c, view.SourceFS),
		DestinationRemote:      s.remoteRefForFSFrom(c, view.DestinationFS),
		DestinationFromDefault: includeDefaultHint && s.landingDestinationFromDefault(c, task),
	}
}

// remoteRefForFSFrom resolves the remote an rclone fs spec ("name:path") points
// at. It uses the request catalog rather than going through remoteVisibleTo:
// the task view describing its own endpoints is not a grant to USE the remote,
// and readers of a published task need the description regardless of whether
// they are on its whitelist. Returns nil for bare local paths and for specs
// whose remote has been deleted, leaving the frontend to fall back to the raw
// spec.
func (s *Server) remoteRefForFSFrom(c *remoteCatalog, fs string) *remoteRef {
	name := remoteNameOfSpec(fs)
	if name == "" {
		return nil
	}
	remote, ok := s.lookupRemote(c, name)
	if !ok || remote == nil {
		return nil
	}
	return &remoteRef{Name: remote.Name, Type: remote.Type, Region: remote.Params["dm_region"]}
}

func (s *Server) taskViewForUserWithCatalog(c *remoteCatalog, task *model.Task, user *auth.User) taskEventView {
	view := s.stripFilterPathsWithCatalog(c, task, true)
	view.ReadOnly = task != nil && !user.IsAdmin && !user.Owns(task.Owner)
	return view
}

func (s *Server) publishTaskUpdated(task *model.Task) {
	// Tests and embedded callers build a Server with only a Store; publishing
	// an update must not be what turns their failure path into a panic.
	if s.Hub != nil {
		s.Hub.Publish(EventTaskUpdated, s.stripFilterPathsEvent(s.taskWithManifestDenominator(task)))
	}
	s.NotifyTaskTransition(task)
}

// TaskNotifier delivers a task status message to the task's creator.
type TaskNotifier interface {
	NotifyTask(ctx context.Context, task *model.Task, publicURL string) error
}

const taskNotifyTimeout = 15 * time.Second

// NotifyTaskTransition sends at most one notification per run phase. The
// store claim dedupes across replicas and drops snapshots whose status has
// already moved on.
func (s *Server) NotifyTaskTransition(task *model.Task) {
	if s.TaskNotifier == nil || task == nil || !task.FeishuNotify || task.OwnerEmail == "" {
		return
	}
	var phase string
	switch task.Status {
	case model.TaskStatusRunning:
		phase = "running"
	case model.TaskStatusCompleted, model.TaskStatusFailed, model.TaskStatusCanceled:
		phase = "terminal"
	default:
		return
	}
	snapshot := *task
	enrichTaskStats(&snapshot)
	state := fmt.Sprintf("%s:%d", phase, snapshot.ProgressEpoch)
	s.notifyWG.Add(1)
	go func() {
		defer s.notifyWG.Done()
		claimed, err := s.Store.ClaimTaskFeishuNotification(snapshot.ID, snapshot.Status, state)
		if err != nil {
			s.log().Warn("feishu notify: claim failed",
				zap.String("task_id", snapshot.ID),
				zap.String("state", state),
				logging.Err(err),
			)
			return
		}
		if !claimed {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), taskNotifyTimeout)
		defer cancel()
		if err := s.TaskNotifier.NotifyTask(ctx, &snapshot, s.PublicURL); err != nil {
			s.log().Error("feishu notify: notify task failed",
				zap.String("task_id", snapshot.ID),
				zap.String("state", state),
				logging.Err(err),
			)
		}
	}()
}

func (s *Server) publishTaskDeleted(id, owner string, isPublic bool) {
	s.Hub.Publish(EventTaskDeleted, map[string]any{"id": id, "owner": owner, "is_public": isPublic})
}

// requireUser returns the authenticated user from the request context.
// The Guard middleware guarantees it is set on every request that reaches
// this handler, so a missing user only happens if a route bypassed the
// middleware — treated as an internal error.
func requireUser(w http.ResponseWriter, r *http.Request) (*auth.User, bool) {
	u, ok := auth.FromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, fmt.Errorf("unauthorized"))
		return nil, false
	}
	return u, true
}

// requireAdmin returns the user only if they are an admin, else writes
// 403 and returns false. Non-admins should never see admin-only endpoints.
func requireAdmin(w http.ResponseWriter, r *http.Request) (*auth.User, bool) {
	u, ok := requireUser(w, r)
	if !ok {
		return nil, false
	}
	if !u.IsAdmin {
		writeError(w, http.StatusForbidden, fmt.Errorf("admin only"))
		return nil, false
	}
	return u, true
}

// loadOwnedTask fetches the task and enforces write access:
// admins see everything; regular users can manage only owned sync tasks.
// Not-found and not-owned both surface as 404 so users cannot probe
// the existence of another user's task IDs.
func (s *Server) loadOwnedTask(w http.ResponseWriter, r *http.Request, id string) (*model.Task, *auth.User, bool) {
	u, ok := requireUser(w, r)
	if !ok {
		return nil, nil, false
	}
	task, ok := s.getTask(r.Context(), id)
	if !ok {
		writeError(w, http.StatusNotFound, fmt.Errorf("task %s not found", id))
		return nil, nil, false
	}
	if !u.IsAdmin && (!taskSupportsPublicVisibility(task) || !u.Owns(task.Owner)) {
		writeError(w, http.StatusNotFound, fmt.Errorf("task %s not found", id))
		return nil, nil, false
	}
	return task, u, true
}

// loadTaskForRead is the read-only counterpart to loadOwnedTask. Owners and
// admins are allowed as usual; other authenticated users can read public tasks
// or use a ?share= token that matches the task's ShareToken. The returned shared
// flag marks non-owner/admin readers, so the caller can redact the token from
// the response. Not-found and not-authorized both surface as 404 so callers
// cannot probe task existence.
func (s *Server) loadTaskForRead(w http.ResponseWriter, r *http.Request, id string) (task *model.Task, user *auth.User, shared bool, ok bool) {
	u, uok := requireUser(w, r)
	if !uok {
		return nil, nil, false, false
	}
	t, found := s.getTask(r.Context(), id)
	if !found {
		writeError(w, http.StatusNotFound, fmt.Errorf("task %s not found", id))
		return nil, nil, false, false
	}
	if shared, allowed := taskReadAccess(t, u, r.URL.Query().Get("share")); allowed {
		return t, u, shared, true
	}
	writeError(w, http.StatusNotFound, fmt.Errorf("task %s not found", id))
	return nil, nil, false, false
}

// handleHealthz is the K8s liveness/readiness probe endpoint.
// Returns 200 {"status":"ok"} while the server is running.
// During graceful shutdown returns 503 so the pod is removed
// from the Service endpoint before connections are drained.
func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	if s.ShuttingDown != nil && s.ShuttingDown.Load() {
		w.WriteHeader(http.StatusServiceUnavailable)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "shutting down"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleReadyz(w http.ResponseWriter, _ *http.Request) {
	if (s.ShuttingDown != nil && s.ShuttingDown.Load()) || (s.Ready != nil && !s.Ready()) {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "standby"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

// handleEvents streams Server-Sent Events to the browser.
// Clients connect once and receive real-time push notifications
// whenever a task or worker state changes. Events referencing a task
// are filtered per-subscriber to owned or public tasks, with separate
// visibility-change notifications; worker_updated events are admin-only.
func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	user, ok := requireUser(w, r)
	if !ok {
		return
	}
	// The browser probes authorization before opening a long-lived EventSource.
	// A 204 lets it distinguish an allowed stream from a 403 without creating a
	// subscription that must immediately be torn down.
	if r.URL.Query().Get("probe") == "1" {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no") // disable nginx buffering

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	ch := s.Hub.Subscribe()
	defer s.Hub.Unsubscribe(ch)

	// initial ping to confirm connection
	fmt.Fprintf(w, "data: {\"type\":%q}\n\n", EventConnected)
	flusher.Flush()

	for {
		select {
		case <-r.Context().Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			filtered := s.eventForUser(msg, user)
			if filtered == nil {
				continue
			}
			fmt.Fprintf(w, "data: %s\n\n", filtered)
			flusher.Flush()
		}
	}
}

// eventVisibleTo returns whether the raw JSON event should be delivered
// to user. Admins see everything; regular users see owned/public task events
// and visibility-change notifications, but never worker_updated.
func (s *Server) eventVisibleTo(raw []byte, user *auth.User) bool {
	_, visible := s.eventForUserWithVisibility(raw, user)
	return visible
}

func (s *Server) eventForUser(raw []byte, user *auth.User) []byte {
	filtered, visible := s.eventForUserWithVisibility(raw, user)
	if !visible {
		return nil
	}
	return filtered
}

func (s *Server) eventForUserWithVisibility(raw []byte, user *auth.User) ([]byte, bool) {
	if user.IsAdmin {
		return raw, true
	}
	var ev struct {
		Type    string          `json:"type"`
		Payload json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(raw, &ev); err != nil {
		return nil, false
	}
	minimalUpdate := func(id string) []byte {
		filtered, _ := json.Marshal(map[string]any{"type": EventTaskUpdated, "payload": map[string]string{"id": id}})
		return filtered
	}
	switch ev.Type {
	case EventTaskDeleted:
		var payload struct {
			ID       string `json:"id"`
			Owner    string `json:"owner"`
			IsPublic bool   `json:"is_public"`
		}
		if json.Unmarshal(ev.Payload, &payload) != nil || payload.ID == "" {
			return nil, false
		}
		if user.Owns(payload.Owner) || payload.IsPublic {
			filtered, _ := json.Marshal(map[string]any{"type": ev.Type, "payload": map[string]string{"id": payload.ID}})
			return filtered, true
		}
		return nil, false
	case EventTaskVisibilityChanged:
		var payload struct {
			ID       string `json:"id"`
			IsPublic bool   `json:"is_public"`
			Owner    string `json:"owner"`
		}
		if json.Unmarshal(ev.Payload, &payload) != nil || payload.ID == "" {
			return nil, false
		}
		if !payload.IsPublic {
			if user.Owns(payload.Owner) {
				filtered, _ := json.Marshal(map[string]any{"type": ev.Type, "payload": map[string]any{"id": payload.ID, "is_public": false}})
				return filtered, true
			}
			filtered, _ := json.Marshal(map[string]any{"type": ev.Type, "payload": map[string]bool{"is_public": false}})
			return filtered, true
		}
		filtered, _ := json.Marshal(map[string]any{"type": ev.Type, "payload": payload})
		return filtered, true
	case EventWorkerUpdated, EventWorkerDeleted:
		return nil, false
	case EventTaskUpdated:
		var payload struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(ev.Payload, &payload); err != nil || payload.ID == "" {
			return nil, false
		}
		if task, exists := s.Store.GetTask(payload.ID); exists {
			if taskSupportsPublicVisibility(task) && user.Owns(task.Owner) {
				return raw, true
			}
			return minimalUpdate(payload.ID), taskIsPubliclyVisible(task)
		}
		if _, exists := s.Store.GetDiffManifestTask(payload.ID); exists {
			return nil, false
		}
		return nil, false
	case EventTaskProgress:
		var progress TaskProgressEvent
		if err := json.Unmarshal(ev.Payload, &progress); err != nil || progress.TaskID == "" {
			return nil, false
		}
		t, ok := s.Store.GetTask(progress.TaskID)
		if !ok {
			return nil, false
		}
		if taskSupportsPublicVisibility(t) && user.Owns(t.Owner) {
			return raw, true
		}
		if !taskIsPubliclyVisible(t) {
			return nil, false
		}
		filtered, err := json.Marshal(Event{Type: EventTaskProgress, Payload: progress})
		return filtered, err == nil
	}
	return nil, false
}

// createTaskRequest is the normalized body shared by the four create handlers
// before buildAndCreateTask validates and persists it.
type createTaskRequest struct {
	Name               string   `json:"name"`
	TaskType           string   `json:"task_type,omitempty"`
	SourceFS           string   `json:"source_fs"`
	DestinationFS      string   `json:"destination_fs,omitempty"`
	BWLimit            string   `json:"bw_limit,omitempty"`
	Transfers          int      `json:"transfers,omitempty"`
	Checkers           int      `json:"checkers,omitempty"`
	MultiThreadStreams int      `json:"multi_thread_streams,omitempty"`
	ConflictPolicy     string   `json:"conflict_policy,omitempty"`
	DryRun             bool     `json:"dry_run,omitempty"`
	FeishuNotify       bool     `json:"feishu_notify,omitempty"`
	IsPublic           bool     `json:"is_public,omitempty"`
	Links              bool     `json:"links,omitempty"`
	FilterType         string   `json:"filter_type,omitempty"`
	FilterPaths        []string `json:"filter_paths,omitempty"`
	DirsPerShard       int      `json:"dirs_per_shard,omitempty"`
	FilesPerShard      int      `json:"files_per_shard,omitempty"`
	// CapacitySharding opts a sync file_list task into capacity-aware
	// sharding. Conflicts with an explicit FilesPerShard or with selection
	// modes that do not go through the file-list planner.
	CapacitySharding bool `json:"capacity_sharding,omitempty"`
	// Schedule is a 5-field cron expression for landing/warmup tasks.
	Schedule string `json:"schedule,omitempty"`
	// DelayHours defers task execution by this many hours. Mutually exclusive
	// with Schedule. Maximum 168 hours (7 days).
	DelayHours int `json:"delay_hours,omitempty"`
	// MinAgeDays restricts the copy to files whose mtime is at least this many
	// days old (rclone --min-age). Evaluated dynamically at each dispatch.
	MinAgeDays int `json:"min_age_days,omitempty"`
	// MinAgeDate restricts the copy to files modified before this date.
	// Accepted as an RFC 3339 / date string; stored on the Task.
	MinAgeDate string `json:"min_age_date,omitempty"`
	// Priority is nil when the request omitted it. Creation then falls back to
	// model.DefaultTaskPriority, which is -1 (low) for landing and warmup so
	// bulk background work cannot starve sync tasks. An explicit value,
	// including 0, is honoured.
	Priority *int `json:"priority,omitempty"`
	// MaxShardsPerWorker is a task-level admission cap applied independently
	// on every Worker. Zero leaves the task uncapped.
	MaxShardsPerWorker int `json:"max_shards_per_worker,omitempty"`
	// PinnedWorkers, when non-empty, restricts all shards to these worker IDs.
	PinnedWorkers []string `json:"pinned_workers,omitempty"`
	// ManifestMode declares that paths will be supplied through the follow-up
	// paths-file request. It makes the initial task non-dispatchable, closing
	// the gap between the two HTTP requests.
	ManifestMode bool `json:"manifest_mode,omitempty"`
	// ListFirstCopy asks the source-side Agent to list then produce regular
	// file-list shards. It works for all, file_list and dir_list selections.
	ListFirstCopy bool `json:"list_first_copy,omitempty"`
	// DiffPrecheck is valid only with skip. It is retained separately because a
	// full source/destination diff cannot safely stream before comparison ends.
	DiffPrecheck bool `json:"diff_precheck,omitempty"`
	// ManifestStorageFS is retained as task metadata for older records. New
	// generated artifacts are stored below worker_dir.
	ManifestStorageFS string `json:"manifest_storage_fs,omitempty"`
}

// normalizeInlineFilterPaths applies the same semantics to API clients and
// the UI: whitespace and empty lines are ignored, while duplicate paths are
// removed without changing first-seen order. The limits keep the JSON task
// representation bounded; larger lists belong in the streaming manifest path.
// sourceFilterRoot resolves a task's SourceFS to its real filesystem path
// before extracting the filter root. A named local remote ("mylocal:dataset"
// with root "/mnt/a") must become "/mnt/a/dataset" so that absolute manifest
// lines a user pastes from a shell ("/mnt/a/dataset/sub/file.txt") line up with
// the transfer root. FilterRootFromFS alone would stop at "dataset".
func (s *Server) sourceFilterRoot(sourceFS string) string {
	return rclonemodel.FilterRootFromFS(s.ResolveFs(sourceFS))
}

func normalizeInlineFilterPaths(paths []string, root, sourceFS string) ([]string, error) {
	if len(paths) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(paths))
	out := make([]string, 0, len(paths))
	var totalBytes int
	for _, raw := range paths {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		// Absolute paths (shell-pasted full paths) are relativized against the
		// source transfer root; lines outside the source directory are rejected
		// up front so they never silently fail to match an rclone filter.
		path, inRoot := rclonemodel.RelativizeFilterPath(root, trimmed)
		if !inRoot {
			return nil, fmt.Errorf("filter_paths contains %q which is not under the source directory %q", trimmed, sourceFS)
		}
		if path == "" {
			continue
		}
		if err := validateTransferPath(path); err != nil {
			return nil, fmt.Errorf("filter_paths contains an invalid path: %w", err)
		}
		if _, exists := seen[path]; exists {
			continue
		}
		if len(out) >= maxInlineFilterPathLines {
			return nil, fmt.Errorf("filter_paths exceeds %d unique paths; use a manifest file instead", maxInlineFilterPathLines)
		}
		if totalBytes+len(path) > maxInlineFilterPathBytes {
			return nil, fmt.Errorf("filter_paths exceeds %d bytes; use a manifest file instead", maxInlineFilterPathBytes)
		}
		seen[path] = struct{}{}
		out = append(out, path)
		totalBytes += len(path)
	}
	return out, nil
}

func (s *Server) visibleTasksForUser(user *auth.User) []*model.Task {
	if user.IsAdmin {
		return s.Store.ListTaskSummaries()
	}
	tasks := s.Store.ListTaskSummariesByOwner(user.OwnershipID())
	if user.OwnershipID() != user.Username {
		tasks = appendUniqueTasks(tasks, s.Store.ListTaskSummariesByOwner(user.Username))
	}
	tasks = appendUniqueTasks(tasks, s.Store.ListPublicTaskSummaries())
	filtered := tasks[:0]
	for _, task := range tasks {
		if taskSupportsPublicVisibility(task) {
			filtered = append(filtered, task)
		}
	}
	tasks = filtered
	sort.Slice(tasks, func(first, second int) bool {
		return tasks[first].CreatedAt.After(tasks[second].CreatedAt)
	})
	return tasks
}

func appendUniqueTasks(dst, src []*model.Task) []*model.Task {
	seen := make(map[string]struct{}, len(dst)+len(src))
	for _, task := range dst {
		seen[task.ID] = struct{}{}
	}
	for _, task := range src {
		if _, ok := seen[task.ID]; ok {
			continue
		}
		seen[task.ID] = struct{}{}
		dst = append(dst, task)
	}
	return dst
}

// enrichTaskStats back-fills avg_speed for terminal tasks completed before
// speed was persisted, or when last_run_at was missing at finalize time.
func enrichTaskStats(task *model.Task) {
	if task == nil {
		return
	}
	switch task.Status {
	case model.TaskStatusRunning, model.TaskStatusPending, model.TaskStatusImporting, model.TaskStatusCanceling:
		return
	}
	if task.AvgSpeed > 0 || task.BytesDone <= 0 {
		return
	}
	task.AvgSpeed = scheduler.ComputeTaskAvgSpeed(
		task.BytesDone,
		scheduler.TaskRunStartedAt(task),
		task.UpdatedAt,
	)
}

type filterPathsResponse struct {
	Items []string `json:"items" doc:"One page of filter paths. Entries are relative to the task's source root unless the task stored absolute paths."`
	Total int      `json:"total" doc:"Total number of filter paths, across all pages."`
	Page  int      `json:"page" doc:"Echo of the effective page number after defaulting."`
	Size  int      `json:"size" doc:"Echo of the effective page size after defaulting and capping."`
}

// shareTaskResponse is returned by handleShareTask with the freshly minted
// read-only share token.
type shareTaskResponse struct {
	ShareToken string `json:"share_token" doc:"Read-only share credential. Append it to a task read as ?share=&lt;token&gt; to view the task without an owner account."`
}

// updateTaskRequest is the JSON body accepted by handleUpdateTask.
// Only scheduling controls can be patched post-creation.
type updateTaskRequest struct {
	// Pointer fields distinguish "leave unchanged" (absent) from "set to this
	// value"; an explicit empty string clears a schedule.
	Schedule           *string `json:"schedule,omitempty" doc:"Five-field cron expression (minute hour day-of-month month day-of-week) evaluated in Asia/Shanghai time. Send an empty string to clear the schedule and next_run_at; omit the field to keep the current one."`
	MinAgeDays         *int    `json:"min_age_days,omitempty" doc:"Only copy files newer than this many days. Send 0 to clear the restriction."`
	MinAgeDate         *string `json:"min_age_date,omitempty" doc:"DEPRECATED alternative to min_age_days: RFC3339 timestamp; only files modified before it are copied. Send an empty string to clear it."`
	Priority           *int    `json:"priority,omitempty" doc:"Dispatch priority; higher runs first."`
	Transfers          *int    `json:"transfers,omitempty" doc:"Parallel file transfers per shard (1-64). Applies to shards dispatched after the change; shards already running keep the value they started with. When the task has no explicit checkers, this also changes the derived checker count."`
	MaxShardsPerWorker *int    `json:"max_shards_per_worker,omitempty" doc:"Task-level cap on concurrently active shards per Worker, 0-100000. Send 0 for no task-specific cap. Lowering it does not interrupt already active shards."`
	// CapacitySharding is read-only after creation: shards may already exist, so
	// sending this field is rejected rather than applied to a future run.
	CapacitySharding *bool `json:"capacity_sharding,omitempty" doc:"Read-only after creation. Omit it; sending any value is rejected with 400."`
}

const (
	// maxTaskShardsPerWorker is the hard ceiling for every role.
	maxTaskShardsPerWorker = 100000
	// defaultTaskShardsPerWorker is what a create request resolves to when the
	// field is 0 or omitted.
	//
	// Deliberately not named defaultMaxShardsPerWorker: scheduler's constant of
	// that name is 8 and means the per-Worker global cap, which is a different
	// thing entirely.
	defaultTaskShardsPerWorker = 1
	// defaultUserMaxShardsPerWorker applies when startup does not inject a limit.
	// Taken from the config package so there is one definition.
	defaultUserMaxShardsPerWorker = config.DefaultMaxShardsPerWorkerUserLimit
)

// SetUserMaxShardsPerWorker sets the largest per-task shard limit a non-admin may
// set. Call before serving requests; zero keeps the built-in default.
func (s *Server) SetUserMaxShardsPerWorker(limit int) {
	if limit > 0 {
		s.userMaxShardsPerWorker = limit
	}
}

// maxShardsPerWorkerFor returns the largest per-task shard limit this user may
// set. Always positive; admins get the hard ceiling.
func (s *Server) maxShardsPerWorkerFor(u *auth.User) int {
	if u != nil && u.IsAdmin {
		return maxTaskShardsPerWorker
	}
	if s.userMaxShardsPerWorker > 0 {
		return s.userMaxShardsPerWorker
	}
	return defaultUserMaxShardsPerWorker
}

// resolveCreateMaxShardsPerWorker turns a create request's value into the limit to
// store, applying the default and the caller's role limit.
//
// Zero means "use the default" here rather than "uncapped": a Go client with an
// int field and omitempty cannot send an explicit zero, so treating both the same
// keeps every caller on the same path. PATCH uses *int and does accept an
// explicit zero as uncapped.
func (s *Server) resolveCreateMaxShardsPerWorker(u *auth.User, requested int) (int, error) {
	if requested == 0 {
		return defaultTaskShardsPerWorker, nil
	}
	if requested < 0 {
		return 0, fmt.Errorf("max_shards_per_worker must not be negative")
	}
	maxAllowed := s.maxShardsPerWorkerFor(u)
	if requested > maxAllowed {
		return 0, fmt.Errorf(
			"max_shards_per_worker %d exceeds the maximum of %d for your account; use 1-%d",
			requested, maxAllowed, maxAllowed)
	}
	return requested, nil
}

func (s *Server) handleDeleteTask(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	id := r.PathValue("id")
	task, _, ok := s.loadOwnedTask(w, r, id)
	if !ok {
		return
	}
	// Cancel any in-flight manifest import first so the goroutine does not
	// create new shards after we've cleaned up.
	// Wait for the import goroutine to fully exit before touching DB rows:
	// without this, a concurrent flush() could CreateShard for a task we're
	// about to delete, leaving orphan rows or triggering FK-like errors.
	// The wait must also precede the tombstone: a local import's failure path
	// writes status=failed with a full UpdateTask, which would overwrite
	// deleting and leave a task CleanupDeletingTasks never removes.
	// A sweep restart still in admission only holds a placeholder here;
	// removing it makes the restart's CompareAndSwap registration fail, so it
	// cannot start a split after this wait.
	s.cancelAndWaitManifestImport(id)
	// A cancelled upload's temp file is dropped with the rest of the task's
	// artifacts below; delete it here too so the wait cannot leave it behind if
	// the delete later fails.
	if stalePath, cancelled := s.cancelAndWaitManifestUpload(id); cancelled {
		s.removeManifestTemp(id, stalePath)
	}
	// Mark a tombstone before asking the Agent to stop. This blocks new
	// dispatches and keeps the task/attempt rows available for late durable
	// events. CleanupDeletingTasks removes rows once every shard is terminal.
	if task.Status != model.TaskStatusDeleting {
		task.Status = model.TaskStatusDeleting
		task.LastError = "task deletion is waiting for active Agent attempts"
		task.UpdatedAt = time.Now().UTC()
		if err := s.Store.UpdateTaskStatus(id, task.Status, task.LastError, task.UpdatedAt); err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
	}
	stopped, err := s.Scheduler.StopTask(id, "task deleted")
	if err != nil {
		s.logCtx(ctx).Error("task deletion: stopping active shards failed",
			zap.String("task_id", id),
			logging.Err(err),
		)
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	if stopped > 0 {
		s.logCtx(ctx).Info("task deletion requested",
			zap.Int("stopped", stopped),
		)
	}
	s.Scheduler.CleanupDeletingTasks()
	if _, exists := s.Store.GetTask(id); exists {
		current, _ := s.Store.GetTask(id)
		writeJSON(w, http.StatusAccepted, current)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// shardWorkerOptions returns only the display metadata needed by the Shard
// Worker filter. Keep credentials and the rest of the Worker record out of
// this task-scoped response (including share-token reads).
func (s *Server) shardWorkerOptions(taskID string) []shardWorkerOption {
	ids := s.Store.ListShardWorkersByTask(taskID)
	options := make([]shardWorkerOption, 0, len(ids))
	for _, id := range ids {
		option := shardWorkerOption{ID: id}
		if worker, ok := s.Store.GetWorker(id); ok {
			option.Region = worker.Region
			option.IPAddress = worker.IPAddress
		}
		options = append(options, option)
	}
	return options
}

// shardListResponse 是分片列表的分页响应。
type shardListResponse struct {
	Items   []shardView         `json:"items" doc:"One page of shards. Paths and dirs are omitted because this is a summary view."`
	Total   int                 `json:"total" doc:"Total number of shards matching the filters, across all pages."`
	Page    int                 `json:"page" doc:"Echo of the effective page number after defaulting."`
	Size    int                 `json:"size" doc:"Echo of the effective page size after defaulting and capping."`
	HasLive bool                `json:"has_live" doc:"Whether the task has any shard still in flight. When false the shard set is settled and progress will not change."`
	Workers []shardWorkerOption `json:"workers,omitempty" doc:"Workers that own at least one shard of this task, for building a Worker filter."`
}

type shardWorkerOption struct {
	ID        string `json:"id" doc:"Worker identifier, to pass back in the worker filter."`
	Region    string `json:"region,omitempty" doc:"Worker's scheduling region, when known."`
	IPAddress string `json:"ip_address,omitempty" doc:"Worker's address, when known."`
}

// shardView 在分片基础上附带控制面解析后的完整源端 / 目标端路径（含远端 root
// 前缀），便于前端展示。目标端对洞察任务为空（只 size 单端，无目标）。
type shardView struct {
	*model.Shard
	FullPath     string `json:"full_path,omitempty" doc:"Fully resolved source path: the task's source root joined with path_prefix and the remote's root. Display only; use path_prefix for execution semantics."`
	DestFullPath string `json:"dest_full_path,omitempty" doc:"Fully resolved destination path. Empty for insight tasks, which have no destination."`
}

// shardFullPath 计算分片实际同步的完整源端路径：task 源端 fs + 分片子路径，
// 再经 ResolveFs 拼上远端 root（local / sftp）。
func (s *Server) shardFullPath(task *model.Task, sh *model.Shard) string {
	return s.aliasResolvedDisplay(task.SourceFS, sh.PathPrefix)
}

// shardDestFullPath 计算分片的完整目标端路径。洞察任务无目标端时返回空串。
func (s *Server) shardDestFullPath(task *model.Task, sh *model.Shard) string {
	if task.TaskType == model.TaskTypeInsight {
		return ""
	}
	if task.DestinationFS == "" {
		return ""
	}
	return s.aliasResolvedDisplay(task.DestinationFS, sh.PathPrefix)
}

// joinFsPath 以单个 "/" 连接 fs 与子路径前缀。
func joinFsPath(fs, prefix string) string {
	if prefix == "" {
		return fs
	}
	if fs == "" {
		return prefix
	}
	return strings.TrimRight(fs, "/") + "/" + strings.TrimLeft(prefix, "/")
}

func (s *Server) handleListWorkers(w http.ResponseWriter, r *http.Request) {
	workers := s.Store.ListWorkers()
	items := make([]workerListItem, 0, len(workers))
	now := time.Now().UTC()
	admin := requestIsAdmin(r)
	for _, worker := range workers {
		if !admin {
			worker.Pool = ""
		}
		items = append(items, s.workerView(worker, now))
	}
	writeJSON(w, http.StatusOK, items)
}

func (s *Server) handleGetWorker(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	worker, ok := s.getWorker(r.Context(), id)
	if !ok {
		writeError(w, http.StatusNotFound, fmt.Errorf("worker %s not found", id))
		return
	}
	if !requestIsAdmin(r) {
		worker.Pool = ""
	}
	writeJSON(w, http.StatusOK, s.workerView(worker, time.Now().UTC()))
}

func requestIsAdmin(r *http.Request) bool {
	u, ok := auth.FromContext(r.Context())
	return ok && u.IsAdmin
}

// workerView is the single representation shared by the worker list, the
// worker detail endpoint and worker_updated events, so the UI can write event
// payloads straight into its query cache.
func (s *Server) workerView(worker *model.Worker, now time.Time) workerListItem {
	current, latest := worker.AgentVersion, worker.AvailableAgentVersion
	item := workerListItem{
		UpgradeAvailable: worker.ConnectionState == "connected" && current != "" && latest != "" && current != latest,
		Worker:           worker,
		Warnings:         s.workerMountWarnings(worker),
		ResourceSummary:  s.workerResourceSummary(worker, now),
	}
	if s.Scheduler != nil {
		limit := s.Scheduler.ObservationWorkerLimit(worker)
		item.EffectiveMaxShards = &limit
	}
	return item
}

// workerPublishCoalesce bounds how long a burst of writes to one worker (a
// dispatch storm, heartbeat plus capacity release) is folded into one event.
var workerPublishCoalesce = 200 * time.Millisecond

// PublishWorkerUpdated schedules one worker_updated event per worker per
// coalescing window. The event re-reads the worker when it fires, so it always
// carries the latest persisted revision; a write landing after the read
// schedules a fresh window because the pending mark is cleared first.
func (s *Server) PublishWorkerUpdated(id string) {
	if s.Hub == nil || id == "" {
		return
	}
	s.workerPublishMu.Lock()
	if _, pending := s.workerPublishPending[id]; pending {
		s.workerPublishMu.Unlock()
		return
	}
	if s.workerPublishPending == nil {
		s.workerPublishPending = make(map[string]struct{})
	}
	s.workerPublishPending[id] = struct{}{}
	s.workerPublishMu.Unlock()
	time.AfterFunc(workerPublishCoalesce, func() {
		s.workerPublishMu.Lock()
		delete(s.workerPublishPending, id)
		s.workerPublishMu.Unlock()
		worker, ok := s.Store.GetWorker(id)
		if !ok {
			return
		}
		s.Hub.Publish(EventWorkerUpdated, s.workerView(worker, time.Now().UTC()))
	})
}

// publishWorkerDeleted carries the last revision seen before deletion so the
// UI can reject a coalesced worker_updated that read the row just before it
// was deleted but was delivered after this event.
func (s *Server) publishWorkerDeleted(id string, revision int64) {
	if s.Hub == nil {
		return
	}
	s.Hub.Publish(EventWorkerDeleted, map[string]any{"id": id, "revision": revision})
}

// publishWorkersForRemoteRegions refreshes workers whose mount warnings depend
// on local remotes in the given regions.
func (s *Server) publishWorkersForRemoteRegions(remotes ...*model.Remote) {
	if s.Hub == nil {
		return
	}
	regions := make(map[string]bool)
	for _, remote := range remotes {
		if remote != nil && remote.Type == "local" {
			regions[strings.TrimSpace(remote.Params[dmRegionParamKey])] = true
		}
	}
	if len(regions) == 0 {
		return
	}
	for _, worker := range s.Store.ListWorkers() {
		if worker != nil && regions[strings.TrimSpace(worker.Region)] {
			s.PublishWorkerUpdated(worker.ID)
		}
	}
}

type workerListItem struct {
	UpgradeAvailable bool `json:"upgrade_available"`
	*model.Worker
	EffectiveMaxShards *int                   `json:"effective_max_shards,omitempty"`
	ResourceSummary    *workerResourceSummary `json:"resource_summary,omitempty"`
	Warnings           []string               `json:"warnings,omitempty"`
}

type workerResourceSummary struct {
	ResourceObservationDegradationReason string                         `json:"resource_observation_degradation_reason,omitempty"`
	SampleState                          string                         `json:"sample_state"`
	AvailabilityState                    string                         `json:"availability_state"`
	CoverageState                        string                         `json:"coverage_state"`
	PressureState                        string                         `json:"pressure_state"`
	PressureReasons                      []resourceStore.PressureReason `json:"pressure_reasons,omitempty"`
	PressureRecoveringFrom               string                         `json:"pressure_recovering_from,omitempty"`
	ReceivedAt                           *string                        `json:"received_at,omitempty"`
	SampledAt                            *string                        `json:"sampled_at,omitempty"`
	AgeSeconds                           *float64                       `json:"age_seconds,omitempty"`
	Connected                            bool                           `json:"connected"`
	ResourceSequence                     uint64                         `json:"resource_sequence,omitempty"`
	Environment                          string                         `json:"environment,omitempty"`
	CgroupMode                           string                         `json:"cgroup_mode,omitempty"`
	CPUUsageCores                        *float64                       `json:"cpu_usage_cores,omitempty"`
	RcloneCPUUsageCores                  *float64                       `json:"rclone_cpu_usage_cores,omitempty"`
	CPUCapacityCores                     *float64                       `json:"cpu_capacity_cores,omitempty"`
	CPUUtilizationRatio                  *float64                       `json:"cpu_utilization_ratio,omitempty"`
	CPUThrottledRatio                    *float64                       `json:"cpu_throttled_ratio,omitempty"`
	ServiceCPUUsageCores                 *float64                       `json:"service_cpu_usage_cores,omitempty"`
	ServiceCPUCapacityCores              *float64                       `json:"service_cpu_capacity_cores,omitempty"`
	ServiceCPUUtilizationRatio           *float64                       `json:"service_cpu_utilization_ratio,omitempty"`
	MemoryUtilizationRatio               *float64                       `json:"memory_utilization_ratio,omitempty"`
	HostMemoryUtilizationRatio           *float64                       `json:"host_memory_utilization_ratio,omitempty"`
	DiskBusyRatio                        *float64                       `json:"disk_busy_ratio,omitempty"`
	NetworkUtilizationRatio              *float64                       `json:"network_utilization_ratio,omitempty"`
	FilesystemMaxUsedRatio               *float64                       `json:"filesystem_max_used_ratio,omitempty"`
	FilesystemMinAvailableBytes          *uint64                        `json:"filesystem_min_available_bytes,omitempty"`
	HostLoad1                            *float64                       `json:"host_load1,omitempty"`
	HostLoad5                            *float64                       `json:"host_load5,omitempty"`
	HostLoad15                           *float64                       `json:"host_load15,omitempty"`
	CollectionErrorCount                 int                            `json:"collection_error_count"`
	ResourceErrors                       []workerResourceError          `json:"resource_errors,omitempty"`
	WindowValidDurationSeconds           float64                        `json:"window_valid_duration_seconds"`
}

type workerResourceError struct {
	Domain  string `json:"domain"`
	ScopeID string `json:"scope_id,omitempty"`
	Code    string `json:"code"`
	Message string `json:"message,omitempty"`
}

const maxWorkerResourceErrors = 16

func appendWorkerResourceError(errors *[]workerResourceError, domain, scopeID string, code agentv1.CollectionErrorCode, message string) {
	if len(*errors) >= maxWorkerResourceErrors {
		return
	}
	message = strings.TrimSpace(message)
	if len(message) > 256 {
		message = message[:256]
	}
	*errors = append(*errors, workerResourceError{
		Domain: domain, ScopeID: scopeID, Code: code.String(), Message: message,
	})
}

func collectWorkerResourceErrors(metrics *agentv1.ResourceMetrics) []workerResourceError {
	if metrics == nil {
		return nil
	}
	var result []workerResourceError
	for _, item := range metrics.GetCollectionErrors() {
		if item == nil {
			continue
		}
		appendWorkerResourceError(&result, item.GetDomain().String(), item.GetScopeId(), item.GetCode(), item.GetMessage())
	}
	appendStatus := func(domain, scopeID string, status *agentv1.CollectionStatus) {
		if status == nil || status.GetState() != agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE {
			return
		}
		appendWorkerResourceError(&result, domain, scopeID, status.GetErrorCode(), status.GetErrorMessage())
	}
	for _, scope := range []*agentv1.ResourceScopeMetrics{metrics.GetHost(), metrics.GetServiceCgroup(), metrics.GetRcloneProcess()} {
		if scope == nil {
			continue
		}
		scopeID := scope.GetScopeId()
		appendStatus("RESOURCE_DOMAIN_CPU", scopeID, scope.GetCpuStatus())
		appendStatus("RESOURCE_DOMAIN_MEMORY", scopeID, scope.GetMemoryStatus())
		appendStatus("RESOURCE_DOMAIN_PROCESS", scopeID, scope.GetProcessStatus())
	}
	for _, item := range metrics.GetFilesystems() {
		if item != nil {
			appendStatus("RESOURCE_DOMAIN_FILESYSTEM", item.GetPath(), item.GetStatus())
		}
	}
	for _, item := range metrics.GetBlockDevices() {
		if item != nil {
			appendStatus("RESOURCE_DOMAIN_BLOCK_DEVICE", item.GetDeviceId(), item.GetStatus())
		}
	}
	for _, item := range metrics.GetNetworkInterfaces() {
		if item != nil {
			appendStatus("RESOURCE_DOMAIN_NETWORK", item.GetInterfaceId(), item.GetStatus())
		}
	}
	if hostLoad := metrics.GetHostLoad(); hostLoad != nil {
		appendStatus("HOST_LOAD", "host", hostLoad.GetStatus())
	}
	return result
}

func (s *Server) workerResourceSummary(worker *model.Worker, now time.Time) *workerResourceSummary {
	if worker == nil || s.ResourceStore == nil {
		return nil
	}
	summary := &workerResourceSummary{SampleState: string(resourceStore.SampleMissing), AvailabilityState: string(resourceStore.AvailabilityUnavailable), CoverageState: string(resourceStore.CoverageInsufficient), PressureState: string(resourceStore.PressureUnknown), Connected: worker.ConnectionState == "connected"}
	view, ok := s.ResourceStore.GetWorkerView(worker.ID, now)
	if !ok {
		if !containsCapability(worker.AgentCapabilities, "resource_metrics_v2") {
			summary.ResourceObservationDegradationReason = "resource_metrics_v2_not_negotiated"
		}
		return summary
	}
	if !view.NegotiatedResourceMetricsV2 {
		summary.ResourceObservationDegradationReason = view.DegradationReason
	}
	summary.Connected = view.Connected
	summary.SampleState = string(view.SampleState)
	summary.AvailabilityState = string(view.AvailabilityState)
	summary.CoverageState = string(view.CoverageState)
	summary.PressureState = string(view.PressureState)
	summary.PressureReasons = view.PressureReasons
	summary.PressureRecoveringFrom = string(view.RecoveringFrom)
	summary.CPUUsageCores = view.CPUUsageCores
	summary.RcloneCPUUsageCores = view.RcloneCPUUsageCores
	summary.CPUCapacityCores = view.CPUCapacityCores
	summary.CPUUtilizationRatio = view.CPUUtilizationRatio
	summary.CPUThrottledRatio = view.CPUThrottledRatio
	summary.ServiceCPUUsageCores = view.ServiceCPUUsageCores
	summary.ServiceCPUCapacityCores = view.ServiceCPUCapacityCores
	summary.ServiceCPUUtilizationRatio = view.ServiceCPUUtilizationRatio
	summary.MemoryUtilizationRatio = view.MemoryUtilizationRatio
	summary.HostMemoryUtilizationRatio = view.HostMemoryUtilizationRatio
	summary.DiskBusyRatio = view.DiskBusyRatio
	summary.NetworkUtilizationRatio = view.NetworkUtilizationRatio
	summary.FilesystemMaxUsedRatio = view.FilesystemMaxUsedRatio
	summary.FilesystemMinAvailableBytes = view.FilesystemMinAvailableBytes
	if view.Latest != nil && view.Latest.GetHostLoad() != nil {
		hostLoad := view.Latest.GetHostLoad()
		if hostLoad.Load1 != nil {
			value := hostLoad.GetLoad1()
			summary.HostLoad1 = &value
		}
		if hostLoad.Load5 != nil {
			value := hostLoad.GetLoad5()
			summary.HostLoad5 = &value
		}
		if hostLoad.Load15 != nil {
			value := hostLoad.GetLoad15()
			summary.HostLoad15 = &value
		}
	}
	summary.CollectionErrorCount = view.CollectionErrorCount
	summary.ResourceErrors = collectWorkerResourceErrors(view.Latest)
	summary.WindowValidDurationSeconds = view.WindowValidDurationSeconds
	if view.ReceivedAt.IsZero() {
		return summary
	}
	received := view.ReceivedAt.UTC().Format(time.RFC3339Nano)
	summary.ReceivedAt = &received
	age := now.Sub(view.ReceivedAt).Seconds()
	summary.AgeSeconds = &age
	if view.Latest != nil && view.Latest.GetSampledAt() != nil {
		sampled := view.Latest.GetSampledAt().AsTime().UTC().Format(time.RFC3339Nano)
		summary.SampledAt = &sampled
		summary.ResourceSequence = view.LastSequence
		summary.Environment = view.Latest.GetEnvironment().String()
		summary.CgroupMode = view.Latest.GetCgroupMode().String()
	}
	return summary
}

func containsCapability(capabilities []string, wanted string) bool {
	for _, capability := range capabilities {
		if capability == wanted {
			return true
		}
	}
	return false
}

func (s *Server) handleWorkerResources(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	worker, ok := s.getWorker(r.Context(), id)
	if !ok {
		writeError(w, http.StatusNotFound, fmt.Errorf("worker %s not found", id))
		return
	}
	summary := s.workerResourceSummary(worker, time.Now().UTC())
	response := struct {
		Summary                *workerResourceSummary                         `json:"resource_summary"`
		Snapshot               interface{}                                    `json:"snapshot,omitempty"`
		BlockDeviceBusyRatios  map[string]float64                             `json:"block_device_busy_ratios,omitempty"`
		BlockDeviceRates       map[string]resourceStore.BlockDeviceRate       `json:"block_device_rates,omitempty"`
		NetworkInterfaceRates  map[string]resourceStore.NetworkInterfaceRate  `json:"network_interface_rates,omitempty"`
		NetworkPacketLossRates map[string]resourceStore.NetworkPacketLossRate `json:"network_packet_loss_rates,omitempty"`
	}{Summary: summary}
	if s.ResourceStore != nil {
		if view, found := s.ResourceStore.GetWorkerView(id, time.Now().UTC()); found {
			response.Snapshot = view.Latest
			response.BlockDeviceBusyRatios = view.BlockDeviceBusyRatios
			response.BlockDeviceRates = view.BlockDeviceRates
			response.NetworkInterfaceRates = view.NetworkInterfaceRates
			response.NetworkPacketLossRates = view.NetworkPacketLossRates
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, response)
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	s.metrics.ServeHTTP(w, r)
}

func (s *Server) workerMountWarnings(worker *model.Worker) []string {
	if worker == nil {
		return nil
	}
	if worker.ConnectionState != "connected" {
		return nil
	}
	region := strings.TrimSpace(worker.Region)
	// Mount warnings only make sense when the worker's region defines local
	// remotes to verify against. A region without any local remote (e.g. only
	// S3/SFTP remotes configured) has no mount baseline, so a pending check or
	// a stale check error is noise rather than an actionable warning — the
	// connection-time probe still runs and keeps the snapshot fresh for when
	// a local remote appears later.
	remotes := s.Store.ListRemotes()
	hasLocalMountBaseline := false
	for _, remote := range remotes {
		if remote.Type != "local" {
			continue
		}
		if strings.TrimSpace(remote.Params[dmRegionParamKey]) != region {
			continue
		}
		if len(nonEmptyRemoteMountPoints(remote.MountPoints)) > 0 {
			hasLocalMountBaseline = true
			break
		}
	}
	if !hasLocalMountBaseline {
		return nil
	}
	if worker.LocalMountCheckedAt == nil {
		return []string{"挂载状态未确认（连接后等待 Agent 查询结果）"}
	}
	var warnings []string
	checkFailed := strings.TrimSpace(worker.LocalMountCheckError) != ""
	snapshotExpired := time.Since(*worker.LocalMountCheckedAt) > model.MountSnapshotMaxAge
	var staleRemotes []string
	for _, remote := range remotes {
		if remote.Type != "local" {
			continue
		}
		if strings.TrimSpace(remote.Params[dmRegionParamKey]) != region {
			continue
		}
		// The snapshot only proves "not mounted" when it is trustworthy for
		// this remote: a successful probe taken after the remote's latest
		// update and within its max age. A failed, expired, or stale
		// snapshot leaves the state unknown for it, never a confirmed
		// absence.
		if checkFailed || snapshotExpired {
			continue
		}
		if remote.UpdatedAt.After(*worker.LocalMountCheckedAt) {
			staleRemotes = append(staleRemotes, remote.Name)
			continue
		}
		for _, mountPoint := range nonEmptyRemoteMountPoints(remote.MountPoints) {
			if !model.ContainsLocalMount(worker.LocalMountPoints, mountPoint) {
				warnings = append(warnings, fmt.Sprintf("未挂载本地远端 %s 的挂载点：%s", remote.Name, mountPoint))
			}
		}
	}
	if checkFailed {
		warnings = append(warnings, fmt.Sprintf("挂载状态未确认（%s）", worker.LocalMountCheckError))
	} else if snapshotExpired {
		warnings = append(warnings, fmt.Sprintf("挂载快照已过期（超过 %s 未刷新），等待重新探测", model.MountSnapshotMaxAge))
	} else if len(staleRemotes) > 0 {
		warnings = append(warnings, fmt.Sprintf("挂载快照早于本地远端最近更新（%s），等待重新探测后确认", strings.Join(staleRemotes, "、")))
	}
	return warnings
}

// validatePinnedLocalRemoteAccess rejects the split when the task is pinned
// and fs is a named local remote that the pinned workers cannot reliably
// reach. The mount snapshot is an async probe result, so its freshness
// decides how a missing mount point is interpreted: an uncollected snapshot
// or a failed last check leaves the state unknown (503, retry after the next
// successful refresh), while a confirmed missing mount point is a permanent
// conflict (409). Returns false and writes the error when validation fails.
func (s *Server) validatePinnedLocalRemoteAccess(w http.ResponseWriter, task *model.Task, fs string) bool {
	colon := strings.IndexByte(fs, ':')
	if colon <= 0 || len(task.PinnedWorkers) == 0 {
		return true
	}
	remote, ok := s.Store.GetRemoteByName(fs[:colon])
	// A filesystem remote with SFTP enabled is reachable over its own rclone sftp
	// backend from any worker, so a pin never fails on mount/region grounds.
	// Only a pure local remote (no network path) constrains the pinned worker.
	if !ok || remote.Type != "local" || remote.FileSystemSFTPEnabled() {
		return true
	}
	remoteRegion := strings.TrimSpace(remote.Params[dmRegionParamKey])
	mounts := nonEmptyRemoteMountPoints(remote.MountPoints)
	for _, id := range task.PinnedWorkers {
		wk, ok := s.Store.GetWorker(id)
		if !ok {
			writeError(w, http.StatusConflict, fmt.Errorf("pinned worker %s does not exist", id))
			return false
		}
		if strings.TrimSpace(wk.Region) != remoteRegion {
			// A selected Worker may access the local endpoint through a
			// same-region SFTP equivalent. Keep the pin valid in that case;
			// the copy planner will use the network endpoint on this Worker.
			localPath := remote.ResolveTaskPath(fs[colon+1:])
			if _, _, mapped := s.sftpRemoteCoveringPath(localPath, remoteRegion); mapped {
				continue
			}
			writeError(w, http.StatusConflict, fmt.Errorf("pinned worker %s is not in region %q of local remote %s", id, remoteRegion, remote.Name))
			return false
		}
		if wk.LocalMountCheckedAt == nil {
			writeError(w, http.StatusServiceUnavailable, fmt.Errorf("pinned worker %s has no mount check yet; retry after the agent reports its mount points", id))
			return false
		}
		if strings.TrimSpace(wk.LocalMountCheckError) != "" {
			writeError(w, http.StatusServiceUnavailable, fmt.Errorf("pinned worker %s mount state unconfirmed (%s); retry after a successful mount check", id, wk.LocalMountCheckError))
			return false
		}
		if remote.UpdatedAt.After(*wk.LocalMountCheckedAt) {
			writeError(w, http.StatusServiceUnavailable, fmt.Errorf("pinned worker %s mount snapshot predates the latest update of local remote %s; retry after the agent re-reports its mount points", id, remote.Name))
			return false
		}
		if time.Since(*wk.LocalMountCheckedAt) > model.MountSnapshotMaxAge {
			writeError(w, http.StatusServiceUnavailable, fmt.Errorf("pinned worker %s mount snapshot expired (older than %s); retry after the agent re-reports its mount points", id, model.MountSnapshotMaxAge))
			return false
		}
		for _, mp := range mounts {
			if wk.ConfirmedMissingMount(mp) {
				writeError(w, http.StatusConflict, fmt.Errorf("pinned worker %s does not mount %s of local remote %s", id, mp, remote.Name))
				return false
			}
		}
	}
	return true
}

// handleShardProgress returns the latest durable Agent progress persisted on
// the Shard. The Server never reaches into rclone for live state.
func (s *Server) handleShardProgress(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	shard, ok := s.getShard(r.Context(), id)
	if !ok {
		writeError(w, http.StatusNotFound, fmt.Errorf("shard %s not found", id))
		return
	}
	if _, _, _, ok := s.loadTaskForRead(w, r, shard.TaskID); !ok {
		return
	}
	writeJSON(w, http.StatusOK, &rclonemodel.Progress{
		BytesDone: shard.BytesDone, Transfers: shard.FilesDone, Speed: shard.AvgSpeed,
	})
}

// handleBatchShardProgress returns persisted progress for visible active
// shards. Agent assignments do not expose their rclone Job ID to the Server.
func (s *Server) handleBatchShardProgress(w http.ResponseWriter, r *http.Request) {
	user, ok := requireUser(w, r)
	if !ok {
		return
	}
	var body struct {
		IDs []string `json:"ids"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid JSON: %w", err))
		return
	}
	if len(body.IDs) == 0 {
		writeJSON(w, http.StatusOK, map[string]any{"items": map[string]*rclonemodel.Progress{}})
		return
	}
	if len(body.IDs) > 100 {
		writeError(w, http.StatusBadRequest, fmt.Errorf("too many ids (max 100)"))
		return
	}

	items := make(map[string]*rclonemodel.Progress, len(body.IDs))
	taskOK := make(map[string]bool)
	for _, id := range body.IDs {
		shard, ok := s.getShard(r.Context(), id)
		if !ok {
			continue
		}
		if !shard.Status.IsActive() {
			continue
		}
		allowed, seen := taskOK[shard.TaskID]
		if !seen {
			task, ok := s.getTask(r.Context(), shard.TaskID)
			allowed = ok && (user.IsAdmin || (taskSupportsPublicVisibility(task) && user.Owns(task.Owner)) || taskIsPubliclyVisible(task))
			taskOK[shard.TaskID] = allowed
		}
		if !allowed {
			continue
		}
		items[shard.ID] = &rclonemodel.Progress{BytesDone: shard.BytesDone, Transfers: shard.FilesDone, Speed: shard.AvgSpeed}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

// handleRetryShard resets a failed shard back to pending so the scheduler
// picks it up again. Only failed shards can be retried; other statuses are
// rejected with 409.
//
// Deliberate trade-off: retrying a shard does NOT re-validate the parent
// landing task's destination remote (allowed_users / mount point). A creator
// who was allowed to create the task is trusted to retry its shards; this path
// checks shard:Retry plus the parent task type's Create action and ownership.
// Only the explicit full re-run endpoint (POST /api/tasks/{id}/scan) performs
// validateRemoteFS again. Do not add an allowed_users check here without
// revisiting that product decision.
func (s *Server) handleRetryShard(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if _, ok := requireUser(w, r); !ok {
		return
	}
	id := r.PathValue("id")
	shard, ok := s.getShard(r.Context(), id)
	if !ok {
		writeError(w, http.StatusNotFound, fmt.Errorf("shard %s not found", id))
		return
	}
	parentTask, user, ok := s.loadOwnedTask(w, r, shard.TaskID)
	if !ok {
		return
	}
	// Retrying a shard re-runs work created for the parent task, so the route's
	// dataflux_shard:Retry is not sufficient on its own: a non-admin must also
	// hold the parent task type's Create action on that task (landing ->
	// dataflux_landing:Create, sync -> dataflux_task:Create, ...). Admins
	// bypass this check. Without an injected authorizer (bare test servers) the
	// owner check above remains the only gate.
	if s.AuthorizeShardRetry != nil {
		allowed, err := s.AuthorizeShardRetry(r.Context(), r, user, parentTask)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, fmt.Errorf("authorization service unavailable"))
			return
		}
		if !allowed {
			writeError(w, http.StatusForbidden, fmt.Errorf("forbidden: retrying a shard requires the parent task's Create permission"))
			return
		}
	}
	if shard.Status != model.ShardStatusFailed && shard.Status != model.ShardStatusInterrupted {
		writeError(w, http.StatusConflict, fmt.Errorf("shard %s is %s, only failed or interrupted shards can be retried", id, shard.Status))
		return
	}
	// A canceled (or mid-cancel canceling) task never dispatches new work, so a
	// re-queued shard would be flipped straight back to failed by drainPending.
	// Reject the retry up front instead of churning the shard through pending.
	owningTask, taskOK := s.getTask(r.Context(), shard.TaskID)
	if taskOK && (owningTask.Status == model.TaskStatusCanceled || owningTask.Status == model.TaskStatusCanceling || owningTask.Status == model.TaskStatusDeleting) {
		writeError(w, http.StatusConflict, fmt.Errorf("task %s is %s, its shards cannot be retried", shard.TaskID, owningTask.Status))
		return
	}
	// A reverted scan manifest has no usable shard plan: its retained parts
	// are exactly what this endpoint used to resurrect into a partial copy.
	// Only a rescan may rebuild it.
	if taskOK && scanManifestReverted(owningTask) {
		writeError(w, http.StatusConflict, fmt.Errorf("task %s scan manifest failed; run the task again to rebuild it", shard.TaskID))
		return
	}
	retried, err := s.Store.RetryTaskShards(r.Context(), shard.TaskID, id, time.Now())
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, store.ErrTaskRetryConflict) {
			status = http.StatusConflict
		} else if errors.Is(err, store.ErrTaskNotFound) || errors.Is(err, store.ErrShardNotFound) {
			status = http.StatusNotFound
		}
		writeError(w, status, err)
		return
	}
	s.publishTaskUpdated(retried.Task)
	// This handler can run on any replica; the shard is now pending but only the
	// primary dispatches. RequestDispatch wakes it locally and via Redis so it is
	// placed promptly instead of on the primary's safety-net tick.
	s.Scheduler.RequestDispatch()
	s.logCtx(ctx).Info("shard manually retried", zap.String("task_id", shard.TaskID))
	writeJSON(w, http.StatusOK, retried.Shard)
}

// handleSetWorkerScheduling toggles whether a worker is eligible for new
// shard dispatches. A scheduling-disabled Worker remains connected and its
// in-flight attempts continue, but the scheduler assigns it no new work.
func (s *Server) handleSetWorkerScheduling(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	id := r.PathValue("id")
	worker, ok := s.getWorker(r.Context(), id)
	if !ok {
		writeError(w, http.StatusNotFound, fmt.Errorf("worker %s not found", id))
		return
	}
	var req struct {
		Disabled           *bool   `json:"disabled"`
		SchedulingDisabled *bool   `json:"scheduling_disabled"`
		MaxShards          *int    `json:"max_shards"`
		Region             *string `json:"region"`
		Pool               *string `json:"pool"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid JSON body: %w", err))
		return
	}
	// Accept both the legacy field name ("disabled", used by the vanilla
	// frontend) and the React frontend's first version ("scheduling_disabled")
	// so a mismatched build can never silently no-op the operator switch.
	disabled := req.Disabled
	if disabled == nil {
		disabled = req.SchedulingDisabled
	}

	if disabled != nil {
		worker.SchedulingDisabled = *disabled
		if *disabled {
			worker.SchedulingState = "disabled"
			worker.SchedulingReason = "operator_disabled"
		} else {
			// Clear the operator-disabled marker and re-enable scheduling.
			// The scheduling field expresses the operator's switch only;
			// connection/health state are tracked separately and the
			// scheduler's three-state filter (connected + enabled + healthy)
			// already prevents dispatching to unhealthy workers.
			if worker.SchedulingReason == "operator_disabled" {
				worker.SchedulingReason = ""
			}
			worker.SchedulingState = "enabled"
		}
	}
	if req.MaxShards != nil {
		worker.MaxShards = *req.MaxShards
		s.logCtx(ctx).Info("worker max shards set",
			zap.String("worker_id", id),
			zap.String("rc_addr", worker.RCAddr),
			zap.Int("max_shards", *req.MaxShards),
		)
	}
	if req.Region != nil {
		region := strings.TrimSpace(*req.Region)
		if !s.regionExists(region) {
			writeError(w, http.StatusBadRequest, fmt.Errorf("区域 %q 不存在，请先在区域管理中创建", region))
			return
		}
		worker.Region = region
		s.logCtx(ctx).Info("worker region set",
			zap.String("worker_id", id),
			zap.String("rc_addr", worker.RCAddr),
			zap.String("region", worker.Region),
		)
	}
	var pool string
	if req.Pool != nil {
		pool = strings.ToLower(strings.TrimSpace(*req.Pool))
		if pool == "" {
			pool = model.DefaultPool
		}
		if !s.poolExists(pool) {
			writeError(w, http.StatusBadRequest, fmt.Errorf("资源池 %q 不存在，请先在资源池管理中创建", pool))
			return
		}
	}

	poolChanged := pool != "" && pool != model.WorkerPoolOf(worker)
	if !poolChanged {
		pool = ""
	}
	if err := s.Store.UpdateWorkerScheduling(ctx, worker, disabled, pool); err != nil {
		switch {
		case errors.Is(err, store.ErrPoolNotFound):
			writeError(w, http.StatusConflict, errPoolDeleted)
		case errors.Is(err, store.ErrRcloneUpgradeInProgress):
			writeError(w, http.StatusConflict, err)
		default:
			writeError(w, http.StatusInternalServerError, err)
		}
		return
	}
	if disabled != nil {
		s.logCtx(ctx).Info("worker scheduling state changed",
			zap.String("worker_id", id),
			zap.String("rc_addr", worker.RCAddr),
			zap.String("status", worker.SchedulingState),
		)
	}
	if poolChanged {
		worker.Pool = pool
		s.logCtx(ctx).Info("worker pool set", zap.String("worker_id", id), zap.String("pool", pool))
		s.requestPoolDispatch()
	}

	s.PublishWorkerUpdated(worker.ID)
	if req.Region != nil {
		s.enqueueWorkerMountRefresh(worker)
	}
	writeJSON(w, http.StatusOK, s.workerView(worker, time.Now().UTC()))
}

// handleDeleteWorker removes an offline worker registration. A connected Agent
// can register the same Worker ID again when it reconnects.
func (s *Server) handleDeleteWorker(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	id := r.PathValue("id")
	worker, ok := s.getWorker(r.Context(), id)
	if !ok {
		writeError(w, http.StatusNotFound, fmt.Errorf("worker %s not found", id))
		return
	}
	if worker.Status != model.WorkerStatusOffline {
		writeError(w, http.StatusConflict, fmt.Errorf("worker %s is online; only offline workers can be deleted", id))
		return
	}
	if err := s.Store.DeleteWorker(id); err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	if s.ResourceStore != nil {
		s.ResourceStore.Delete(id)
	}
	s.logCtx(ctx).Info("worker registration deleted",
		zap.String("worker_id", worker.ID),
		zap.String("rc_addr", worker.RCAddr),
	)
	s.publishWorkerDeleted(worker.ID, worker.Revision)
	w.WriteHeader(http.StatusNoContent)
}

// manifest sharding limits/defaults for handleUploadPathsFile.
const (
	// defaultDirsPerShardManifest is the dir_list batch size used when the
	// task does not set DirsPerShard. Much larger than doScanDirList's default
	// of 1 because a manifest is an explicit bulk list, not an auto-derived
	// top-level listing.
	defaultDirsPerShardManifest = 1000
	// defaultMaxAgentInlineBatchBytes keeps StartCopy commands comfortably
	// below the 4 MiB gRPC envelope limit. A manifest's requested
	// FilesPerShard is still honored when it is smaller than this byte budget.
	defaultMaxAgentInlineBatchBytes = 1 << 20
	// maxManifestUploadBytes caps local manifest uploads so a single request
	// cannot exhaust the control plane's temp disk. The frontend mirrors this
	// limit, but this remains the authoritative backend boundary.
	maxManifestUploadBytes = 10 << 30
)

// handleUploadPathsFile ingests a (potentially very large: hundreds of
// thousands to tens of millions of lines) manifest of paths — one file or
// directory path per line — and turns it directly into Shard rows, skipping
// diff/baseline. It streams the manifest line by line so the full list is
// never held in memory nor stored in Task.FilterPaths.
//
// Two input modes are supported:
//   - Local upload: a multipart "file" field.
//   - Remote path: a "source_fs" form field naming a complete rclone path the
//     workers can reach (e.g. "myremote:bucket/dir/manifest.txt"); the control
//     plane asks a same-region Agent to split it in place and receives only
//     shard metadata.
//
// The "list_type" form field selects "file_list" (each line an exact file path
// → Shard.Paths) or "dir_list" (each line a directory prefix → Shard.Dirs);
// it defaults to "dir_list" for backward compatibility. An optional "region"
// field constrains worker selection for the remote-path mode.
//
// Paths are interpreted relative to the task's source remote root, matching the
// existing textarea/filter_paths convention. Lines that carry the source root
// prefix verbatim (absolute local paths, or a "remote:path" duplicate of the
// source fs) are NOT stripped here — they are relativized against srcFs at
// dispatch time by the Worker Agent (rclone filters match paths relative to
// the transfer root; a full absolute path would never match).
//
// The handler returns 202 Accepted immediately after the file is fully received
// so that slow manifests (millions of lines, many DB writes) do not hit proxy
// timeouts. The actual shard-creation runs in a background goroutine that is
// registered in Server.manifestImports; a concurrent DELETE or Stop cancels it.
// beginManifestImport starts a new import run for a manifest-mode task.
//
// Replacing an import (uploading again while the task is still importing) must
// start a new observation execution, but the task never leaves the active
// states, so the database trigger sees importing -> importing and would keep
// the previous execution id: the new import would inherit the abandoned one's
// started_at and no-progress checkpoint. The trigger cannot tell that intent
// apart from a plain active-state write, so express it here: close the
// abandoned import as 'canceled' (that is what happened to it) and then let the
// caller's transition back to 'importing' rotate the execution id through the
// trigger's terminal -> active branch. The extra execution row is real history,
// not noise.
//
// Call this only once the request is certain to start an import, after every
// admission check: failing here would otherwise overwrite a task whose import
// never began.
//
// replaced must come from the in-flight import registry, not from
// task.Status: a manifest task is created already in 'importing' (see the
// create handler), so the status alone cannot tell "an import is running" from
// "this task is waiting for its first upload". Keying on the status recorded a
// phantom canceled execution, tens of milliseconds long, before the very first
// import of every manifest task.
func (s *Server) beginManifestImport(task *model.Task, replaced bool) (int64, error) {
	if replaced {
		if err := s.Store.UpdateTaskStatus(task.ID, model.TaskStatusCanceled, "manifest import replaced by a new upload", time.Now()); err != nil {
			return 0, fmt.Errorf("close previous manifest import: %w", err)
		}
	}
	return s.Store.BeginTaskProgressEpoch(task.ID, task.UpdatedAt)
}

// rejectManifestUpload records on an importing task why an upload attempt
// cannot start an import, then returns the error to the client. A manifest
// task is created already in 'importing', so an attempt rejected without this
// leaves the task silently waiting for an import that never began. A later
// successful upload revives the task with a fresh listing state.
func (s *Server) rejectManifestUpload(ctx context.Context, w http.ResponseWriter, task *model.Task, status int, err error) {
	s.logCtx(ctx).Error("upload paths: rejected upload",
		logging.Err(err),
	)
	s.failRejectedUpload(ctx, task, err)
	writeError(w, status, err)
}

// failRejectedUpload records why an upload attempt could not start an import,
// unless another producer is already registered for the same task. That import
// is still running and owns the task state: failing it here stops it
// mid-flight — the local import refuses further shards and its commit, and the
// remote split drops later shard events without cancelling the Agent. The
// failure belongs to this attempt, not to the task, in that case.
//
// Local imports, remote splits, list-first and diff-precheck producers all
// register in manifestImports for their whole lifetime, so this one check
// covers every path. The first upload of a task has no registration, which is
// exactly when the failure must be recorded.
func (s *Server) failRejectedUpload(ctx context.Context, task *model.Task, err error) {
	// A restart placeholder counts as a live owner too: the task is being
	// rebuilt by the sweep, and a rejected upload attempt must not fail it.
	// The error is still returned to the caller that made the attempt.
	if s.hasManifestImport(task.ID) {
		s.logCtx(ctx).Warn("upload paths: attempt rejected while another import is running; import left untouched",
			logging.Err(err),
		)
		return
	}
	s.failManifestImportAt(task, err)
}

func (s *Server) handleUploadPathsFile(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	task, user, ok := s.loadOwnedTask(w, r, r.PathValue("id"))
	if !ok {
		return
	}
	if !task.ManifestMode {
		writeError(w, http.StatusConflict, fmt.Errorf("task was not created in manifest mode"))
		return
	}
	activeShards, err := s.Store.ListActiveShardsByTask(task.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Errorf("check task active shards: %w", err))
		return
	}
	if len(activeShards) > 0 {
		writeError(w, http.StatusConflict, fmt.Errorf("task has active shards, stop the task first"))
		return
	}

	if r.ContentLength > maxManifestUploadBytes {
		s.rejectManifestUpload(ctx, w, task, http.StatusRequestEntityTooLarge,
			fmt.Errorf("manifest file is too large: %d bytes exceeds %d bytes", r.ContentLength, maxManifestUploadBytes))
		return
	}
	// Stream the form: field values before the file part, then the file part
	// straight into its single on-disk copy. ParseMultipartForm is avoided
	// because it would spool large parts into os.TempDir() first.
	var uploadSelection *listWorkerSelection
	form, status, err := s.readPathsFileForm(r, task.ID, func(listType, sourceFS string) (int, error) {
		// A remote manifest wins over any file part; nothing here applies.
		if sourceFS != "" {
			return 0, nil
		}
		// The field part precedes the file, so these task-level rejections can
		// run before the body is transferred. The same checks below still guard
		// non-multipart requests.
		if task.ListFirstCopy || task.DiffPrecheck {
			return http.StatusBadRequest, fmt.Errorf("list_first_copy large selections must be read from a remote manifest; local uploads cannot be consumed by the source Agent")
		}
		if listType == string(model.FilterFileList) {
			if task.Links {
				return http.StatusBadRequest, fmt.Errorf("file_list does not support links; use all or dir_list")
			}
			if task.MinAgeDays > 0 || task.MinAgeDate != nil {
				return http.StatusBadRequest, fmt.Errorf("file_list does not support min_age; use all or dir_list")
			}
		}
		selection, selErr := s.selectUploadedManifestWorker(task)
		if selErr != nil {
			return http.StatusServiceUnavailable, selErr
		}
		uploadSelection = selection
		return 0, nil
	})
	if err != nil {
		s.logCtx(ctx).Error("upload paths: read form failed",
			logging.Err(err),
		)
		// The body could not be read, so no import can start for this attempt.
		// Record the failure on the task (it is still importing) instead of
		// leaving it silently waiting for an upload that already failed. A
		// later successful upload revives it. A re-upload that arrives while
		// the first one is still producing must not fail that import.
		s.failRejectedUpload(ctx, task, err)
		writeError(w, status, err)
		return
	}
	tmp := form.tmp
	discardUpload := func() {
		if tmp != nil {
			tmp.Close()
			// TODO: remove the temp file; kept for now, see keepManifestUploadTemp.
			// os.Remove(tmp.Name())
			keepManifestUploadTemp(s.log(), ctx, task.ID, tmp.Name(), "upload unused")
			tmp = nil
		}
	}

	listType := model.FilterDirList
	if form.listType == string(model.FilterFileList) {
		listType = model.FilterFileList
	}
	// The manifest type is known now, so reject an incompatible upload here
	// instead of storing a task state that creation and PATCH both reject.
	if task.CapacitySharding && listType != model.FilterFileList {
		discardUpload()
		s.rejectManifestUpload(ctx, w, task, http.StatusBadRequest,
			fmt.Errorf("capacity_sharding requires a file_list manifest, got %s", listType))
		return
	}
	// An uploaded file_list is copied with --files-from-raw (KnownFiles). That
	// cannot express --min-age and cannot select --links virtual entries; if
	// allowed, the Agent would silently fall back to IncludeRule and the
	// 2N-rule incident returns. Creation validates the declared type; this
	// validates the type the upload actually carries, which can differ.
	if listType == model.FilterFileList {
		if task.Links {
			discardUpload()
			s.rejectManifestUpload(ctx, w, task, http.StatusBadRequest,
				fmt.Errorf("file_list does not support links; use all or dir_list"))
			return
		}
		if task.MinAgeDays > 0 || task.MinAgeDate != nil {
			discardUpload()
			s.rejectManifestUpload(ctx, w, task, http.StatusBadRequest,
				fmt.Errorf("file_list does not support min_age; use all or dir_list"))
			return
		}
	}
	sourceFS := form.sourceFS
	if sourceFS != "" {
		// 入口替换：source_fs 以 alias 形态引用清单来源时转换为真实形态，
		// 访问控制、挂载点校验与后续 remote split 都作用在真实形态上。
		sourceFS = s.aliasFSIn(sourceFS)
		// 远端清单来源同时受访问控制与挂载点约束：调用方不能把清单来源指向
		// 其无权使用的远端，也不能指向该远端挂载点之外的路径——否则工作节点
		// 会按用户给的路径把任意宿主机文件当成清单读入。
		if aerr := s.validateRemoteFS(user, sourceFS); aerr != nil {
			discardUpload()
			s.rejectManifestUpload(ctx, w, task, aerr.status, aerr)
			return
		}
		// A remote manifest wins; any file part sent alongside it is unused.
		discardUpload()
	} else if tmp == nil {
		s.rejectManifestUpload(ctx, w, task, http.StatusBadRequest,
			fmt.Errorf("provide either a 'file' upload or a 'source_fs' path"))
		return
	}
	// A request that is going to be refused must be refused before the
	// in-flight import is cancelled below: otherwise the 400 also stops (and
	// fails) an import that is still legitimately producing shards.
	if sourceFS == "" && (task.ListFirstCopy || task.DiffPrecheck) {
		discardUpload()
		s.rejectManifestUpload(ctx, w, task, http.StatusBadRequest,
			fmt.Errorf("list_first_copy large selections must be read from a remote manifest; local uploads cannot be consumed by the source Agent"))
		return
	}
	// Cancel any previous in-flight import before starting a new remote or
	// local split, so only one producer can create shards for this task. Record
	// whether one was actually running first: the registry entry is deleted
	// here, and a manifest task sits in 'importing' from creation, so the task
	// status cannot answer this afterwards.
	replacingImport := s.hasManifestImport(task.ID)
	s.cancelAndWaitManifestImport(task.ID)
	// The cancelled attempt's copy is unreachable from here on: whichever
	// branch below runs replaces or clears the task's archive state.
	if stalePath, cancelled := s.cancelAndWaitManifestUpload(task.ID); cancelled {
		s.removeManifestTemp(task.ID, stalePath)
	}
	if task.ListFirstCopy || task.DiffPrecheck {
		oldObjectKey := task.ManifestObjectKey
		task.ManifestSource = sourceFS
		task.ListFirstType = listType
		task.ManifestFileName = ""
		task.ManifestLines = 0
		task.ManifestShards = 0
		// Switching to a remote manifest retires the local upload's archive
		// deliberately, even if the remote split below fails (see
		// resetManifestArchive).
		resetManifestArchive(task)
		task.Status = model.TaskStatusImporting
		task.UpdatedAt = time.Now()
		// A concurrent upload request can register after the entry cancellation
		// above; stop it again before this attempt retires the local archive,
		// otherwise it could publish a stale archive state afterwards.
		// clearManifestDownload below only knows the temp path in the DB, which
		// this attempt may have overwritten already, so drop the one it reports.
		if stalePath, cancelled := s.cancelAndWaitManifestUpload(task.ID); cancelled {
			s.discardManifestUploadTemp(task.ID, stalePath)
		}
		s.clearManifestDownload(task.ID, oldObjectKey)
		var err error
		if task.DiffPrecheck {
			err = s.queueDiffPrecheck(ctx, task, replacingImport)
		} else {
			err = s.queueListFirstManifest(ctx, task, sourceFS, replacingImport)
		}
		if err != nil {
			if errors.Is(err, errTaskStopped) || errors.Is(err, errManifestImportBusy) {
				writeError(w, http.StatusConflict, err)
				return
			}
			s.rejectManifestUpload(ctx, w, task, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]any{"task_id": task.ID, "status": "importing", "mode": "list_first_copy"})
		return
	}
	if sourceFS != "" {
		oldObjectKey := task.ManifestObjectKey
		// Switching to a remote manifest retires the local upload's archive
		// deliberately, even if the remote split below fails (see
		// resetManifestArchive).
		resetManifestArchive(task)
		if stalePath, cancelled := s.cancelAndWaitManifestUpload(task.ID); cancelled {
			s.discardManifestUploadTemp(task.ID, stalePath)
		}
		s.clearManifestDownload(task.ID, oldObjectKey)
		s.handleRemoteManifestSplit(ctx, w, task, sourceFS, listType, form.region, replacingImport, "")
		return
	}

	// Local upload: the request body is already fully on disk, so the
	// background import reads that single copy and removes it when done.
	if uploadSelection == nil {
		discardUpload()
		s.rejectManifestUpload(ctx, w, task, http.StatusServiceUnavailable,
			fmt.Errorf("uploaded manifest requires a Split Worker that supports uploaded manifest splits"))
		return
	}
	if _, serr := tmp.Seek(0, io.SeekStart); serr != nil {
		discardUpload()
		s.rejectManifestUpload(ctx, w, task, http.StatusInternalServerError, fmt.Errorf("seek manifest upload: %w", serr))
		return
	}
	var reader io.ReadCloser = tmp
	tmpPath := tmp.Name()
	uploadFileName := form.fileName

	// Register the in-flight import BEFORE parking the task in 'pending'. The
	// pending dispatcher skips tasks present in manifestImports; registering
	// first closes the window where a dispatcher tick between UpdateTask and
	// Store could grab the task and run a conflicting dir_list scan.
	// done is closed when the goroutine exits so cancelAndWaitManifestImport
	// can block until it is safe to delete the task's DB rows.
	// Detach from request cancellation but keep the request-scoped log fields
	// (request_id) so the whole upload correlates with its HTTP request.
	ctx, cancel := context.WithCancel(logging.WithLogContext(context.WithoutCancel(r.Context()), logging.LogContext{TaskID: task.ID}))
	done := make(chan struct{})

	// Persist the importing barrier so neither a Server restart nor the shard
	// dispatcher can expose a partially generated manifest.
	// Record the manifest provenance now; line/shard counts are filled in once
	// the import goroutine finishes streaming shards.
	task.FilterType = listType
	task.FilterPaths = nil
	task.ManifestMode = true
	task.ManifestSource = sourceFS
	// Every upload attempt owns an immutable version so a superseded producer
	// cannot commit over its replacement (CommitTaskManifest fences on it).
	task.ManifestVersion = newID("manifest")
	// The scheduler resolves the producer by ID for same-region reads and
	// cross-region staging; a stale value would point at the previous splitter.
	task.ManifestProducerWorkerID = uploadSelection.Worker.ID
	task.ManifestFileName = uploadFileName
	task.ManifestLines = 0
	task.ManifestShards = 0
	// A retry of a task whose earlier upload failed starts a fresh listing:
	// clear the recorded failure and the stale commit state, otherwise the UI
	// shows the old error until the new manifest commits.
	task.ManifestState = model.ManifestStateListing
	task.ManifestProducedShards = 0
	task.ManifestCommitMarker = ""
	task.LastError = ""
	task.Status = model.TaskStatusImporting
	task.UpdatedAt = time.Now()
	entry := &manifestImportEntry{cancel: cancel, done: done, local: true, tmpPath: tmpPath}
	// Lets Stop/Delete stop the Agent-side split along with this import.
	entry.workerIDs = []string{uploadSelection.Worker.ID}
	entry.operationID = agentcontract.ManifestOperationID(task.ID, task.ManifestVersion)
	s.manifestImports.Store(task.ID, entry)
	epoch, err := s.beginManifestImport(task, replacingImport)
	if err != nil {
		s.manifestImports.CompareAndDelete(task.ID, entry)
		cancel()
		reader.Close()
		os.Remove(tmpPath)
		s.rejectManifestUpload(ctx, w, task, http.StatusInternalServerError, err)
		return
	}
	task.ProgressEpoch = epoch
	if err := s.Store.UpdateTask(task); err != nil {
		s.manifestImports.CompareAndDelete(task.ID, entry)
		cancel()
		reader.Close()
		// TODO: remove the temp file; kept for now, see keepManifestUploadTemp.
		// os.Remove(tmpPath)
		keepManifestUploadTemp(s.log(), ctx, task.ID, tmpPath, "update task failed")
		s.rejectManifestUpload(ctx, w, task, http.StatusInternalServerError, err)
		return
	}
	s.publishTaskUpdated(task)

	// archiveStarted tells the import goroutine whether an upload attempt owns
	// tmpPath. Until one does, the import is the copy's last reader, so the file
	// may only be removed after the import exits (see cleanupManifestTemp).
	archiveStarted := false
	if s.ManifestStore != nil {
		if info, statErr := tmp.Stat(); statErr == nil {
			stalePath, _ := s.cancelAndWaitManifestUpload(task.ID)
			if err := s.setManifestDownloadState(task.ID, model.ManifestDownloadUploading,
				task.ManifestObjectKey, tmpPath, ""); err == nil {
				// The replaced attempt's copy is unreferenced from the moment the
				// row above points at tmpPath; nothing else will delete it.
				s.removeManifestTemp(task.ID, stalePath)
				// The archive upload must own its descriptor: the import
				// goroutine closes tmp when it finishes reading, which can
				// happen while the upload is still in flight. Sharing tmp
				// would fail the upload with "file already closed".
				uploadFile, openErr := os.Open(tmpPath)
				if openErr != nil {
					s.logCtx(ctx).Error("manifest download: open upload temp failed",
						zap.String("path", tmpPath),
						logging.Err(openErr),
					)
					// The temp file cannot back an archive attempt, so drop the
					// column now. The file itself stays until the import exits,
					// which still reads the open copy it holds.
					_ = s.setManifestDownloadState(task.ID, model.ManifestDownloadFailed,
						task.ManifestObjectKey, "", "清单文件归档不可用，请重新上传清单")
				} else {
					// Only an attempt that really installed itself owns the copy.
					// A failed key generation or a stuck previous attempt reports
					// false, and then the import still has to read it.
					archiveStarted = s.startManifestUpload(task, uploadFile, info.Size(), tmpPath, func() { _ = uploadFile.Close() })
				}
			} else {
				// No archive attempt will start, so the import is this copy's last
				// reader; archiveStarted stays false and cleanupManifestTemp
				// removes it once the import exits.
				s.logCtx(ctx).Error("manifest download: persist uploading state failed",
					logging.Err(err),
				)
				// The replaced attempt's copy is orphaned too: the failed write
				// left the row describing the old uploading state, and this
				// attempt will never remove it.
				if stalePath != "" && stalePath != tmpPath {
					s.logCtx(ctx).Warn("manifest download: dropped replaced temp after a failed uploading-state write",
						zap.String("path", stalePath),
					)
					s.removeManifestTemp(task.ID, stalePath)
				}
			}
		} else {
			// Without a size no upload can start; the import still removes the
			// copy when it exits.
			s.logCtx(ctx).Error("manifest download: stat upload temp failed",
				logging.Err(statErr),
			)
		}
	}

	// Respond immediately — the client no longer needs to wait for shards.
	writeJSON(w, http.StatusAccepted, map[string]any{
		"task_id": task.ID,
		"status":  "importing",
	})

	s.logCtx(ctx).Info("upload paths: launching import goroutine",
		zap.String("manifest", uploadFileName),
		zap.String("temp", tmpPath),
	)
	go func() {
		defer close(done)
		defer cancel()
		defer s.manifestImports.CompareAndDelete(task.ID, entry)
		defer s.cleanupManifestTemp(context.WithoutCancel(ctx), task.ID, tmpPath, archiveStarted, "import finished")
		defer reader.Close()

		s.logCtx(ctx).Info("upload paths: starting manifest import")
		info, statErr := tmp.Stat()
		if statErr != nil {
			s.failManifestImportIfCurrent(task.ID, task.ManifestVersion, fmt.Errorf("stat manifest upload: %w", statErr))
			return
		}
		shardCount, lineCount, err := s.importUploadedManifest(ctx, task, tmp, info.Size(), uploadSelection, listType)
		if err != nil {
			if errors.Is(err, errManifestImportSuperseded) {
				s.logCtx(ctx).Warn("upload paths: manifest import completed after state changed; leaving current status")
				return
			}
			// Context cancelled means DELETE/Stop arrived — don't overwrite task status.
			if errors.Is(err, context.Canceled) {
				s.logCtx(ctx).Warn("upload paths: import cancelled",
					zap.Int("lines", lineCount),
					zap.Int("shards", shardCount),
				)
				return
			}
			s.logCtx(ctx).Error("upload paths: import failed",
				logging.Err(err),
			)
			go s.cancelManifestOperationWorkers(entry.operationID, "uploaded manifest split failed", uploadSelection.Worker.ID)
			if cur, ok := s.Store.GetTask(task.ID); ok {
				// A newer upload owns the task now; this attempt's error must
				// not fail its replacement.
				if cur.ManifestVersion != task.ManifestVersion {
					s.logCtx(ctx).Warn("upload paths: import failed after manifest version took over; leaving the task alone",
						zap.String("manifest_version", cur.ManifestVersion),
					)
					return
				}
				cur.Status = model.TaskStatusFailed
				cur.LastError = err.Error()
				cur.UpdatedAt = time.Now()
				_ = s.Store.UpdateTask(cur)
				s.publishTaskUpdated(cur)
			}
			return
		}
		select {
		case <-ctx.Done():
			s.logCtx(ctx).Warn("upload paths: import cancelled",
				zap.Int("lines", lineCount),
				zap.Int("shards", shardCount),
			)
			return
		default:
		}
		// importUploadedManifest already reconciled and committed the manifest.
		s.logCtx(ctx).Info("upload paths: manifest import completed",
			zap.String("list_type", string(listType)),
			zap.Int("lines", lineCount),
			zap.Int("shards", shardCount),
		)
	}()
}

// pathsFileForm is a streamed paths-file request. tmp, when non-nil, is the
// only on-disk copy of the uploaded manifest and is owned by the caller.
type pathsFileForm struct {
	listType string
	sourceFS string
	// region is the optional "region" form field, read only for remote-manifest
	// uploads (source_fs). It limits which region's Worker performs the split;
	// when the source remote has a dm_region, it must match that value.
	//
	// TODO: delete this field and its form handling. It is no longer documented
	// in OpenAPI, and the source remote's dm_region already decides the region
	// for every supported case.
	region   string
	fileName string
	tmp      *os.File
}

// maxPathsFileFieldBytes bounds each non-file form field.
const maxPathsFileFieldBytes = 64 << 10

// readPathsFileForm reads the paths-file request without ParseMultipartForm,
// whose file spooling would write a second copy into os.TempDir(). Field
// values must precede the file part (FormData preserves append order), so the
// file is streamed directly into its single upload-temp-dir copy.
// beforeFile, when set, runs as soon as a file part is seen but before its body
// is read, so an upload that cannot be handed to any Agent (or is rejected for
// task-level reasons) fails without transferring gigabytes. A zero status means
// 503.
func (s *Server) readPathsFileForm(r *http.Request, taskID string, beforeFile func(listType, sourceFS string) (int, error)) (pathsFileForm, int, error) {
	var form pathsFileForm
	mr, err := r.MultipartReader()
	if errors.Is(err, http.ErrNotMultipart) {
		// urlencoded remote-manifest requests carry no file part.
		if perr := r.ParseForm(); perr != nil {
			return form, http.StatusBadRequest, fmt.Errorf("parse form: %w", perr)
		}
		form.listType = r.FormValue("list_type")
		form.sourceFS = strings.TrimSpace(r.FormValue("source_fs"))
		form.region = strings.TrimSpace(r.FormValue("region"))
		return form, 0, nil
	}
	if err != nil {
		return form, http.StatusBadRequest, fmt.Errorf("parse form: %w", err)
	}
	fail := func(status int, err error) (pathsFileForm, int, error) {
		if form.tmp != nil {
			form.tmp.Close()
			// TODO: remove the temp file; kept for now, see keepManifestUploadTemp.
			// os.Remove(form.tmp.Name())
			keepManifestUploadTemp(s.log(), r.Context(), taskID, form.tmp.Name(), fmt.Sprintf("read form failed: %v", err))
			form.tmp = nil
		}
		return form, status, err
	}
	for {
		part, perr := mr.NextPart()
		if perr == io.EOF {
			break
		}
		if perr != nil {
			return fail(http.StatusBadRequest, fmt.Errorf("read form: %w", perr))
		}
		name := part.FormName()
		if name == "file" {
			if form.tmp != nil {
				part.Close()
				return fail(http.StatusBadRequest, fmt.Errorf("only one 'file' part is allowed"))
			}
			if beforeFile != nil {
				status, err := beforeFile(form.listType, form.sourceFS)
				if err != nil {
					if status == 0 {
						status = http.StatusServiceUnavailable
					}
					// Do not Close the part: multipart.Close drains the rest of
					// the body, which is exactly the gigabyte upload this gate
					// exists to avoid reading.
					return fail(status, err)
				}
			}
			form.fileName = part.FileName()
			tmp, cerr := s.createManifestUpload(taskID)
			if cerr != nil {
				part.Close()
				return fail(http.StatusInternalServerError, fmt.Errorf("create manifest upload: %w", cerr))
			}
			form.tmp = tmp
			// Copy at most maxManifestUploadBytes+1 so a chunked upload that did
			// not advertise Content-Length still cannot exceed the limit.
			written, werr := io.Copy(tmp, io.LimitReader(part, maxManifestUploadBytes+1))
			part.Close()
			if werr != nil {
				return fail(http.StatusBadRequest, fmt.Errorf("read upload: %w", werr))
			}
			if written > maxManifestUploadBytes {
				return fail(http.StatusRequestEntityTooLarge, fmt.Errorf("manifest file is too large: exceeds %d bytes", maxManifestUploadBytes))
			}
			continue
		}
		value, verr := io.ReadAll(io.LimitReader(part, maxPathsFileFieldBytes+1))
		part.Close()
		if verr != nil {
			return fail(http.StatusBadRequest, fmt.Errorf("read form field %q: %w", name, verr))
		}
		if len(value) > maxPathsFileFieldBytes {
			return fail(http.StatusBadRequest, fmt.Errorf("form field %q exceeds %d bytes", name, maxPathsFileFieldBytes))
		}
		switch name {
		case "list_type":
			form.listType = string(value)
		case "source_fs":
			form.sourceFS = strings.TrimSpace(string(value))
		case "region":
			// Legacy caller-selected region for source_fs. See pathsFileForm.region
			// (TODO: delete).
			form.region = strings.TrimSpace(string(value))
		}
	}
	return form, 0, nil
}

// handleRemoteManifestSplit delegates a remote large-manifest split to one
// same-region Agent. Generated shards stay below the shared worker_dir; only
// shard metadata crosses the control plane.
//
// region limits which region's Worker performs the split. An empty value uses
// the source remote's dm_region; a non-empty value must match it when the
// remote has one. TODO: delete this parameter together with the "region" form
// field (see pathsFileForm.region).
func (s *Server) handleRemoteManifestSplit(ctx context.Context, w http.ResponseWriter, task *model.Task, sourceFS string, listType model.FilterType, region string, replacingImport bool, claimedVersion string) {
	if task != nil && task.Status == model.TaskStatusImporting {
		w = &manifestSplitResponse{server: s, taskID: task.ID, delegate: w}
	}
	s.handleManifestSplitOnWorker(ctx, w, task, sourceFS, listType, region, "", replacingImport, claimedVersion)
}

func (s *Server) handleManifestSplitOnWorker(ctx context.Context, w http.ResponseWriter, task *model.Task, sourceFS string, listType model.FilterType, region, workerID string, replacingImport bool, claimedVersion string) {
	s.logCtx(ctx).Info("manifest split: starting remote manifest split",
		zap.String("task_id", task.ID),
		zap.String("source_fs", sourceFS),
		zap.String("region", region),
		zap.String("worker_id", workerID),
	)
	// A bare path can only be split on (and read from) the single worker that
	// owns it. When more than one worker is pinned, the split files would be
	// invisible to the others, so reject the request instead of guessing.
	if workerID == "" && strings.IndexByte(sourceFS, ':') <= 0 && len(task.PinnedWorkers) > 1 {
		writeError(w, http.StatusConflict, fmt.Errorf("bare-path manifest %q is only visible to the worker that owns it; pinned workers %v cannot all read the split files", sourceFS, task.PinnedWorkers))
		return
	}
	// Data endpoints still need valid mounts. The candidate TXT is a separate
	// transportable object and must not constrain every copy Worker's mounts.
	if !s.validatePinnedLocalRemoteAccess(w, task, task.SourceFS) || !s.validatePinnedLocalRemoteAccess(w, task, task.DestinationFS) {
		return
	}
	// Region manifest roots are read once per import. Workers in a region that
	// configures one must advertise manifest_dir_v1 so they honour manifest_dir;
	// selection skips older Agents instead of failing on the first pick.
	manifestDirs, dirsErr := s.Store.ListRegionManifestDirs()
	if dirsErr != nil {
		writeError(w, http.StatusServiceUnavailable, fmt.Errorf("load region manifest_dir: %w", dirsErr))
		return
	}
	acceptManifestSplitWorker := func(worker *model.Worker) bool {
		return strings.TrimSpace(manifestDirs[worker.Region]) == "" ||
			workerHasCapability(worker, agentcontract.ManifestDirCapability)
	}
	// For local remotes, try to find a same-region worker first. If one
	// exists, skip the SFTP conversion entirely and share the manifest via the
	// local path directly — the same exemption that inventoryInput applies.
	// Only fall back to SFTP conversion when no same-region worker is available.
	var (
		transportSource string
		fs              string
		manifestPath    string
	)
	var selection *listWorkerSelection
	if workerID != "" {
		worker, ok := s.Store.GetWorker(workerID)
		if !ok {
			writeError(w, http.StatusServiceUnavailable, fmt.Errorf("manifest processor Worker %s is unavailable", workerID))
			return
		}
		selection = &listWorkerSelection{Client: s.clientForWorker(worker), Worker: worker, Region: worker.Region, FS: sourceFS}
		// Resolve manifest path for the explicitly-specified worker.
		if localPath, ok := s.manifestLocalReadForWorker(sourceFS, worker); ok {
			// Same region: share via local path, no SFTP conversion needed.
			fs, manifestPath = "", localPath
			s.logCtx(ctx).Info("manifest split: using local path",
				zap.String("task_id", task.ID),
				zap.String("worker_id", worker.ID),
				zap.String("path", localPath),
				zap.String("region", worker.Region),
				zap.String("transport", "local"),
			)
		} else {
			var err error
			transportSource, err = s.manifestTransportSpec(ctx, sourceFS)
			if err != nil {
				writeError(w, http.StatusBadRequest, err)
				return
			}
			fs, manifestPath = splitDiffManifestFSPath(transportSource)
		}
	} else {
		localPath, localRegion, isLocal := s.localManifestPath(sourceFS)
		sameRegionSelected := false
		if isLocal && localRegion != "" {
			// Strictly same-region: the local path is unreadable on any other
			// Worker, so a cross-region pick must fall through to SFTP instead.
			if sel, err := s.schedulableClientForFSFiltered(sourceFS, localRegion, true, acceptManifestSplitWorker, task.PinnedWorkers...); err == nil {
				selection = sel
				fs, manifestPath = "", localPath
				sameRegionSelected = true
				s.logCtx(ctx).Info("manifest split: using local path",
					zap.String("task_id", task.ID),
					zap.String("worker_id", sel.Worker.ID),
					zap.String("path", localPath),
					zap.String("region", localRegion),
					zap.String("transport", "local"),
				)
			}
		}
		if !sameRegionSelected {
			// No same-region worker available: require SFTP conversion so the
			// manifest is reachable across regions.
			if isLocal && localRegion != "" {
				s.logCtx(ctx).Info("manifest split: no worker in the manifest region; using SFTP transport",
					zap.String("task_id", task.ID),
					zap.String("manifest_region", localRegion),
					zap.String("transport", "sftp"),
				)
			}
			var err error
			transportSource, err = s.manifestTransportSpec(ctx, sourceFS)
			if err != nil {
				if isLocal {
					writeError(w, http.StatusBadRequest, fmt.Errorf(
						"%w; no same-region worker available in %q and no SFTP mapping configured",
						err, localRegion))
				} else {
					writeError(w, http.StatusBadRequest, err)
				}
				return
			}
			var selErr error
			// A bare manifest path carries no region and the task is pinned to
			// the split Worker. Prefer a Worker in a region the transfer plans
			// can use so the pick is not random across regions; fall back to the
			// any-region pick only when none of those regions has a Worker, and
			// let the pin check below report the conflict.
			var preferredRegions []string
			if region == "" && len(task.PinnedWorkers) == 0 && s.Scheduler != nil && strings.IndexByte(sourceFS, ':') <= 0 {
				preferredRegions = s.Scheduler.TransferPlanRegions(task)
			}
			for _, preferredRegion := range preferredRegions {
				selection, selErr = s.schedulableClientForFSFiltered(transportSource, preferredRegion, false, acceptManifestSplitWorker, task.PinnedWorkers...)
				if selErr == nil {
					s.logCtx(ctx).Info("manifest split: bare manifest split prefers plan region",
						zap.String("task_id", task.ID),
						zap.String("region", preferredRegion),
						zap.String("worker_id", selection.Worker.ID),
					)
					break
				}
			}
			if len(preferredRegions) == 0 || selErr != nil {
				selection, selErr = s.schedulableClientForFSFiltered(transportSource, region, false, acceptManifestSplitWorker, task.PinnedWorkers...)
			}
			transportColon := strings.IndexByte(transportSource, ':')
			transportRemote, transportIsSFTP := "", false
			if transportColon > 0 {
				transportRemote = transportSource[:transportColon]
				if remote, found := s.Store.GetRemoteByName(transportRemote); found {
					transportIsSFTP = remote.FileSystemSFTPEnabled()
				}
			}
			if selErr != nil && len(task.PinnedWorkers) > 0 && transportIsSFTP {
				// A pinned copy Worker may be outside the local source region. If
				// that path has an SFTP equivalent, let the selected Worker read
				// the manifest through SFTP; the pin still applies to copy shards.
				selection, selErr = s.schedulableClientForFSFiltered(transportSource, region, false, acceptManifestSplitWorker)
				if selErr == nil {
					s.logCtx(ctx).Info("manifest split: pinned worker reads manifest through SFTP",
						zap.String("task_id", task.ID),
						zap.String("worker_id", selection.Worker.ID),
						zap.String("source", transportSource),
						zap.Strings("copy_pin", task.PinnedWorkers),
						zap.String("transport", "sftp"),
					)
				}
			}
			if selErr != nil {
				s.logCtx(ctx).Error("manifest split: failed to select agent for remote manifest",
					zap.String("task_id", task.ID),
					logging.Err(selErr),
				)
				writeError(w, http.StatusServiceUnavailable, fmt.Errorf("select Agent for remote manifest: %w", selErr))
				return
			}
			fs, manifestPath = splitDiffManifestFSPath(transportSource)
		}
	}
	if len(selection.Worker.AgentCapabilities) > 0 && !workerHasCapability(selection.Worker, "split_manifest") {
		writeError(w, http.StatusServiceUnavailable, fmt.Errorf("selected Agent %s does not support remote manifest splitting", selection.Worker.ID))
		return
	}
	outputDir := strings.TrimSpace(manifestDirs[selection.Worker.Region])
	if outputDir != "" &&
		!workerHasCapability(selection.Worker, agentcontract.ManifestDirCapability) {
		writeError(w, http.StatusServiceUnavailable, fmt.Errorf(
			"selected Agent %s does not support the region manifest_dir; upgrade dataflux-agent", selection.Worker.ID))
		return
	}
	mw, ok := selection.Client.(manifestWorker)
	if !ok {
		writeError(w, http.StatusServiceUnavailable, fmt.Errorf("selected Agent does not support remote manifest splitting"))
		return
	}
	if manifestPath == "" {
		writeError(w, http.StatusBadRequest, fmt.Errorf("remote manifest path %q is invalid", sourceFS))
		return
	}
	// User-provided bare paths belong to one Worker. Internal processor outputs
	// use the explicit worker ID without restricting the task's copy Workers.
	if workerID == "" && strings.IndexByte(sourceFS, ':') <= 0 {
		task.PinnedWorkers = []string{selection.Worker.ID}
		// A bare path carries no region, so the split Worker can come from any
		// region. If no transfer plan can run there, pinning the task to it
		// would leave every shard waiting; fail the import instead of
		// persisting an unusable pin.
		if s.Scheduler != nil && !s.Scheduler.TaskPinnableToTransferPlans(task) {
			msg := fmt.Sprintf("manifest split worker %s (region %s) cannot execute the task's transfer plans",
				selection.Worker.ID, selection.Worker.Region)
			if regions := s.Scheduler.TransferPlanRegions(task); len(regions) > 0 {
				msg += fmt.Sprintf("; they require %s", strings.Join(regions, " or "))
			}
			err := fmt.Errorf("%s", msg)
			s.failManifestImport(task.ID, err)
			writeError(w, http.StatusConflict, err)
			return
		}
	}
	// Do not reuse an artifact namespace when a user retries a split. This also
	// gives every streamed shard event an immutable producer version. The
	// dispatcher sweep already advanced the version in its restart claim, so it
	// must reuse that version rather than minting a third one.
	version := claimedVersion
	if version == "" {
		version = newID("manifest")
	}
	entriesPerShard := task.FilesPerShard
	if listType == model.FilterDirList {
		entriesPerShard = task.DirsPerShard
	}
	if entriesPerShard <= 0 {
		if listType == model.FilterDirList {
			entriesPerShard = defaultDirsPerShardManifest
		} else {
			entriesPerShard = defaultFilesPerShard
		}
	}
	if claimedVersion != "" {
		// The claim only advanced the version. Worker selection can take long
		// enough for a replacing upload or a Stop to take the task, so fence the
		// destructive admission on the claimed version: a superseded restart
		// must not clear the new owner's shards or state.
		deleted, err := s.Store.DeleteShardsIfManifestVersion(task.ID, claimedVersion)
		if err != nil {
			s.logCtx(ctx).Error("manifest split: restart admission delete shards failed",
				zap.String("task_id", task.ID),
				logging.Err(err),
			)
			return
		}
		if !deleted {
			s.logCtx(ctx).Warn("manifest split: restart claim superseded before admission; not restarting",
				zap.String("task_id", task.ID),
				zap.String("manifest_version", claimedVersion),
			)
			return
		}
	} else if err := s.Store.DeleteShardsByTask(task.ID); err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Errorf("clear old manifest shards: %w", err))
		return
	}
	task.FilterType = listType
	task.FilterPaths = nil
	task.ManifestMode = true
	task.ManifestSource = sourceFS
	task.ManifestFileName = ""
	task.ManifestLines = 0
	task.ManifestShards = 0
	task.ManifestProducedShards = 0
	task.ManifestVersion = version
	task.ManifestState = model.ManifestStateListing
	task.ManifestCommitMarker = ""
	task.ManifestProducerWorkerID = selection.Worker.ID
	task.Status = model.TaskStatusImporting
	task.LastError = ""
	task.UpdatedAt = time.Now()
	epoch, err := s.beginManifestImport(task, replacingImport)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	task.ProgressEpoch = epoch
	// Deliberately no logging.WithLogContext here: the split/scan chain logs
	// task_id explicitly, and adding TaskID to this context would duplicate it.
	ctx, cancel := context.WithTimeout(context.Background(), manifestBuildBudget)
	done := make(chan struct{})
	// Register the in-process execution before persisting the remote source;
	// the durable importing status remains the cross-restart dispatch barrier.
	operationID := agentcontract.ManifestOperationID(task.ID, version)
	entry := &manifestImportEntry{cancel: cancel, done: done, workerIDs: []string{selection.Worker.ID}, operationID: operationID}
	if claimedVersion != "" {
		// A Stop or an upload may have removed the restart placeholder while
		// this goroutine was selecting a worker. Registering with a plain
		// Store would install a split that their cancelAndWait cannot see, so
		// swap only our own placeholder; anything else aborts the restart.
		current, loaded := s.manifestImports.Load(task.ID)
		placeholder, isPlaceholder := current.(*manifestImportEntry)
		if !loaded || !isPlaceholder || placeholder.claimVersion != claimedVersion ||
			!s.manifestImports.CompareAndSwap(task.ID, placeholder, entry) {
			s.logCtx(ctx).Warn("manifest split: restart claim no longer owns the manifest registry; not starting split",
				zap.String("task_id", task.ID),
				zap.String("manifest_version", claimedVersion),
			)
			close(done)
			cancel()
			return
		}
	} else {
		s.manifestImports.Store(task.ID, entry)
	}
	if claimedVersion != "" {
		written, err := s.Store.UpdateTaskIfManifestVersion(task, claimedVersion)
		if err != nil {
			s.logCtx(ctx).Error("manifest split: persist restart claim failed",
				zap.String("task_id", task.ID),
				logging.Err(err),
			)
			close(done)
			s.manifestImports.CompareAndDelete(task.ID, entry)
			cancel()
			return
		}
		if !written {
			s.logCtx(ctx).Warn("manifest split: restart claim superseded before persist; not starting split",
				zap.String("task_id", task.ID),
				zap.String("manifest_version", claimedVersion),
			)
			close(done)
			s.manifestImports.CompareAndDelete(task.ID, entry)
			cancel()
			return
		}
	} else if err := s.Store.UpdateTask(task); err != nil {
		close(done)
		s.manifestImports.CompareAndDelete(task.ID, entry)
		cancel()
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	s.publishTaskUpdated(task)
	writeJSON(w, http.StatusAccepted, map[string]any{"task_id": task.ID, "status": "importing", "worker_id": selection.Worker.ID})
	go func() {
		defer close(done)
		defer cancel()
		defer s.manifestImports.CompareAndDelete(task.ID, entry)
		localPath := s.selectionLocalPath(ctx, fs, manifestPath, selection.Worker)
		splitRequest, planRequested := s.buildManifestSplitRequest(ctx, task, selection, fs, manifestPath, localPath, listType, version, entriesPerShard, outputDir)
		splitStarted := time.Now()
		result, splitErr := mw.SplitManifest(ctx, splitRequest)
		if planRequested && splitErr == nil {
			s.logRemoteSplitPlan(ctx, task, selection.Worker.ID, result, splitStarted)
		}
		if splitErr != nil {
			// Context cancelled means Stop/DELETE arrived — don't overwrite task status.
			if errors.Is(splitErr, context.Canceled) {
				s.logCtx(ctx).Warn("manifest split: remote split cancelled",
					zap.String("task_id", task.ID),
					zap.String("worker_id", selection.Worker.ID),
				)
				return
			}
			s.logCtx(ctx).Error("manifest split: remote split failed",
				zap.String("task_id", task.ID),
				zap.String("worker_id", selection.Worker.ID),
				logging.Err(splitErr),
			)
			s.failManifestImportIfCurrent(task.ID, version, splitErr)
			go s.cancelManifestOperationWorkers(operationID, "manifest split failed", selection.Worker.ID)
			return
		}
		if result == nil || len(result.GetShards()) == 0 || result.GetCommitMarker() == "" {
			s.logCtx(ctx).Error("manifest split: remote split returned no shards", zap.String("task_id", task.ID))
			s.failManifestImportIfCurrent(task.ID, version, errors.New("remote manifest split returned no shards"))
			return
		}
		// Shards were already created incrementally via HandleManifestShardWritten
		// streaming events. We only need to finalize the task metadata and promote
		// to running. Verify that the expected number of shards exists.
		if err := s.reconcileManifestShards(task.ID, version, result.GetShards()); err != nil {
			s.failManifestImportIfCurrent(task.ID, version, err)
			return
		}
		committed, err := s.commitRemoteSplit(task.ID, version, result)
		if err != nil {
			s.logCtx(ctx).Error("manifest split: remote split commit failed",
				zap.String("task_id", task.ID),
				logging.Err(err),
			)
			s.failManifestImportIfCurrent(task.ID, version, err)
			return
		}
		if !committed {
			s.logCtx(ctx).Warn("manifest split: remote split completion ignored because cancellation/deletion or a newer manifest version won", zap.String("task_id", task.ID))
			return
		}
		s.logCtx(ctx).Info("manifest split: remote split completed",
			zap.String("task_id", task.ID),
			zap.String("worker_id", selection.Worker.ID),
			zap.Uint64("lines", result.GetTotalLines()),
			zap.Int("shards", len(result.GetShards())),
			zap.String("checksum", result.GetManifestChecksum()),
			zap.String("marker", result.GetCommitMarker()),
		)
	}()
}

// commitRemoteSplit finalises a remote manifest split: persist the metadata,
// promote, then refresh the counters and publish.
//
// The bool reports whether the commit completed. It is false when a concurrent
// cancel or delete won the race, and false on error as well, so a caller that
// reads only the bool cannot mistake a failure for success. Callers should still
// check err first; on error the bool carries no extra information.
//
// The refresh runs whatever PromoteImportingToRunning reports. On this path the
// shards arrive through HandleManifestShardWritten, whose first call already
// promoted the task, so the promotion here is normally a no-op — returning early
// on that basis would skip the refresh, the task_updated event and the completion
// log, leaving the UI on pre-commit numbers. Only the dispatch wake is
// conditional, because it is only useful when this commit is what exposed the
// shards.
//
// The body lives here rather than in the handler goroutine so both cases are
// testable with just a Store and a Scheduler.
func (s *Server) commitRemoteSplit(taskID, version string, result *agentv1.ManifestSplitResult) (bool, error) {
	now := time.Now()
	committed, err := s.Store.CommitTaskManifest(taskID, version,
		int(result.GetTotalLines()), len(result.GetShards()), result.GetCommitMarker(), now)
	if err != nil {
		return false, fmt.Errorf("persist manifest info: %w", err)
	}
	if !committed {
		return false, nil
	}
	promoted, err := s.Store.PromoteImportingToRunning(taskID, now, now)
	if err != nil {
		return false, fmt.Errorf("commit manifest import: %w", err)
	}
	if cur, exists := s.Store.GetTask(taskID); exists {
		_ = s.Store.ReconcileTaskShardCounters(cur.ID)
		s.publishTaskUpdated(cur)
	}
	if promoted {
		s.Scheduler.RequestDispatch()
	}
	return true, nil
}

func (s *Server) HandleManifestShardWritten(msg *agentv1.ManifestShardWritten) {
	if msg == nil || msg.GetTaskId() == "" || msg.GetShard() == nil {
		return
	}
	taskID := msg.GetTaskId()
	if msg.GetManifestVersion() == "" {
		s.log().Error("manifest shard written: dropped unversioned shard event", zap.String("task_id", taskID))
		return
	}
	task, exists := s.Store.GetTask(taskID)
	if !exists {
		s.log().Warn("manifest shard written: task not found", zap.String("task_id", taskID))
		return
	}
	// Accept shards while the task is either still importing (first shards) or
	// already promoted to running (later shards arriving after promotion). Any
	// other status (canceled, failed, deleted) means we should stop creating shards.
	if task.Status != model.TaskStatusImporting && task.Status != model.TaskStatusRunning {
		return
	}
	if task.ManifestVersion != msg.GetManifestVersion() {
		s.log().Warn("manifest shard written: dropped stale shard event",
			zap.String("task_id", taskID),
			zap.String("manifest_version", msg.GetManifestVersion()),
			zap.String("current_manifest_version", task.ManifestVersion),
		)
		return
	}

	manifestShard := msg.GetShard()
	shardID := fmt.Sprintf("%s-shard-%06d", taskID, msg.GetShardIndex())

	shard := &model.Shard{
		ID:           shardID,
		TaskID:       task.ID,
		Status:       model.ShardStatusPending,
		ManifestPath: manifestShard.GetPath(),
		PathPrefix:   fmt.Sprintf("manifest[index=%d,lines=%d]", msg.GetShardIndex(), manifestShard.GetLines()),
		CreatedAt:    time.Now(),
		UpdatedAt:    time.Now(),
	}
	// file_list manifests know their exact file count up front: Lines is the
	// number of file paths the shard carries, so prefilling TotalFiles gives
	// progress a stable denominator instead of the rolling core/stats sample
	// (whose growth follows the per-file HEAD loop). dir_list Lines counts
	// directories, not files — those shards keep the sampling semantics.
	if task.FilterType == model.FilterFileList {
		shard.TotalFiles = int64(manifestShard.GetLines())
	}

	created, err := s.Store.CreateManifestShard(shard, msg.GetManifestVersion())
	if err != nil {
		s.log().Error("manifest shard written: failed to create shard",
			zap.String("shard_id", shard.ID),
			zap.String("task_id", taskID),
			logging.Err(err),
		)
		return
	}
	if !created {
		// Cancellation/deletion, a newer producer version or a duplicate event
		// owns the outcome. In all cases this event must not revive scheduling.
		return
	}

	if err := s.Store.SetTaskManifestProgress(taskID, int(msg.GetTotalLinesProcessed()), int(msg.GetShardIndex()), model.ManifestStateListing, time.Now()); err != nil {
		s.log().Error("manifest shard written: update producer progress failed",
			zap.String("task_id", taskID),
			logging.Err(err),
		)
	}
	s.log().Info("manifest shard written: created shard",
		zap.String("shard_id", shard.ID),
		zap.String("task_id", taskID),
		zap.String("manifest_version", msg.GetManifestVersion()),
		zap.Uint32("index", msg.GetShardIndex()),
		zap.Uint64("lines", manifestShard.GetLines()),
		zap.Uint64("total_lines", msg.GetTotalLinesProcessed()),
		zap.String("sha256", msg.GetShardSha256()),
		zap.String("path", manifestShard.GetPath()),
	)

	// Reconcile shard counters so the task reflects the new shard.
	_ = s.Store.ReconcileTaskShardCounters(task.ID)

	// Promote the task from importing to running so shards become schedulable
	// immediately, without waiting for the whole manifest split to complete.
	// PromoteImportingToRunning is a conditional DB update: only the first shard
	// that finds the task still in importing succeeds, so calling it on every
	// shard is safe and idempotent.
	now := time.Now()
	promoted, err := s.Store.PromoteImportingToRunning(taskID, now, now)
	if err != nil {
		s.log().Error("manifest shard written: failed to promote task to running",
			zap.String("task_id", taskID),
			logging.Err(err),
		)
		return
	}
	if promoted {
		s.log().Info("manifest shard written: promoted task from importing to running", zap.String("task_id", taskID))
		if updatedTask, exists := s.Store.GetTask(taskID); exists {
			s.publishTaskUpdated(updatedTask)
		}
		// This handler can run on any replica and only the primary dispatches;
		// RequestDispatch wakes it locally and, with Redis, on the primary too.
		// The call sits inside `if promoted`, so it fires once per task rather
		// than once per shard.
		//
		// The nil guard is required here and only here: unit tests build a bare
		// &Server{Store: st} and call this method directly (see
		// manifest_prefill_test.go), so an unguarded call panics the test binary
		// instead of failing one case. The HTTP handlers always have a Scheduler
		// wired by main.
		if s.Scheduler != nil {
			s.Scheduler.RequestDispatch()
		}
	}
}

func workerHasCapability(worker *model.Worker, capability string) bool {
	if worker == nil {
		return false
	}
	for _, value := range worker.AgentCapabilities {
		if value == capability {
			return true
		}
	}
	return false
}

// scanSummary is the result returned by doScan.
type scanSummary struct {
	AToB      int `json:"a_to_b"`
	BToA      int `json:"b_to_a"`
	New       int `json:"new"`
	Unchanged int `json:"unchanged"`
}

// doScan 执行实际扩描 + 文件复制，返回汇总统计。
// 由 handleScanTask（手动触发）和 handleCreateTask（自动触发）共用。
func (s *Server) doScan(ctx context.Context, task *model.Task) (*scanSummary, error) {
	// 用户提供的清单必须保留原分片重跑，不能走重新扫描，否则下面的删除会把只
	// 存在于 shard 中的清单内容永久清掉。扫描期间自动生成的清单（ManifestSource
	// == "scan"）是例外：它由扫描侧的清单生产流程重建，因此放行。
	//
	// 注意：走这条路径的任务必须在本轮扫描里重置 ManifestShards 并重新提交
	// 一份清单。只放行不重置会让 scheduler 的收尾判定一直等一个过期的分片数。
	if taskManifestIsReusable(task) {
		return nil, fmt.Errorf("manifest task %s cannot be rescanned: reset its shards instead", task.ID)
	}
	// A failed scan-manifest publication leaves its partial shards in place so
	// the stop_job commands StopTask queued can reach the Agent. Do not delete
	// them (which would also delete those commands) until every attempt is
	// terminal. The marker also fences the retry endpoints in the meantime.
	revertedManifest := scanManifestReverted(task)
	if revertedManifest {
		liveShards, err := s.Store.TaskHasLiveShards(task.ID)
		if err != nil {
			// A failed read is not "no live shards": falling through would delete
			// the retained shards below and, with them, the stop_job commands
			// StopTask queued for attempts that are still running. The caller has
			// already claimed the task as running, so terminalize it as failed
			// rather than leaving it there with no scan in flight. last_error is
			// shown to share-link readers, so keep the store error out of it;
			// the returned error still reaches the server log.
			task.LastError = "check previous run state failed; retry the scan"
			s.finalizeScanTask(task, model.TaskStatusFailed)
			return nil, err
		}
		if liveShards {
			// Use a fixed reason: the cron path clears LastError before doScan
			// (triggerScheduledTasks, ClaimPendingTask and doScanAsyncAndUnlock all
			// write ""), so anything derived from task.LastError would be empty.
			// A constant also cannot nest across repeated cron triggers.
			const stopping = "scan manifest failed; the previous run is still stopping, retry the scan after it finishes"
			task.LastError = stopping
			s.finalizeScanTask(task, model.TaskStatusFailed)
			return nil, fmt.Errorf("%s (task %s)", stopping, task.ID)
		}
	}
	// 清理上一轮遗留的 shard（succeeded/failed/pending），新一轮从干净状态开始
	if err := s.Store.DeleteShardsByTask(task.ID); err != nil {
		task.LastError = fmt.Sprintf("clean previous scan state: %v", err)
		s.finalizeScanTask(task, model.TaskStatusFailed)
		return nil, fmt.Errorf("delete old shards for task %s: %w", task.ID, err)
	}
	// Only clear the reverted marker after the stale rows are gone: if the
	// deletion failed above, keeping the marker keeps retry fenced.
	if revertedManifest {
		task.ManifestState = model.ManifestStateNone
		if err := s.Store.UpdateTask(task); err != nil {
			task.LastError = fmt.Sprintf("clear reverted manifest state: %v", err)
			s.finalizeScanTask(task, model.TaskStatusFailed)
			return nil, fmt.Errorf("clear reverted manifest state for task %s: %w", task.ID, err)
		}
	}
	// 删除旧 shard 后立即重算任务计数，避免上一轮的 shards_total/done 残留
	// 让前端在扫描阶段误判为“等待中”。
	_ = s.Store.ReconcileTaskShardCounters(task.ID)
	// 标记为 running。纪元、计数器和状态在同一条 UPDATE 里写入，避免出现
	// “纪元已属新一轮、状态和计数仍是上一轮”的中间态，也省掉一次整行写入。
	now := time.Now()
	epoch, err := s.Store.StartTaskRun(task.ID, now)
	if err != nil {
		task.LastError = err.Error()
		s.finalizeScanTask(task, model.TaskStatusFailed)
		return nil, fmt.Errorf("start task run: %w", err)
	}
	task.ProgressEpoch = epoch
	task.Status = model.TaskStatusRunning
	task.LastError = ""
	task.BytesDone = 0
	task.FilesDone = 0
	task.AvgSpeed = 0
	task.LastRunAt = &now
	task.UpdatedAt = now
	s.publishTaskUpdated(task)

	var summary *scanSummary
	switch {
	// 数据洞察：只列源端一级目录切片跑 size，永不做 diff/文件清单。
	case task.TaskType == model.TaskTypeInsight:
		summary, err = s.doScanDirList(ctx, task)
	// 显式指定目录：按目录切片（留空则自动派生一级目录+根散文件）。
	case task.FilterType == model.FilterDirList:
		summary, err = s.doScanDirList(ctx, task)
	// 显式文件清单：按清单分批切片。
	case task.FilterType == model.FilterFileList && len(task.FilterPaths) > 0:
		summary, err = s.doScanFileList(ctx, task)
	// 单向 + 所有文件：免控制面 diff，自动按一级目录+根散文件切片，
	// 传输时由 rclone 逐文件按 size+modtime 做增量判断。
	default:
		summary, err = s.doScanDirList(ctx, task)
	}
	if err != nil {
		// 扫描失败必须复位任务状态并广播，否则任务会一直停在 running，
		// 界面上看起来像卡死（实际是出错了）。
		task.LastError = err.Error()
		s.finalizeScanTask(task, model.TaskStatusFailed)
		return nil, err
	}
	_ = s.Store.ReconcileTaskShardCounters(task.ID)
	// Shards for this task are now pending; wake the dispatcher so they are
	// placed immediately rather than on the next safety-net tick. One call after
	// the whole scan, not per shard, so a large scan does not storm the channel.
	s.Scheduler.Notify()
	return summary, nil
}

// finalizeScanTask writes a terminal task status at the end of a scan and
// broadcasts it. A concurrently canceled task (user hit stop mid-scan) is
// left untouched: cancellation always wins so a late scan completion
// cannot resurrect the task.
func (s *Server) finalizeScanTask(task *model.Task, status model.TaskStatus) {
	if cur, ok := s.Store.GetTask(task.ID); ok {
		if cur.Status == model.TaskStatusCanceling || cur.Status == model.TaskStatusCanceled {
			return
		}
	}
	task.Status = status
	if status != model.TaskStatusFailed {
		task.LastError = ""
	}
	task.UpdatedAt = time.Now()
	_ = s.Store.UpdateTask(task)
	if status == model.TaskStatusCompleted {
		if current, ok := s.Store.GetTask(task.ID); ok {
			if effective, err := s.Store.UpdateTaskProgressMax(task.ID, current.ProgressEpoch, 100); err == nil {
				task.ProgressPct = effective
			}
		}
	}
	s.publishTaskUpdated(task)
}

type listWorkerSelection struct {
	Client workerOperations
	Worker *model.Worker
	Region string
	FS     string
	// LocalPath reports that FS is an absolute path in the selected Worker's own
	// filesystem namespace, so a POSIX stat there answers for the remote.
	//
	// It is deliberately not named after SFTP: a pure local remote (no
	// sftp_enabled) is worker-local too, and it is the most common case. The
	// name used to be SFTPLocalized, which read as "only SFTP remotes" and
	// invited callers to skip the local case.
	LocalPath bool
}

// browseSelectionFields describe how a filesystem browse call was routed: the
// region the caller asked for, the region whose Worker answered, and whether
// that was a cross-region fallback. A fallback is not an error by itself — the
// call still succeeds, just from further away — so the fallback event itself is
// logged at Debug. Failures keep these fields, which is what makes a failed
// fallback tellable from a failed same-region call.
//
// TODO: surface the fallback to the caller (response field + UI hint) once we
// know an operator would act on it; today a successful fallback stays invisible
// to the request that caused it.
func browseSelectionFields(sel *listWorkerSelection) []zap.Field {
	if sel == nil || sel.Worker == nil {
		return nil
	}
	return []zap.Field{
		zap.String("worker_id", sel.Worker.ID),
		zap.String("worker_region", sel.Worker.Region),
		zap.String("requested_region", sel.Region),
		zap.Bool("region_fallback", sel.Region != "" && sel.Worker.Region != sel.Region),
	}
}

// logBrowseNotFound records a "directory not found" answer only when it came
// back from a cross-region fallback. A plain 404 is normal browsing and stays
// silent. A 404 from a Worker in another region can be a mount the fallback
// Worker cannot see rather than an absent path, and that is the one case worth
// a line when someone is chasing a "the directory exists but the browser says
// it does not" report.
func (s *Server) logBrowseNotFound(ctx context.Context, operation string, selection *listWorkerSelection) {
	if selection == nil || selection.Worker == nil || selection.Region == "" || selection.Worker.Region == selection.Region {
		return
	}
	s.logCtx(ctx).Info(operation+": not found via cross-region fallback", browseSelectionFields(selection)...)
}

// schedulableClientForFS selects the worker that should execute an
// operations/list call for fs. An explicit region comes from the task form's
// selected region; background scans derive it from the referenced remote.
// Region selection applies to every remote type so UI browsing and later task
// scans observe the same storage view. restrictTo, when non-empty, narrows
// the candidates to those worker IDs (e.g. the task's pinned workers); the
// region rules still apply on top of it.
func (s *Server) schedulableClientForFS(fs, selectedRegion string, restrictTo ...string) (*listWorkerSelection, error) {
	return s.schedulableClientForFSWithRegionRule(fs, selectedRegion, false, restrictTo...)
}

// schedulableClientForFSStrictRegion is schedulableClientForFS with the region
// treated as mandatory: when no Worker in that region is schedulable it returns
// an error instead of falling back cross-region. The manifest local fast path
// needs this, because the local path is an absolute path in the manifest
// remote's own region's mount namespace and no other Worker can read it.
func (s *Server) schedulableClientForFSStrictRegion(fs, selectedRegion string, restrictTo ...string) (*listWorkerSelection, error) {
	return s.schedulableClientForFSWithRegionRule(fs, selectedRegion, true, restrictTo...)
}

func (s *Server) schedulableClientForFSWithRegionRule(fs, selectedRegion string, strictRegion bool, restrictTo ...string) (*listWorkerSelection, error) {
	return s.schedulableClientForFSFiltered(fs, selectedRegion, strictRegion, nil, restrictTo...)
}

// schedulableClientForFSFiltered is schedulableClientForFSWithRegionRule with
// an optional worker predicate passed to pickSchedulableWorkerFiltered.
func (s *Server) schedulableClientForFSFiltered(fs, selectedRegion string, strictRegion bool, accept func(*model.Worker) bool, restrictTo ...string) (*listWorkerSelection, error) {
	configuredRegion, hasConfiguredRegion := s.remoteRegionForFS(fs)
	selectedRegion = strings.TrimSpace(selectedRegion)
	if selectedRegion != "" && hasConfiguredRegion && selectedRegion != configuredRegion {
		return nil, fmt.Errorf("selected region %q does not match remote region %q", selectedRegion, configuredRegion)
	}
	listRegion := selectedRegion
	if listRegion == "" {
		listRegion = configuredRegion
	}
	if strictRegion && listRegion == "" {
		return nil, fmt.Errorf("strict region selection requires a region for %q", fs)
	}
	// Region is mandatory only for backends a worker must be co-located with
	// (local storage on the worker). Network backends like S3 are reachable
	// from any worker, so the region is a soft preference: use a same-region
	// worker when one exists, otherwise fall back cross-region.
	requireRegion := strictRegion || (listRegion != "" && s.regionMandatoryForFS(fs))
	worker, err := s.pickSchedulableWorkerFiltered(listRegion, requireRegion, restrictTo, s.localRemoteMountsForFS(fs), accept)
	if err != nil {
		return nil, err
	}
	listFS, localPath := s.listFSForWorker(fs, worker.Region)
	return &listWorkerSelection{
		Client:    s.clientForWorker(worker),
		Worker:    worker,
		Region:    listRegion,
		FS:        listFS,
		LocalPath: localPath,
	}, nil
}

// listFSForWorker resolves a dataflux filesystem for operations/list against a
// specific worker. A filesystem remote with SFTP enabled is reachable two ways:
// a same-region worker reads its mount point directly as a worker-local path,
// while a cross-region worker must go over the remote's own rclone sftp backend
// (named after the remote), exactly like rewriteFsToNetwork does for transfers.
// The returned bool reports whether the result is a worker-local absolute path
// (true) or a network-addressed rclone spec such as "remote:path" (false).
// Keying off the remote name — not ResolveFs, which always collapses a local
// remote to its bare mount path — is what keeps a cross-region list from
// running against a nonexistent local directory (404).
//
// Callers use the bool to decide whether a POSIX call on the worker answers for
// the remote (see canStatLocally). A pure local remote is worker-local; so is a
// same-region SFTP remote. Only the cross-region and network-backend forms are
// not.
func (s *Server) listFSForWorker(fs, workerRegion string) (string, bool) {
	resolvedFS := s.ResolveFs(fs)
	colon := strings.IndexByte(fs, ':')
	if colon <= 0 {
		// A bare path is worker-local by definition.
		return resolvedFS, true
	}
	remote, ok := s.Store.GetRemoteByName(fs[:colon])
	if !ok {
		// Not a dataflux remote: ResolveFs passes the spec through, so it still
		// carries the "name:" form and is not a worker-local path.
		return resolvedFS, false
	}
	if remote.Type != "local" {
		// Network backends (S3, ...) are addressed by name from any worker.
		return resolvedFS, false
	}
	if !remote.FileSystemSFTPEnabled() {
		// A pure filesystem remote physically lives on a worker in its own
		// region (regionMandatoryForFS), so the resolved mount path is
		// worker-local. Reporting false here — as this function used to — is
		// what made every local remote look network-addressed to callers.
		return resolvedFS, true
	}
	remoteRegion := strings.TrimSpace(remote.Params[dmRegionParamKey])
	if remoteRegion != "" && strings.TrimSpace(workerRegion) != remoteRegion {
		// Cross-region worker: it cannot see the mount point locally, so list
		// over the remote's own sftp backend. resolvedFS is the bare mount path;
		// the remote name selects the backend (mirrors rewriteFsToNetwork).
		return remote.Name + ":" + resolvedFS, false
	}
	// Same-region worker reads the mount point directly as a local path.
	return resolvedFS, true
}

// localRemoteMountsForFS returns the named local-only remote referenced by fs;
// nil when fs is a bare path, a non-local remote, or a filesystem remote with
// SFTP enabled (reachable over the network, so a worker need not mount it).
// Workers whose mount snapshot proves they lack any of its mount points cannot
// read the data. Mirrors scheduler.taskLocalMountRemotes.
func (s *Server) localRemoteMountsForFS(fs string) []*model.Remote {
	colon := strings.IndexByte(fs, ':')
	if colon <= 0 {
		return nil
	}
	remote, ok := s.Store.GetRemoteByName(fs[:colon])
	if !ok || remote.Type != "local" || remote.FileSystemSFTPEnabled() {
		return nil
	}
	return []*model.Remote{remote}
}

func (s *Server) pickSchedulableWorker(preferRegion string, requireRegion bool, restrictTo []string, requireRemotes []*model.Remote) (*model.Worker, error) {
	return s.pickSchedulableWorkerFiltered(preferRegion, requireRegion, restrictTo, requireRemotes, nil)
}

// pickSchedulableWorkerFiltered is pickSchedulableWorker with an optional
// predicate. Workers the predicate rejects are dropped before any other rule,
// so a caller that requires a capability can still fall back to another
// eligible Worker in the region instead of failing on the first pick.
func (s *Server) pickSchedulableWorkerFiltered(preferRegion string, requireRegion bool, restrictTo []string, requireRemotes []*model.Remote, accept func(*model.Worker) bool) (*model.Worker, error) {
	var candidates []*model.Worker
	for _, wk := range s.Store.ListWorkers() {
		if wk.Status == model.WorkerStatusOnline && !wk.SchedulingDisabled && workerHasActiveConnection(wk) {
			if accept != nil && !accept(wk) {
				continue
			}
			candidates = append(candidates, wk)
		}
	}
	if len(restrictTo) > 0 {
		allowed := make(map[string]bool, len(restrictTo))
		for _, id := range restrictTo {
			allowed[strings.TrimSpace(id)] = true
		}
		var restricted []*model.Worker
		for _, wk := range candidates {
			if allowed[wk.ID] {
				restricted = append(restricted, wk)
			}
		}
		if len(restricted) == 0 {
			return nil, fmt.Errorf("no schedulable worker among pinned workers %v (online, connected and not scheduling-disabled)", restrictTo)
		}
		candidates = restricted
	}
	// requireRemotes, when non-empty, drops candidates whose mount snapshot
	// proves they cannot see one of the remotes' mount points. A snapshot
	// that is unknown (never probed, last check failed) or stale for a
	// remote (taken before its latest update) keeps the worker: unconfirmed
	// does not mean absent.
	if len(requireRemotes) > 0 {
		var mounted []*model.Worker
		for _, wk := range candidates {
			missing := false
			for _, rm := range requireRemotes {
				if model.ConfirmedMissingMountForRemote(wk, rm) {
					missing = true
					break
				}
			}
			if !missing {
				mounted = append(mounted, wk)
			}
		}
		if len(mounted) == 0 {
			names := make([]string, 0, len(requireRemotes))
			for _, rm := range requireRemotes {
				names = append(names, rm.Name)
			}
			return nil, fmt.Errorf("no schedulable worker has confirmed mounts for local remotes %v", names)
		}
		candidates = mounted
	}
	if len(candidates) == 0 {
		return nil, fmt.Errorf("no schedulable workers available (online, connected and not scheduling-disabled)")
	}
	preferRegion = strings.TrimSpace(preferRegion)
	if preferRegion != "" {
		var matched []*model.Worker
		for _, wk := range candidates {
			if strings.TrimSpace(wk.Region) == preferRegion {
				matched = append(matched, wk)
			}
		}
		if len(matched) > 0 {
			candidates = matched
		} else if requireRegion {
			return nil, fmt.Errorf("no schedulable worker in region %q for filesystem list", preferRegion)
		} else {
			// Not a problem on its own: the call is served from another region's
			// Worker and still answers. Debug keeps it out of the warn stream;
			// a failure on this path is logged with region_fallback by the
			// browse handlers, which is where it becomes actionable.
			//
			// TODO: if cross-region browsing turns out to be slow enough to
			// matter, return the fallback with the selection instead of only
			// logging it. A counter belongs here too: a Debug line cannot answer
			// "what share of browse calls fall back".
			s.log().Debug("list worker: no schedulable worker in region, falling back cross-region", zap.String("region", preferRegion))
		}
	}
	return candidates[rand.Intn(len(candidates))], nil
}

// workerHasActiveConnection reports whether a worker has a usable Agent
// connection for control-plane listing/splitting. Pre-Agent registrations
// leave these fields empty and remain eligible for backward compatibility.
func workerHasActiveConnection(wk *model.Worker) bool {
	if wk == nil {
		return false
	}
	if wk.ConnectionState != "" && wk.ConnectionState != "connected" {
		return false
	}
	if wk.SchedulingState != "" && wk.SchedulingState != "enabled" {
		return false
	}
	if wk.HealthState != "" && wk.HealthState != "healthy" {
		return false
	}
	return true
}

func (s *Server) validatePinnedWorkers(ids []string) error {
	for _, rawID := range ids {
		id := strings.TrimSpace(rawID)
		if id == "" {
			return fmt.Errorf("pinned worker ID cannot be empty")
		}
		worker, ok := s.Store.GetWorker(id)
		if !ok {
			return fmt.Errorf("pinned worker %q does not exist", id)
		}
		if worker.Status != model.WorkerStatusOnline || !workerHasActiveConnection(worker) {
			return fmt.Errorf("pinned worker %q is unavailable (status=%s, connection=%s, scheduling=%s, health=%s)", id, worker.Status, worker.ConnectionState, worker.SchedulingState, worker.HealthState)
		}
		if worker.SchedulingDisabled {
			return fmt.Errorf("pinned worker %q has scheduling disabled", id)
		}
	}
	return nil
}

func (s *Server) remoteRegionForFS(fs string) (string, bool) {
	colon := strings.Index(fs, ":")
	if colon <= 0 {
		return "", false
	}
	remote, ok := s.Store.GetRemoteByName(fs[:colon])
	if !ok || remote.Params == nil {
		return "", false
	}
	region := strings.TrimSpace(remote.Params[dmRegionParamKey])
	return region, region != ""
}

// taskRemoteTypes pins the required rclone backend type of each side for task
// types whose direction is fixed. It mirrors the frontend TYPE_CONFIG
// (aType/bType) so both ends enforce the same source→destination contract.
// Task types absent from this table (sync, insight) accept any remote.
var taskRemoteTypes = map[model.TaskType]struct{ src, dst string }{
	// Landing sources may be any remote type (local, S3, ...); an empty src
	// skips the source type check while still requiring a configured remote.
	model.TaskTypeLanding: {src: "", dst: "s3"},
	model.TaskTypeWarmup:  {src: "s3", dst: "local"},
}

// remoteTypeForFS resolves the rclone backend type ("local", "s3", …) of the
// remote referenced by a "remoteName:path" spec. It returns false when the spec
// is malformed or the remote is unknown.
func (s *Server) remoteTypeForFS(fs string) (string, bool) {
	colon := strings.Index(fs, ":")
	if colon <= 0 {
		return "", false
	}
	remote, ok := s.Store.GetRemoteByName(fs[:colon])
	if !ok {
		return "", false
	}
	return remote.Type, true
}

// validateFSMountPoint 校验一个 "remoteName:path" 的路径落在该 remote 当前某个
// 挂载点内。用于拦截挂载点被改掉后仍引用旧路径的任务（如挂载点从
// /mnt/sharedfs01/public-data 改成 /mnt/public-data）。bare 路径（无 remote 前缀）
// 或引用不存在/无挂载点的 remote 时不作限制，交由后续逻辑处理。
//
// 校验对象是 ResolveTaskPath 解析后的**真实路径**，也就是执行时实际访问的路径：
//   - 相对路径按 remote 的 root 展开，因此配置了 root 的远端上传相对路径仍然合法；
//   - 没有 root 的相对路径会展开成 "/<path>"，落在挂载点外时被拒绝；
//   - 绝对路径原样保留，再由 TaskPathWithinMountPoints 消解 ".." 后比对。
//
// 先前直接比对未解析的原始字符串，既放过了 "nas:/mnt/ok/../../etc" 这类穿越，
// 也放过了无 root 远端上会被解析到宿主机根目录的相对路径。
func (s *Server) validateFSMountPoint(fs string) error {
	// 路径可用性校验必须在 actual 形态上做：调用方可能提交 display 形态
	// （如 /mnt/public-data/...），这里统一先做入口替换，再走原有挂载点规则，
	// 因此任何“路径是否可用”的判断都自动支持路径别名。
	fs = s.aliasFSIn(fs)
	colon := strings.Index(fs, ":")
	if colon <= 0 {
		return nil // bare local path，无 remote 可对照
	}
	name := fs[:colon]
	rawPath := fs[colon+1:]
	remote, ok := s.Store.GetRemoteByName(name)
	if !ok {
		return nil // 不是 dataflux remote，透传
	}
	if len(remote.MountPoints) == 0 {
		// 无挂载点的远端不受挂载点约束。
		return nil
	}
	resolved := remote.ResolveTaskPath(rawPath)
	if !remote.TaskPathWithinMountPoints(resolved) {
		return fmt.Errorf("路径 %q 不在远端 %q 的任何挂载点内（挂载点可能已变更），请重新选择源/目标路径", rawPath, name)
	}
	return nil
}

// validateSyncSourceScope 拒绝「源端选中的是远端自身的根目录，且筛选方式为 all」
// 的数据搬运任务（sync / landing / warmup）：那等于把整个集群/整桶拷走，几乎
// 总是误操作。insight 只统计源端规模、不搬数据，不在约束内。
//
// 判定在**真实形态**上做。调用方（buildAndCreateTask）已在一切校验之前执行过
// aliasFSIn 入口替换，因此这里不再重复替换，否则 display→actual 会被套用两次。
func (s *Server) validateSyncSourceScope(taskType string, filterType model.FilterType, sourceFS string) error {
	switch taskType {
	case string(model.TaskTypeSync), string(model.TaskTypeLanding), string(model.TaskTypeWarmup):
	default:
		return nil
	}
	if filterType != model.FilterAll {
		return nil
	}
	colon := strings.Index(sourceFS, ":")
	if colon <= 0 {
		// bare 本地路径：只有根目录才拦，相对路径交给后续逻辑展开。
		// "//"、"/." 等与 "/" 等价，一并按根处理。
		if model.IsRootOnlyPath(sourceFS) {
			return fmt.Errorf("源端是本地文件系统的根目录。%s", syncSourceScopeRemedy)
		}
		return nil
	}
	name := sourceFS[:colon]
	remote, ok := s.Store.GetRemoteByName(name)
	if !ok {
		return nil // 不是 dataflux remote，透传，交由后续校验
	}
	scope, normalizable := remote.RootScopeOf(sourceFS[colon+1:])
	if !normalizable {
		// 路径无法归一化（例如试图越过根）：交给既有挂载点校验报错，不重复拦。
		return nil
	}
	if scope == model.RootNone {
		return nil
	}
	// 说清楚用户到底选了什么，而不是笼统的「远端根目录」：一个挂着集群根的挂载点、
	// 一个桶、一段配置的根前缀、整个对象存储服务、和宿主机自身的 /，是五种不同的
	// 东西，排查方向也完全不同。
	var what string
	switch scope {
	case model.RootFilesystem:
		// 只有文件系统远端才有「所在主机的 /」；对象存储远端的路径归一化后也可能
		// 落在 "/" 上，但那与宿主机无关，不要带出误导性的「所在主机」。
		if remote.Type == "local" {
			what = fmt.Sprintf("源端是远端 %q 所在主机的文件系统根目录", name)
		} else {
			what = fmt.Sprintf("源端是远端 %q 的文件系统根目录 /", name)
		}
	case model.RootMountPoint:
		if mount := remote.MountPointOf(sourceFS[colon+1:]); mount != "" {
			what = fmt.Sprintf("源端是远端 %q 的挂载点根目录 %q 本身", name, mount)
		} else {
			what = fmt.Sprintf("源端是远端 %q 的挂载点根目录本身", name)
		}
	case model.RootBucket:
		if bucket := remote.BucketOf(sourceFS[colon+1:]); bucket != "" {
			what = fmt.Sprintf("源端是远端 %q 上的整个存储桶 %q", name, bucket)
		} else {
			what = fmt.Sprintf("源端是远端 %q 上的整个存储桶", name)
		}
	case model.RootService:
		what = fmt.Sprintf("源端是远端 %q 能看到的全部存储桶（未指定桶和子目录）", name)
	case model.RootRemoteRoot:
		// params.root 对文件系统远端是普通目录，对对象存储则必是桶内前缀（整桶
		// 已被 RootBucket 提前截住），两种情况都叫「配置的根目录」。
		what = fmt.Sprintf("源端是远端 %q 配置的根目录 %q 本身", name, remote.RootValue())
	default: // RootEmpty
		what = fmt.Sprintf("源端是远端 %q 的根目录", name)
	}
	return fmt.Errorf("%s。%s", what, syncSourceScopeRemedy)
}

// syncSourceScopeRemedy explains why selecting a remote root is refused and what
// to do instead. The consequence comes first: without it the rule reads as
// arbitrary.
const syncSourceScopeRemedy = "这会把整个集群复制到目标端，而非某个数据集。" +
	"请在其下选择子目录，或在「筛选」中改用清单（file_list / dir_list）"

// validateRemoteFS 校验一次用户提交的 fs 是否可以真正被使用，组合了两类约束：
//
//  1. 访问控制：调用方是否有权使用该远端（validateRemoteAccess）；
//  2. 挂载点约束：路径是否落在该远端的挂载点内（validateFSMountPoint）。
//
// 所有接受用户提交路径的入口都必须走这个函数。只做第 1 项会让持有远端使用权
// 的用户读写该远端挂载点之外的文件——浏览接口（list-dirs/list-files/stat）与
// 清单来源上传此前就是这样，可以 stat/list 任意宿主机路径。
//
// 返回的错误已按语义带上状态码：权限问题 403，路径问题 400。
func (s *Server) validateRemoteFS(user *auth.User, fs string) *apiError {
	if err := s.validateRemoteAccess(user, fs); err != nil {
		return &apiError{status: http.StatusForbidden, Message: err.Error()}
	}
	if err := s.validateFSMountPoint(fs); err != nil {
		return badRequest(err.Error())
	}
	return nil
}

// regionMandatoryForFS reports whether an operations/list for fs can only run
// on a worker in the remote's region. This is true for pure local storage,
// which physically lives on the worker, and false for network backends (S3, or
// a filesystem remote with SFTP enabled) that any worker can reach — those
// treat region as a soft preference so a missing same-region worker falls back
// cross-region instead of failing. A bare path (no remote prefix) is
// worker-local and thus mandatory.
func (s *Server) regionMandatoryForFS(fs string) bool {
	colon := strings.Index(fs, ":")
	if colon <= 0 {
		return true
	}
	remote, ok := s.Store.GetRemoteByName(fs[:colon])
	if !ok {
		return false
	}
	return remote.Type == "local" && !remote.FileSystemSFTPEnabled()
}

// defaultMaxShardsPerScan bounds how many shards an auto dir_list scan creates
// when neither the task nor the config specifies otherwise. Above this many
// top-level directories, they are batched so the shard count stays capped.
const defaultMaxShardsPerScan = 200

// dirListBatchSize decides how many top-level directories to bundle into each
// dir_list shard. A task's explicit DirsPerShard always wins. Otherwise the
// batch is sized so the resulting shard count never exceeds maxShards
// (ceil(dirCount/maxShards)): small scans keep one directory per shard (which
// lets the single-directory copy fast path apply), while huge scans batch just
// enough to stay under the cap. Insight scans always use one directory per
// shard so each directory gets its own size sample.
func dirListBatchSize(task *model.Task, dirCount, maxShards int) int {
	// Insight scans always sample one directory per shard, even when the task
	// carries an explicit DirsPerShard, so every directory gets its own size.
	if task.TaskType == model.TaskTypeInsight {
		return 1
	}
	if task.DirsPerShard > 0 {
		return task.DirsPerShard
	}
	if maxShards <= 0 {
		maxShards = defaultMaxShardsPerScan
	}
	if dirCount <= maxShards {
		return 1
	}
	return (dirCount + maxShards - 1) / maxShards
}

// dirBatchPrefix builds the human-readable PathPrefix for a shard covering one
// or more directories. A single directory is shown verbatim. A batch collapses
// the differing leaf segment into "{...}" under the shared parent and appends
// the actual directory count, e.g. "/a/b/{...} (+16)" for 16 sibling dirs.
func dirBatchPrefix(batch []string) string {
	if len(batch) == 1 {
		return batch[0]
	}
	return fmt.Sprintf("%s (+%d)", path.Join(path.Dir(batch[0]), "{...}"), len(batch))
}

// isNotADirectoryErr reports whether an operations/list call failed because the
// fs points at a single file. rclone answers such a request with HTTP 500 and a
// body containing "is a file not a directory". The error reaches us two ways:
// directly as a typed *rclonemodel.HTTPError (local RC), or as a flattened text
// error relayed from the Agent command result, so both are inspected.
//
// The Agent-relayed form makes this predicate depend on prose surviving six
// hops, each of which can drop or rewrite it:
//
//	agent list_top_level        fmt.Errorf("source %q: is a file not a directory")
//	  -> workerError            ErrorDetail.technical_message keeps that sentence
//	  -> command_result event   payload.error.technical_message
//	  -> agent_commands row     store copies payload->'error' into last_error
//	  -> commandErrorMessage    returns technical_message verbatim
//	  -> Execute error          "Agent command <type> failed: <technical_message>"
//	  -> isNotADirectoryErr      substring match on the flattened text
//
// A relay that replaces that text is not hypothetical. On 2026-11-25 the
// receipt ACK overtook the command_result event and GetAgentCommandOutcome
// substituted "...error details were not delivered..."; the sentence was gone,
// this predicate returned false, and 311 scans failed instead of being
// rewritten into single-file copies (docs/agent-command-outcome-race.md).
// GetAgentCommandOutcome now waits for the sequenced event, which removes that
// particular way of losing the text — but the dependency itself is still
// fragile: any change to the Agent's wording, or another relay that rewrites
// errors, breaks the single-file path silently.
//
// The durable fix is structural: have list_top_level report a single-file root
// in its result payload (is_file, or a stable error code) and match on that.
// Until then, every relay above must pass the sentence through verbatim, and a
// mismatch here means "check what the relay did to the text", not "the source
// is a directory".
func isNotADirectoryErr(err error) bool {
	if err == nil {
		return false
	}
	var rcErr *rclonemodel.HTTPError
	if errors.As(err, &rcErr) && strings.Contains(strings.ToLower(rcErr.Body), "is a file not a directory") {
		return true
	}
	return strings.Contains(strings.ToLower(err.Error()), "is a file not a directory")
}

// doScanDirList creates one shard per directory batch from task.FilterPaths,
// skipping diff and baseline. Used for large initial migrations. When
// FilterPaths is empty it auto-derives the source's top-level directories.
func (s *Server) doScanDirList(ctx context.Context, task *model.Task) (*scanSummary, error) {
	dirs := task.FilterPaths
	var rootFiles []string
	if len(dirs) == 0 {
		// 未显式给目录：自动列源端一级（非递归，快），一级目录切分片，
		// 根目录散文件也单独切分片，传输交给 rclone 增量判断，免全量递归 diff。
		srcFs := task.SourceFS
		selection, err := s.schedulableClientForFS(srcFs, "", task.PinnedWorkers...)
		if err != nil {
			return nil, err
		}
		// No region was requested here (the scan takes any Worker that can see
		// the source), so selection.Region is always empty: log the Worker that
		// answered instead of an empty "requested" field.
		s.logCtx(ctx).Info("scan: list top-level",
			zap.String("task_id", task.ID),
			zap.String("fs", srcFs),
			zap.String("resolved_fs", selection.FS),
			zap.Bool("local_path", selection.LocalPath),
			zap.String("worker_id", selection.Worker.ID),
			zap.String("worker_region", selection.Worker.Region),
		)
		// A plain listing hides symlinks, so they would never become shard
		// entries and --links would skip every one at the source root. Listing
		// with links shows them as "<name>.rclonelink", the name the copy filter
		// matches.
		listingFS := rcloneclient.WithLinks(selection.FS, task.Links)
		listing, err := s.listTopLevelForScan(ctx, task, selection.Client, listingFS)
		if err != nil {
			// 源端 fs 指向的是单个文件而非目录：rclone 无法 list 它。转成 file_list
			// 单分片直接拷贝，不再切目录分片。SourceFS 保持用户输入的单文件全路径
			// （界面据此展示），派发时由 scheduler 把 fs 折叠成父目录 + files-from。
			if isNotADirectoryErr(err) {
				s.logCtx(ctx).Info("scan: source is a single file, copying as file_list",
					zap.String("task_id", task.ID),
					zap.String("source", srcFs),
				)
				return s.doScanSingleFile(ctx, task)
			}
			return nil, fmt.Errorf("list top-level for scan: %w", err)
		}
		if single, confirmErr := s.confirmSingleFileListing(ctx, task, selection, listingFS, listing); confirmErr != nil {
			return nil, confirmErr
		} else if single {
			s.logCtx(ctx).Info("scan: listing confirmed source is a single file, copying as file_list",
				zap.String("task_id", task.ID),
				zap.String("source", srcFs),
			)
			return s.doScanSingleFile(ctx, task)
		}
		if listing.Truncated {
			// listing.Truncated carries only a sample, never a shard plan, so the
			// scan discards it here rather than leaking it into dirs/rootFiles.
			// The root holds far more entries than a shard plan can be derived
			// from: either it reached the entry cap, or it produced no line
			// within the first-entry bound (rclone prints nothing until it has
			// read the whole directory). A sync task gets a manifest split so the
			// work spreads across Workers; landing and insight keep the single
			// shard because their transfer commands carry no manifest field.
			if listing.FirstEntryTimedOut {
				s.logCtx(ctx).Warn("scan: top-level listing produced no entry in time; root is too large to shard by entry",
					zap.String("task_id", task.ID),
					zap.String("timeout", s.scanFirstEntryTimeout().String()),
					zap.String("fs", srcFs),
					zap.String("worker_id", selection.Worker.ID),
				)
			}
			if task.TaskType == model.TaskTypeSync {
				return s.produceScanManifest(ctx, task, selection)
			}
			s.logCtx(ctx).Warn("scan: top-level listing truncated; falling back to one whole-root shard",
				zap.String("task_id", task.ID),
				zap.Int("entries", maxTopLevelEntriesForScan),
				zap.String("fs", srcFs),
				zap.String("worker_id", selection.Worker.ID),
				zap.String("task_type", string(task.TaskType)),
			)
			return s.createWholeRootShard(ctx, task, srcFs)
		}
		dirs = listing.Directories
		rootFiles = listing.Files
		s.logCtx(ctx).Info("scan: dir_list auto-derived top-level entries",
			zap.String("task_id", task.ID),
			zap.Int("dirs", len(dirs)),
			zap.Int("root_files", len(rootFiles)),
		)
	}
	batchSize := dirListBatchSize(task, len(dirs), s.MaxShardsPerScan)

	var shardCount int
	// Directories ride the same inline field of StartCopy as paths, so the same
	// count-and-encoded-size bound applies: a large DirsPerShard must not turn
	// one shard into a command the transport cannot send.
	for _, batch := range batchPaths(dirs, batchSize, inlineBatchBytes()) {
		prefix := dirBatchPrefix(batch)
		sh := &model.Shard{
			ID:         newID("shard"),
			TaskID:     task.ID,
			PathPrefix: prefix,
			Dirs:       batch,
			Status:     model.ShardStatusPending,
			CreatedAt:  time.Now(),
			UpdatedAt:  time.Now(),
		}
		if err := s.Store.CreateShard(sh); err != nil {
			s.logCtx(ctx).Error("scan: create shard failed",
				zap.String("task_id", task.ID),
				zap.String("shard_id", sh.ID),
				logging.Err(err),
			)
			return nil, fmt.Errorf("create shard %s: %w", sh.ID, err)
		}
		shardCount++
	}

	// 根目录散文件（不在任何一级子目录里的）单独切分片，避免漏传。
	filesBatch := task.FilesPerShard
	if filesBatch <= 0 {
		filesBatch = defaultFilesPerShard
	}
	for _, batch := range batchPaths(rootFiles, filesBatch, inlineBatchBytes()) {
		sh := &model.Shard{
			ID:         newID("shard"),
			TaskID:     task.ID,
			PathPrefix: "",
			Paths:      batch,
			// ListTopLevel's file half contains only regular files, so the
			// Worker may use --files-from-raw instead of one IncludeRule per
			// path. Without this an 80k-path root shard makes rclone match
			// every source entry against every rule.
			KnownFiles: true,
			Status:     model.ShardStatusPending,
			CreatedAt:  time.Now(),
			UpdatedAt:  time.Now(),
		}
		if err := s.Store.CreateShard(sh); err != nil {
			s.logCtx(ctx).Error("scan: create root-file shard failed",
				zap.String("task_id", task.ID),
				zap.String("shard_id", sh.ID),
				logging.Err(err),
			)
			return nil, fmt.Errorf("create root-file shard %s: %w", sh.ID, err)
		}
		shardCount++
	}

	s.logCtx(ctx).Info("scan: dir_list shard plan",
		zap.String("task_id", task.ID),
		zap.Int("shards", shardCount),
		zap.Int("dirs", len(dirs)),
		zap.Int("root_files", len(rootFiles)),
		zap.Int("batch_size", batchSize),
	)

	if shardCount == 0 {
		s.finalizeScanTask(task, model.TaskStatusCompleted)
	} else {
		s.publishTaskUpdated(task)
	}
	return &scanSummary{New: len(dirs) + len(rootFiles)}, nil
}

// doScanSingleFile plans a source the caller has already classified as one
// regular file. It skips the top-level listing entirely: a listing only
// discovers a single-file source through rclone's fsinfo ErrorIsFile signal,
// which disappears whenever the worker's stat of the path fails transiently.
// The resulting "listing" (one entry named after the file) would be planned as
// a dir_list root-file shard whose paths are relative to a file root, and that
// shard can never copy.
func (s *Server) doScanSingleFile(ctx context.Context, task *model.Task) (*scanSummary, error) {
	if err := s.planSingleFileSource(ctx, task); err != nil {
		return nil, err
	}
	return s.doScanFileList(ctx, task)
}

// confirmSingleFileStatTimeout bounds the operations/stat confirmation of an
// ambiguous listing. It runs only for the one shape a file root and a
// directory can share, so a timeout means the type cannot be established and
// the scan fails instead of planning a copy that cannot work.
const confirmSingleFileStatTimeout = 30 * time.Second

// confirmSingleFileListing resolves the one listing shape that a file root and
// a directory can share: `lsf` on a file prints the file's own name, so a
// single-file source looks like a directory holding one file named after
// itself. The Agent reports the listing as-is; the scan owns the shard plan, so
// this is the one place the ambiguity is resolved. operations/fsinfo misses the
// file whenever the worker's stat of the path fails transiently, so verify with
// operations/stat before planning a dir_list shard whose paths are relative to
// a file root and can never copy.
func (s *Server) confirmSingleFileListing(ctx context.Context, task *model.Task, selection *listWorkerSelection, listingFS string, listing rclonemodel.TopLevelListing) (bool, error) {
	if len(listing.Directories) != 0 || len(listing.Files) != 1 {
		return false, nil
	}
	parent, leaf, ok := rcloneclient.SplitSingleFileSource(listingFS)
	if !ok || listing.Files[0] != leaf {
		s.logCtx(ctx).Debug("scan: skip single-file confirmation",
			zap.String("task_id", task.ID),
			zap.String("source", task.SourceFS),
			zap.String("worker_id", selection.Worker.ID),
			zap.String("listing_fs", listingFS),
			zap.Bool("split_ok", ok),
			zap.Int("dirs", len(listing.Directories)),
			zap.Any("files", listing.Files),
			zap.String("leaf", leaf),
		)
		return false, nil
	}
	// Keep the parent an explicit directory: on a bucket backend an object
	// can share the parent directory's name, and operations/stat on the
	// unslashed parent + remote leaf fails with "is a file not a directory"
	// instead of confirming the file.
	parent = rcloneclient.WithDirectoryMarker(parent)
	s.logCtx(ctx).Debug("scan: confirm ambiguous listing",
		zap.String("task_id", task.ID),
		zap.String("source", task.SourceFS),
		zap.String("worker_id", selection.Worker.ID),
		zap.String("listing_fs", listingFS),
		zap.Int("dirs", len(listing.Directories)),
		zap.Any("files", listing.Files),
		zap.String("parent", parent),
		zap.String("leaf", leaf),
	)
	statCtx, cancel := context.WithTimeout(ctx, confirmSingleFileStatTimeout)
	defer cancel()
	item, err := selection.Client.Stat(statCtx, parent, leaf)
	switch {
	case err != nil:
		return false, fmt.Errorf("confirm source %q type: %w", task.SourceFS, err)
	case item == nil:
		return false, fmt.Errorf("source %q: directory not found", task.SourceFS)
	case !item.IsDir:
		return true, nil
	}
	return false, nil
}

// planSingleFileSource records the single-file plan on the task: one exact
// file path in file_list mode. Dispatch later folds it into fs=parent +
// files-from=[leaf], the only form rclone's RC sync/copy accepts for a file
// root.
func (s *Server) planSingleFileSource(ctx context.Context, task *model.Task) error {
	srcFs := task.SourceFS
	_, leaf, ok := rcloneclient.SplitSingleFileSource(srcFs)
	if !ok {
		return fmt.Errorf("single-file source %q has no file component", srcFs)
	}
	// Match the create form: when the user (or an API caller) names the source
	// file as the destination, use its parent directory. A sync destination is
	// a directory root; leaving the file name makes rclone create a
	// "<name>/<name>" directory or fail with "is a file not a directory".
	if suffix := "/" + leaf; strings.HasSuffix(task.DestinationFS, suffix) {
		destination := strings.TrimSuffix(task.DestinationFS, suffix)
		if remoteType, ok := s.remoteTypeForFS(destination); ok && remoteType == "s3" {
			destination = rcloneclient.WithDirectoryMarker(destination)
		}
		s.logCtx(ctx).Info("scan: destination ends with the source file name",
			zap.String("task_id", task.ID),
			zap.String("destination", task.DestinationFS),
			zap.String("using", destination),
		)
		task.DestinationFS = destination
	}
	task.FilterType = model.FilterFileList
	task.FilterPaths = []string{srcFs}
	if err := s.Store.UpdateTask(task); err != nil {
		return fmt.Errorf("record single-file source: %w", err)
	}
	return nil
}

const (
	defaultFilesPerShard = 500_000

	// maxInlineFileListPathsPerShard bounds one inline file_list shard. IncludeRule
	// emits two rules per path and forces a full-tree walk per job, so an unbounded
	// count is what took a Worker down on 2026-11-25.
	maxInlineFileListPathsPerShard = 5000

	// defaultScanFirstEntryTimeout is the scan's wait for the first top-level
	// entry when Server.ScanFirstEntryTimeout is unset. Ordinary roots answer in
	// seconds even over SFTP; a root silent for a minute is large enough that a
	// recursive manifest is the only plan that scales.
	defaultScanFirstEntryTimeout = 60 * time.Second
)

func (s *Server) scanFirstEntryTimeout() time.Duration {
	if s.ScanFirstEntryTimeout > 0 {
		return s.ScanFirstEntryTimeout
	}
	return defaultScanFirstEntryTimeout
}

// listTopLevelForScan lists the source root for a scan. A sync task bounds the
// wait for the first entry, because a silent root moves it to a recursive
// manifest. Landing and insight have no manifest path, so for them a timeout
// would only fall back to one whole-root shard; they keep waiting for the full
// listing.
func (s *Server) listTopLevelForScan(ctx context.Context, task *model.Task, client workerOperations, fs string) (rclonemodel.TopLevelListing, error) {
	if scanner, ok := client.(scanTopLevelLister); ok && task.TaskType == model.TaskTypeSync {
		return scanner.ListTopLevelForScan(ctx, fs, "", s.scanFirstEntryTimeout())
	}
	return client.ListTopLevel(ctx, fs, "")
}

// maxTopLevelEntriesForScan mirrors the Agent's own cap
// (agent.maxTopLevelEntries). The Agent is the side that decides the listing
// was truncated; this constant only appears in the log line explaining what a
// truncated result means for the scan.
const maxTopLevelEntriesForScan = 200_000

// createWholeRootShard plans a single shard covering the entire source root.
//
// This is the fallback when the root holds too many entries to derive a shard
// plan from: a flat directory with millions of files cannot be split by
// subdirectory, and enumerating it is exactly what overran the control plane.
// A shard with neither Dirs nor Paths carries no filter, so the Worker copies
// the whole tree with rclone's own streaming walk. It gives up per-directory
// parallelism, which such a source does not offer anyway; list_first_copy is
// the parallel option.
func (s *Server) createWholeRootShard(ctx context.Context, task *model.Task, srcFs string) (*scanSummary, error) {
	sh := &model.Shard{
		ID:     newID("shard"),
		TaskID: task.ID,
		// Relative to the source root; empty is the root itself, like the
		// root-file shards. The shard carries no filter.
		PathPrefix: "",
		Status:     model.ShardStatusPending,
		CreatedAt:  time.Now(),
		UpdatedAt:  time.Now(),
	}
	if err := s.Store.CreateShard(sh); err != nil {
		s.logCtx(ctx).Error("scan: create whole-root shard failed",
			zap.String("task_id", task.ID),
			zap.String("shard_id", sh.ID),
			logging.Err(err),
		)
		return nil, fmt.Errorf("create whole-root shard %s: %w", sh.ID, err)
	}
	s.logCtx(ctx).Info("scan: whole-root shard covers fs",
		zap.String("task_id", task.ID),
		zap.String("shard_id", sh.ID),
		zap.String("fs", srcFs),
	)
	s.publishTaskUpdated(task)
	return &scanSummary{New: 1}, nil
}

// doScanFileList creates shards from task.FilterPaths in batches of
// FilesPerShard (default 500,000), skipping diff. Each shard carries the paths
// inline and the Agent turns them into IncludeRule entries: user-supplied paths
// are not stat-checked and may name directories, and a --files-from-raw entry
// that names a directory does not recurse. KnownFiles therefore stays false.
func (s *Server) doScanFileList(ctx context.Context, task *model.Task) (*scanSummary, error) {
	files := task.FilterPaths
	batchSize := task.FilesPerShard
	if batchSize <= 0 {
		batchSize = defaultFilesPerShard
	}
	// Capacity planning is task-scoped and only applies when the task opted in;
	// zero keeps the count-based split.
	if planned := s.planInlineShards(ctx, task); planned > 0 {
		batchSize = planned
	}
	// Inline file_list keeps IncludeRule, so every path costs two rules and the
	// whole tree is walked per shard. Cap the per-shard path count after the
	// planner: 5,000 paths = 10,000 rules, well below the 26,806-rule incident.
	// doScanFileList is only reached for a file_list task, so an explicit
	// FilesPerShard above the cap is clamped here too.
	if batchSize > maxInlineFileListPathsPerShard {
		batchSize = maxInlineFileListPathsPerShard
	}

	var shardCount, offset int
	for _, batch := range batchPaths(files, batchSize, inlineBatchBytes()) {
		end := offset + len(batch)
		prefix := fmt.Sprintf("files[%d-%d]", offset, end-1)
		sh := &model.Shard{
			ID:         newID("shard"),
			TaskID:     task.ID,
			PathPrefix: prefix,
			Paths:      batch,
			Status:     model.ShardStatusPending,
			// FilterPaths is the exact file list; len(batch) is the
			// precise denominator, matching the manifest-import prefill.
			TotalFiles: int64(len(batch)),
			CreatedAt:  time.Now(),
			UpdatedAt:  time.Now(),
		}
		if err := s.Store.CreateShard(sh); err != nil {
			s.logCtx(ctx).Error("scan: create shard failed",
				zap.String("task_id", task.ID),
				zap.String("shard_id", sh.ID),
				logging.Err(err),
			)
			return nil, fmt.Errorf("create shard %s: %w", sh.ID, err)
		}
		shardCount++
		offset = end
	}

	s.logCtx(ctx).Info("scan: file_list shard plan",
		zap.String("task_id", task.ID),
		zap.Int("shards", shardCount),
		zap.Int("files", len(files)),
		zap.Int("batch_size", batchSize),
	)

	if shardCount == 0 {
		s.finalizeScanTask(task, model.TaskStatusCompleted)
	} else {
		s.publishTaskUpdated(task)
	}
	return &scanSummary{New: len(files)}, nil
}

var lastIDTimestamp atomic.Int64

// newID generates a sortable, prefix-tagged identifier. Some platforms expose
// a coarser clock than UnixNano, so the atomic timestamp prevents collisions
// when a scan creates many shards in the same clock tick.
func newID(prefix string) string {
	now := time.Now().UnixNano()
	for {
		previous := lastIDTimestamp.Load()
		if now <= previous {
			now = previous + 1
		}
		if lastIDTimestamp.CompareAndSwap(previous, now) {
			return fmt.Sprintf("%s_%d", prefix, now)
		}
	}
}

// newShareToken returns a cryptographically random, URL-safe token used for
// read-only task share links.
func newShareToken() (string, error) {
	b := make([]byte, 32)
	if _, err := cryptorand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

// shareTokenMatches compares a stored token against one supplied by a request
// in constant time. An empty stored or provided token never matches, so an
// unshared task cannot be opened with an empty ?share= parameter.
func shareTokenMatches(stored, provided string) bool {
	if stored == "" || provided == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(stored), []byte(provided)) == 1
}

// StartProgressBroadcaster starts a background goroutine that polls
// rclone workers for live transfer progress of running shards, then
// pushes aggregated per-task progress events to all connected SSE
// clients via the Hub. This replaces client-side polling entirely:
// the browser just listens for "task_progress" events.
//
// Interval controls how often rclone is queried (e.g. 3s). The
// goroutine stops when ctx is cancelled.
func (s *Server) StartProgressBroadcaster(ctx context.Context, interval time.Duration) {
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				// Multi-replica: only one instance broadcasts per tick.
				// Concurrent broadcasts from every replica interleave
				// snapshots taken at different instants, so clients see
				// progress jitter (e.g. 98%↔99%).
				if !s.Hub.TryLockPeriodic(ctx, "progress-broadcast", 2*interval) {
					continue
				}
				s.broadcastProgress(ctx)
			}
		}
	}()
}

// manifestProgressComplete reports whether a manifest task's split/import is
// fully settled. It is the precondition for trusting task-level weighted
// denominators (prefilled or sampled): until every shard of the manifest
// exists, a finished first shard would read as 100% before the remaining
// shards are even created. Three guards:
//   - importing/canceling status covers the local streaming import, which
//     persists ManifestShards incrementally every 100 shards, so a plain
//     shard-count comparison would turn true mid-import;
//   - an in-flight async import goroutine (manifestImports) covers re-split
//     windows and races between status promotion and cleanup;
//   - strict equality never treats a late or extra shard as "complete" —
//     a shard count above the recorded total keeps the conservative
//     shard-count tier instead of trusting partial weighted denominators.
//
// Non-manifest tasks are always considered complete.
func (s *Server) manifestProgressComplete(task *model.Task) bool {
	if !task.ManifestMode {
		return true
	}
	if task.Status == model.TaskStatusImporting || task.Status == model.TaskStatusCanceling {
		return false
	}
	if _, active := s.manifestImports.Load(task.ID); active {
		return false
	}
	return task.ManifestShards > 0 && task.ShardsTotal == task.ManifestShards
}

// shardTransferProgress returns the progress of one shard as a ratio in
// [0,1]. A shard that has not started (pending, or an active shard without a
// first sample) contributes 0. Succeeded shards are authoritative at 100%,
// including shards that finished before rclone emitted a denominator sample.
// For explicit file lists the file denominator is exact and preferred;
// directory/all-files shards prefer bytes because both file and byte totals
// are only rolling samples there. The remaining available denominator is a
// fallback for either kind of shard.
func shardTransferProgress(shard *model.Shard, preferFiles bool) float64 {
	// Non-running shards are waiting for dispatch/recovery. Their counters may
	// describe an older attempt and must not contribute to this run's average.
	switch shard.Status {
	case model.ShardStatusPending, model.ShardStatusAssigned,
		model.ShardStatusDispatched, model.ShardStatusUnknown:
		return 0
	}
	if shard.Status == model.ShardStatusSucceeded {
		return 1
	}

	bytesDone := shard.BytesDonePrev + shard.BytesDone
	filesDone := shard.FilesDonePrev + shard.FilesDone
	ratio := func(done, total int64) (float64, bool) {
		if total <= 0 {
			return 0, false
		}
		value := float64(done) / float64(total)
		if value < 0 {
			return 0, true
		}
		if value > 1 {
			return 1, true
		}
		return value, true
	}
	if preferFiles {
		if value, ok := ratio(filesDone, shard.TotalFiles); ok {
			return value
		}
	}
	if value, ok := ratio(bytesDone, shard.TotalBytes); ok {
		return value
	}
	if value, ok := ratio(filesDone, shard.TotalFiles); ok {
		return value
	}
	return 0
}

// averageShardTransferProgress treats every currently created shard equally.
// This intentionally differs from the byte/file weighted denominator: queued
// shards are included as zero instead of disappearing from the denominator,
// so a task cannot reach 100% while work is still waiting for dispatch.
func averageShardTransferProgress(shards []*model.Shard, preferFiles bool) int {
	if len(shards) == 0 {
		return 0
	}
	var total float64
	for _, shard := range shards {
		total += shardTransferProgress(shard, preferFiles)
	}
	pct := int(total * 100 / float64(len(shards)))
	if pct < 0 {
		return 0
	}
	if pct > 100 {
		return 100
	}
	return pct
}

// taskDenominatorTrusted reports whether the task's aggregated file
// denominator (task.TotalFiles) is fit to expose via the Task API. The
// GET/List handlers zero it out on false (omitempty hides the field) so a
// rolling sample is not presented as an exact file statistic. Percentage
// display is independent and uses the task's canonical progress_pct.
func (s *Server) taskDenominatorTrusted(task *model.Task) bool {
	if task.TaskType == model.TaskTypeInsight {
		// Insight tasks are directory-size scans, not transfers; their
		// counters follow their own semantics. Keep the previous exposure.
		return true
	}
	if task.ManifestMode {
		// A settled file_list manifest's aggregate comes from manifest_lines
		// (see model.Task.ManifestFileTotal), so it no longer depends on the
		// per-shard samples. A historical shard that finished before its
		// first sample has total_files 0 yet must not hide the denominator:
		// REST would otherwise disagree with the SSE broadcast, which prefers
		// manifest_lines whenever the split is complete.
		if _, ok := task.ManifestFileTotal(); ok {
			return s.manifestProgressComplete(task)
		}
		// Otherwise fall back to the per-shard samples, exactly like the SSE
		// aggregation: rows without an authoritative line count (legacy
		// manifests) can only be exposed when every shard sampled one.
		// dir_list manifests keep rolling sampled denominators and stay
		// hidden because their lines count directories.
		return task.FilterType == model.FilterFileList &&
			s.manifestProgressComplete(task) &&
			s.Store.ShardDenominatorsExact(task.ID)
	}
	// Non-manifest tasks: dir_list / all-files / bidirectional diff shard
	// by directory listing, so the aggregate file denominator is a rolling
	// rclone sample — hide it. Plain file_list scan tasks (explicit
	// FilterPaths) get the exact prefill, but shards created by historical
	// versions may lack it; require the same counter-only exactness check
	// as the manifest branch before exposing the aggregate.
	return task.FilterType == model.FilterFileList && (task.FilterPathsCount > 0 || len(task.FilterPaths) > 0) &&
		s.Store.ShardDenominatorsExact(task.ID)
}

// taskWithManifestDenominator returns task with TotalFiles replaced by the
// authoritative manifest line count when this is a committed file_list
// manifest, so task_updated carries the new denominator from the commit
// itself instead of a stale persisted snapshot. The predicate is deliberately
// just ManifestFileTotal: the commit paths publish this event from inside the
// import goroutine, before its deferred registry cleanup, so
// manifestProgressComplete still reports "in progress" there. An in-flight
// producer registration does not make an already-committed manifest's line
// count less exact. Other tasks keep the snapshot's value (including a
// rolling sampled aggregate): task_updated has never applied the API's
// exactness gate, and changing that is not this fix's job.
func (s *Server) taskWithManifestDenominator(task *model.Task) *model.Task {
	if task == nil {
		return nil
	}
	lines, ok := task.ManifestFileTotal()
	if !ok {
		return task
	}
	clone := *task
	clone.TotalFiles = lines
	return &clone
}

// taskWithExposedDenominator returns a copy of task carrying the TotalFiles
// value a GET/List response should expose (zero hides it via omitempty). A
// settled file_list manifest's denominator is recomputed from manifest_lines
// instead of reading the denormalized tasks.total_files column, so a response
// never depends on the background reconcile having run since the last commit,
// rescan or deploy. Other tasks keep the stored aggregate when the exactness
// gate trusts it. Shard counts are zeroed only for an unsettled manifest,
// where they are the frontend's last percentage fallback.
func (s *Server) taskWithExposedDenominator(task *model.Task) *model.Task {
	clone := *task
	clone.TotalFiles = 0
	if s.taskDenominatorTrusted(task) {
		clone.TotalFiles = task.TotalFiles
		if lines, ok := task.ManifestFileTotal(); ok {
			clone.TotalFiles = lines
		}
	} else if task.ManifestMode && !s.manifestProgressComplete(task) {
		clone.ShardsDone = 0
		clone.ShardsTotal = 0
	}
	return &clone
}

// TaskProgressEvent is the payload of the "task_progress" SSE event.
// Progress is computed primarily from shard completion counts (works
// regardless of rclone version); bytes/speed are added as an enhancement
// when rclone core/stats returns data.
type TaskProgressEvent struct {
	TaskID        string  `json:"task_id"`
	Speed         float64 `json:"speed"`
	Transferred   int64   `json:"transferred"`
	Total         int64   `json:"total"`
	Pct           int     `json:"pct"`
	Files         int64   `json:"files"`
	TotalFiles    int64   `json:"total_files"`
	Errors        int64   `json:"errors"`
	ShardsDone    int     `json:"shards_done"`
	ShardsTotal   int     `json:"shards_total"`
	ShardsRunning int     `json:"shards_running"`
	ShardsFailed  int     `json:"shards_failed"`
}

// liveShardSpeed is the task-level throughput (bytes/sec) of a running task:
// the sum of the latest agent-reported speed of every in-flight shard. It is
// the single definition shared by the SSE task_progress event and the REST
// task detail, so both surfaces agree from the first render.
func liveShardSpeed(shards []*model.Shard) float64 {
	var speed float64
	for _, shard := range shards {
		if shard.Status.IsActive() {
			speed += shard.AvgSpeed
		}
	}
	return speed
}

// shardProgressContribution returns the file-count numerator and denominator a
// shard contributes to task progress. A succeeded shard contributes its whole
// assigned file set to both sides: rclone exiting 0 means every listed file was
// either copied or skipped/filtered, so the shard is fully processed. Keeping
// num == den for that status also stops legacy rows whose FilesDone overshot a
// bad sampled TotalFiles from pushing the ratio above 100%.
func shardProgressContribution(shard *model.Shard) (num, den int64) {
	numFiles := shard.FilesDonePrev + shard.FilesDone
	switch {
	case shard.Status == model.ShardStatusPending:
		return shard.FilesDonePrev, shard.FilesDonePrev + shard.TotalFiles
	case shard.Status.IsActive():
		if shard.TotalFiles == 0 {
			return 0, 0
		}
		return numFiles, shard.FilesDonePrev + shard.TotalFiles
	case shard.Status == model.ShardStatusSucceeded:
		if shard.TotalFiles == 0 {
			return numFiles, numFiles
		}
		// A succeeded shard is fully processed: skipped files count toward the
		// percentage. Legacy rows whose FilesDone overshot a bad sampled
		// TotalFiles use the larger value on both sides so that real progress
		// reported by rclone is not discarded; the manifest total overrides the
		// aggregate denominator where this matters.
		total := shard.TotalFiles
		if shard.FilesDone > total {
			total = shard.FilesDone
		}
		return shard.FilesDonePrev + total, shard.FilesDonePrev + total
	default: // failed, canceled, interrupted
		if shard.TotalFiles == 0 {
			return numFiles, numFiles
		}
		return numFiles, shard.FilesDonePrev + shard.TotalFiles
	}
}

func (s *Server) broadcastProgress(ctx context.Context) {
	tasks := store.FilteredTaskSummaries(s.Store, store.TaskSummaryFilter{
		Statuses: []model.TaskStatus{model.TaskStatusRunning, model.TaskStatusCanceling},
	})
	for _, task := range tasks {
		// Summaries replace paths/dirs with '[]': the broadcast only needs
		// status counters and speed, and full rows for a large manifest task
		// (round9: ~13MB) made every tick a multi-megabyte query.
		shards, _, err := s.Store.ListShardSummariesByTaskPage(task.ID, 0, 0, nil, "", "")
		if err != nil {
			// Skip this task's progress tick rather than publish an empty
			// payload; the next tick retries.
			s.logCtx(ctx).Warn("progress broadcast: reading shard summaries failed",
				zap.String("task_id", task.ID),
				logging.Err(err),
			)
			continue
		}
		if len(shards) == 0 {
			// Tasks that use per-file copyfile (via doScan) publish their own
			// progress events; don't overwrite them with empty payloads here.
			continue
		}

		// Shard-count based progress — always works, no external dependency.
		var done, running, failed int
		for _, shard := range shards {
			switch shard.Status {
			case model.ShardStatusSucceeded:
				done++
			case model.ShardStatusFailed, model.ShardStatusCanceled, model.ShardStatusInterrupted:
				failed++
			default:
				if shard.Status.IsActive() {
					running++
				}
			}
		}
		total := len(shards)

		// Agent progress events are already durable on each Shard, so task
		// progress aggregation never calls rclone directly. Byte and file
		// denominators are best-effort live samples (core/stats
		// totalBytes/totalTransfers), so a shard can report work with no
		// denominator at all (e.g. finished before the first sample).
		// Numerator and denominator therefore come from the same per-shard
		// decision: with a sampled denominator both sides count exactly;
		// without one a finished shard counts as fully done on both sides
		// (it is) and a running shard stays invisible until its first
		// sample arrives.
		// An unsampled non-terminal shard poisons its denominator: its
		// unknown size is missing from the sum, so weighting by bytes/files
		// would inflate the percentage (worst case 100% while shards are
		// still running). Those shards set the matching blocked flag and the
		// pct selection below skips that denominator entirely.
		totalSpeed := liveShardSpeed(shards)
		var bytesDone, bytesTotal int64
		var files, filesProcessed, totalFiles, errCount int64
		var bytesBlocked, filesBlocked bool
		// `files` stays the copied count used by TaskProgressEvent.Files.
		// `filesProcessed`/`totalFiles` come from shardProgressContribution:
		// a succeeded file_list shard contributes its whole assigned set, so
		// files skipped by the conflict policy or filtered out still advance
		// the percentage without changing files_done.
		filesExact := true
		for _, shard := range shards {
			numBytes := shard.BytesDonePrev + shard.BytesDone
			numFiles := shard.FilesDonePrev + shard.FilesDone
			switch {
			case shard.Status == model.ShardStatusPending:
				files += shard.FilesDonePrev
			case shard.Status.IsActive():
				if shard.TotalFiles > 0 {
					files += numFiles
				}
			default:
				files += numFiles
			}
			switch {
			case shard.Status == model.ShardStatusPending:
				bytesDone += shard.BytesDonePrev
				bytesTotal += shard.BytesDonePrev + shard.TotalBytes
				if shard.TotalBytes == 0 {
					bytesBlocked = true
				}
			case shard.Status.IsActive():
				if shard.TotalBytes > 0 {
					bytesDone += numBytes
					bytesTotal += shard.BytesDonePrev + shard.TotalBytes
				} else {
					bytesBlocked = true
				}
			default:
				if shard.TotalBytes > 0 {
					bytesDone += numBytes
					bytesTotal += shard.BytesDonePrev + shard.TotalBytes
				} else {
					bytesDone += numBytes
					bytesTotal += numBytes
				}
			}
			num, den := shardProgressContribution(shard)
			filesProcessed += num
			totalFiles += den
			if shard.TotalFiles == 0 {
				filesExact = false
				if shard.Status == model.ShardStatusPending || shard.Status.IsActive() {
					filesBlocked = true
				}
			}
		}

		// A settled file_list manifest knows its exact file denominator from
		// the manifest split. Prefer it over the shard sum: shards created
		// before the per-shard prefill carry rclone's rolling
		// core/stats totalTransfers, which can undershoot the real line count
		// and publish more files done than total (e.g. 636,374/12,215 for a
		// 1,262,581-line manifest). dir_list manifests count directories in
		// ManifestLines and keep the sampled sum, and an unsettled split has
		// no trustworthy manifest total yet.
		complete := s.manifestProgressComplete(task)
		if lines, ok := task.ManifestFileTotal(); ok && complete {
			totalFiles = lines
		}

		// pct selection is four-tier:
		//   - A manifest task whose split/import is not settled yet trusts
		//     only shard counts: file and byte denominators are partial
		//     samples at best, and the first finished shard would otherwise
		//     read as 100% before later shards even exist.
		//   - file_list tasks (settled manifest imports and plain scan tasks
		//     with explicit FilterPaths, which doScanFileList prefills the
		//     same way) prefer the exact file denominator (manifest line
		//     count / FilterPaths batch, stable across the run) but only
		//     when every shard carries one (filesExact) — a shard that
		//     never sampled would otherwise fold its own files_done into
		//     the aggregate and inflate the percentage; bytes stay a
		//     StatBox display value and no longer drive pct.
		//   - Directory-sliced transfer tasks (dir_list manifests, all-files,
		//     and bidirectional diff) drive pct with the
		//     equal-weight average of shard progress: waiting shards contribute
		//     0%, while running shards use their available sample. Their file
		//     denominator is a rolling rclone sample (files are discovered one
		//     HEAD at a time) and the byte denominator grows with it, so either
		//     weighted ratio can jump ahead of reality or regress mid-run.
		//   - Insight scans retain their independent byte/file scan semantics.
		// A denominator with unsampled non-terminal shards is skipped (the
		// blocked flags above); the shard-average tier keeps working when no
		// sampled denominators exist at all. Integer division matches the
		// frontend's floor-based fallbacks; the clamp only guards a sampling
		// race where rclone briefly reports more done than planned.
		shardAveragePct := averageShardTransferProgress(shards,
			task.TaskType != model.TaskTypeInsight && task.FilterType == model.FilterFileList)
		pct := 0
		switch {
		case task.ManifestMode && !complete:
			// Shards stream in while the split/import runs: `total` counts
			// shards created so far, not the final count, so done/total reads
			// 1/1 = 100% as soon as the first shard finishes. The local
			// streaming import persists ManifestShards incrementally, so while
			// finished shards strictly trail the persisted count,
			// done/ManifestShards is a true lower-bound ratio. Otherwise
			// (remote split with ManifestShards still 0, or a transient
			// catch-up window) no trustworthy ratio exists — progress stays
			// at 0% until the split settles. Failed/canceled shards stay
			// reported separately either way.
			if task.ManifestShards > 0 {
				pct = done * 100 / task.ManifestShards
			}
		case task.TaskType != model.TaskTypeInsight && task.FilterType == model.FilterFileList && filesExact && (!task.ManifestMode || complete):
			if totalFiles > 0 {
				pct = int(filesProcessed * 100 / totalFiles)
			}
		case task.TaskType != model.TaskTypeInsight && task.FilterType != model.FilterFileList:
			// Directory-sliced transfer tasks: average each shard's transfer
			// progress, including pending shards as zero.
			pct = shardAveragePct
		case bytesTotal > 0 && !bytesBlocked:
			pct = int(bytesDone * 100 / bytesTotal)
		case totalFiles > 0 && !filesBlocked:
			pct = int(files * 100 / totalFiles)
		case total > 0:
			// Progress reflects completed shards only; failed/canceled shards
			// are reported separately so a partially-failed task is not shown
			// as 100%. Insight keeps its historical shard-count fallback when
			// neither scan denominator is available; transfer tasks use the
			// equal-weight average rather than dropping waiting shards.
			if task.TaskType == model.TaskTypeInsight {
				pct = done * 100 / total
			} else {
				pct = shardAveragePct
			}
		}
		if pct > 100 {
			pct = 100
		}
		allSucceeded := total > 0
		for _, shard := range shards {
			if shard.Status != model.ShardStatusSucceeded {
				allSucceeded = false
				break
			}
		}
		// A sampled running/failed shard can momentarily report done == total.
		// Never let that observation masquerade as a completed task; only an
		// all-succeeded shard set is allowed to publish 100%.
		if pct >= 100 && ((!allSucceeded) || (task.ManifestMode && !complete)) {
			pct = 99
		}
		effectivePct, err := s.Store.UpdateTaskProgressMax(task.ID, task.ProgressEpoch, pct)
		if err != nil {
			// The task may have entered a new execution epoch after ListTasks
			// returned this snapshot. Drop this stale broadcast rather than
			// publishing an old run's progress into the new run.
			s.logCtx(ctx).Warn("progress: skip stale task",
				zap.String("task_id", task.ID),
				zap.Int64("epoch", task.ProgressEpoch),
				logging.Err(err),
			)
			continue
		}

		s.Hub.Publish(EventTaskProgress, TaskProgressEvent{
			TaskID:        task.ID,
			Speed:         totalSpeed,
			Transferred:   bytesDone,
			Total:         bytesTotal,
			Pct:           effectivePct,
			Files:         files,
			TotalFiles:    totalFiles,
			Errors:        errCount,
			ShardsDone:    done,
			ShardsTotal:   total,
			ShardsRunning: running,
			ShardsFailed:  failed,
		})
	}
}

// ── Remote registry ───────────────────────────────────────────────

// ResolveFs resolves a task filesystem spec to a rclone-usable connection
// string. If fs is in "remoteName:path" form and remoteName matches a
// registered Remote, it is replaced with an inline rclone connection string
// (:type,key=val,...:path). Otherwise fs is returned unchanged so that
// native rclone remotes and bare paths continue to work.
func (s *Server) ResolveFs(fs string) string {
	colon := strings.Index(fs, ":")
	if colon <= 0 {
		return fs // bare local path or empty
	}
	remoteName := fs[:colon]
	path := fs[colon+1:]
	r, ok := s.Store.GetRemoteByName(remoteName)
	if !ok {
		return fs // not a dataflux remote — pass through
	}
	if r.Type == "local" {
		resolved := r.ResolveTaskPath(path)
		if resolved == "" {
			return "/"
		}
		return resolved
	}
	// 非 local 远端（S3 等）已通过 config/create 推送到工作节点的 rclone.conf，
	// 直接使用远端名即可；内联连接串在 endpoint 含 ":" 等特殊字符时会解析失败。
	return fs
}

// RewriteCopyFsForRegion applies one scheduler-selected transfer mode. Each
// mode defines endpoint roles explicitly, so SFTP optimization cannot
// accidentally localize both sides; direct-local remains an explicit mode.
func (s *Server) RewriteCopyFsForRegion(srcFs, dstFs, srcRemote, dstRemote, workerRegion string, mode scheduler.TransferMode) (string, string, error) {
	var err error
	switch mode {
	case scheduler.TransferModeDestinationLocal:
		srcFs, err = s.rewriteFsToNetwork(srcFs, srcRemote)
		if err != nil {
			return "", "", fmt.Errorf("make source network-accessible: %w", err)
		}
		dstFs, err = s.rewriteFsToLocal(dstFs, dstRemote, workerRegion)
		if err != nil {
			return "", "", fmt.Errorf("make destination local: %w", err)
		}
	case scheduler.TransferModeSourceLocal:
		srcFs, err = s.rewriteFsToLocal(srcFs, srcRemote, workerRegion)
		if err != nil {
			return "", "", fmt.Errorf("make source local: %w", err)
		}
		if dstFs != "" {
			dstFs, err = s.rewriteFsToNetwork(dstFs, dstRemote)
			if err != nil {
				return "", "", fmt.Errorf("make destination network-accessible: %w", err)
			}
		}
	case scheduler.TransferModeRemote:
		srcFs, err = s.rewriteFsToNetwork(srcFs, srcRemote)
		if err != nil {
			return "", "", fmt.Errorf("make source network-accessible: %w", err)
		}
		if dstFs != "" {
			dstFs, err = s.rewriteFsToNetwork(dstFs, dstRemote)
			if err != nil {
				return "", "", fmt.Errorf("make destination network-accessible: %w", err)
			}
		}
	case scheduler.TransferModeDirectLocal:
		srcFs, err = s.rewriteFsToLocal(srcFs, srcRemote, workerRegion)
		if err != nil {
			return "", "", fmt.Errorf("make source local: %w", err)
		}
		dstFs, err = s.rewriteFsToLocal(dstFs, dstRemote, workerRegion)
		if err != nil {
			return "", "", fmt.Errorf("make destination local: %w", err)
		}
	default:
		return "", "", fmt.Errorf("unsupported transfer mode %q", mode)
	}
	return srcFs, dstFs, nil
}

// rewriteFsToLocal makes one endpoint worker-local. remoteName is the
// authoritative identity of the side (from the task's SourceFS/DestinationFS); the
// resolved fs may be an ambiguous bare path shared by remotes in different
// regions, so when a name is present the region is decided by the named remote,
// not by reverse path lookup. remoteName == "" (a bare task path with no remote
// identity) falls back to the colon/path-based resolution.
func (s *Server) rewriteFsToLocal(fs, remoteName, workerRegion string) (string, error) {
	workerRegion = strings.TrimSpace(workerRegion)
	if remoteName != "" {
		remote, ok := s.Store.GetRemoteByName(remoteName)
		if !ok {
			return "", fmt.Errorf("remote %q not found for local rewrite of %q", remoteName, fs)
		}
		if remote.Type != "local" {
			return "", fmt.Errorf("remote %q (type %s) has no worker-local representation", remoteName, remote.Type)
		}
		region := strings.TrimSpace(remote.Params[dmRegionParamKey])
		if region != "" && region != workerRegion {
			return "", fmt.Errorf("local path %q belongs to region %q, worker is in %q", fs, region, workerRegion)
		}
		return fs, nil
	}

	colon := strings.IndexByte(fs, ':')
	if colon > 0 {
		remote, ok := s.Store.GetRemoteByName(fs[:colon])
		if !ok || !remote.FileSystemSFTPEnabled() {
			return "", fmt.Errorf("filesystem %q has no worker-local representation", fs)
		}
		if local, ok := s.sftpPathToLocal(remote, fs[colon+1:], workerRegion); ok {
			return local, nil
		}
		return "", fmt.Errorf("SFTP remote %q is not local to worker region %q", remote.Name, workerRegion)
	}

	localRegion, known := s.localRegionForResolvedPath(fs)
	if known && localRegion != "" && localRegion != workerRegion {
		return "", fmt.Errorf("local path %q belongs to region %q, worker is in %q", fs, localRegion, workerRegion)
	}
	return fs, nil
}

// rewriteFsToNetwork makes one endpoint network-accessible. A side already in
// "remote:path" form (e.g. S3) is returned unchanged. With a remote name, a
// filesystem remote with SFTP enabled becomes "<remoteName>:<path>" over its
// own rclone sftp backend; the name (not a path lookup) decides which backend,
// so two remotes sharing a mount path in different regions never collide.
// remoteName == "" falls back to the path-based region/SFTP lookup.
func (s *Server) rewriteFsToNetwork(fs, remoteName string) (string, error) {
	if strings.IndexByte(fs, ':') > 0 {
		return fs, nil
	}
	// Decide the owning region. With a name it comes from the named remote, so a
	// path shared by remotes in different regions resolves unambiguously; without
	// one, fall back to reverse-looking the region up from the resolved path.
	var localRegion string
	if remoteName != "" {
		remote, ok := s.Store.GetRemoteByName(remoteName)
		if !ok {
			return "", fmt.Errorf("remote %q not found for network rewrite of %q", remoteName, fs)
		}
		// A remote that is itself reachable over SFTP exposes its own path
		// directly; the name picks the backend, so no path lookup is involved.
		if remote.FileSystemSFTPEnabled() {
			out := remote.Name + ":" + fs
			s.log().Debug("resolve: local path converted to sftp remote path",
				zap.String("path", fs),
				zap.String("remote", remote.Name),
				zap.String("out", out),
			)
			return out, nil
		}
		localRegion = strings.TrimSpace(remote.Params[dmRegionParamKey])
		if localRegion == "" {
			return "", fmt.Errorf("local path %q (remote %q) has no region metadata", fs, remoteName)
		}
	} else {
		var ok bool
		localRegion, ok = s.localRegionForResolvedPath(fs)
		if !ok || localRegion == "" {
			return "", fmt.Errorf("local path %q has no region metadata", fs)
		}
	}

	// A plain local remote has no SFTP backend of its own: expose the path
	// through a co-located SFTP remote in the same (name-pinned) region.
	remote, out, ok := s.sftpRemoteCoveringPath(fs, localRegion)
	if !ok {
		return "", fmt.Errorf("local path %q has no SFTP equivalent in region %q", fs, localRegion)
	}
	s.log().Debug("resolve: local path converted to sftp remote path",
		zap.String("path", fs),
		zap.String("remote", remote.Name),
		zap.String("out", out),
		zap.String("region", localRegion),
	)
	return out, nil
}

// ResolveManifestStagingPath exposes an Agent-generated worker_dir file
// through an SFTP remote in the producer region. The transfer Agent uses this
// only after its local stat of the original absolute path fails.
func (s *Server) ResolveManifestStagingPath(manifestPath, producerRegion string) (string, error) {
	manifestPath = strings.TrimSpace(manifestPath)
	producerRegion = strings.TrimSpace(producerRegion)
	if !filepath.IsAbs(manifestPath) {
		return "", fmt.Errorf("manifest path %q is not absolute", manifestPath)
	}
	if producerRegion == "" {
		return "", fmt.Errorf("manifest producer region is empty")
	}
	_, out, ok := s.sftpRemoteCoveringPath(manifestPath, producerRegion)
	if !ok {
		return "", fmt.Errorf("manifest path %q has no SFTP mapping in producer region %q", manifestPath, producerRegion)
	}
	return out, nil
}

func (s *Server) localRegionForResolvedPath(fs string) (string, bool) {
	var bestRegion string
	var bestRootLen int
	for _, remote := range s.Store.ListRemotes() {
		if remote.Type != "local" || remote.Params == nil {
			continue
		}
		for _, root := range localRemoteRoots(remote) {
			if _, ok := pathBelowRoot(fs, root); !ok {
				continue
			}
			if len(root) > bestRootLen {
				bestRootLen = len(root)
				bestRegion = strings.TrimSpace(remote.Params[dmRegionParamKey])
			}
		}
	}
	return bestRegion, bestRootLen > 0
}

// sftpRemoteCoveringPath finds the SFTP-enabled filesystem remote in the given
// region whose mount point covers the local path fs, returning the remote and
// the equivalent SFTP path. The SFTP server exposes each mount point at the same
// absolute path, so the SFTP path equals fs itself; only the covering mount
// point (longest match wins, ties by remote name) decides which remote serves
// it. ok is false when no remote covers the path.
func (s *Server) sftpRemoteCoveringPath(fs, region string) (*model.Remote, string, bool) {
	var best *model.Remote
	var bestRootLen int
	for _, remote := range s.Store.ListRemotes() {
		if !remote.FileSystemSFTPEnabled() {
			continue
		}
		if remote.Params == nil || strings.TrimSpace(remote.Params[dmRegionParamKey]) != region {
			continue
		}
		for _, mountPoint := range remote.MountPoints {
			if _, ok := pathBelowRoot(fs, mountPoint); !ok {
				continue
			}
			rootLen := len(normalizeRoot(mountPoint))
			if best == nil || rootLen > bestRootLen || (rootLen == bestRootLen && remote.Name < best.Name) {
				best = remote
				bestRootLen = rootLen
			}
		}
	}
	if best == nil {
		return nil, "", false
	}
	// Self-mapping: the SFTP server path is the same absolute path as fs.
	return best, best.Name + ":" + fs, true
}

// sftpPathToLocal degrades an SFTP path on remote r back to a worker-local path
// when the worker is in r's region and the path falls under one of r's mount
// points. The SFTP server exposes each mount point at the same absolute path, so
// the local path equals remotePath itself; we only confirm a mount point covers
// it (longest match wins is irrelevant since the result is identity).
func (s *Server) sftpPathToLocal(r *model.Remote, remotePath, workerRegion string) (string, bool) {
	remoteRegion := strings.TrimSpace(r.Params[dmRegionParamKey])
	if remoteRegion == "" || strings.TrimSpace(workerRegion) != remoteRegion {
		return "", false
	}
	for _, mountPoint := range r.MountPoints {
		if _, ok := pathBelowRoot(remotePath, mountPoint); ok {
			s.log().Warn("resolve: sftp remote degraded to local path",
				zap.String("remote", r.Name),
				zap.String("path", remotePath),
				zap.String("region", workerRegion),
			)
			return remotePath, true
		}
	}
	return "", false
}

func localRemoteRoots(remote *model.Remote) []string {
	seen := make(map[string]struct{})
	var roots []string
	add := func(root string) {
		root = strings.TrimSpace(root)
		if root == "" {
			return
		}
		root = normalizeRoot(root)
		if _, ok := seen[root]; ok {
			return
		}
		seen[root] = struct{}{}
		roots = append(roots, root)
	}
	if remote.Params != nil {
		add(remote.Params["root"])
	}
	for _, mountPoint := range remote.MountPoints {
		add(mountPoint)
	}
	return roots
}
func normalizeRoot(root string) string {
	root = strings.TrimSpace(root)
	if root == "" || root == "/" {
		return "/"
	}
	return strings.TrimRight(root, "/")
}

func pathBelowRoot(p, root string) (string, bool) {
	if p == "" || root == "" {
		return "", false
	}
	root = strings.TrimRight(root, "/")
	if root == "" {
		root = "/"
	}
	if root == "/" {
		if p == "/" {
			return "", true
		}
		if strings.HasPrefix(p, "/") {
			return strings.TrimLeft(p, "/"), true
		}
		return "", false
	}
	if p == root || p == root+"/" {
		return "", true
	}
	if strings.HasPrefix(p, root+"/") {
		return p[len(root)+1:], true
	}
	return "", false
}

func newRemoteID() string { return newID("remote") }

// ── Cron scheduler ────────────────────────────────────────────────────────────

const cronCheckInterval = time.Minute

// StartBackground starts the progress broadcaster, the Redis Pub/Sub
// event subscriber, and the cron scheduler that automatically triggers
// scans for tasks with a Schedule expression.
func (s *Server) StartBackground(ctx context.Context, progressInterval time.Duration) {
	s.Hub.Start(ctx)
	s.StartProgressBroadcaster(ctx, progressInterval)
	go s.runCronScheduler(ctx)
	go s.runPendingTaskDispatcher(ctx)
	go s.runResourceObservationMonitor(ctx)
	// Leader-only, like the other loops here: the "no in-process runner" test in
	// the sweep is a per-process map, so a standby would see every task as
	// orphaned and re-dispatch all of them.
	go s.runInsightResumeSweep(ctx)
	// Deletion is irreversible: the reconciliation loop only starts when the
	// deployment opts in (DATAFLUX_SERVER_MANIFEST_DIR_GC=true). Log the choice
	// in both directions so "is cleanup running?" is answerable from the logs.
	if s.ManifestDirGCEnabled {
		s.log().Info("manifest dir reconciliation enabled",
			zap.Duration("interval", manifestDirGCInterval),
			zap.Duration("initial_delay", manifestDirGCInitialDelay))
		go s.runManifestDirGC(ctx)
	} else {
		s.log().Info("manifest dir reconciliation disabled; set DATAFLUX_SERVER_MANIFEST_DIR_GC=true to enable")
	}
}

// runResourceObservationMonitor emits at most one worker_updated event per
// transition of state that changes without a worker row write: resource
// observation states and time-based mount warnings (snapshot expiry). Raw
// resource samples are deliberately not SSE events; the UI polls the compact
// worker summary instead.
func (s *Server) runResourceObservationMonitor(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	previous := make(map[string]string)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			previous = s.publishDerivedWorkerTransitions(previous, time.Now().UTC())
		}
	}
}

// publishDerivedWorkerTransitions returns the keys for the current workers so
// deleted workers drop out of the map instead of accumulating.
func (s *Server) publishDerivedWorkerTransitions(previous map[string]string, now time.Time) map[string]string {
	current := make(map[string]string, len(previous))
	for _, worker := range s.Store.ListWorkers() {
		if worker == nil {
			continue
		}
		key := strings.Join(s.workerMountWarnings(worker), "\x00")
		if s.ResourceStore != nil {
			if view, ok := s.ResourceStore.Get(worker.ID, now); ok {
				key += fmt.Sprintf("\x01%s|%s|%s|%s|%s|%d", view.SampleState, view.AvailabilityState, view.CoverageState, view.PressureState, view.RecoveringFrom, view.CollectionErrorCount)
			}
		}
		if old, exists := previous[worker.ID]; exists && old != key {
			s.PublishWorkerUpdated(worker.ID)
		}
		current[worker.ID] = key
	}
	return current
}

func (s *Server) runPendingTaskDispatcher(ctx context.Context) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.sweepOrphanedManifestImports(ctx)

			// Ensure worker capacity before picking up a task.
			if !s.Scheduler.HasCapacity() {
				continue
			}

			pendingTasks := s.Store.ListPendingTasks()
			if len(pendingTasks) == 0 {
				continue
			}

			// Pop the highest-priority normal task. The registry check remains as
			// a compatibility guard for an import started by an older in-process
			// caller; current manifest tasks use the durable importing status and
			// never appear in ListPendingTasks.
			var task *model.Task
			for _, t := range pendingTasks {
				if _, importing := s.manifestImports.Load(t.ID); importing {
					continue
				}
				// Delayed tasks ("start in N hours") must stay pending until their
				// scheduled start time. Picking one up early would flip it to running
				// while the scheduler withholds its shards (see drainPending), leaving
				// it stuck in running for the whole delay window.
				if t.ScheduledStartAt != nil && time.Now().Before(*t.ScheduledStartAt) {
					continue
				}
				task = t
				break
			}
			if task == nil {
				continue
			}
			s.logCtx(ctx).Info("task dispatcher: picking up pending task",
				zap.String("task_id", task.ID),
				zap.Int("priority", task.Priority),
			)

			// Scheduled/queued runs are not user requests, so — by design — they do
			// not re-run destination allowed_users validation; only the explicit
			// POST /api/tasks/{id}/scan path does. Do not add a permission lookup
			// here.
			// Lock for distributed mode so we don't start the same task concurrently
			if s.Locker != nil {
				unlock, err := s.Locker.Lock(ctx, task.ID, 30*time.Minute)
				if err != nil {
					continue // Another instance might have grabbed it
				}
				s.doScanAsyncAndUnlock(ctx, task, unlock)
			} else {
				s.doScanAsyncAndUnlock(ctx, task, func() {})
			}
		}
	}
}

// orphanManifestRestartTarget re-reads a task the dispatcher sweep saw in its
// ListTasks snapshot and reports whether it is still an orphan no producer
// owns. The snapshot can be seconds old: ListTasks reads every task on every
// 3s tick, and a large split keeps the database busy for the whole import. A
// manifest that committed in that window must not be restarted — the restart
// deletes the freshly committed shards and re-lists the whole source, and
// that extra work in turn keeps the next snapshot stale, which is a
// self-sustaining restart loop.
//
// The producer removes its manifestImports entry only after commitRemoteSplit
// returns, so an absent entry means this read observes the committed row.
func (s *Server) orphanManifestRestartTarget(snapshot *model.Task) *model.Task {
	if snapshot == nil {
		return nil
	}
	if _, active := s.manifestImports.Load(snapshot.ID); active {
		return nil
	}
	current, exists := s.Store.GetTask(snapshot.ID)
	if !exists {
		return nil
	}
	// A newer import (an upload, a scan or another replica's recovery) owns
	// the task now; this snapshot no longer describes it.
	if current.ManifestVersion != snapshot.ManifestVersion {
		return nil
	}
	if current.Status != model.TaskStatusImporting && current.Status != model.TaskStatusRunning {
		return nil
	}
	// CommitTaskManifest writes manifest_shards and manifest_state together,
	// so either being current rules out an uncommitted listing.
	if current.ManifestShards != 0 || current.ManifestState == model.ManifestStateCommitted {
		return nil
	}
	if current.Status == model.TaskStatusRunning && current.ManifestState != model.ManifestStateListing {
		return nil
	}
	return current
}

// sweepOrphanedManifestImports handles manifest tasks that have no in-process
// producer. A remote user-supplied TXT can be resumed safely. Agent-produced
// list manifests cannot: the producer might have listed a changing source or
// committed artifacts unknown to this process. Do not silently restart
// generation after a Server crash; an explicit retry gets a new version.
//
// The task is usually still importing, but the first streamed shard promotes
// it to running before the listing commits. The promoted shape (running,
// still listing, no committed shards) is an orphan too and must be failed
// here, otherwise the finalizer's manifest_shards==0 guard leaves it running
// forever.
func (s *Server) sweepOrphanedManifestImports(ctx context.Context) {
	for _, manifestTask := range store.FilteredTaskSummaries(s.Store, store.TaskSummaryFilter{
		ManifestOnly: true,
		Statuses:     []model.TaskStatus{model.TaskStatusImporting, model.TaskStatusRunning},
	}) {
		if !manifestTask.ManifestMode {
			continue
		}
		// The first streamed manifest part promotes a task from importing to
		// running so its shards can dispatch early. A restart in that window
		// leaves the same orphan shape with status=running, so it must be
		// included here too. Do not widen this to every running manifest task:
		// a committed manifest (manifest_shards > 0) is a normal run.
		promotedOrphan := manifestTask.Status == model.TaskStatusRunning &&
			manifestTask.ManifestState == model.ManifestStateListing &&
			manifestTask.ManifestShards == 0
		if manifestTask.Status != model.TaskStatusImporting && !promotedOrphan {
			continue
		}
		if _, active := s.manifestImports.Load(manifestTask.ID); active {
			continue
		}
		// A list-first or diff-precheck task created with manifest_mode=true waits
		// in importing for its remote manifest upload. No producer has started
		// yet, so there is nothing to recover; the task is not orphaned. Only a
		// producer that recorded listing state and then lost its in-process
		// registration (a Server restart or primary handover) is orphaned.
		if (manifestTask.ListFirstCopy || manifestTask.DiffPrecheck) && manifestTask.ManifestState != model.ManifestStateListing {
			continue
		}
		if manifestTask.ManifestSource == manifestSourceScan {
			// A restart loses track of how many parts the source Worker already
			// wrote, and the source may have changed since. Fail with a reason
			// instead of resuming; the next scan or retry lists afresh under a
			// new manifest version.
			s.failManifestImportAt(manifestTask, errors.New("Server restarted while the source was being listed; run the scan again"))
			continue
		}
		if manifestTask.ListFirstCopy {
			s.failManifestImportAt(manifestTask, errors.New("Server restarted while list-first manifest was generating; retry with a new manifest version"))
			continue
		}
		if manifestTask.DiffPrecheck {
			// Also fail after the diff result was handed to split: resuming a
			// split from the diff output path would skip the destination diff
			// semantics, and a partial shard set must not be treated as final.
			s.failManifestImportAt(manifestTask, errors.New("Server restarted while diff precheck was generating; retry with a new manifest version"))
			continue
		}
		if manifestTask.ManifestSource == "" {
			// An initial local upload waits in importing for its first file; only
			// the promoted shape lost a streaming producer.
			if promotedOrphan {
				s.failManifestImportAt(manifestTask, errors.New("Server restarted while the uploaded manifest was being imported; upload it again"))
			}
			continue
		}
		// Everything above decided on a ListTasks row that may predate this
		// call by seconds. Re-read the task before restarting: a split that
		// committed in that window is a finished manifest, not an orphan.
		target := s.orphanManifestRestartTarget(manifestTask)
		if target == nil {
			continue
		}
		// Hold the task's registry while the restart goroutine sets itself up.
		// Worker selection and DeleteShardsByTask run before that goroutine
		// registers its own entry, and under database load they can exceed one
		// dispatcher tick. Without this placeholder the next tick would see the
		// same claimed-but-unregistered orphan and start a second split.
		// Mint the version before publishing the placeholder: its claimVersion
		// is what lets the restart CompareAndSwap only its own registration.
		claimedVersion := newID("manifest")
		done := make(chan struct{})
		placeholder := &manifestImportEntry{cancel: func() {}, done: done, claimVersion: claimedVersion}
		if _, loaded := s.manifestImports.LoadOrStore(target.ID, placeholder); loaded {
			// A producer registered while the snapshot was being evaluated; it
			// owns the task now.
			continue
		}
		// Claim the restart atomically. Advancing the manifest version here
		// fences the superseded producer: its CommitTaskManifest now carries a
		// version the task no longer has, so a commit racing this claim wins
		// instead of having its freshly committed shards deleted.
		claimed, claimErr := s.Store.ClaimOrphanedManifestRestart(target.ID, target.ManifestVersion, claimedVersion, time.Now())
		if claimErr != nil {
			s.logCtx(ctx).Error("manifest sweep: claim restart failed",
				zap.String("task_id", target.ID),
				logging.Err(claimErr),
			)
			close(done)
			s.manifestImports.CompareAndDelete(target.ID, placeholder)
			continue
		}
		if !claimed {
			close(done)
			s.manifestImports.CompareAndDelete(target.ID, placeholder)
			continue
		}
		go func() {
			// The restart registers its own entry before it returns; when it
			// does, this cleanup leaves that registration untouched.
			defer close(done)
			defer s.manifestImports.CompareAndDelete(target.ID, placeholder)
			s.handleRemoteManifestSplit(ctx, &manifestSplitResponse{server: s, taskID: target.ID}, target, target.ManifestSource, target.FilterType, "", false, claimedVersion)
		}()
	}
}

func (s *Server) doScanAsyncAndUnlock(ctx context.Context, task *model.Task, unlock func()) {
	// The conditional claim keeps the next dispatcher tick (or another replica
	// without a Locker) from picking the task up again. Only the SSE view is
	// pushed here: this snapshot still carries the previous progress_epoch, and
	// the Feishu dedupe key is "<phase>:<epoch>", so notifying now would send a
	// second "started" next to the one doScan emits after StartTaskRun.
	claimed, err := s.Store.ClaimPendingTask(task.ID, time.Now())
	if err != nil || !claimed {
		if err != nil {
			s.logCtx(ctx).Error("task dispatcher: claim task failed",
				zap.String("task_id", task.ID),
				logging.Err(err),
			)
		}
		unlock()
		return
	}
	task.Status = model.TaskStatusRunning
	task.LastError = ""
	task.UpdatedAt = time.Now()
	s.Hub.Publish(EventTaskUpdated, s.stripFilterPathsEvent(task))
	go func() {
		defer unlock()
		scanCtx, cancel := context.WithTimeout(ctx, 30*time.Minute)
		defer cancel()
		if _, err := s.doScan(scanCtx, task); err != nil {
			// The task row is often deleted once its attempts go terminal, so
			// the source has to travel on the log line for a later post-mortem
			// to know which path failed.
			s.logCtx(ctx).Error("auto-scan failed",
				zap.String("task_id", task.ID),
				zap.String("task_type", string(task.TaskType)),
				zap.String("source_fs", task.SourceFS),
				zap.String("destination_fs", task.DestinationFS),
				zap.String("filter_type", string(task.FilterType)),
				logging.Err(err),
			)
		}
	}()
}

func (s *Server) runCronScheduler(ctx context.Context) {
	ticker := time.NewTicker(cronCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			s.triggerScheduledTasks(ctx, now)
		}
	}
}

// triggerScheduledTasks queues cron-scheduled tasks for their next run.
//
// Deliberate trade-off: a scheduled re-run does NOT re-validate the destination
// remote's allowed_users (or mount point) for landing tasks. The schedule was
// configured by someone who was authorized to run the task, and the task keeps
// its original destination_fs; only the explicit user-facing re-run endpoint
// (POST /api/tasks/{id}/scan) re-runs validateRemoteFS for the current caller.
func (s *Server) triggerScheduledTasks(ctx context.Context, now time.Time) {
	tasks := s.Store.ListScheduledTasks()
	for _, task := range tasks {
		if task.Schedule == "" {
			continue
		}
		switch task.Status {
		case model.TaskStatusRunning, model.TaskStatusImporting,
			model.TaskStatusCanceling, model.TaskStatusDeleting:
			// Never re-queue a task that is still working or already being
			// torn down: flipping a deleting task back to pending would let it
			// be resurrected while its rows are being removed.
			continue
		}
		// 用户提供的清单靠重置原分片重跑，不能走扫描，cron 必须跳过。
		// 扫描生成的清单每轮由扫描重新生产，保持可调度。ListFirstCopy 与
		// DiffPrecheck 任务必然带 ManifestMode，上面的判定已覆盖；显式并列
		// 是为了兜住老版本写入的、没有 ManifestMode 的行。
		if taskManifestIsReusable(task) || task.ListFirstCopy || task.DiffPrecheck {
			continue
		}
		// Prevent duplicate triggers within the same minute.
		if task.LastRunAt != nil && now.Sub(*task.LastRunAt) < time.Minute {
			continue
		}
		if !cronMatches(task.Schedule, now) {
			continue
		}
		t := now
		task.LastRunAt = &t
		if next, ok := cronNext(task.Schedule, now.Add(time.Minute)); ok {
			task.NextRunAt = &next
		}
		_ = s.Store.UpdateTask(task)
		s.logCtx(ctx).Info("cron: queueing task",
			zap.String("task_id", task.ID),
			zap.String("schedule", task.Schedule),
		)

		task.Status = model.TaskStatusPending
		task.LastError = ""
		task.UpdatedAt = time.Now()
		_ = s.Store.UpdateTask(task)
		s.publishTaskUpdated(task)
	}
}

// cronMatches reports whether the 5-field cron expression matches time t.
// Fields: minute hour day-of-month month day-of-week.
// Supports: *, N, */N, N-M, and comma-separated lists of the above.
func cronMatches(expr string, t time.Time) bool {
	schedule, err := parseCron(expr)
	if err != nil {
		return false
	}
	return schedule.matches(t)
}

// cronSchedule is a parsed cron expression expanded into per-value lookup
// tables. Matching happens once per scheduled task per minute, and cronNext
// probes up to cronSearchHorizon iterations, so the tables keep both paths
// allocation-free.
type cronSchedule struct {
	minute [60]bool
	hour   [24]bool
	dom    [32]bool // day of month, 1-31; index 0 unused
	month  [13]bool // month, 1-12; index 0 unused
	dow    [7]bool  // day of week, Sunday = 0
}

func (s *cronSchedule) matches(t time.Time) bool {
	return s.minute[t.Minute()] &&
		s.hour[t.Hour()] &&
		s.dom[t.Day()] &&
		s.month[int(t.Month())] &&
		s.dow[int(t.Weekday())]
}

// cronSearchHorizon bounds how far cronNext looks for a match. Four years
// covers the leap-day case ("0 0 29 2 *" is valid but can be up to ~4 years
// out), while a genuinely impossible date such as "0 0 30 2 *" still fails.
const cronSearchHorizon = 4 * 366 * 24 * 60

// parseCron expands a 5-field expression into a cronSchedule. It rejects any
// value outside the field's range, so a typo like "0 25 * * *" fails here
// instead of being stored as a task that silently never runs.
func parseCron(expr string) (*cronSchedule, error) {
	fields := strings.Fields(expr)
	if len(fields) != 5 {
		return nil, fmt.Errorf("expression must have exactly 5 fields (minute hour day-of-month month day-of-week), got %d", len(fields))
	}
	s := &cronSchedule{}
	minute, err := parseCronField(fields[0], 0, 59, false)
	if err != nil {
		return nil, fmt.Errorf("minute field %q: %w", fields[0], err)
	}
	copy(s.minute[:], minute)
	hour, err := parseCronField(fields[1], 0, 23, false)
	if err != nil {
		return nil, fmt.Errorf("hour field %q: %w", fields[1], err)
	}
	copy(s.hour[:], hour)
	dom, err := parseCronField(fields[2], 1, 31, false)
	if err != nil {
		return nil, fmt.Errorf("day-of-month field %q: %w", fields[2], err)
	}
	copy(s.dom[:], dom)
	month, err := parseCronField(fields[3], 1, 12, false)
	if err != nil {
		return nil, fmt.Errorf("month field %q: %w", fields[3], err)
	}
	copy(s.month[:], month)
	// Day of week accepts 0-7 with both 0 and 7 meaning Sunday. go's
	// Weekday() only yields 0-6, so 7 is folded onto 0 while parsing;
	// otherwise "0 2 * * 7" would validate but never fire.
	dow, err := parseCronField(fields[4], 0, 7, true)
	if err != nil {
		return nil, fmt.Errorf("day-of-week field %q: %w", fields[4], err)
	}
	copy(s.dow[:], dow)
	return s, nil
}

// parseCronField expands one field into a slice indexed by value, where index
// 0 is the field's minimum. With sundayAlias, the value 7 is folded onto 0.
func parseCronField(field string, min, max int, sundayAlias bool) ([]bool, error) {
	values := make([]bool, max+1)
	add := func(v int) {
		if sundayAlias {
			v %= 7
		}
		values[v] = true
	}
	for _, part := range strings.Split(field, ",") {
		switch {
		case part == "":
			return nil, fmt.Errorf("empty list item")
		case part == "*":
			for v := min; v <= max; v++ {
				add(v)
			}
		case strings.HasPrefix(part, "*/"):
			n, err := strconv.Atoi(part[2:])
			if err != nil || n <= 0 {
				return nil, fmt.Errorf("invalid step %q, want */N with N > 0", part)
			}
			for v := min; v <= max; v++ {
				if (v-min)%n == 0 {
					add(v)
				}
			}
		case strings.Contains(part, "-"):
			idx := strings.IndexByte(part, '-')
			lo, loErr := strconv.Atoi(part[:idx])
			hi, hiErr := strconv.Atoi(part[idx+1:])
			if loErr != nil || hiErr != nil {
				return nil, fmt.Errorf("invalid range %q", part)
			}
			if lo < min || hi > max {
				return nil, fmt.Errorf("range %q is outside %d-%d", part, min, max)
			}
			if lo > hi {
				return nil, fmt.Errorf("range %q is descending", part)
			}
			for v := lo; v <= hi; v++ {
				add(v)
			}
		default:
			n, err := strconv.Atoi(part)
			if err != nil {
				return nil, fmt.Errorf("invalid value %q, want *, N, */N, N-M or a comma list", part)
			}
			if n < min || n > max {
				return nil, fmt.Errorf("value %d is outside %d-%d", n, min, max)
			}
			add(n)
		}
	}
	return values, nil
}

// validateCron rejects expressions that are malformed or can never fire. The
// second check catches dates that parse cleanly but do not exist, such as
// "0 0 30 2 *" (February 30).
func validateCron(expr string) error {
	if _, err := parseCron(expr); err != nil {
		return err
	}
	if _, ok := cronNext(expr, time.Now()); !ok {
		return fmt.Errorf("expression can never fire within the next %d years", cronSearchHorizon/(366*24*60))
	}
	return nil
}

// cronNext returns the next time after start that the cron expression fires,
// searching up to cronSearchHorizon minutes ahead. Returns false if the
// expression is invalid or never fires.
func cronNext(expr string, start time.Time) (time.Time, bool) {
	schedule, err := parseCron(expr)
	if err != nil {
		return time.Time{}, false
	}
	// Advance to next full minute
	t := start.Truncate(time.Minute)
	for range cronSearchHorizon {
		if schedule.matches(t) {
			return t, true
		}
		t = t.Add(time.Minute)
	}
	return time.Time{}, false
}

// parseDate parses a date string in RFC 3339 or "2006-01-02" format.
func parseDate(s string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t, nil
	}
	return time.ParseInLocation("2006-01-02", s, time.Local)
}

type remoteRequest struct {
	Name         string            `json:"name"`
	Type         string            `json:"type"`
	Params       map[string]string `json:"params"`
	MountPoints  []string          `json:"mount_points"`
	AllowedUsers []string          `json:"allowed_users"`
	// DefaultsDisabled lists the offered [remote_defaults.*] keys the operator
	// declined for this remote. They are recorded in params (see
	// model.DefaultsDisabledParamKey) so the decision is visible and changeable
	// later, instead of silently falling back to an invisible built-in value.
	DefaultsDisabled []string `json:"defaults_disabled,omitempty"`
}

// dmRegionParamKey 是远端 Params 中保存调度区域的键：对外不新增字段，
// 调度区域直接作为 Params 的一项（dm_region）传入，下发工作节点前剔除。
const dmRegionParamKey = "dm_region"

// localRootParamKey 是 sftp 远端 Params 中的可选键：同区域 worker 可直接
// 访问的本地绝对路径。配置后，当任务被调度到与远端同区域的 worker 时，
// sftp 访问退化为 local 直读写（性能优化）；不配置则永远走网络 sftp。
const localRootParamKey = "local_root"

// dmKeyFileParamKey retains the Worker-local source of an SFTP private
// key. It is control-plane metadata only: key_pem is the value sent to rclone
// so every Worker receives a usable, identical SFTP configuration.
const dmKeyFileParamKey = "dm_key_file"

// A filesystem ("local") remote with SFTP enabled stores its SFTP connection
// settings under the SAME bare keys a dedicated sftp remote uses — host, user,
// port, key_pem/key_file. The SFTP server exposes each mount point at the same
// absolute path, so there is no server/local root to configure. sftp_enabled is
// the on/off toggle; it is the only sftp_-namespaced key.
const sftpEnabledParamKey = model.SFTPEnabledParamKey // "sftp_enabled"

const maxSFTPKeyPEMBytes = 1 << 20

// validateRemote 校验各类型远端的必填参数，缺失时返回错误。除路径别名外它不
// 修改 remote：路径别名校验会把 trim 后的别名参数写回 params（见
// validateRemoteAliasParams）；s3 chunk_size 的规范形态由 normalizeRemoteParams
// 写入，保证默认值比较、前端回显和工作节点下发只有一种形态。
// 路径别名配置（params 的 dm_path_display / dm_path_actual）也在这里统一校验，
// 因此创建/更新/确认远端三个入口自动共享同一套规则。
func validateRemote(remote *model.Remote) error {
	switch remote.Type {
	case "s3":
		// chunk_size 是控制台按 Mi 编辑的数值参数：只接受整数 Mi（兼容 rclone
		// 的 M / Mi / MiB 写法）。空字符串同样拒绝：显式写了这个键就必须给出
		// 合法值，关闭参数应删除该键。规范形态 "<N>Mi" 由 normalizeRemoteParams
		// 写入，保证默认值比较、前端回显和工作节点下发只有一种形态。
		if raw, present := remote.Params[rclonemodel.S3ChunkSizeParam]; present {
			if _, err := rclonemodel.ParseS3ChunkSizeMi(raw); err != nil {
				return err
			}
		}
	case "local":
		if len(nonEmptyRemoteMountPoints(remote.MountPoints)) == 0 {
			return fmt.Errorf("文件系统远端至少需要一个挂载点")
		}
		// A filesystem remote may additionally expose its data over SFTP for
		// cross-region access. When enabled, the bare connection keys host/user
		// are required; the SFTP server exposes each mount point at the same path,
		// so no root is configured.
		if remote.FileSystemSFTPEnabled() {
			for _, k := range []string{"host", "user"} {
				if strings.TrimSpace(remote.Params[k]) == "" {
					return fmt.Errorf("文件系统远端开启 SFTP 时缺少必填参数：%s", k)
				}
			}
		}
	}
	return validateRemoteAliasParams(remote)
}

// normalizeRemoteParams rewrites accepted parameter values to their canonical
// spelling. It runs after validateRemote has accepted the record and has no
// error path of its own: an invalid value is rejected by validateRemote first
// (an unparseable value reached here is left untouched).
// Currently only s3 chunk_size is canonicalized ("200M" -> "200Mi").
func normalizeRemoteParams(remote *model.Remote) {
	if remote == nil || remote.Type != "s3" || remote.Params == nil {
		return
	}
	raw, present := remote.Params[rclonemodel.S3ChunkSizeParam]
	if !present {
		return
	}
	value, err := rclonemodel.ParseS3ChunkSizeMi(raw)
	if err != nil {
		return
	}
	remote.Params[rclonemodel.S3ChunkSizeParam] = fmt.Sprintf("%dMi", value)
}

func nonEmptyRemoteMountPoints(mountPoints []string) []string {
	out := make([]string, 0, len(mountPoints))
	for _, mountPoint := range mountPoints {
		if mountPoint = strings.TrimSpace(mountPoint); mountPoint != "" {
			out = append(out, mountPoint)
		}
	}
	return out
}

// remoteForResponse excludes generated SFTP key material from HTTP responses.
// The server retains it for Worker inventory updates, while edits preserve it
// when the browser submits unrelated fields.
func remoteForResponse(remote *model.Remote) *model.Remote {
	copy := util.MustDeepCopy(remote)
	if copy == nil {
		return nil
	}
	delete(copy.Params, "key_pem")
	delete(copy.Params, dmKeyFileParamKey)
	// 空白名单必须序列化为 [] 而不是 null：前端列表据此把「留空」渲染为
	// 「全部用户」，与「非管理员被剥掉字段」的 null 区分。normalizeAllowedUsers
	// 对空数组返回 nil，Postgres 也会把 nil 存成 JSON null 再原样读回，因此
	// 删除到空后管理员列表会错误显示「—」；在这里统一归一是最集中的修复点，
	// 四个远程响应出口（列表/详情/创建/更新）全部经过本函数。remoteForViewerCtx
	// 的非管理员分支随后会主动把 AllowedUsers 置回 nil，维持「剥掉」语义。
	if copy.AllowedUsers == nil {
		copy.AllowedUsers = []string{}
	}
	copy.Sync.PublicStatus(time.Now())
	return copy
}

// remoteForViewerCtx returns the full (key-stripped) remote to admins and a
// selector-only view to everyone else: read access to remotes is open so the
// task form can list them, but backend credentials in Params must stay
// admin-only. Only control-plane params are kept because the form needs
// dm_region to group remotes and the path picker needs the alias pair; the
// admin-only landing-target binding keys are excluded as well.
func remoteForViewerCtx(ctx context.Context, remote *model.Remote) *model.Remote {
	out := remoteForResponse(remote)
	if out == nil {
		return nil
	}
	if u, ok := auth.FromContext(ctx); ok && u.IsAdmin {
		return out
	}
	// 控制面元数据（dm_ 前缀）对普通用户可见：任务表单需要 dm_region 分组，
	// 目录选择器需要 dm_path_display/dm_path_actual 展示 alias 形态。凭据等其余
	// 参数继续剥除。
	params := map[string]string{}
	for key, value := range out.Params {
		if model.IsControlPlaneParam(key) && key != dmLandingBucketParamKey && key != dmLandingSourceRegionsParamKey {
			params[key] = value
		}
	}
	out.Params = params
	out.Sync = nil
	// 白名单属于管理员配置信息。置 nil 后因 AllowedUsers 带 omitzero，
	// 该字段在 JSON 中整体消失，而不是发一个毫无信息的 null。
	out.AllowedUsers = nil
	return out
}

// normalizeAllowedUsers 规范化远端认证用户白名单：trim、ToLower（IAM 用户名
// 解析时已统一小写）、去掉空串、去重（保持首次出现顺序）。用户名内部含空白
// 视为非法：白名单一行一个用户名，不允许带空格。
func normalizeAllowedUsers(users []string) ([]string, error) {
	if len(users) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(users))
	out := make([]string, 0, len(users))
	for _, raw := range users {
		user := strings.ToLower(strings.TrimSpace(raw))
		if user == "" {
			continue
		}
		if strings.IndexFunc(user, unicode.IsSpace) >= 0 {
			return nil, fmt.Errorf("认证用户名 %q 不能包含空白字符", raw)
		}
		if _, exists := seen[user]; exists {
			continue
		}
		seen[user] = struct{}{}
		out = append(out, user)
	}
	return out, nil
}

// remoteVisibleTo 判定一个远端对当前用户是否可见：管理员不受限；未配置白名单
// 全员可用；否则按 IAM 用户名（小写）精确匹配。nil 用户一律拒绝（fail-closed）：
// 鉴权开启时不应出现 nil 用户，一旦出现宁可拒绝也不放行；匿名开发环境走
// anonymousAdmin 的 IsAdmin 分支，不受影响。
func remoteVisibleTo(u *auth.User, r *model.Remote) bool {
	if u == nil {
		return false
	}
	if u.IsAdmin {
		return true
	}
	if len(r.AllowedUsers) == 0 {
		return true
	}
	return slices.Contains(r.AllowedUsers, strings.ToLower(u.Username))
}

// validateRemoteAccess 校验用户是否有权使用 fs 引用的远端。bare 本地路径
// （无 remote 前缀）不在此拦截；未知 remote 名按现状透传。
// TODO(remote-access): 未知 remote 名透传与受限远端 403 存在差异，可据此探测
// 远端是否存在；当前明确不做防探测，留待后续统一策略（如未知 remote 名同样
// 拒绝、错误信息去远端名等）。
func (s *Server) validateRemoteAccess(user *auth.User, fs string) error {
	colon := strings.Index(fs, ":")
	if colon <= 0 {
		return nil
	}
	remote, ok := s.Store.GetRemoteByName(fs[:colon])
	if !ok {
		return nil
	}
	if !remoteVisibleTo(user, remote) {
		return fmt.Errorf("无权使用远端 %q，该远端仅对指定用户开放", fs[:colon])
	}
	return nil
}

// requireFsRemoteFSAccess is the response-writing form of validateRemoteFS: it
// enforces remote visibility *and* the remote's mount points on the complete
// target path. The fs-browsing handlers must pass the resolved target (fs root
// joined with the remote sub path), otherwise `fs=name:` plus
// `remote=/etc/passwd` would pass a check that only inspected the bare root.
func (s *Server) requireFsRemoteFSAccess(w http.ResponseWriter, r *http.Request, fs string) error {
	u, ok := requireUser(w, r)
	if !ok {
		return fmt.Errorf("unauthorized")
	}
	if aerr := s.validateRemoteFS(u, fs); aerr != nil {
		writeError(w, aerr.status, aerr)
		return aerr
	}
	return nil
}

func (s *Server) validateRemoteRegion(remote *model.Remote) error {
	region := strings.TrimSpace(remote.Params[dmRegionParamKey])
	if region == "" {
		return fmt.Errorf("远端区域不能为空")
	}
	if !s.regionExists(region) {
		return fmt.Errorf("区域 %q 不存在，请先在区域管理中创建", region)
	}
	return nil
}

// materializeSFTPKeyPEM reads a Worker-local key_file through the selected
// region's Agent. The private key never crosses the browser: it is kept as
// key_pem in the stored remote and the original path is archived separately.
func (s *Server) materializeSFTPKeyPEM(ctx context.Context, remote *model.Remote) (string, error) {
	// Only a filesystem remote with SFTP enabled has a key to materialize; it is
	// stored under the bare key_file/key_pem keys.
	if !remote.FileSystemSFTPEnabled() {
		return "", nil
	}
	keyFile := strings.TrimSpace(remote.Params["key_file"])
	if keyFile == "" {
		return "", nil
	}
	if !filepath.IsAbs(keyFile) {
		return "", fmt.Errorf("sftp key_file 必须是工作节点上的绝对路径")
	}

	worker, err := s.pickSchedulableWorker(remote.Params[dmRegionParamKey], true, nil, nil)
	if err != nil {
		return "", fmt.Errorf("select Worker to read sftp key_file: %w", err)
	}
	client := s.clientForWorker(worker)
	var content []byte
	var offset int64
	for {
		chunk, nextOffset, eof, readErr := client.ReadFile(ctx, "/", strings.TrimLeft(keyFile, "/"), offset)
		if readErr != nil {
			return "", fmt.Errorf("工作节点 %s 读取 sftp key_file %q: %w", worker.ID, keyFile, readErr)
		}
		if len(content)+len(chunk) > maxSFTPKeyPEMBytes {
			return "", fmt.Errorf("sftp key_file %q exceeds the %d KiB limit", keyFile, maxSFTPKeyPEMBytes>>10)
		}
		content = append(content, chunk...)
		if eof {
			break
		}
		if nextOffset <= offset {
			return "", fmt.Errorf("工作节点 %s 读取 sftp key_file %q 时返回了无效偏移", worker.ID, keyFile)
		}
		offset = nextOffset
	}
	if len(content) == 0 || !utf8.Valid(content) {
		return "", fmt.Errorf("sftp key_file %q is empty or not valid text", keyFile)
	}

	remote.Params[dmKeyFileParamKey] = keyFile
	remote.Params["key_pem"] = rcloneSFTPKeyPEM(content)
	delete(remote.Params, "key_file")
	s.logCtx(ctx).Info("sftp key confirmed",
		zap.String("remote", remote.Name),
		zap.String("region", remote.Params[dmRegionParamKey]),
		zap.String("worker_id", worker.ID),
		zap.String("key_file", keyFile),
		zap.Int("bytes", len(content)),
	)
	return worker.ID, nil
}

// rcloneSFTPKeyPEM converts a PEM file to rclone's single-line config form.
// rclone interprets the literal \\n separators when loading key_pem; sending
// physical line breaks through config/create makes the remote configuration
// invalid on rclone's SFTP backend.
func rcloneSFTPKeyPEM(content []byte) string {
	return normalizeRcloneSFTPKeyPEM(string(content))
}

// normalizeRcloneSFTPKeyPEM also covers remote records written before
// key_file conversion used rclone's single-line representation. Existing
// literal \\n sequences are preserved, while physical newlines are converted.
func normalizeRcloneSFTPKeyPEM(pem string) string {
	pem = strings.ReplaceAll(pem, "\r\n", "\n")
	pem = strings.ReplaceAll(pem, "\r", "\n")
	return strings.ReplaceAll(pem, "\n", `\n`)
}

// preserveSFTPKeyMaterial retains generated key_pem when an edit changes
// unrelated fields. The browser intentionally never receives this value.
func preserveSFTPKeyMaterial(remote, existing *model.Remote) {
	if existing == nil {
		return
	}
	// Only a filesystem remote with SFTP enabled has key material (bare
	// key_file/key_pem). Carry it forward only when the edit did not resubmit a
	// fresh key_file.
	if !remote.FileSystemSFTPEnabled() {
		return
	}
	if strings.TrimSpace(remote.Params["key_file"]) != "" {
		return
	}
	for _, key := range []string{"key_pem", dmKeyFileParamKey} {
		if _, present := remote.Params[key]; !present && existing.Params != nil {
			if value := existing.Params[key]; value != "" {
				remote.Params[key] = value
			}
		}
	}
}

// effectiveRemoteBackendType maps a remote to the rclone backend type it is
// pushed as. A filesystem remote with SFTP enabled becomes an sftp backend, and
// that is exactly the case the SFTP defaults exist for, so every caller that
// groups by type must use this rather than remote.Type.
func effectiveRemoteBackendType(remote *model.Remote) string {
	if remote == nil {
		return ""
	}
	if remote.FileSystemSFTPEnabled() {
		return "sftp"
	}
	return remote.Type
}

// applyDeclinedDefaults removes from params the keys whose default the operator
// refused.
//
// The record alone is not enough to turn a default off: params is the only thing
// rcParams forwards to rclone, so a key left in place keeps taking effect and the
// console would show a switch that is off while the remote behaves as if it were
// on. s3 masked this because its push fallback is skipped for declined keys, but
// that only means "not re-added" — an sftp remote, which has no fallback, kept
// sending the value.
//
// Only a value that matches the offered default is removed. If an operator
// accepted a default and later typed a different value by hand, turning the
// switch off should not silently discard that edit; the record still says
// "declined", so the console shows the decision and the value stays visible.
// The exception is s3 chunk_size: its numeric value is edited next to the same
// switch, so declining it means "do not send this parameter" and removes the
// key whatever value it holds.
func (s *Server) applyDeclinedDefaults(remote *model.Remote, declined map[string]bool) {
	if remote == nil || len(declined) == 0 || remote.Params == nil {
		return
	}
	offered := map[string]string{}
	for _, candidate := range s.remoteDefaults.Candidates(effectiveRemoteBackendType(remote)) {
		offered[candidate.Key] = candidate.Value
	}
	for key := range declined {
		if key == rclonemodel.S3ChunkSizeParam && remote.Type == "s3" {
			delete(remote.Params, key)
			continue
		}
		if value, ok := offered[key]; ok && remote.Params[key] == value {
			delete(remote.Params, key)
		}
	}
}

// applyRemoteDefaults fills in the configured defaults for the remote's effective
// backend type, leaving any value the caller already provided untouched and
// skipping keys the caller explicitly declined.
func (s *Server) applyRemoteDefaults(remote *model.Remote, declined map[string]bool) {
	if remote == nil {
		return
	}
	if remote.Params == nil {
		remote.Params = map[string]string{}
	}
	for key, value := range s.remoteDefaults.DefaultsForApply(effectiveRemoteBackendType(remote), declined) {
		if _, present := remote.Params[key]; !present {
			remote.Params[key] = value
		}
	}
}

func (s *Server) handleCreateRemote(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	var req remoteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if req.Name == "" || req.Type == "" {
		writeError(w, http.StatusBadRequest, fmt.Errorf("name and type are required"))
		return
	}
	allowedUsers, err := normalizeAllowedUsers(req.AllowedUsers)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	now := time.Now()
	remote := &model.Remote{
		ID:           newRemoteID(),
		Name:         req.Name,
		Type:         req.Type,
		Params:       util.MustDeepCopy(req.Params),
		MountPoints:  append([]string(nil), req.MountPoints...),
		AllowedUsers: allowedUsers,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	if remote.Params == nil {
		remote.Params = map[string]string{}
	}
	// Landing-target metadata is server-managed and may only be changed through
	// the region landing-target endpoints; a remote create must not seed a
	// second binding for a source region.
	delete(remote.Params, dmLandingBucketParamKey)
	delete(remote.Params, dmLandingSourceRegionsParamKey)
	declined := remoteDefaultDisables(req.DefaultsDisabled)
	if err := s.validateDefaultDisables(effectiveRemoteBackendType(remote), declined); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	s.applyRemoteDefaults(remote, declined)
	// An API client can send both a value and its refusal in the same request.
	// The refusal wins, for the same reason as on update: params is what rclone
	// receives.
	s.applyDeclinedDefaults(remote, declined)
	remote.SetDefaultsDisabled(req.DefaultsDisabled)
	if err := s.validateRemoteRegion(remote); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if err := validateRemote(remote); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	normalizeRemoteParams(remote)
	if _, err := s.materializeSFTPKeyPEM(r.Context(), remote); err != nil {
		writeError(w, http.StatusBadGateway, err)
		return
	}
	remote.Sync = s.newRemoteSync(remote)
	if err := s.Store.CreateRemote(remote); err != nil {
		writeError(w, http.StatusConflict, err)
		return
	}
	s.startRemoteSync(remote)
	s.publishWorkersForRemoteRegions(remote)
	writeJSON(w, http.StatusCreated, map[string]any{
		"remote": remoteForResponse(remote),
	})
}

// handleConfirmRemote verifies that an SFTP key_file can be read from a
// schedulable Worker in the selected region. It does not persist the draft or
// return the key data; save performs the same conversion before storing.
func (s *Server) handleConfirmRemote(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	var req remoteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	remote := &model.Remote{
		Name:        req.Name,
		Type:        req.Type,
		Params:      util.MustDeepCopy(req.Params),
		MountPoints: append([]string(nil), req.MountPoints...),
	}
	if !remote.FileSystemSFTPEnabled() {
		writeError(w, http.StatusBadRequest, fmt.Errorf("确认远端仅支持开启 SFTP 的文件系统远端"))
		return
	}
	if err := s.validateRemoteRegion(remote); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if err := validateRemote(remote); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if strings.TrimSpace(remote.Params["key_file"]) == "" {
		writeError(w, http.StatusBadRequest, fmt.Errorf("请填写工作节点上的 key_file 后再确认"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	workerID, err := s.materializeSFTPKeyPEM(ctx, remote)
	if err != nil {
		writeError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"worker_id": workerID})
}

type remoteListResponse struct {
	Items []*model.Remote `json:"items" doc:"One page of remotes. Non-admins receive only control-plane params, with credentials removed."`
	Total int             `json:"total" doc:"Total number of remotes, across all pages."`
	Page  int             `json:"page" doc:"Echo of the effective page number after defaulting."`
	Size  int             `json:"size" doc:"Echo of the effective page size after defaulting and capping."`
}

// handleUpdateRemote persists an administrator's edit of a remote. The edit
// reads, merges and writes the stored record under the same lock as the
// landing-target binding endpoints, so concurrent binding changes are never
// overwritten by a stale snapshot and a remote bound as a default landing
// target cannot be given root/alias parameters that make the binding invalid.
// Worker I/O for a fresh SFTP key is materialized on a draft before the lock
// is taken; the read-merge-write itself lives in updateRemoteLocked.
func (s *Server) handleUpdateRemote(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	id := r.PathValue("id")
	var req remoteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	existing, ok := s.getRemote(r.Context(), id)
	if !ok {
		writeError(w, http.StatusNotFound, fmt.Errorf("remote %s not found", id))
		return
	}
	// A fresh SFTP key may need to be read through a Worker. Materialize it on
	// a private draft before taking the binding lock so Worker I/O never blocks
	// binding changes; failures return before any config is written. Validate
	// the draft locally first: a request that is already invalid (bad region,
	// bad mount point, invalid alias, unknown declined default, a bound target
	// that must stay s3 without root/alias, ...) must not pay for — or trigger —
	// a Worker key read. updateRemoteLocked re-validates the merged record
	// under the lock, so this early pass is only a fast path.
	draft := util.MustDeepCopy(existing)
	if req.Name != "" {
		draft.Name = req.Name
	}
	if req.Type != "" {
		draft.Type = req.Type
	}
	var materializedParams map[string]string
	if req.Params != nil {
		draft.Params = util.MustDeepCopy(req.Params)
		if existing.Sync.Running(time.Now()) {
			writeError(w, http.StatusConflict, store.ErrRemoteSyncRunning)
			return
		}
		if _, aerr := s.validateRemoteUpdateDraft(draft, existing, req); aerr != nil {
			writeError(w, aerr.status, aerr)
			return
		}
		if _, err := s.materializeSFTPKeyPEM(r.Context(), draft); err != nil {
			writeError(w, http.StatusBadGateway, err)
			return
		}
		materializedParams = draft.Params
	}
	remote, aerr := s.updateRemoteLocked(r.Context(), id, req, materializedParams)
	if aerr != nil {
		writeError(w, aerr.status, aerr)
		return
	}
	s.startRemoteSync(remote)
	// Disabling SFTP on a filesystem remote (needed rclone config, now does not)
	// leaves a stale rclone sftp backend on Workers. startRemoteSync no longer
	// pushes for the now-pure-local remote, so drop the stale config explicitly;
	// applyRemoteSnapshotToAgent pushes the full inventory and deletes it.
	if remoteNeedsRCloneConfig(existing) && !remoteNeedsRCloneConfig(remote) {
		go s.pushRemoteInventory(remote.Name)
	}
	s.publishWorkersForRemoteRegions(existing, remote)
	writeJSON(w, http.StatusOK, map[string]any{
		"remote": remoteForResponse(remote),
	})
}

// validateRemoteUpdateDraft runs the lock-free, pure-local validations of a
// remote edit against the draft built from the request and the stored record.
// handleUpdateRemote calls it before materializing a fresh SFTP key, so an
// otherwise invalid edit fails fast without a Worker round trip. It never
// touches a Worker or the store; updateRemoteLocked performs the authoritative
// validation of the record actually merged under the lock.
func (s *Server) validateRemoteUpdateDraft(draft, existing *model.Remote, req remoteRequest) (*model.Remote, *apiError) {
	if draft.Params == nil {
		draft.Params = map[string]string{}
	}
	// Binding keys are owned by the region landing-target endpoints: drop
	// anything the client submitted and carry the stored values, exactly as
	// updateRemoteLocked does before validating a bound target.
	delete(draft.Params, dmLandingBucketParamKey)
	delete(draft.Params, dmLandingSourceRegionsParamKey)
	if existing != nil && existing.Params != nil {
		for _, key := range []string{dmLandingBucketParamKey, dmLandingSourceRegionsParamKey} {
			if value, ok := existing.Params[key]; ok {
				draft.Params[key] = value
			}
		}
	}
	if req.MountPoints != nil {
		draft.MountPoints = req.MountPoints
	}
	if req.AllowedUsers != nil {
		allowedUsers, err := normalizeAllowedUsers(req.AllowedUsers)
		if err != nil {
			return nil, &apiError{status: http.StatusBadRequest, Message: err.Error()}
		}
		draft.AllowedUsers = allowedUsers
	}
	// A remote that is currently a default landing target may not gain a root
	// or path alias while bound. The binding keys themselves are server-managed
	// and are always taken from the stored record, never from the request.
	if len(landingSourceRegionsOf(draft)) > 0 {
		if err := validateLandingTargetRemote(draft); err != nil {
			name := draft.Name
			if existing != nil {
				name = existing.Name
			}
			return nil, &apiError{status: http.StatusBadRequest, Message: fmt.Sprintf("远端 %s 仍被配置为 default landing target，不能保存: %v", name, err)}
		}
	}
	if req.DefaultsDisabled != nil {
		backendType := effectiveRemoteBackendType(draft)
		if err := s.validateDefaultDisables(backendType, remoteDefaultDisables(req.DefaultsDisabled)); err != nil {
			return nil, &apiError{status: http.StatusBadRequest, Message: err.Error()}
		}
	}
	if err := s.validateRemoteRegion(draft); err != nil {
		return nil, &apiError{status: http.StatusBadRequest, Message: err.Error()}
	}
	if err := validateRemote(draft); err != nil {
		return nil, &apiError{status: http.StatusBadRequest, Message: err.Error()}
	}
	normalizeRemoteParams(draft)
	return draft, nil
}

// updateRemoteLocked merges a remote edit with the latest stored record under
// the remote-binding lock and persists it. Binding endpoints use the same lock,
// so an edit cannot overwrite a concurrent landing-target bind/unbind with its
// stale params snapshot, and a bound default target cannot be given root/alias
// parameters while it is bound.
func (s *Server) updateRemoteLocked(ctx context.Context, id string, req remoteRequest, materializedParams map[string]string) (*model.Remote, *apiError) {
	guard, err := s.acquireRemoteBindingsLock(ctx)
	if err != nil {
		return nil, remoteBindingsLockAPIError(err)
	}
	defer guard.Release()
	latest, ok := s.getRemote(ctx, id)
	if !ok {
		return nil, &apiError{status: http.StatusNotFound, Message: fmt.Sprintf("remote %s not found", id)}
	}
	if latest.Sync.Running(time.Now()) {
		return nil, &apiError{status: http.StatusConflict, Message: store.ErrRemoteSyncRunning.Error()}
	}
	remote := util.MustDeepCopy(latest)
	if req.Name != "" {
		remote.Name = req.Name
	}
	if req.Type != "" {
		remote.Type = req.Type
	}
	if materializedParams != nil {
		remote.Params = util.MustDeepCopy(materializedParams)
		preserveSFTPKeyMaterial(remote, latest)
	}
	if remote.Params == nil {
		remote.Params = map[string]string{}
	}
	// The landing-target binding is owned by the region endpoints. Preserve the
	// stored values across a remote edit instead of trusting a submitted copy,
	// which would let a client bypass the one-target-per-source-region rule.
	delete(remote.Params, dmLandingBucketParamKey)
	delete(remote.Params, dmLandingSourceRegionsParamKey)
	if latest.Params != nil {
		if value, ok := latest.Params[dmLandingBucketParamKey]; ok {
			remote.Params[dmLandingBucketParamKey] = value
		}
		if value, ok := latest.Params[dmLandingSourceRegionsParamKey]; ok {
			remote.Params[dmLandingSourceRegionsParamKey] = value
		}
	}
	if len(landingSourceRegionsOf(latest)) > 0 {
		if err := validateLandingTargetRemote(remote); err != nil {
			return nil, &apiError{status: http.StatusBadRequest, Message: fmt.Sprintf("远端 %s 仍被配置为 default landing target，不能保存: %v", latest.Name, err)}
		}
	}
	if req.MountPoints != nil {
		remote.MountPoints = req.MountPoints
	}
	if req.AllowedUsers != nil {
		allowedUsers, err := normalizeAllowedUsers(req.AllowedUsers)
		if err != nil {
			return nil, &apiError{status: http.StatusBadRequest, Message: err.Error()}
		}
		remote.AllowedUsers = allowedUsers
	}
	// Update does NOT re-apply defaults. A remote keeps exactly the parameters it
	// was saved with, which is the guarantee that makes it safe to change
	// [remote_defaults.*] on a running deployment: no existing remote moves.
	//
	// Instead the switch state mirrors params itself — the console offers a
	// candidate as "on" only when the key is actually present — so turning one on
	// writes it through params and turning it off removes it. The declined list is
	// recorded purely so "the operator turned this off" stays distinguishable from
	// "this remote predates the feature", which is what the console annotates.
	//
	// A missing defaults_disabled field keeps the stored decision instead of
	// clearing it, so an API client unaware of this feature cannot reset it; an
	// explicit empty array does clear it.
	//
	// Only a key the caller actually submitted is validated. The stored list is a
	// historical record and may legitimately hold keys that no longer apply: the
	// backend type can change (turning SFTP off moves a filesystem remote from
	// sftp to local, where every sftp key is unknown), and an operator can remove
	// a key from [remote_defaults.*] at any time. Validating the merged list made
	// either of those a permanent 400 — the remote could no longer be saved at
	// all, including the very edit that would have turned SFTP back on.
	//
	// Stale keys are therefore dropped rather than rejected: the record only needs
	// to explain the switches the console is currently showing, and a key that
	// applies again later comes back through params, not through this list.
	backendType := effectiveRemoteBackendType(remote)
	if req.DefaultsDisabled != nil {
		submitted := remoteDefaultDisables(req.DefaultsDisabled)
		if err := s.validateDefaultDisables(backendType, submitted); err != nil {
			return nil, &apiError{status: http.StatusBadRequest, Message: err.Error()}
		}
		// Refusing a default and still sending its value is a contradiction, and
		// params is what actually decides behaviour: rcParams copies params
		// verbatim, so a leftover key keeps working no matter what the record
		// says. Only s3 has a push fallback to reconcile this, and even there the
		// key would have to be absent first — so the removal belongs here, where
		// both backends go through it.
		s.applyDeclinedDefaults(remote, submitted)
		remote.SetDefaultsDisabled(keysOf(submitted))
	} else {
		// Same reconciliation when the request says nothing about defaults. A
		// stored record is normally consistent with params, but it need not be: a
		// client unaware of this feature can write params without touching the
		// record, and a remote can carry state from an older build. Leaving the
		// contradiction in place means the console shows a switch that is off while
		// the remote keeps using the value, which is the defect this whole path
		// exists to prevent.
		//
		// The record is read from the stored remote, not from remote.Params. The
		// request may have replaced params wholesale, and an older client can echo
		// params.dm_defaults_disabled back — reading it there meant the request's own
		// stale copy overrode the stored decision and the key was deleted again on
		// save, silently undoing the switch the operator had just turned on.
		carried := s.applicableDefaultDisables(backendType, latest.DefaultsDisabled())
		s.applyDeclinedDefaults(remote, carried)
		remote.SetDefaultsDisabled(keysOf(carried))
	}
	if err := s.validateRemoteRegion(remote); err != nil {
		return nil, &apiError{status: http.StatusBadRequest, Message: err.Error()}
	}
	if err := validateRemote(remote); err != nil {
		return nil, &apiError{status: http.StatusBadRequest, Message: err.Error()}
	}
	normalizeRemoteParams(remote)
	remote.UpdatedAt = time.Now()
	remote.Sync = s.newRemoteSync(remote)
	if err := guard.Verify(ctx); err != nil {
		return nil, remoteBindingsLockAPIError(err)
	}
	if err := s.Store.UpdateRemote(remote); err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, store.ErrRemoteSyncRunning) {
			status = http.StatusConflict
		}
		return nil, &apiError{status: status, Message: err.Error()}
	}
	return remote, nil
}

func (s *Server) handleDeleteRemote(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	id := r.PathValue("id")
	guard, err := s.acquireRemoteBindingsLock(r.Context())
	if err != nil {
		writeLandingTargetMutationError(w, err)
		return
	}
	// Safety net for every error return below; the success path releases the
	// guard explicitly right after the store delete, before Worker I/O.
	defer guard.Release()
	remote, ok := s.getRemote(r.Context(), id)
	if !ok {
		writeError(w, http.StatusNotFound, fmt.Errorf("remote %s not found", id))
		return
	}
	if err := guard.Verify(r.Context()); err != nil {
		writeLandingTargetMutationError(w, err)
		return
	}
	if err := s.Store.DeleteRemote(id); err != nil {
		status := http.StatusNotFound
		if errors.Is(err, store.ErrRemoteSyncRunning) {
			status = http.StatusConflict
		}
		writeError(w, status, err)
		return
	}
	// The store write is done: release the binding lock now, before the
	// synchronous Worker push below. deleteRemoteFromWorkers fans out to every
	// online Worker and waits for each one (bounded per Worker), so holding the
	// lock across it would stall every concurrent binding/edit/delete request
	// for as long as the slowest Worker takes. Release is idempotent; the defer
	// above remains the safety net for error returns.
	guard.Release()
	// Deleting the remote also removes its admin-managed default-target
	// binding, so no region keeps advertising an unavailable target.
	s.deleteRemoteFromWorkers(remote.Name)
	s.publishWorkersForRemoteRegions(remote)
	w.WriteHeader(http.StatusNoContent)
}

// fsBucketAddressed reports whether fs names a bucket-addressed remote. Only
// those backends can hold an object and a prefix directory with the same name,
// so only they need the trailing-slash distinction: the directory-form retry
// below and keeping remote's trailing slash in aliasFSStat. Filesystem backends
// trim that slash instead (POSIX "file.txt/" is ENOTDIR).
func (s *Server) fsBucketAddressed(fs string) bool {
	colon := strings.IndexByte(fs, ':')
	if colon <= 0 {
		return false
	}
	remote, ok := s.Store.GetRemoteByName(fs[:colon])
	return ok && remote.BucketAddressed()
}

// ambiguousBucketFileListing reports whether listing is the one shape a real
// file and a directory sharing that file's name can produce on a bucket
// backend: one file entry named after the listed path's last segment.
func ambiguousBucketFileListing(fs, remote string, listing rclonemodel.TopLevelListing) bool {
	if listing.Truncated || len(listing.Directories) != 0 || len(listing.Files) != 1 {
		return false
	}
	path := strings.Trim(strings.TrimSpace(remote), "/")
	if path == "" {
		colon := strings.IndexByte(fs, ':')
		if colon < 0 {
			return false
		}
		path = strings.Trim(strings.TrimSpace(fs[colon+1:]), "/")
	}
	leaf := path
	if slash := strings.LastIndexByte(path, '/'); slash >= 0 {
		leaf = path[slash+1:]
	}
	return leaf != "" && listing.Files[0] == leaf
}

// listTopLevelForBrowse lists one directory for the file browser.
//
// On a bucket backend an object and a directory prefix can share a name (an
// object "dir" and children under "dir/"). Without a trailing slash rclone
// resolves the unslashed path to the object: operations/fsinfo answers "is a
// file not a directory", or lsf prints the object's own name as an
// ambiguous single-entry listing, hiding the directory the browser is trying
// to enter. Retry once with a trailing slash for those two shapes and keep
// that answer only when it yields entries; a true file path must stay the
// original result rather than becoming an empty directory.
func (s *Server) listTopLevelForBrowse(ctx context.Context, selection *listWorkerSelection, fs, remote string) (rclonemodel.TopLevelListing, error) {
	listing, err := selection.Client.ListTopLevel(ctx, selection.FS, remote)
	if !s.fsBucketAddressed(fs) {
		return listing, err
	}
	retryUncertain := false
	switch {
	case err != nil:
		retryUncertain = isNotADirectoryErr(err)
	case ambiguousBucketFileListing(fs, remote, listing):
		retryUncertain = true
	}
	if !retryUncertain {
		return listing, err
	}
	retryFS, retryRemote := selection.FS, remote
	if retryRemote != "" {
		retryRemote = strings.TrimRight(retryRemote, "/") + "/"
	} else {
		retryFS = strings.TrimRight(retryFS, "/") + "/"
	}
	retry, retryErr := selection.Client.ListTopLevel(ctx, retryFS, retryRemote)
	if retryErr != nil {
		// The retry only supplements an ambiguous answer. If it fails, keep the
		// original answer (the original error, or the single-entry listing)
		// instead of masking it with an unrelated retry error.
		return listing, err
	}
	if len(retry.Directories) == 0 && len(retry.Files) == 0 && !retry.Truncated {
		return listing, err
	}
	return retry, nil
}

// handleFsListDirs lists first-level directories (or S3 prefixes) for a
// given fs. Query params: fs (required, e.g. "s3box:" or "mylocal:"),
// region (required scheduling region), remote (optional sub-path, default "").
func (s *Server) handleFsListDirs(w http.ResponseWriter, r *http.Request) {
	fs := r.URL.Query().Get("fs")
	if fs == "" {
		writeError(w, http.StatusBadRequest, fmt.Errorf("fs parameter is required"))
		return
	}
	// 入口替换（文档 §4.3）：remote 非空时只替换 remote，否则替换 fs 的路径部分
	// （空路径 = alias 根）。未命中/未配置 → 原样透传。
	remoteParam := r.URL.Query().Get("remote")
	fs, remoteParam = s.aliasFSBrowse(fs, remoteParam)
	region := strings.TrimSpace(r.URL.Query().Get("region"))
	if region == "" {
		writeError(w, http.StatusBadRequest, fmt.Errorf("region parameter is required"))
		return
	}
	if !s.regionExists(region) {
		writeError(w, http.StatusBadRequest, fmt.Errorf("region %q does not exist", region))
		return
	}
	if configuredRegion, ok := s.remoteRegionForFS(fs); ok && configuredRegion != region {
		writeError(w, http.StatusBadRequest, fmt.Errorf("selected region %q does not match remote region %q", region, configuredRegion))
		return
	}
	remote := remoteParam // optional sub-path（已按 alias 规则归一化）
	// 访问控制与挂载点约束都作用于完整目标路径：fs 可能只是 "name:"，真正的
	// 路径在 remote 里，只校验 fs 会被 fs=name: + remote=/etc 绕过。
	if err := s.requireFsRemoteFSAccess(w, r, joinStatFS(fs, remote)); err != nil {
		return
	}

	selection, err := s.schedulableClientForFS(fs, region)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	s.logCtx(ctx).Info("fs list-dirs", append([]zap.Field{
		zap.String("fs", fs),
		zap.String("resolved_fs", selection.FS),
		zap.String("remote", remote),
		zap.Bool("local_path", selection.LocalPath),
	}, browseSelectionFields(selection)...)...)
	// ListTopLevel 保留已读样本和 truncated 标记：目录超过上限时调用方仍能
	// 区分"空目录"和"结果被截断"，而不是拿到一个无法解释的空 dirs。
	listing, err := s.listTopLevelForBrowse(ctx, selection, fs, remote)
	if err != nil {
		if isDirectoryNotFoundErr(err) {
			s.logBrowseNotFound(ctx, "fs list-dirs", selection)
			writeJSON(w, http.StatusNotFound, map[string]string{
				"code":  "directory_not_found",
				"error": "directory not found",
			})
			return
		}
		s.logCtx(ctx).Warn("fs list-dirs: worker call failed", append(browseSelectionFields(selection), logging.Err(err))...)
		writeError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"dirs": listing.Directories, "truncated": listing.Truncated})
}

// handleFsListFiles lists the immediate children (directories and files) of a
// given fs + remote path and optionally filters them by a case-insensitive
// name search. Query params: fs (required), region (required scheduling
// region), remote (optional sub-path), search (optional name filter).
func (s *Server) handleFsListFiles(w http.ResponseWriter, r *http.Request) {
	fs := r.URL.Query().Get("fs")
	if fs == "" {
		writeError(w, http.StatusBadRequest, fmt.Errorf("fs parameter is required"))
		return
	}
	// 入口替换：与 list-dirs 规则一致（见 handleFsListDirs 的注释）。
	remoteParam := r.URL.Query().Get("remote")
	fs, remoteParam = s.aliasFSBrowse(fs, remoteParam)
	region := strings.TrimSpace(r.URL.Query().Get("region"))
	if region == "" {
		writeError(w, http.StatusBadRequest, fmt.Errorf("region parameter is required"))
		return
	}
	if !s.regionExists(region) {
		writeError(w, http.StatusBadRequest, fmt.Errorf("region %q does not exist", region))
		return
	}
	if configuredRegion, ok := s.remoteRegionForFS(fs); ok && configuredRegion != region {
		writeError(w, http.StatusBadRequest, fmt.Errorf("selected region %q does not match remote region %q", region, configuredRegion))
		return
	}
	remote := remoteParam // 已按 alias 规则归一化
	search := strings.TrimSpace(r.URL.Query().Get("search"))
	// 同 list-dirs：校验完整目标路径（fs 根 + remote 子路径）。
	if err := s.requireFsRemoteFSAccess(w, r, joinStatFS(fs, remote)); err != nil {
		return
	}

	selection, err := s.schedulableClientForFS(fs, region)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	s.logCtx(ctx).Info("fs list-files", append([]zap.Field{
		zap.String("fs", fs),
		zap.String("resolved_fs", selection.FS),
		zap.String("remote", remote),
		zap.String("search", search),
		zap.Bool("local_path", selection.LocalPath),
	}, browseSelectionFields(selection)...)...)
	listing, err := s.listTopLevelForBrowse(ctx, selection, fs, remote)
	if err != nil {
		if isDirectoryNotFoundErr(err) {
			s.logBrowseNotFound(ctx, "fs list-files", selection)
			writeJSON(w, http.StatusNotFound, map[string]string{
				"code":  "directory_not_found",
				"error": "directory not found",
			})
			return
		}
		s.logCtx(ctx).Warn("fs list-files: worker call failed", append(browseSelectionFields(selection), logging.Err(err))...)
		writeError(w, http.StatusBadGateway, err)
		return
	}
	dirs, files := listing.Directories, listing.Files

	if search != "" {
		search = strings.ToLower(search)
		dirs = filterEntriesByName(dirs, search)
		files = filterEntriesByName(files, search)
	}
	sort.Strings(dirs)
	sort.Strings(files)

	const maxEntries = 1000
	// A truncated agent-side listing means the directory held more entries than
	// the Agent was willing to enumerate; report that rather than presenting a
	// partial page as complete.
	truncated := listing.Truncated || len(dirs)+len(files) > maxEntries
	if truncated {
		remaining := maxEntries
		if len(dirs) > remaining {
			dirs = dirs[:remaining]
			remaining = 0
		} else {
			remaining -= len(dirs)
		}
		if remaining == 0 {
			files = files[:0]
		} else if len(files) > remaining {
			files = files[:remaining]
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"dirs":      dirs,
		"files":     files,
		"truncated": truncated,
	})
}

func (s *Server) statDirFallbackAllowed(fs, remote string) bool {
	if strings.Trim(remote, "/") == "" {
		return false
	}
	if typ, _ := s.remoteTypeForFS(fs); typ == "s3" {
		return !strings.Contains(strings.Trim(remote, "/"), "/")
	}
	return true
}

func joinStatFS(fs, remote string) string {
	if strings.HasSuffix(fs, ":") {
		return fs + remote
	}
	return strings.TrimRight(fs, "/") + "/" + strings.TrimLeft(remote, "/")
}

// localProbePath builds the absolute path a filesystem remote should stat for
// (fsRoot, subPath). rclone joins the remote's root with a root-relative sub
// path (a leading "/" there does not make it absolute), but a whole-path form
// that went through alias conversion can already contain the root, so joining
// it naively would double the prefix ("/tmp" + "/tmp/data"). fsRoot may carry a
// named remote prefix ("vepfs:/mnt/nas"), which must be compared separately:
// the sub path never contains it. The result is the rclone spec to use with an
// empty remote.
func localProbePath(fsRoot, subPath string) string {
	fsRoot = strings.TrimSpace(fsRoot)
	subPath = strings.TrimSpace(subPath)
	name, root := "", fsRoot
	if idx := strings.IndexByte(fsRoot, ':'); idx >= 0 {
		name, root = fsRoot[:idx+1], fsRoot[idx+1:]
	}
	// A named remote with no root keeps the sub path as-is: it is already
	// relative to that remote's own root, so there is nothing to join.
	if root == "" && name != "" {
		return name + subPath
	}
	return name + joinRootSubPath(root, subPath)
}

// joinRootSubPath joins a filesystem root and a root-relative sub path into one
// absolute path. root may be "" (treated as "/") and may carry a trailing
// slash; subPath may be "", absolute, or already contain root when alias
// conversion produced a whole-path form.
//
// This is the single implementation of the join. localProbePath and
// localStatPathForWorker both call it and differ only in how they treat a
// remote-name prefix: localProbePath keeps it, localStatPathForWorker rejects
// it. Duplicating the branches instead would let the two routes disagree about
// the same path — one reporting "exists" through rclone and "does not exist"
// through the POSIX stat — which is impossible to notice from either side.
func joinRootSubPath(root, subPath string) string {
	trimmedRoot := strings.TrimRight(root, "/")
	if trimmedRoot == "" {
		trimmedRoot = "/"
	}
	if subPath == "" {
		return trimmedRoot
	}
	// A root of "/" holds every path, but a relative sub path still needs the
	// leading slash: rclone would otherwise treat it as relative to the Agent's
	// working directory (or the SFTP user's home).
	if trimmedRoot == "/" {
		return "/" + strings.TrimLeft(subPath, "/")
	}
	// A whole-path form (alias conversion) can already include the root. Compare
	// on segment boundaries so root "/mnt/a" does not swallow "/mnt/ab/c".
	if subPath == trimmedRoot || strings.HasPrefix(subPath, trimmedRoot+"/") {
		return subPath
	}
	return trimmedRoot + "/" + strings.TrimLeft(subPath, "/")
}

// isDirectoryNotFoundErr reports whether rclone answered "directory not
// found". The error may be the raw *HTTPError (direct RC calls) or the Agent's
// wrapped string form: an RC failure keeps "status=404 body=..." in the text,
// while an lsf failure ("error listing: directory not found") has no status at
// all. Match the message in the wrapped form so both paths are recognised.
func isDirectoryNotFoundErr(err error) bool {
	if err == nil {
		return false
	}
	var rcErr *rclonemodel.HTTPError
	if errors.As(err, &rcErr) {
		return rcErr.StatusCode == http.StatusNotFound &&
			strings.Contains(strings.ToLower(rcErr.Body), "directory not found")
	}
	return strings.Contains(strings.ToLower(err.Error()), "directory not found")
}

func filterEntriesByName(entries []string, lowerQuery string) []string {
	if lowerQuery == "" {
		return entries
	}
	out := make([]string, 0, len(entries))
	for _, entry := range entries {
		if strings.Contains(strings.ToLower(entry), lowerQuery) {
			out = append(out, entry)
		}
	}
	return out
}

// rcParams returns the rclone config parameters for a remote, stripping
// control-plane-only keys (sftp root, dm_*).
//
// s3Defaults supplies the backend defaults still to apply. They are needed for
// two different reasons, and conflating them caused a real regression once:
//
//   - New remotes already carry the defaults in params, written at create time
//     from the [remote_defaults.*] candidates the operator saw.
//   - Remotes created before that existed never got them, and env_auth /
//     no_check_bucket are load-bearing on upload: without no_check_bucket each
//     object probes the bucket, which several gateways answer with
//     TooManyBuckets and the whole task fails.
//
// So this keeps a fallback, but reads it from the same config the console offers
// rather than a second hard-coded copy. Passing nil skips the fallback entirely,
// which is what the sendable-parameter view uses.
func rcParams(remote *model.Remote, s3Defaults map[string]string) map[string]string {
	params := make(map[string]string, len(remote.Params))
	for k, v := range remote.Params {
		params[k] = v
	}
	for key, value := range s3Defaults {
		if _, present := params[key]; !present {
			params[key] = value
		}
	}
	// A filesystem remote with SFTP enabled is pushed as an rclone sftp backend.
	// Connection keys (host/user/port/key_pem) are bare and kept. Every sftp_*
	// key is control-plane-only (the sftp_enabled flag, plus any legacy
	// sftp_host/sftp_user/sftp_key_pem/sftp_dm_key_file left over from an
	// older naming scheme), so strip the whole sftp_ namespace along with any
	// stray root/key_file; rclone's sftp backend never accepts them.
	if remote.FileSystemSFTPEnabled() {
		delete(params, "root")
		delete(params, "key_file")
		for k := range params {
			if strings.HasPrefix(k, "sftp_") {
				delete(params, k)
			}
		}
		if keyPEM := params["key_pem"]; keyPEM != "" {
			params["key_pem"] = normalizeRcloneSFTPKeyPEM(keyPEM)
		}
	}
	// dm_ 前缀键（dm_region、dm_path_display、dm_path_actual…）是控制面元数据，
	// 不是 rclone 连接参数；local_root/dm_key_file 同理。统一在这里剔除，
	// 新增控制面参数无需再改工作节点下发逻辑。
	for key := range params {
		if model.IsControlPlaneParam(key) {
			delete(params, key)
		}
	}
	delete(params, localRootParamKey)
	delete(params, dmKeyFileParamKey)
	return params
}

// remoteRCParams is rcParams with this server's configured s3 defaults applied,
// minus any the operator explicitly declined for this remote.
//
// The exclusion is what makes the console switch mean something: without it a
// declined no_check_bucket would be re-added by the fallback on the next push,
// so the remote would silently keep the very behaviour the operator turned off.
func (s *Server) remoteRCParams(remote *model.Remote) map[string]string {
	var s3Defaults map[string]string
	if remote.Type == "s3" {
		s3Defaults = s.remoteDefaults.ForType("s3")
		if declined := remote.DefaultsDisabled(); len(declined) > 0 {
			kept := make(map[string]string, len(s3Defaults))
			for key, value := range s3Defaults {
				if !declined[key] {
					kept[key] = value
				}
			}
			s3Defaults = kept
		}
	}
	return rcParams(remote, s3Defaults)
}

// pushRemoteToWorkers applies the authoritative inventory through Agent commands.
func (s *Server) pushRemoteToWorkers(remote *model.Remote) []string {
	// A pure filesystem remote needs no rclone config, but still triggers a
	// local-mount refresh. One with SFTP enabled must also push its rclone sftp
	// config to Workers.
	if remote.Type == "local" {
		s.enqueueLocalMountRefreshForRemote(remote)
		if !remote.FileSystemSFTPEnabled() {
			return []string{"文件系统远端无需推送配置"}
		}
	}
	return s.pushRemoteInventory(remote.Name)
}

const remoteConfigPushConcurrency = 8
const remoteConfigPushTimeout = 15 * time.Second

func (s *Server) pushRemoteInventory(changedRemote string) []string {
	started := time.Now()
	workers := s.Store.ListWorkers()
	results := make([]string, len(workers))
	s.log().Info("remote sync: batch start",
		zap.String("remote", changedRemote),
		zap.Int("workers", len(workers)),
		zap.Int("concurrency", remoteConfigPushConcurrency),
		zap.String("worker_timeout", remoteConfigPushTimeout.String()),
	)
	if len(workers) == 0 {
		s.log().Warn("remote sync: batch skipped",
			zap.String("remote", changedRemote),
			zap.String("reason", "no-workers"),
		)
		return []string{"无在线工作节点，配置未推送"}
	}
	var wg sync.WaitGroup
	slots := make(chan struct{}, remoteConfigPushConcurrency)
	for i, w := range workers {
		if w.Status != model.WorkerStatusOnline || w.ConnectionState != "connected" {
			s.log().Debug("remote sync: skip remote worker",
				zap.String("remote", changedRemote),
				zap.String("worker_id", w.ID),
				zap.String("addr", w.RCAddr),
				zap.String("region", w.Region),
				zap.String("status", string(w.Status)),
				zap.String("connection", w.ConnectionState),
				zap.String("reason", "not-connected"),
			)
			results[i] = fmt.Sprintf("%s: 离线，跳过", workerResultName(w))
			continue
		}
		slots <- struct{}{}
		wg.Add(1)
		go func(i int, w *model.Worker) {
			defer wg.Done()
			defer func() { <-slots }()
			// Queue time and another Worker's delivery must not consume this
			// Worker's timeout. One slow Agent must not block healthy Agents.
			ctx, cancel := context.WithTimeout(context.Background(), remoteConfigPushTimeout)
			defer cancel()
			workerStarted := time.Now()
			s.log().Info("remote sync: applying remote",
				zap.String("remote", changedRemote),
				zap.String("worker_id", w.ID),
				zap.String("addr", w.RCAddr),
				zap.String("region", w.Region),
			)
			if err := s.applyRemoteSnapshotToAgent(ctx, w); err != nil {
				s.log().Error("remote sync: apply failed",
					zap.String("remote", changedRemote),
					zap.String("worker_id", w.ID),
					zap.Float64("elapsed_ms", float64(time.Since(workerStarted))/float64(time.Millisecond)),
					logging.Err(err),
				)
				results[i] = fmt.Sprintf("%s: 失败 - %v", workerResultName(w), err)
			} else {
				s.log().Info("remote sync: apply succeeded",
					zap.String("remote", changedRemote),
					zap.String("worker_id", w.ID),
					zap.Float64("elapsed_ms", float64(time.Since(workerStarted))/float64(time.Millisecond)),
				)
				results[i] = fmt.Sprintf("%s: 成功", workerResultName(w))
			}
		}(i, w)
	}
	wg.Wait()
	s.log().Info("remote sync: batch finished",
		zap.String("remote", changedRemote),
		zap.Int("workers", len(workers)),
		zap.Float64("elapsed_ms", float64(time.Since(started))/float64(time.Millisecond)),
	)
	return results
}

func workerResultName(worker *model.Worker) string {
	if worker == nil {
		return "unknown-worker"
	}
	if strings.TrimSpace(worker.ID) != "" {
		return worker.ID
	}
	if strings.TrimSpace(worker.RCAddr) != "" {
		return worker.RCAddr
	}
	return "unknown-worker"
}

// PushAllRemotesToWorker asynchronously applies the authoritative remote
// inventory after an Agent connects.
func (s *Server) PushAllRemotesToWorker(worker *model.Worker) {
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		if err := s.applyRemoteSnapshotToAgent(ctx, worker); err != nil {
			s.log().Error("remote sync: apply inventory to agent failed",
				zap.String("worker_id", worker.ID),
				logging.Err(err),
			)
		}
	}()
	s.enqueueWorkerMountRefresh(worker)
}

func (s *Server) enqueueWorkerMountRefresh(worker *model.Worker) {
	if worker == nil || worker.ID == "" {
		return
	}
	if _, loaded := s.mountQueries.LoadOrStore(worker.ID, "running"); loaded {
		s.mountQueries.Store(worker.ID, "pending")
		return
	}
	go func() {
		for {
			s.mountQueries.Store(worker.ID, "running")
			s.refreshWorkerLocalMounts(worker.ID)
			if value, _ := s.mountQueries.Load(worker.ID); value != "pending" {
				s.mountQueries.Delete(worker.ID)
				return
			}
		}
	}()
}

// EnqueueWorkerMountRefresh exposes the async local-mount query to the Agent
// control server after a worker connects, without coupling main.go to the
// private workerOperations seam.
func (s *Server) EnqueueWorkerMountRefresh(worker *model.Worker) {
	s.enqueueWorkerMountRefresh(worker)
}

func (s *Server) enqueueAllConnectedMountRefresh() {
	for _, worker := range s.Store.ListWorkers() {
		if worker.ConnectionState == "connected" {
			s.enqueueWorkerMountRefresh(worker)
		}
	}
}

func (s *Server) enqueueLocalMountRefreshForRemote(remote *model.Remote) {
	if remote == nil || remote.Type != "local" {
		return
	}
	region := strings.TrimSpace(remote.Params[dmRegionParamKey])
	for _, worker := range s.Store.ListWorkers() {
		if worker.ConnectionState == "connected" && strings.TrimSpace(worker.Region) == region {
			s.enqueueWorkerMountRefresh(worker)
		}
	}
}

func (s *Server) refreshWorkerLocalMounts(workerID string) {
	worker, ok := s.Store.GetWorker(workerID)
	if !ok {
		return
	}
	if worker.ConnectionState != "connected" {
		return
	}
	candidates := s.localRemoteMountPointsForRegion(worker.Region)
	startedAt := time.Now().UTC()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	result, err := s.clientForWorker(worker).QueryLocalMounts(ctx, candidates)
	update := store.WorkerLocalMountUpdate{
		WorkerID: workerID, Region: worker.Region, AgentEpoch: worker.AgentEpoch, ConnectionID: worker.ConnectionID,
		StartedAt: startedAt, CheckedAt: time.Now().UTC(),
	}
	if err != nil {
		update.Error = err.Error()
	} else {
		update.MountPoints = mergeLocalMountResult(result)
	}
	updated, updateErr := s.Store.UpdateWorkerLocalMounts(update)
	if updateErr != nil {
		s.log().Error("worker local mount refresh persist failed",
			zap.String("worker_id", workerID),
			logging.Err(updateErr),
		)
		return
	}
	if !updated {
		s.log().Warn("worker local mount refresh discarded",
			zap.String("worker_id", workerID),
			zap.String("queried_region", worker.Region),
		)
		return
	}
	s.PublishWorkerUpdated(workerID)
}

func (s *Server) localRemoteMountPointsForRegion(region string) []string {
	region = strings.TrimSpace(region)
	if region == "" {
		return nil
	}
	var candidates []string
	seen := make(map[string]struct{})
	for _, remote := range s.Store.ListRemotes() {
		if remote.Type != "local" || strings.TrimSpace(remote.Params[dmRegionParamKey]) != region {
			continue
		}
		for _, mountPoint := range nonEmptyRemoteMountPoints(remote.MountPoints) {
			mountPoint = normalizeCandidatePath(mountPoint)
			if mountPoint == "" {
				continue
			}
			if _, ok := seen[mountPoint]; ok {
				continue
			}
			seen[mountPoint] = struct{}{}
			candidates = append(candidates, mountPoint)
		}
	}
	return candidates
}

func mergeLocalMountResult(result *agentv1.LocalMountsResult) []string {
	if result == nil {
		return nil
	}
	merged := make([]string, 0, len(result.MountPoints)+len(result.AccessiblePaths))
	merged = append(merged, result.MountPoints...)
	merged = append(merged, result.AccessiblePaths...)
	return merged
}

func normalizeCandidatePath(value string) string {
	value = strings.TrimSpace(value)
	if value == "/" {
		return "/"
	}
	return strings.TrimRight(value, "/")
}

// deleteRemoteFromWorkers reapplies the authoritative inventory after a
// remote is deleted.
func (s *Server) deleteRemoteFromWorkers(name string) {
	s.pushRemoteInventory(name)
	s.enqueueAllConnectedMountRefresh()
}

func (s *Server) applyRemoteSnapshotToAgent(ctx context.Context, worker *model.Worker) error {
	if s.AgentCommands == nil {
		return fmt.Errorf("Agent command gateway is not configured")
	}
	// Serialize only this Worker's versions (including reconnect pushes).
	// Keep the gate for its lifetime so waiting callers cannot acquire two
	// different gates for the same Worker. Waiting is bounded by the caller.
	value, _ := s.remoteConfigLocks.LoadOrStore(worker.ID, make(chan struct{}, 1))
	gate := value.(chan struct{})
	select {
	case gate <- struct{}{}:
		defer func() { <-gate }()
	case <-ctx.Done():
		return fmt.Errorf("wait for worker %s remote config apply: %w", worker.ID, ctx.Err())
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	remotes := s.Store.ListRemotes()
	sort.Slice(remotes, func(i, j int) bool { return remotes[i].Name < remotes[j].Name })
	action := &agentv1.UpdateRemoteConfig{}
	for _, remote := range remotes {
		// A pure filesystem remote needs no rclone config; one with SFTP enabled
		// is pushed as an rclone sftp backend named after the remote.
		if remote.Type == "local" && !remote.FileSystemSFTPEnabled() {
			continue
		}
		rcType := remote.Type
		if remote.FileSystemSFTPEnabled() {
			rcType = "sftp"
		}
		action.Remotes = append(action.Remotes, &agentv1.RemoteConfig{
			Name: remote.Name, Type: rcType, Parameters: s.remoteRCParams(remote),
		})
	}
	// Appended after the sorted user remotes so the config hash stays stable.
	// The name is reserved: user remotes cannot produce it (they come from the
	// store) and the copy command depends on it being exactly this.
	if s.ManifestArchiveRemote != nil {
		action.Remotes = append(action.Remotes, s.ManifestArchiveRemote)
	}
	canonical, err := (proto.MarshalOptions{Deterministic: true}).Marshal(action)
	if err != nil {
		return err
	}
	hash := sha256.Sum256(canonical)
	action.RemoteConfigVersion = fmt.Sprintf("sha256-%x", hash[:])
	canonical, err = (proto.MarshalOptions{Deterministic: true}).Marshal(action)
	if err != nil {
		return err
	}
	hash = sha256.Sum256(canonical)
	action.ConfigHash = hash[:]
	current, ok := s.Store.GetWorker(worker.ID)
	if !ok {
		return fmt.Errorf("worker %s disappeared before remote config apply", worker.ID)
	}
	if current.ConnectionState != "connected" {
		return fmt.Errorf("worker %s is not connected before remote config apply", worker.ID)
	}
	updated := *current
	current = &updated
	// Agent reconnects replay the authoritative inventory. If the Agent
	// already reports this exact version, do not create another command or
	// temporarily drain the Worker on every reconnect.
	if current.EffectiveConfigVersion == action.RemoteConfigVersion {
		if current.PendingConfigVersion == "" && current.SchedulingReason != "remote_config_pending" {
			return nil
		}
		if current.SchedulingReason == "remote_config_pending" {
			current.PendingConfigVersion = ""
			if current.ConnectionState == "connected" && current.HealthState == "healthy" {
				current.SchedulingDisabled = false
				current.SchedulingState = "enabled"
				current.SchedulingReason = ""
			}
			if err := s.Store.UpdateWorker(current); err != nil {
				return err
			}
			s.PublishWorkerUpdated(current.ID)
		}
		return nil
	}
	previousDisabled := current.SchedulingDisabled
	previousSchedulingState := current.SchedulingState
	previousSchedulingReason := current.SchedulingReason
	previousPendingVersion := current.PendingConfigVersion
	if current.SchedulingReason != "operator_disabled" {
		current.SchedulingDisabled = true
		current.SchedulingState = "disabled"
		current.SchedulingReason = "remote_config_pending"
	}
	current.PendingConfigVersion = action.RemoteConfigVersion
	if err := s.Store.UpdateWorker(current); err != nil {
		return err
	}
	s.PublishWorkerUpdated(current.ID)
	_, err = s.AgentCommands.Execute(ctx, worker.ID, "config", "update_remote_config", &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_CONFIG,
		Action: &agentv1.Command_UpdateRemoteConfig{UpdateRemoteConfig: action},
	})
	if err != nil {
		// A failed or timed-out delivery must not leave a Worker stuck in the
		// transient remote_config_pending state. Only roll back our own marker;
		// an operator action or a newer config update wins over this cleanup.
		if latest, exists := s.Store.GetWorker(worker.ID); exists &&
			latest.SchedulingReason == "remote_config_pending" &&
			latest.PendingConfigVersion == action.RemoteConfigVersion {
			restored := *latest
			latest = &restored
			latest.SchedulingDisabled = previousDisabled
			latest.SchedulingState = previousSchedulingState
			latest.SchedulingReason = previousSchedulingReason
			latest.PendingConfigVersion = previousPendingVersion
			if updateErr := s.Store.UpdateWorker(latest); updateErr != nil {
				s.log().Error("remote sync: restore worker scheduling state after failed config apply",
					zap.String("worker_id", worker.ID),
					logging.Err(updateErr),
				)
			} else {
				s.PublishWorkerUpdated(latest.ID)
			}
		}
		return err
	}
	current, ok = s.Store.GetWorker(worker.ID)
	if !ok {
		return nil
	}
	updated = *current
	current = &updated
	current.EffectiveConfigVersion = action.RemoteConfigVersion
	current.PendingConfigVersion = ""
	if current.SchedulingReason == "remote_config_pending" && current.ConnectionState == "connected" && current.HealthState == "healthy" {
		current.SchedulingDisabled = false
		current.SchedulingState = "enabled"
		current.SchedulingReason = ""
	}
	if err := s.Store.UpdateWorker(current); err != nil {
		return err
	}
	s.PublishWorkerUpdated(current.ID)
	return nil
}

// inlinePathsSize estimates what a batch of paths costs on the wire when it
// rides a StartCopy command: a tag byte and a varint length prefix per entry,
// plus the entry itself. The Server's gRPC send limit is enforced on the encoded
// envelope, so this has to bound the encoded form rather than the count.
func inlinePathsSize(paths []string) int {
	var size int
	for _, p := range paths {
		size += 1 + varintLen(len(p)) + len(p)
	}
	return size
}

// varintLen is the protobuf length-prefix size for n bytes.
func varintLen(n int) int {
	switch {
	case n < 1<<7:
		return 1
	case n < 1<<14:
		return 2
	case n < 1<<21:
		return 3
	default:
		return 4
	}
}

// batchPaths splits paths into batches bounded by both a count and an encoded
// byte budget.
//
// The count bound alone is not a size bound: defaultFilesPerShard is 500,000,
// and 400,000 paths of ~12 bytes already encodes to ~6 MB, past the 4 MiB gRPC
// envelope limit the Server enforces when it sends the command. A production
// Worker hit exactly that: the session dropped, the Agent reconnected, and the
// Server redelivered the same oversized command until tasks were deleted.
//
// A single path larger than the whole budget still becomes its own batch: the
// caller must be able to make progress on it, and the upload path already
// rejects paths that long (maxInlineFilterPathBytesPerLine).
func batchPaths(paths []string, maxCount, maxBytes int) [][]string {
	if len(paths) == 0 {
		return nil
	}
	if maxCount <= 0 {
		maxCount = len(paths)
	}
	// A non-positive budget means "count bound only". Every production caller
	// passes a real budget, so this is a test seam, not a default.
	var batches [][]string
	batch := make([]string, 0, min(maxCount, len(paths)))
	bytes := 0
	for _, p := range paths {
		entry := 1 + varintLen(len(p)) + len(p)
		if len(batch) > 0 && (len(batch) >= maxCount || bytes+entry > maxBytes) {
			batches = append(batches, batch)
			batch = make([]string, 0, min(maxCount, len(paths)))
			bytes = 0
		}
		batch = append(batch, p)
		bytes += entry
	}
	if len(batch) > 0 {
		batches = append(batches, batch)
	}
	return batches
}

// agentInlineBatchBytes is the live byte budget for paths inlined into an Agent
// command. Tests lower it through SetAgentInlineBatchBytes so a small fixture
// can exercise the split without materializing hundreds of thousands of paths.
var inlineBatchBudget atomic.Int64

func init() { inlineBatchBudget.Store(defaultMaxAgentInlineBatchBytes) }

// inlineBatchBytes reads the live budget.
func inlineBatchBytes() int { return int(inlineBatchBudget.Load()) }

// SetAgentInlineBatchBytes overrides the inline path budget. n below 1 is
// ignored so a misconfigured override cannot make every shard empty.
func SetAgentInlineBatchBytes(n int) {
	if n > 0 {
		inlineBatchBudget.Store(int64(n))
	}
}

// SetRemoteDefaults injects the resolved [remote_defaults.*] candidates. The
// zero value keeps the built-in defaults, so tests and embedders need not call
// this. The config is normalized here so callers that construct it directly
// (rather than through config.Load) still see canonical values; invalid input
// is kept as-is because startup validation rejects it.
func (s *Server) SetRemoteDefaults(defaults config.RemoteDefaultsConfig) {
	if normalized, err := defaults.Normalize(); err == nil {
		defaults = normalized
	}
	s.remoteDefaults = defaults
}

// remoteDefaultDisables converts the request's declined-key list into a set.
func remoteDefaultDisables(keys []string) map[string]bool {
	out := make(map[string]bool, len(keys))
	for _, key := range keys {
		if key = strings.TrimSpace(key); key != "" {
			out[key] = true
		}
	}
	return out
}

// validateDefaultDisables rejects declined keys that this server does not offer.
// Without it a typo silently becomes a no-op: the key is recorded as "declined"
// but was never going to be applied anyway, so the operator believes a setting
// is off when in fact nothing ever controlled it.
func (s *Server) validateDefaultDisables(backendType string, declined map[string]bool) error {
	if len(declined) == 0 {
		return nil
	}
	offered := map[string]bool{}
	for _, candidate := range s.remoteDefaults.Candidates(backendType) {
		offered[candidate.Key] = true
	}
	unknown := make([]string, 0, len(declined))
	for key := range declined {
		if !offered[key] {
			unknown = append(unknown, key)
		}
	}
	if len(unknown) == 0 {
		return nil
	}
	sort.Strings(unknown)
	return fmt.Errorf("defaults_disabled 中有当前服务端未提供的参数：%s", strings.Join(unknown, "、"))
}

// applicableDefaultDisables keeps only the declined keys the given backend type
// still offers. Used when carrying a stored decision forward across an edit that
// did not resubmit it: a type change (sftp → local) or a removed server-side
// default would otherwise leave a key recorded that the console can never show,
// and rejecting it would lock the remote out of every future save.
func (s *Server) applicableDefaultDisables(backendType string, declined map[string]bool) map[string]bool {
	if len(declined) == 0 {
		return declined
	}
	offered := make(map[string]bool, len(declined))
	for _, candidate := range s.remoteDefaults.Candidates(backendType) {
		offered[candidate.Key] = true
	}
	kept := make(map[string]bool, len(declined))
	for key := range declined {
		if offered[key] {
			kept[key] = true
		}
	}
	return kept
}

// keysOf returns the keys of a set, for recording a decision in params.
func keysOf(set map[string]bool) []string {
	keys := make([]string, 0, len(set))
	for key, on := range set {
		if on {
			keys = append(keys, key)
		}
	}
	return keys
}
