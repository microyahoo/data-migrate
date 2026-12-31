// Command server is the DataFlux control plane entry
// point: it wires the Store, Scheduler and API together,
// serves the reference JS frontend, and listens for HTTP requests.
//
// Configuration is loaded in the following priority order
// (higher entries win):
//
//  1. Command-line flags
//  2. TOML config file (default: dataflux.toml in the current directory)
//  3. Built-in defaults
//
// Example dataflux.toml:
//
//	[server]
//	addr = ":8080"
//	grpc_addr = ":9090"
//
//	[postgres]
//	dsn = "postgres://user:pass@localhost:5432/dataflux"
//
//	[redis]
//	addr     = "localhost:6379"
//	password = ""
//	db       = 0
package main

import (
	"bytes"
	"context"
	"embed"
	"fmt"
	"html"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/spf13/cobra"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentserver"
	"github.com/microyahoo/dataflux/internal/api"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/baseline"
	"github.com/microyahoo/dataflux/internal/config"
	"github.com/microyahoo/dataflux/internal/leader"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/manifeststore"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/notify/feishu"
	"github.com/microyahoo/dataflux/internal/observability"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

//go:embed static
var staticFS embed.FS

const versionPlaceholder = "{{DATAFLUX_VERSION}}"

// grpcMaxEnvelopeBytes is the Agent control-plane message limit, resolved once
// from config so the gRPC options, the ServerHello advertisement and the
// publish-time size check cannot disagree.
var grpcMaxEnvelopeBytes = agentserver.DefaultMaxEnvelopeBytes

func main() {
	var (
		cfgFile         string
		addrFlag        string
		grpcAddrFlag    string
		metricsAddrFlag string
		pgFlag          string
		redisFlag       string
		logFormatFlag   string
		debugFlag       bool
	)

	rootCmd := &cobra.Command{
		Use:   "dataflux-server",
		Short: "DataFlux control plane server",
		Long: `Command server is the DataFlux control plane entry point:
it wires the Store, Scheduler and API together, serves the reference
JS frontend, and listens for HTTP requests.

Configuration is loaded in the following priority order (higher entries win):
  1. Command-line flags
  2. TOML config file (default: dataflux.toml in the current directory)
  3. Built-in defaults`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runServer(cfgFile, addrFlag, grpcAddrFlag, metricsAddrFlag, pgFlag, redisFlag, logFormatFlag, debugFlag)
		},
	}

	rootCmd.Flags().StringVar(&cfgFile, "config", "dataflux.toml", "path to TOML config file (optional)")
	rootCmd.Flags().StringVar(&addrFlag, "addr", "", "override [server] addr from config")
	rootCmd.Flags().StringVar(&grpcAddrFlag, "grpc-addr", "", "override [server] grpc_addr from config")
	rootCmd.Flags().StringVar(&metricsAddrFlag, "metrics-addr", "", "override [server] metrics_addr from config")
	rootCmd.Flags().StringVar(&pgFlag, "pg-dsn", "", "override [postgres] dsn from config")
	rootCmd.Flags().StringVar(&redisFlag, "redis-addr", "", "override [redis] addr from config")
	rootCmd.Flags().StringVar(&logFormatFlag, "log-format", "", "log format: json (default) or console (DATAFLUX_LOG_FORMAT overrides)")
	rootCmd.Flags().BoolVar(&debugFlag, "debug", false, "enable verbose debug logging (DATAFLUX_LOG_LEVEL overrides)")

	rootCmd.SilenceUsage = true
	rootCmd.SilenceErrors = true
	if err := rootCmd.Execute(); err != nil {
		logging.ReportStartupError(err)
		os.Exit(1)
	}
}

func runServer(cfgFile, addrFlag, grpcAddrFlag, metricsAddrFlag, pgFlag, redisFlag, logFormatFlag string, debugFlag bool) error {
	// ── 1. load TOML config file (missing file is silently ignored) ──
	cfg, err := config.Load(cfgFile)
	if err != nil {
		return fmt.Errorf("load config %q: %w", cfgFile, err)
	}

	// ── 2. structured logging (before config warnings, which use it) ─
	level := zapcore.InfoLevel
	if debugFlag {
		level = zapcore.DebugLevel
	}
	envLogLevel := os.Getenv("DATAFLUX_LOG_LEVEL")
	resolvedLevel := logging.ParseLevel(envLogLevel, level)
	if err := logging.Setup(logging.Config{
		Format:  logging.ParseFormat(firstNonEmpty(os.Getenv("DATAFLUX_LOG_FORMAT"), logFormatFlag), logging.FormatJSON),
		Level:   resolvedLevel,
		Service: "server",
		Version: firstNonEmpty(os.Getenv("DATAFLUX_VERSION"), cfg.Server.Version),
	}); err != nil {
		return fmt.Errorf("configure logging: %w", err)
	}
	defer logging.Sync()
	logger := logging.L()
	if debugFlag && strings.TrimSpace(envLogLevel) != "" && resolvedLevel != zapcore.DebugLevel {
		logger.Warn("--debug overridden by DATAFLUX_LOG_LEVEL", zap.String("level", envLogLevel))
	}

	// ── 3. env vars override config file ─────────────────────────────
	// DATAFLUX_PG_DSN, DATAFLUX_REDIS_ADDR, etc. are the idiomatic
	// K8s way to inject secrets (via envFrom secretRef).
	cfg.ApplyEnv()

	// ── 4. CLI flags override config file (only when explicitly set) ─
	if addrFlag != "" {
		cfg.Server.Addr = addrFlag
	}
	if grpcAddrFlag != "" {
		cfg.Server.GRPCAddr = grpcAddrFlag
	}
	if metricsAddrFlag != "" {
		cfg.Server.MetricsAddr = metricsAddrFlag
	}
	if pgFlag != "" {
		cfg.Postgres.DSN = pgFlag
	}
	if redisFlag != "" {
		cfg.Redis.Addr = redisFlag
	}
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("validate configuration: %w", err)
	}
	if cfg.Auth.Disabled {
		logger.Warn("authentication and authorization are disabled: every request has administrator access")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	var shuttingDown atomic.Bool

	// ── metadata store ───────────────────────────────────────────────
	if cfg.Postgres.DSN == "" {
		return fmt.Errorf("PostgreSQL is required for Agent command durability and active/standby fencing")
	}
	maxShardRetries := model.DefaultMaxShardRetries
	if cfg.Scheduler.MaxShardRetries != nil {
		maxShardRetries = *cfg.Scheduler.MaxShardRetries
	}
	pg, err := store.NewPG(ctx, cfg.Postgres.DSN, store.WithPGLogger(logger), store.WithPGMaxShardRetries(maxShardRetries))
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	logger.Info("using PostgreSQL store")
	var st store.Store = pg
	var agentUOW store.AgentUnitOfWork = pg
	newRedisClient := func(pool string, options *redis.Options) *redis.Client {
		client := redis.NewClient(options)
		pg.DatabaseMetrics().RegisterRedis(pool, client)
		return client
	}

	// ── baseline store + distributed scan locker ─────────────────────
	var bl baseline.Store
	var lk baseline.Locker
	if cfg.Redis.Addr != "" {
		rdb := newRedisClient("baseline", &redis.Options{
			Addr:     cfg.Redis.Addr,
			Password: cfg.Redis.Password,
			DB:       cfg.Redis.DB,
		})
		if err := rdb.Ping(ctx).Err(); err != nil {
			return fmt.Errorf("connect redis: %w", err)
		}
		logger.Info("using Redis baseline store + distributed scan lock", zap.String("addr", cfg.Redis.Addr))
		redisBL := baseline.NewRedis(rdb)
		bl = redisBL
		lk = redisBL
	} else {
		logger.Info("using in-memory baseline store")
		memBL := baseline.NewMemory()
		bl = memBL
		lk = memBL
	}

	// Persisted Workers remain visible while their Agents are disconnected.
	for _, w := range st.ListWorkers() {
		logger.Info("known Agent worker",
			zap.String("worker_id", w.ID),
			zap.String("connection", w.ConnectionState),
			zap.String("status", string(w.Status)),
			zap.Int("active_shards", w.ActiveShards))
	}
	// Backfill pre-upgrade rows: a disconnected worker must never stay healthy.
	if marked, err := st.MarkDisconnectedWorkersUnhealthy("Agent disconnected"); err != nil {
		logger.Error("reconcile disconnected worker health", logging.Err(err))
	} else if marked > 0 {
		logger.Info("reconciled disconnected workers to unhealthy", zap.Int("workers", marked))
	}

	schOpts := []scheduler.Option{scheduler.WithMaxRetries(maxShardRetries)}
	if cfg.Scheduler.MaxShardsPerWorker > 0 {
		schOpts = append(schOpts, scheduler.WithMaxShardsPerWorker(cfg.Scheduler.MaxShardsPerWorker))
	}
	// 大文件 multi-thread：显式传入 RC _config，避免 rcd 未设全局 flag 时单流限速。
	// 本地→本地时 rclone 会自动忽略；云存储端（S3 等）对大文件有效。
	multiCutoff := cfg.Scheduler.MultiThreadCutoff
	if multiCutoff == "" {
		multiCutoff = "256M"
	}
	multiStreams := cfg.Scheduler.MultiThreadStreams
	if multiStreams == 0 {
		multiStreams = 8
	}
	schOpts = append(schOpts, scheduler.WithMultiThreadCopy(multiCutoff, multiStreams))
	checkersRatio := cfg.Scheduler.CheckersRatio
	if checkersRatio == 0 {
		checkersRatio = 2 // default: checkers = transfers × 2
	}
	schOpts = append(schOpts, scheduler.WithCheckersRatio(checkersRatio))
	if cfg.Redis.Addr != "" {
		// When Redis is present, pass the same client to the scheduler
		// so it can use a globally shared round-robin counter.
		// rdb was already created and pinged above.
		schOpts = append(schOpts, scheduler.WithRedis(newRedisClient("scheduler", &redis.Options{
			Addr:     cfg.Redis.Addr,
			Password: cfg.Redis.Password,
			DB:       cfg.Redis.DB,
		})))
	}
	schOpts = append(schOpts, scheduler.WithLogger(logger))
	sch := scheduler.New(st, schOpts...)
	sch.ConfigureAgentDispatch(agentUOW)

	// ── auth: session store + IAM authenticator ───────────────────────
	var sessions auth.SessionStore
	if cfg.Redis.Addr != "" {
		sessions = auth.NewRedisSessions(newRedisClient("sessions", &redis.Options{
			Addr:     cfg.Redis.Addr,
			Password: cfg.Redis.Password,
			DB:       cfg.Redis.DB,
		}))
		logger.Info("using Redis session store")
	} else {
		sessions = auth.NewMemorySessions(ctx)
		logger.Info("using in-memory session store (sessions lost on restart)")
	}
	var iamAuth *auth.IAMClient
	if !cfg.Auth.Disabled {
		iamAuth, err = auth.NewIAMClient(cfg.Auth.IAM)
		if err != nil {
			return fmt.Errorf("configure IAM authentication: %w", err)
		}
		logger.Info("IAM authentication enabled", zap.String("issuer", cfg.Auth.IAM.Issuer))
	}
	ttl := time.Duration(cfg.Auth.SessionTTLHours) * time.Hour
	guard := auth.NewGuard(sessions, iamAuth, ttl, cfg.Auth.CookieSecure, cfg.Auth.Disabled)
	if cfg.Auth.Disabled {
		guard.SetAnonymousEmail(cfg.Auth.AnonymousEmail)
	}
	// Read once and hand to both consumers: the Guard reports it through
	// /api/auth/me so the console knows how many options to render, and the API
	// layer enforces it when a task is created or patched.
	userShardLimit := cfg.Scheduler.MaxShardsPerWorkerUserLimit
	if userShardLimit <= 0 {
		userShardLimit = config.DefaultMaxShardsPerWorkerUserLimit
	}
	guard.SetShardLimits(userShardLimit, config.ConsoleMaxShardsPerWorker)
	// Task-ID writes are authorised on the resource of the task's stored type:
	// landing tasks use dataflux_landing, the other types keep dataflux_task.
	guard.SetTaskTypeResolver(func(ctx context.Context, taskID string) (string, error) {
		if reader, ok := st.(interface {
			LookupTask(context.Context, string) (*model.Task, error)
		}); ok {
			task, err := reader.LookupTask(ctx, taskID)
			if err != nil {
				return "", err
			}
			if task == nil {
				return "", nil
			}
			return string(task.TaskType), nil
		}
		task, ok := st.GetTaskSummary(taskID)
		if !ok || task == nil {
			return "", nil
		}
		return string(task.TaskType), nil
	})

	// ── Event Hub Redis Pub/Sub (optional) ─────────────────────
	// A dedicated Redis client for SSE event broadcasting across
	// primary generations and existing browser connections.
	var hubRedis *redis.Client
	if cfg.Redis.Addr != "" {
		hubRedis = newRedisClient("event_hub", &redis.Options{
			Addr:                  cfg.Redis.Addr,
			Password:              cfg.Redis.Password,
			DB:                    cfg.Redis.DB,
			ContextTimeoutEnabled: true,
		})
	}

	srv := api.NewServer(st, sch, bl, lk, hubRedis, api.WithLogger(logger))
	srv.SetUserMaxShardsPerWorker(userShardLimit)
	// Retrying one shard re-runs work of the parent task, so beyond the route's
	// dataflux_shard:Retry it must also hold the parent task type's Create
	// action on that task (e.g. dataflux_landing:Create for landing tasks).
	// Admins bypass this inside the guard; IAM errors fail closed with 503.
	srv.AuthorizeShardRetry = func(ctx context.Context, r *http.Request, user *auth.User, task *model.Task) (bool, error) {
		return guard.AuthorizeTaskAction(ctx, r, user, task, "Create")
	}
	// 0 走 config.DefaultExportAttrConcurrency（32）；显式配置时以配置为准。
	srv.ExportAttrConcurrency = cfg.Server.ExportAttrConcurrency
	smartShard, err := cfg.Scheduler.SmartShardConfig.Resolve()
	if err != nil {
		return fmt.Errorf("configure smart sharding: %w", err)
	}
	srv.SetSmartShardSettings(smartShard)
	// Remote parameter defaults come from [remote_defaults.*]; the zero section
	// keeps the compiled-in values, so an existing config file behaves as before.
	srv.SetRemoteDefaults(cfg.RemoteDefaults)
	if err := srv.SetMetricsPublicURL(cfg.Server.PublicURL); err != nil {
		return fmt.Errorf("configure metrics public url: %w", err)
	}
	if err := srv.ConfigureMonitoring(cfg.Monitoring); err != nil {
		return fmt.Errorf("configure monitoring: %w", err)
	}
	if cfg.Monitoring.QueryURL != "" {
		go func() {
			if err := srv.CheckMonitoring(ctx); err != nil && ctx.Err() == nil {
				logger.Error("Worker history backend check failed: verify monitoring.query_url targets a reachable VictoriaMetrics tenant with MetricsQL support", logging.Err(err))
			}
		}()
	}
	if cfg.Observability.BusinessEnabled {
		maxAge, err := cfg.Observability.SpeedMaxAge()
		if err != nil {
			return fmt.Errorf("configure business metrics: %w", err)
		}
		if err := srv.ConfigureBusinessMetrics(cfg.Server.PublicURL, maxAge); err != nil {
			return fmt.Errorf("configure business metrics: %w", err)
		}
	}
	srv.UploadTempDir = cfg.Server.UploadTempDir
	srv.ManifestDirGCEnabled = cfg.Server.ManifestDirGC
	if found, scanErr := srv.ReportOrphanManifestTemps(); scanErr != nil {
		logger.Error("scan orphan local manifest temps", logging.Err(scanErr))
	} else if found > 0 {
		logger.Info("orphan local manifest temp files left in place", zap.Int("files", found))
	}
	srv.AgentHistory = pg
	srv.AttemptHistory = pg
	srv.Debug = debugFlag
	srv.MaxShardsPerScan = cfg.Scheduler.MaxShardsPerScan
	// The environment variable wins over the config file so a deployment
	// without one can still tune the bound.
	for _, source := range []struct{ name, raw string }{
		{"scheduler.scan_first_entry_timeout", cfg.Scheduler.ScanFirstEntryTimeout},
		{"DATAFLUX_SCAN_FIRST_ENTRY_TIMEOUT", os.Getenv("DATAFLUX_SCAN_FIRST_ENTRY_TIMEOUT")},
	} {
		raw := strings.TrimSpace(source.raw)
		if raw == "" {
			continue
		}
		d, parseErr := time.ParseDuration(raw)
		if parseErr != nil || d <= 0 {
			logger.Warn("ignoring scan first entry timeout: want a positive Go duration", zap.String("name", source.name), zap.String("value", raw))
			continue
		}
		srv.ScanFirstEntryTimeout = d
	}
	// Lets an e2e fixture exercise the inline-path split with a few hundred
	// paths instead of the hundreds of thousands a production-size budget needs.
	if raw := strings.TrimSpace(os.Getenv("DATAFLUX_INLINE_BATCH_BYTES")); raw != "" {
		if n, convErr := strconv.Atoi(raw); convErr != nil || n <= 0 {
			logger.Warn("ignoring inline batch bytes: want a positive integer", zap.String("value", raw))
		} else {
			api.SetAgentInlineBatchBytes(n)
		}
	}
	// 本地上传清单的下载归档是可选的：bucket 未配置时功能关闭，
	// 启动行为与引入该功能之前完全一致。
	manifestCfg, err := config.ManifestStoreFromEnv()
	if err != nil {
		return fmt.Errorf("configure manifest download: %w", err)
	}
	if manifestCfg.Enabled() {
		store, err := manifeststore.NewS3(context.Background(), manifeststore.S3Config{
			Endpoint:        manifestCfg.Endpoint,
			Region:          manifestCfg.Region,
			Bucket:          manifestCfg.Bucket,
			AccessKeyID:     manifestCfg.AccessKeyID,
			SecretAccessKey: manifestCfg.SecretAccessKey,
			PublicBaseURL:   manifestCfg.PublicBaseURL,
			ACL:             manifestCfg.ACL,
			ForcePathStyle:  manifestCfg.ForcePathStyle,
		})
		if err != nil {
			return fmt.Errorf("configure manifest download: %w", err)
		}
		srv.ManifestStore = store
		srv.ManifestKeyPrefix = manifestCfg.Prefix
		srv.ManifestPublicBaseURL = manifestCfg.PublicBaseURL
		srv.ManifestACL = manifestCfg.ACL
		// 内部归档远端写进 bucket 的哪个桶。rclone 的 s3 后端没有 bucket 参数
		// （只有 endpoint/region/acl），所以 bucket 只出现在 destination_remote
		// 的路径首段 —— 两边不会叠加成 bucket/bucket/key。
		srv.ManifestArchiveBucket = manifestCfg.Bucket
		srv.ManifestArchiveRemote = api.InternalArchiveRemote(manifestCfg)
		logger.Info("manifest downloads enabled",
			zap.String("bucket", manifestCfg.Bucket),
			zap.String("prefix", manifestCfg.Prefix))
	}
	srv.ResolveOwnerNames = sessions.ListActiveUsers
	sch.FsResolver = srv.ResolveFs
	// 按调度计划成对改写端点，避免 SFTP 优化时两端被意外同时改为本地路径。
	sch.FsRegionRewriter = srv.RewriteCopyFsForRegion
	// checksum 任务不能依赖远端被关掉的 hash 能力，按任务恢复。
	sch.FsChecksumCapability = srv.RestoreChecksumCapability
	sch.ManifestStagingResolver = srv.ResolveManifestStagingPath
	if cfg.Feishu.Configured() {
		srv.TaskNotifier = feishu.New(cfg.Feishu.AppID, cfg.Feishu.AppSecret, cfg.Feishu.BaseURL)
		srv.PublicURL = cfg.Server.PublicURL
		guard.SetFeishuEnabled(true)
		logger.Info("feishu task notifications enabled")
	}
	sch.OnTaskUpdate = func(t *model.Task) {
		srv.Hub.Publish(api.EventTaskUpdated, t)
		srv.NotifyTaskTransition(t)
	}
	sch.OnWorkerUpdate = srv.PublishWorkerUpdated
	srv.ShuttingDown = &shuttingDown
	var agentControl *agentserver.Server
	var grpcServer *grpc.Server
	var grpcListener net.Listener
	var electorDone <-chan struct{}
	resourceConfig, configErr := cfg.Resources.StoreConfig()
	if configErr != nil {
		return fmt.Errorf("configure resource observation: %w", configErr)
	}
	// One limit, three consumers: the gRPC options below, the value advertised
	// to Agents in ServerHello, and the publish-time size check. Deriving it
	// once keeps them from drifting apart.
	if limit := cfg.Server.MaxEnvelopeBytes; limit > 0 {
		grpcMaxEnvelopeBytes = limit
	}
	agentControl, err = agentserver.NewWithResourceConfig(agentUOW, st, resourceConfig, agentserver.WithLogger(logger))
	if err != nil {
		return fmt.Errorf("configure Agent control service: %w", err)
	}
	agentControl.SetMaxEnvelopeBytes(grpcMaxEnvelopeBytes)
	srv.ResourceStore = agentControl.Resources()
	srv.AgentLogQueries = agentControl
	srv.AgentStatQueries = agentControl
	agentControl.OnAttemptUpdate = sch.HandleAgentAttemptUpdate
	agentControl.OnManifestShardWritten = srv.HandleManifestShardWritten
	agentControl.SetManifestUploads(srv)
	agentControl.OnAttrsProgress = srv.HandleAttrsProgress
	agentControl.OnWorkerConnected = func(worker *model.Worker) {
		srv.PublishWorkerUpdated(worker.ID)
		srv.PushAllRemotesToWorker(worker)
		srv.EnqueueWorkerMountRefresh(worker)
	}
	agentControl.OnMountCheckRetry = func(worker *model.Worker) {
		srv.EnqueueWorkerMountRefresh(worker)
	}
	agentControl.OnWorkerDisconnected = func(w *model.Worker) {
		srv.PublishWorkerUpdated(w.ID)
	}
	agentControl.OnWorkerChanged = srv.PublishWorkerUpdated
	agentControl.RegionKnown = srv.RegionExists
	srv.AgentCommands = agentControl
	grpcListener, err = net.Listen("tcp", cfg.Server.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen for Agent gRPC on %s: %w", cfg.Server.GRPCAddr, err)
	}
	defer grpcListener.Close()
	metricsListener, err := net.Listen("tcp", cfg.Server.MetricsAddr)
	if err != nil {
		return fmt.Errorf("listen for metrics on %s: %w", cfg.Server.MetricsAddr, err)
	}
	defer metricsListener.Close()
	grpcMetrics := observability.NewGRPCMetrics(&agentv1.AgentControlService_ServiceDesc)
	srv.RegisterMetrics(grpcMetrics)
	grpcServer = grpc.NewServer(
		grpc.StatsHandler(grpcMetrics),
		grpc.MaxRecvMsgSize(grpcMaxEnvelopeBytes),
		grpc.MaxSendMsgSize(grpcMaxEnvelopeBytes),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    60 * time.Second,
			Timeout: 20 * time.Second,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             20 * time.Second,
			PermitWithoutStream: true,
		}),
	)
	agentv1.RegisterAgentControlServiceServer(grpcServer, agentControl)
	hostname, err := os.Hostname()
	if err != nil {
		return fmt.Errorf("resolve leader identity: %w", err)
	}
	owner := hostname + "-" + uuid.NewString()
	elector, err := leader.New(agentUOW, leader.Config{
		Logger:     logger,
		LeaseKey:   "dataflux-server-primary",
		Owner:      owner,
		TTL:        30 * time.Second,
		RenewEvery: 10 * time.Second,
		RetryEvery: time.Second,
		OnBecomeLead: func(leaderCtx context.Context, lease store.SchedulerLease) error {
			// Recovery touches shared task/shard rows and must only run after
			// this instance owns the primary lease. Running it during standby
			// startup could terminate an import owned by the current primary.
			if recovered := srv.RecoverInterruptedLocalManifestImports(); recovered > 0 {
				logger.Info("marked interrupted local manifest imports failed", zap.Int("imports", recovered))
			}
			if recovered := srv.RecoverInterruptedManifestDownloads(); recovered > 0 {
				logger.Info("marked interrupted manifest downloads failed", zap.Int("downloads", recovered))
			}
			// Archiving is a post-completion side effect. A primary that dies
			// mid-upload leaves the row saying "uploading" forever, and both
			// download endpoints answer 409 until someone re-runs the task.
			if recovered := srv.RecoverInterruptedInsightAttrsArchives(); recovered > 0 {
				logger.Info("marked interrupted insight archives failed", zap.Int("archives", recovered))
			}
			sch.ActivateAgentDispatch(lease)
			agentControl.ActivateLease(lease)
			go agentControl.RunDelivery(leaderCtx, 250*time.Millisecond)
			go agentControl.RunLiveness(leaderCtx)
			go agentControl.RunUpgradeBatches(leaderCtx)
			// Leader-only loops are scoped to this Lease generation. Renewal
			// uncertainty cancels them before the Pod can campaign again.
			sch.RunBackground(leaderCtx)
			srv.StartBackground(leaderCtx, 3*time.Second)
			srv.StartMetrics(leaderCtx, cfg.Observability.WorkerEnabled)
			srv.StartBusinessMetrics(leaderCtx, lease)
			logger.Info("initialized leader services", zap.Uint64("scheduler_epoch", lease.Epoch))
			return nil
		},
		OnLoseLead: func() {
			srv.StopMetrics()
			sch.DeactivateAgentDispatch()
			agentControl.Deactivate()
			leaseLossCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if imports := srv.StopLocalManifestImports(leaseLossCtx, "local manifest import interrupted because the primary lease was lost; please upload the manifest again"); imports > 0 {
				logger.Info("stopped local manifest imports after primary lease loss", zap.Int("imports", imports))
			}
			if uploads := srv.StopManifestUploads(leaseLossCtx, "清单文件上传因主节点切换而中断，请重新上传清单"); uploads > 0 {
				logger.Info("stopped manifest download uploads after primary lease loss", zap.Int("uploads", uploads))
			}
		},
	})
	if err != nil {
		return fmt.Errorf("configure leader election: %w", err)
	}
	srv.Ready = elector.Ready
	done := make(chan struct{})
	electorDone = done
	go func() {
		elector.Run(ctx)
		close(done)
	}()

	mux := srv.Routes()
	registerVersionRoute(mux, cfg.Server.Version)
	guard.RegisterRoutes(mux)
	guard.RegisterOpenAPIOperations(srv.HumaAPI)

	staticContent, err := fs.Sub(staticFS, "static")
	if err != nil {
		return fmt.Errorf("mount embedded frontend: %w", err)
	}
	fileServer := http.FileServer(http.FS(staticContent))
	mux.Handle("/static/", http.StripPrefix("/static/", fileServer))
	indexContent, err := fs.ReadFile(staticContent, "index.html")
	if err != nil {
		return fmt.Errorf("read embedded frontend: %w", err)
	}
	indexContent = renderIndex(indexContent, cfg.Server.Version)
	// Serve index.html directly at "/" via http.ServeContent rather than
	// delegating to fileServer: http.FileServer redirects any request
	// whose path ends in "index.html" back to its containing directory,
	// which would otherwise bounce "/" -> "/index.html" -> "/" forever.
	serveIndex := func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store, no-cache, must-revalidate")
		_, _ = w.Write(indexContent)
	}
	// /login is served without auth so the SPA can render its login form.
	mux.HandleFunc("/login", serveIndex)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		serveIndex(w, r)
	})

	// ── graceful shutdown ─────────────────────────────────────────────
	// ListenAndServe runs in a goroutine; the main goroutine blocks on
	// ctx.Done() (SIGTERM/SIGINT). On signal:
	//  1. Mark readiness as failing → K8s stops sending new traffic.
	//  2. Cancel ctx → background goroutines exit.
	//  3. Shutdown drains in-flight HTTP requests (up to 25s).
	httpServer := &http.Server{
		Addr:        cfg.Server.Addr,
		Handler:     srv.InstrumentHTTP(mux, primaryOnly(srv.Ready, guard.Middleware(mux))),
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	metricsServer := &http.Server{
		Addr:              cfg.Server.MetricsAddr,
		Handler:           srv.MetricsHandler(),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	defer metricsServer.Close()

	serverErr := make(chan error, 3)
	go func() {
		logger.Info("DataFlux metrics listening", zap.String("addr", cfg.Server.MetricsAddr))
		if err := metricsServer.Serve(metricsListener); err != nil && err != http.ErrServerClosed {
			serverErr <- fmt.Errorf("metrics HTTP server: %w", err)
		}
	}()
	if grpcServer != nil {
		go func() {
			logger.Info("Agent control gRPC listening", zap.String("addr", cfg.Server.GRPCAddr))
			if err := grpcServer.Serve(grpcListener); err != nil {
				serverErr <- fmt.Errorf("Agent gRPC server: %w", err)
			}
		}()
	}
	go func() {
		logger.Info("DataFlux control plane listening", zap.String("addr", cfg.Server.Addr))
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			serverErr <- err
		}
	}()

	select {
	case err := <-serverErr:
		return fmt.Errorf("server error: %w", err)
	case <-ctx.Done():
		stop() // stop catching signals so a second signal terminates immediately
		logger.Info("shutdown signal received, draining connections")
		shuttingDown.Store(true)
		if agentControl != nil {
			agentControl.Deactivate()
		}

		shutdownCtx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		metricsShutdown := make(chan error, 1)
		go func() { metricsShutdown <- metricsServer.Shutdown(shutdownCtx) }()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			logger.Error("graceful shutdown failed", logging.Err(err))
		}
		if err := <-metricsShutdown; err != nil {
			logger.Error("metrics graceful shutdown failed", logging.Err(err))
		}
		if imports := srv.ShutdownManifestImports(shutdownCtx); imports > 0 {
			logger.Info("stopped local manifest imports", zap.Int("imports", imports))
		}
		if uploads := srv.StopManifestUploads(shutdownCtx, "清单文件上传因服务关闭而中断，请重新上传清单"); uploads > 0 {
			logger.Info("stopped manifest download uploads", zap.Int("uploads", uploads))
		}
		if grpcServer != nil {
			drained := make(chan struct{})
			go func() {
				grpcServer.GracefulStop()
				close(drained)
			}()
			select {
			case <-drained:
			case <-time.After(5 * time.Second):
				grpcServer.Stop()
			}
		}
		if electorDone != nil {
			select {
			case <-electorDone:
			case <-time.After(6 * time.Second):
				logger.Warn("leader election did not stop within shutdown timeout")
			}
		}
		logger.Info("server stopped")
	}
	return nil
}

// firstNonEmpty returns the first value with non-blank content, or "".
func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func primaryOnly(ready func() bool, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" || strings.HasPrefix(r.URL.Path, "/metrics/") {
			http.NotFound(w, r)
			return
		}
		if ready != nil && r.URL.Path != "/healthz" && r.URL.Path != "/readyz" && !ready() {
			observability.MarkExpectedHTTPError(r.Context())
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"server is standby"}`))
			return
		}
		next.ServeHTTP(w, r)
	})
}

func renderIndex(content []byte, version string) []byte {
	version = strings.TrimSpace(version)
	if version == "" {
		version = "dev"
	}
	return bytes.ReplaceAll(content, []byte(versionPlaceholder), []byte(html.EscapeString(version)))
}
