// Command agent supervises rclone rcd and maintains the worker-initiated
// durable gRPC connection to the active DataFlux Server.
package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/spf13/cobra"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agent"
	"github.com/microyahoo/dataflux/internal/agent/rcloneclient"
	"github.com/microyahoo/dataflux/internal/agent/resource"
	"github.com/microyahoo/dataflux/internal/agentconfig"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/agentstate"
	"github.com/microyahoo/dataflux/internal/logging"
)

var buildVersion = "dev"

// agentRunConfig holds all configuration for running the agent.
type agentRunConfig struct {
	artifactBaseURL           string
	upgradeCheckInterval      time.Duration
	serverAddr                string
	workerID                  string
	nodeUID                   string
	region                    string
	advertisedIP              string
	statePath                 string
	workerDir                 string
	rcAddr                    string
	rcUser                    string
	rcPass                    string
	rcloneBinary              string
	rcloneConfig              string
	rcloneLog                 string
	rcloneLevel               string
	rcloneLogMaxAge           string
	rcloneLogMaxBackups       int
	rcloneLogMaxSize          string
	rcloneLogCompress         bool
	rcloneMaxStatsGroups      int
	rcloneRCJobExpireDuration string
	independentRCD            bool
	supervise                 bool
	agentVersion              string
	adminAddr                 string
	runtimeEnvironment        string
	resourceConfig            agentconfig.ResourceConfig
	attemptLogDir             string
	attemptLogMaxBytes        int64
	attemptLogRetention       int
	attrResumeMaxAgeHours     int
	attemptLogsMaxBytes       int64
	maxEnvelopeBytes          int64
	stagedManifestGC          bool
}

// AgentOption configures the agent.
type AgentOption func(*agentRunConfig)

func WithServerAddr(addr string) AgentOption {
	return func(c *agentRunConfig) { c.serverAddr = addr }
}

func WithWorkerID(id string) AgentOption {
	return func(c *agentRunConfig) { c.workerID = id }
}

func WithNodeUID(uid string) AgentOption {
	return func(c *agentRunConfig) { c.nodeUID = uid }
}

func WithRegion(region string) AgentOption {
	return func(c *agentRunConfig) { c.region = region }
}

func WithAdvertisedIP(ip string) AgentOption {
	return func(c *agentRunConfig) { c.advertisedIP = ip }
}

func WithStatePath(path string) AgentOption {
	return func(c *agentRunConfig) { c.statePath = path }
}

func WithWorkerDir(dir string) AgentOption {
	return func(c *agentRunConfig) { c.workerDir = dir }
}

func WithRCAddr(addr string) AgentOption {
	return func(c *agentRunConfig) { c.rcAddr = addr }
}

func WithRCUser(user string) AgentOption {
	return func(c *agentRunConfig) { c.rcUser = user }
}

func WithRCPass(pass string) AgentOption {
	return func(c *agentRunConfig) { c.rcPass = pass }
}

func WithRcloneBinary(binary string) AgentOption {
	return func(c *agentRunConfig) { c.rcloneBinary = binary }
}

func WithRcloneConfig(config string) AgentOption {
	return func(c *agentRunConfig) { c.rcloneConfig = config }
}

func WithRcloneLog(log string) AgentOption {
	return func(c *agentRunConfig) { c.rcloneLog = log }
}

func WithRcloneLevel(level string) AgentOption {
	return func(c *agentRunConfig) { c.rcloneLevel = level }
}

func WithRcloneLogMaxAge(age string) AgentOption {
	return func(c *agentRunConfig) { c.rcloneLogMaxAge = age }
}

func WithRcloneLogMaxBackups(backups int) AgentOption {
	return func(c *agentRunConfig) { c.rcloneLogMaxBackups = backups }
}

func WithRcloneLogMaxSize(size string) AgentOption {
	return func(c *agentRunConfig) { c.rcloneLogMaxSize = size }
}

func WithRcloneLogCompress(compress bool) AgentOption {
	return func(c *agentRunConfig) { c.rcloneLogCompress = compress }
}

func WithRcloneMaxStatsGroups(groups int) AgentOption {
	return func(c *agentRunConfig) { c.rcloneMaxStatsGroups = groups }
}

func WithRcloneRCJobExpireDuration(duration string) AgentOption {
	return func(c *agentRunConfig) { c.rcloneRCJobExpireDuration = duration }
}

func WithReleaseCheck(base string, interval time.Duration) AgentOption {
	return func(c *agentRunConfig) { c.artifactBaseURL, c.upgradeCheckInterval = base, interval }
}

func WithIndependentRCD(enabled bool) AgentOption {
	return func(c *agentRunConfig) { c.independentRCD = enabled }
}

func WithSupervise(supervise bool) AgentOption {
	return func(c *agentRunConfig) { c.supervise = supervise }
}

func WithAgentVersion(version string) AgentOption {
	return func(c *agentRunConfig) { c.agentVersion = version }
}

func WithAdminAddr(addr string) AgentOption {
	return func(c *agentRunConfig) { c.adminAddr = addr }
}

func WithRuntimeEnvironment(env string) AgentOption {
	return func(c *agentRunConfig) { c.runtimeEnvironment = env }
}

func WithResourceConfig(config agentconfig.ResourceConfig) AgentOption {
	return func(c *agentRunConfig) { c.resourceConfig = config }
}

// WithMaxEnvelopeBytes sets the gRPC receive limit for Server→Agent messages.
// It must be at least the Server's server.max_envelope_bytes.
func WithMaxEnvelopeBytes(n int64) AgentOption {
	return func(c *agentRunConfig) { c.maxEnvelopeBytes = n }
}

func WithAttemptLogConfig(dir string, maxBytes int64, retentionDays int, maxTotalBytes int64) AgentOption {
	return func(c *agentRunConfig) {
		c.attemptLogDir = dir
		c.attemptLogMaxBytes = maxBytes
		c.attemptLogRetention = retentionDays
		c.attemptLogsMaxBytes = maxTotalBytes
	}
}

// WithAttrResumeMaxAge sets how long an export_attrs checkpoint is trusted.
// Zero disables resume, so an interrupted export restarts from the beginning.
func WithAttrResumeMaxAge(hours int) AgentOption {
	return func(c *agentRunConfig) { c.attrResumeMaxAgeHours = hours }
}

// WithStagedManifestGC enables deletion of staged manifest copies older than
// the attempt-log retention. Off unless the Agent config opts in.
func WithStagedManifestGC(enabled bool) AgentOption {
	return func(c *agentRunConfig) { c.stagedManifestGC = enabled }
}

func main() {
	if err := run(); err != nil {
		logging.ReportStartupError(err)
		os.Exit(1)
	}
}

func run() error {
	var (
		configPath                string
		serverAddr                string
		workerID                  string
		nodeUID                   string
		region                    string
		advertisedIP              string
		statePath                 string
		workerDir                 string
		rcAddr                    string
		rcUser                    string
		rcPass                    string
		rcloneBinary              string
		rcloneConfig              string
		rcloneLog                 string
		rcloneLevel               string
		rcloneLogMaxAge           string
		rcloneLogMaxBackups       int
		rcloneLogMaxSize          string
		rcloneLogCompress         bool
		rcloneMaxStatsGroups      int
		rcloneRCJobExpireDuration string
		independentRCD            bool
		supervise                 bool
		agentVersion              string
		adminAddr                 string
		maxEnvelopeBytes          int64
		showVersion               bool
	)

	rootCmd := &cobra.Command{
		Use:           "dataflux-agent",
		Short:         "DataFlux Agent",
		Long:          "Command agent supervises rclone rcd and maintains the worker-initiated durable gRPC connection to the active DataFlux Server.",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			if showVersion {
				version := buildVersion
				if version == "" {
					version = "dev"
				}
				fmt.Printf("dataflux-agent %s\n", version)
				return nil
			}

			// Load configuration from file
			configExplicit := cmd.Flags().Changed("config")
			if configExplicit {
				if _, err := os.Stat(configPath); err != nil {
					return fmt.Errorf("read explicitly configured Agent config %s: %w", configPath, err)
				}
			}
			cfg, err := agentconfig.Load(configPath)
			if err != nil {
				return err
			}
			if err := cfg.ApplyEnv(); err != nil {
				return err
			}
			if cfg.Agent.Version == "dev" && buildVersion != "" {
				cfg.Agent.Version = buildVersion
			}

			// Configure logging before the first business log so every later
			// call uses the configured format, level and version.
			if err := logging.Setup(logging.Config{
				Format:  logging.ParseFormat(cfg.Agent.LogFormat, logging.FormatJSON),
				Level:   logging.ParseLevel(cfg.Agent.LogLevel, zapcore.InfoLevel),
				Service: "agent",
				Version: cfg.Agent.Version,
			}); err != nil {
				return fmt.Errorf("configure logging: %w", err)
			}
			defer logging.Sync()
			logger := logging.L()

			// Apply flag overrides
			if !cmd.Flags().Changed("server") {
				serverAddr = cfg.Agent.ServerAddress
			}
			if !cmd.Flags().Changed("worker-id") {
				workerID = cfg.Agent.WorkerID
			}
			if !cmd.Flags().Changed("node-uid") {
				nodeUID = cfg.Agent.NodeUID
			}
			if !cmd.Flags().Changed("region") {
				region = cfg.Agent.Region
			}
			if !cmd.Flags().Changed("advertised-ip") {
				advertisedIP = cfg.Agent.AdvertisedIP
			}
			if !cmd.Flags().Changed("state") {
				statePath = cfg.StatePath()
			}
			if !cmd.Flags().Changed("worker-dir") {
				workerDir = cfg.Agent.WorkerDir
			}
			if !cmd.Flags().Changed("rc-addr") {
				rcAddr = cfg.Rclone.RCAddress
			}
			if !cmd.Flags().Changed("rc-user") {
				rcUser = cfg.Rclone.RCUser
			}
			if !cmd.Flags().Changed("rc-pass") {
				rcPass = cfg.Rclone.RCPassword
			}
			if !cmd.Flags().Changed("rclone-binary") {
				rcloneBinary = cfg.Rclone.Binary
			}
			if !cmd.Flags().Changed("rclone-config") {
				rcloneConfig = cfg.Rclone.ConfigFile
			}
			if !cmd.Flags().Changed("rclone-log") {
				rcloneLog = cfg.Rclone.LogFile
			}
			if !cmd.Flags().Changed("rclone-log-level") {
				rcloneLevel = cfg.Rclone.LogLevel
			}
			if !cmd.Flags().Changed("rclone-log-max-age") {
				rcloneLogMaxAge = cfg.Rclone.LogMaxAge
			}
			if !cmd.Flags().Changed("rclone-log-max-backups") {
				rcloneLogMaxBackups = cfg.Rclone.LogMaxBackups
			}
			if !cmd.Flags().Changed("rclone-log-max-size") {
				rcloneLogMaxSize = cfg.Rclone.LogMaxSize
			}
			if !cmd.Flags().Changed("rclone-log-compress") {
				rcloneLogCompress = cfg.Rclone.LogCompress
			}
			if !cmd.Flags().Changed("rclone-max-stats-groups") {
				rcloneMaxStatsGroups = cfg.Rclone.MaxStatsGroups
			}
			if !cmd.Flags().Changed("rclone-rc-job-expire-duration") {
				rcloneRCJobExpireDuration = cfg.Rclone.RCJobExpireDuration
			}
			if !cmd.Flags().Changed("independent-rcd") {
				independentRCD = cfg.Rclone.Independent
			}
			if independentRCD {
				if err := cfg.Agent.ValidateReleaseCheck(); err != nil {
					return err
				}
			}
			if !cmd.Flags().Changed("supervise-rclone") {
				supervise = cfg.Rclone.Supervise
			}
			if !cmd.Flags().Changed("agent-version") {
				agentVersion = cfg.Agent.Version
			}
			if !cmd.Flags().Changed("admin-addr") {
				adminAddr = cfg.Agent.AdminAddress
			}
			if !cmd.Flags().Changed("max-envelope-bytes") {
				maxEnvelopeBytes = cfg.Agent.MaxEnvelopeBytes
			}
			logger.Info("Agent runtime environment",
				zap.String("environment", cfg.Agent.Environment),
				zap.String("source", cfg.Agent.EnvironmentSource))

			return runAgent(
				WithServerAddr(serverAddr),
				WithWorkerID(workerID),
				WithNodeUID(nodeUID),
				WithRegion(region),
				WithAdvertisedIP(advertisedIP),
				WithStatePath(statePath),
				WithWorkerDir(workerDir),
				WithRCAddr(rcAddr),
				WithRCUser(rcUser),
				WithRCPass(rcPass),
				WithRcloneBinary(rcloneBinary),
				WithRcloneConfig(rcloneConfig),
				WithRcloneLog(rcloneLog),
				WithRcloneLevel(rcloneLevel),
				WithRcloneLogMaxAge(rcloneLogMaxAge),
				WithRcloneLogMaxBackups(rcloneLogMaxBackups),
				WithRcloneLogMaxSize(rcloneLogMaxSize),
				WithRcloneLogCompress(rcloneLogCompress),
				WithRcloneMaxStatsGroups(rcloneMaxStatsGroups),
				WithRcloneRCJobExpireDuration(rcloneRCJobExpireDuration),
				WithSupervise(supervise), WithIndependentRCD(independentRCD),
				WithReleaseCheck(cfg.Agent.ArtifactBaseURL, cfg.Agent.UpgradeCheckInterval),
				WithAgentVersion(agentVersion),
				WithAdminAddr(adminAddr),
				WithMaxEnvelopeBytes(maxEnvelopeBytes),
				WithRuntimeEnvironment(cfg.Agent.Environment),
				WithResourceConfig(cfg.ResourceConfig()),
				WithAttemptLogConfig(cfg.Agent.AttemptLogDir, cfg.Agent.AttemptLogMaxBytes, cfg.Agent.AttemptLogRetentionDays, cfg.Agent.AttemptLogsMaxBytes),
				WithAttrResumeMaxAge(cfg.Agent.AttrResumeMaxAgeHours),
				WithStagedManifestGC(cfg.Agent.StagedManifestGC),
			)
		},
	}

	rootCmd.AddCommand(&cobra.Command{Use: "check-independent-server SERVER", Args: cobra.ExactArgs(1),
		Short: "Check independent rcd support without registering a Worker",
		RunE:  func(cmd *cobra.Command, args []string) error { return checkIndependentServer(cmd.Context(), args[0]) },
	})
	var expectedUpgradeVersion string
	checkUpgrade := &cobra.Command{Use: "check-independent-upgrade CONFIG", Hidden: true, Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if expectedUpgradeVersion != "" && buildVersion != expectedUpgradeVersion {
				return fmt.Errorf("staged Agent reports %q, requested %q", buildVersion, expectedUpgradeVersion)
			}
			adminURL, err := checkIndependentUpgrade(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), adminURL)
			return err
		},
	}
	checkUpgrade.Flags().StringVar(&expectedUpgradeVersion, "request-version", "", "verify a pinned remote upgrade and its receipt protocol")
	rootCmd.AddCommand(checkUpgrade, &cobra.Command{
		Use: "record-rclone-upgrade CONFIG", Hidden: true, Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error { return recordRcloneUpgrade(cmd.Context(), args[0]) },
	})
	addInstallCommands(rootCmd)
	rootCmd.Flags().StringVar(&configPath, "config", agentconfig.DefaultPath, "path to Agent TOML configuration")
	rootCmd.Flags().StringVar(&serverAddr, "server", "", "DataFlux Agent gRPC address or URL")
	rootCmd.Flags().StringVar(&workerID, "worker-id", "", "stable Worker ID")
	rootCmd.Flags().StringVar(&nodeUID, "node-uid", "", "stable node identity")
	rootCmd.Flags().StringVar(&region, "region", "", "deployment region reported to the Server; must match a region known to the Server")
	rootCmd.Flags().StringVar(&advertisedIP, "advertised-ip", "", "IP address to advertise to the Server in WorkerHello (overrides the peer IP observed from the connection)")
	rootCmd.Flags().StringVar(&statePath, "state", "", "Agent SQLite path")
	rootCmd.Flags().StringVar(&workerDir, "worker-dir", "", "Agent working directory for temporary manifests and logs")
	rootCmd.Flags().StringVar(&rcAddr, "rc-addr", "", "rclone rcd listen address")
	rootCmd.Flags().StringVar(&rcUser, "rc-user", "", "rclone RC user")
	rootCmd.Flags().StringVar(&rcPass, "rc-pass", "", "rclone RC password")
	rootCmd.Flags().StringVar(&rcloneBinary, "rclone-binary", "", "rclone executable")
	rootCmd.Flags().StringVar(&rcloneConfig, "rclone-config", "", "rclone configuration path")
	rootCmd.Flags().StringVar(&rcloneLog, "rclone-log", "", "rclone log path")
	rootCmd.Flags().StringVar(&rcloneLevel, "rclone-log-level", "", "rclone log level (DEBUG, INFO, NOTICE, ERROR)")
	rootCmd.Flags().StringVar(&rcloneLogMaxAge, "rclone-log-max-age", "7d", "maximum duration to retain old log files (eg \"7d\")")
	rootCmd.Flags().IntVar(&rcloneLogMaxBackups, "rclone-log-max-backups", 20, "maximum number of old log files to retain")
	rootCmd.Flags().StringVar(&rcloneLogMaxSize, "rclone-log-max-size", "1G", "maximum size of the log file before it's rotated (eg \"10M\")")
	rootCmd.Flags().BoolVar(&rcloneLogCompress, "rclone-log-compress", true, "compress rotated log files using gzip")
	rootCmd.Flags().IntVar(&rcloneMaxStatsGroups, "rclone-max-stats-groups", 1000, "maximum number of rclone stats groups to keep in memory (rclone --max-stats-groups; rclone default is 1000)")
	rootCmd.Flags().StringVar(&rcloneRCJobExpireDuration, "rclone-rc-job-expire-duration", "5m", "how long rclone keeps finished async job results (rclone --rc-job-expire-duration)")
	rootCmd.Flags().BoolVar(&independentRCD, "independent-rcd", false, "adopt jobs from the local dataflux-rcd systemd service")
	rootCmd.Flags().BoolVar(&supervise, "supervise-rclone", false, "start and supervise rclone rcd")
	rootCmd.Flags().StringVar(&agentVersion, "agent-version", "", "Agent version reported to Server")
	rootCmd.Flags().StringVar(&adminAddr, "admin-addr", "", "local Agent admin HTTP address")
	rootCmd.Flags().Int64Var(&maxEnvelopeBytes, "max-envelope-bytes", 0, "gRPC receive limit for Server→Agent messages (must be at least the Server's server.max_envelope_bytes; 0 uses the 4 MiB gRPC default)")
	rootCmd.Flags().BoolVar(&showVersion, "version", false, "print Agent version")

	return rootCmd.Execute()
}

// rcTimeoutFromEnv reads DATAFLUX_RC_TIMEOUT, the shared RC HTTP client
// timeout. Unset means the built-in 30s; the override exists so e2e can reach
// the oversized-listing timeout on a real but smaller directory.
func rcTimeoutFromEnv(lg *zap.Logger) (time.Duration, bool) {
	raw := strings.TrimSpace(os.Getenv("DATAFLUX_RC_TIMEOUT"))
	if raw == "" {
		return 0, false
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		lg.Warn("ignoring DATAFLUX_RC_TIMEOUT: want a positive duration", zap.String("value", raw))
		return 0, false
	}
	return d, true
}

// topLevelEntryCapFromEnv reads DATAFLUX_MAX_TOP_LEVEL_ENTRIES, which lowers
// the cap on names one top-level listing may return. It exists so tests can
// drive the truncation fallback without materializing hundreds of thousands of
// files. Unset or unparseable means the default stands.
func topLevelEntryCapFromEnv(lg *zap.Logger) (int, bool) {
	raw := strings.TrimSpace(os.Getenv("DATAFLUX_MAX_TOP_LEVEL_ENTRIES"))
	if raw == "" {
		return 0, false
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		lg.Warn("ignoring DATAFLUX_MAX_TOP_LEVEL_ENTRIES: want a positive integer", zap.String("value", raw))
		return 0, false
	}
	return n, true
}

func runAgent(opts ...AgentOption) error {
	logger := logging.L()
	cfg := &agentRunConfig{}
	for _, opt := range opts {
		opt(cfg)
	}

	if cfg.workerID == "" {
		hostname, err := os.Hostname()
		if err != nil {
			return fmt.Errorf("resolve Worker ID: %w", err)
		}
		cfg.workerID = hostname
	}
	if cfg.independentRCD {
		if err := validateIndependentRCD(cfg); err != nil {
			return err
		}
	}
	if cfg.nodeUID == "" {
		cfg.nodeUID = cfg.workerID
	}
	if err := agentconfig.ValidateRegion(cfg.region); err != nil {
		return err
	}
	if strings.TrimSpace(cfg.statePath) == "" {
		return fmt.Errorf("Agent state path is required")
	}
	if err := agentconfig.ValidateStatePath(cfg.statePath); err != nil {
		return err
	}
	if err := agentconfig.ValidateStorageRoot("Agent worker directory", cfg.workerDir); err != nil {
		return err
	}
	if strings.TrimSpace(cfg.adminAddr) == "" {
		return fmt.Errorf("Agent admin address is required")
	}
	if strings.TrimSpace(cfg.rcAddr) == "" {
		return fmt.Errorf("rclone RC address is required")
	}
	if cfg.supervise && strings.TrimSpace(cfg.rcloneBinary) == "" {
		return fmt.Errorf("rclone executable is required when supervision is enabled")
	}
	endpoint, err := agent.ResolveServerEndpoint(cfg.serverAddr)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(cfg.statePath), 0o750); err != nil {
		return fmt.Errorf("create Agent state directory: %w", err)
	}
	if err := os.MkdirAll(cfg.workerDir, 0o750); err != nil {
		return fmt.Errorf("create Agent worker directory: %w", err)
	}
	for _, path := range []string{cfg.rcloneConfig, cfg.rcloneLog} {
		if path != "" {
			if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
				return fmt.Errorf("create rclone directory: %w", err)
			}
		}
	}
	if cfg.rcloneConfig != "" && !cfg.independentRCD {
		file, err := os.OpenFile(cfg.rcloneConfig, os.O_CREATE, 0o600)
		if err != nil {
			return fmt.Errorf("create rclone config: %w", err)
		}
		_ = file.Close()
	}

	signalCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stopSignals()
	ctx, cancel := context.WithCancel(signalCtx)
	defer cancel()
	lock, err := lockStateDirectory(filepath.Dir(cfg.statePath), cfg.independentRCD)
	if err != nil {
		return err
	}
	defer lock.Close()
	state, err := agentstate.Open(cfg.statePath)
	if err != nil {
		return fmt.Errorf("open Agent state: %w", err)
	}
	defer state.Close()

	rclone := rcloneclient.New("http://"+cfg.rcAddr, cfg.rcUser, cfg.rcPass, rcloneclient.WithLogger(logger))
	// DATAFLUX_RC_TIMEOUT overrides the shared RC HTTP client timeout. The
	// production value is 30s; e2e lowers it so a real directory of a few
	// hundred thousand entries reaches the oversized-listing timeout without
	// materializing the millions of entries production needs.
	if d, ok := rcTimeoutFromEnv(logger); ok {
		rclone.HTTPClient.Timeout = d
	}
	var rcloneVersion string
	if !cfg.independentRCD {
		rcloneVersion = detectRcloneVersion(cfg.rcloneBinary)
	}
	capabilities := agent.SupportedCapabilities()
	var rclonePID int
	rcloneInstanceID := uuid.NewString()
	var supervisor *agent.Supervisor
	var rcloneDone <-chan error
	if cfg.supervise {
		supervisor, err = agent.StartSupervisor(ctx, agent.SupervisorConfig{
			Binary: cfg.rcloneBinary, RCAddr: cfg.rcAddr, RCUser: cfg.rcUser, RCPass: cfg.rcPass,
			ConfigFile: cfg.rcloneConfig, LogFile: cfg.rcloneLog, LogLevel: cfg.rcloneLevel,
			LogMaxAge: cfg.rcloneLogMaxAge, LogMaxBackups: cfg.rcloneLogMaxBackups,
			LogMaxSize: cfg.rcloneLogMaxSize, LogCompress: cfg.rcloneLogCompress,
			MaxStatsGroups: cfg.rcloneMaxStatsGroups, RCJobExpireDuration: cfg.rcloneRCJobExpireDuration,
			Logger: logger,
		})
		if err != nil {
			return fmt.Errorf("start rclone supervisor: %w", err)
		}
		defer supervisor.Stop()
		readyCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err = supervisor.WaitReady(readyCtx, rclone)
		cancel()
		if err != nil {
			return fmt.Errorf("wait for rclone rcd: %w", err)
		}
		rcloneInstanceID = supervisor.InstanceID
		rcloneDone = supervisor.Done()
		rclonePID = supervisor.PID()
	} else if cfg.independentRCD {
		identity, err := awaitIndependentRCD(ctx, logger, rclone)
		if err != nil {
			return fmt.Errorf("verify dataflux-rcd.service: %w", err)
		}
		rcloneInstanceID, rcloneVersion, rclonePID = identity.Generation, identity.Version, identity.PID
		rclone.ExpectedExecuteID = rcloneInstanceID
		if err := state.ReconcileRcloneUpgrade(ctx, rcloneInstanceID); err != nil {
			return fmt.Errorf("reconcile stopped rclone generations: %w", err)
		}
		capabilities = append(capabilities, agentcontract.IndependentRCDCapability, agentcontract.ManifestCancelWaitCapability)
		if canPreserveLocalOwnership(identity.PID) {
			capabilities = append(capabilities, agentcontract.LocalOwnershipCapability)
		}
		rcloneDone = monitorIndependentRCD(ctx, logger, rclone, identity)
	}

	if n, ok := topLevelEntryCapFromEnv(logger); ok {
		agent.SetMaxTopLevelEntries(n)
	}
	var releases *agent.ReleaseMonitor
	var upgrade *agent.AgentUpgrade
	if cfg.independentRCD && cfg.runtimeEnvironment != agentconfig.RuntimeEnvironmentContainer {
		if cfg.artifactBaseURL != "" {
			releases = &agent.ReleaseMonitor{}
			go releases.Run(ctx, cfg.artifactBaseURL, cfg.upgradeCheckInterval, logger)
		}
		upgrade, err = agent.NewAgentUpgrade(releases, cfg.artifactBaseURL, endpoint.Secure)
		if err != nil {
			logger.Info("remote Agent upgrade disabled", zap.String("reason", err.Error()))
		} else {
			capabilities = append(capabilities, agentcontract.AgentUpgradeCapability, agentcontract.RcloneUpgradeCapability)
		}
	}
	agentEpoch := uuid.NewString()
	executor, err := agent.NewExecutor(ctx, state, rclone, agent.ExecutorConfig{
		WorkerID: cfg.workerID, AgentEpoch: agentEpoch, RcloneInstanceID: rcloneInstanceID,
		IndependentRCD: cfg.independentRCD, NodeUID: cfg.nodeUID, Upgrade: upgrade,
		WorkerDir: cfg.workerDir, RcloneBinary: cfg.rcloneBinary, RcloneConfigFile: cfg.rcloneConfig,
		AttemptLogDir: cfg.attemptLogDir, AttemptLogMaxBytes: cfg.attemptLogMaxBytes,
		AttemptLogRetention: time.Duration(cfg.attemptLogRetention) * 24 * time.Hour, AttemptLogsMaxBytes: cfg.attemptLogsMaxBytes,
		AttrResumeMaxAge: time.Duration(cfg.attrResumeMaxAgeHours) * time.Hour,
		StagedManifestGC: cfg.stagedManifestGC,
		Logger:           logger,
	})
	if err != nil {
		return fmt.Errorf("configure Agent executor: %w", err)
	}
	if err := executor.Recover(ctx); err != nil {
		return fmt.Errorf("recover Agent attempts: %w", err)
	}
	logger.Info("agent staged manifest cleanup",
		zap.Bool("enabled", cfg.stagedManifestGC),
		zap.Duration("retention", time.Duration(cfg.attemptLogRetention)*24*time.Hour))
	extraPaths := make([]resource.PathSpec, 0, len(cfg.resourceConfig.ExtraPaths)+1)
	for _, path := range cfg.resourceConfig.ExtraPaths {
		extraPaths = append(extraPaths, resource.PathSpec{Path: path.Path, Role: path.Role})
	}
	if cfg.rcloneLog != "" && !resourcePathConfigured(extraPaths, cfg.rcloneLog) {
		extraPaths = append(extraPaths, resource.PathSpec{Path: cfg.rcloneLog, Role: "rclone_log"})
	}
	environment := agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_BARE_METAL
	if cfg.runtimeEnvironment == agentconfig.RuntimeEnvironmentContainer {
		environment = agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER
	}
	rcloneInfo := &agentv1.RcloneInfoMetrics{
		RcAddress: cfg.rcAddr, ConfigFile: cfg.rcloneConfig, LogFile: cfg.rcloneLog,
		LogLevel: cfg.rcloneLevel, Binary: cfg.rcloneBinary, Supervise: cfg.supervise,
	}
	rcloneStats := func(ctx context.Context) (*agentv1.RcloneInfoMetrics, error) {
		statsCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		defer cancel()
		raw, err := rclone.Stats(statsCtx, "")
		if err != nil {
			return nil, err
		}
		return parseRcloneStats(raw), nil
	}
	resourceCollector, err := resource.NewCollector(resource.Config{Environment: environment, SampleInterval: time.Duration(cfg.resourceConfig.SampleIntervalSeconds) * time.Second, ExtraPaths: extraPaths, RclonePID: rclonePID, RcloneInfo: rcloneInfo, RcloneStats: rcloneStats})
	if err != nil {
		return fmt.Errorf("configure resource collector: %w", err)
	}
	if topology, detectErr := resourceCollector.Detect(signalCtx); detectErr != nil {
		logger.Warn("agent resource topology",
			zap.String("environment", cfg.runtimeEnvironment),
			zap.String("cgroup_mode", topology.CgroupMode.String()),
			logging.Err(detectErr))
	} else {
		logger.Info("agent resource topology",
			zap.String("environment", cfg.runtimeEnvironment),
			zap.String("cgroup_mode", topology.CgroupMode.String()))
	}
	client, err := agent.NewClient(agent.ClientConfig{
		ReleaseMonitor: releases,
		ServerAddress:  endpoint.Target, WorkerID: cfg.workerID, AgentEpoch: agentEpoch, NodeUID: cfg.nodeUID, Region: cfg.region, AdvertisedIP: cfg.advertisedIP,
		AgentVersion: cfg.agentVersion, RcloneVersion: rcloneVersion, RcloneInstanceID: rcloneInstanceID,
		MaxEnvelopeBytes: cfg.maxEnvelopeBytes,
		DialOptions: []grpc.DialOption{
			grpc.WithTransportCredentials(endpoint.Credentials),
			grpc.WithKeepaliveParams(keepalive.ClientParameters{
				Time:                30 * time.Second,
				Timeout:             10 * time.Second,
				PermitWithoutStream: true,
			}),
		},
		Capabilities:      capabilities,
		ResourceCollector: resourceCollector,
		Logger:            logger,
	}, state, executor)
	if err != nil {
		return fmt.Errorf("configure Agent client: %w", err)
	}
	admin, err := agent.NewAdminServer(cfg.adminAddr, executor, client.Connected)
	if err != nil {
		return fmt.Errorf("configure Agent admin server: %w", err)
	}
	admin.SetMetricsHandler(client.MetricsHandler())
	adminDone := make(chan error, 1)
	go func() { adminDone <- admin.Run(ctx) }()
	logger.Info("connecting to server",
		zap.String("worker_id", cfg.workerID),
		zap.String("region", cfg.region),
		zap.String("epoch", agentEpoch),
		zap.String("rclone_instance", rcloneInstanceID),
		zap.String("server", endpoint.Target),
		zap.Bool("tls", endpoint.Secure))
	clientDone := make(chan error, 1)
	go func() { clientDone <- client.Run(ctx) }()
	var runErr error
	clientExited := false
	adminExited := false
	rcloneExited := false
	select {
	case err := <-clientDone:
		clientExited = true
		if err != nil {
			runErr = fmt.Errorf("Agent stopped: %w", err)
		}
	case err := <-rcloneDone:
		rcloneExited = true
		if ctx.Err() == nil {
			runErr = fmt.Errorf("rclone rcd exited: %w", err)
		}
	case err := <-adminDone:
		adminExited = true
		if err != nil && ctx.Err() == nil {
			runErr = fmt.Errorf("Agent admin server stopped: %w", err)
		}
	case <-ctx.Done():
		logger.Info("Agent shutdown requested", zap.String("worker_id", cfg.workerID))
	}

	// Cancel all Agent work before closing SQLite. The client, admin server and
	// rclone supervisor run concurrently and may still access local state after
	// the first component exits.
	cancel()
	if supervisor != nil {
		supervisor.Stop()
	}
	shutdownTimer := time.NewTimer(10 * time.Second)
	defer shutdownTimer.Stop()
	for !clientExited || !adminExited || (cfg.supervise && !rcloneExited) {
		select {
		case err := <-clientDone:
			clientExited = true
			if runErr == nil && err != nil {
				runErr = fmt.Errorf("Agent stopped: %w", err)
			}
		case err := <-adminDone:
			adminExited = true
			if runErr == nil && err != nil {
				runErr = fmt.Errorf("Agent admin server stopped: %w", err)
			}
		case <-rcloneDone:
			rcloneExited = true
		case <-shutdownTimer.C:
			logger.Warn("Agent shutdown timed out",
				zap.String("worker_id", cfg.workerID),
				zap.Bool("client_exited", clientExited),
				zap.Bool("admin_exited", adminExited),
				zap.Bool("rclone_exited", rcloneExited))
			return runErr
		}
	}
	logger.Info("Agent stopped", zap.String("worker_id", cfg.workerID))
	return runErr
}

func resourcePathConfigured(paths []resource.PathSpec, wanted string) bool {
	wanted = filepath.Clean(strings.TrimSpace(wanted))
	if wanted == "." || wanted == "" {
		return false
	}
	for _, path := range paths {
		if filepath.Clean(strings.TrimSpace(path.Path)) == wanted {
			return true
		}
	}
	return false
}

// parseRcloneStats decodes the global rclone RC "core/stats" response
// (JSON-decoded map with camelCase keys) into RcloneInfoMetrics dynamic
// fields. The names below follow rclone's actual core/stats response, rather
// than the progress API's derived names. Fields absent from the response stay
// omitted; numeric values arrive as float64 per encoding/json.
func parseRcloneStats(raw map[string]any) *agentv1.RcloneInfoMetrics {
	info := &agentv1.RcloneInfoMetrics{}
	if v, ok := rcloneStatsNumber(raw["speed"]); ok && v >= 0 {
		info.TransferSpeedBytesPerSecond = &v
	}
	if v, ok := rcloneStatsNumber(raw["bytes"]); ok && v >= 0 {
		u := uint64(v)
		info.BytesTransferredTotal = &u
	}
	completed, hasCompleted := rcloneStatsNumber(raw["transfers"])
	if hasCompleted && completed >= 0 {
		transfers := int32(completed)
		info.TransfersCompletedTotal = &transfers
	}

	// core/stats reports current transfers as an array. It does not expose an
	// inProgress numeric field; derive the count from that array.
	inProgress := 0
	if transferring, ok := raw["transferring"].([]any); ok {
		inProgress = len(transferring)
		value := int32(inProgress)
		info.TransfersInProgress = &value
	}
	total, hasTotal := rcloneStatsNumber(raw["totalTransfers"])
	if hasTotal && total >= 0 {
		completedValue := 0.0
		if hasCompleted && completed >= 0 {
			completedValue = completed
		}
		pending := total - completedValue - float64(inProgress)
		if pending < 0 {
			pending = 0
		}
		value := int32(pending)
		info.TransfersPending = &value
	}

	// rclone exposes retryError as a boolean condition, not a retry counter.
	// Preserve that information in the existing numeric field as a 0/1
	// indicator; do not mistake the separate total errors counter for retries.
	if retryError, ok := raw["retryError"].(bool); ok {
		value := int32(0)
		if retryError {
			value = 1
		}
		info.RetryErrors = &value
	}
	if v, ok := raw["lastError"].(string); ok && v != "" {
		info.LastError = v
	}
	return info
}

func rcloneStatsNumber(value any) (float64, bool) {
	switch v := value.(type) {
	case float64:
		return v, true
	case float32:
		return float64(v), true
	case int:
		return float64(v), true
	case int32:
		return float64(v), true
	case int64:
		return float64(v), true
	case uint:
		return float64(v), true
	case uint32:
		return float64(v), true
	case uint64:
		return float64(v), true
	default:
		return 0, false
	}
}

func detectRcloneVersion(binary string) string {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, binary, "version").Output()
	if err != nil {
		return ""
	}
	line, _, _ := strings.Cut(string(output), "\n")
	return strings.TrimSpace(line)
}
