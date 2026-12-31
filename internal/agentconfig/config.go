// Package agentconfig loads the worker Agent's local startup configuration.
package agentconfig

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/BurntSushi/toml"

	"github.com/microyahoo/dataflux/internal/model"
)

const DefaultPath = "/etc/dataflux/agent.toml"

const (
	RuntimeEnvironmentBareMetal = "bare_metal"
	RuntimeEnvironmentContainer = "container"
)

type Config struct {
	Agent     AgentConfig    `toml:"agent"`
	Rclone    RcloneConfig   `toml:"rclone"`
	Resources ResourceConfig `toml:"resources"`
}

type AgentConfig struct {
	ArtifactBaseURL      string        `toml:"artifact_base_url"`
	UpgradeCheckInterval time.Duration `toml:"upgrade_check_interval"`
	ServerAddress        string        `toml:"server_addr"`
	WorkerID             string        `toml:"worker_id"`
	NodeUID              string        `toml:"node_uid"`
	Region               string        `toml:"region"`
	AdvertisedIP         string        `toml:"advertised_ip"`
	Environment          string        `toml:"environment"`
	// EnvironmentSource is diagnostic metadata and is never loaded from TOML.
	EnvironmentSource       string `toml:"-"`
	StateDir                string `toml:"state_dir"`
	WorkerDir               string `toml:"worker_dir"`
	AttemptLogDir           string `toml:"attempt_log_dir"`
	AttemptLogMaxBytes      int64  `toml:"attempt_log_max_bytes"`
	AttemptLogRetentionDays int    `toml:"attempt_log_retention_days"`
	AttemptLogsMaxBytes     int64  `toml:"attempt_logs_max_bytes"`
	// StagedManifestGC deletes staged manifest shard copies under worker_dir
	// once they are older than the attempt-log retention. Off by default:
	// deletion is irreversible and these files are the only local evidence of
	// a cross-region transfer. Environment-only
	// (DATAFLUX_AGENT_STAGED_MANIFEST_GC=true).
	StagedManifestGC bool `toml:"-"`
	// AttrResumeMaxAgeHours is how long an export_attrs checkpoint may be trusted.
	// Zero disables resume entirely: an interrupted export restarts from the
	// beginning.
	//
	// Present because the checkpoint is a judgement only this Agent can make about
	// its own disk, and an operator who finds one colliding with something on that
	// Worker must be able to turn it off without a Server deploy.
	AttrResumeMaxAgeHours int    `toml:"attr_resume_max_age_hours"`
	AdminAddress          string `toml:"admin_addr"`
	Version               string `toml:"version"`
	LogLevel              string `toml:"log_level"`
	LogFormat             string `toml:"log_format"`
	// MaxEnvelopeBytes is the gRPC receive limit for Server→Agent messages. It
	// must be at least the Server's server.max_envelope_bytes, otherwise the
	// Agent rejects a command the Server was configured to send and the control
	// session drops. The Server advertises its value in ServerHello; the Agent
	// logs a warning when this value is smaller.
	MaxEnvelopeBytes int64 `toml:"max_envelope_bytes"`
}

type RcloneConfig struct {
	Binary              string `toml:"binary"`
	RCAddress           string `toml:"rc_addr"`
	RCUser              string `toml:"rc_user"`
	RCPassword          string `toml:"rc_password"`
	ConfigFile          string `toml:"config_file"`
	LogFile             string `toml:"log_file"`
	LogLevel            string `toml:"log_level"`
	LogMaxAge           string `toml:"log_max_age"`
	LogMaxBackups       int    `toml:"log_max_backups"`
	LogMaxSize          string `toml:"log_max_size"`
	LogCompress         bool   `toml:"log_compress"`
	MaxStatsGroups      int    `toml:"max_stats_groups"`
	RCJobExpireDuration string `toml:"rc_job_expire_duration"`
	Independent         bool   `toml:"independent"`
	Supervise           bool   `toml:"supervise"`
}

type ResourceConfig struct {
	SampleIntervalSeconds int                  `toml:"sample_interval_seconds"`
	ExtraPaths            []ResourcePathConfig `toml:"extra_paths"`
}

type ResourcePathConfig struct {
	Path string `toml:"path"`
	Role string `toml:"role"`
}

func Default() Config {
	return Config{
		Agent: AgentConfig{
			ArtifactBaseURL:         "https://downloads.example.com/dataflux-agent/agent",
			UpgradeCheckInterval:    10 * time.Minute,
			ServerAddress:           "dataflux.dataflux.svc.cluster.local:9090",
			Environment:             RuntimeEnvironmentBareMetal,
			EnvironmentSource:       "default",
			StateDir:                "/var/lib/dataflux-agent",
			WorkerDir:               "/var/lib/dataflux-agent/work",
			AttemptLogDir:           "/var/lib/dataflux-agent/logs/attempts",
			AttemptLogMaxBytes:      1 << 20,
			AttemptLogRetentionDays: 7,
			AttemptLogsMaxBytes:     512 << 20,
			AttrResumeMaxAgeHours:   48,
			AdminAddress:            "127.0.0.1:9081",
			Version:                 "dev",
			LogLevel:                "info",
			LogFormat:               "json",
			MaxEnvelopeBytes:        4 << 20,
		},
		Rclone: RcloneConfig{
			Binary:         "rclone",
			RCAddress:      "127.0.0.1:5572",
			ConfigFile:     "/var/lib/dataflux-agent/rclone.conf",
			LogFile:        "/var/lib/dataflux-agent/logs/rclone/rclone.log",
			LogLevel:       "INFO",
			LogMaxAge:      "7d",
			LogMaxBackups:  20,
			LogMaxSize:     "1G",
			LogCompress:    true,
			MaxStatsGroups: 1000,
			// A finished async Job is the only source of its terminal status.
			// The watch loop polls job/status every second, so a short
			// retention loses the result whenever a single poll gap (GC
			// pause, busy rcd, slow RC call) exceeds it, and the Agent must
			// report RESULT_LOST for a transfer that actually finished. Keep
			// finished results well beyond the poll window instead.
			RCJobExpireDuration: "5m",
			Supervise:           true,
		},
		Resources: ResourceConfig{},
	}
}

// Load merges a TOML file over defaults. A missing default file is allowed so
// Kubernetes deployments can continue to configure the Agent through env vars.
func Load(path string) (Config, error) {
	cfg := Default()
	if strings.TrimSpace(path) == "" {
		return cfg, nil
	}
	metadata, err := toml.DecodeFile(path, &cfg)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return cfg, nil
		}
		return Config{}, fmt.Errorf("decode Agent config %s: %w", path, err)
	}
	if !metadata.IsDefined("agent", "worker_dir") {
		cfg.Agent.WorkerDir = filepath.Join(cfg.Agent.StateDir, "work")
	}
	if !metadata.IsDefined("agent", "attempt_log_dir") {
		cfg.Agent.AttemptLogDir = filepath.Join(cfg.Agent.StateDir, "logs", "attempts")
	}
	return cfg, nil
}

// ApplyEnv applies environment values over TOML configuration.
func (c *Config) ApplyEnv() error {
	defaultWorkerDir := filepath.Join(c.Agent.StateDir, "work")
	workerDirWasDefault := c.Agent.WorkerDir == defaultWorkerDir
	defaultAttemptLogDir := filepath.Join(c.Agent.StateDir, "logs", "attempts")
	attemptLogDirWasDefault := c.Agent.AttemptLogDir == defaultAttemptLogDir
	applyString(&c.Agent.ServerAddress, "DATAFLUX_SERVER_GRPC_ADDR")
	applyString(&c.Agent.WorkerID, "DATAFLUX_WORKER_ID")
	applyString(&c.Agent.NodeUID, "DATAFLUX_NODE_UID")
	applyString(&c.Agent.Region, "DATAFLUX_AGENT_REGION")
	applyString(&c.Agent.AdvertisedIP, "DATAFLUX_AGENT_ADVERTISED_IP")
	applyString(&c.Agent.AdminAddress, "DATAFLUX_AGENT_ADMIN_ADDR")
	applyString(&c.Agent.WorkerDir, "DATAFLUX_AGENT_WORKER_DIR")
	applyString(&c.Agent.AttemptLogDir, "DATAFLUX_AGENT_ATTEMPT_LOG_DIR")
	if value := strings.TrimSpace(os.Getenv("DATAFLUX_AGENT_STAGED_MANIFEST_GC")); value != "" {
		enabled, err := strconv.ParseBool(value)
		if err != nil {
			return fmt.Errorf("parse DATAFLUX_AGENT_STAGED_MANIFEST_GC: %w", err)
		}
		c.Agent.StagedManifestGC = enabled
	}
	applyString(&c.Agent.ArtifactBaseURL, "DATAFLUX_AGENT_ARTIFACT_BASE_URL")
	if raw := strings.TrimSpace(os.Getenv("DATAFLUX_AGENT_UPGRADE_CHECK_INTERVAL")); raw != "" {
		interval, err := time.ParseDuration(raw)
		if err != nil || interval <= 0 {
			return fmt.Errorf("invalid DATAFLUX_AGENT_UPGRADE_CHECK_INTERVAL %q: expected a positive duration such as 10m", raw)
		}
		c.Agent.UpgradeCheckInterval = interval
	}
	applyString(&c.Agent.Version, "DATAFLUX_VERSION")
	applyString(&c.Agent.LogLevel, "DATAFLUX_LOG_LEVEL")
	applyString(&c.Agent.LogFormat, "DATAFLUX_LOG_FORMAT")
	if value := strings.TrimSpace(os.Getenv("DATAFLUX_AGENT_MAX_ENVELOPE_BYTES")); value != "" {
		parsed, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return fmt.Errorf("parse DATAFLUX_AGENT_MAX_ENVELOPE_BYTES: %w", err)
		}
		c.Agent.MaxEnvelopeBytes = parsed
	}
	environment := strings.ToLower(strings.TrimSpace(c.Agent.Environment))
	if value, ok := os.LookupEnv("DATAFLUX_RUNTIME_ENVIRONMENT"); ok {
		value = strings.ToLower(strings.TrimSpace(value))
		if value != "" {
			environment = value
			c.Agent.EnvironmentSource = "DATAFLUX_RUNTIME_ENVIRONMENT"
		}
	}
	if environment == "" {
		environment = RuntimeEnvironmentBareMetal
		c.Agent.EnvironmentSource = "default"
	}
	c.Agent.Environment = environment
	if err := ValidateRuntimeEnvironment(c.Agent.Environment); err != nil {
		return err
	}
	applyString(&c.Rclone.Binary, "RCLONE_BINARY")
	applyString(&c.Rclone.RCAddress, "RCLONE_RC_ADDR")
	applyString(&c.Rclone.RCUser, "RC_USER")
	applyString(&c.Rclone.RCPassword, "RC_PASS")
	applyString(&c.Rclone.ConfigFile, "RCLONE_CONFIG_FILE")
	applyString(&c.Rclone.LogFile, "RCLONE_LOG_FILE")
	applyString(&c.Rclone.LogLevel, "RCLONE_LOG_LEVEL")
	applyString(&c.Rclone.LogMaxAge, "RCLONE_LOG_MAX_AGE")
	applyString(&c.Rclone.LogMaxSize, "RCLONE_LOG_MAX_SIZE")
	if value := strings.TrimSpace(os.Getenv("RCLONE_LOG_MAX_BACKUPS")); value != "" {
		backups, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse RCLONE_LOG_MAX_BACKUPS: %w", err)
		}
		c.Rclone.LogMaxBackups = backups
	}
	if value := strings.TrimSpace(os.Getenv("RCLONE_LOG_COMPRESS")); value != "" {
		compress, err := strconv.ParseBool(value)
		if err != nil {
			return fmt.Errorf("parse RCLONE_LOG_COMPRESS: %w", err)
		}
		c.Rclone.LogCompress = compress
	}
	if value := strings.TrimSpace(os.Getenv("RCLONE_MAX_STATS_GROUPS")); value != "" {
		groups, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse RCLONE_MAX_STATS_GROUPS: %w", err)
		}
		c.Rclone.MaxStatsGroups = groups
	}
	applyString(&c.Rclone.RCJobExpireDuration, "RCLONE_RC_JOB_EXPIRE_DURATION")
	if value := strings.TrimSpace(os.Getenv("DATAFLUX_RESOURCE_SAMPLE_INTERVAL_SECONDS")); value != "" {
		interval, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse DATAFLUX_RESOURCE_SAMPLE_INTERVAL_SECONDS: %w", err)
		}
		c.Resources.SampleIntervalSeconds = interval
	}

	if value := strings.TrimSpace(os.Getenv("DATAFLUX_AGENT_STATE_DIR")); value != "" {
		c.Agent.StateDir = value
	}
	if workerDirWasDefault || strings.TrimSpace(c.Agent.WorkerDir) == "" {
		c.Agent.WorkerDir = filepath.Join(c.Agent.StateDir, "work")
	}
	if attemptLogDirWasDefault || strings.TrimSpace(c.Agent.AttemptLogDir) == "" {
		c.Agent.AttemptLogDir = filepath.Join(c.Agent.StateDir, "logs", "attempts")
	}
	for _, setting := range []struct {
		name string
		dest *int64
	}{{"DATAFLUX_AGENT_ATTEMPT_LOG_MAX_BYTES", &c.Agent.AttemptLogMaxBytes}, {"DATAFLUX_AGENT_ATTEMPT_LOGS_MAX_BYTES", &c.Agent.AttemptLogsMaxBytes}} {
		if value := strings.TrimSpace(os.Getenv(setting.name)); value != "" {
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return fmt.Errorf("parse %s: %w", setting.name, err)
			}
			*setting.dest = parsed
		}
	}
	if value := strings.TrimSpace(os.Getenv("DATAFLUX_AGENT_ATTEMPT_LOG_RETENTION_DAYS")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse DATAFLUX_AGENT_ATTEMPT_LOG_RETENTION_DAYS: %w", err)
		}
		c.Agent.AttemptLogRetentionDays = parsed
	}
	if value := strings.TrimSpace(os.Getenv("DATAFLUX_AGENT_ATTR_RESUME_MAX_AGE_HOURS")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse DATAFLUX_AGENT_ATTR_RESUME_MAX_AGE_HOURS: %w", err)
		}
		c.Agent.AttrResumeMaxAgeHours = parsed
	}
	if value := strings.TrimSpace(os.Getenv("DATAFLUX_AGENT_SUPERVISE_RCLONE")); value != "" {
		enabled, err := strconv.ParseBool(value)
		if err != nil {
			return fmt.Errorf("parse DATAFLUX_AGENT_SUPERVISE_RCLONE: %w", err)
		}
		c.Rclone.Supervise = enabled
	}
	return nil
}

func (c Config) ResourceConfig() ResourceConfig {
	result := c.Resources
	if len(result.ExtraPaths) == 0 {
		// Without an explicit filesystem list the collector would report no
		// filesystem at all and the UI could never show disk usage. Default
		// to the root filesystem; deployments add data paths via TOML.
		result.ExtraPaths = []ResourcePathConfig{{Path: "/", Role: "root"}}
	}
	if result.SampleIntervalSeconds == 0 {
		result.SampleIntervalSeconds = 5
	}
	return result
}

func (c Config) StatePath() string {
	return filepath.Join(c.Agent.StateDir, "agent.db")
}

// ValidateStatePath rejects a relative Agent state path. agentstate.Open turns
// the path into a file: DSN, where a relative path would be parsed as a URI
// authority instead of a filesystem path. Callers on the production startup
// path (cmd/agent) must call this directly; Config.Validate is not invoked
// there because CLI flags may fill required fields after config loading.
func ValidateStatePath(path string) error {
	if !filepath.IsAbs(path) {
		return fmt.Errorf("Agent state path must be absolute, got %q", path)
	}
	return nil
}

// ValidateStorageRoot checks a directory the Agent writes to and deletes files
// below. It must be a non-empty absolute path and must not be the filesystem
// root: "/" would place sync-tasks/ and insight-tasks/ directly at the system
// root, where a sweep could touch unrelated directories with those names.
func ValidateStorageRoot(name, path string) error {
	path = strings.TrimSpace(path)
	if path == "" {
		return fmt.Errorf("%s is required", name)
	}
	if !filepath.IsAbs(path) {
		return fmt.Errorf("%s must be absolute, got %q", name, path)
	}
	if filepath.Clean(path) == string(filepath.Separator) {
		return fmt.Errorf("%s must not be the filesystem root, got %q", name, path)
	}
	return nil
}

func (a AgentConfig) ValidateReleaseCheck() error {
	u, err := url.Parse(a.ArtifactBaseURL)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.RawQuery != "" {
		return fmt.Errorf("agent.artifact_base_url must be an HTTP(S) base URL")
	}
	if a.UpgradeCheckInterval <= 0 {
		return fmt.Errorf("agent.upgrade_check_interval must be positive")
	}
	return nil
}

func (c Config) Validate() error {
	if c.Rclone.Independent {
		if err := c.Agent.ValidateReleaseCheck(); err != nil {
			return err
		}
	}
	if err := ValidateRuntimeEnvironment(c.Agent.Environment); err != nil {
		return err
	}
	if c.Agent.AttrResumeMaxAgeHours < 0 {
		return fmt.Errorf("agent.attr_resume_max_age_hours must be 0 (disabled) or positive, got %d",
			c.Agent.AttrResumeMaxAgeHours)
	}
	if strings.TrimSpace(c.Agent.ServerAddress) == "" {
		return fmt.Errorf("agent.server_addr is required")
	}
	if err := ValidateRegion(c.Agent.Region); err != nil {
		return err
	}
	if strings.TrimSpace(c.Agent.StateDir) == "" {
		return fmt.Errorf("agent.state_dir is required")
	}
	if err := ValidateStatePath(c.StatePath()); err != nil {
		return err
	}
	if err := ValidateStorageRoot("agent.worker_dir", c.Agent.WorkerDir); err != nil {
		return err
	}
	if strings.TrimSpace(c.Agent.AttemptLogDir) == "" || c.Agent.AttemptLogMaxBytes <= 0 || c.Agent.AttemptLogRetentionDays <= 0 || c.Agent.AttemptLogsMaxBytes <= 0 {
		return fmt.Errorf("agent attempt log configuration must be positive and configured")
	}
	if strings.TrimSpace(c.Agent.AdminAddress) == "" {
		return fmt.Errorf("agent.admin_addr is required")
	}
	if c.Agent.MaxEnvelopeBytes <= 0 {
		return fmt.Errorf("agent.max_envelope_bytes must be positive")
	}
	if c.Rclone.Supervise && strings.TrimSpace(c.Rclone.Binary) == "" {
		return fmt.Errorf("rclone.binary is required when supervision is enabled")
	}
	if resourceConfig := c.ResourceConfig(); resourceConfig.SampleIntervalSeconds < 2 || resourceConfig.SampleIntervalSeconds > 30 {
		return fmt.Errorf("resources.sample_interval_seconds must be between 2 and 30")
	}
	if strings.TrimSpace(c.Rclone.RCAddress) == "" {
		return fmt.Errorf("rclone.rc_addr is required")
	}
	return nil
}

func ValidateRuntimeEnvironment(environment string) error {
	switch strings.ToLower(strings.TrimSpace(environment)) {
	case RuntimeEnvironmentBareMetal, RuntimeEnvironmentContainer:
		return nil
	default:
		return fmt.Errorf("DATAFLUX_RUNTIME_ENVIRONMENT must be %q or %q, got %q", RuntimeEnvironmentBareMetal, RuntimeEnvironmentContainer, environment)
	}
}

func applyString(destination *string, name string) {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		*destination = value
	}
}

// ValidateRegion enforces the mandatory Agent region. The region decides
// which filesystems a worker may serve, so an Agent without one refuses to
// start instead of registering as unschedulable.
func ValidateRegion(region string) error {
	region = strings.TrimSpace(region)
	if region == "" {
		return fmt.Errorf("agent.region is required: set agent.region in the config file, the DATAFLUX_AGENT_REGION environment variable, or --region (it must match a region known to the Server)")
	}
	if !model.ValidRegionCode(region) {
		return fmt.Errorf("agent.region %q is invalid: region codes use lowercase letters, digits, dots, underscores and dashes (max 64 chars)", region)
	}
	return nil
}
