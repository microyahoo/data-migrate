// Package config loads the dataflux control-plane configuration from a
// TOML file. The file is optional: if it does not exist the package
// returns built-in defaults so callers never have to check for a
// "file not found" error.
//
// Example dataflux.toml:
//
//	[server]
//	addr = ":8080"
//	grpc_addr = ":9090"
//
//	[postgres]
//	dsn = "postgres://user:pass@localhost:5432/dataflux?pool_max_conns=20"
//
//	[redis]
//	addr     = "localhost:6379"
//	password = ""
//	db       = 0
package config

import (
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

	"github.com/BurntSushi/toml"
	"go.uber.org/zap"

	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/observability"
)

// Config is the root configuration structure. Every field has a
// sensible zero value / default so partial TOML files are fine.
type Config struct {
	Server         ServerConfig              `toml:"server"`
	Postgres       PostgresConfig            `toml:"postgres"`
	Redis          RedisConfig               `toml:"redis"`
	Scheduler      SchedulerConfig           `toml:"scheduler"`
	Auth           AuthConfig                `toml:"auth"`
	Resources      ResourceObservationConfig `toml:"resources"`
	Observability  ObservabilityConfig       `toml:"observability"`
	Monitoring     MonitoringConfig          `toml:"monitoring"`
	Feishu         FeishuConfig              `toml:"feishu"`
	RemoteDefaults RemoteDefaultsConfig      `toml:"remote_defaults"`
}

// FeishuConfig holds the credentials of the Feishu app used to notify task
// creators. Notifications stay off unless both app_id and app_secret are set.
type FeishuConfig struct {
	AppID     string `toml:"app_id"`
	AppSecret string `toml:"app_secret"`
	// BaseURL overrides the Feishu open platform host. Empty uses the public
	// default (https://open.feishu.cn); set it for a private deployment.
	BaseURL string `toml:"base_url"`
}

// Configured reports whether the app credentials needed to send messages are present.
func (c FeishuConfig) Configured() bool {
	return strings.TrimSpace(c.AppID) != "" && strings.TrimSpace(c.AppSecret) != ""
}

// SchedulerConfig holds shard scheduling settings.
type SchedulerConfig struct {
	// MaxShardsPerWorker caps how many shards may be concurrently in
	// flight on a single worker. Default 8 when 0 (see
	// scheduler.defaultMaxShardsPerWorker). Each shard transfers up to
	// the task's Transfers files in parallel, so the effective
	// per-worker transfer streams are roughly this × task transfers.
	MaxShardsPerWorker int `toml:"max_shards_per_worker"`
	// MaxShardsPerWorkerUserLimit caps the per-task shard limit a non-admin may
	// set. Admins are not limited by this value; they may set anything up to the
	// API's hard ceiling.
	//
	// This is read by the API layer only — the scheduler does not consult it.
	// Keep it at or below the console's fixed maximum of 8: a larger value is
	// still honoured by the API but cannot be represented in the console's
	// option list.
	MaxShardsPerWorkerUserLimit int `toml:"max_shards_per_worker_user_limit"`
	// MultiThreadCutoff enables rclone parallel chunk copy for files
	// larger than this size (SizeSuffix, e.g. "256M"). Empty = rclone default.
	MultiThreadCutoff string `toml:"multi_thread_cutoff"`
	// MultiThreadStreams is parallel streams per large file (rclone's own
	// built-in default is 4). 0 means unset, in which case the server applies
	// its own default of 8 (see cmd/server/main.go).
	MultiThreadStreams int `toml:"multi_thread_streams"`
	// CheckersRatio sets checkers = transfers × ratio when a task's checkers
	// field is 0. Default 2 (e.g. transfers=8 → checkers=16). Set to 0 to
	// leave checkers at rclone's built-in default (8).
	CheckersRatio int `toml:"checkers_ratio"`
	// MaxShardsPerScan caps how many shards an auto dir_list scan creates from
	// the source's top-level directories. When the directory count exceeds this
	// cap, directories are batched (ceil(dirs/cap)) so shard count stays bounded
	// and the metadata store is not overwhelmed by millions of single-dir rows.
	// Default 200 when 0. Ignored when a task sets DirsPerShard explicitly.
	MaxShardsPerScan int `toml:"max_shards_per_scan"`
	// ScanFirstEntryTimeout bounds how long a scan waits for the first line of
	// the source root's top-level listing (Go duration, e.g. "60s", "3m").
	// rclone prints nothing for a directory until it has read all of it, so a
	// root still silent after this bound is listed into a recursive manifest
	// instead of being read twice. Default 60s when empty;
	// DATAFLUX_SCAN_FIRST_ENTRY_TIMEOUT overrides it.
	ScanFirstEntryTimeout string `toml:"scan_first_entry_timeout"`
	// MaxShardRetries is how many times a failed shard is automatically
	// resubmitted before it is left failed for manual review. It is a pointer
	// so an explicit 0 (disable retries — rclone already retries per transfer)
	// is distinguishable from "unset", which falls back to the scheduler
	// default (scheduler.defaultMaxRetries = 3).
	MaxShardRetries *int `toml:"max_shard_retries"`
	// SmartShardConfig holds the smart_shard_* keys; embedded so they stay at
	// the [scheduler] level.
	SmartShardConfig
}

// AuthConfig holds IAM authentication and authorization settings.
type AuthConfig struct {
	// Disabled explicitly disables authentication and authorization. It grants
	// every request an anonymous administrator identity and must only be used in
	// trusted environments. It cannot be combined with IAM configuration.
	Disabled bool `toml:"disabled"`
	// AnonymousEmail is the contact address of the anonymous administrator in
	// disabled mode, so features such as Feishu notifications have a recipient.
	AnonymousEmail string `toml:"anonymous_email"`
	// SessionTTLHours controls how long a login cookie is valid.
	// Default 8h when 0.
	SessionTTLHours int `toml:"session_ttl_hours"`
	// CookieSecure forces Secure cookies when TLS terminates at an ingress.
	CookieSecure bool           `toml:"cookie_secure"`
	IAM          auth.IAMConfig `toml:"iam"`
}

// Validate rejects ambiguous authentication configuration before the server
// starts. Anonymous mode must be an explicit, mutually exclusive choice.
func (c AuthConfig) Validate() error {
	if c.Disabled {
		if c.IAM.Configured() {
			return fmt.Errorf("auth.disabled cannot be combined with IAM configuration")
		}
		return nil
	}
	if !c.IAM.Configured() {
		return fmt.Errorf("IAM SSO configuration is required unless auth.disabled=true")
	}
	if !c.IAM.OAuthEnabled() {
		return fmt.Errorf("IAM SSO requires issuer, client_id, and redirect_url")
	}
	return nil
}

// Validate checks cross-field configuration invariants.
func (c Config) Validate() error {
	if err := c.Server.Validate(); err != nil {
		return err
	}
	if err := c.Observability.Validate(); err != nil {
		return err
	}
	if err := c.Monitoring.Validate(); err != nil {
		return err
	}
	if c.Observability.BusinessEnabled {
		if _, err := observability.NormalizePublicURL(c.Server.PublicURL); err != nil {
			return err
		}
	}
	if err := c.Scheduler.Validate(); err != nil {
		return err
	}
	if err := c.RemoteDefaults.Validate(); err != nil {
		return err
	}
	return c.Auth.Validate()
}

// ConsoleMaxShardsPerWorker is the largest per-task shard limit the web console
// offers as an option. It is a UI constraint only: the API accepts larger values
// up to its hard ceiling, and admins are allowed to use them.
const ConsoleMaxShardsPerWorker = 8

// DefaultMaxShardsPerWorkerUserLimit applies when
// scheduler.max_shards_per_worker_user_limit is unset.
const DefaultMaxShardsPerWorkerUserLimit = 2

// Validate rejects settings that cannot work and warns about ones that work but
// will not behave as a reader might expect.
func (c SchedulerConfig) Validate() error {
	if err := c.SmartShardConfig.Validate(); err != nil {
		return err
	}
	limit := c.MaxShardsPerWorkerUserLimit
	if limit < 0 {
		return fmt.Errorf("scheduler.max_shards_per_worker_user_limit must not be negative")
	}
	if limit == 0 {
		return nil
	}
	if limit > ConsoleMaxShardsPerWorker {
		logging.L().Warn("config: max_shards_per_worker_user_limit exceeds the console maximum",
			zap.Int("max_shards_per_worker_user_limit", limit),
			zap.Int("console_max", ConsoleMaxShardsPerWorker))
	}
	// The task-level cap is a tighter constraint on top of the per-worker global
	// cap, so a user limit above the global one can never take effect.
	if c.MaxShardsPerWorker > 0 && limit > c.MaxShardsPerWorker {
		logging.L().Warn("config: max_shards_per_worker_user_limit exceeds max_shards_per_worker",
			zap.Int("max_shards_per_worker_user_limit", limit),
			zap.Int("max_shards_per_worker", c.MaxShardsPerWorker),
			zap.Int("non_admin_effective_limit", c.MaxShardsPerWorker))
	}
	return nil
}

// ServerConfig holds HTTP server settings.
type ServerConfig struct {
	PublicURL   string `toml:"public_url"`
	MetricsAddr string `toml:"metrics_addr"`
	// Addr is the TCP address the control plane listens on.
	Addr string `toml:"addr"`
	// GRPCAddr is the primary-only Agent control endpoint.
	GRPCAddr string `toml:"grpc_addr"`
	// Version is deployment metadata shown in the web UI. Container deployments
	// normally inject the image tag through DATAFLUX_VERSION.
	Version string `toml:"version"`
	// UploadTempDir holds browser-uploaded manifests while they are imported.
	// Environment-only (DATAFLUX_SERVER_UPLOAD_TEMP_DIR); empty means
	// os.TempDir(). Point it at a writable mount when /tmp is read-only.
	UploadTempDir string `toml:"-"`
	// ManifestDirGC enables the scheduled reconciliation of region manifest
	// roots: unreferenced manifest versions and expired insight-task artifacts
	// are deleted. It is off by default because deletion is irreversible; turn
	// it on per environment after the roots are configured and verified.
	// Environment-only (DATAFLUX_SERVER_MANIFEST_DIR_GC=true).
	ManifestDirGC bool `toml:"-"`
	// MaxEnvelopeBytes is the gRPC message limit for the Agent control plane.
	// It governs three things that must agree: the gRPC server options, the
	// limit advertised to Agents in ServerHello, and the size check applied
	// before a command is published. Zero means the built-in default (4 MiB).
	// A non-zero value below 2 MiB is rejected: the inline path budget alone is
	// 1 MiB and the command has metadata and ConnectResponse framing on top.
	MaxEnvelopeBytes int `toml:"max_envelope_bytes"`
	// ExportAttrConcurrency is how many files the export_attrs phase lstats (and
	// hashes, when requested) at once. Zero means the built-in default (32).
	//
	// Higher than the diff pipeline's defaults on purpose: every lstat on a
	// network filesystem is a metadata RPC, so the phase is latency-bound rather
	// than CPU-bound. Measured on a warm local NVMe cache, lstat scales
	// 168k/s serial -> 1.0M/s at 8 workers; on vePFS the per-call latency is
	// tens of microseconds, so 32 in flight is what hides it. Tune down for
	// local disks, where syscall overhead dominates past ~8.
	ExportAttrConcurrency int `toml:"export_attr_concurrency"`
}

// DefaultExportAttrConcurrency is the worker count when the option is unset.
const DefaultExportAttrConcurrency = 32

// maxExportAttrConcurrency bounds the pool. Each worker holds one 1 MiB read
// buffer while hashing, so an unbounded value is an unbounded memory claim; it
// also stops a typo from spawning thousands of goroutines.
const maxExportAttrConcurrency = 256

func (c ServerConfig) Validate() error {
	if c.MaxEnvelopeBytes < 0 {
		return fmt.Errorf("server.max_envelope_bytes must not be negative")
	}
	if c.MaxEnvelopeBytes > 0 && c.MaxEnvelopeBytes < agentcontract.MinServerEnvelopeBytes {
		return fmt.Errorf("server.max_envelope_bytes must be 0 (default) or at least %d", agentcontract.MinServerEnvelopeBytes)
	}
	if c.ExportAttrConcurrency < 0 || c.ExportAttrConcurrency > maxExportAttrConcurrency {
		return fmt.Errorf("server.export_attr_concurrency must be between 0 (default %d) and %d",
			DefaultExportAttrConcurrency, maxExportAttrConcurrency)
	}
	_, port, err := net.SplitHostPort(c.MetricsAddr)
	if err != nil {
		return fmt.Errorf("server.metrics_addr must be a TCP host:port address: %w", err)
	}
	metricsPort, err := strconv.Atoi(port)
	if err != nil || metricsPort < 1 || metricsPort > 65535 {
		return fmt.Errorf("server.metrics_addr must use a port between 1 and 65535")
	}
	for _, address := range []string{c.Addr, c.GRPCAddr} {
		_, otherPort, err := net.SplitHostPort(address)
		if err != nil {
			continue
		}
		resolvedPort, err := net.LookupPort("tcp", otherPort)
		if err == nil && resolvedPort == metricsPort {
			return fmt.Errorf("server.metrics_addr must use a separate port from server.addr and server.grpc_addr")
		}
	}
	return nil
}

// PostgresConfig holds PostgreSQL connection settings.
type PostgresConfig struct {
	// DSN is a libpq-compatible connection string, e.g.
	// "postgres://user:pass@host:5432/dbname?pool_max_conns=20"
	// PostgreSQL is required by the Server control plane.
	DSN string `toml:"dsn"`
}

// RedisConfig holds Redis connection settings.
type RedisConfig struct {
	// Addr is "host:port", e.g. "localhost:6379".
	// Leave empty to use the in-memory baseline store.
	Addr string `toml:"addr"`
	// Password is the Redis AUTH password (optional).
	Password string `toml:"password"`
	// DB is the Redis logical database index (default 0).
	DB int `toml:"db"`
}

// defaults returns a Config pre-filled with sensible values.
func defaults() Config {
	return Config{
		Server:        ServerConfig{Addr: ":8080", GRPCAddr: ":9090", MetricsAddr: ":9091", Version: "dev"},
		Auth:          AuthConfig{IAM: auth.DefaultIAMConfig()},
		Observability: ObservabilityConfig{WorkerEnabled: true},
	}
}

// Load reads a TOML config file from path and merges it on top of the
// built-in defaults. If the file does not exist Load returns defaults
// without error so the server can start with flags-only configuration.
// Any other I/O or parse error is returned to the caller.
//
// [remote_defaults.*] is validated and canonicalized here so every caller of
// Load holds the normalized form (for example s3 chunk_size "32M" -> "32Mi").
func Load(path string) (Config, error) {
	cfg := defaults()
	if path != "" {
		_, err := toml.DecodeFile(path, &cfg)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return cfg, err
		}
	}
	normalized, err := cfg.RemoteDefaults.Normalize()
	if err != nil {
		return cfg, err
	}
	cfg.RemoteDefaults = normalized
	return cfg, nil
}

// ApplyEnv reads DATAFLUX_* environment variables and merges them into
// the config. Environment variables take precedence over the config file
// but are themselves overridden by explicit command-line flags.
//
// Supported variables:
//
//	DATAFLUX_SERVER_ADDR              → server.addr
//	DATAFLUX_SERVER_GRPC_ADDR         → server.grpc_addr
//	DATAFLUX_SERVER_UPLOAD_TEMP_DIR   → manifest upload temp dir (env only; default os.TempDir())
//	DATAFLUX_SERVER_MANIFEST_DIR_GC   → enable manifest-root reconciliation (env only; default off)
//	DATAFLUX_SERVER_MAX_ENVELOPE_BYTES → server.max_envelope_bytes
//	DATAFLUX_VERSION                  → server.version
//	DATAFLUX_PG_DSN                   → postgres.dsn
//	DATAFLUX_REDIS_ADDR               → redis.addr
//	DATAFLUX_REDIS_PASS               → redis.password
//	DATAFLUX_REDIS_DB                 → redis.db (integer)
//	DATAFLUX_AUTH_DISABLED            → auth.disabled
//	DATAFLUX_AUTH_COOKIE_SECURE       → auth.cookie_secure
//	DATAFLUX_IAM_ISSUER               → auth.iam.issuer
//	DATAFLUX_IAM_CLIENT_ID            → auth.iam.client_id
//	DATAFLUX_IAM_CLIENT_SECRET        → auth.iam.client_secret
//	DATAFLUX_IAM_REDIRECT_URL         → auth.iam.redirect_url
//	DATAFLUX_IAM_POST_LOGOUT_REDIRECT_URL → auth.iam.post_logout_redirect_url
//	DATAFLUX_IAM_TENANT_NAME          → auth.iam.tenant_name
//	DATAFLUX_IAM_TENANT_ID            → auth.iam.tenant_id
//	DATAFLUX_IAM_SCOPES               → auth.iam.scopes
//	DATAFLUX_IAM_BEARER_AUTH_ENABLED  → auth.iam.bearer_auth_enabled (default true; "false" disables)
//	DATAFLUX_IAM_PROVIDER_CODE        → auth.iam.provider_code
//	DATAFLUX_IAM_BEARER_AUDIENCES     → auth.iam.bearer_audiences (default "ldap"; "" disables)
//	DATAFLUX_FEISHU_APP_ID            → feishu.app_id
//	DATAFLUX_FEISHU_APP_SECRET        → feishu.app_secret
//	DATAFLUX_FEISHU_BASE_URL          → feishu.base_url (default https://open.feishu.cn)
func (c *Config) ApplyEnv() {
	if v := os.Getenv("DATAFLUX_SERVER_ADDR"); v != "" {
		c.Server.Addr = v
	}
	if v := os.Getenv("DATAFLUX_SERVER_GRPC_ADDR"); v != "" {
		c.Server.GRPCAddr = v
	}
	if v := os.Getenv("DATAFLUX_SERVER_METRICS_ADDR"); v != "" {
		c.Server.MetricsAddr = v
	}
	if v := strings.TrimSpace(os.Getenv("DATAFLUX_SERVER_UPLOAD_TEMP_DIR")); v != "" {
		c.Server.UploadTempDir = v
	}
	if v := strings.TrimSpace(os.Getenv("DATAFLUX_SERVER_MANIFEST_DIR_GC")); v != "" {
		enabled, err := strconv.ParseBool(v)
		if err != nil {
			logging.L().Warn("config: ignoring invalid environment value",
				zap.String("name", "DATAFLUX_SERVER_MANIFEST_DIR_GC"),
				zap.String("value", v),
				logging.Err(err))
		} else {
			c.Server.ManifestDirGC = enabled
		}
	}
	if v := strings.TrimSpace(os.Getenv("DATAFLUX_SERVER_MAX_ENVELOPE_BYTES")); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			logging.L().Warn("config: ignoring invalid environment value",
				zap.String("name", "DATAFLUX_SERVER_MAX_ENVELOPE_BYTES"),
				zap.String("value", v),
				logging.Err(err))
		} else {
			c.Server.MaxEnvelopeBytes = n
		}
	}
	if v := os.Getenv("DATAFLUX_VERSION"); v != "" {
		c.Server.Version = v
	}
	if v := os.Getenv("DATAFLUX_PG_DSN"); v != "" {
		c.Postgres.DSN = v
	}
	if v := os.Getenv("DATAFLUX_REDIS_ADDR"); v != "" {
		c.Redis.Addr = v
	}
	if v := os.Getenv("DATAFLUX_REDIS_PASS"); v != "" {
		c.Redis.Password = v
	}
	if v := os.Getenv("DATAFLUX_REDIS_DB"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			c.Redis.DB = n
		}
	}

	applyStr := func(dest *string, key string) {
		if v := os.Getenv(key); v != "" {
			*dest = v
		}
	}
	applyBool := func(dest *bool, key string) {
		if v := os.Getenv(key); v != "" {
			b, err := strconv.ParseBool(v)
			if err == nil {
				*dest = b
			}
		}
	}
	applyInt := func(dest *int, key string) {
		if v := os.Getenv(key); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				*dest = n
			}
		}
	}

	applyBool(&c.Auth.Disabled, "DATAFLUX_AUTH_DISABLED")
	applyStr(&c.Auth.AnonymousEmail, "DATAFLUX_AUTH_ANONYMOUS_EMAIL")
	applyBool(&c.Observability.WorkerEnabled, "DATAFLUX_OBSERVABILITY_WORKER_ENABLED")
	applyBool(&c.Observability.BusinessEnabled, "DATAFLUX_OBSERVABILITY_BUSINESS_ENABLED")
	applyStr(&c.Observability.TransferSpeedMaxAge, "DATAFLUX_OBSERVABILITY_TRANSFER_SPEED_MAX_AGE")
	applyBool(&c.Monitoring.Enabled, "DATAFLUX_MONITORING_ENABLED")
	applyStr(&c.Monitoring.Environment, "DATAFLUX_MONITORING_ENVIRONMENT")
	applyBool(&c.Monitoring.TaskEnabled, "DATAFLUX_MONITORING_TASK_ENABLED")
	applyBool(&c.Monitoring.ServerEnabled, "DATAFLUX_MONITORING_SERVER_ENABLED")
	// An explicitly empty URL disables native panels even with a custom TOML.
	if v, ok := os.LookupEnv("DATAFLUX_MONITORING_QUERY_URL"); ok {
		c.Monitoring.QueryURL = v
	}
	applyBool(&c.Monitoring.ProcessMode, "DATAFLUX_MONITORING_PROCESS_MODE")
	applyInt(&c.Monitoring.ScrapeIntervalSeconds, "DATAFLUX_MONITORING_SCRAPE_INTERVAL_SECONDS")
	applyStr(&c.Monitoring.QueryCluster, "DATAFLUX_MONITORING_QUERY_CLUSTER")
	applyStr(&c.Monitoring.GrafanaURL, "DATAFLUX_MONITORING_GRAFANA_URL")
	applyStr(&c.Monitoring.DatasourceUID, "DATAFLUX_MONITORING_DATASOURCE_UID")
	applyStr(&c.Server.PublicURL, "DATAFLUX_PUBLIC_URL")
	applyBool(&c.Auth.CookieSecure, "DATAFLUX_AUTH_COOKIE_SECURE")
	iam := &c.Auth.IAM
	applyStr(&iam.Issuer, "DATAFLUX_IAM_ISSUER")
	applyStr(&iam.ClientID, "DATAFLUX_IAM_CLIENT_ID")
	applyStr(&iam.ClientSecret, "DATAFLUX_IAM_CLIENT_SECRET")
	applyStr(&iam.RedirectURL, "DATAFLUX_IAM_REDIRECT_URL")
	applyStr(&iam.PostLogoutRedirectURL, "DATAFLUX_IAM_POST_LOGOUT_REDIRECT_URL")
	applyStr(&iam.TenantName, "DATAFLUX_IAM_TENANT_NAME")
	applyStr(&iam.TenantID, "DATAFLUX_IAM_TENANT_ID")
	applyStr(&iam.Scopes, "DATAFLUX_IAM_SCOPES")
	applyStr(&iam.ResourceService, "DATAFLUX_IAM_RESOURCE_SERVICE")
	applyStr(&iam.ResourceRegion, "DATAFLUX_IAM_RESOURCE_REGION")
	applyStr(&iam.TokenIssuer, "DATAFLUX_IAM_TOKEN_ISSUER")
	applyStr(&iam.ProviderCode, "DATAFLUX_IAM_PROVIDER_CODE")
	// Set-but-empty clears the default allowlist, so LDAP tokens can be turned
	// off with DATAFLUX_IAM_BEARER_AUDIENCES="".
	if v, ok := os.LookupEnv("DATAFLUX_IAM_BEARER_AUDIENCES"); ok {
		iam.BearerAudiences = strings.TrimSpace(v)
	}
	applyBool(&iam.BearerAuthEnabled, "DATAFLUX_IAM_BEARER_AUTH_ENABLED")
	applyInt(&iam.HTTPTimeoutSeconds, "DATAFLUX_IAM_HTTP_TIMEOUT_SECONDS")
	applyInt(&iam.AuthorizationCacheSeconds, "DATAFLUX_IAM_AUTHORIZATION_CACHE_SECONDS")
	applyInt(&iam.JWKSCacheSeconds, "DATAFLUX_IAM_JWKS_CACHE_SECONDS")
	applyInt(&iam.IntrospectionCacheSeconds, "DATAFLUX_IAM_INTROSPECTION_CACHE_SECONDS")
	applyStr(&c.Feishu.AppID, "DATAFLUX_FEISHU_APP_ID")
	applyStr(&c.Feishu.AppSecret, "DATAFLUX_FEISHU_APP_SECRET")
	applyStr(&c.Feishu.BaseURL, "DATAFLUX_FEISHU_BASE_URL")
}
