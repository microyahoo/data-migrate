package agentconfig

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadAndEnvironmentPrecedence(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "agent.toml")
	content := []byte(`[agent]
server_addr = "https://from-file.example"
worker_id = "file-worker"
state_dir = "/file/state"

[rclone]
binary = "/file/rclone"
supervise = false
`)
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DATAFLUX_SERVER_GRPC_ADDR", "env.example:9090")
	t.Setenv("DATAFLUX_WORKER_ID", "env-worker")
	t.Setenv("DATAFLUX_AGENT_STATE_DIR", "/env/state")
	t.Setenv("DATAFLUX_AGENT_SUPERVISE_RCLONE", "true")

	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.ApplyEnv(); err != nil {
		t.Fatal(err)
	}
	if cfg.Agent.ServerAddress != "env.example:9090" || cfg.Agent.WorkerID != "env-worker" {
		t.Fatalf("environment did not override TOML: %+v", cfg.Agent)
	}
	if cfg.StatePath() != "/env/state/agent.db" || !cfg.Rclone.Supervise {
		t.Fatalf("unexpected merged config: %+v", cfg)
	}
	if cfg.Agent.WorkerDir != "/env/state/work" {
		t.Fatalf("worker directory = %q, want /env/state/work", cfg.Agent.WorkerDir)
	}
}

func TestMaxEnvelopeBytesDefaultsAndFollowsEnvironment(t *testing.T) {
	cfg := Default()
	if cfg.Agent.MaxEnvelopeBytes != 4<<20 {
		t.Fatalf("default max_envelope_bytes = %d, want %d", cfg.Agent.MaxEnvelopeBytes, 4<<20)
	}
	t.Setenv("DATAFLUX_AGENT_MAX_ENVELOPE_BYTES", "16777216")
	if err := cfg.ApplyEnv(); err != nil {
		t.Fatal(err)
	}
	if cfg.Agent.MaxEnvelopeBytes != 16<<20 {
		t.Fatalf("max_envelope_bytes = %d, want %d", cfg.Agent.MaxEnvelopeBytes, 16<<20)
	}

	t.Setenv("DATAFLUX_AGENT_MAX_ENVELOPE_BYTES", "not-a-number")
	invalid := Default()
	if err := invalid.ApplyEnv(); err == nil {
		t.Fatal("expected an invalid max_envelope_bytes to fail")
	}
}

func TestMaxEnvelopeBytesMustBePositive(t *testing.T) {
	cfg := Default()
	cfg.Agent.Region = "test_region"
	cfg.Agent.MaxEnvelopeBytes = 0
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected a non-positive max_envelope_bytes to fail validation")
	}
}

func TestLogDefaultsAreInfoAndJSON(t *testing.T) {
	cfg := Default()
	if cfg.Agent.LogLevel != "info" || cfg.Agent.LogFormat != "json" {
		t.Fatalf("default log config = %q/%q, want info/json", cfg.Agent.LogLevel, cfg.Agent.LogFormat)
	}
}

func TestLogTOMLAndEnvironmentPrecedence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agent.toml")
	if err := os.WriteFile(path, []byte(`[agent]
log_level = "warn"
log_format = "console"
`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Agent.LogLevel != "warn" || cfg.Agent.LogFormat != "console" {
		t.Fatalf("TOML log config = %q/%q, want warn/console", cfg.Agent.LogLevel, cfg.Agent.LogFormat)
	}

	t.Setenv("DATAFLUX_LOG_LEVEL", "debug")
	t.Setenv("DATAFLUX_LOG_FORMAT", " bjango ") // invalid values are sanitised at Setup
	if err := cfg.ApplyEnv(); err != nil {
		t.Fatal(err)
	}
	if cfg.Agent.LogLevel != "debug" || cfg.Agent.LogFormat != "bjango" {
		t.Fatalf("env did not override TOML: %q/%q", cfg.Agent.LogLevel, cfg.Agent.LogFormat)
	}

	// Unset environment variables must leave the TOML values in place.
	t.Setenv("DATAFLUX_LOG_LEVEL", "")
	cfg.Agent.LogLevel = "error"
	if err := cfg.ApplyEnv(); err != nil {
		t.Fatal(err)
	}
	if cfg.Agent.LogLevel != "error" {
		t.Fatalf("empty env clobbered TOML value: %q", cfg.Agent.LogLevel)
	}
}

// watch() polls job/status once per second for a finished result. A retention
// shorter than the poll/recovery window lets the only copy of a completed
// job's terminal status expire between two polls, so a successful transfer is
// reported as RESULT_LOST.
func TestDefaultRcloneJobExpireOutlivesResultPolling(t *testing.T) {
	cfg := Default()
	expire, err := time.ParseDuration(cfg.Rclone.RCJobExpireDuration)
	if err != nil {
		t.Fatalf("default rc_job_expire_duration %q: %v", cfg.Rclone.RCJobExpireDuration, err)
	}
	if expire < time.Minute {
		t.Fatalf("default rc_job_expire_duration = %s, want at least 1m", expire)
	}
}

func TestResourceSectionUsesPluralName(t *testing.T) {
	dir := t.TempDir()
	pluralPath := filepath.Join(dir, "plural.toml")
	if err := os.WriteFile(pluralPath, []byte(`[resources]
sample_interval_seconds = 7
`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(pluralPath)
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.ResourceConfig().SampleIntervalSeconds; got != 7 {
		t.Fatalf("plural resources interval = %d, want 7", got)
	}
}

func TestResourceConfigDefaultsToRootFilesystem(t *testing.T) {
	paths := Default().ResourceConfig().ExtraPaths
	if len(paths) != 1 || paths[0].Path != "/" || paths[0].Role != "root" {
		t.Fatalf("default resource paths = %+v, want root filesystem", paths)
	}
}

func TestLoadMissingFileUsesDefaults(t *testing.T) {
	cfg, err := Load(filepath.Join(t.TempDir(), "missing.toml"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.StatePath() != "/var/lib/dataflux-agent/agent.db" || !cfg.Rclone.Supervise {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
}

func TestInvalidBooleanEnvironmentFails(t *testing.T) {
	t.Setenv("DATAFLUX_AGENT_SUPERVISE_RCLONE", "sometimes")
	cfg := Default()
	if err := cfg.ApplyEnv(); err == nil {
		t.Fatal("expected invalid boolean to fail")
	}
}

func TestRuntimeEnvironmentDefaultsToBareMetal(t *testing.T) {
	t.Setenv("DATAFLUX_RUNTIME_ENVIRONMENT", "")
	cfg := Default()
	cfg.Agent.Environment = ""
	cfg.Agent.EnvironmentSource = ""
	if err := cfg.ApplyEnv(); err != nil {
		t.Fatal(err)
	}
	if cfg.Agent.Environment != RuntimeEnvironmentBareMetal || cfg.Agent.EnvironmentSource != "default" {
		t.Fatalf("runtime environment = %q source=%q, want bare_metal/default", cfg.Agent.Environment, cfg.Agent.EnvironmentSource)
	}
}

func TestRuntimeEnvironmentContainerUsesExplicitEnvironment(t *testing.T) {
	t.Setenv("DATAFLUX_RUNTIME_ENVIRONMENT", " container ")
	cfg := Default()
	if err := cfg.ApplyEnv(); err != nil {
		t.Fatal(err)
	}
	if cfg.Agent.Environment != RuntimeEnvironmentContainer || cfg.Agent.EnvironmentSource != "DATAFLUX_RUNTIME_ENVIRONMENT" {
		t.Fatalf("runtime environment = %q source=%q, want container/env", cfg.Agent.Environment, cfg.Agent.EnvironmentSource)
	}
}

func TestInvalidRuntimeEnvironmentFails(t *testing.T) {
	t.Setenv("DATAFLUX_RUNTIME_ENVIRONMENT", "pod")
	cfg := Default()
	if err := cfg.ApplyEnv(); err == nil {
		t.Fatal("expected invalid runtime environment to fail")
	}
}

func TestRegionEnvironmentOverridesTOML(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "agent.toml")
	content := []byte(`[agent]
server_addr = "https://from-file.example"
region = "from-file"
`)
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DATAFLUX_AGENT_REGION", " idc ")
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.ApplyEnv(); err != nil {
		t.Fatal(err)
	}
	if cfg.Agent.Region != "idc" {
		t.Fatalf("environment region did not override trimmed TOML: %q", cfg.Agent.Region)
	}
}

func TestValidateRequiresRegion(t *testing.T) {
	cfg := Default()
	if err := cfg.Validate(); err == nil {
		t.Fatal("default config without a region must fail validation")
	}
	cfg.Agent.Region = "idc"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid region rejected: %v", err)
	}
}

func TestValidateRegionFormat(t *testing.T) {
	for _, region := range []string{"", "   ", "Uppercase_IDC", "has space", "-leading-dash", string(make([]byte, 65))} {
		if err := ValidateRegion(region); err == nil {
			t.Fatalf("invalid region %q accepted", region)
		}
	}
	for _, region := range []string{"idc", "volc-pfs-shanghai", "a", "0.z_9-x"} {
		if err := ValidateRegion(region); err != nil {
			t.Fatalf("valid region %q rejected: %v", region, err)
		}
	}
}

func TestValidateRejectsRelativeStateDir(t *testing.T) {
	cfg := Default()
	cfg.Agent.Region = "idc"
	cfg.Agent.StateDir = "run/dataflux"
	err := cfg.Validate()
	if err == nil || !strings.Contains(err.Error(), "absolute") {
		t.Fatalf("relative state_dir error = %v, want an absolute-path error", err)
	}
}

func TestUpgradeCheckIntervalEnvironment(t *testing.T) {
	cfg := Default()
	if cfg.Agent.UpgradeCheckInterval != 10*time.Minute {
		t.Fatalf("default upgrade check interval = %v, want 10m", cfg.Agent.UpgradeCheckInterval)
	}
	cfg.Agent.UpgradeCheckInterval = time.Hour
	t.Setenv("DATAFLUX_AGENT_UPGRADE_CHECK_INTERVAL", "15m")
	if err := cfg.ApplyEnv(); err != nil || cfg.Agent.UpgradeCheckInterval != 15*time.Minute {
		t.Fatalf("interval=%v err=%v", cfg.Agent.UpgradeCheckInterval, err)
	}
	for _, value := range []string{"30", "0s", "-1m"} {
		t.Setenv("DATAFLUX_AGENT_UPGRADE_CHECK_INTERVAL", value)
		if err := cfg.ApplyEnv(); err == nil || !strings.Contains(err.Error(), "DATAFLUX_AGENT_UPGRADE_CHECK_INTERVAL") {
			t.Errorf("interval %q: %v", value, err)
		}
	}
}

func TestStagedManifestGCIsOffByDefaultAndFollowsEnvironment(t *testing.T) {
	cfg := Default()
	if cfg.Agent.StagedManifestGC {
		t.Fatal("staged manifest cleanup must be off by default")
	}
	t.Setenv("DATAFLUX_AGENT_STAGED_MANIFEST_GC", "true")
	if err := cfg.ApplyEnv(); err != nil {
		t.Fatal(err)
	}
	if !cfg.Agent.StagedManifestGC {
		t.Fatal("DATAFLUX_AGENT_STAGED_MANIFEST_GC=true did not enable the cleanup")
	}

	t.Setenv("DATAFLUX_AGENT_STAGED_MANIFEST_GC", "not-a-bool")
	invalid := Default()
	if err := invalid.ApplyEnv(); err == nil {
		t.Fatal("expected an invalid DATAFLUX_AGENT_STAGED_MANIFEST_GC to fail")
	}
}

func TestWorkerDirMustBeAbsoluteAndNotRoot(t *testing.T) {
	for _, dir := range []string{"", "relative/work", "/", "//", "/./"} {
		cfg := Default()
		cfg.Agent.Region = "idc"
		cfg.Agent.WorkerDir = dir
		if err := cfg.Validate(); err == nil {
			t.Fatalf("worker_dir %q accepted, want rejection", dir)
		}
	}
}
