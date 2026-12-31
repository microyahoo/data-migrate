package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/auth"
)

func TestApplyEnvIAM(t *testing.T) {
	t.Setenv("DATAFLUX_VERSION", "v1.2.3")
	t.Setenv("DATAFLUX_SERVER_GRPC_ADDR", ":19090")
	t.Setenv("DATAFLUX_AUTH_DISABLED", "false")
	t.Setenv("DATAFLUX_AUTH_COOKIE_SECURE", "true")
	t.Setenv("DATAFLUX_IAM_ISSUER", "https://iam.example/iam")
	t.Setenv("DATAFLUX_IAM_CLIENT_ID", "dataflux")
	t.Setenv("DATAFLUX_IAM_CLIENT_SECRET", "secret")
	t.Setenv("DATAFLUX_IAM_REDIRECT_URL", "https://dataflux.example/api/auth/iam/callback")
	t.Setenv("DATAFLUX_IAM_TENANT_NAME", "example")
	t.Setenv("DATAFLUX_IAM_TENANT_ID", "80")
	t.Setenv("DATAFLUX_IAM_AUTHORIZATION_CACHE_SECONDS", "120")
	t.Setenv("DATAFLUX_IAM_BEARER_AUTH_ENABLED", "true")
	t.Setenv("DATAFLUX_IAM_JWKS_CACHE_SECONDS", "1800")

	var cfg Config
	cfg.ApplyEnv()
	if cfg.Server.Version != "v1.2.3" || cfg.Server.GRPCAddr != ":19090" || !cfg.Auth.CookieSecure || cfg.Auth.IAM.ClientID != "dataflux" || cfg.Auth.IAM.TenantID != "80" {
		t.Fatalf("IAM environment was not applied: %#v", cfg.Auth)
	}
	if cfg.Auth.IAM.AuthorizationCacheSeconds != 120 {
		t.Fatalf("authorization cache seconds = %d", cfg.Auth.IAM.AuthorizationCacheSeconds)
	}
	if !cfg.Auth.IAM.BearerAuthEnabled || cfg.Auth.IAM.JWKSCacheSeconds != 1800 {
		t.Fatalf("IAM authentication modes were not applied: %#v", cfg.Auth.IAM)
	}
}

func TestLoadUsesAgentGRPCDefault(t *testing.T) {
	cfg, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.Addr != ":8080" || cfg.Server.GRPCAddr != ":9090" {
		t.Fatalf("unexpected Server defaults: %+v", cfg.Server)
	}
}

func TestValidateServerMaxEnvelopeBytesFloor(t *testing.T) {
	tests := []struct {
		name    string
		value   int
		wantErr bool
	}{
		{name: "zero uses the default", value: 0},
		{name: "exact floor", value: agentcontract.MinServerEnvelopeBytes},
		{name: "below floor", value: agentcontract.MinServerEnvelopeBytes - 1, wantErr: true},
		{name: "negative", value: -1, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Load("")
			if err != nil {
				t.Fatal(err)
			}
			cfg.Server.MaxEnvelopeBytes = tc.value
			cfg.Auth.Disabled = true
			err = cfg.Validate()
			if (err != nil) != tc.wantErr {
				t.Fatalf("Validate() error = %v, wantErr %t", err, tc.wantErr)
			}
		})
	}
}

func TestApplyEnvAuthDisabled(t *testing.T) {
	t.Setenv("DATAFLUX_AUTH_DISABLED", "true")

	var cfg Config
	cfg.ApplyEnv()
	if !cfg.Auth.Disabled {
		t.Fatal("DATAFLUX_AUTH_DISABLED was not applied")
	}
}

func TestApplyEnvAuthAnonymousEmail(t *testing.T) {
	t.Setenv("DATAFLUX_AUTH_ANONYMOUS_EMAIL", "dev@example.com")

	var cfg Config
	cfg.ApplyEnv()
	if cfg.Auth.AnonymousEmail != "dev@example.com" {
		t.Fatalf("AnonymousEmail = %q", cfg.Auth.AnonymousEmail)
	}
}

func TestValidateAuth(t *testing.T) {
	validIAM := auth.IAMConfig{
		Issuer:       "https://iam.example/iam",
		ClientID:     "dataflux",
		ClientSecret: "secret",
		RedirectURL:  "https://dataflux.example/api/auth/iam/callback",
		TenantName:   "example",
		TenantID:     "80",
	}
	tests := []struct {
		name    string
		cfg     AuthConfig
		wantErr bool
	}{
		{name: "explicit anonymous mode", cfg: AuthConfig{Disabled: true}},
		{name: "IAM SSO", cfg: AuthConfig{IAM: validIAM}},
		{name: "authentication enabled without IAM", cfg: AuthConfig{}, wantErr: true},
		{name: "anonymous mode with IAM", cfg: AuthConfig{Disabled: true, IAM: validIAM}, wantErr: true},
		{name: "IAM missing redirect URL", cfg: AuthConfig{IAM: auth.IAMConfig{
			Issuer: "https://iam.example/iam", ClientID: "dataflux", ClientSecret: "secret",
			TenantName: "example", TenantID: "80",
		}}, wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := test.cfg.Validate()
			if (err != nil) != test.wantErr {
				t.Fatalf("Validate() error = %v, wantErr %v", err, test.wantErr)
			}
		})
	}
}

func TestLoadEnablesLDAPBearerByDefault(t *testing.T) {
	cfg, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	iam := cfg.Auth.IAM
	// tenant_id has no built-in default; each environment must set it.
	if !iam.BearerAuthEnabled || iam.BearerAudiences != "ldap" || iam.TenantID != "" {
		t.Fatalf("unexpected IAM defaults: %#v", iam)
	}
}

func TestApplyEnvCanDisableLDAPBearerDefaults(t *testing.T) {
	t.Setenv("DATAFLUX_IAM_BEARER_AUTH_ENABLED", "false")
	t.Setenv("DATAFLUX_IAM_BEARER_AUDIENCES", "")
	t.Setenv("DATAFLUX_IAM_TENANT_ID", "68")
	cfg, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	cfg.ApplyEnv()
	iam := cfg.Auth.IAM
	if iam.BearerAuthEnabled || iam.BearerAudiences != "" || iam.TenantID != "68" {
		t.Fatalf("environment did not override IAM defaults: %#v", iam)
	}
}

// MaxShardRetries is a *int so the scheduler can tell an explicit
// max_shard_retries=0 (disable retries) apart from the key being omitted
// (fall back to the built-in default). Verify the pointer survives both ways.
func TestLoadMaxShardRetriesPointerSemantics(t *testing.T) {
	write := func(t *testing.T, body string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "dataflux.toml")
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}

	t.Run("explicit zero", func(t *testing.T) {
		cfg, err := Load(write(t, "[scheduler]\nmax_shard_retries = 0\n"))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Scheduler.MaxShardRetries == nil {
			t.Fatal("MaxShardRetries = nil, want non-nil pointer to 0")
		}
		if *cfg.Scheduler.MaxShardRetries != 0 {
			t.Fatalf("MaxShardRetries = %d, want 0", *cfg.Scheduler.MaxShardRetries)
		}
	})

	t.Run("explicit positive", func(t *testing.T) {
		cfg, err := Load(write(t, "[scheduler]\nmax_shard_retries = 5\n"))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Scheduler.MaxShardRetries == nil || *cfg.Scheduler.MaxShardRetries != 5 {
			t.Fatalf("MaxShardRetries = %v, want pointer to 5", cfg.Scheduler.MaxShardRetries)
		}
	})

	t.Run("omitted stays nil", func(t *testing.T) {
		cfg, err := Load(write(t, "[scheduler]\nmax_shards_per_worker = 4\n"))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Scheduler.MaxShardRetries != nil {
			t.Fatalf("MaxShardRetries = %v, want nil when the key is omitted", *cfg.Scheduler.MaxShardRetries)
		}
	})
}

// Anonymous mode must still start when only the built-in IAM defaults are set.
func TestAuthDisabledAcceptsBuiltInIAMDefaults(t *testing.T) {
	t.Setenv("DATAFLUX_AUTH_DISABLED", "true")
	cfg, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	cfg.ApplyEnv()
	if err := cfg.Auth.Validate(); err != nil {
		t.Fatalf("Validate() = %v", err)
	}
}

func TestSchedulerValidateShardUserLimit(t *testing.T) {
	tests := []struct {
		name    string
		user    int
		global  int
		wantErr bool
	}{
		{name: "unset uses the built-in default later", user: 0},
		{name: "at console max", user: ConsoleMaxShardsPerWorker},
		{name: "above console max warns but passes", user: ConsoleMaxShardsPerWorker + 1},
		{name: "negative", user: -1, wantErr: true},
		{name: "above global cap warns but passes", user: 9, global: 8},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := SchedulerConfig{MaxShardsPerWorkerUserLimit: tc.user, MaxShardsPerWorker: tc.global}
			err := c.Validate()
			if tc.wantErr && err == nil {
				t.Fatal("expected an error")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestExportAttrConcurrencyValidation(t *testing.T) {
	base := ServerConfig{MetricsAddr: "127.0.0.1:9090", Addr: "127.0.0.1:8080", GRPCAddr: "127.0.0.1:8081"}
	cases := []struct {
		name    string
		value   int
		wantErr bool
	}{
		// 0 means "use the built-in default", not "no workers".
		{"unset uses default", 0, false},
		{"typical", 32, false},
		{"upper bound", maxExportAttrConcurrency, false},
		{"over the bound", maxExportAttrConcurrency + 1, true},
		{"negative", -1, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			cfg.ExportAttrConcurrency = tc.value
			err := cfg.Validate()
			if tc.wantErr && err == nil {
				t.Fatalf("Validate() = nil, want an error for %d", tc.value)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("Validate() = %v, want nil for %d", err, tc.value)
			}
		})
	}
}

func TestDefaultExportAttrConcurrency(t *testing.T) {
	// The value the Server falls back to when unset. Pinned because it is a
	// documented default: raising it is a behaviour change, not a refactor.
	if DefaultExportAttrConcurrency != 32 {
		t.Fatalf("DefaultExportAttrConcurrency = %d, want 32", DefaultExportAttrConcurrency)
	}
}

// Manifest-root reconciliation deletes data irreversibly, so it stays off
// unless the environment explicitly enables it.
func TestApplyEnvManifestDirGC(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  bool
	}{
		{name: "unset stays off", value: ""},
		{name: "true enables", value: "true", want: true},
		{name: "one enables", value: "1", want: true},
		{name: "false stays off", value: "false"},
		{name: "invalid keeps off", value: "banana"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("DATAFLUX_SERVER_MANIFEST_DIR_GC", tc.value)
			cfg, err := Load("")
			if err != nil {
				t.Fatal(err)
			}
			cfg.ApplyEnv()
			if cfg.Server.ManifestDirGC != tc.want {
				t.Fatalf("ManifestDirGC = %v, want %v", cfg.Server.ManifestDirGC, tc.want)
			}
		})
	}
}
