package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestObservabilityDefaultsAndOverrides(t *testing.T) {
	cfg, err := Load("")
	if err != nil || !cfg.Observability.WorkerEnabled || cfg.Observability.BusinessEnabled {
		t.Fatalf("invalid defaults: %+v, error=%v", cfg.Observability, err)
	}
	path := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(path, []byte("[observability]\nworker_enabled = false\nbusiness_enabled = false\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err = Load(path)
	if err != nil || cfg.Observability.WorkerEnabled {
		t.Fatalf("TOML override was ignored: %+v, error=%v", cfg.Observability, err)
	}
	t.Setenv("DATAFLUX_OBSERVABILITY_WORKER_ENABLED", "true")
	t.Setenv("DATAFLUX_OBSERVABILITY_BUSINESS_ENABLED", "true")
	cfg.ApplyEnv()
	if !cfg.Observability.WorkerEnabled || !cfg.Observability.BusinessEnabled {
		t.Fatal("environment overrides were ignored")
	}
	cfg.Auth.Disabled = true
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "public_url") {
		t.Fatal("business collection without public URL was enabled")
	}
	cfg.Server.PublicURL = "https://dataflux.example"
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	cfg.Observability.TransferSpeedMaxAge = "10s"
	if err := cfg.Validate(); err == nil {
		t.Fatal("unsafe speed age accepted")
	}
}
