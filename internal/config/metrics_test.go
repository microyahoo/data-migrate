package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMetricsAddressDefaultsAndOverrides(t *testing.T) {
	cfg, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.MetricsAddr != ":9091" {
		t.Fatalf("metrics address=%q", cfg.Server.MetricsAddr)
	}
	path := filepath.Join(t.TempDir(), "metrics.toml")
	if err := os.WriteFile(path, []byte("[server]\nmetrics_addr = '127.0.0.1:19091'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err = Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.MetricsAddr != "127.0.0.1:19091" {
		t.Fatalf("TOML metrics address=%q", cfg.Server.MetricsAddr)
	}
	t.Setenv("DATAFLUX_SERVER_METRICS_ADDR", ":29091")
	cfg.ApplyEnv()
	if cfg.Server.MetricsAddr != ":29091" {
		t.Fatalf("environment metrics address=%q", cfg.Server.MetricsAddr)
	}
}

func TestMetricsAddressRequiresSeparateValidPort(t *testing.T) {
	for _, address := range []string{"", "9091", ":0", ":-1", ":65536", ":metrics", ":8080", "127.0.0.1:8080", ":9090"} {
		t.Run(address, func(t *testing.T) {
			cfg := defaults()
			cfg.Server.MetricsAddr = address
			cfg.Auth.Disabled = true
			if err := cfg.Validate(); err == nil {
				t.Fatalf("accepted metrics address %q", address)
			}
		})
	}
	for _, address := range []string{":9091", "127.0.0.1:19091", "[::1]:9091"} {
		cfg := defaults()
		cfg.Server.MetricsAddr = address
		if err := cfg.Server.Validate(); err != nil {
			t.Fatalf("rejected %q: %v", address, err)
		}
	}
}
