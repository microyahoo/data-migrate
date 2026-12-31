package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMonitoringConfig(t *testing.T) {
	cfg, err := Load("")
	if err != nil || cfg.Monitoring.Enabled {
		t.Fatalf("monitoring should default to disabled: %+v %v", cfg.Monitoring, err)
	}
	path := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(path, []byte(`[monitoring]
enabled = true
environment = "east"
grafana_url = "https://grafana.example/grafana/"
datasource_uid = "example-ds"
`), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err = Load(path)
	if err != nil || !cfg.Monitoring.Enabled || cfg.Monitoring.Validate() != nil {
		t.Fatalf("TOML config: %+v %v", cfg.Monitoring, err)
	}
	t.Setenv("DATAFLUX_MONITORING_ENABLED", "true")
	t.Setenv("DATAFLUX_MONITORING_ENVIRONMENT", "west")
	t.Setenv("DATAFLUX_MONITORING_GRAFANA_URL", "https://prod-grafana.example")
	t.Setenv("DATAFLUX_MONITORING_DATASOURCE_UID", "production")
	cfg.ApplyEnv()
	if cfg.Monitoring.Environment != "west" || cfg.Monitoring.GrafanaURL != "https://prod-grafana.example" || cfg.Monitoring.DatasourceUID != "production" {
		t.Fatalf("environment overrides: %+v", cfg.Monitoring)
	}
	cfg.Auth.Disabled = true
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	cfg.Monitoring.Environment = " "
	if err := cfg.Validate(); err == nil {
		t.Fatal("root validation accepted invalid monitoring environment")
	}
	t.Setenv("DATAFLUX_MONITORING_ENABLED", "false")
	cfg.ApplyEnv()
	if cfg.Monitoring.Enabled || cfg.Monitoring.Validate() != nil {
		t.Fatal("disabled monitoring should ignore incomplete configuration")
	}
}

func TestMonitoringConfigValidation(t *testing.T) {
	valid := MonitoringConfig{Enabled: true, Environment: "east", GrafanaURL: "https://grafana.example", DatasourceUID: "example-ds"}
	for _, environment := range []string{"east", "west", "prod-eu"} {
		valid.Environment = environment
		if err := valid.Validate(); err != nil {
			t.Fatal(err)
		}
	}
	for _, address := range []string{"", "/grafana", "http://grafana.example", "https://", "javascript:alert(1)", "https://user:pass@grafana.example", "https://grafana.example?foo=bar", "https://grafana.example?", "https://grafana.example/#panel", "://"} {
		invalid := valid
		invalid.GrafanaURL = address
		if err := invalid.Validate(); err == nil {
			t.Errorf("accepted unsafe URL %q", address)
		}
	}
	for _, uid := range []string{"", " ", "example-ds "} {
		invalid := valid
		invalid.DatasourceUID = uid
		if err := invalid.Validate(); err == nil {
			t.Errorf("accepted UID %q", uid)
		}
	}
}

func TestMonitoringNativeLocal(t *testing.T) {
	c := MonitoringConfig{Environment: "local", ServerEnabled: true, TaskEnabled: true, QueryURL: "http://127.0.0.1:8428", ProcessMode: true, ScrapeIntervalSeconds: 30}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"http://vm.example:8428", "http://127.0.0.1@vm.example", "http://127.0.0.1:8428?token=x", "http://127.0.0.1:8428/#x"} {
		invalid := c
		invalid.QueryURL = bad
		if invalid.Validate() == nil {
			t.Errorf("accepted invalid address %s", bad)
		}
	}
	c.ScrapeIntervalSeconds = 15
	if c.Validate() == nil {
		t.Fatal("unsupported interval accepted")
	}
}
