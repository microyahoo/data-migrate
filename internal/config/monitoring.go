package config

import (
	"fmt"
	"net/url"
	"strings"
)

type MonitoringConfig struct {
	ProcessMode           bool   `toml:"process_mode"`
	ScrapeIntervalSeconds int    `toml:"scrape_interval_seconds"`
	TaskEnabled           bool   `toml:"task_enabled"`
	ServerEnabled         bool   `toml:"server_enabled"`
	QueryURL              string `toml:"query_url"`
	QueryCluster          string `toml:"query_cluster"`
	Enabled               bool   `toml:"enabled"`
	Environment           string `toml:"environment"`
	GrafanaURL            string `toml:"grafana_url"`
	DatasourceUID         string `toml:"datasource_uid"`
}

func (c MonitoringConfig) Validate() error {
	if c.TaskEnabled && c.QueryURL == "" {
		return fmt.Errorf("monitoring.task_enabled requires monitoring.query_url")
	}
	if c.ServerEnabled && c.QueryURL == "" {
		return fmt.Errorf("monitoring.server_enabled requires monitoring.query_url")
	}
	if c.QueryURL != "" {
		u, err := url.Parse(c.QueryURL)
		localHTTP := err == nil && u.Scheme == "http" && (u.Hostname() == "127.0.0.1" || u.Hostname() == "::1" || u.Hostname() == "localhost")
		if err != nil || (u.Scheme != "https" && !localHTTP) || u.Hostname() == "" || u.User != nil || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" {
			return fmt.Errorf("monitoring.query_url must be an HTTPS (or loopback HTTP) base URL without credentials, query or fragment")
		}
		if c.ScrapeIntervalSeconds != 0 && c.ScrapeIntervalSeconds != 30 && c.ScrapeIntervalSeconds != 60 {
			return fmt.Errorf("monitoring.scrape_interval_seconds must be 30 or 60")
		}
	}
	if !c.Enabled {
		return nil
	}
	if c.Environment == "" || strings.TrimSpace(c.Environment) != c.Environment {
		return fmt.Errorf("monitoring.environment is required for Grafana and must not have surrounding whitespace")
	}
	address, err := url.Parse(c.GrafanaURL)
	if err != nil || address.Scheme != "https" || address.Hostname() == "" || address.User != nil || address.RawQuery != "" || address.ForceQuery || address.Fragment != "" {
		return fmt.Errorf("monitoring.grafana_url must be an HTTPS base URL without credentials, query or fragment")
	}
	if strings.TrimSpace(c.DatasourceUID) == "" || strings.TrimSpace(c.DatasourceUID) != c.DatasourceUID {
		return fmt.Errorf("monitoring.datasource_uid is required and must not have surrounding whitespace")
	}
	return nil
}
