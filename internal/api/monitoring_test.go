package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/config"
	"github.com/microyahoo/dataflux/internal/monitoring"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestMonitoringConfigAPI(t *testing.T) {
	metadata := store.NewMemory()
	server := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	for _, user := range []*auth.User{nil, {Username: "ordinary"}} {
		request := httptest.NewRequest(http.MethodGet, "/api/admin/monitoring", nil)
		if user != nil {
			request = request.WithContext(auth.WithUser(request.Context(), user))
		}
		recorder := httptest.NewRecorder()
		server.Routes().ServeHTTP(recorder, request)
		if recorder.Code != http.StatusUnauthorized && recorder.Code != http.StatusForbidden {
			t.Fatalf("unauthorized monitoring access: %d", recorder.Code)
		}
	}
	request := httptest.NewRequest(http.MethodGet, "/api/admin/monitoring?environment=west&var-datasource=other&dashboard=arbitrary", nil)
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	for _, environment := range []string{"east", "west", ""} {
		t.Run(environment, func(t *testing.T) {
			cfg := config.MonitoringConfig{Enabled: environment != "", Environment: environment, GrafanaURL: "https://grafana.example/grafana/", DatasourceUID: environment + "-uid"}
			if err := server.ConfigureMonitoring(cfg); err != nil {
				t.Fatal(err)
			}
			recorder := httptest.NewRecorder()
			server.Routes().ServeHTTP(recorder, request)
			if recorder.Code != http.StatusOK || recorder.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("status %d: %s", recorder.Code, recorder.Body.String())
			}
			var response monitoringResponse
			if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
				t.Fatal(err)
			}
			if !cfg.Enabled {
				if response.Enabled || len(response.Dashboards) != 0 {
					t.Fatalf("unexpected disabled config: %+v", response)
				}
				return
			}
			if !response.Enabled || response.Environment != environment || len(response.Dashboards) != 3 {
				t.Fatalf("unexpected config: %+v", response)
			}
			for index, dashboard := range response.Dashboards {
				if dashboard.ID != []string{"business", "server", "workers"}[index] {
					t.Fatal(dashboard)
				}
				for _, address := range []string{dashboard.EmbedURL, dashboard.ExternalURL} {
					parsed, err := url.Parse(address)
					if err != nil || parsed.Scheme != "https" || parsed.Host != "grafana.example" || !strings.HasPrefix(parsed.Path, "/grafana/d/dataflux-") {
						t.Fatalf("invalid dashboard address: %s", address)
					}
					query := parsed.Query()
					if query.Get("var-datasource") != cfg.DatasourceUID || query.Get("from") != "now-6h" || query.Get("to") != "now" || !query.Has("refresh") || query.Get("refresh") != "" {
						t.Fatal(query)
					}
					if address == dashboard.EmbedURL && (!strings.HasSuffix(parsed.Path, "-embed") || query.Get("kiosk") != "1" || query.Get("hideLogo") != "1" || query.Get("theme") != "light") {
						t.Fatalf("missing embed settings: %s", address)
					}
					if address == dashboard.ExternalURL && (query.Has("kiosk") || query.Has("hideLogo") || strings.HasSuffix(parsed.Path, "-embed")) {
						t.Fatalf("external URL still embedded: %s", address)
					}
				}
			}
		})
	}
	if err := server.ConfigureMonitoring(config.MonitoringConfig{Enabled: true}); err == nil {
		t.Fatal("accepted incomplete monitoring configuration")
	}
}

func TestWorkerHistoryAccess(t *testing.T) {
	metadata := store.NewMemory()
	server := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	handler := server.Routes()
	const path = "/api/admin/monitoring/workers/worker-1/history?panel=cpu&from=100&to=160"
	for _, tc := range []struct {
		admin  bool
		native bool
		query  string
		want   int
	}{
		{false, false, path, http.StatusForbidden},
		{false, true, "/api/admin/monitoring/workers/node-1/interfaces?from=100&to=160", http.StatusForbidden},
		{true, true, "/api/admin/monitoring/workers/node-1/interfaces?from=100&to=160&panel=cpu", http.StatusBadRequest},
		{true, false, path, http.StatusServiceUnavailable},
		{false, true, path, http.StatusForbidden},
		{false, true, "/api/admin/monitoring/window?range=1h", http.StatusForbidden},
		{true, true, "/api/admin/monitoring/window?range=custom", http.StatusBadRequest},
		{true, true, "/api/admin/monitoring/window?range=6h&to=222", http.StatusBadRequest},
		{true, true, "/api/admin/monitoring/workers/node-1/history?panel=cpu&from=4102441200&to=4102444800", http.StatusBadRequest},
		{true, true, path + "&query=up", http.StatusBadRequest},
		{true, true, path + "&nic=eth0", http.StatusBadRequest},
	} {
		cfg := config.MonitoringConfig{Environment: "east"}
		if tc.native {
			cfg.QueryURL = "https://metrics.invalid"
		}
		if err := server.ConfigureMonitoring(cfg); err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodGet, tc.query, nil)
		req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "test", IsAdmin: tc.admin}))
		out := httptest.NewRecorder()
		handler.ServeHTTP(out, req)
		if out.Code != tc.want {
			t.Fatalf("admin %t native %t: got %d want %d", tc.admin, tc.native, out.Code, tc.want)
		}
	}
}

func TestServerMonitoringAccess(t *testing.T) {
	metadata := store.NewMemory()
	server := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	handler := server.Routes()
	for _, tc := range []struct {
		path           string
		admin, enabled bool
		status         int
	}{
		{"availability", false, true, http.StatusForbidden},
		{"http?from=60&to=120", false, true, http.StatusForbidden},
		{"routes?from=60&to=120", false, true, http.StatusForbidden},
		{"availability", true, false, http.StatusServiceUnavailable},
		{"availability?query=up", true, true, http.StatusBadRequest},
		{"history?panel=qps&from=60&to=120&method=any", true, true, http.StatusBadRequest},
		{"options?dimension=owner&from=60&to=120", true, true, http.StatusBadRequest},
		{"routes?sort=sql&from=60&to=120", true, true, http.StatusBadRequest},
		{"history?panel=unknown&from=60&to=120", true, true, http.StatusBadRequest},
	} {
		cfg := config.MonitoringConfig{Environment: "east", QueryURL: "https://metrics.invalid", ServerEnabled: tc.enabled}
		if err := server.ConfigureMonitoring(cfg); err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodGet, "/api/admin/monitoring/server/"+tc.path, nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "test", IsAdmin: tc.admin})))
		if rec.Code != tc.status {
			t.Fatalf("path %s: got %d, want %d", tc.path, rec.Code, tc.status)
		}
	}
}

func TestWorkerHistoryUpstreamRateLimit(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "30")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer upstream.Close()
	metadata := store.NewMemory()
	server := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	server.history = monitoring.NewClient(upstream.URL, "test", time.Minute)
	req := httptest.NewRequest(http.MethodGet, "/api/admin/monitoring/workers/node-1/history?panel=cpu&from=60&to=120", nil)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "test", IsAdmin: true}))
	out := httptest.NewRecorder()
	server.Routes().ServeHTTP(out, req)
	if out.Code != http.StatusTooManyRequests || out.Header().Get("Retry-After") != "30" {
		t.Fatalf("unexpected rate limit response: %d, Retry-After %q", out.Code, out.Header().Get("Retry-After"))
	}
}

func TestWorkerHistoryRecoversAfterFailedProbe(t *testing.T) {
	var available atomic.Bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if available.Load() {
			io.WriteString(w, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer upstream.Close()
	metadata := store.NewMemory()
	server := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	server.history = monitoring.NewClient(upstream.URL, "test", time.Minute)
	if err := server.CheckMonitoring(context.Background()); err == nil {
		t.Fatal("expected startup probe to fail")
	}
	handler := server.Routes()
	for _, tc := range []struct {
		available bool
		status    int
		code      string
	}{
		{false, http.StatusBadGateway, "monitoring_probe_failed"},
		{true, http.StatusOK, ""},
		{false, http.StatusBadGateway, ""},
	} {
		available.Store(tc.available)
		req := httptest.NewRequest(http.MethodGet, "/api/admin/monitoring/workers/node-1/history?panel=cpu&from=60&to=120", nil)
		req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "test", IsAdmin: true}))
		out := httptest.NewRecorder()
		handler.ServeHTTP(out, req)
		var body struct{ Code string }
		if err := json.Unmarshal(out.Body.Bytes(), &body); err != nil || out.Code != tc.status || body.Code != tc.code {
			t.Fatalf("got HTTP %d %s, want HTTP %d code %q", out.Code, out.Body.String(), tc.status, tc.code)
		}
	}
}

func TestCanceledWorkerHistoryDoesNotWriteGatewayError(t *testing.T) {
	metadata := store.NewMemory()
	server := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	if err := server.ConfigureMonitoring(config.MonitoringConfig{Environment: "east", QueryURL: "https://metrics.invalid"}); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/api/admin/monitoring/workers/node-1/history?panel=cpu&from=100&to=160", nil)
	ctx, cancel := context.WithCancel(auth.WithUser(req.Context(), &auth.User{Username: "test", IsAdmin: true}))
	cancel()
	out := httptest.NewRecorder()
	server.Routes().ServeHTTP(out, req.WithContext(ctx))
	if out.Code != http.StatusOK || out.Body.Len() != 0 {
		t.Fatalf("unexpected canceled response: %d %s", out.Code, out.Body.String())
	}
}

func TestMonitoringPresetWindowUsesServerTime(t *testing.T) {
	metadata := store.NewMemory()
	server := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	if err := server.ConfigureMonitoring(config.MonitoringConfig{Environment: "east", QueryURL: "https://metrics.invalid"}); err != nil {
		t.Fatal(err)
	}
	handler := server.Routes()
	for preset, span := range map[string]int64{"1h": 3600, "6h": 21600, "24h": 86400, "7d": 604800} {
		req := httptest.NewRequest(http.MethodGet, "/api/admin/monitoring/window?range="+preset, nil)
		req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
		out := httptest.NewRecorder()
		before := time.Now().Truncate(time.Minute).Unix()
		handler.ServeHTTP(out, req)
		var window struct{ From, To int64 }
		if out.Code != 200 || json.Unmarshal(out.Body.Bytes(), &window) != nil || window.To-window.From != span || window.To%60 != 0 || window.To < before || window.To > time.Now().Unix() {
			t.Fatalf("invalid %s window: %s", preset, out.Body.String())
		}
	}
}

func TestLocalMonitoringPanels(t *testing.T) {
	var s Server
	cfg := config.MonitoringConfig{Environment: "local", QueryURL: "http://127.0.0.1:8428", ProcessMode: true, ServerEnabled: true, TaskEnabled: true}
	if err := s.ConfigureMonitoring(cfg); err != nil {
		t.Fatal(err)
	}
	r := s.monitoring
	if !r.ProcessMode || !r.TaskEnabled || len(r.WorkerPanels) == 0 || len(r.ServerPanels) == 0 || r.Environment != "local" {
		t.Fatalf("missing local panels: %+v", r)
	}
	for _, p := range r.ServerPanels {
		if p.ID == "cpu" || p.ID == "memory" || p.GroupID == "traffic" {
			t.Fatalf("unexpected container panel %s", p.ID)
		}
	}
	cfg.ProcessMode = false
	if err := s.ConfigureMonitoring(cfg); err != nil {
		t.Fatal(err)
	}
	if len(s.monitoring.ServerPanels) <= len(r.ServerPanels) {
		t.Fatal("local config modified shared panel catalog")
	}
}
