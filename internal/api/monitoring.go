package api

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/internal/config"
	"github.com/microyahoo/dataflux/internal/monitoring"
)

type monitoringDashboard struct {
	ID          string `json:"id"`
	Title       string `json:"title"`
	EmbedURL    string `json:"embed_url"`
	ExternalURL string `json:"external_url"`
}

type monitoringResponse struct {
	ProcessMode  bool                     `json:"process_mode,omitempty"`
	TaskEnabled  bool                     `json:"task_enabled,omitempty"`
	ServerPanels []monitoring.ServerPanel `json:"server_panels,omitempty"`
	WorkerPanels []monitoring.WorkerPanel `json:"worker_panels,omitempty"`
	Enabled      bool                     `json:"enabled"`
	Environment  string                   `json:"environment"`
	Dashboards   []monitoringDashboard    `json:"dashboards"`
}

func (s *Server) ConfigureMonitoring(cfg config.MonitoringConfig) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	response := monitoringResponse{TaskEnabled: cfg.TaskEnabled, Enabled: cfg.Enabled, Dashboards: []monitoringDashboard{}}
	response.Environment = cfg.Environment
	if cfg.Enabled {
		for _, dashboard := range []struct{ id, title, uid string }{
			{"business", "业务监控", "dataflux-overview"},
			{"server", "Server 监控", "dataflux-server-health"},
			{"workers", "工作节点监控", "dataflux-worker-resources"},
		} {
			address, _ := url.Parse(cfg.GrafanaURL)
			address.Path = strings.TrimRight(address.Path, "/") + "/d/" + dashboard.uid
			address.RawPath = ""
			query := url.Values{"var-datasource": {cfg.DatasourceUID}, "from": {"now-6h"}, "to": {"now"}, "refresh": {""}}
			address.RawQuery = query.Encode()
			external := address.String()
			address.Path += "-embed"
			query.Set("theme", "light")
			query.Set("kiosk", "1")
			query.Set("hideLogo", "1")
			address.RawQuery = query.Encode()
			response.Dashboards = append(response.Dashboards, monitoringDashboard{
				ID: dashboard.id, Title: dashboard.title, EmbedURL: address.String(), ExternalURL: external,
			})
		}
	}
	s.history = nil
	if cfg.QueryURL != "" {
		interval := 30 * time.Second
		if cfg.ScrapeIntervalSeconds == 60 {
			interval = time.Minute
		}
		s.history = monitoring.NewClient(cfg.QueryURL, cfg.QueryCluster, interval)
		response.WorkerPanels = monitoring.WorkerPanels
		if cfg.ServerEnabled {
			response.ServerPanels = monitoring.ServerPanels
			if cfg.ProcessMode {
				response.ServerPanels = slices.DeleteFunc(slices.Clone(response.ServerPanels), func(p monitoring.ServerPanel) bool {
					return p.ID == "cpu" || p.ID == "memory" || p.GroupID == "traffic"
				})
				response.ProcessMode = true
				s.history.UseProcessMetrics()
			}
		}
	}
	s.monitoring = response
	return nil
}

// CheckMonitoring verifies the optional history backend independently of server readiness.
func (s *Server) CheckMonitoring(ctx context.Context) error {
	if s.history == nil {
		return nil
	}
	err := s.history.CheckMetricsQL(ctx)
	s.historyProbeFailed.Store(err != nil)
	return err
}

func (s *Server) handleMonitoring(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	response := s.monitoring
	if response.Dashboards == nil {
		response.Dashboards = []monitoringDashboard{}
	}
	writeJSON(w, http.StatusOK, response)
}

// Resolve the preset once per page refresh so all charts and their interface
// directory receive identical absolute bounds, even across a minute boundary.
func (s *Server) handleMonitoringWindow(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	if s.history == nil {
		writeError(w, http.StatusServiceUnavailable, errors.New("历史监控尚未启用"))
		return
	}
	q := r.URL.Query()
	durations := map[string]time.Duration{"1h": time.Hour, "6h": 6 * time.Hour, "24h": 24 * time.Hour, "7d": 7 * 24 * time.Hour}
	span, ok := durations[q.Get("range")]
	if !ok || len(q) != 1 || len(q["range"]) != 1 {
		writeError(w, http.StatusBadRequest, monitoring.ErrInput)
		return
	}
	end := time.Now().Truncate(time.Minute)
	writeJSON(w, http.StatusOK, map[string]int64{"from": end.Add(-span).Unix(), "to": end.Unix()})
}

func (s *Server) handleWorkerHistory(w http.ResponseWriter, r *http.Request) {
	s.serveWorkerMetrics(w, r, false)
}

func (s *Server) handleWorkerInterfaces(w http.ResponseWriter, r *http.Request) {
	s.serveWorkerMetrics(w, r, true)
}

func (s *Server) serveWorkerMetrics(w http.ResponseWriter, r *http.Request, interfaces bool) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	if s.history == nil {
		writeError(w, http.StatusServiceUnavailable, errors.New("历史监控尚未启用"))
		return
	}
	q := r.URL.Query()
	for key, values := range q {
		if key != "from" && key != "to" && (interfaces || (key != "panel" && key != "nic")) {
			writeError(w, http.StatusBadRequest, monitoring.ErrInput)
			return
		}
		if len(values) != 1 {
			writeError(w, http.StatusBadRequest, monitoring.ErrInput)
			return
		}
	}
	from, err1 := strconv.ParseInt(q.Get("from"), 10, 64)
	to, err2 := strconv.ParseInt(q.Get("to"), 10, 64)
	if err1 != nil || err2 != nil {
		writeError(w, http.StatusBadRequest, monitoring.ErrInput)
		return
	}
	var result any
	var err error
	if interfaces {
		result, err = s.history.WorkerInterfaces(r.Context(), r.PathValue("id"), from, to)
	} else {
		result, err = s.history.WorkerHistory(r.Context(), r.PathValue("id"), q.Get("panel"), q.Get("nic"), from, to)
	}
	s.writeMonitoringResult(w, r, result, err, !interfaces)
}

func (s *Server) writeMonitoringResult(w http.ResponseWriter, r *http.Request, result any, err error, verified bool) {
	if r.Context().Err() != nil {
		return
	}
	switch {
	case err == nil:
		if verified {
			s.historyProbeFailed.Store(false)
		}
		writeJSON(w, http.StatusOK, result)
	case errors.Is(err, monitoring.ErrInput):
		writeError(w, http.StatusBadRequest, err)
	case errors.Is(err, monitoring.ErrChooseInterface):
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"code": "choose_worker_interface", "error": err.Error()})
	case errors.Is(err, monitoring.ErrBusy):
		w.Header().Set("Retry-After", monitoring.RetryAfter(err))
		writeError(w, http.StatusTooManyRequests, err)
	case s.historyProbeFailed.Load():
		writeJSON(w, http.StatusBadGateway, map[string]string{"code": "monitoring_probe_failed", "error": "时序查询失败，Server 启动时的 VictoriaMetrics 查询检查也未通过"})
	default:
		writeError(w, http.StatusBadGateway, errors.New("时序数据暂不可用"))
	}
}

func (s *Server) handleServerMetrics(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	if s.history == nil || len(s.monitoring.ServerPanels) == 0 {
		writeError(w, http.StatusServiceUnavailable, errors.New("服务监控尚未启用"))
		return
	}
	view := r.PathValue("view")
	q := r.URL.Query()
	allowed := map[string][]string{
		"availability": {},
		"http":         {"from", "to"},
		"routes":       {"from", "to", "route", "request_kind", "sort", "order", "page"},
		"history":      {"from", "to", "panel", "route", "request_kind", "method", "operation"},
		"options":      {"from", "to", "dimension", "database"},
	}
	keys, ok := allowed[view]
	if !ok {
		http.NotFound(w, r)
		return
	}
	for k, v := range q {
		if !slices.Contains(keys, k) || len(v) != 1 || len(v[0]) > 512 {
			writeError(w, http.StatusBadRequest, monitoring.ErrInput)
			return
		}
	}
	var result any
	var err error
	if view == "availability" {
		result, err = s.history.ServerAvailability(r.Context(), time.Now().Unix())
	} else {
		from, e1 := strconv.ParseInt(q.Get("from"), 10, 64)
		to, e2 := strconv.ParseInt(q.Get("to"), 10, 64)
		if e1 != nil || e2 != nil {
			writeError(w, http.StatusBadRequest, monitoring.ErrInput)
			return
		}
		q.Del("from")
		q.Del("to")
		switch view {
		case "http":
			result, err = s.history.ServerHTTP(r.Context(), from, to)
		case "routes":
			page := 1
			if q.Has("page") {
				page, err = strconv.Atoi(q.Get("page"))
			}
			order := q.Get("order")
			if err != nil || (order != "" && order != "asc" && order != "desc") {
				writeError(w, http.StatusBadRequest, monitoring.ErrInput)
				return
			}
			field := q.Get("sort")
			if field == "" {
				field = "p95"
			}
			q.Del("page")
			q.Del("sort")
			q.Del("order")
			result, err = s.history.ServerRoutes(r.Context(), from, to, q, field, order == "asc", page)
		case "options":
			result, err = s.history.ServerOptions(r.Context(), from, to, q.Get("dimension"), q.Get("database"))
		case "history":
			panel := q.Get("panel")
			q.Del("panel")
			result, err = s.history.ServerHistory(r.Context(), panel, q, from, to)
		}
	}
	s.writeMonitoringResult(w, r, result, err, view == "history")
}
