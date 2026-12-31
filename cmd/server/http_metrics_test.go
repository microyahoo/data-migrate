package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/api"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	prommodel "github.com/prometheus/common/model"
)

func TestHTTPMetricsCoverAuthenticationReadinessAndHuma(t *testing.T) {
	for _, test := range []struct {
		name         string
		ready        bool
		authDisabled bool
		path         string
		route        string
		status       int
	}{
		{"unauthenticated", true, false, "/api/tasks/private-task?token=not-a-label", "/api/tasks/{id}", 401},
		{"standby", false, true, "/api/tasks/private-task", "/api/tasks/{id}", 503},
		{"huma", true, true, "/api/tasks", "/api/tasks", 200},
		{"validation", true, true, "/api/tasks?page=invalid", "/api/tasks", 422},
		{"not_found", true, true, "/api/tasks/private-task", "/api/tasks/{id}", 404},
		{"public_metrics_disabled", true, true, "/metrics", "/metrics", 404},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			metadata := store.NewMemory()
			server := api.NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
			mux := server.Routes()
			guard := auth.NewGuard(auth.NewMemorySessions(ctx), nil, 0, false, test.authDisabled)
			handler := server.InstrumentHTTP(mux, primaryOnly(func() bool { return test.ready }, guard.Middleware(mux)))
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, test.path, nil))
			if response.Code != test.status {
				t.Fatalf("status=%d expected=%d body=%s", response.Code, test.status, response.Body.String())
			}
			for scrape := 0; scrape < 2; scrape++ {
				response = httptest.NewRecorder()
				server.MetricsHandler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
				if response.Code != http.StatusOK {
					t.Fatalf("metrics status=%d", response.Code)
				}
				parser := expfmt.NewTextParser(prommodel.LegacyValidation)
				families, err := parser.TextToMetricFamilies(strings.NewReader(response.Body.String()))
				if err != nil {
					t.Fatal(err)
				}
				family := families["dataflux_http_requests_total"]
				if family.GetType() != dto.MetricType_COUNTER || len(family.Metric) != 1 || family.Metric[0].GetCounter().GetValue() != 1 {
					t.Fatalf("missing request or metrics scrape instrumented itself: %v", family)
				}
				labels := map[string]string{}
				for _, label := range family.Metric[0].Label {
					labels[label.GetName()] = label.GetValue()
				}
				if labels["route"] != test.route || labels["method"] != "GET" || labels["status_code"] != strconv.Itoa(test.status) {
					t.Fatalf("wrong labels: %v", labels)
				}
				if families["dataflux_task_query_duration_seconds"] == nil || families["go_goroutines"] == nil {
					t.Fatal("existing collectors disappeared")
				}
			}
		})
	}
}
