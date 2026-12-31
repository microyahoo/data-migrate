package api

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMetricsEndpointIsSeparateFromBusinessRoutes(t *testing.T) {
	server, _ := newDeviceMetricServer(t)
	server.Ready = func() bool { return false }
	businessMux := server.Routes()
	businessMux.HandleFunc("/", func(writer http.ResponseWriter, request *http.Request) {
		_, _ = io.WriteString(writer, "frontend")
	})
	businessHTTP := httptest.NewServer(businessMux)
	defer businessHTTP.Close()
	metricsHTTP := httptest.NewServer(server.MetricsHandler())
	defer metricsHTTP.Close()

	for _, test := range []struct {
		name, address, method, path string
		status                      int
		metrics                     bool
	}{
		{"standby metrics", metricsHTTP.URL, http.MethodGet, "/metrics", http.StatusOK, true},
		{"metrics query", metricsHTTP.URL, http.MethodGet, "/metrics?test=1", http.StatusOK, true},
		{"metrics post", metricsHTTP.URL, http.MethodPost, "/metrics", http.StatusMethodNotAllowed, false},
		{"metrics api", metricsHTTP.URL, http.MethodGet, "/api/tasks", http.StatusNotFound, false},
		{"metrics root", metricsHTTP.URL, http.MethodGet, "/", http.StatusNotFound, false},
		{"metrics ready", metricsHTTP.URL, http.MethodGet, "/readyz", http.StatusNotFound, false},
		{"business metrics", businessHTTP.URL, http.MethodGet, "/metrics", http.StatusNotFound, false},
		{"business metrics suffix", businessHTTP.URL, http.MethodGet, "/metrics/", http.StatusNotFound, false},
		{"business metrics child", businessHTTP.URL, http.MethodGet, "/metrics/anything", http.StatusNotFound, false},
		{"business metrics post", businessHTTP.URL, http.MethodPost, "/metrics", http.StatusNotFound, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			request, err := http.NewRequest(test.method, test.address+test.path, nil)
			if err != nil {
				t.Fatal(err)
			}
			response, err := http.DefaultClient.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			if err != nil {
				t.Fatal(err)
			}
			if response.StatusCode != test.status {
				t.Fatalf("status=%d want=%d body=%s", response.StatusCode, test.status, body)
			}
			if strings.Contains(string(body), "go_goroutines") != test.metrics {
				t.Fatalf("unexpected metrics exposure: %s", body)
			}
		})
	}
}
