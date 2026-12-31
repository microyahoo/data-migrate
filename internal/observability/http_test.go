package observability

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func gatherHTTPMetric(t *testing.T, metrics *HTTPMetrics, name string, labels map[string]string) *dto.Metric {
	t.Helper()
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(metrics)
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			actual := make(map[string]string)
			for _, label := range metric.GetLabel() {
				actual[label.GetName()] = label.GetValue()
			}
			if reflect.DeepEqual(actual, labels) {
				return metric
			}
		}
	}
	t.Fatalf("metric %s with labels %v not found", name, labels)
	return nil
}

func requireHTTPObservation(t *testing.T, metrics *HTTPMetrics, method, route, kind, status string, count uint64) {
	t.Helper()
	labels := map[string]string{"method": method, "route": route, "request_kind": kind, "status_code": status}
	counter := gatherHTTPMetric(t, metrics, "dataflux_http_requests_total", labels)
	if counter.GetCounter().GetValue() != float64(count) {
		t.Fatalf("unexpected counter: %v", counter)
	}
	histogram := gatherHTTPMetric(t, metrics, "dataflux_http_request_duration_seconds", labels).GetHistogram()
	if histogram.GetSampleCount() != count || histogram.GetSampleSum() <= 0 {
		t.Fatalf("unexpected histogram: %v", histogram)
	}
	delete(labels, "status_code")
	if value := gatherHTTPMetric(t, metrics, "dataflux_http_requests_in_flight", labels).GetGauge().GetValue(); value != 0 {
		t.Fatalf("in-flight leaked: %g", value)
	}
}

func TestHTTPMetricsBoundedRoutesAndMethods(t *testing.T) {
	metrics := NewHTTPMetrics()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/tasks/{id}", func(writer http.ResponseWriter, request *http.Request) {
		if request.PathValue("id") == "" {
			t.Error("path parameter lost")
		}
		_, _ = io.WriteString(writer, "ok")
	})
	mux.HandleFunc("GET /api/tree/{id}/", func(writer http.ResponseWriter, request *http.Request) {})
	mux.HandleFunc("/static/", func(writer http.ResponseWriter, request *http.Request) {})
	mux.HandleFunc("/", http.NotFound)
	handler := metrics.Wrap(mux, mux)
	for index := 0; index < 100; index++ {
		for _, path := range []string{
			fmt.Sprintf("/api/tasks/task-%d?token=secret-%d", index, index),
			fmt.Sprintf("/api/missing-%d", index),
			fmt.Sprintf("/static/asset-%d.js", index),
			fmt.Sprintf("/api/tree/task-%d", index),
			fmt.Sprintf("/api//tasks/task-%d", index),
		} {
			handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
		}
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(fmt.Sprintf("CUSTOM%d", index), "/missing", nil))
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodConnect, fmt.Sprintf("/api/tree/task-%d", index), nil))
	}
	requireHTTPObservation(t, metrics, "GET", "/api/tasks/{id}", "api", "200", 100)
	requireHTTPObservation(t, metrics, "GET", "/api/tasks/{id}", "api", "301", 100)
	requireHTTPObservation(t, metrics, "GET", "/api/tree/{id}/", "api", "301", 100)
	requireHTTPObservation(t, metrics, "GET", "__unmatched__", "api", "404", 100)
	requireHTTPObservation(t, metrics, "OTHER", "__unmatched__", "other", "404", 100)
	registry := prometheus.NewRegistry()
	registry.MustRegister(metrics)
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if len(family.Metric) > 7 {
			t.Fatalf("unbounded cardinality: %s = %d", family.GetName(), len(family.Metric))
		}
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				if strings.Contains(label.GetValue(), "task-") || strings.Contains(label.GetValue(), "secret-") {
					t.Fatalf("identity leaked into labels: %v", label)
				}
			}
		}
	}
}

func TestHTTPMetricsResponseStatusAndPanics(t *testing.T) {
	for _, test := range []struct {
		name   string
		status string
		panic  bool
		handle http.HandlerFunc
	}{
		{"empty", "200", false, func(http.ResponseWriter, *http.Request) {}},
		{"implicit", "200", false, func(writer http.ResponseWriter, _ *http.Request) { _, _ = writer.Write([]byte("ok")) }},
		{"explicit", "201", false, func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(201); writer.WriteHeader(500) }},
		{"informational", "201", false, func(writer http.ResponseWriter, _ *http.Request) {
			writer.WriteHeader(103)
			writer.WriteHeader(100)
			writer.WriteHeader(201)
		}},
		{"flush", "200", false, func(writer http.ResponseWriter, _ *http.Request) {
			writer.(http.Flusher).Flush()
			writer.WriteHeader(500)
		}},
		{"controller_flush", "200", false, func(writer http.ResponseWriter, _ *http.Request) {
			_ = http.NewResponseController(writer).Flush()
			writer.WriteHeader(500)
		}},
		{"copy", "200", false, func(writer http.ResponseWriter, _ *http.Request) {
			_, _ = io.Copy(writer, struct{ io.Reader }{strings.NewReader("body")})
		}},
		{"panic", "aborted", true, func(http.ResponseWriter, *http.Request) { panic("test panic") }},
		{"panic_after_write", "aborted", true, func(writer http.ResponseWriter, _ *http.Request) {
			_, _ = writer.Write([]byte("partial"))
			panic(http.ErrAbortHandler)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			metrics := NewHTTPMetrics()
			mux := http.NewServeMux()
			mux.HandleFunc("GET /api/test", test.handle)
			var recovered any
			func() {
				defer func() { recovered = recover() }()
				metrics.Wrap(mux, mux).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/test", nil))
			}()
			if (recovered != nil) != test.panic {
				t.Fatalf("panic behavior changed: %v", recovered)
			}
			requireHTTPObservation(t, metrics, "GET", "/api/test", "api", test.status, 1)
		})
	}
}

func TestHTTPRequestKinds(t *testing.T) {
	for _, test := range []struct{ route, path, kind string }{
		{"/api/events", "/api/events", "stream"},
		{"/api/events", "/api/events?probe=1", "probe"},
		{"/api/tasks/{id}/paths-file", "/api/tasks/id/paths-file", "transfer"},
		{"/api/tasks/{id}/insight/export.csv", "/api/tasks/id/insight/export.csv", "transfer"},
		{"/readyz", "/readyz", "probe"},
		{"/static/", "/static/file.js", "static"},
		{"/api/tasks", "/api/tasks", "api"},
		{"/", "/", "other"},
	} {
		if actual := httpRequestKind(test.route, httptest.NewRequest(http.MethodGet, test.path, nil)); actual != test.kind {
			t.Errorf("%s: kind=%s want=%s", test.path, actual, test.kind)
		}
	}
}

func TestHTTPMetricsConcurrentStreaming(t *testing.T) {
	metrics := NewHTTPMetrics()
	mux := http.NewServeMux()
	const requests = 16
	entered := make(chan struct{}, requests)
	release := make(chan struct{})
	mux.HandleFunc("GET /api/events", func(writer http.ResponseWriter, request *http.Request) {
		_, _ = io.WriteString(writer, "data: ready\n\n")
		writer.(http.Flusher).Flush()
		entered <- struct{}{}
		<-release
	})
	handler := metrics.Wrap(mux, mux)
	var waiting sync.WaitGroup
	for index := 0; index < requests; index++ {
		waiting.Add(1)
		go func() {
			defer waiting.Done()
			handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/events", nil))
		}()
	}
	for index := 0; index < requests; index++ {
		<-entered
	}
	labels := map[string]string{"method": "GET", "route": "/api/events", "request_kind": "stream"}
	active := gatherHTTPMetric(t, metrics, "dataflux_http_requests_in_flight", labels).GetGauge().GetValue()
	close(release)
	waiting.Wait()
	if active != requests {
		t.Fatalf("active=%g", active)
	}
	requireHTTPObservation(t, metrics, "GET", "/api/events", "stream", "200", requests)
}

func TestHTTPMetricsLiveSSE(t *testing.T) {
	metrics := NewHTTPMetrics()
	mux := http.NewServeMux()
	done := make(chan struct{})
	mux.HandleFunc("GET /api/events", func(writer http.ResponseWriter, request *http.Request) {
		defer close(done)
		writer.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(writer, "data: ready\n\n")
		writer.(http.Flusher).Flush()
		<-request.Context().Done()
	})
	server := httptest.NewServer(metrics.Wrap(mux, mux))
	t.Cleanup(server.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/api/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	line, err := bufio.NewReader(response.Body).ReadString('\n')
	if err != nil || line != "data: ready\n" {
		t.Fatalf("SSE failed: %q %v", line, err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not stop")
	}
}

type minimalHTTPWriter struct{ header http.Header }

func (writer *minimalHTTPWriter) Header() http.Header            { return writer.header }
func (writer *minimalHTTPWriter) Write(data []byte) (int, error) { return len(data), nil }
func (writer *minimalHTTPWriter) WriteHeader(int)                {}

type capableHTTPWriter struct {
	*minimalHTTPWriter
	flushed, hijacked, pushed, copied, deadline bool
}

func (writer *capableHTTPWriter) Flush() { writer.flushed = true }
func (writer *capableHTTPWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	writer.hijacked = true
	return nil, nil, nil
}
func (writer *capableHTTPWriter) Push(string, *http.PushOptions) error {
	writer.pushed = true
	return nil
}
func (writer *capableHTTPWriter) ReadFrom(reader io.Reader) (int64, error) {
	writer.copied = true
	return io.Copy(io.Discard, reader)
}
func (writer *capableHTTPWriter) SetWriteDeadline(time.Time) error {
	writer.deadline = true
	return nil
}

func TestHTTPResponseWriterCapabilities(t *testing.T) {
	minimal := (&httpResponseObservation{ResponseWriter: &minimalHTTPWriter{header: make(http.Header)}}).wrap()
	if _, ok := minimal.(http.Flusher); ok {
		t.Fatal("invented Flusher")
	}
	if _, ok := minimal.(http.Hijacker); ok {
		t.Fatal("invented Hijacker")
	}
	if _, ok := minimal.(http.Pusher); ok {
		t.Fatal("invented Pusher")
	}
	if err := http.NewResponseController(minimal).Flush(); !errors.Is(err, http.ErrNotSupported) {
		t.Fatalf("unexpected flush: %v", err)
	}
	original := &capableHTTPWriter{minimalHTTPWriter: &minimalHTTPWriter{header: make(http.Header)}}
	observation := &httpResponseObservation{ResponseWriter: original}
	wrapped := observation.wrap()
	wrapped.(http.Flusher).Flush()
	_, _, _ = wrapped.(http.Hijacker).Hijack()
	_ = wrapped.(http.Pusher).Push("/static/test.js", nil)
	_, _ = wrapped.(io.ReaderFrom).ReadFrom(strings.NewReader("body"))
	_ = http.NewResponseController(wrapped).SetWriteDeadline(time.Now())
	if !original.flushed || !original.hijacked || !original.pushed || !original.copied || !original.deadline || !observation.hijacked {
		t.Fatalf("capability lost: %+v", original)
	}
}

func BenchmarkHTTPMetrics(b *testing.B) {
	for _, enabled := range []bool{false, true} {
		b.Run(fmt.Sprintf("enabled=%t", enabled), func(b *testing.B) {
			mux := http.NewServeMux()
			mux.HandleFunc("GET /api/tasks/{id}", func(writer http.ResponseWriter, request *http.Request) { writer.WriteHeader(http.StatusNoContent) })
			var handler http.Handler = mux
			if enabled {
				handler = NewHTTPMetrics().Wrap(mux, mux)
			}
			b.ReportAllocs()
			b.RunParallel(func(worker *testing.PB) {
				request := httptest.NewRequest(http.MethodGet, "/api/tasks/task-1", nil)
				writer := &minimalHTTPWriter{header: make(http.Header)}
				for worker.Next() {
					handler.ServeHTTP(writer, request)
				}
			})
		})
	}
}
