package agent

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"
)

func TestReleaseMonitorPublishesAndExpires(t *testing.T) {
	first := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/agent/latest/VERSION" {
			t.Errorf("path = %s", r.URL.Path)
		}
		select {
		case <-first:
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		default:
			_, _ = w.Write([]byte("v1.10.0\n"))
			close(first)
		}
	}))
	defer server.Close()
	var m ReleaseMonitor
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go m.Run(ctx, server.URL+"/agent/", time.Hour, zap.NewNop())
	select {
	case <-first:
	case <-time.After(5 * time.Second):
		t.Fatal("no version request")
	}
	deadline := time.Now().Add(5 * time.Second)
	for m.Version() == "" && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if v := m.Version(); v != "v1.10.0" {
		t.Fatalf("available = %q", v)
	}
	m.current.Store(&releaseObservation{"v1.10.0", time.Now().Add(-time.Second)})
	if m.Version() != "" {
		t.Fatal("expired release still visible")
	}
}

func TestFetchReleaseVersionRejectsInvalidResponse(t *testing.T) {
	for _, body := range []string{"../../oops", "a\nb", strings.Repeat(" ", 257) + "v1.0.0"} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(body)) }))
		_, err := fetchReleaseVersion(t.Context(), server.Client(), server.URL)
		server.Close()
		if err == nil {
			t.Fatalf("accepted malformed VERSION: %q", body)
		}
	}
}

func TestReleaseCheckFailuresMetric(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var monitor ReleaseMonitor
	done := make(chan struct{})
	go func() {
		defer close(done)
		monitor.Run(ctx, server.URL, time.Hour, zap.NewNop())
	}()
	deadline := time.Now().Add(5 * time.Second)
	for monitor.failures.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-done
	client := Client{cfg: ClientConfig{ReleaseMonitor: &monitor}}
	rec := httptest.NewRecorder()
	client.MetricsHandler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(rec.Body.String(), "\ndataflux_agent_release_check_failures_total 1\n") {
		t.Fatalf("missing failed release check in metrics: %s", rec.Body.String())
	}
}
