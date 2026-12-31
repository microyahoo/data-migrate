package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
)

func TestVersionRoute(t *testing.T) {
	for _, version := range []string{" v1.2.3 ", ""} {
		ctx, cancel := context.WithCancel(context.Background())
		guard := auth.NewGuard(auth.NewMemorySessions(ctx), nil, 0, false, false)
		mux := http.NewServeMux()
		registerVersionRoute(mux, version)
		handler := primaryOnly(func() bool { return true }, guard.Middleware(mux))
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/version", nil))
		cancel()
		want := "v1.2.3"
		if version == "" {
			want = "dev"
		}
		var body map[string]string
		if response.Code != 200 || json.Unmarshal(response.Body.Bytes(), &body) != nil || len(body) != 1 || body["version"] != want || response.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("response=%d %s", response.Code, response.Body.String())
		}
		post := httptest.NewRecorder()
		handler.ServeHTTP(post, httptest.NewRequest(http.MethodPost, "/api/version", nil))
		if post.Code != http.StatusMethodNotAllowed {
			t.Fatalf("POST status=%d", post.Code)
		}
		standby := httptest.NewRecorder()
		primaryOnly(func() bool { return false }, handler).ServeHTTP(standby, httptest.NewRequest(http.MethodGet, "/api/version", nil))
		if standby.Code != http.StatusServiceUnavailable {
			t.Fatalf("standby status=%d", standby.Code)
		}
	}
}
