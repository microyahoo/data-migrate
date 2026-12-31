package api

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestReadyzTracksLeadership(t *testing.T) {
	ready := false
	server := &Server{Ready: func() bool { return ready }}

	recorder := httptest.NewRecorder()
	server.handleReadyz(recorder, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("standby readyz status = %d, want 503", recorder.Code)
	}

	ready = true
	recorder = httptest.NewRecorder()
	server.handleReadyz(recorder, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("primary readyz status = %d, want 200", recorder.Code)
	}
}
