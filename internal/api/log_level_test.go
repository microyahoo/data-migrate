package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func adminLogLevelRequest(method, body string) *http.Request {
	request := httptest.NewRequest(method, "/api/admin/log-level", strings.NewReader(body))
	return request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "admin", IsAdmin: true}))
}

func TestLogLevelAdminAPI(t *testing.T) {
	metadata := store.NewMemory()
	server := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	var buffer bytes.Buffer
	t.Cleanup(logging.SetLogger(logging.L()))
	require.NoError(t, logging.Setup(logging.Config{
		Format: logging.FormatJSON, Level: zapcore.InfoLevel, Writer: &buffer,
	}))

	ordinary := httptest.NewRequest(http.MethodPut, "/api/admin/log-level", strings.NewReader(`{"level":"debug"}`))
	ordinary = ordinary.WithContext(auth.WithUser(ordinary.Context(), &auth.User{Username: "ordinary"}))
	recorder := httptest.NewRecorder()
	server.Routes().ServeHTTP(recorder, ordinary)
	require.Equal(t, http.StatusForbidden, recorder.Code, recorder.Body.String())

	recorder = httptest.NewRecorder()
	server.Routes().ServeHTTP(recorder, adminLogLevelRequest(http.MethodGet, ""))
	require.Equal(t, http.StatusOK, recorder.Code)
	var current logLevelView
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &current))
	require.Equal(t, "info", current.Level)

	recorder = httptest.NewRecorder()
	server.Routes().ServeHTTP(recorder, adminLogLevelRequest(http.MethodPut, `{"level":"DEBUG"}`))
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	var changed logLevelChangeView
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &changed))
	require.Equal(t, "info", changed.Previous)
	require.Equal(t, "debug", changed.Level)

	logging.L().Debug("api level probe")
	require.Contains(t, buffer.String(), `"msg":"api level probe"`)

	for _, invalid := range []string{`{"level":"panic"}`, `{"level":"fatal"}`, `{"level":"bogus"}`, `}`, `{"level":""}`} {
		recorder = httptest.NewRecorder()
		server.Routes().ServeHTTP(recorder, adminLogLevelRequest(http.MethodPut, invalid))
		require.Equal(t, http.StatusBadRequest, recorder.Code, "body %q: %s", invalid, recorder.Body.String())
	}
	require.Equal(t, zapcore.DebugLevel, logging.Level())
}

func TestLogLevelAdminAPIRequiresConfiguredLogger(t *testing.T) {
	restore := logging.SetLogger(logging.L())
	defer restore()
	require.False(t, logging.Configured())

	metadata := store.NewMemory()
	server := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	for _, request := range []*http.Request{
		adminLogLevelRequest(http.MethodGet, ""),
		adminLogLevelRequest(http.MethodPut, `{"level":"debug"}`),
	} {
		recorder := httptest.NewRecorder()
		server.Routes().ServeHTTP(recorder, request)
		require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
	}
}
