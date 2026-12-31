package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"

	"github.com/microyahoo/dataflux/internal/logging"
)

func TestAdminLogLevelAdjustsProcessLogger(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	executor, err := NewExecutor(ctx, openExecutorState(t), &fakeRclone{}, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
	})
	require.NoError(t, err)
	admin, err := NewAdminServer("127.0.0.1:9081", executor)
	require.NoError(t, err)

	var buffer bytes.Buffer
	t.Cleanup(logging.SetLogger(logging.L()))
	require.NoError(t, logging.Setup(logging.Config{
		Format: logging.FormatJSON, Level: zapcore.InfoLevel, Writer: &buffer,
	}))

	recorder := httptest.NewRecorder()
	admin.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/log-level", nil))
	require.Equal(t, http.StatusOK, recorder.Code)
	var current map[string]string
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &current))
	require.Equal(t, "info", current["level"])

	recorder = httptest.NewRecorder()
	admin.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodPut, "/log-level", strings.NewReader(`{"level":"debug"}`)))
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	var changed map[string]string
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &changed))
	require.Equal(t, "info", changed["previous"])
	require.Equal(t, "debug", changed["level"])

	logging.L().Debug("agent level probe")
	require.Contains(t, buffer.String(), `"msg":"agent level probe"`)

	recorder = httptest.NewRecorder()
	admin.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodPut, "/log-level", strings.NewReader(`{"level":"panic"}`)))
	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	require.Equal(t, zapcore.DebugLevel, logging.Level())
}
