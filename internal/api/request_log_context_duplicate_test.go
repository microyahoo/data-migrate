package api

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/observability"
	"github.com/microyahoo/dataflux/internal/store"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// serveRequestScoped runs handler under the production observability
// middleware, so the request context carries task_id via
// logging.WithLogContext. Every entry the handler writes through
// logging.FromContext therefore already has task_id attached; an explicit
// task_id field would emit the key twice in the JSON payload. ContextMap
// collapses duplicate keys, so the test inspects the encoder output directly.
// The returned log text is everything written during the request.
func serveRequestScoped(t *testing.T, server *Server, route, target string, handler http.HandlerFunc, body *bytes.Buffer, user *auth.User) (*httptest.ResponseRecorder, string) {
	t.Helper()
	var captured bytes.Buffer
	logger := zap.New(zapcore.NewCore(
		zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()),
		zapcore.AddSync(&captured),
		zapcore.DebugLevel,
	))
	restore := logging.SetLogger(logger)
	t.Cleanup(restore)
	// The handler logs through the Server's injected logger; point it at the
	// same observer so its entries land in captured.
	server.lg = logger

	var request *http.Request
	if body != nil {
		request = httptest.NewRequest(http.MethodPost, target, body)
		request.Header.Set("Content-Type", "multipart/form-data; boundary=b")
	} else {
		request = httptest.NewRequest(http.MethodPost, target, nil)
	}
	request = request.WithContext(auth.WithUser(request.Context(), user))
	mux := http.NewServeMux()
	mux.HandleFunc(route, handler)
	response := httptest.NewRecorder()
	observability.NewHTTPMetrics().Wrap(mux, mux).ServeHTTP(response, request)
	return response, captured.String()
}

func TestUploadPathsReadFormFailureLogsTaskIDOnce(t *testing.T) {
	memory := store.NewMemory()
	require.NoError(t, memory.CreateTask(&model.Task{ID: "task-1", Owner: "alice", Status: model.TaskStatusImporting, ManifestMode: true}))
	server := &Server{Store: memory}

	// A corrupted multipart part header (no blank line before the next
	// boundary) makes MultipartReader.NextPart fail, which is the
	// "upload paths: read form failed" branch.
	body := bytes.NewBufferString("--b\r\nContent-Disposition: form-data; name=\"list_type\"\r\nfile_list\r\n--b--\r\n")
	response, logs := serveRequestScoped(t, server, "POST /api/tasks/{id}/paths-file", "/api/tasks/task-1/paths-file",
		server.handleUploadPathsFile, body, &auth.User{Username: "alice", IsAdmin: true})
	require.Equal(t, http.StatusBadRequest, response.Code, response.Body.String())
	require.Contains(t, logs, "upload paths: read form failed", logs)
	require.Equal(t, 1, bytes.Count([]byte(logs), []byte(`"task_id"`)), "task_id must be emitted exactly once, got:\n%s", logs)
	require.Contains(t, logs, `"task_id":"task-1"`, logs)
}
