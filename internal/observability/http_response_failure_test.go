package observability

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

type failingHTTPWriter struct {
	header http.Header
	status int
	err    error
}

func (writer *failingHTTPWriter) Header() http.Header { return writer.header }
func (writer *failingHTTPWriter) WriteHeader(status int) {
	if writer.status == 0 {
		writer.status = status
	}
}
func (writer *failingHTTPWriter) Write([]byte) (int, error) { return 2, writer.err }

type failingReadFromWriter struct {
	*failingHTTPWriter
	copies int
}

func (writer *failingReadFromWriter) ReadFrom(io.Reader) (int64, error) {
	writer.copies++
	return 2, writer.err
}

type failingFlushWriter struct{ *failingHTTPWriter }

func (writer *failingFlushWriter) Flush()            {}
func (writer *failingFlushWriter) FlushError() error { return writer.err }

func TestHTTPResponseFailuresAreLoggedOnce(t *testing.T) {
	for _, testCase := range []struct {
		name  string
		stage string
	}{
		{name: "write", stage: "response_write"},
		{name: "short_write", stage: "response_write"},
		{name: "native_copy", stage: "response_copy"},
		{name: "fallback_copy", stage: "response_copy"},
		{name: "source_error", stage: "response_copy"},
		{name: "flush", stage: "response_flush"},
		{name: "void_flush", stage: "response_flush"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			core, observed := observer.New(zapcore.DebugLevel)
			metrics := NewHTTPMetrics()
			metrics.logger = zap.New(core)
			failure := fmt.Errorf("private-transport-error: %w", io.ErrUnexpectedEOF)
			base := &failingHTTPWriter{header: make(http.Header), err: failure}
			var underlying http.ResponseWriter = base
			if testCase.name == "native_copy" {
				underlying = &failingReadFromWriter{failingHTTPWriter: base}
			}
			if testCase.name == "flush" || testCase.name == "void_flush" {
				underlying = &failingFlushWriter{base}
			}
			if testCase.name == "short_write" {
				base.err = nil
				failure = io.ErrShortWrite
			}
			mux := http.NewServeMux()
			mux.HandleFunc("GET /api/tasks/{id}", func(writer http.ResponseWriter, request *http.Request) {
				for attempt := 0; attempt < 2; attempt++ {
					switch testCase.name {
					case "native_copy", "fallback_copy":
						written, err := writer.(io.ReaderFrom).ReadFrom(strings.NewReader("private-body"))
						require.Equal(t, int64(2), written)
						require.ErrorIs(t, err, failure)
					case "source_error":
						written, err := writer.(io.ReaderFrom).ReadFrom(iotest.ErrReader(failure))
						require.Zero(t, written)
						require.ErrorIs(t, err, failure)
					case "flush":
						require.ErrorIs(t, http.NewResponseController(writer).Flush(), failure)
					case "void_flush":
						writer.(http.Flusher).Flush()
					default:
						written, err := writer.Write([]byte("private-body"))
						require.Equal(t, 2, written)
						require.ErrorIs(t, err, failure)
						RecordResponseEncodingError(errorResponseWrapper{writer}, err)
					}
				}
			})
			metrics.Wrap(mux, mux).ServeHTTP(underlying, httptest.NewRequest(http.MethodGet, "/api/tasks/task-1?token=private-token", nil))
			if native, ok := underlying.(*failingReadFromWriter); ok {
				require.Equal(t, 2, native.copies)
			}
			require.Equal(t, http.StatusOK, base.status)
			entries := observed.All()
			require.Len(t, entries, 1)
			require.Equal(t, "http request failed", entries[0].Message)
			require.Equal(t, zapcore.ErrorLevel, entries[0].Level)
			fields := entries[0].ContextMap()
			require.Equal(t, "200", fields["status"])
			require.Equal(t, "task-1", fields["task_id"])
			require.Equal(t, base.Header().Get("X-Request-ID"), fields["request_id"])
			require.Equal(t, true, fields["response_failed"])
			require.Equal(t, testCase.stage, fields["stage"])
			require.Contains(t, fields, "error_type")
			require.Contains(t, fields, "duration_ms")
			require.NotContains(t, fmt.Sprint(fields), "private")
			requireHTTPObservation(t, metrics, "GET", "/api/tasks/{id}", "api", "200", 1)
			category := "connection"
			if testCase.name == "short_write" {
				category = "other"
			}
			counter := gatherHTTPMetric(t, metrics, "dataflux_http_response_errors_total", map[string]string{"method": "GET", "route": "/api/tasks/{id}", "request_kind": "api", "stage": testCase.stage, "error_type": category})
			require.Equal(t, float64(1), counter.GetCounter().GetValue())
		})
	}
}

func TestHTTPEncodingFailureLogsAndMetrics(t *testing.T) {
	core, observed := observer.New(zapcore.DebugLevel)
	metrics := NewHTTPMetrics()
	metrics.logger = zap.New(core)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/test", func(writer http.ResponseWriter, request *http.Request) {
		writer.WriteHeader(http.StatusOK)
		err := json.NewEncoder(writer).Encode(make(chan string))
		require.Error(t, err)
		RecordResponseEncodingError(errorResponseWrapper{writer}, err)
	})
	response := httptest.NewRecorder()
	metrics.Wrap(mux, mux).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/test?token=private-token", nil))
	require.Equal(t, http.StatusOK, response.Code)
	require.Empty(t, response.Body.String())
	entries := observed.All()
	require.Len(t, entries, 1)
	require.Equal(t, "http request failed", entries[0].Message)
	fields := entries[0].ContextMap()
	require.Equal(t, true, fields["response_failed"])
	require.Equal(t, "response_encode", fields["stage"])
	require.Equal(t, "*json.UnsupportedTypeError", fields["error_kind"])
	require.NotContains(t, fmt.Sprint(fields), "private")
	counter := gatherHTTPMetric(t, metrics, "dataflux_http_response_errors_total", map[string]string{"method": "GET", "route": "/api/test", "request_kind": "api", "stage": "response_encode", "error_type": "other"})
	require.Equal(t, float64(1), counter.GetCounter().GetValue())
}

func TestHTTPResponseFailureNotSuppressedByExpectedStatus(t *testing.T) {
	for _, path := range []string{"/healthz", "/readyz", "/api/test"} {
		t.Run(path, func(t *testing.T) {
			core, observed := observer.New(zapcore.DebugLevel)
			metrics := NewHTTPMetrics()
			metrics.logger = zap.New(core)
			mux := http.NewServeMux()
			mux.HandleFunc("GET "+path, func(writer http.ResponseWriter, request *http.Request) {
				MarkExpectedHTTPError(request.Context())
				writer.WriteHeader(http.StatusServiceUnavailable)
				_, _ = writer.Write([]byte("private-body"))
			})
			writer := &failingHTTPWriter{header: make(http.Header), err: io.ErrUnexpectedEOF}
			metrics.Wrap(mux, mux).ServeHTTP(writer, httptest.NewRequest(http.MethodGet, path, nil))
			require.Equal(t, http.StatusServiceUnavailable, writer.status)
			entries := observed.All()
			require.Len(t, entries, 1)
			fields := entries[0].ContextMap()
			require.Equal(t, true, fields["response_failed"])
			require.NotContains(t, fmt.Sprint(fields), "private")
		})
	}
}
