package observability

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/microyahoo/dataflux/internal/logging"
)

func TestErrorFieldsExposeCategoryNotMessage(t *testing.T) {
	failure := logging.WithErrorStage("database.connection",
		&pgconn.PgError{Code: "08006", Message: "private-error", Detail: "private-detail"})
	values := make(map[string]string)
	for _, field := range errorFields(describeError(failure)) {
		values[field.Key] = field.String
	}
	require.Equal(t, "database.connection", values["stage"])
	require.Equal(t, "connection", values["error_type"])
	require.Equal(t, "08006", values["sqlstate"])
	require.Equal(t, "*pgconn.PgError", values["error_kind"])
	require.NotContains(t, fmt.Sprint(values), "private")
}

func TestErrorStagePreservesCause(t *testing.T) {
	cause := &pgconn.PgError{Code: "55P03", Message: "private-database-error"}
	err := logging.WithErrorStage("business_snapshot", fmt.Errorf("private-wrapper: %w", logging.WithErrorStage("queues", cause)))
	require.ErrorIs(t, err, cause)
	require.Equal(t, errorDescription{stage: "queues", category: "lock_unavailable", code: "55P03", kind: "*pgconn.PgError"}, describeError(err))
	require.Nil(t, logging.WithErrorStage("unused", nil))
}

func TestFailureLogStateRateLimitAndRecovery(t *testing.T) {
	var state failureLogState
	now := time.Unix(1_000_000, 0)
	failure := logging.WithErrorStage("queues", context.DeadlineExceeded)
	require.False(t, state.record(now, nil).write)
	require.True(t, state.record(now, failure).write)
	require.False(t, state.record(now.Add(time.Second), failure).write)
	repeated := state.record(now.Add(time.Minute), failure)
	require.True(t, repeated.write)
	require.Equal(t, uint64(1), repeated.suppressed)
	changed := state.record(now.Add(time.Minute+time.Second), logging.WithErrorStage("results", context.DeadlineExceeded))
	require.True(t, changed.write)
	require.Equal(t, "results", changed.details.stage)
	require.False(t, state.record(now.Add(time.Minute+2*time.Second), logging.WithErrorStage("results", context.DeadlineExceeded)).write)
	recovered := state.record(now.Add(time.Minute+3*time.Second), nil)
	require.True(t, recovered.write)
	require.True(t, recovered.recovered)
	require.Equal(t, uint64(1), recovered.suppressed)
	require.False(t, state.record(now.Add(2*time.Minute), nil).write)
	require.True(t, state.record(now.Add(2*time.Minute), failure).write)

	core, observed := observer.New(zapcore.DebugLevel)
	logger := zap.New(core)
	state.record(now.Add(3*time.Minute), errors.New("private-error-with-password")).log(logger, "worker", time.Second)
	recovered.log(logger, "worker", time.Millisecond)

	entries := observed.All()
	require.Len(t, entries, 2)
	failed, recoveredEntry := entries[0], entries[1]
	require.Equal(t, "collection failed", failed.Message)
	require.Equal(t, zapcore.ErrorLevel, failed.Level)
	failedFields := failed.ContextMap()
	require.Equal(t, "worker", failedFields["collector"])
	require.InDelta(t, 1000.0, failedFields["duration_ms"], 0.5)
	require.Contains(t, failedFields, "stage")
	require.Contains(t, failedFields, "error_type")
	require.Contains(t, failedFields, "sqlstate")
	require.Contains(t, failedFields, "error_kind")
	require.Contains(t, failedFields, "suppressed")
	require.NotContains(t, fmt.Sprint(failedFields), "private")

	require.Equal(t, "collection recovered", recoveredEntry.Message)
	require.Equal(t, zapcore.InfoLevel, recoveredEntry.Level)
	recoveredFields := recoveredEntry.ContextMap()
	require.Equal(t, "worker", recoveredFields["collector"])
	require.InDelta(t, 1.0, recoveredFields["duration_ms"], 0.5)
	require.Equal(t, uint64(1), recoveredFields["suppressed"])
}

type errorResponseWrapper struct{ http.ResponseWriter }

func (writer errorResponseWrapper) Unwrap() http.ResponseWriter { return writer.ResponseWriter }

func TestHTTPFailureLogsCorrelateWithDatabase(t *testing.T) {
	httpCore, httpObserved := observer.New(zapcore.DebugLevel)
	metrics := NewHTTPMetrics()
	metrics.logger = zap.New(httpCore)
	database, databaseObserved := databaseLogCapture()
	tracer := database.PostgresTracer("business")
	failure := &pgconn.PgError{Code: "08006", Message: "private-error", Detail: "private-detail"}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/tasks/{id}", func(writer http.ResponseWriter, request *http.Request) {
		fields := logging.LogContextFrom(request.Context())
		require.Equal(t, request.PathValue("id"), fields.TaskID)
		ctx := tracer.TraceQueryStart(request.Context(), nil, pgx.TraceQueryStartData{SQL: "SELECT 'private-literal'", Args: []any{"private-argument"}})
		tracer.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: failure})
		RecordResponseError(errorResponseWrapper{writer}, errors.New("private-response"))
		writer.WriteHeader(http.StatusInternalServerError)
		_, _ = writer.Write([]byte(`{"error":"unchanged"}`))
	})
	handler := metrics.Wrap(mux, mux)
	var previousID string
	for _, taskID := range []string{"task_1", "task_2"} {
		httpObserved.TakeAll()
		databaseObserved.TakeAll()
		request := httptest.NewRequest(http.MethodGet, "/api/tasks/"+taskID+"?share=private-query", strings.NewReader("private-body"))
		request.Header.Set("X-Request-ID", "private-client-id")
		request.Header.Set("Authorization", "Bearer private-token")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		requestID := response.Header().Get("X-Request-ID")
		_, err := uuid.Parse(requestID)
		require.NoError(t, err)
		require.NotEqual(t, previousID, requestID)
		previousID = requestID
		require.Equal(t, http.StatusInternalServerError, response.Code)
		require.Equal(t, `{"error":"unchanged"}`, response.Body.String())

		httpEntries := httpObserved.All()
		require.Len(t, httpEntries, 1)
		require.Equal(t, "http request failed", httpEntries[0].Message)
		httpFields := httpEntries[0].ContextMap()
		require.Equal(t, requestID, httpFields["request_id"])
		require.Equal(t, taskID, httpFields["task_id"])
		require.Equal(t, "/api/tasks/{id}", httpFields["route"])
		require.Equal(t, "database.select", httpFields["stage"])
		require.Equal(t, "connection", httpFields["error_type"])
		require.Equal(t, "08006", httpFields["sqlstate"])
		require.Equal(t, "*pgconn.PgError", httpFields["error_kind"])
		require.NotContains(t, fmt.Sprint(httpFields), "private")

		databaseEntries := databaseObserved.All()
		require.NotEmpty(t, databaseEntries)
		databaseFields := databaseEntries[len(databaseEntries)-1].ContextMap()
		require.Equal(t, requestID, databaseFields["request_id"])
		require.Equal(t, taskID, databaseFields["task_id"])
		require.Equal(t, "connection", databaseFields["error_type"])
		require.Equal(t, "08006", databaseFields["sqlstate"])
		require.Equal(t, "*pgconn.PgError", databaseFields["error_kind"])
		require.NotContains(t, fmt.Sprint(databaseFields), "private")
	}
}

func TestHTTPFailureLoggingBoundaries(t *testing.T) {
	for _, testCase := range []struct {
		name     string
		path     string
		status   int
		expected bool
		wantLog  bool
	}{
		{name: "success", path: "/api/test", status: 200},
		{name: "client_error", path: "/api/test", status: 400},
		{name: "health_probe", path: "/healthz", status: 503},
		{name: "readiness_probe", path: "/readyz", status: 503},
		{name: "standby", path: "/api/test", status: 503, expected: true},
		{name: "unknown_cause", path: "/api/test", status: 502, wantLog: true},
		{name: "shard", path: "/api/shards/{id}/progress", status: 500, wantLog: true},
		{name: "insight", path: "/api/insight/tasks/{id}", status: 500, wantLog: true},
		{name: "manifest_admin", path: "/api/admin/diff-manifests/{id}", status: 500, wantLog: true},
		{name: "manifest_insight", path: "/api/insight/manifests/{id}", status: 500, wantLog: true},
		{name: "manifest_cancel", path: "/api/insight/manifests/{id}/cancel", status: 500, wantLog: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			core, observed := observer.New(zapcore.DebugLevel)
			metrics := NewHTTPMetrics()
			metrics.logger = zap.New(core)
			mux := http.NewServeMux()
			mux.HandleFunc("GET "+testCase.path, func(writer http.ResponseWriter, request *http.Request) {
				if testCase.expected {
					MarkExpectedHTTPError(request.Context())
				}
				writer.WriteHeader(testCase.status)
			})
			response := httptest.NewRecorder()
			path := strings.ReplaceAll(testCase.path, "{id}", "shard_1")
			metrics.Wrap(mux, mux).ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
			require.Equal(t, testCase.status, response.Code)
			entries := observed.All()
			require.Equal(t, testCase.wantLog, len(entries) > 0)
			if !testCase.wantLog {
				return
			}
			require.Len(t, entries, 1)
			fields := entries[0].ContextMap()
			if testCase.name == "shard" {
				require.Equal(t, "shard_1", fields["shard_id"])
			}
			if testCase.name == "insight" || strings.HasPrefix(testCase.name, "manifest_") {
				require.Equal(t, "shard_1", fields["task_id"])
			}
		})
	}
}

func TestHTTPAbortedHandlerLogsWithoutSwallowingPanic(t *testing.T) {
	core, observed := observer.New(zapcore.DebugLevel)
	metrics := NewHTTPMetrics()
	metrics.logger = zap.New(core)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/test", func(http.ResponseWriter, *http.Request) { panic("private-panic") })
	require.PanicsWithValue(t, "private-panic", func() {
		metrics.Wrap(mux, mux).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/test", nil))
	})
	entries := observed.All()
	require.NotEmpty(t, entries)
	fields := entries[len(entries)-1].ContextMap()
	require.Equal(t, "aborted", fields["status"])
	require.NotContains(t, fmt.Sprint(fields), "private")
}
