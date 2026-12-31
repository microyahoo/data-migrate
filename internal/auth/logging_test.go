package auth

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/logging/loggingtest"
	"github.com/microyahoo/dataflux/internal/observability"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
)

func TestIAMResponseErrorDoesNotRetainBody(t *testing.T) {
	failure := responseError("IAM token request", &http.Response{
		StatusCode: http.StatusBadGateway,
		Body:       io.NopCloser(strings.NewReader("private-response access_token=secret")),
	})
	require.NotContains(t, failure.Error(), "private-response")
	require.NotContains(t, failure.Error(), "secret")
	require.Contains(t, failure.Error(), "HTTP 502")
}

func TestAuthFailureLogsSafeMetadata(t *testing.T) {
	for _, testCase := range []struct {
		name     string
		failure  error
		category string
		upstream int
	}{
		{name: "body", failure: fmt.Errorf("private-wrapper: %w", &iamResponseError{operation: "private-operation", status: 503}), category: "upstream_http", upstream: 503},
		{name: "message", failure: errors.New("private-message access_token=private-token"), category: "authentication"},
		{name: "timeout", failure: fmt.Errorf("private-url: %w", context.DeadlineExceeded), category: "timeout"},
		{name: "canceled", failure: context.Canceled, category: "canceled"},
		{name: "denied", failure: errIAMDenied, category: "denied"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			_, observed := loggingtest.New(t)
			ctx := logging.WithLogContext(t.Context(), logging.LogContext{RequestID: "request-1"})
			logAuthFailure(ctx, "bearer", 401, testCase.failure)
			entries := observed.All()
			require.Len(t, entries, 1)
			require.Equal(t, zapcore.WarnLevel, entries[0].Level)
			require.Equal(t, "auth failed", entries[0].Message)
			fields := entries[0].ContextMap()
			require.Equal(t, "request-1", fields["request_id"])
			require.Equal(t, "bearer", fields["stage"])
			require.Equal(t, int64(401), fields["status"])
			require.Equal(t, testCase.category, fields["error_type"])
			require.Equal(t, int64(testCase.upstream), fields["upstream_status"])
			require.NotContains(t, fmt.Sprint(fields), "private-")
		})
	}
}

func TestAuthEndpointsLogFailuresWithoutUpstreamContent(t *testing.T) {
	for _, scenario := range []string{"bearer", "oauth_exchange", "oauth_callback"} {
		t.Run(scenario, func(t *testing.T) {
			var upstream *httptest.Server
			upstream = httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				if request.URL.Path == "/iam/.well-known/openid-configuration" {
					writeTestJSON(t, writer, map[string]string{
						"authorization_endpoint": upstream.URL + "/authorize",
						"token_endpoint":         upstream.URL + "/token",
						"userinfo_endpoint":      upstream.URL + "/userinfo",
					})
					return
				}
				writer.WriteHeader(http.StatusBadGateway)
				_, _ = io.WriteString(writer, "private-response access_token=private-token")
			}))
			defer upstream.Close()
			guard := NewGuard(NewMemorySessions(t.Context()), newTestIAMClient(t, upstream.URL, true), 0, false, false)
			_, observed := loggingtest.New(t)
			mux := http.NewServeMux()
			guard.RegisterRoutes(mux)
			request := httptest.NewRequest(http.MethodGet, "/api/auth/iam/callback?state=state&code=private-code", nil)
			status := http.StatusFound
			if scenario == "bearer" {
				request = httptest.NewRequest(http.MethodGet, "/api/tasks", nil)
				request.Header.Set("Authorization", "Bearer pat_private-token")
				status = http.StatusUnauthorized
			} else if scenario == "oauth_callback" {
				request = httptest.NewRequest(http.MethodGet, "/api/auth/iam/callback?error=private-error", nil)
			} else {
				request.AddCookie(&http.Cookie{Name: oauthStateCookie, Value: "state"})
				request.AddCookie(&http.Cookie{Name: oauthVerifierCookie, Value: "private-verifier"})
			}
			response := httptest.NewRecorder()
			observability.NewHTTPMetrics().Wrap(mux, guard.Middleware(mux)).ServeHTTP(response, request)
			require.Equal(t, status, response.Code, response.Body.String())
			require.NotEmpty(t, response.Header().Get("X-Request-ID"))
			entries := observed.All()
			require.Len(t, entries, 1)
			require.Equal(t, zapcore.WarnLevel, entries[0].Level)
			fields := entries[0].ContextMap()
			require.Equal(t, response.Header().Get("X-Request-ID"), fields["request_id"])
			require.Equal(t, scenario, fields["stage"])
			require.Equal(t, int64(status), fields["status"])
			if scenario != "oauth_callback" {
				require.Equal(t, "upstream_http", fields["error_type"])
				require.Equal(t, int64(502), fields["upstream_status"])
			}
			require.NotContains(t, fmt.Sprint(fields), "private-")
		})
	}
}
