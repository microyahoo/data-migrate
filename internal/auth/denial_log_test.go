package auth

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/microyahoo/dataflux/internal/logging/loggingtest"
)

// A live IAM denial is the only chance to record who asked for what: the
// decision cache suppresses every repeat for the next few minutes. The line
// must therefore carry the action, the resource and the caller, otherwise the
// operator cannot tell which account keeps getting 403.
func TestAuthorizationDenialLogsCallerAndAsk(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/authorization/authorize" {
			http.NotFound(w, r)
			return
		}
		writeTestJSON(t, w, map[string]any{
			"status": "SUCCESS",
			"body":   map[string]any{"allowed": false, "decision": "Deny", "reason": "no matching policy"},
		})
	}))
	defer server.Close()

	_, observed := loggingtest.New(t)

	client := newTestIAMClient(t, strings.TrimSuffix(server.URL, "/iam"), false)
	client.cfg.Issuer = server.URL

	user := &User{
		Provider:       "iam",
		Subject:        "5672",
		Username:       "alice",
		IAMLoginFlow:   "password", // not refreshable: no token refresh in this test
		IAMTokenExpiry: time.Now().Add(time.Hour),
	}
	allowed, _, err := client.Authorize(t.Context(), user, "task:read", "urn:dataflux:*:task/task_1796682146870657326")
	require.NoError(t, err)
	require.False(t, allowed)

	entries := observed.FilterMessage("auth failed").All()
	require.Len(t, entries, 1)
	fields := entries[0].ContextMap()
	require.Equal(t, "authorization", fields["stage"])
	require.Equal(t, int64(http.StatusForbidden), fields["status"])
	require.Equal(t, "denied", fields["error_type"])
	require.Equal(t, "task:read", fields["action"])
	require.Equal(t, "urn:dataflux:*:task/task_1796682146870657326", fields["resource"])
	require.Equal(t, "alice", fields["username"])
	require.Equal(t, "5672", fields["subject"])
}

// The cached repeat must stay silent: without this the 2/minute noise in prod
// would turn into one line per request.
func TestCachedDenialIsNotLoggedAgain(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(t, w, map[string]any{
			"status": "SUCCESS",
			"body":   map[string]any{"allowed": false, "decision": "Deny"},
		})
	}))
	defer server.Close()

	_, observed := loggingtest.New(t)

	client := newTestIAMClient(t, strings.TrimSuffix(server.URL, "/iam"), false)
	client.cfg.Issuer = server.URL

	user := &User{Provider: "iam", Subject: "5672", Username: "alice", IAMLoginFlow: "password", IAMTokenExpiry: time.Now().Add(time.Hour)}
	for range 3 {
		allowed, _, err := client.Authorize(t.Context(), user, "task:read", "urn:dataflux:*:task/task_1")
		require.NoError(t, err)
		require.False(t, allowed)
	}

	require.Len(t, observed.FilterMessage("auth failed").All(), 1)
}
