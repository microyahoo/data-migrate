package auth

import (
	"context"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/logging/loggingtest"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
)

// fakeIAM serves iam /auth/login (issuing a JWT whose aud is the LDAP
// login client, as real iam does), JWKS, and ABAC authorize. allow decides
// the ABAC answer per action.
func fakeIAM(t *testing.T, key *rsa.PrivateKey, loginClaims map[string]any, allow func(action string) bool, authorizeCalls *atomic.Int32) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/iam/.well-known/jwks.json":
			writeJWKS(t, w, "key-1", &key.PublicKey)
		case "/iam/auth/login":
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["username"] != "alice" || body["password"] != "pw" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			writeTestJSON(t, w, map[string]any{"status": "SUCCESS", "body": map[string]any{
				"accessToken": signedTestJWT(t, key, "key-1", loginClaims), "refreshToken": "rt", "expiresIn": 3600,
			}})
		case "/iam/authorization/authorize":
			authorizeCalls.Add(1)
			var body struct{ Action string }
			_ = json.NewDecoder(r.Body).Decode(&body)
			allowed := allow(body.Action)
			decision := "Deny"
			if allowed {
				decision = "Allow"
			}
			writeTestJSON(t, w, map[string]any{"status": "SUCCESS", "body": map[string]any{"allowed": allowed, "decision": decision}})
		default:
			http.NotFound(w, r)
		}
	}))
}

func ldapLoginClaims() map[string]any {
	return mergeClaims(validClaims("alice"), map[string]any{"aud": "ldap", "client_id": "ldap", "tenant_id": 80})
}

func newLDAPTrustingIAMClient(t *testing.T, serverURL string) *IAMClient {
	t.Helper()
	client, err := NewIAMClient(IAMConfig{
		Issuer: serverURL + "/iam", ClientID: "dataflux", ClientSecret: "secret", RedirectURL: serverURL + "/callback",
		TenantName: "example", TenantID: "80", TokenIssuer: "iam", BearerAuthEnabled: true,
		BearerAudiences: "ldap",
	})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func serveWithBearer(guard *Guard, method, path, token string) int {
	req := httptest.NewRequest(method, path, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	guard.Middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})).ServeHTTP(rec, req)
	return rec.Code
}

func TestPasswordLoginReturnsIAMTokenUsableAsBearer(t *testing.T) {
	key := newTestRSAKey(t)
	var calls atomic.Int32
	server := fakeIAM(t, key, ldapLoginClaims(), func(string) bool { return true }, &calls)
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	guard := NewGuard(NewMemorySessions(ctx), newLDAPTrustingIAMClient(t, server.URL), time.Hour, false, false)
	_, observed := loggingtest.New(t)

	result, err := guard.PasswordLoginToken(ctx, "alice", "pw", "req-1")
	if err != nil {
		t.Fatal(err)
	}
	succeeded := observed.FilterMessage("auth: IAM password login succeeded").All()
	require.Len(t, succeeded, 1)
	require.Equal(t, zapcore.InfoLevel, succeeded[0].Level)
	require.Equal(t, "alice", succeeded[0].ContextMap()["username"])
	require.NotContains(t, fmt.Sprint(succeeded[0].ContextMap()), "pw")
	if result.TokenType != "Bearer" || result.RequestID != "req-1" || result.RefreshToken != "rt" || result.ExpiresIn != 3600 {
		t.Fatalf("unexpected token result: %#v", result)
	}
	if got := serveWithBearer(guard, http.MethodPost, "/api/tasks/sync", result.AccessToken); got != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", got)
	}
	if calls.Load() == 0 {
		t.Fatal("ABAC was not consulted for an LDAP bearer token")
	}
}

// The core guarantee: accepting the LDAP token's audience only authenticates
// the user. A user without the IAM permission still gets 403, e.g. a non-admin
// cannot modify remotes.
func TestLDAPBearerCannotBypassIAMPermissions(t *testing.T) {
	key := newTestRSAKey(t)
	var calls atomic.Int32
	server := fakeIAM(t, key, ldapLoginClaims(), func(action string) bool { return action == "dataflux_task:Create" }, &calls)
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	guard := NewGuard(NewMemorySessions(ctx), newLDAPTrustingIAMClient(t, server.URL), time.Hour, false, false)
	token := signedTestJWT(t, key, "key-1", ldapLoginClaims())

	for _, route := range [][2]string{
		{http.MethodPut, "/api/remotes/remote-1"},
		{http.MethodPost, "/api/remotes"},
		{http.MethodDelete, "/api/remotes/remote-1"},
		{http.MethodDelete, "/api/workers/worker-1"},
		{http.MethodPost, "/api/regions"},
		{http.MethodPost, "/api/future-unreviewed-route"},
	} {
		if got := serveWithBearer(guard, route[0], route[1], token); got != http.StatusForbidden {
			t.Errorf("%s %s = %d, want 403", route[0], route[1], got)
		}
	}
	if got := serveWithBearer(guard, http.MethodPost, "/api/tasks/sync", token); got != http.StatusNoContent {
		t.Fatalf("granted action status = %d, want 204", got)
	}
}

func TestLDAPBearerAudienceRules(t *testing.T) {
	key := newTestRSAKey(t)
	var calls atomic.Int32
	server := fakeIAM(t, key, ldapLoginClaims(), func(string) bool { return true }, &calls)
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tests := []struct {
		name   string
		client *IAMClient
		claims map[string]any
		want   int
	}{
		{"allowlisted audience", newLDAPTrustingIAMClient(t, server.URL), ldapLoginClaims(), http.StatusNoContent},
		{"allowlist empty", newTestIAMClient(t, server.URL, true), ldapLoginClaims(), http.StatusUnauthorized},
		{"other client audience", newLDAPTrustingIAMClient(t, server.URL), mergeClaims(ldapLoginClaims(), map[string]any{"aud": "other-app"}), http.StatusUnauthorized},
		{"wrong tenant", newLDAPTrustingIAMClient(t, server.URL), mergeClaims(ldapLoginClaims(), map[string]any{"tenant_id": 68}), http.StatusUnauthorized},
		{"missing tenant", newLDAPTrustingIAMClient(t, server.URL), withoutClaim(ldapLoginClaims(), "tenant_id"), http.StatusUnauthorized},
		{"wrong issuer", newLDAPTrustingIAMClient(t, server.URL), mergeClaims(ldapLoginClaims(), map[string]any{"iss": "someone-else"}), http.StatusUnauthorized},
		{"expired", newLDAPTrustingIAMClient(t, server.URL), mergeClaims(ldapLoginClaims(), map[string]any{"exp": time.Now().Add(-time.Minute).Unix()}), http.StatusUnauthorized},
		{"own client, no tenant claim", newLDAPTrustingIAMClient(t, server.URL), validClaims("alice"), http.StatusNoContent},
		{"own client, wrong tenant", newLDAPTrustingIAMClient(t, server.URL), mergeClaims(validClaims("alice"), map[string]any{"tenant_id": "68"}), http.StatusUnauthorized},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			guard := NewGuard(NewMemorySessions(ctx), test.client, time.Hour, false, false)
			if got := serveWithBearer(guard, http.MethodPost, "/api/tasks/sync", signedTestJWT(t, key, "key-1", test.claims)); got != test.want {
				t.Fatalf("status = %d, want %d", got, test.want)
			}
		})
	}
}

func TestPasswordLoginFailures(t *testing.T) {
	key := newTestRSAKey(t)
	var calls atomic.Int32
	server := fakeIAM(t, key, ldapLoginClaims(), func(string) bool { return true }, &calls)
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	wantStatus := func(t *testing.T, err error, status int) {
		t.Helper()
		var tokenErr *passwordTokenError
		if !errors.As(err, &tokenErr) || tokenErr.status != status {
			t.Fatalf("err = %v, want status %d", err, status)
		}
	}
	t.Run("wrong password", func(t *testing.T) {
		guard := NewGuard(NewMemorySessions(ctx), newLDAPTrustingIAMClient(t, server.URL), time.Hour, false, false)
		_, err := guard.PasswordLoginToken(ctx, "alice", "wrong", "")
		wantStatus(t, err, http.StatusUnauthorized)
	})
	t.Run("deployment does not trust LDAP audience", func(t *testing.T) {
		guard := NewGuard(NewMemorySessions(ctx), newTestIAMClient(t, server.URL, true), time.Hour, false, false)
		_, err := guard.PasswordLoginToken(ctx, "alice", "pw", "")
		wantStatus(t, err, http.StatusBadGateway)
	})
}

func withoutClaim(claims map[string]any, name string) map[string]any {
	out := mergeClaims(claims, nil)
	delete(out, name)
	return out
}
