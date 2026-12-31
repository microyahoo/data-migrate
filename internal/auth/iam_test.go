package auth

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestIAMOAuthAndAuthorization(t *testing.T) {
	var server *httptest.Server
	var authorizeCalls atomic.Int32
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/iam/.well-known/openid-configuration":
			writeTestJSON(t, w, map[string]string{
				"authorization_endpoint": server.URL + "/authorize",
				"token_endpoint":         server.URL + "/token",
				"userinfo_endpoint":      server.URL + "/userinfo",
				"end_session_endpoint":   server.URL + "/logout",
			})
		case "/token":
			clientID, clientSecret, ok := r.BasicAuth()
			if !ok || clientID != "dataflux" || clientSecret != "secret" {
				t.Errorf("invalid client authentication")
			}
			if err := r.ParseForm(); err != nil {
				t.Error(err)
			}
			accessToken := "access-1"
			if r.Form.Get("grant_type") == "refresh_token" {
				accessToken = "access-2"
			}
			writeTestJSON(t, w, map[string]any{"body": map[string]any{
				"accessToken": accessToken, "refreshToken": "refresh-1", "idToken": "id-1", "expiresIn": 3600,
			}, "status": "SUCCESS"})
		case "/userinfo":
			if r.Header.Get("Authorization") != "Bearer access-1" {
				t.Errorf("unexpected userinfo authorization: %s", r.Header.Get("Authorization"))
			}
			writeTestJSON(t, w, map[string]any{"body": map[string]any{
				"sub": "44841", "preferred_username": "Alice", "name": "Alice Zhang",
			}, "status": "SUCCESS"})
		case "/iam/authorization/authorize":
			authorizeCalls.Add(1)
			if r.Header.Get("x-tenant-name") != "example" {
				t.Errorf("tenant header is missing")
			}
			writeTestJSON(t, w, map[string]any{"body": map[string]any{"allowed": true, "decision": "Allow"}, "status": "SUCCESS"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := NewIAMClient(IAMConfig{
		Issuer: server.URL + "/iam", ClientID: "dataflux", ClientSecret: "secret",
		RedirectURL: server.URL + "/callback", TenantName: "example", TenantID: "80",
	})
	if err != nil {
		t.Fatal(err)
	}
	authorizationURL, err := client.AuthorizationURL(t.Context(), "state-1", "challenge-1")
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := url.Parse(authorizationURL)
	if err != nil || parsed.Query().Get("code_challenge_method") != "S256" || parsed.Query().Get("state") != "state-1" {
		t.Fatalf("invalid authorization URL: %s", authorizationURL)
	}
	user, err := client.ExchangeCode(t.Context(), "code-1", "verifier-1")
	if err != nil {
		t.Fatal(err)
	}
	if user.Provider != "iam" || user.Subject != "44841" || user.Username != "alice" || user.IAMAccessToken != "access-1" {
		t.Fatalf("unexpected IAM user: %#v", user)
	}
	resource := client.cfg.resource("dataflux_task", "task-1")
	for range 2 {
		allowed, _, err := client.Authorize(t.Context(), user, "dataflux_task:Read", resource)
		if err != nil || !allowed {
			t.Fatalf("Authorize() = %v, %v", allowed, err)
		}
	}
	if got := authorizeCalls.Load(); got != 1 {
		t.Fatalf("authorization cache missed: calls=%d", got)
	}
	client.ClearUserCache(user.Subject)
	if _, ok := client.cached(user.Subject + ":dataflux_task:Read:" + resource); ok {
		t.Fatal("user authorization cache was not cleared")
	}
}

func TestIAMResourceUsesRegisteredURNShape(t *testing.T) {
	cfg := IAMConfig{TenantID: "68", ResourceService: "dataflux", ResourceRegion: "*"}
	if got, want := cfg.resource("dataflux_task", "task-1"), "urn:dataflux:*:dataflux_task/task-1"; got != want {
		t.Fatalf("resource() = %q, want %q", got, want)
	}
	if got, want := cfg.resource("dataflux", "*"), "urn:dataflux:*:dataflux/*"; got != want {
		t.Fatalf("resource() = %q, want %q", got, want)
	}
	if got, want := (IAMConfig{}).resource("dataflux_event", "stream"), "urn:dataflux:*:dataflux_event/stream"; got != want {
		t.Fatalf("default resource() = %q, want %q", got, want)
	}
}

func TestIAMAuthorizationDecisionDetails(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(t, w, map[string]any{
			"status":  "SUCCESS",
			"traceId": "trace-1",
			"body": map[string]any{
				"allowed":  false,
				"decision": "Deny",
				"reason":   "Default deny - no matching policy",
			},
		})
	}))
	defer server.Close()

	client := newTestIAMClient(t, strings.TrimSuffix(server.URL, "/iam"), false)
	client.cfg.Issuer = server.URL
	result, err := client.authorizeOnce(t.Context(), "access-token", "dataflux:Admin", "urn:dataflux:*:dataflux/*")
	if err != nil {
		t.Fatal(err)
	}
	if result.allowed || result.decision != "Deny" || result.reason != "Default deny - no matching policy" || result.traceID != "trace-1" {
		t.Fatalf("unexpected authorization decision: %#v", result)
	}
}

func TestIAMBatchAuthorizationUsesOneRequestAndCachesResults(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/iam/authorization/batch-authorize" {
			http.NotFound(w, r)
			return
		}
		var body struct {
			Requests []authorizationRequest `json:"requests"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		if len(body.Requests) != 2 {
			t.Fatalf("batch request count = %d, want 2", len(body.Requests))
		}
		writeTestJSON(t, w, map[string]any{
			"status": "SUCCESS",
			"body": []map[string]any{
				{"allowed": true, "decision": "Allow"},
				{"allowed": false, "decision": "Deny"},
			},
		})
	}))
	defer server.Close()
	client := newTestIAMClient(t, server.URL, false)
	user := &User{
		Provider: "iam", Subject: "user-1", Username: "alice", IAMAccessToken: "access",
		IAMTokenExpiry: time.Now().Add(time.Hour), IAMLoginFlow: "oauth",
	}
	requests := []authorizationRequest{
		{Action: "dataflux_worker:Read", Resource: "urn:dataflux:*:dataflux_worker/*"},
		{Action: "dataflux_worker:Delete", Resource: "urn:dataflux:*:dataflux_worker/*"},
	}
	for range 2 {
		allowed, updated, err := client.AuthorizeBatch(t.Context(), user, requests)
		if err != nil || updated || len(allowed) != 2 || !allowed[0] || allowed[1] {
			t.Fatalf("AuthorizeBatch() = %#v, updated=%v, err=%v", allowed, updated, err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("batch authorization calls = %d, want 1", calls.Load())
	}
}

func TestIAMOIDCDiscoveryCompanyPathFallback(t *testing.T) {
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/iam/.well-known/openid-configuration":
			http.NotFound(w, r)
		case "/iam/standard/oauth/.well-known/openid-configuration":
			writeTestJSON(t, w, map[string]string{
				"authorization_endpoint": server.URL + "/authorize",
				"token_endpoint":         server.URL + "/token",
				"userinfo_endpoint":      server.URL + "/userinfo",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client := newTestIAMClient(t, server.URL, false)
	loginURL, err := client.AuthorizationURL(t.Context(), "state", "challenge")
	if err != nil || !strings.HasPrefix(loginURL, server.URL+"/authorize?") {
		t.Fatalf("AuthorizationURL() = %q, %v", loginURL, err)
	}
}

func TestIAMOIDCDiscoveryPrefersStandardPath(t *testing.T) {
	var server *httptest.Server
	var standardCalls, legacyCalls atomic.Int32
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/iam/standard/oauth/.well-known/openid-configuration":
			standardCalls.Add(1)
			writeTestJSON(t, w, map[string]string{
				"authorization_endpoint": server.URL + "/iam/standard/oauth/authorize",
				"token_endpoint":         server.URL + "/iam/standard/oauth/token",
				"userinfo_endpoint":      server.URL + "/iam/standard/oauth/userinfo",
			})
		case "/iam/.well-known/openid-configuration":
			legacyCalls.Add(1)
			writeTestJSON(t, w, map[string]string{
				"authorization_endpoint": server.URL + "/iam/oauth/authorize",
				"token_endpoint":         server.URL + "/iam/oauth/token",
				"userinfo_endpoint":      server.URL + "/iam/oauth/userinfo",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client := newTestIAMClient(t, server.URL, false)
	loginURL, err := client.AuthorizationURL(t.Context(), "state", "challenge")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(loginURL, server.URL+"/iam/standard/oauth/authorize?") {
		t.Fatalf("AuthorizationURL() used the legacy endpoint: %q", loginURL)
	}
	if got := standardCalls.Load(); got != 1 {
		t.Fatalf("standard discovery calls = %d, want 1", got)
	}
	if got := legacyCalls.Load(); got != 0 {
		t.Fatalf("legacy discovery calls = %d, want 0", got)
	}
}

func TestIAMDecisionStoreMarksOnlyFirstLiveDecision(t *testing.T) {
	client := newTestIAMClient(t, "http://127.0.0.1:1", false)
	if !client.storeDecision("user:action:resource", false) {
		t.Fatal("first decision was not marked as new")
	}
	if client.storeDecision("user:action:resource", false) {
		t.Fatal("cached decision was incorrectly marked as new")
	}
	client.cacheMu.Lock()
	client.cache["user:action:resource"] = cachedDecision{allowed: false, expiresAt: time.Now().Add(-time.Second)}
	client.cacheMu.Unlock()
	if !client.storeDecision("user:action:resource", false) {
		t.Fatal("expired decision was not replaced")
	}
}

func TestIAMRefreshesExpiredToken(t *testing.T) {
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/iam/.well-known/openid-configuration":
			writeTestJSON(t, w, map[string]string{
				"authorization_endpoint": server.URL + "/authorize",
				"token_endpoint":         server.URL + "/token",
				"userinfo_endpoint":      server.URL + "/userinfo",
			})
		case "/token":
			writeTestJSON(t, w, map[string]any{"access_token": "new-access", "refresh_token": "new-refresh", "expires_in": 3600})
		case "/iam/authorization/authorize":
			if r.Header.Get("Authorization") != "Bearer new-access" {
				t.Errorf("authorization used stale token: %s", r.Header.Get("Authorization"))
			}
			writeTestJSON(t, w, map[string]any{"allowed": true, "decision": "Allow"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client, err := NewIAMClient(IAMConfig{Issuer: server.URL + "/iam", ClientID: "id", ClientSecret: "secret", RedirectURL: server.URL + "/callback", TenantName: "example", TenantID: "80"})
	if err != nil {
		t.Fatal(err)
	}
	user := &User{Provider: "iam", Subject: "sub", IAMAccessToken: "old", IAMRefreshToken: "refresh", IAMTokenExpiry: time.Now().Add(-time.Minute)}
	allowed, updated, err := client.Authorize(t.Context(), user, "dataflux_task:Read", "resource")
	if err != nil || !allowed || !updated || user.IAMAccessToken != "new-access" {
		t.Fatalf("refresh authorization = allowed:%v updated:%v user:%#v err:%v", allowed, updated, user, err)
	}
}

func TestIAMConcurrentRequestsShareTokenRefresh(t *testing.T) {
	var server *httptest.Server
	var refreshCalls atomic.Int32
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/iam/standard/oauth/.well-known/openid-configuration":
			writeTestJSON(t, w, map[string]string{
				"authorization_endpoint": server.URL + "/authorize",
				"token_endpoint":         server.URL + "/token",
				"userinfo_endpoint":      server.URL + "/userinfo",
			})
		case "/token":
			refreshCalls.Add(1)
			time.Sleep(25 * time.Millisecond)
			writeTestJSON(t, w, map[string]any{
				"access_token": "new-access", "refresh_token": "new-refresh", "expires_in": 3600,
			})
		case "/iam/authorization/authorize":
			if r.Header.Get("Authorization") != "Bearer new-access" {
				t.Errorf("authorization used stale token: %s", r.Header.Get("Authorization"))
			}
			writeTestJSON(t, w, map[string]any{"allowed": true, "decision": "Allow"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client, err := NewIAMClient(IAMConfig{
		Issuer: server.URL + "/iam", ClientID: "id", ClientSecret: "secret",
		RedirectURL: server.URL + "/callback", TenantName: "example", TenantID: "80",
	})
	if err != nil {
		t.Fatal(err)
	}
	base := User{
		Provider: "iam", Subject: "sub", Username: "alice", IAMAccessToken: "old",
		IAMRefreshToken: "refresh", IAMTokenExpiry: time.Now().Add(-time.Minute), IAMLoginFlow: "oauth",
	}

	const requests = 8
	start := make(chan struct{})
	errs := make(chan error, requests)
	var wg sync.WaitGroup
	for i := range requests {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			user := base
			allowed, updated, err := client.Authorize(t.Context(), &user, fmt.Sprintf("dataflux_task:Read%d", i), "resource")
			if err != nil {
				errs <- err
				return
			}
			if !allowed || !updated || user.IAMAccessToken != "new-access" || user.IAMRefreshToken != "new-refresh" {
				errs <- fmt.Errorf("unexpected refresh result: allowed=%v updated=%v user=%#v", allowed, updated, user)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if got := refreshCalls.Load(); got != 1 {
		t.Fatalf("refresh calls = %d, want 1", got)
	}
}

func TestIAMBearerJWTValidation(t *testing.T) {
	key := newTestRSAKey(t)
	otherKey := newTestRSAKey(t)
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/iam/.well-known/jwks.json" {
			writeJWKS(t, w, "key-1", &key.PublicKey)
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()

	tests := []struct {
		name    string
		key     *rsa.PrivateKey
		claims  map[string]any
		wantErr bool
	}{
		{name: "valid", key: key, claims: validClaims("alice")},
		{name: "invalid signature", key: otherKey, claims: validClaims("alice"), wantErr: true},
		{name: "expired", key: key, claims: mergeClaims(validClaims("alice"), map[string]any{"exp": time.Now().Add(-time.Minute).Unix()}), wantErr: true},
		{name: "wrong issuer", key: key, claims: mergeClaims(validClaims("alice"), map[string]any{"iss": "someone-else"}), wantErr: true},
		{name: "wrong audience", key: key, claims: mergeClaims(validClaims("alice"), map[string]any{"aud": "other-client"}), wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client := newTestIAMClient(t, server.URL, true)
			user, err := client.AuthenticateBearer(t.Context(), signedTestJWT(t, test.key, "key-1", test.claims))
			if (err != nil) != test.wantErr {
				t.Fatalf("AuthenticateBearer() user=%#v error=%v, wantErr=%v", user, err, test.wantErr)
			}
			if err == nil && (user.Username != "alice" || user.IAMLoginFlow != "bearer" || user.IAMAccessToken == "") {
				t.Fatalf("unexpected bearer user: %#v", user)
			}
		})
	}
}

func TestIAMUnknownKIDRefreshesJWKSOnce(t *testing.T) {
	key1 := newTestRSAKey(t)
	key2 := newTestRSAKey(t)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			writeJWKS(t, w, "key-1", &key1.PublicKey)
			return
		}
		writeJWKS(t, w, "key-2", &key2.PublicKey)
	}))
	defer server.Close()
	client := newTestIAMClient(t, server.URL, true)
	if _, err := client.AuthenticateBearer(t.Context(), signedTestJWT(t, key2, "key-2", validClaims("alice"))); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 2 {
		t.Fatalf("JWKS calls = %d, want 2", calls.Load())
	}
}

func TestIAMPATIntrospection(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/iam/standard/oauth/introspect" {
			http.NotFound(w, r)
			return
		}
		clientID, secret, ok := r.BasicAuth()
		if !ok || clientID != "dataflux" || secret != "secret" {
			t.Errorf("invalid introspection client authentication")
		}
		if err := r.ParseForm(); err != nil || r.Form.Get("token") != "pat_secret" {
			t.Errorf("invalid introspection form: %v %#v", err, r.Form)
		}
		writeTestJSON(t, w, map[string]any{"status": "SUCCESS", "body": map[string]any{
			"active": true, "userId": 123, "username": "Alice", "email": "alice@example.com", "exp": time.Now().Add(time.Hour).Unix(),
		}})
	}))
	defer server.Close()
	client := newTestIAMClient(t, server.URL, true)
	for range 2 {
		user, err := client.AuthenticateBearer(t.Context(), "pat_secret")
		if err != nil || user.Subject != "123" || user.Username != "alice" || user.IAMLoginFlow != "pat" {
			t.Fatalf("PAT user=%#v error=%v", user, err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("introspection calls = %d, want 1", calls.Load())
	}
}

func newTestIAMClient(t *testing.T, serverURL string, bearer bool) *IAMClient {
	t.Helper()
	client, err := NewIAMClient(IAMConfig{
		Issuer: serverURL + "/iam", ClientID: "dataflux", ClientSecret: "secret", RedirectURL: serverURL + "/callback",
		TenantName: "example", TenantID: "80", TokenIssuer: "iam", BearerAuthEnabled: bearer,
	})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func validClaims(username string) map[string]any {
	return map[string]any{
		"iss": "iam", "aud": []string{"dataflux", "account"}, "sub": "user-1", "username": username,
		"name": "Alice Zhang", "exp": time.Now().Add(time.Hour).Unix(), "iat": time.Now().Unix(),
	}
}

func mergeClaims(base, overrides map[string]any) map[string]any {
	result := make(map[string]any, len(base)+len(overrides))
	for key, value := range base {
		result[key] = value
	}
	for key, value := range overrides {
		result[key] = value
	}
	return result
}

func newTestRSAKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func signedTestJWT(t *testing.T, key *rsa.PrivateKey, kid string, claims map[string]any) string {
	t.Helper()
	header, _ := json.Marshal(map[string]string{"alg": "RS256", "typ": "JWT", "kid": kid})
	payload, _ := json.Marshal(claims)
	unsigned := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(payload)
	digest := sha256.Sum256([]byte(unsigned))
	signature, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	return unsigned + "." + base64.RawURLEncoding.EncodeToString(signature)
}

func writeJWKS(t *testing.T, w http.ResponseWriter, kid string, key *rsa.PublicKey) {
	t.Helper()
	exponent := big.NewInt(int64(key.E)).Bytes()
	writeTestJSON(t, w, map[string]any{"keys": []map[string]string{{
		"kid": kid, "use": "sig", "alg": "RS256", "kty": "RSA",
		"n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()), "e": base64.RawURLEncoding.EncodeToString(exponent),
	}}})
}

func writeTestJSON(t *testing.T, w http.ResponseWriter, value any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(value); err != nil {
		t.Error(err)
	}
}
