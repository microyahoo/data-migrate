package auth

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

func TestDisabledAuthInjectsAnonymousAdmin(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	guard := NewGuard(NewMemorySessions(ctx), nil, 0, false, true)

	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, ok := FromContext(r.Context())
		if !ok || user.Provider != "anonymous" || !user.IsAdmin {
			t.Fatalf("anonymous administrator was not injected: %#v", user)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	recorder := httptest.NewRecorder()
	guard.Middleware(next).ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/api/future-route", nil))
	if recorder.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusNoContent)
	}
}

func TestDisabledAuthMeResponse(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	guard := NewGuard(NewMemorySessions(ctx), nil, 0, false, true)
	mux := http.NewServeMux()
	guard.RegisterRoutes(mux)

	recorder := httptest.NewRecorder()
	guard.Middleware(mux).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/auth/me", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}
	var body struct {
		AuthEnabled bool  `json:"auth_enabled"`
		User        *User `json:"user"`
	}
	if err := json.NewDecoder(recorder.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body.AuthEnabled || body.User == nil || body.User.Provider != "anonymous" || !body.User.IsAdmin {
		t.Fatalf("unexpected response: %#v", body)
	}
}

func TestDisabledAuthAnonymousEmailEnablesFeishu(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, test := range []struct {
		email string
		want  bool
	}{{"", false}, {" Dev@Example.com ", true}} {
		guard := NewGuard(NewMemorySessions(ctx), nil, 0, false, true)
		guard.SetFeishuEnabled(true)
		guard.SetAnonymousEmail(test.email)
		mux := http.NewServeMux()
		guard.RegisterRoutes(mux)

		var contact string
		recorder := httptest.NewRecorder()
		guard.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			user, _ := FromContext(r.Context())
			contact = user.ContactEmail()
			mux.ServeHTTP(w, r)
		})).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/auth/me", nil))
		var body struct {
			FeishuEnabled bool   `json:"feishu_enabled"`
			Email         string `json:"email"`
		}
		if err := json.NewDecoder(recorder.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		if body.FeishuEnabled != test.want {
			t.Fatalf("email %q: feishu_enabled = %v, want %v", test.email, body.FeishuEnabled, test.want)
		}
		wantEmail := ""
		if test.want {
			wantEmail = "dev@example.com"
		}
		if contact != wantEmail {
			t.Fatalf("email %q: contact = %q, want %q", test.email, contact, wantEmail)
		}
		if body.Email != wantEmail {
			t.Fatalf("email %q: /me email = %q, want %q", test.email, body.Email, wantEmail)
		}
	}
}

func TestSSOOnlyRedirectsBrowserDirectlyToIAM(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	iam, err := NewIAMClient(IAMConfig{
		Issuer: "https://iam.example/iam", ClientID: "dataflux", ClientSecret: "secret",
		RedirectURL: "https://dataflux.example/api/auth/iam/callback", TenantName: "example", TenantID: "80",
	})
	if err != nil {
		t.Fatal(err)
	}
	guard := NewGuard(NewMemorySessions(ctx), iam, time.Hour, false, false)
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})

	for _, path := range []string{"/", "/login"} {
		t.Run(path, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			guard.Middleware(next).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
			if recorder.Code != http.StatusFound || recorder.Header().Get("Location") != "/api/auth/iam/login" {
				t.Fatalf("status=%d location=%q", recorder.Code, recorder.Header().Get("Location"))
			}
		})
	}

	// A failed callback must not immediately retry and create a redirect loop.
	recorder := httptest.NewRecorder()
	guard.Middleware(next).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/login?error=iam", nil))
	if recorder.Code != http.StatusNoContent {
		t.Fatalf("callback error status=%d, want %d", recorder.Code, http.StatusNoContent)
	}
}

func TestAuthIsRequiredByDefault(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	guard := NewGuard(NewMemorySessions(ctx), nil, 0, false, false)

	for _, path := range []string{"/api/tasks", "/api/tasks/id/filter-paths"} {
		t.Run(path, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			guard.Middleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				t.Fatal("protected handler must not be called without a session")
			})).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
			if recorder.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want %d", recorder.Code, http.StatusUnauthorized)
			}
		})
	}
}

func TestNonIAMSessionIsRejectedAndRevoked(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sessions := NewMemorySessions(ctx)
	token, err := sessions.Create(ctx, &User{Provider: "legacy", Username: "legacy-user"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	guard := NewGuard(sessions, newTestIAMClient(t, "http://127.0.0.1:1", false), time.Hour, false, false)
	request := httptest.NewRequest(http.MethodGet, "/api/auth/me", nil)
	request.AddCookie(&http.Cookie{Name: SessionCookie, Value: token})
	recorder := httptest.NewRecorder()
	guard.Middleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("legacy non-IAM session must not reach the handler")
	})).ServeHTTP(recorder, request)
	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusUnauthorized)
	}
	if _, ok := sessions.Lookup(ctx, token); ok {
		t.Fatal("legacy non-IAM session was not revoked")
	}
}

func TestEveryWorkerHTTPEndpointRequiresAuthentication(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	guard := NewGuard(NewMemorySessions(ctx), nil, 0, false, false)

	for _, request := range []*http.Request{
		httptest.NewRequest(http.MethodPost, "/api/workers", nil),
		httptest.NewRequest(http.MethodGet, "/api/workers", nil),
		httptest.NewRequest(http.MethodGet, "/api/workers/worker-1", nil),
		httptest.NewRequest(http.MethodGet, "/api/workers/worker-1/resources", nil),
		httptest.NewRequest(http.MethodGet, "/api/workers/worker-1/heartbeat", nil),
		httptest.NewRequest(http.MethodPost, "/api/workers/worker-1/heartbeat/extra", nil),
		httptest.NewRequest(http.MethodPost, "/api/workers/worker-1/scheduling", nil),
		httptest.NewRequest(http.MethodDelete, "/api/workers/worker-1", nil),
	} {
		recorder := httptest.NewRecorder()
		guard.Middleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			t.Fatalf("protected worker endpoint reached handler: %s %s", request.Method, request.URL.Path)
		})).ServeHTTP(recorder, request)
		if recorder.Code != http.StatusUnauthorized {
			t.Errorf("%s %s status = %d, want %d", request.Method, request.URL.Path, recorder.Code, http.StatusUnauthorized)
		}
	}
}

func TestEventStreamAuthorizationHasBoundedLifetime(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/iam/authorization/authorize" {
			http.NotFound(w, r)
			return
		}
		var request authorizationRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Fatal(err)
		}
		allowed := request.Action == "dataflux_event:Read"
		decision := "Deny"
		if allowed {
			decision = "Allow"
		}
		writeTestJSON(t, w, map[string]any{
			"status": "SUCCESS", "body": map[string]any{"allowed": allowed, "decision": decision},
		})
	}))
	defer server.Close()
	iam, err := NewIAMClient(IAMConfig{
		Issuer: server.URL + "/iam", ClientID: "dataflux", ClientSecret: "secret",
		RedirectURL: server.URL + "/callback", TenantName: "example", TenantID: "80",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sessions := NewMemorySessions(ctx)
	user := &User{
		Provider: "iam", Subject: "alice-1", Username: "alice",
		IAMAccessToken: "access", IAMTokenExpiry: time.Now().Add(time.Hour), IAMLoginFlow: "oauth",
	}
	token, err := sessions.Create(ctx, user, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	guard := NewGuard(sessions, iam, time.Hour, false, false)
	guard.eventStreamMaxAge = 10 * time.Millisecond

	request := httptest.NewRequest(http.MethodGet, "/api/events", nil)
	request.AddCookie(&http.Cookie{Name: SessionCookie, Value: token})
	recorder := httptest.NewRecorder()
	guard.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
		w.WriteHeader(http.StatusNoContent)
	})).ServeHTTP(recorder, request)
	if recorder.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusNoContent)
	}
}

func TestInvalidBearerAlwaysReturnsUnauthorized(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	iam, err := NewIAMClient(IAMConfig{
		Issuer: "https://iam.example/iam", ClientID: "dataflux", ClientSecret: "secret", TenantName: "example", TenantID: "80", BearerAuthEnabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	guard := NewGuard(NewMemorySessions(ctx), iam, time.Hour, false, false)
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Bearer invalid-token")
	recorder := httptest.NewRecorder()
	guard.Middleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("invalid bearer must not reach the handler")
	})).ServeHTTP(recorder, req)
	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusUnauthorized)
	}
}

func TestBearerRequestUsesIAMAuthorization(t *testing.T) {
	key := newTestRSAKey(t)
	var authorizationCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/iam/.well-known/jwks.json":
			writeJWKS(t, w, "key-1", &key.PublicKey)
		case "/iam/authorization/authorize":
			authorizationCalls.Add(1)
			if r.Header.Get("Authorization") == "" {
				t.Error("ABAC request is missing bearer token")
			}
			writeTestJSON(t, w, map[string]any{"status": "SUCCESS", "body": map[string]any{"allowed": true, "decision": "Allow"}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client := newTestIAMClient(t, server.URL, true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	guard := NewGuard(NewMemorySessions(ctx), client, time.Hour, false, false)
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, ok := FromContext(r.Context())
		if !ok || user.Provider != "iam" || user.Username != "alice" {
			t.Fatalf("unexpected bearer principal: %#v", user)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	// The paged inline-path endpoint must use the task read permission too;
	// this exercises the same ABAC middleware path as the route table.
	req := httptest.NewRequest(http.MethodGet, "/api/tasks/task-1/filter-paths", nil)
	req.Header.Set("Authorization", "Bearer "+signedTestJWT(t, key, "key-1", validClaims("alice")))
	recorder := httptest.NewRecorder()
	guard.Middleware(next).ServeHTTP(recorder, req)
	if recorder.Code != http.StatusNoContent || authorizationCalls.Load() != 1 {
		t.Fatalf("status=%d authorization calls=%d", recorder.Code, authorizationCalls.Load())
	}
}

func TestSSOUserWithoutPolicyCanBrowseScopedTaskAPI(t *testing.T) {
	var authorizationCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/iam/authorization/authorize" {
			http.NotFound(w, r)
			return
		}
		authorizationCalls.Add(1)
		writeTestJSON(t, w, map[string]any{
			"status": "SUCCESS",
			"body":   map[string]any{"allowed": false, "decision": "Deny"},
		})
	}))
	defer server.Close()

	iam, err := NewIAMClient(IAMConfig{
		Issuer: server.URL + "/iam", ClientID: "dataflux", ClientSecret: "secret",
		RedirectURL: server.URL + "/callback", TenantName: "example", TenantID: "80",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sessions := NewMemorySessions(ctx)
	user := &User{
		Provider: "iam", Subject: "user-1", Username: "alice", DisplayName: "Alice",
		IAMAccessToken: "access-token", IAMRefreshToken: "refresh-token",
		IAMTokenExpiry: time.Now().Add(time.Hour), IAMLoginFlow: "oauth",
	}
	sessionToken, err := sessions.Create(ctx, user, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	guard := NewGuard(sessions, iam, time.Hour, false, false)
	mux := http.NewServeMux()
	guard.RegisterRoutes(mux)

	meRequest := httptest.NewRequest(http.MethodGet, "/api/auth/me", nil)
	meRequest.AddCookie(&http.Cookie{Name: SessionCookie, Value: sessionToken})
	meRecorder := httptest.NewRecorder()
	guard.Middleware(mux).ServeHTTP(meRecorder, meRequest)
	if meRecorder.Code != http.StatusOK {
		t.Fatalf("SSO identity endpoint status = %d, want %d", meRecorder.Code, http.StatusOK)
	}
	var meBody struct {
		User *User `json:"user"`
	}
	if err := json.NewDecoder(meRecorder.Body).Decode(&meBody); err != nil {
		t.Fatal(err)
	}
	if meBody.User == nil || meBody.User.Username != "alice" || meBody.User.IsAdmin {
		t.Fatalf("unexpected SSO identity response: %#v", meBody.User)
	}

	handler := guard.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, ok := FromContext(r.Context())
		if !ok || user.IsAdmin {
			t.Fatalf("unexpected task-list principal: %#v", user)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	request := func(path string) {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.AddCookie(&http.Cookie{Name: SessionCookie, Value: sessionToken})
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, req)
		if recorder.Code != http.StatusNoContent {
			t.Fatalf("%s status = %d, want %d", path, recorder.Code, http.StatusNoContent)
		}
	}
	for _, path := range []string{"/api/tasks", "/api/tasks/task", "/api/tasks/task/monitoring?view=window", "/api/tasks/task/shards", "/api/shards/shard/logs", "/api/events?probe=1", "/api/events?probe=1"} {
		request(path)
	}
	if authorizationCalls.Load() != 1 {
		t.Fatalf("IAM authorization calls = %d, want 1 (admin enrichment only)", authorizationCalls.Load())
	}
	cacheKey := user.Subject + ":" + globalAdminAction + ":" + iam.cfg.resource("dataflux", "*")
	iam.cacheMu.Lock()
	decision, cached := iam.cache[cacheKey]
	decision.expiresAt = time.Now().Add(-time.Second)
	iam.cache[cacheKey] = decision
	iam.cacheMu.Unlock()
	if !cached || decision.allowed {
		t.Fatalf("non-admin decision was not cached: %+v", decision)
	}
	request("/api/tasks")
	if authorizationCalls.Load() != 2 {
		t.Fatalf("expired admin denial was not refreshed: calls=%d", authorizationCalls.Load())
	}
}

func TestIAMGlobalAdminPolicyGrantsApplicationAdmin(t *testing.T) {
	var authorizationCalls atomic.Int32
	var gotAction, gotResource string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/iam/authorization/authorize" {
			http.NotFound(w, r)
			return
		}
		authorizationCalls.Add(1)
		var request struct {
			Action   string `json:"action"`
			Resource string `json:"resource"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Fatal(err)
		}
		gotAction, gotResource = request.Action, request.Resource
		writeTestJSON(t, w, map[string]any{
			"status": "SUCCESS",
			"body":   map[string]any{"allowed": true, "decision": "Allow"},
		})
	}))
	defer server.Close()

	iam, err := NewIAMClient(IAMConfig{
		Issuer: server.URL + "/iam", ClientID: "dataflux", ClientSecret: "secret",
		RedirectURL: server.URL + "/callback", TenantName: "example", TenantID: "80",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sessions := NewMemorySessions(ctx)
	sessionToken, err := sessions.Create(ctx, &User{
		Provider: "iam", Subject: "user-1", Username: "alice",
		IAMAccessToken: "access-token", IAMTokenExpiry: time.Now().Add(time.Hour), IAMLoginFlow: "oauth",
	}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	guard := NewGuard(sessions, iam, time.Hour, false, false)
	req := httptest.NewRequest(http.MethodGet, "/api/tasks", nil)
	req.AddCookie(&http.Cookie{Name: SessionCookie, Value: sessionToken})
	recorder := httptest.NewRecorder()
	guard.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, ok := FromContext(r.Context())
		if !ok || !user.IsAdmin {
			t.Fatalf("global IAM policy did not grant application admin: %#v", user)
		}
		w.WriteHeader(http.StatusNoContent)
	})).ServeHTTP(recorder, req)

	if recorder.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusNoContent)
	}
	if authorizationCalls.Load() != 1 || gotAction != "dataflux:Admin" || gotResource != "urn:dataflux:*:dataflux/*" {
		t.Fatalf("calls=%d action=%q resource=%q", authorizationCalls.Load(), gotAction, gotResource)
	}
}

func TestRCDResolutionRequiresIAMAdmin(t *testing.T) {
	iamServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var permission authorizationRequest
		if err := json.NewDecoder(r.Body).Decode(&permission); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		allowed := r.Header.Get("Authorization") == "Bearer admin"
		if permission.Action != globalAdminAction || permission.Resource != "urn:dataflux:*:dataflux/*" {
			t.Errorf("unexpected recovery permission: %+v", permission)
		}
		decision := "Deny"
		if allowed {
			decision = "Allow"
		}
		writeTestJSON(t, w, map[string]any{"allowed": allowed, "decision": decision})
	}))
	defer iamServer.Close()
	sessions := NewMemorySessions(t.Context())
	guard := NewGuard(sessions, newTestIAMClient(t, iamServer.URL, false), time.Hour, false, false)
	handler := guard.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if u, ok := FromContext(r.Context()); !ok || !u.IsAdmin {
			t.Error("resolution reached handler without admin identity")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	for _, role := range []string{"admin", "user"} {
		token, err := sessions.Create(t.Context(), &User{Provider: "iam", Subject: role, Username: role,
			IAMAccessToken: role, IAMTokenExpiry: time.Now().Add(time.Hour)}, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		want := http.StatusForbidden
		if role == "admin" {
			want = http.StatusNoContent
		}
		req := httptest.NewRequest(http.MethodPost, "/api/shards/shard-1/resolve-rcd-assignment", nil)
		req.AddCookie(&http.Cookie{Name: SessionCookie, Value: token})
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Errorf("%s: got %d, want %d", role, rec.Code, want)
		}
	}
}

func TestAuthenticatedReadEndpointsResolveIAMAdmin(t *testing.T) {
	var allow atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/iam/authorization/authorize" {
			http.NotFound(w, r)
			return
		}
		decision := "Deny"
		if allow.Load() {
			decision = "Allow"
		}
		writeTestJSON(t, w, map[string]any{
			"status": "SUCCESS",
			"body":   map[string]any{"allowed": allow.Load(), "decision": decision},
		})
	}))
	defer server.Close()

	iam, err := NewIAMClient(IAMConfig{
		Issuer: server.URL + "/iam", ClientID: "dataflux", ClientSecret: "secret",
		RedirectURL: server.URL + "/callback", TenantName: "example", TenantID: "80",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sessions := NewMemorySessions(ctx)
	guard := NewGuard(sessions, iam, time.Hour, false, false)

	for _, admin := range []bool{true, false} {
		allow.Store(admin)
		subject := "user-admin"
		if !admin {
			subject = "user-plain"
		}
		sessionToken, err := sessions.Create(ctx, &User{
			Provider: "iam", Subject: subject, Username: subject,
			IAMAccessToken: "access-token", IAMTokenExpiry: time.Now().Add(time.Hour), IAMLoginFlow: "oauth",
		}, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range []string{"/api/remotes", "/api/remotes/r1", "/api/workers"} {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.AddCookie(&http.Cookie{Name: SessionCookie, Value: sessionToken})
			recorder := httptest.NewRecorder()
			guard.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				user, ok := FromContext(r.Context())
				if !ok || user.IsAdmin != admin {
					t.Fatalf("%s admin=%v: got user %#v", path, admin, user)
				}
				w.WriteHeader(http.StatusNoContent)
			})).ServeHTTP(recorder, req)
			if recorder.Code != http.StatusNoContent {
				t.Fatalf("%s admin=%v: status = %d", path, admin, recorder.Code)
			}
		}
	}
}

func TestSessionCookieIsPreferredOverBearer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sessions := NewMemorySessions(ctx)
	user := &User{Provider: "iam", Subject: "user-1", Username: "alice"}
	token, err := sessions.Create(ctx, user, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	guard := NewGuard(sessions, newTestIAMClient(t, "http://127.0.0.1:1", true), time.Hour, false, false)
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, _ := FromContext(r.Context())
		if got != user {
			t.Fatalf("cookie principal was not used: %#v", got)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.AddCookie(&http.Cookie{Name: SessionCookie, Value: token})
	req.Header.Set("Authorization", "Bearer invalid-token")
	recorder := httptest.NewRecorder()
	guard.Middleware(next).ServeHTTP(recorder, req)
	if recorder.Code != http.StatusNoContent {
		t.Fatalf("status = %d", recorder.Code)
	}
}

// 数据洞察和普通任务一样由 IAM 控制：菜单能力来自批查询，没有本地特例。
//
// 断言两个方向：IAM 拒绝时 insight 能力为 false（本地不会再强制打开），IAM 允许
// 时它们为 true。每次都用新的 IAM client 和 session，避免命中按 (subject, action,
// resource) 的决策缓存。
func TestInsightCapabilitiesComeFromIAM(t *testing.T) {
	cases := []struct {
		name         string
		allowInsight bool
		want         bool
	}{
		{name: "denied", allowInsight: false, want: false},
		{name: "granted", allowInsight: true, want: true},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/iam/authorization/batch-authorize" {
					http.NotFound(w, r)
					return
				}
				var body struct {
					Requests []authorizationRequest `json:"requests"`
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Errorf("decode batch request: %v", err)
					return
				}
				decisions := make([]map[string]any, 0, len(body.Requests))
				for _, req := range body.Requests {
					allow := test.allowInsight && strings.HasPrefix(req.Action, "dataflux_insight:")
					decision := "Deny"
					if allow {
						decision = "Allow"
					}
					decisions = append(decisions, map[string]any{"allowed": allow, "decision": decision})
				}
				writeTestJSON(t, w, map[string]any{"status": "SUCCESS", "body": decisions})
			}))
			defer server.Close()

			iam, err := NewIAMClient(IAMConfig{
				Issuer: server.URL + "/iam", ClientID: "dataflux", ClientSecret: "secret",
				RedirectURL: server.URL + "/callback", TenantName: "example", TenantID: "80",
			})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			sessions := NewMemorySessions(ctx)
			user := &User{
				Provider: "iam", Subject: "user-" + test.name, Username: "alice", DisplayName: "Alice",
				IAMAccessToken: "access-token", IAMRefreshToken: "refresh-token",
				IAMTokenExpiry: time.Now().Add(time.Hour), IAMLoginFlow: "oauth",
			}
			sessionToken, err := sessions.Create(ctx, user, time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			guard := NewGuard(sessions, iam, time.Hour, false, false)
			mux := http.NewServeMux()
			guard.RegisterRoutes(mux)

			req := httptest.NewRequest(http.MethodGet, "/api/auth/me", nil)
			req.AddCookie(&http.Cookie{Name: SessionCookie, Value: sessionToken})
			rec := httptest.NewRecorder()
			guard.Middleware(mux).ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d", rec.Code)
			}
			var body struct {
				Capabilities map[string]bool `json:"capabilities"`
			}
			if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"insight.list", "insight.create", "insight.read"} {
				if body.Capabilities[name] != test.want {
					t.Fatalf("%s = %v, want %v", name, body.Capabilities[name], test.want)
				}
			}
			if body.Capabilities["task.list"] {
				t.Fatal("task.list must stay denied: this fake only allows dataflux_insight:*")
			}
		})
	}
}

type iamAuthorizationCall struct {
	Action   string `json:"action"`
	Resource string `json:"resource"`
}

// iamAuthorizeTestServer answers both single and batch authorization calls. The
// allow function decides per action/resource; batch requests get one decision
// per element in order. All calls are recorded for assertions.
func iamAuthorizeTestServer(t *testing.T, allow func(action, resource string) bool) (*httptest.Server, *[]iamAuthorizationCall, *sync.Mutex) {
	t.Helper()
	var mu sync.Mutex
	var calls []iamAuthorizationCall
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/iam/authorization/authorize":
			var req iamAuthorizationCall
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode authorize request: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			mu.Lock()
			calls = append(calls, req)
			mu.Unlock()
			allowed := allow(req.Action, req.Resource)
			decision := "Deny"
			if allowed {
				decision = "Allow"
			}
			writeTestJSON(t, w, map[string]any{"status": "SUCCESS", "body": map[string]any{"allowed": allowed, "decision": decision}})
		case "/iam/authorization/batch-authorize":
			var body struct {
				Requests []iamAuthorizationCall `json:"requests"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode batch request: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			decisions := make([]map[string]any, 0, len(body.Requests))
			mu.Lock()
			for _, req := range body.Requests {
				calls = append(calls, req)
				allowed := allow(req.Action, req.Resource)
				decision := "Deny"
				if allowed {
					decision = "Allow"
				}
				decisions = append(decisions, map[string]any{"allowed": allowed, "decision": decision})
			}
			mu.Unlock()
			writeTestJSON(t, w, map[string]any{"status": "SUCCESS", "body": decisions})
		default:
			http.NotFound(w, r)
		}
	}))
	return server, &calls, &mu
}

func iamSessionForTest(t *testing.T, sessions SessionStore, subject string) string {
	t.Helper()
	token, err := sessions.Create(t.Context(), &User{
		Provider: "iam", Subject: subject, Username: subject, DisplayName: subject,
		IAMAccessToken: "access-" + subject, IAMRefreshToken: "refresh-" + subject,
		IAMTokenExpiry: time.Now().Add(time.Hour), IAMLoginFlow: "oauth",
	}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	return token
}

// Landing task-ID writes are resolved to the stored task type and authorised on
// dataflux_landing; task-scoped reads and the owner-controlled visibility
// toggle never consult IAM or the resolver.
func TestLandingTaskWritesAuthorizeOnLandingResource(t *testing.T) {
	taskTypes := map[string]string{"task-landing": "landing", "task-sync": "sync", "task-warmup": "warmup"}
	allowedBusiness := map[string]string{
		"dataflux_landing:Delete":  "urn:dataflux:*:dataflux_landing/task-landing",
		"dataflux_landing:Execute": "urn:dataflux:*:dataflux_landing/task-landing",
	}
	iamServer, calls, mu := iamAuthorizeTestServer(t, func(action, resource string) bool {
		if action == globalAdminAction {
			return false
		}
		want, ok := allowedBusiness[action]
		return ok && want == resource
	})
	defer iamServer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sessions := NewMemorySessions(ctx)
	guard := NewGuard(sessions, newTestIAMClient(t, iamServer.URL, false), time.Hour, false, false)
	var resolverCalls atomic.Int32
	var resolverErr atomic.Bool
	guard.SetTaskTypeResolver(func(_ context.Context, taskID string) (string, error) {
		resolverCalls.Add(1)
		if resolverErr.Load() {
			return "", context.DeadlineExceeded
		}
		return taskTypes[taskID], nil
	})
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if u, ok := FromContext(r.Context()); !ok || u.IsAdmin {
			t.Errorf("handler reached without expected non-admin user: %#v ok=%v", u, ok)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	handler := guard.Middleware(next)
	token := iamSessionForTest(t, sessions, "alice")
	request := func(method, path string) int {
		t.Helper()
		req := httptest.NewRequest(method, path, nil)
		req.AddCookie(&http.Cookie{Name: SessionCookie, Value: token})
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec.Code
	}
	lastBusinessCall := func() iamAuthorizationCall {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		for i := len(*calls) - 1; i >= 0; i-- {
			if (*calls)[i].Action != globalAdminAction {
				return (*calls)[i]
			}
		}
		t.Fatal("no business IAM authorization call recorded")
		return iamAuthorizationCall{}
	}

	for _, tc := range []struct {
		method, path string
		want         string
	}{
		{http.MethodDelete, "/api/tasks/task-landing", "dataflux_landing:Delete"},
		{http.MethodPost, "/api/tasks/task-landing/scan", "dataflux_landing:Execute"},
		{http.MethodPost, "/api/tasks/task-landing/stop", "dataflux_landing:Execute"},
	} {
		before := resolverCalls.Load()
		if code := request(tc.method, tc.path); code != http.StatusNoContent {
			t.Fatalf("%s %s status = %d, want 204 (landing IAM action %s allowed)", tc.method, tc.path, code, tc.want)
		}
		if resolverCalls.Load() != before+1 {
			t.Fatalf("%s %s resolver calls = %d, want 1", tc.method, tc.path, resolverCalls.Load()-before)
		}
		if got := lastBusinessCall(); got.Action != tc.want || got.Resource != "urn:dataflux:*:dataflux_landing/task-landing" {
			t.Fatalf("%s %s IAM request = %+v, want %s on dataflux_landing/task-landing", tc.method, tc.path, got, tc.want)
		}
	}

	// A landing write the policy does not grant gets 403, not the generic task
	// permission and not a pass.
	if code := request(http.MethodPatch, "/api/tasks/task-landing"); code != http.StatusForbidden {
		t.Fatalf("PATCH landing status = %d, want 403", code)
	}
	if got := lastBusinessCall(); got.Action != "dataflux_landing:Update" {
		t.Fatalf("PATCH landing IAM action = %q, want dataflux_landing:Update", got.Action)
	}

	// Non-landing task types keep dataflux_task:* and are denied by this policy.
	for _, tc := range []struct {
		method, path, wantAction, wantResource string
	}{
		{http.MethodDelete, "/api/tasks/task-sync", "dataflux_task:Delete", "urn:dataflux:*:dataflux_task/task-sync"},
		{http.MethodPost, "/api/tasks/task-sync/scan", "dataflux_task:Execute", "urn:dataflux:*:dataflux_task/task-sync"},
		{http.MethodDelete, "/api/tasks/task-warmup", "dataflux_task:Delete", "urn:dataflux:*:dataflux_task/task-warmup"},
		{http.MethodDelete, "/api/tasks/task-missing", "dataflux_task:Delete", "urn:dataflux:*:dataflux_task/task-missing"},
	} {
		if code := request(tc.method, tc.path); code != http.StatusForbidden {
			t.Fatalf("%s %s status = %d, want 403", tc.method, tc.path, code)
		}
		if got := lastBusinessCall(); got.Action != tc.wantAction || got.Resource != tc.wantResource {
			t.Fatalf("%s %s IAM request = %+v, want %s on %s", tc.method, tc.path, got, tc.wantAction, tc.wantResource)
		}
	}

	// Task-scoped reads and owner-controlled visibility are decided by handlers:
	// the Guard must not call the resolver or IAM for a business action.
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/api/tasks/task-landing"},
		{http.MethodGet, "/api/tasks/task-landing/shards"},
		{http.MethodGet, "/api/tasks?task_type=landing"},
		{http.MethodPut, "/api/tasks/task-landing/visibility"},
	} {
		before := resolverCalls.Load()
		mu.Lock()
		callsBefore := len(*calls)
		mu.Unlock()
		if code := request(tc.method, tc.path); code != http.StatusNoContent {
			t.Fatalf("%s %s status = %d, want 204", tc.method, tc.path, code)
		}
		if resolverCalls.Load() != before {
			t.Fatalf("%s %s resolved task type for a task-scoped request", tc.method, tc.path)
		}
		mu.Lock()
		for _, call := range (*calls)[callsBefore:] {
			if call.Action != globalAdminAction {
				t.Fatalf("%s %s issued business IAM authorization %+v", tc.method, tc.path, call)
			}
		}
		mu.Unlock()
	}

	// Resolver failure fails closed with 503 rather than falling back to a
	// generic task permission (which would consult the wrong resource).
	resolverErr.Store(true)
	mu.Lock()
	callsBeforeFailure := len(*calls)
	mu.Unlock()
	if code := request(http.MethodDelete, "/api/tasks/task-landing"); code != http.StatusServiceUnavailable {
		t.Fatalf("resolver failure status = %d, want 503", code)
	}
	mu.Lock()
	for _, call := range (*calls)[callsBeforeFailure:] {
		if call.Action == "dataflux_task:Delete" {
			t.Fatal("resolver failure fell back to dataflux_task:Delete")
		}
	}
	mu.Unlock()
}

// Landing menu capabilities come from the ordinary IAM batch. A normal user
// with only Read/List sees the landing page but no create/delete/execute/update;
// an openapi user with the five actions gets those five but not Update.
func TestLandingCapabilitiesComeFromIAM(t *testing.T) {
	cases := []struct {
		name   string
		grants []string
		want   map[string]bool
	}{
		{
			name:   "ordinary read only",
			grants: []string{"dataflux_landing:Read", "dataflux_landing:List"},
			want: map[string]bool{
				"landing.list": true, "landing.read": true, "landing.create": false,
				"landing.delete": false, "landing.execute": false, "landing.update": false,
			},
		},
		{
			name:   "openapi five actions",
			grants: []string{"dataflux_landing:Create", "dataflux_landing:Read", "dataflux_landing:List", "dataflux_landing:Delete", "dataflux_landing:Execute"},
			want: map[string]bool{
				"landing.list": true, "landing.read": true, "landing.create": true,
				"landing.delete": true, "landing.execute": true, "landing.update": false,
			},
		},
		{
			name:   "operations with update",
			grants: []string{"dataflux_landing:Create", "dataflux_landing:Read", "dataflux_landing:List", "dataflux_landing:Update", "dataflux_landing:Delete", "dataflux_landing:Execute"},
			want: map[string]bool{
				"landing.list": true, "landing.read": true, "landing.create": true,
				"landing.delete": true, "landing.execute": true, "landing.update": true,
			},
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			grants := map[string]bool{}
			for _, g := range test.grants {
				grants[g] = true
			}
			server, _, _ := iamAuthorizeTestServer(t, func(action, resource string) bool {
				if action == globalAdminAction || !strings.HasPrefix(action, "dataflux_landing:") {
					return false
				}
				return grants[action] && strings.HasPrefix(resource, "urn:dataflux:*:dataflux_landing/")
			})
			defer server.Close()
			iam, err := NewIAMClient(IAMConfig{
				Issuer: server.URL + "/iam", ClientID: "dataflux", ClientSecret: "secret",
				RedirectURL: server.URL + "/callback", TenantName: "example", TenantID: "80",
			})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			sessions := NewMemorySessions(ctx)
			guard := NewGuard(sessions, iam, time.Hour, false, false)
			mux := http.NewServeMux()
			guard.RegisterRoutes(mux)
			token := iamSessionForTest(t, sessions, "landing-"+test.name)

			req := httptest.NewRequest(http.MethodGet, "/api/auth/me", nil)
			req.AddCookie(&http.Cookie{Name: SessionCookie, Value: token})
			rec := httptest.NewRecorder()
			guard.Middleware(mux).ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d", rec.Code)
			}
			var body struct {
				Capabilities map[string]bool `json:"capabilities"`
			}
			if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			for name, want := range test.want {
				if got := body.Capabilities[name]; got != want {
					t.Errorf("%s = %v, want %v", name, got, want)
				}
			}
			if body.Capabilities["task.delete"] {
				t.Error("task.delete must stay denied: this fake only grants dataflux_landing actions")
			}
			// The declared capability comes from IAM: a role that does not grant
			// landing.update must not get the update UI capability.
			if _, declared := body.Capabilities["landing.update"]; !declared {
				t.Error("landing.update capability is missing from /api/auth/me")
			}
		})
	}
}

// The shard-retry handler adds a second, parent-task-type-specific gate on top
// of the route permission: Guard.AuthorizeTaskAction checks the parent task's
// Create action on the resource named by the task's ID. Admins pass without a
// business call; non-IAM identities are denied; IAM failures are surfaced so
// the handler can fail closed.
func TestGuardAuthorizeTaskActionUsesTaskTypeResource(t *testing.T) {
	iamServer, calls, mu := iamAuthorizeTestServer(t, func(action, resource string) bool {
		if action == globalAdminAction {
			return false
		}
		return action == "dataflux_landing:Create" && resource == "urn:dataflux:*:dataflux_landing/task-landing"
	})
	defer iamServer.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	guard := NewGuard(NewMemorySessions(ctx), newTestIAMClient(t, iamServer.URL, false), time.Hour, false, false)
	user := &User{Provider: "iam", Subject: "alice", Username: "alice", IAMAccessToken: "access-alice", IAMLoginFlow: "password"}

	if allowed, err := guard.AuthorizeTaskAction(ctx, nil, user, &model.Task{ID: "task-landing", TaskType: model.TaskTypeLanding}, "Create"); err != nil || !allowed {
		t.Fatalf("landing Create = %v, %v; want allowed", allowed, err)
	}
	mu.Lock()
	if len(*calls) == 0 {
		mu.Unlock()
		t.Fatal("no IAM authorization call")
	}
	got := (*calls)[len(*calls)-1]
	mu.Unlock()
	if got.Action != "dataflux_landing:Create" || got.Resource != "urn:dataflux:*:dataflux_landing/task-landing" {
		t.Fatalf("IAM call = %+v", got)
	}
	// A non-landing parent keeps the generic task resource and is denied by
	// this policy (it only grants landing Create).
	if allowed, err := guard.AuthorizeTaskAction(ctx, nil, user, &model.Task{ID: "task-sync", TaskType: model.TaskTypeSync}, "Create"); err != nil || allowed {
		t.Fatalf("sync Create = %v, %v; want denied without error", allowed, err)
	}
	// Admins bypass the ancillary check entirely.
	before := len(*calls)
	if allowed, err := guard.AuthorizeTaskAction(ctx, nil, &User{Username: "root", IsAdmin: true}, &model.Task{ID: "x", TaskType: model.TaskTypeSync}, "Create"); err != nil || !allowed {
		t.Fatalf("admin Create = %v, %v", allowed, err)
	}
	if len(*calls) != before {
		t.Fatalf("admin check consulted IAM")
	}
	// A non-IAM identity is denied; a task with no type is denied.
	if allowed, _ := guard.AuthorizeTaskAction(ctx, nil, &User{Username: "legacy"}, &model.Task{ID: "x", TaskType: model.TaskTypeLanding}, "Create"); allowed {
		t.Fatal("legacy user without IAM was allowed")
	}
	if allowed, _ := guard.AuthorizeTaskAction(ctx, nil, user, &model.Task{ID: "x"}, "Create"); allowed {
		t.Fatal("task without type was allowed")
	}
	// An IAM failure is returned as an error (handler maps it to 503).
	failing := NewGuard(NewMemorySessions(ctx), newTestIAMClient(t, "http://127.0.0.1:1", false), time.Hour, false, false)
	if allowed, err := failing.AuthorizeTaskAction(ctx, nil, user, &model.Task{ID: "task-landing", TaskType: model.TaskTypeLanding}, "Create"); err == nil || allowed {
		t.Fatalf("IAM failure = %v, %v; want error and denial", allowed, err)
	}
}

// A successful IAM token refresh happens before the authorization call. If
// that call then fails, the rotated refresh token must still be saved to the
// session: IAM refresh tokens are single-use, so discarding the pair leaves the
// session replaying a spent token and all later requests fail until re-login.
func TestAuthorizeTaskActionPersistsRefreshedTokenWhenAuthorizeFails(t *testing.T) {
	var server *httptest.Server
	var authorizeCalls atomic.Int32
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
			authorizeCalls.Add(1)
			if got := r.Header.Get("Authorization"); got != "Bearer new-access" {
				t.Errorf("authorization used stale token %q", got)
			}
			http.Error(w, "authorization backend down", http.StatusInternalServerError)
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
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sessions := NewMemorySessions(ctx)
	stored := &User{
		Provider: "iam", Subject: "sub", Username: "alice",
		IAMAccessToken: "old", IAMRefreshToken: "refresh",
		IAMTokenExpiry: time.Now().Add(-time.Minute), IAMLoginFlow: "oauth",
	}
	token, err := sessions.Create(ctx, stored, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	guard := NewGuard(sessions, client, time.Hour, false, false)
	req := httptest.NewRequest(http.MethodPost, "/api/shards/shard-1/retry", nil)
	req.AddCookie(&http.Cookie{Name: SessionCookie, Value: token})
	// Deliberately pass a copy, not the pointer stored in the session, so the
	// assertion below only passes if the middleware called sessions.Update.
	caller := *stored
	allowed, aerr := guard.AuthorizeTaskAction(ctx, req, &caller, &model.Task{ID: "task-landing", TaskType: model.TaskTypeLanding}, "Create")
	if aerr == nil || allowed {
		t.Fatalf("AuthorizeTaskAction = %v, %v; want an IAM error after the refresh", allowed, aerr)
	}
	if authorizeCalls.Load() == 0 {
		t.Fatal("authorization endpoint was never called after the refresh")
	}
	got, ok := sessions.Lookup(ctx, token)
	if !ok {
		t.Fatal("session disappeared")
	}
	if got.IAMAccessToken != "new-access" || got.IAMRefreshToken != "new-refresh" {
		t.Fatalf("refreshed tokens were not persisted: access=%q refresh=%q", got.IAMAccessToken, got.IAMRefreshToken)
	}
}

// The capability batch has the same refresh-then-error ordering; a failure of
// the batch-authorize call after a successful refresh must not drop the new
// tokens either.
func TestCapabilitiesForUserPersistsRefreshedTokenWhenBatchFails(t *testing.T) {
	var server *httptest.Server
	var batchCalls atomic.Int32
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
		case "/iam/authorization/batch-authorize":
			batchCalls.Add(1)
			if got := r.Header.Get("Authorization"); got != "Bearer new-access" {
				t.Errorf("batch authorization used stale token %q", got)
			}
			http.Error(w, "batch authorization backend down", http.StatusInternalServerError)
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
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sessions := NewMemorySessions(ctx)
	stored := &User{
		Provider: "iam", Subject: "sub", Username: "alice",
		IAMAccessToken: "old", IAMRefreshToken: "refresh",
		IAMTokenExpiry: time.Now().Add(-time.Minute), IAMLoginFlow: "oauth",
	}
	token, err := sessions.Create(ctx, stored, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	guard := NewGuard(sessions, client, time.Hour, false, false)
	req := httptest.NewRequest(http.MethodGet, "/api/auth/me", nil)
	req.AddCookie(&http.Cookie{Name: SessionCookie, Value: token})
	caller := *stored
	capabilities, aerr := guard.capabilitiesForUser(ctx, req, &caller)
	if aerr == nil || capabilities != nil {
		t.Fatalf("capabilitiesForUser = %v, %v; want an IAM error after the refresh", capabilities, aerr)
	}
	if batchCalls.Load() == 0 {
		t.Fatal("batch authorization endpoint was never called after the refresh")
	}
	got, ok := sessions.Lookup(ctx, token)
	if !ok {
		t.Fatal("session disappeared")
	}
	if got.IAMAccessToken != "new-access" || got.IAMRefreshToken != "new-refresh" {
		t.Fatalf("refreshed tokens were not persisted: access=%q refresh=%q", got.IAMAccessToken, got.IAMRefreshToken)
	}
}
