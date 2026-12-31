package auth

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/observability"
	"go.uber.org/zap"
)

// Guard bundles the pieces the API layer needs to authenticate a request and
// expose login/logout endpoints. Authentication may only be bypassed through
// the explicit disabled mode configured at startup.
type Guard struct {
	sessions          SessionStore
	iam               *IAMClient
	ttl               time.Duration
	eventStreamMaxAge time.Duration
	secure            bool
	disabled          bool
	feishuEnabled     bool
	anonymousEmail    string
	// maxShardsPerWorkerLimit is the largest per-task shard limit a non-admin may
	// set, mirrored from the server config so /api/auth/me can tell the console
	// how many options to render. Zero means the server did not inject one.
	maxShardsPerWorkerLimit int
	// consoleMaxShardsPerWorker is the fixed ceiling the console offers, injected
	// rather than hardcoded here so the value lives in one place. Zero means the
	// caller did not inject it, in which case the admin branch falls back to the
	// user limit.
	consoleMaxShardsPerWorker int
	// taskTypeResolver resolves the stored type for a task-ID write so landing
	// tasks are authorised on dataflux_landing instead of dataflux_task.
	// Returning an error fails closed (503) rather than falling back to the
	// generic task permission.
	taskTypeResolver func(ctx context.Context, taskID string) (string, error)
}

const defaultEventStreamMaxAge = 5 * time.Minute

// SetFeishuEnabled advertises the task creation Feishu notification switch.
// Call before serving requests.
func (g *Guard) SetFeishuEnabled(enabled bool) {
	g.feishuEnabled = enabled
}

// SetAnonymousEmail sets the contact address of the disabled-mode anonymous
// administrator. Call before serving requests.
func (g *Guard) SetAnonymousEmail(email string) {
	g.anonymousEmail = strings.TrimSpace(email)
}

// SetShardLimits records the two shard-limit ceilings /api/auth/me reports to the
// console: the largest value a non-admin may set, and the fixed ceiling the
// console offers. Enforcement happens in the API layer, not here; auth only
// advertises them. Call before serving requests.
func (g *Guard) SetShardLimits(userLimit, consoleLimit int) {
	if userLimit < 0 {
		userLimit = 0
	}
	if consoleLimit < 0 {
		consoleLimit = 0
	}
	g.maxShardsPerWorkerLimit = userLimit
	g.consoleMaxShardsPerWorker = consoleLimit
}

// SetTaskTypeResolver injects the task-type lookup used for task-ID writes.
// Call before serving requests.
func (g *Guard) SetTaskTypeResolver(resolve func(ctx context.Context, taskID string) (string, error)) {
	g.taskTypeResolver = resolve
}

// AuthorizeTaskAction re-checks a task-scoped business action for the current
// user. It exists for handlers that enforce an additional task-level gate
// beyond the route permission (for example a shard retry must also require the
// parent task's Create action). Admins are always allowed. A non-IAM identity
// is denied, and an IAM error is returned so the handler can fail closed (503).
func (g *Guard) AuthorizeTaskAction(ctx context.Context, r *http.Request, user *User, task *model.Task, action string) (bool, error) {
	if user == nil {
		return false, nil
	}
	if user.IsAdmin {
		return true, nil
	}
	if g == nil || g.iam == nil || user.Provider != "iam" {
		return false, nil
	}
	if task == nil {
		return false, nil
	}
	resourceType := "dataflux_task"
	switch task.TaskType {
	case "", model.TaskTypeSync:
		resourceType = "dataflux_task"
	case model.TaskTypeLanding:
		resourceType = "dataflux_landing"
	case model.TaskTypeWarmup:
		resourceType = "dataflux_warmup"
	case model.TaskTypeInsight:
		resourceType = "dataflux_insight"
	default:
		return false, nil
	}
	allowed, updated, err := g.iam.Authorize(ctx, user, resourceType+":"+action, g.iam.cfg.resource(resourceType, task.ID))
	// Persist a refreshed token even when the subsequent authorization call
	// failed: IAM may have already rotated the refresh token, and dropping the
	// new pair here would leave the session replaying a spent refresh token.
	// This matches authorizeRequest's ordering.
	if updated && r != nil && g.sessions != nil {
		if token, _ := g.sessionFromRequest(r); token != "" {
			if updateErr := g.sessions.Update(ctx, token, user); updateErr != nil {
				return false, fmt.Errorf("persist refreshed IAM token: %w", updateErr)
			}
		}
	}
	if err != nil {
		return false, err
	}
	return allowed, nil
}

// NewGuard wires IAM authentication and the configured session store.
func NewGuard(sessions SessionStore, iam *IAMClient, ttl time.Duration, secureCookie, disabled bool) *Guard {
	if ttl <= 0 {
		ttl = DefaultSessionTTL
	}
	return &Guard{
		sessions: sessions, iam: iam, ttl: ttl,
		eventStreamMaxAge: defaultEventStreamMaxAge,
		secure:            secureCookie, disabled: disabled,
	}
}

// Middleware wraps next so that any request outside the always-open paths
// must present a valid dm_session cookie. Missing/expired sessions receive a
// 401 for APIs; browser requests go directly to IAM in SSO-only deployments.
func (g *Guard) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if g.disabled {
			r = r.WithContext(WithUser(r.Context(), anonymousAdmin(g.anonymousEmail)))
			next.ServeHTTP(w, r)
			return
		}
		if r.URL.Path == "/login" && g.iam != nil && g.iam.OAuthEnabled() && r.URL.Query().Get("error") == "" {
			if _, user := g.sessionFromRequest(r); user != nil {
				http.Redirect(w, r, "/", http.StatusFound)
			} else {
				http.Redirect(w, r, "/api/auth/iam/login", http.StatusFound)
			}
			return
		}
		if isOpenPath(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}
		sessionToken, u, authErr := g.principalFromRequest(r)
		if authErr != nil {
			logAuthFailure(r.Context(), "bearer", http.StatusUnauthorized, authErr)
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		if u == nil {
			g.deny(w, r)
			return
		}
		u, err := g.authorizeRequest(r, sessionToken, u)
		if err != nil {
			if errors.Is(err, errIAMDenied) {
				writeJSON(w, http.StatusForbidden, map[string]string{"error": "forbidden"})
			} else {
				observability.RecordRequestError(r.Context(), logging.WithErrorStage("authorization", err))
				writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "authorization service unavailable"})
			}
			return
		}
		r = r.WithContext(WithUser(r.Context(), u))
		if isEventStream(r) && g.eventStreamMaxAge > 0 {
			ctx, cancel := context.WithTimeout(r.Context(), g.eventStreamMaxAge)
			defer cancel()
			r = r.WithContext(ctx)
		}
		next.ServeHTTP(w, r)
	})
}

func anonymousAdmin(email string) *User {
	return &User{
		Provider:    "anonymous",
		Subject:     "anonymous",
		Username:    "anonymous",
		DisplayName: "Anonymous",
		Email:       email,
		IsAdmin:     true,
	}
}

func isEventStream(r *http.Request) bool {
	return r.Method == http.MethodGet && r.URL.Path == "/api/events" && r.URL.Query().Get("probe") != "1"
}

func (g *Guard) userFromRequest(r *http.Request) *User {
	_, user := g.sessionFromRequest(r)
	return user
}

func (g *Guard) principalFromRequest(r *http.Request) (string, *User, error) {
	if token, user := g.sessionFromRequest(r); user != nil {
		if user.Provider != "iam" {
			_ = g.sessions.Revoke(r.Context(), token)
			return "", nil, nil
		}
		return token, user, nil
	}
	authorization := strings.TrimSpace(r.Header.Get("Authorization"))
	if authorization == "" {
		return "", nil, nil
	}
	scheme, token, ok := strings.Cut(authorization, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || strings.TrimSpace(token) == "" {
		return "", nil, fmt.Errorf("invalid Authorization header")
	}
	if g.iam == nil || !g.iam.BearerAuthEnabled() {
		return "", nil, fmt.Errorf("IAM bearer authentication is disabled")
	}
	user, err := g.iam.AuthenticateBearer(r.Context(), strings.TrimSpace(token))
	if err != nil {
		return "", nil, err
	}
	return "", user, nil
}

func (g *Guard) sessionFromRequest(r *http.Request) (string, *User) {
	c, err := r.Cookie(SessionCookie)
	if err != nil || c.Value == "" {
		return "", nil
	}
	u, ok := g.sessions.Lookup(r.Context(), c.Value)
	if !ok {
		return "", nil
	}
	return c.Value, u
}

func (g *Guard) authorizeRequest(r *http.Request, sessionToken string, user *User) (*User, error) {
	if !strings.HasPrefix(r.URL.Path, "/api/") || r.URL.Path == "/api/auth/logout" {
		return user, nil
	}
	if r.URL.Path == "/api/auth/me" {
		clone := *user
		return g.enrichIAMAdmin(r, sessionToken, &clone, false)
	}
	// The Swagger UI page is served under /api/docs. It is just the rendered
	// HTML/JS viewer; every call it makes to a real endpoint still goes through
	// its own authorization. Open it to any authenticated user.
	if r.URL.Path == "/api/docs" {
		return user, nil
	}
	// Events are open to all authenticated users. Handlers filter task events
	// by ownership or public visibility; admins retain access to all events.
	if r.URL.Path == "/api/events" {
		clone := *user
		return g.enrichIAMAdmin(r, sessionToken, &clone, false)
	}
	permission, ok := permissionForRequest(r)
	if !ok {
		return nil, errIAMDenied
	}
	// Task-ID writes carry no task type in the URL. Resolve the stored type
	// and let landing tasks use dataflux_landing actions. Task-scoped routes
	// (reads and owner-controlled visibility, same as sync) skip IAM and are
	// decided by the handlers, so they need no lookup.
	if g.taskTypeResolver != nil && permission.ResourceType == "dataflux_task" &&
		permission.ResourceID != "" && permission.ResourceID != "*" && !permission.TaskScoped {
		taskType, err := g.taskTypeResolver(r.Context(), permission.ResourceID)
		if err != nil {
			return nil, fmt.Errorf("resolve task type for authorization: %w", err)
		}
		if taskType == "landing" {
			permission = landingTaskPermission(r, permission)
		}
	}
	if permission.TaskScoped {
		clone := *user
		return g.enrichIAMAdmin(r, sessionToken, &clone, false)
	}
	// Read-only endpoints that feed the task creation form (workers, remotes,
	// regions, browse) are open to any authenticated user. IAM does not grant
	// normal users these Read permissions, so an authorization check would deny
	// them. Management pages stay gated by UI capabilities. Admin status is still
	// resolved (best-effort) because handlers return fuller views to admins.
	if permission.AuthenticatedRead {
		clone := *user
		return g.enrichIAMAdmin(r, sessionToken, &clone, false)
	}
	if user.Provider != "iam" {
		return nil, errIAMDenied
	}
	if g.iam == nil {
		return nil, fmt.Errorf("IAM session found but IAM is not configured")
	}
	clone := *user
	user = &clone
	user, err := g.enrichIAMAdmin(r, sessionToken, user, true)
	if err != nil {
		return nil, err
	}
	if user.IsAdmin {
		return user, nil
	}
	allowed, updated, err := g.iam.Authorize(r.Context(), user, permission.Action, g.iam.cfg.resource(permission.ResourceType, permission.ResourceID))
	if updated && sessionToken != "" {
		if updateErr := g.sessions.Update(r.Context(), sessionToken, user); updateErr != nil {
			return nil, fmt.Errorf("persist refreshed IAM token: %w", updateErr)
		}
	}
	if err != nil {
		return nil, err
	}
	if !allowed {
		return nil, errIAMDenied
	}
	if permission.AdminBridge {
		clone := *user
		clone.IsAdmin = true
		return &clone, nil
	}
	return user, nil
}

func (g *Guard) enrichIAMAdmin(r *http.Request, sessionToken string, user *User, failOnError bool) (*User, error) {
	if user.Provider != "iam" || user.IsAdmin || g.iam == nil {
		return user, nil
	}
	allowed, updated, err := g.iam.Authorize(r.Context(), user, globalAdminAction, g.iam.cfg.resource("dataflux", "*"))
	if updated && sessionToken != "" {
		if updateErr := g.sessions.Update(r.Context(), sessionToken, user); updateErr != nil {
			return nil, fmt.Errorf("persist refreshed IAM token: %w", updateErr)
		}
	}
	if err != nil {
		if failOnError {
			return nil, err
		}
		return user, nil
	}
	if allowed {
		clone := *user
		clone.IsAdmin = true
		return &clone, nil
	}
	return user, nil
}

func (g *Guard) deny(w http.ResponseWriter, r *http.Request) {
	// API clients get a machine-readable 401. Browser page loads enter IAM
	// immediately when it is the only configured interactive login provider.
	if strings.HasPrefix(r.URL.Path, "/api/") {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	if g.iam != nil && g.iam.OAuthEnabled() {
		http.Redirect(w, r, "/api/auth/iam/login", http.StatusFound)
		return
	}
	writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "IAM authentication is not configured"})
}

// isOpenPath returns true for endpoints served without a session (login
// itself, health check, static assets, and the login HTML page).
func isOpenPath(p string) bool {
	switch p {
	case "/healthz", "/readyz", "/api/auth/iam/login", "/api/auth/iam/callback", "/login", "/api/tokens",
		"/api/docs", "/openapi", "/openapi.json", "/openapi.yaml", "/api/version":
		return true
	}
	if strings.HasPrefix(p, "/static/") {
		return true
	}
	return false
}

// ─────────────────────────── HTTP handlers ─────────────────────────

// RegisterRoutes attaches IAM OAuth, logout and identity endpoints. Logout and
// /me require an authenticated DataFlux session.
func (g *Guard) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/auth/iam/login", g.handleIAMLogin)
	mux.HandleFunc("GET /api/auth/iam/callback", g.handleIAMCallback)
	mux.HandleFunc("POST /api/auth/logout", g.handleLogout)
	mux.HandleFunc("GET /api/auth/me", g.handleMe)
}

const (
	oauthStateCookie    = "dm_oauth_state"
	oauthVerifierCookie = "dm_oauth_verifier"
)

func (g *Guard) handleIAMLogin(w http.ResponseWriter, r *http.Request) {
	if g.disabled || g.iam == nil || !g.iam.OAuthEnabled() {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "IAM authentication is not configured"})
		return
	}
	state, err := randomURLToken(32)
	if err != nil {
		observability.RecordRequestError(r.Context(), logging.WithErrorStage("oauth_state", err))
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "create OAuth state failed"})
		return
	}
	verifier, err := randomURLToken(48)
	if err != nil {
		observability.RecordRequestError(r.Context(), logging.WithErrorStage("pkce_verifier", err))
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "create PKCE verifier failed"})
		return
	}
	challengeBytes := sha256.Sum256([]byte(verifier))
	challenge := base64.RawURLEncoding.EncodeToString(challengeBytes[:])
	secure := g.secure || r.TLS != nil
	http.SetCookie(w, &http.Cookie{Name: oauthStateCookie, Value: state, Path: "/api/auth/iam", MaxAge: 600, HttpOnly: true, Secure: secure, SameSite: http.SameSiteLaxMode})
	http.SetCookie(w, &http.Cookie{Name: oauthVerifierCookie, Value: verifier, Path: "/api/auth/iam", MaxAge: 600, HttpOnly: true, Secure: secure, SameSite: http.SameSiteLaxMode})
	authorizationURL, err := g.iam.AuthorizationURL(r.Context(), state, challenge)
	if err != nil {
		observability.RecordRequestError(r.Context(), logging.WithErrorStage("authorization_url", err))
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "IAM is unavailable"})
		return
	}
	http.Redirect(w, r, authorizationURL, http.StatusFound)
}

func (g *Guard) handleIAMCallback(w http.ResponseWriter, r *http.Request) {
	if g.disabled || g.iam == nil || !g.iam.OAuthEnabled() {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "IAM authentication is not configured"})
		return
	}
	if oauthError := r.URL.Query().Get("error"); oauthError != "" {
		logAuthFailure(r.Context(), "oauth_callback", http.StatusFound, errIAMDenied)
		http.Redirect(w, r, "/login?error=iam", http.StatusFound)
		return
	}
	stateCookie, stateErr := r.Cookie(oauthStateCookie)
	verifierCookie, verifierErr := r.Cookie(oauthVerifierCookie)
	state := r.URL.Query().Get("state")
	if stateErr != nil || verifierErr != nil || state == "" || subtle.ConstantTimeCompare([]byte(stateCookie.Value), []byte(state)) != 1 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid OAuth state"})
		return
	}
	secure := g.secure || r.TLS != nil
	clearCookie := func(name string) {
		http.SetCookie(w, &http.Cookie{Name: name, Value: "", Path: "/api/auth/iam", MaxAge: -1, HttpOnly: true, Secure: secure, SameSite: http.SameSiteLaxMode})
	}
	clearCookie(oauthStateCookie)
	clearCookie(oauthVerifierCookie)
	code := r.URL.Query().Get("code")
	if code == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "authorization code is missing"})
		return
	}
	user, err := g.iam.ExchangeCode(r.Context(), code, verifierCookie.Value)
	if err != nil {
		logAuthFailure(r.Context(), "oauth_exchange", http.StatusFound, err)
		http.Redirect(w, r, "/login?error=iam", http.StatusFound)
		return
	}
	token, err := g.sessions.Create(r.Context(), user, g.ttl)
	if err != nil {
		observability.RecordRequestError(r.Context(), logging.WithErrorStage("session_create", err))
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "session create failed"})
		return
	}
	g.setSessionCookie(w, r, token)
	http.Redirect(w, r, "/", http.StatusFound)
}

func randomURLToken(size int) (string, error) {
	token, err := newTokenBytes(size)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(token), nil
}

type passwordTokenError struct {
	status  int
	message string
}

func (e *passwordTokenError) Error() string { return e.message }

type passwordTokenResult struct {
	Code         int    `json:"code" doc:"0 on success"`
	RequestID    string `json:"requestID" doc:"Echo of the X-Request-ID header"`
	TokenType    string `json:"token_type" doc:"Always Bearer"`
	AccessToken  string `json:"access_token" doc:"IAM access token; send as Authorization: Bearer &lt;token&gt;"`
	RefreshToken string `json:"refresh_token" doc:"IAM refresh token for iam /auth/token/refresh"`
	ExpiresIn    int64  `json:"expires_in" doc:"Seconds until access_token expires"`
}

// PasswordLoginToken proxies iam POST /auth/login and returns the IAM
// tokens unchanged. DataFlux keeps no state: the access token is verified on
// every request (signature, iss, exp, aud allowlist, tenant) and every
// business API is still authorized by IAM ABAC for the token's user. The
// token is checked here too so a deployment that does not trust the login
// client's audience fails at login instead of on the first API call.
// requestID is echoed back verbatim and may be empty.
func (g *Guard) PasswordLoginToken(ctx context.Context, username, password, requestID string) (*passwordTokenResult, error) {
	if username == "" || password == "" {
		return nil, &passwordTokenError{status: http.StatusBadRequest, message: "username and password are required"}
	}
	if !g.iam.Enabled() {
		return nil, &passwordTokenError{status: http.StatusUnauthorized, message: "IAM authentication is not configured"}
	}
	result, err := g.iam.PasswordLogin(ctx, username, password)
	if err != nil {
		logAuthFailure(ctx, "password_login", http.StatusUnauthorized, err)
		return nil, &passwordTokenError{status: http.StatusUnauthorized, message: "invalid username or password"}
	}
	if _, err := g.iam.AuthenticateBearer(ctx, result.AccessToken); err != nil {
		logAuthFailure(ctx, "password_token", http.StatusBadGateway, err)
		return nil, &passwordTokenError{status: http.StatusBadGateway, message: "IAM login token is not accepted by this deployment; check bearer_auth_enabled, bearer_audiences and tenant_id"}
	}
	logging.FromContext(ctx).Info("auth: IAM password login succeeded", zap.String("username", username))
	return &passwordTokenResult{
		Code:         0,
		RequestID:    requestID,
		TokenType:    "Bearer",
		AccessToken:  result.AccessToken,
		RefreshToken: result.RefreshToken,
		ExpiresIn:    result.ExpiresIn,
	}, nil
}

func (g *Guard) handleLogout(w http.ResponseWriter, r *http.Request) {
	user := g.userFromRequest(r)
	logoutURL := ""
	if user != nil && user.Provider == "iam" && g.iam != nil {
		g.iam.ClearUserCache(user.Subject)
		if value, err := g.iam.LogoutURL(r.Context(), user); err == nil {
			logoutURL = value
		} else {
			logAuthFailure(r.Context(), "logout_url", http.StatusOK, err)
		}
	}
	if c, err := r.Cookie(SessionCookie); err == nil && c.Value != "" {
		_ = g.sessions.Revoke(r.Context(), c.Value)
	}
	http.SetCookie(w, &http.Cookie{
		Name:     SessionCookie,
		Value:    "",
		Path:     "/",
		Expires:  time.Unix(0, 0),
		MaxAge:   -1,
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   g.secure || r.TLS != nil,
	})
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "logout_url": logoutURL})
}

func (g *Guard) setSessionCookie(w http.ResponseWriter, r *http.Request, token string) {
	http.SetCookie(w, &http.Cookie{
		Name:     SessionCookie,
		Value:    token,
		Path:     "/",
		Expires:  time.Now().Add(g.ttl),
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   g.secure || r.TLS != nil,
	})
}

func (g *Guard) handleMe(w http.ResponseWriter, r *http.Request) {
	u, ok := FromContext(r.Context())
	if !ok {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	capabilities, err := g.capabilitiesForUser(r.Context(), r, u)
	capabilitiesAvailable := err == nil
	if err != nil {
		// Identity remains valid when the optional UI capability query is
		// unavailable. Business APIs still fail closed in their own middleware.
		logAuthFailure(r.Context(), "ui_capabilities", http.StatusOK, err)
		capabilities = map[string]bool{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"user": u, "auth_enabled": !g.disabled, "capabilities": capabilities,
		"capabilities_available": capabilitiesAvailable,
		"ownership_id":           u.OwnershipID(),
		"email":                  u.ContactEmail(),
		"feishu_enabled":         g.feishuEnabled && u.ContactEmail() != "",
		// console_max_shards_per_worker is how many options the console should
		// render, not what the caller may set through the API: an admin may set
		// more, but the console offers a fixed list.
		"console_max_shards_per_worker": g.consoleMaxFor(u),
	})
}

// consoleMaxFor returns the largest option the console should offer this user.
// Admins get at least the console's own maximum, and never less than a non-admin:
// a deployment that raises the user limit above it would otherwise leave admins
// with a narrower list than ordinary users.
func (g *Guard) consoleMaxFor(u *User) int {
	userLimit := g.maxShardsPerWorkerLimit
	consoleMax := g.consoleMaxShardsPerWorker
	// Never report 0: the console renders one option per unit, so a zero would
	// collapse the list to a single entry while the server still accepts more.
	if userLimit <= 0 {
		userLimit = fallbackUserShardLimit
	}
	if u != nil && u.IsAdmin {
		// Never offer an admin a narrower list than a non-admin.
		if userLimit > consoleMax {
			return userLimit
		}
		if consoleMax > 0 {
			return consoleMax
		}
		return userLimit
	}
	return userLimit
}

// fallbackUserShardLimit applies only when SetShardLimits was never called — a
// bare Guard in tests, or a binary that skipped the wiring. It matches the
// server's own default so an unwired process does not advertise a smaller list
// than it enforces.
const fallbackUserShardLimit = 2

func (g *Guard) capabilitiesForUser(ctx context.Context, r *http.Request, user *User) (map[string]bool, error) {
	capabilities := make(map[string]bool, len(uiCapabilities))
	if user.IsAdmin {
		for _, capability := range uiCapabilities {
			capabilities[capability.Name] = true
		}
		return capabilities, nil
	}
	if user.Provider != "iam" {
		return nil, fmt.Errorf("unsupported identity provider %q", user.Provider)
	}
	if g.iam == nil {
		return nil, fmt.Errorf("IAM session found but IAM is not configured")
	}
	requests := make([]authorizationRequest, len(uiCapabilities))
	for i, capability := range uiCapabilities {
		permission := capability.Permission
		requests[i] = authorizationRequest{
			Action:   permission.Action,
			Resource: g.iam.cfg.resource(permission.ResourceType, permission.ResourceID),
		}
	}
	allowed, updated, err := g.iam.AuthorizeBatch(ctx, user, requests)
	// Same ordering as AuthorizeTaskAction/authorizeRequest: persist refreshed
	// tokens before surfacing the batch error, otherwise a rotated refresh token
	// is lost when the authorization call fails after a successful refresh.
	if updated {
		if sessionToken, _ := g.sessionFromRequest(r); sessionToken != "" {
			if err := g.sessions.Update(ctx, sessionToken, user); err != nil {
				return nil, fmt.Errorf("persist refreshed IAM token: %w", err)
			}
		}
	}
	if err != nil {
		return nil, err
	}
	for i, capability := range uiCapabilities {
		capabilities[capability.Name] = allowed[i]
	}
	return capabilities, nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
