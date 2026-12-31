package auth

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"
	"golang.org/x/sync/singleflight"
)

// IAMConfig configures IAM OAuth/OIDC authentication and ABAC.
type IAMConfig struct {
	Issuer                    string `toml:"issuer"`
	ClientID                  string `toml:"client_id"`
	ClientSecret              string `toml:"client_secret"`
	RedirectURL               string `toml:"redirect_url"`
	PostLogoutRedirectURL     string `toml:"post_logout_redirect_url"`
	TenantName                string `toml:"tenant_name"`
	Scopes                    string `toml:"scopes"`
	HTTPTimeoutSeconds        int    `toml:"http_timeout_seconds"`
	AuthorizationCacheSeconds int    `toml:"authorization_cache_seconds"`
	ResourceService           string `toml:"resource_service"`
	ResourceRegion            string `toml:"resource_region"`
	TenantID                  string `toml:"tenant_id"`
	TokenIssuer               string `toml:"token_issuer"`
	BearerAuthEnabled         bool   `toml:"bearer_auth_enabled"`
	JWKSCacheSeconds          int    `toml:"jwks_cache_seconds"`
	IntrospectionCacheSeconds int    `toml:"introspection_cache_seconds"`
	// ProviderCode selects the iam login provider used by PasswordLogin
	// (POST {issuer}/auth/login). Defaults to "ldap" when empty.
	ProviderCode string `toml:"provider_code"`
	// BearerAudiences is a comma-separated list of extra JWT audiences, besides
	// ClientID, accepted on Authorization: Bearer (e.g. "ldap" for
	// tokens from iam /auth/login). Such tokens must also carry this
	// deployment's tenant_id. Empty means only ClientID is accepted.
	BearerAudiences string `toml:"bearer_audiences"`
}

// Built-in IAM defaults. They enable LDAP-token Bearer access out of the box;
// each can be overridden by config file or environment variable.
const (
	DefaultIAMBearerAudiences = "ldap"
)

// DefaultIAMConfig returns the IAM settings applied before the config file and
// environment variables are merged.
func DefaultIAMConfig() IAMConfig {
	return IAMConfig{
		BearerAuthEnabled: true,
		BearerAudiences:   DefaultIAMBearerAudiences,
	}
}

func (c IAMConfig) extraBearerAudiences() []string {
	var out []string
	for _, aud := range strings.Split(c.BearerAudiences, ",") {
		if aud = strings.TrimSpace(aud); aud != "" && aud != c.ClientID {
			out = append(out, aud)
		}
	}
	return out
}

// Configured reports whether any IAM setting is present, including partial
// configuration that is not sufficient to enable the provider. Values equal to
// DefaultIAMConfig do not count, so anonymous mode still starts with defaults.
func (c IAMConfig) Configured() bool {
	d := DefaultIAMConfig()
	if c.BearerAuthEnabled == d.BearerAuthEnabled {
		c.BearerAuthEnabled = false
	}
	if c.BearerAudiences == d.BearerAudiences {
		c.BearerAudiences = ""
	}
	return c.Issuer != "" || c.ClientID != "" || c.ClientSecret != "" ||
		c.RedirectURL != "" || c.PostLogoutRedirectURL != "" ||
		c.TenantName != "" || c.Scopes != "" || c.HTTPTimeoutSeconds != 0 ||
		c.AuthorizationCacheSeconds != 0 || c.ResourceService != "" ||
		c.ResourceRegion != "" || c.TenantID != "" || c.TokenIssuer != "" ||
		c.BearerAuthEnabled || c.JWKSCacheSeconds != 0 || c.IntrospectionCacheSeconds != 0 ||
		c.ProviderCode != "" || c.BearerAudiences != ""
}

func (c IAMConfig) OAuthEnabled() bool {
	return c.Issuer != "" && c.ClientID != "" && c.RedirectURL != ""
}

func (c IAMConfig) validate() error {
	if c.Issuer == "" || c.ClientID == "" {
		return fmt.Errorf("issuer and client_id are required")
	}
	if c.ClientSecret == "" {
		return fmt.Errorf("client_secret is required for the DataFlux confidential client")
	}
	if c.TenantName == "" {
		return fmt.Errorf("tenant_name is required")
	}
	if c.TenantID == "" {
		return fmt.Errorf("tenant_id is required")
	}
	return nil
}

func (c IAMConfig) resource(resourceType, id string) string {
	service := c.ResourceService
	if service == "" {
		service = "dataflux"
	}
	region := c.ResourceRegion
	if region == "" {
		region = "*"
	}
	if id == "" {
		id = "*"
	}
	return fmt.Sprintf("urn:%s:%s:%s/%s", service, region, resourceType, id)
}

type oidcEndpoints struct {
	AuthorizationEndpoint string `json:"authorization_endpoint"`
	TokenEndpoint         string `json:"token_endpoint"`
	UserInfoEndpoint      string `json:"userinfo_endpoint"`
	EndSessionEndpoint    string `json:"end_session_endpoint"`
	IntrospectionEndpoint string `json:"introspection_endpoint"`
	RevocationEndpoint    string `json:"revocation_endpoint"`
	JWKSURI               string `json:"jwks_uri"`
}

type cachedDecision struct {
	allowed   bool
	expiresAt time.Time
}

type authorizationDecision struct {
	allowed      bool
	unauthorized bool
	decision     string
	reason       string
	traceID      string
}

type jwk struct {
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	Kty string `json:"kty"`
	N   string `json:"n"`
	E   string `json:"e"`
}

type cachedPrincipal struct {
	user      *User
	expiresAt time.Time
}

// IAMClient implements the OAuth authorization-code flow and IAM ABAC.
type IAMClient struct {
	cfg  IAMConfig
	http *http.Client

	endpointMu sync.Mutex
	endpoints  oidcEndpoints
	loadedAt   time.Time

	cacheMu sync.Mutex
	cache   map[string]cachedDecision

	jwksMu             sync.Mutex
	jwks               map[string]*rsa.PublicKey
	jwksLoadedAt       time.Time
	lastUnknownRefresh time.Time

	introspectionMu sync.Mutex
	introspection   map[string]cachedPrincipal

	refreshGroup singleflight.Group
}

func NewIAMClient(cfg IAMConfig) (*IAMClient, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	timeout := time.Duration(cfg.HTTPTimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	return &IAMClient{
		cfg: cfg, http: &http.Client{Timeout: timeout}, cache: make(map[string]cachedDecision),
		jwks: make(map[string]*rsa.PublicKey), introspection: make(map[string]cachedPrincipal),
	}, nil
}

func (c *IAMClient) Enabled() bool { return c != nil }

func (c *IAMClient) endpointsFor(ctx context.Context) (oidcEndpoints, error) {
	c.endpointMu.Lock()
	defer c.endpointMu.Unlock()
	if c.endpoints.AuthorizationEndpoint != "" && time.Since(c.loadedAt) < time.Hour {
		return c.endpoints, nil
	}
	var endpoints oidcEndpoints
	issuer := strings.TrimRight(c.cfg.Issuer, "/")
	discoveryURLs := []string{
		issuer + "/standard/oauth/.well-known/openid-configuration",
		issuer + "/.well-known/openid-configuration",
	}
	var discoveryErr error
	for _, discoveryURL := range discoveryURLs {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, discoveryURL, nil)
		if err != nil {
			return oidcEndpoints{}, err
		}
		if c.cfg.TenantName != "" {
			req.Header.Set("x-tenant-name", c.cfg.TenantName)
		}
		resp, err := c.http.Do(req)
		if err != nil {
			discoveryErr = fmt.Errorf("OIDC discovery: %w", err)
			continue
		}
		if resp.StatusCode != http.StatusOK {
			discoveryErr = responseError("OIDC discovery", resp)
			resp.Body.Close()
			continue
		}
		var candidate oidcEndpoints
		err = json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&candidate)
		resp.Body.Close()
		if err != nil {
			discoveryErr = fmt.Errorf("decode OIDC discovery: %w", err)
			continue
		}
		endpoints = candidate
		break
	}
	if endpoints.AuthorizationEndpoint == "" && discoveryErr != nil {
		return oidcEndpoints{}, discoveryErr
	}
	if endpoints.AuthorizationEndpoint == "" || endpoints.TokenEndpoint == "" || endpoints.UserInfoEndpoint == "" {
		return oidcEndpoints{}, fmt.Errorf("OIDC discovery response is missing required endpoints")
	}
	c.endpoints = endpoints
	c.loadedAt = time.Now()
	return endpoints, nil
}

func (c *IAMClient) AuthorizationURL(ctx context.Context, state, challenge string) (string, error) {
	if !c.cfg.OAuthEnabled() {
		return "", fmt.Errorf("IAM OAuth login is not configured")
	}
	endpoints, err := c.endpointsFor(ctx)
	if err != nil {
		return "", err
	}
	scopes := strings.TrimSpace(c.cfg.Scopes)
	if scopes == "" {
		scopes = "openid profile email"
	}
	values := url.Values{
		"response_type":         {"code"},
		"client_id":             {c.cfg.ClientID},
		"redirect_uri":          {c.cfg.RedirectURL},
		"scope":                 {scopes},
		"state":                 {state},
		"code_challenge":        {challenge},
		"code_challenge_method": {"S256"},
	}
	return endpoints.AuthorizationEndpoint + "?" + values.Encode(), nil
}

type tokenResult struct {
	AccessToken  string
	RefreshToken string
	IDToken      string
	ExpiresIn    int64
}

type tokenFields struct {
	AccessToken       string `json:"access_token"`
	AccessTokenCamel  string `json:"accessToken"`
	RefreshToken      string `json:"refresh_token"`
	RefreshTokenCamel string `json:"refreshToken"`
	IDToken           string `json:"id_token"`
	IDTokenCamel      string `json:"idToken"`
	ExpiresIn         int64  `json:"expires_in"`
	ExpiresInCamel    int64  `json:"expiresIn"`
}

func (f tokenFields) result() tokenResult {
	result := tokenResult{AccessToken: f.AccessToken, RefreshToken: f.RefreshToken, IDToken: f.IDToken, ExpiresIn: f.ExpiresIn}
	if result.AccessToken == "" {
		result.AccessToken = f.AccessTokenCamel
	}
	if result.RefreshToken == "" {
		result.RefreshToken = f.RefreshTokenCamel
	}
	if result.IDToken == "" {
		result.IDToken = f.IDTokenCamel
	}
	if result.ExpiresIn == 0 {
		result.ExpiresIn = f.ExpiresInCamel
	}
	return result
}

func (c *IAMClient) tokenRequest(ctx context.Context, values url.Values) (tokenResult, error) {
	endpoints, err := c.endpointsFor(ctx)
	if err != nil {
		return tokenResult{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoints.TokenEndpoint, strings.NewReader(values.Encode()))
	if err != nil {
		return tokenResult{}, err
	}
	req.SetBasicAuth(c.cfg.ClientID, c.cfg.ClientSecret)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("x-tenant-name", c.cfg.TenantName)
	resp, err := c.http.Do(req)
	if err != nil {
		return tokenResult{}, fmt.Errorf("IAM token request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return tokenResult{}, responseError("IAM token request", resp)
	}
	var envelope struct {
		tokenFields
		Body    tokenFields `json:"body"`
		Status  string      `json:"status"`
		Message string      `json:"message"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&envelope); err != nil {
		return tokenResult{}, fmt.Errorf("decode IAM token response: %w", err)
	}
	result := envelope.tokenFields.result()
	if result.AccessToken == "" {
		result = envelope.Body.result()
	}
	if strings.EqualFold(envelope.Status, "FAILED") || result.AccessToken == "" {
		return tokenResult{}, fmt.Errorf("IAM token request failed: %s", envelope.Message)
	}
	return result, nil
}

func (c *IAMClient) ExchangeCode(ctx context.Context, code, verifier string) (*User, error) {
	result, err := c.tokenRequest(ctx, url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code},
		"redirect_uri":  {c.cfg.RedirectURL},
		"code_verifier": {verifier},
	})
	if err != nil {
		return nil, err
	}
	user, err := c.userInfo(ctx, result.AccessToken)
	if err != nil {
		return nil, err
	}
	user.Provider = "iam"
	user.IAMAccessToken = result.AccessToken
	user.IAMRefreshToken = result.RefreshToken
	user.IAMIDToken = result.IDToken
	user.IAMTokenExpiry = time.Now().Add(time.Duration(result.ExpiresIn) * time.Second)
	user.IAMLoginFlow = "oauth"
	return user, nil
}

func (c *IAMClient) BearerAuthEnabled() bool { return c != nil && c.cfg.BearerAuthEnabled }
func (c *IAMClient) OAuthEnabled() bool      { return c != nil && c.cfg.OAuthEnabled() }

// AuthenticateBearer verifies a JWT access token or introspects a PAT. The
// original token is retained only for the current request and used for ABAC.
func (c *IAMClient) AuthenticateBearer(ctx context.Context, token string) (*User, error) {
	if !c.BearerAuthEnabled() {
		return nil, fmt.Errorf("IAM bearer authentication is disabled")
	}
	if strings.HasPrefix(token, "pat_") {
		return c.introspectPAT(ctx, token)
	}
	user, expiry, err := c.verifyBearerJWT(ctx, token)
	if err != nil {
		return nil, err
	}
	user.IAMAccessToken = token
	user.IAMTokenExpiry = expiry
	user.IAMLoginFlow = "bearer"
	return user, nil
}

func (c *IAMClient) verifyBearerJWT(ctx context.Context, token string) (*User, time.Time, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil, time.Time{}, fmt.Errorf("invalid JWT format")
	}
	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("decode JWT header: %w", err)
	}
	var header struct {
		Alg string `json:"alg"`
		Kid string `json:"kid"`
	}
	if err := json.Unmarshal(headerBytes, &header); err != nil || header.Alg != "RS256" || header.Kid == "" {
		return nil, time.Time{}, fmt.Errorf("JWT must use RS256 and contain kid")
	}
	key, err := c.jwksKey(ctx, header.Kid)
	if err != nil {
		return nil, time.Time{}, err
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("decode JWT signature: %w", err)
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if err := rsa.VerifyPKCS1v15(key, crypto.SHA256, digest[:], signature); err != nil {
		return nil, time.Time{}, fmt.Errorf("invalid JWT signature")
	}
	claimsBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("decode JWT claims: %w", err)
	}
	var claims map[string]any
	decoder := json.NewDecoder(bytes.NewReader(claimsBytes))
	decoder.UseNumber()
	if err := decoder.Decode(&claims); err != nil {
		return nil, time.Time{}, fmt.Errorf("decode JWT claims: %w", err)
	}
	exp, err := numericClaim(claims["exp"])
	if err != nil || exp <= time.Now().Unix() {
		return nil, time.Time{}, fmt.Errorf("JWT is expired or missing exp")
	}
	expectedIssuer := strings.TrimSpace(c.cfg.TokenIssuer)
	if expectedIssuer == "" {
		expectedIssuer = "iam"
	}
	if claimString(claims["iss"]) != expectedIssuer {
		return nil, time.Time{}, fmt.Errorf("unexpected JWT issuer")
	}
	if err := c.checkBearerAudienceAndTenant(claims); err != nil {
		return nil, time.Time{}, err
	}
	user, err := userFromIAMClaims(claims)
	if err != nil {
		return nil, time.Time{}, err
	}
	return user, time.Unix(exp, 0), nil
}

func (c *IAMClient) jwksKey(ctx context.Context, kid string) (*rsa.PublicKey, error) {
	c.jwksMu.Lock()
	defer c.jwksMu.Unlock()
	ttl := time.Duration(c.cfg.JWKSCacheSeconds) * time.Second
	if ttl <= 0 {
		ttl = 30 * time.Minute
	}
	if c.jwksLoadedAt.IsZero() || time.Since(c.jwksLoadedAt) >= ttl {
		if err := c.fetchJWKSLocked(ctx); err != nil {
			return nil, err
		}
	}
	if key := c.jwks[kid]; key != nil {
		return key, nil
	}
	// Limit attacker-controlled unknown kids to one extra fetch per minute.
	if time.Since(c.lastUnknownRefresh) >= time.Minute {
		c.lastUnknownRefresh = time.Now()
		if err := c.fetchJWKSLocked(ctx); err != nil {
			return nil, err
		}
		if key := c.jwks[kid]; key != nil {
			return key, nil
		}
	}
	return nil, fmt.Errorf("JWT signing key %q not found", kid)
}

func (c *IAMClient) fetchJWKSLocked(ctx context.Context) error {
	endpoint := strings.TrimRight(c.cfg.Issuer, "/") + "/.well-known/jwks.json"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	req.Header.Set("x-tenant-name", c.cfg.TenantName)
	if c.cfg.TenantID != "" {
		req.Header.Set("x-tenant-id", c.cfg.TenantID)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("fetch IAM JWKS: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return responseError("fetch IAM JWKS", resp)
	}
	var payload struct {
		Keys []jwk `json:"keys"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&payload); err != nil {
		return fmt.Errorf("decode IAM JWKS: %w", err)
	}
	keys := make(map[string]*rsa.PublicKey, len(payload.Keys))
	for _, item := range payload.Keys {
		if item.Kid == "" || item.Kty != "RSA" || (item.Alg != "" && item.Alg != "RS256") || (item.Use != "" && item.Use != "sig") {
			continue
		}
		n, err := base64.RawURLEncoding.DecodeString(item.N)
		if err != nil {
			continue
		}
		e, err := base64.RawURLEncoding.DecodeString(item.E)
		if err != nil {
			continue
		}
		modulus := new(big.Int).SetBytes(n)
		exponent := int(new(big.Int).SetBytes(e).Int64())
		if modulus.BitLen() < 2048 || exponent < 3 {
			continue
		}
		keys[item.Kid] = &rsa.PublicKey{N: modulus, E: exponent}
	}
	if len(keys) == 0 {
		return fmt.Errorf("IAM JWKS contains no usable RS256 keys")
	}
	c.jwks = keys
	c.jwksLoadedAt = time.Now()
	return nil
}

func userFromIAMClaims(claims map[string]any) (*User, error) {
	subject := claimString(claims["sub"])
	username := firstClaim(claims, "preferred_username", "username", "email")
	if subject == "" || username == "" {
		return nil, fmt.Errorf("IAM token is missing sub or username")
	}
	displayName := firstClaim(claims, "name", "cn")
	if displayName == "" {
		displayName = username
	}
	return &User{Provider: "iam", Subject: subject, Username: strings.ToLower(username), DisplayName: displayName, Email: profileEmail(claimString(claims["email"]), username)}, nil
}

// profileEmail prefers the explicit email claim and falls back to a login name
// that is itself an address, since some IAM tenants log in by email.
func profileEmail(email, username string) string {
	email = strings.TrimSpace(email)
	if email == "" && strings.Contains(username, "@") {
		email = username
	}
	return strings.ToLower(email)
}

func firstClaim(claims map[string]any, names ...string) string {
	for _, name := range names {
		if value := claimString(claims[name]); value != "" {
			return value
		}
	}
	return ""
}

func claimString(value any) string {
	switch value := value.(type) {
	case string:
		return strings.TrimSpace(value)
	case json.Number:
		return value.String()
	default:
		return ""
	}
}

func numericClaim(value any) (int64, error) {
	switch value := value.(type) {
	case json.Number:
		return value.Int64()
	case float64:
		return int64(value), nil
	default:
		return 0, fmt.Errorf("claim is not numeric")
	}
}

// checkBearerAudienceAndTenant accepts tokens issued to DataFlux's own client,
// or to an explicitly allowlisted client (BearerAudiences). Allowlisted tokens
// are not minted for DataFlux, so they must also prove they belong to this
// deployment's tenant; a tenant_id claim, when present, must always match.
// Authentication only: every business API is still authorized by IAM ABAC.
func (c *IAMClient) checkBearerAudienceAndTenant(claims map[string]any) error {
	tenant := claimString(claims["tenant_id"])
	if tenant != "" && c.cfg.TenantID != "" && tenant != c.cfg.TenantID {
		return fmt.Errorf("unexpected JWT tenant %q", tenant)
	}
	if audienceContains(claims["aud"], c.cfg.ClientID) {
		return nil
	}
	for _, aud := range c.cfg.extraBearerAudiences() {
		if audienceContains(claims["aud"], aud) {
			if tenant == "" || tenant != c.cfg.TenantID {
				return fmt.Errorf("JWT for audience %q must carry tenant_id %q", aud, c.cfg.TenantID)
			}
			return nil
		}
	}
	return fmt.Errorf("unexpected JWT audience")
}

func audienceContains(value any, expected string) bool {
	switch value := value.(type) {
	case string:
		return value == expected
	case []any:
		for _, item := range value {
			if claimString(item) == expected {
				return true
			}
		}
	}
	return false
}

func (c *IAMClient) introspectPAT(ctx context.Context, token string) (*User, error) {
	cacheKey := fmt.Sprintf("%x", sha256.Sum256([]byte(token)))
	c.introspectionMu.Lock()
	if cached, ok := c.introspection[cacheKey]; ok && time.Now().Before(cached.expiresAt) {
		clone := *cached.user
		c.introspectionMu.Unlock()
		clone.IAMAccessToken = token
		return &clone, nil
	}
	c.introspectionMu.Unlock()

	endpoint := strings.TrimRight(c.cfg.Issuer, "/") + "/standard/oauth/introspect"
	values := url.Values{"token": {token}, "token_type_hint": {"access_token"}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(values.Encode()))
	if err != nil {
		return nil, err
	}
	req.SetBasicAuth(c.cfg.ClientID, c.cfg.ClientSecret)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("x-tenant-name", c.cfg.TenantName)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("IAM token introspection: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, responseError("IAM token introspection", resp)
	}
	var envelope struct {
		Active   bool            `json:"active"`
		Sub      string          `json:"sub"`
		UserID   json.Number     `json:"userId"`
		Username string          `json:"username"`
		Email    string          `json:"email"`
		Exp      json.Number     `json:"exp"`
		Body     json.RawMessage `json:"body"`
		Status   string          `json:"status"`
		Message  string          `json:"message"`
	}
	decoder := json.NewDecoder(io.LimitReader(resp.Body, 1<<20))
	decoder.UseNumber()
	if err := decoder.Decode(&envelope); err != nil {
		return nil, fmt.Errorf("decode IAM token introspection: %w", err)
	}
	if len(envelope.Body) > 0 && string(envelope.Body) != "null" {
		if err := json.Unmarshal(envelope.Body, &envelope); err != nil {
			return nil, fmt.Errorf("decode IAM token introspection body: %w", err)
		}
	}
	if strings.EqualFold(envelope.Status, "FAILED") || !envelope.Active {
		return nil, fmt.Errorf("IAM token is inactive: %s", envelope.Message)
	}
	subject := envelope.Sub
	if subject == "" {
		subject = envelope.UserID.String()
	}
	username := envelope.Username
	if username == "" {
		username = envelope.Email
	}
	if subject == "" || username == "" {
		return nil, fmt.Errorf("IAM introspection response is missing user identity")
	}
	expiry := time.Now().Add(2 * time.Minute)
	if exp, err := envelope.Exp.Int64(); err == nil && exp > 0 {
		expiry = time.Unix(exp, 0)
	}
	if !expiry.After(time.Now()) {
		return nil, fmt.Errorf("IAM token is expired")
	}
	user := &User{Provider: "iam", Subject: subject, Username: strings.ToLower(username), DisplayName: username, Email: profileEmail(envelope.Email, username), IAMAccessToken: token, IAMTokenExpiry: expiry, IAMLoginFlow: "pat"}
	cacheTTL := time.Duration(c.cfg.IntrospectionCacheSeconds) * time.Second
	if cacheTTL <= 0 {
		cacheTTL = 2 * time.Minute
	}
	cacheExpiry := time.Now().Add(cacheTTL)
	if expiry.Before(cacheExpiry) {
		cacheExpiry = expiry
	}
	cacheUser := *user
	cacheUser.IAMAccessToken = ""
	c.introspectionMu.Lock()
	if len(c.introspection) >= 10000 {
		for key := range c.introspection {
			delete(c.introspection, key)
			break
		}
	}
	c.introspection[cacheKey] = cachedPrincipal{user: &cacheUser, expiresAt: cacheExpiry}
	c.introspectionMu.Unlock()
	return user, nil
}

type userInfoFields struct {
	Sub               string `json:"sub"`
	Username          string `json:"username"`
	PreferredUsername string `json:"preferred_username"`
	Name              string `json:"name"`
	Email             string `json:"email"`
}

func (c *IAMClient) userInfo(ctx context.Context, accessToken string) (*User, error) {
	endpoints, err := c.endpointsFor(ctx)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoints.UserInfoEndpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+accessToken)
	req.Header.Set("x-tenant-name", c.cfg.TenantName)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("IAM userinfo: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, responseError("IAM userinfo", resp)
	}
	var envelope struct {
		userInfoFields
		Body    userInfoFields `json:"body"`
		Status  string         `json:"status"`
		Message string         `json:"message"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&envelope); err != nil {
		return nil, fmt.Errorf("decode IAM userinfo: %w", err)
	}
	info := envelope.userInfoFields
	if info.Sub == "" {
		info = envelope.Body
	}
	username := info.PreferredUsername
	if username == "" {
		username = info.Username
	}
	if username == "" {
		username = info.Email
	}
	if info.Sub == "" || username == "" {
		return nil, fmt.Errorf("IAM userinfo is missing sub or username")
	}
	displayName := info.Name
	if displayName == "" {
		displayName = username
	}
	return &User{Provider: "iam", Subject: info.Sub, Username: strings.ToLower(username), DisplayName: displayName, Email: profileEmail(info.Email, username)}, nil
}

func (c *IAMClient) refresh(ctx context.Context, user *User) error {
	if user.IAMRefreshToken == "" {
		return fmt.Errorf("IAM refresh token is missing")
	}
	result, err := c.tokenRequest(ctx, url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {user.IAMRefreshToken},
	})
	if err != nil {
		return err
	}
	user.IAMAccessToken = result.AccessToken
	if result.RefreshToken != "" {
		user.IAMRefreshToken = result.RefreshToken
	}
	if result.IDToken != "" {
		user.IAMIDToken = result.IDToken
	}
	user.IAMTokenExpiry = time.Now().Add(time.Duration(result.ExpiresIn) * time.Second)
	return nil
}

type refreshedIAMTokens struct {
	accessToken  string
	refreshToken string
	idToken      string
	expiresAt    time.Time
}

// refreshOnce coalesces concurrent refreshes that use the same refresh token.
// IAM rotates refresh tokens, so replaying one token from parallel API requests
// can otherwise make some requests fail even though another refresh succeeded.
func (c *IAMClient) refreshOnce(ctx context.Context, user *User) error {
	if user.IAMRefreshToken == "" {
		return fmt.Errorf("IAM refresh token is missing")
	}
	digest := sha256.Sum256([]byte(user.IAMLoginFlow + "\x00" + user.IAMRefreshToken))
	key := fmt.Sprintf("%x", digest)
	resultCh := c.refreshGroup.DoChan(key, func() (any, error) {
		clone := *user
		timeout := c.http.Timeout
		if timeout <= 0 {
			timeout = 3 * time.Second
		}
		refreshCtx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		if err := c.refresh(refreshCtx, &clone); err != nil {
			return nil, err
		}
		return refreshedIAMTokens{
			accessToken: clone.IAMAccessToken, refreshToken: clone.IAMRefreshToken,
			idToken: clone.IAMIDToken, expiresAt: clone.IAMTokenExpiry,
		}, nil
	})
	select {
	case <-ctx.Done():
		return ctx.Err()
	case result := <-resultCh:
		if result.Err != nil {
			return result.Err
		}
		tokens, ok := result.Val.(refreshedIAMTokens)
		if !ok {
			return fmt.Errorf("invalid IAM refresh result")
		}
		user.IAMAccessToken = tokens.accessToken
		user.IAMRefreshToken = tokens.refreshToken
		user.IAMIDToken = tokens.idToken
		user.IAMTokenExpiry = tokens.expiresAt
		return nil
	}
}

func (c *IAMClient) Authorize(ctx context.Context, user *User, action, resource string) (allowed, tokenUpdated bool, err error) {
	if user == nil || user.Provider != "iam" {
		return false, false, fmt.Errorf("IAM authorization requires an IAM identity")
	}
	refreshable := user.IAMLoginFlow == "oauth" || user.IAMLoginFlow == ""
	if refreshable && tokenNeedsRefresh(user) {
		if err := c.refreshOnce(ctx, user); err != nil {
			return false, false, err
		}
		tokenUpdated = true
	}
	cacheKey := user.Subject + ":" + action + ":" + resource
	if decision, ok := c.cached(cacheKey); ok {
		return decision, tokenUpdated, nil
	}
	result, err := c.authorizeOnce(ctx, user.IAMAccessToken, action, resource)
	if result.unauthorized && !tokenUpdated && refreshable {
		if refreshErr := c.refreshOnce(ctx, user); refreshErr != nil {
			return false, false, refreshErr
		}
		tokenUpdated = true
		result, err = c.authorizeOnce(ctx, user.IAMAccessToken, action, resource)
	}
	if err != nil {
		return false, tokenUpdated, err
	}
	if c.storeDecision(cacheKey, result.allowed) && !result.allowed {
		// First live denial for this key: the cache suppresses the repeats, so
		// this line has to carry enough to identify the caller and the ask.
		// status is what the caller receives (403). The IAM reply itself was a
		// successful HTTP response carrying allowed=false, so upstream_status
		// stays 0 — the denial is local to the decision, not an upstream error.
		logAuthFailure(ctx, "authorization", http.StatusForbidden, errIAMDenied,
			zap.String("action", action),
			zap.String("resource", resource),
			zap.String("username", user.Username),
			zap.String("subject", user.Subject))
	}
	return result.allowed, tokenUpdated, nil
}

func tokenNeedsRefresh(user *User) bool {
	return user.IAMTokenExpiry.IsZero() || time.Until(user.IAMTokenExpiry) < time.Minute
}

func (c *IAMClient) authorizeOnce(ctx context.Context, accessToken, action, resource string) (authorizationDecision, error) {
	body := strings.NewReader(fmt.Sprintf(`{"action":%s,"resource":%s}`, strconv.Quote(action), strconv.Quote(resource)))
	endpoint := strings.TrimRight(c.cfg.Issuer, "/") + "/authorization/authorize"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, body)
	if err != nil {
		return authorizationDecision{}, err
	}
	req.Header.Set("Authorization", "Bearer "+accessToken)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-tenant-name", c.cfg.TenantName)
	resp, err := c.http.Do(req)
	if err != nil {
		return authorizationDecision{}, fmt.Errorf("IAM authorization: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized {
		return authorizationDecision{unauthorized: true}, nil
	}
	if resp.StatusCode != http.StatusOK {
		return authorizationDecision{}, responseError("IAM authorization", resp)
	}
	var envelope struct {
		Allowed  bool   `json:"allowed"`
		Decision string `json:"decision"`
		Reason   string `json:"reason"`
		Body     *struct {
			Allowed  bool   `json:"allowed"`
			Decision string `json:"decision"`
			Reason   string `json:"reason"`
		} `json:"body"`
		Status  string `json:"status"`
		Message string `json:"message"`
		TraceID string `json:"traceId"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&envelope); err != nil {
		return authorizationDecision{}, fmt.Errorf("decode IAM authorization response: %w", err)
	}
	if strings.EqualFold(envelope.Status, "FAILED") {
		return authorizationDecision{}, fmt.Errorf("IAM authorization failed: %s (trace_id=%s)", envelope.Message, envelope.TraceID)
	}
	if envelope.Body != nil {
		return authorizationDecision{
			allowed:  envelope.Body.Allowed && strings.EqualFold(envelope.Body.Decision, "Allow"),
			decision: envelope.Body.Decision,
			reason:   envelope.Body.Reason,
			traceID:  envelope.TraceID,
		}, nil
	}
	return authorizationDecision{
		allowed:  envelope.Allowed && strings.EqualFold(envelope.Decision, "Allow"),
		decision: envelope.Decision,
		reason:   envelope.Reason,
		traceID:  envelope.TraceID,
	}, nil
}

func (c *IAMClient) cached(key string) (bool, bool) {
	c.cacheMu.Lock()
	defer c.cacheMu.Unlock()
	decision, ok := c.cache[key]
	if !ok || time.Now().After(decision.expiresAt) {
		delete(c.cache, key)
		return false, false
	}
	return decision.allowed, true
}

// storeDecision returns true when this is the first live decision for key.
// Callers use that signal to avoid logging the same cached denial repeatedly.
func (c *IAMClient) storeDecision(key string, allowed bool) bool {
	ttl := time.Duration(c.cfg.AuthorizationCacheSeconds) * time.Second
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	c.cacheMu.Lock()
	if len(c.cache) >= 10000 {
		now := time.Now()
		for cacheKey, decision := range c.cache {
			if now.After(decision.expiresAt) {
				delete(c.cache, cacheKey)
			}
		}
		for cacheKey := range c.cache {
			if len(c.cache) < 10000 {
				break
			}
			delete(c.cache, cacheKey)
		}
	}
	if decision, ok := c.cache[key]; ok && time.Now().Before(decision.expiresAt) {
		c.cacheMu.Unlock()
		return false
	}
	c.cache[key] = cachedDecision{allowed: allowed, expiresAt: time.Now().Add(ttl)}
	c.cacheMu.Unlock()
	return true
}

func (c *IAMClient) ClearUserCache(subject string) {
	prefix := subject + ":"
	c.cacheMu.Lock()
	for key := range c.cache {
		if strings.HasPrefix(key, prefix) {
			delete(c.cache, key)
		}
	}
	c.cacheMu.Unlock()
}

// PasswordLogin authenticates via POST {issuer}/auth/login using LDAP
// credentials. This calls the iam-native login endpoint directly (not the
// OAuth2 resource-owner-password-credentials grant) to obtain a Bearer token
// for API clients.
func (c *IAMClient) PasswordLogin(ctx context.Context, username, password string) (tokenResult, error) {
	providerCode := c.cfg.ProviderCode
	if providerCode == "" {
		providerCode = "ldap"
	}
	loginURL := strings.TrimRight(c.cfg.Issuer, "/") + "/auth/login"
	bodyBytes, err := json.Marshal(map[string]string{
		"providerCode": providerCode,
		"loginType":    "LDAP",
		"username":     username,
		"password":     password,
	})
	if err != nil {
		return tokenResult{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, loginURL, bytes.NewReader(bodyBytes))
	if err != nil {
		return tokenResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.cfg.TenantName != "" {
		req.Header.Set("x-tenant-name", c.cfg.TenantName)
	}
	if c.cfg.TenantID != "" {
		req.Header.Set("x-tenant-id", c.cfg.TenantID)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return tokenResult{}, fmt.Errorf("IAM login: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return tokenResult{}, responseError("IAM login", resp)
	}
	var envelope struct {
		tokenFields
		Body    tokenFields `json:"body"`
		Status  string      `json:"status"`
		Message string      `json:"message"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&envelope); err != nil {
		return tokenResult{}, fmt.Errorf("decode IAM login response: %w", err)
	}
	result := envelope.tokenFields.result()
	if result.AccessToken == "" {
		result = envelope.Body.result()
	}
	if strings.EqualFold(envelope.Status, "FAILED") || result.AccessToken == "" {
		return tokenResult{}, fmt.Errorf("IAM login failed: %s", envelope.Message)
	}
	return result, nil
}

func (c *IAMClient) LogoutURL(ctx context.Context, user *User) (string, error) {
	endpoints, err := c.endpointsFor(ctx)
	if err != nil {
		return "", err
	}
	if endpoints.EndSessionEndpoint == "" {
		return "", nil
	}
	values := url.Values{"client_id": {c.cfg.ClientID}}
	if user != nil {
		hint := user.IAMIDToken
		if hint == "" {
			hint = user.IAMAccessToken
		}
		if hint != "" {
			values.Set("id_token_hint", hint)
		}
	}
	if c.cfg.PostLogoutRedirectURL != "" {
		values.Set("post_logout_redirect_uri", c.cfg.PostLogoutRedirectURL)
	}
	return endpoints.EndSessionEndpoint + "?" + values.Encode(), nil
}

type iamResponseError struct {
	operation string
	status    int
}

func (err *iamResponseError) Error() string {
	return fmt.Sprintf("%s returned HTTP %d", err.operation, err.status)
}

func responseError(operation string, resp *http.Response) error {
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	return &iamResponseError{operation: operation, status: resp.StatusCode}
}

var errIAMDenied = errors.New("IAM authorization denied")
