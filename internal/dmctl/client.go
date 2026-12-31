package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type problem struct {
	status  int
	message string
	detail  string
}

func (p *problem) Error() string               { return p.message }
func failure(status int, message string) error { return &problem{status: status, message: message} }
func code(err error) int {
	var p *problem
	if errors.As(err, &p) {
		return p.status
	}
	return 6
}

type api struct {
	http   *http.Client
	server string
}

func newHTTP() *http.Client {
	return &http.Client{
		Timeout: 30 * time.Second,
		Transport: &http.Transport{
			Proxy:                  http.ProxyFromEnvironment,
			DialContext:            (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
			TLSHandshakeTimeout:    10 * time.Second,
			MaxResponseHeaderBytes: 32 << 10,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}
func (client api) call(ctx context.Context, method, route, token string, body []byte, limit int64, output any) error {
	data, err := client.exchange(ctx, method, route, token, bytes.NewReader(body), "application/json", limit, false)
	if err != nil {
		return err
	}
	if err = json.Unmarshal(data, output); err != nil {
		return failure(6, "invalid_response")
	}
	return nil
}
func (client api) exchange(parent context.Context, method, route, token string, body io.Reader, contentType string, limit int64, mutation bool) ([]byte, error) {
	timeout := client.http.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	uncertain := func(status int, message string) error {
		if mutation {
			return failure(8, "write_outcome_unknown_"+message)
		}
		if errors.Is(parent.Err(), context.Canceled) {
			return parent.Err()
		}
		return failure(status, message)
	}
	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			if errors.Is(parent.Err(), context.Canceled) {
				return nil, parent.Err()
			}
			return nil, failure(7, "network_error")
		}
		req, err := http.NewRequestWithContext(ctx, method, client.server+route, body)
		if err != nil {
			return nil, failure(2, "invalid_request")
		}
		req.GetBody = nil
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if body != nil {
			req.Header.Set("Content-Type", contentType)
		}
		req.Header.Set("Accept", "application/json")
		res, err := client.http.Do(req)
		if err != nil {
			if method == http.MethodGet && attempt < 2 && ctx.Err() == nil {
				select {
				case <-ctx.Done():
				case <-time.After(time.Duration(attempt+1) * 100 * time.Millisecond):
				}
				continue
			}
			return nil, uncertain(7, "network_error")
		}
		defer res.Body.Close()
		switch {
		case res.StatusCode == 401:
			return nil, failure(3, "unauthenticated")
		case res.StatusCode == 403:
			return nil, failure(3, "forbidden")
		case res.StatusCode == 404:
			return nil, failure(4, "not_found")
		case mutation && res.StatusCode == http.StatusRequestTimeout:
			return nil, uncertain(7, "request_timeout")
		case res.StatusCode >= 400 && res.StatusCode < 500:
			return nil, failure(5, "request_rejected_http_"+strconv.Itoa(res.StatusCode))
		case res.StatusCode < 200 || res.StatusCode > 204 || res.StatusCode == 203:
			return nil, uncertain(6, "unexpected_http_status")
		}
		if res.StatusCode == http.StatusNoContent {
			if !mutation || method != http.MethodDelete {
				return nil, uncertain(6, "unexpected_no_content")
			}
			return []byte(`{"acknowledged":true}`), nil
		}
		data, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
		if err != nil {
			return nil, uncertain(7, "incomplete_response")
		}
		if int64(len(data)) > limit {
			return nil, uncertain(6, "response_too_large")
		}
		return data, nil
	}
}
func (client api) login(ctx context.Context, username, password string) (string, time.Time, error) {
	body, err := json.Marshal(map[string]string{"username": username, "password": password})
	if err != nil {
		return "", time.Time{}, err
	}
	var reply struct {
		Token   string `json:"access_token"`
		Expires int64  `json:"expires_in"`
		Kind    string `json:"token_type"`
		Code    int    `json:"code"`
	}
	err = client.call(ctx, http.MethodPost, "/api/tokens", "", body, 64<<10, &reply)
	if err != nil {
		var rejected *problem
		if errors.As(err, &rejected) && rejected.status == 3 && rejected.message == "unauthenticated" {
			return "", time.Time{}, failure(3, "invalid_credentials")
		}
		return "", time.Time{}, err
	}
	if reply.Code != 0 || reply.Token == "" || strings.ContainsAny(reply.Token, "\r\n") || !strings.EqualFold(reply.Kind, "bearer") || reply.Expires <= 0 || reply.Expires > int64((1<<63-1)/time.Second) {
		return "", time.Time{}, failure(6, "invalid_token_response")
	}
	return reply.Token, time.Now().Add(time.Duration(reply.Expires) * time.Second), nil
}

type record map[string]any

func (client api) me(ctx context.Context, token string) (record, error) {
	var reply struct {
		User struct {
			Username string `json:"username"`
		} `json:"user"`
		Owner     string `json:"ownership_id"`
		Email     string `json:"email"`
		Available *bool  `json:"capabilities_available"`
	}
	if err := client.call(ctx, http.MethodGet, "/api/auth/me", token, nil, 64<<10, &reply); err != nil {
		return nil, err
	}
	if reply.User.Username == "" || reply.Owner == "" || reply.Available == nil {
		return nil, failure(6, "invalid_identity_response")
	}
	return record{"username": reply.User.Username, "email": reply.Email, "ownership_id": reply.Owner, "capabilities_available": *reply.Available}, nil
}
func (client api) progress(ctx context.Context, token, id string) (record, error) {
	if err := checkShardID(id); err != nil {
		return nil, err
	}
	var reply struct {
		Bytes          *int64   `json:"bytes_done"`
		BytesTotal     int64    `json:"bytes_total"`
		Transfers      *int64   `json:"transfers"`
		TotalTransfers int64    `json:"total_transfers"`
		Speed          *float64 `json:"speed"`
		Checks         int64    `json:"checks"`
		Errors         int64    `json:"errors"`
		ETA            *int64   `json:"eta"`
	}
	var data json.RawMessage
	if err := client.call(ctx, http.MethodGet, "/api/shards/"+url.PathEscape(id)+"/progress", token, nil, 16<<10, &data); err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&reply); err != nil || reply.Bytes == nil || reply.Transfers == nil || reply.Speed == nil || *reply.Bytes < 0 || *reply.Transfers < 0 || *reply.Speed < 0 {
		return nil, failure(6, "unsupported_progress_response")
	}
	return record{"shard_id": id, "bytes_done": *reply.Bytes, "transfers": *reply.Transfers, "speed": *reply.Speed}, nil
}
func (app *application) target(ctx context.Context) (config, string, api, error) {
	cfg, err := app.store.access(ctx, nil)
	if err != nil {
		return cfg, "", api{}, err
	}
	server := environmentServer(cfg.Environment)
	if isLocalEnvironment(cfg.Environment) {
		if err := validateLocalServer(server); err != nil {
			return cfg, cfg.Environment, api{}, err
		}
	}
	return cfg, cfg.Environment, api{app.http, server}, nil
}
func (app *application) read(ctx context.Context, id string) (record, error) {
	var result record
	err := app.authorized(ctx, true, func(client api, token string) error {
		var err error
		if id == "" {
			result, err = client.me(ctx, token)
		} else {
			result, err = client.progress(ctx, token, id)
		}
		return err
	})
	return result, err
}
func (app *application) authorized(ctx context.Context, retryAuth bool, action func(api, string) error) error {
	selected, err := app.selectAuthorization(ctx)
	if err != nil {
		return err
	}
	return selected.authorized(ctx, retryAuth, action)
}

type authorization struct {
	app                  *application
	config               config
	client               api
	token, explicitToken string
	username, password   string
	passwordAuth         bool
	anonymous            bool
}

func (app *application) selectAuthorization(ctx context.Context) (*authorization, error) {
	cfg, name, client, err := app.target(ctx)
	if err != nil {
		return nil, err
	}
	token := app.token
	if isLocalEnvironment(name) && token == "" {
		// Local deployments normally run with auth disabled. Anonymous is the
		// only mode here: do not send cached sessions or DMCTL_USERNAME/DMCTL_PASSWORD
		// to an address the caller can redirect with DMCTL_LOCAL_SERVER.
		return &authorization{app: app, config: cfg, client: client, anonymous: true}, nil
	}
	user, password := os.Getenv("DMCTL_USERNAME"), os.Getenv("DMCTL_PASSWORD")
	passwordAuth := token == "" && (cfg.Session == nil || cfg.Session.Environment != name || !time.Now().Before(cfg.Session.Expires)) && (user != "" || password != "")
	if passwordAuth && (user == "" || password == "") {
		return nil, failure(3, "incomplete_credentials")
	}
	if token == "" && !passwordAuth {
		if cfg.Session == nil || cfg.Session.Environment != name || !time.Now().Before(cfg.Session.Expires) {
			return nil, failure(3, "login_required")
		}
		token = cfg.Session.Token
	}
	return &authorization{app: app, config: cfg, client: client, token: token, explicitToken: app.token, username: user, password: password, passwordAuth: passwordAuth}, nil
}

func (selected *authorization) authorized(ctx context.Context, retryAuth bool, action func(api, string) error) error {
	if selected.anonymous {
		err := action(selected.client, "")
		if err != nil && err.Error() == "unauthenticated" {
			return failure(3, "local_authentication_required")
		}
		return err
	}
	if selected.explicitToken == "" && (selected.passwordAuth || selected.config.Session == nil || !time.Now().Before(selected.config.Session.Expires)) {
		if err := selected.refresh(ctx); err != nil {
			return err
		}
	}
	err := action(selected.client, selected.token)
	if !retryAuth || selected.explicitToken != "" || err == nil || err.Error() != "unauthenticated" || selected.username == "" && selected.password == "" {
		return err
	}
	if err := selected.refresh(ctx); err != nil {
		return err
	}
	return action(selected.client, selected.token)
}

func (selected *authorization) refresh(ctx context.Context) error {
	if selected.username == "" && selected.password == "" {
		return failure(3, "login_required")
	}
	if selected.username == "" || selected.password == "" {
		return failure(3, "incomplete_credentials")
	}
	cfg, _, err := selected.app.loginSession(ctx, selected.config, selected.client, selected.username, selected.password)
	if err != nil {
		return err
	}
	selected.config = cfg
	selected.token = cfg.Session.Token
	selected.passwordAuth = false
	return nil
}

func (app *application) loginSession(ctx context.Context, before config, client api, username, password string) (config, record, error) {
	current, err := app.store.access(ctx, nil)
	if err != nil {
		return config{}, nil, err
	}
	if !sameConfig(current, before) || client.server != environmentServer(before.Environment) {
		return config{}, nil, failure(6, "config_changed")
	}
	token, expires, err := client.login(ctx, username, password)
	if err != nil {
		return config{}, nil, err
	}
	current, err = app.store.access(ctx, nil)
	if err != nil {
		return config{}, nil, err
	}
	if !sameConfig(current, before) {
		return config{}, nil, failure(6, "config_changed")
	}
	identity, err := client.me(ctx, token)
	if err != nil {
		return config{}, nil, err
	}
	cfg, err := app.store.access(ctx, func(cfg *config) error {
		if !sameConfig(*cfg, before) {
			return failure(6, "config_changed")
		}
		cfg.Session = &session{before.Environment, token, expires, identity["username"].(string), identity["ownership_id"].(string)}
		return nil
	})
	return cfg, identity, err
}
