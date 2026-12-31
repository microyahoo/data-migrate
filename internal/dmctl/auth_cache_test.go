package dmctl

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestAutomaticLoginCachesToken(testContext *testing.T) {
	for _, scenario := range []string{"missing", "expired", "invalid"} {
		testContext.Run(scenario, func(testContext *testing.T) {
			testContext.Setenv("DMCTL_USERNAME", "new")
			testContext.Setenv("DMCTL_PASSWORD", "stub")
			app := application{store: remoteTestStore(testContext), http: newHTTP(), out: io.Discard}
			if scenario != "missing" {
				if _, err := app.store.access(context.Background(), func(cfg *config) error {
					expires := time.Now().Add(time.Hour)
					if scenario == "expired" {
						expires = time.Now().Add(-time.Hour)
					}
					cfg.Session = &session{"prod", "cached", expires, "old", "old-owner"}
					return nil
				}); err != nil {
					testContext.Fatal(err)
				}
			}
			var routes []string
			app.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
				routes = append(routes, request.Method+" "+request.URL.Path)
				status, body := http.StatusOK, ""
				switch request.URL.Path {
				case "/api/tokens":
					body = tokenReply
				case "/api/auth/me":
					body = identityReply
				case "/api/tasks":
					if request.URL.Query().Get("page") != "1" || request.URL.Query().Get("size") != "1" {
						testContext.Error("task query is not bounded to one item")
					}
					if scenario == "invalid" && request.Header.Get("Authorization") == "Bearer cached" {
						status = http.StatusUnauthorized
					}
					body = `{"items":[],"page":1,"size":1,"total":0}`
				default:
					testContext.Errorf("unexpected route: %s", request.URL.Path)
				}
				return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			run := func() {
				command := app.root()
				command.SetArgs([]string{"task", "list", "--page=1", "--size=1", "-o=json"})
				if err := command.ExecuteContext(context.Background()); err != nil {
					testContext.Fatal(err)
				}
			}
			run()
			wantRoutes := []string{"POST /api/tokens", "GET /api/auth/me", "GET /api/tasks"}
			if scenario == "invalid" {
				wantRoutes = append([]string{"GET /api/tasks"}, wantRoutes...)
			}
			if !reflect.DeepEqual(routes, wantRoutes) {
				testContext.Fatalf("unexpected authentication flow: %v", routes)
			}
			cfg, err := app.store.access(context.Background(), nil)
			if err != nil || cfg.Session == nil || cfg.Session.Token != "temporary" || cfg.Session.Username != "new" || cfg.Session.Owner != "new-owner" || !time.Now().Before(cfg.Session.Expires) {
				testContext.Fatal("automatic login did not persist a valid session")
			}
			before := configBytes(testContext, &app)
			if bytes.Contains(before, []byte("logged_out")) || bytes.Contains(before, []byte("password")) {
				testContext.Fatal("configuration retained logout state or password")
			}
			testContext.Setenv("DMCTL_USERNAME", "")
			testContext.Setenv("DMCTL_PASSWORD", "")
			routes = nil
			run()
			if !reflect.DeepEqual(routes, []string{"GET /api/tasks"}) || !bytes.Equal(before, configBytes(testContext, &app)) {
				testContext.Fatal("next command did not reuse the cached token")
			}
		})
	}
}

func TestTokenRefreshFailureIsBounded(testContext *testing.T) {
	for _, scenario := range []struct {
		name, wantError string
		wantRoutes      []string
		cached          bool
	}{
		{"forbidden", "forbidden", []string{"GET /api/tasks"}, false},
		{"server error", "unexpected_http_status", []string{"GET /api/tasks"}, false},
		{"explicit token", "unauthenticated", []string{"GET /api/tasks"}, false},
		{"no fallback", "unauthenticated", []string{"GET /api/tasks"}, false},
		{"partial fallback", "incomplete_credentials", []string{"GET /api/tasks"}, false},
		{"login denied", "invalid_credentials", []string{"GET /api/tasks", "POST /api/tokens"}, false},
		{"identity denied", "unauthenticated", []string{"GET /api/tasks", "POST /api/tokens", "GET /api/auth/me"}, false},
		{"invalid identity", "invalid_identity_response", []string{"GET /api/tasks", "POST /api/tokens", "GET /api/auth/me"}, false},
		{"repeated unauthorized", "unauthenticated", []string{"GET /api/tasks", "POST /api/tokens", "GET /api/auth/me", "GET /api/tasks"}, true},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			testContext.Setenv("DMCTL_USERNAME", "new")
			testContext.Setenv("DMCTL_PASSWORD", "stub")
			if scenario.name == "no fallback" {
				testContext.Setenv("DMCTL_USERNAME", "")
				testContext.Setenv("DMCTL_PASSWORD", "")
			} else if scenario.name == "partial fallback" {
				testContext.Setenv("DMCTL_PASSWORD", "")
			}
			app := application{store: remoteTestStore(testContext), http: newHTTP(), out: io.Discard}
			if _, err := app.store.access(context.Background(), func(cfg *config) error {
				cfg.Session = &session{"prod", "cached", time.Now().Add(time.Hour), "old", "old-owner"}
				return nil
			}); err != nil {
				testContext.Fatal(err)
			}
			if scenario.name == "explicit token" {
				app.token = "explicit"
			}
			before := configBytes(testContext, &app)
			var routes []string
			app.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
				routes = append(routes, request.Method+" "+request.URL.Path)
				status, body := http.StatusOK, ""
				switch request.URL.Path {
				case "/api/tasks":
					status = http.StatusUnauthorized
					if scenario.name == "forbidden" {
						status = http.StatusForbidden
					} else if scenario.name == "server error" {
						status = http.StatusInternalServerError
					}
				case "/api/tokens":
					body = tokenReply
					if scenario.name == "login denied" {
						status = http.StatusUnauthorized
					}
				case "/api/auth/me":
					body = identityReply
					if scenario.name == "identity denied" {
						status = http.StatusUnauthorized
					} else if scenario.name == "invalid identity" {
						body = `{}`
					}
				default:
					testContext.Errorf("unexpected route: %s", request.URL.Path)
				}
				return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			_, err := app.request(context.Background(), http.MethodGet, "/api/tasks?page=1&size=1", nil)
			if err == nil || err.Error() != scenario.wantError || !reflect.DeepEqual(routes, scenario.wantRoutes) {
				testContext.Fatalf("unexpected refresh result: err=%v routes=%v", err, routes)
			}
			if !scenario.cached && !bytes.Equal(before, configBytes(testContext, &app)) {
				testContext.Fatal("failed authentication replaced the cached session")
			}
			if scenario.cached {
				cfg, err := app.store.access(context.Background(), nil)
				if err != nil || cfg.Session == nil || cfg.Session.Token != "temporary" {
					testContext.Fatal("validated replacement token was not saved")
				}
			}
		})
	}
}

func TestConfirmedWriteTokenRefresh(testContext *testing.T) {
	for _, scenario := range []string{"expired", "invalid", "different identity", "write unauthorized"} {
		testContext.Run(scenario, func(testContext *testing.T) {
			testContext.Setenv("DMCTL_USERNAME", "new")
			testContext.Setenv("DMCTL_PASSWORD", "stub")
			app := application{store: remoteTestStore(testContext), http: newHTTP(), out: io.Discard}
			if _, err := app.store.access(context.Background(), func(cfg *config) error {
				expires := time.Now().Add(time.Hour)
				if scenario == "expired" {
					expires = time.Now().Add(-time.Hour)
				}
				cfg.Session = &session{"prod", "cached", expires, "new", "new-owner"}
				return nil
			}); err != nil {
				testContext.Fatal(err)
			}
			writes, logins := 0, 0
			app.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
				status, body := http.StatusOK, ""
				switch request.Method + " " + request.URL.Path {
				case "POST /api/tokens":
					logins++
					body = tokenReply
				case "GET /api/auth/me":
					body = identityReply
					if scenario != "expired" && scenario != "write unauthorized" && request.Header.Get("Authorization") == "Bearer cached" {
						status = http.StatusUnauthorized
					}
					if scenario == "different identity" {
						body = strings.ReplaceAll(identityReply, "new-owner", "other-owner")
					}
				case "POST /api/tasks/task-1/stop":
					writes++
					body = `{"id":"task-1","status":"canceling"}`
					if scenario == "write unauthorized" {
						status = http.StatusUnauthorized
					} else if request.Header.Get("Authorization") != "Bearer temporary" {
						testContext.Error("write did not use the renewed token")
					}
				default:
					testContext.Errorf("unexpected request: %s %s", request.Method, request.URL.Path)
				}
				return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			command := app.root()
			command.SetArgs([]string{"task", "stop", "--task-id=task-1", "--yes"})
			err := command.ExecuteContext(context.Background())
			switch scenario {
			case "different identity":
				if err == nil || err.Error() != "credentials_changed" || writes != 0 || logins != 1 {
					testContext.Fatalf("write changed confirmed identity: err=%v writes=%d logins=%d", err, writes, logins)
				}
			case "write unauthorized":
				if err == nil || err.Error() != "unauthenticated" || writes != 1 || logins != 0 {
					testContext.Fatalf("business write was replayed: err=%v writes=%d logins=%d", err, writes, logins)
				}
			default:
				if err != nil || writes != 1 || logins != 1 {
					testContext.Fatalf("confirmed refresh failed: err=%v writes=%d logins=%d", err, writes, logins)
				}
			}
		})
	}
}
