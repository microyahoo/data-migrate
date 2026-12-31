package dmctl

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestConfirmedWriteRechecksAfterLoginAndPreflight(testContext *testing.T) {
	for _, operation := range []string{"mutation", "upload"} {
		for _, changeAt := range []string{"login", "preflight"} {
			if operation == "mutation" && changeAt == "preflight" {
				continue
			}
			testContext.Run(operation+"/"+changeAt, func(testContext *testing.T) {
				testContext.Setenv("DMCTL_USERNAME", "fixture-user")
				testContext.Setenv("DMCTL_PASSWORD", "fixture-password")
				app := application{store: remoteTestStore(testContext), http: newHTTP(), out: io.Discard}
				calls := 0
				app.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
					calls++
					if request.URL.Host != "dataflux.example.com" {
						testContext.Error("request switched to an unconfirmed environment")
					}
					response := tokenReply
					if request.URL.Path != "/api/tokens" {
						if request.URL.Path == "/api/auth/me" {
							response = identityReply
						} else if request.Method == http.MethodPost && request.URL.Path == "/api/tasks/sync" {
							response = `{"id":"task-1"}`
						} else if request.Method == http.MethodGet && request.URL.Path == "/api/tasks/task-1" {
							response = `{"id":"task-1","manifest_mode":true}`
						} else {
							testContext.Error("business write executed after config changed")
						}
					}
					if changeAt == "login" || request.URL.Path == "/api/tasks/task-1" {
						_, err := app.store.access(request.Context(), func(cfg *config) error { cfg.Environment = "local"; cfg.Session = nil; return nil })
						if err != nil {
							testContext.Error(err)
						}
					}
					return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(response))}, nil
				})
				arguments := []string{"tasks", "stop", "--task-id", "task-1", "--yes"}
				if operation == "upload" {
					arguments = []string{"tasks", "create", "--name", "fixture", "--source", "source:", "--destination", "dest:", "--manifest-source", "source:paths", "--region", "aliyun", "--list-type", "file", "--yes"}
				}
				root := app.root()
				root.SetArgs(arguments)
				err := root.ExecuteContext(context.Background())
				wantCalls := 1
				wantCode, wantError := 6, "config_changed"
				if changeAt == "preflight" {
					wantCalls = 4
					wantCode, wantError = 8, "task_created_manifest_incomplete_do_not_recreate"
				}
				if err == nil || code(err) != wantCode || err.Error() != wantError || calls != wantCalls {
					testContext.Fatalf("err=%v calls=%d", err, calls)
				}
			})
		}
	}
}

func TestConfirmedCredentialsCannotBeReselected(testContext *testing.T) {
	for _, credentials := range []string{"token", "username", "password", "expired-session"} {
		testContext.Run(credentials, func(testContext *testing.T) {
			testContext.Setenv("DMCTL_USERNAME", "fixture-user")
			testContext.Setenv("DMCTL_PASSWORD", "fixture-password")
			if credentials == "expired-session" {
				testContext.Setenv("DMCTL_USERNAME", "")
				testContext.Setenv("DMCTL_PASSWORD", "")
			}
			app := application{store: remoteTestStore(testContext), http: newHTTP(), out: io.Discard}
			app.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
				testContext.Error("credentials were reselected or expired token was used")
				return &http.Response{StatusCode: 403, Body: http.NoBody, Header: make(http.Header)}, nil
			})
			if credentials == "token" {
				app.token = "original-token"
			}
			expires := time.Now().Add(150 * time.Millisecond)
			if credentials == "expired-session" {
				_, err := app.store.access(context.Background(), func(cfg *config) error {
					cfg.Session = &session{"prod", "cached-token", expires, "cached-user", "cached-owner"}
					return nil
				})
				if err != nil {
					testContext.Fatal(err)
				}
			}
			command := leaf("fixture", "fixture", 0, nil)
			command.SetContext(context.Background())
			addYes(command)
			command.Flags().Set("yes", "true")
			target, err := app.confirm(command, "fixture operation")
			if err != nil {
				testContext.Fatal(err)
			}
			switch credentials {
			case "token":
				app.token = "replacement-token"
			case "username":
				testContext.Setenv("DMCTL_USERNAME", "other-user")
			case "password":
				testContext.Setenv("DMCTL_PASSWORD", "other-password")
			case "expired-session":
				time.Sleep(time.Until(expires) + time.Millisecond)
			}
			err = target.authorized(context.Background(), func(api, string) error {
				testContext.Error("stale confirmation executed")
				return nil
			})
			wantCode := 6
			if credentials == "expired-session" {
				wantCode = 3
			}
			if err == nil || code(err) != wantCode {
				testContext.Fatalf("err=%v", err)
			}
		})
	}
}
