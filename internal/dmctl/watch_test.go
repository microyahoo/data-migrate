package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestWatchTimeout(testContext *testing.T) {
	for _, phase := range []string{"awaiting_first_response", "between_polls"} {
		testContext.Run(phase, func(testContext *testing.T) {
			store := remoteTestStore(testContext)
			if _, err := store.access(context.Background(), nil); err != nil {
				testContext.Fatal(err)
			}
			synctest.Test(testContext, func(testContext *testing.T) {
				var output bytes.Buffer
				app := application{store: store, http: newHTTP(), out: &output}
				calls := 0
				app.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
					calls++
					if request.Method != http.MethodGet || request.URL.Host != "dataflux.example.com" || request.URL.Path != "/api/tasks/task-1" || request.Header.Get("Authorization") != "Bearer fixture-token" {
						testContext.Errorf("unexpected watch request: %s %s", request.Method, request.URL)
					}
					if phase == "awaiting_first_response" {
						<-request.Context().Done()
						return nil, request.Context().Err()
					}
					return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"id":"task-1","status":"running"}`))}, nil
				})
				command := app.root()
				command.SetArgs([]string{"tasks", "watch", "--task-id", "task-1", "--token=fixture-token", "--interval=2s", "--timeout=20ms", "-o=ndjson"})
				started := time.Now()
				err := command.ExecuteContext(context.Background())
				if err == nil || code(err) != 7 || err.Error() != "watch_timeout" || calls != 1 {
					testContext.Fatalf("err=%v calls=%d output=%q", err, calls, output.String())
				}
				if elapsed := time.Since(started); elapsed != 20*time.Millisecond {
					testContext.Fatalf("watch deadline elapsed=%s, want 20ms of virtual time", elapsed)
				}
				if phase == "awaiting_first_response" {
					if output.Len() != 0 {
						testContext.Fatalf("watch emitted before receiving a response: %q", output.String())
					}
				} else if output.String() != "{\"id\":\"task-1\",\"status\":\"running\"}\n" {
					testContext.Fatalf("unexpected first poll output: %q", output.String())
				}
			})
		})
	}
}

func TestWatchPinsAuthorization(testContext *testing.T) {
	for _, scenario := range []struct {
		name, credentials, change string
		refresh                   bool
	}{
		{"explicit environment", "token", "environment", false},
		{"environment credentials", "password", "environment", false},
		{"cached environment", "session", "environment", false},
		{"cached identity", "session", "identity", false},
		{"cached logout", "session", "logout", false},
		{"environment identity", "password", "identity", false},
		{"password refresh", "password", "environment", true},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			testContext.Setenv("DMCTL_USERNAME", "")
			testContext.Setenv("DMCTL_PASSWORD", "")
			var output bytes.Buffer
			app := application{store: remoteTestStore(testContext), http: newHTTP(), out: &output}
			args := []string{"tasks", "watch", "--task-id", "task-1", "--share=fixture-share", "--type=sync", "--interval=2s", "--timeout=10s", "-o=ndjson"}
			wantToken := "fixture-token"
			switch scenario.credentials {
			case "token":
				args = append(args, "--token="+wantToken)
			case "password":
				testContext.Setenv("DMCTL_USERNAME", "original-user")
				testContext.Setenv("DMCTL_PASSWORD", "original-password")
				wantToken = "temporary"
			case "session":
				wantToken = "cached-token"
				if _, err := app.store.access(context.Background(), func(cfg *config) error {
					cfg.Session = &session{"prod", wantToken, time.Now().Add(time.Hour), "original-user", "original-owner"}
					return nil
				}); err != nil {
					testContext.Fatal(err)
				}
			}
			loginCalls, taskCalls, successes := 0, 0, 0
			app.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
				if request.URL.Host != "dataflux.example.com" {
					testContext.Errorf("watch changed environment: %s", request.URL.Host)
				}
				if request.URL.Path == "/api/tokens" {
					loginCalls++
					var credentials struct {
						Username string `json:"username"`
						Password string `json:"password"`
					}
					if request.Method != http.MethodPost || json.NewDecoder(request.Body).Decode(&credentials) != nil || credentials.Username != "original-user" || credentials.Password != "original-password" {
						testContext.Error("watch changed login credentials")
					}
					return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(tokenReply))}, nil
				}
				if request.URL.Path == "/api/auth/me" {
					return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(identityReply))}, nil
				}
				taskCalls++
				if request.Method != http.MethodGet || request.URL.Path != "/api/tasks/task-1" || request.URL.Query().Get("share") != "fixture-share" || request.Header.Get("Authorization") != "Bearer "+wantToken {
					testContext.Error("watch changed task, share credential, or identity")
				}
				if taskCalls == 1 {
					if _, err := app.store.access(request.Context(), func(cfg *config) error {
						if scenario.change == "environment" {
							cfg.Environment = "local"
						}
						cfg.Session = nil
						if scenario.credentials == "session" && scenario.change != "logout" {
							cfg.Session = &session{cfg.Environment, "replacement-token", time.Now().Add(time.Hour), "replacement-user", "replacement-owner"}
						}
						return nil
					}); err != nil {
						testContext.Fatal(err)
					}
					if scenario.credentials == "password" {
						testContext.Setenv("DMCTL_USERNAME", "replacement-user")
						testContext.Setenv("DMCTL_PASSWORD", "replacement-password")
					}
					if scenario.refresh {
						return &http.Response{StatusCode: http.StatusUnauthorized, Header: make(http.Header), Body: http.NoBody}, nil
					}
				}
				successes++
				status := "running"
				if successes > 1 {
					status = "completed"
				}
				body := `{"id":"task-1","task_type":"sync","status":"` + status + `"}`
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			command := app.root()
			command.SetArgs(args)
			err := command.ExecuteContext(context.Background())
			wantTasks, wantLogins := 2, 0
			if scenario.refresh {
				if err == nil || err.Error() != "config_changed" || taskCalls != 1 || loginCalls != 1 || output.Len() != 0 {
					testContext.Fatalf("refresh overwrote changed configuration: err=%v task_calls=%d login_calls=%d", err, taskCalls, loginCalls)
				}
				return
			}
			if scenario.credentials == "password" {
				wantLogins = 1
			}
			if err != nil || taskCalls != wantTasks || loginCalls != wantLogins {
				testContext.Fatalf("err=%v task_calls=%d login_calls=%d", err, taskCalls, loginCalls)
			}
			decoder := json.NewDecoder(&output)
			for _, status := range []string{"running", "completed"} {
				var result struct {
					ID     string `json:"id"`
					Status string `json:"status"`
				}
				if err := decoder.Decode(&result); err != nil || result.ID != "task-1" || result.Status != status {
					testContext.Fatalf("unexpected watch event: %+v err=%v", result, err)
				}
			}
			if err := decoder.Decode(new(any)); err != io.EOF {
				testContext.Fatalf("unexpected extra watch output: %v", err)
			}
		})
	}
}

func TestWatchRefreshesExpiredSession(testContext *testing.T) {
	testContext.Setenv("DMCTL_USERNAME", "fallback-user")
	testContext.Setenv("DMCTL_PASSWORD", "fallback-password")
	var output bytes.Buffer
	app := application{store: remoteTestStore(testContext), http: newHTTP(), out: &output}
	if _, err := app.store.access(context.Background(), func(cfg *config) error {
		cfg.Session = &session{"prod", "cached-token", time.Now().Add(time.Second), "original-user", "original-owner"}
		return nil
	}); err != nil {
		testContext.Fatal(err)
	}
	calls, logins := 0, 0
	app.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		if request.URL.Path == "/api/tokens" {
			logins++
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(tokenReply))}, nil
		}
		if request.URL.Path == "/api/auth/me" {
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(identityReply))}, nil
		}
		calls++
		wantToken := "cached-token"
		status := "running"
		if calls > 1 {
			wantToken, status = "temporary", "completed"
		}
		if request.Method != http.MethodGet || request.URL.Host != "dataflux.example.com" || request.URL.Path != "/api/tasks/task-1" || request.Header.Get("Authorization") != "Bearer "+wantToken {
			testContext.Error("watch did not refresh the expired token")
		}
		body := `{"id":"task-1","status":"` + status + `"}`
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	command := app.root()
	command.SetArgs([]string{"tasks", "watch", "--task-id", "task-1", "--interval=2s", "--timeout=10s", "-o=ndjson"})
	err := command.ExecuteContext(context.Background())
	if err != nil || calls != 2 || logins != 1 || strings.Count(output.String(), "\n") != 2 {
		testContext.Fatalf("err=%v calls=%d stdout=%q", err, calls, output.String())
	}
	cfg, err := app.store.access(context.Background(), nil)
	if err != nil || cfg.Session == nil || cfg.Session.Token != "temporary" {
		testContext.Fatal("watch did not persist the refreshed token")
	}
}
