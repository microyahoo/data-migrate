package dmctl

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

const tokenReply = `{"code":0,"access_token":"temporary","token_type":"Bearer","expires_in":60}`
const identityReply = `{"user":{"username":"new"},"ownership_id":"new-owner","capabilities_available":true}`

func sessionFixture(t *testing.T, server *httptest.Server) (*application, config) {
	t.Helper()
	for _, key := range []string{"DMCTL_SERVER", "DMCTL_ACCESS_TOKEN", "DMCTL_USERNAME", "DMCTL_PASSWORD"} {
		t.Setenv(key, "")
	}
	app := &application{store: testStore(t), http: environmentHTTP(t, server), out: io.Discard}
	cfg, err := app.store.access(context.Background(), func(cfg *config) error {
		cfg.Environment = "prod"
		cfg.Session = &session{"prod", "cached", time.Now().Add(time.Hour), "old", "old-owner"}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return app, cfg
}

func configBytes(t *testing.T, app *application) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(app.store.dir, "config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestLoginNeverOverwritesNewerState(t *testing.T) {
	for _, mode := range []string{"explicit", "automatic"} {
		for _, action := range []string{"identity-denied", "logout", "switch", "login"} {
			t.Run(mode+"/"+action, func(t *testing.T) {
				verifying := make(chan struct{})
				resume := make(chan struct{})
				var identities atomic.Int32
				server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch r.Method + " " + r.URL.Path {
					case "POST /api/tokens":
						io.WriteString(w, tokenReply)
					case "GET /api/auth/me":
						if identities.Add(1) == 1 {
							close(verifying)
							<-resume
						}
						if action == "identity-denied" {
							w.WriteHeader(401)
							return
						}
						io.WriteString(w, identityReply)
					default:
						t.Error("unexpected request")
						w.WriteHeader(404)
					}
				}))
				defer server.Close()
				app, before := sessionFixture(t, server)
				ctx := context.Background()
				if mode == "automatic" {
					t.Setenv("DMCTL_USERNAME", "new")
					t.Setenv("DMCTL_PASSWORD", "stub")
					var err error
					before, err = app.store.access(ctx, func(cfg *config) error { cfg.Session = nil; return nil })
					if err != nil {
						t.Fatal(err)
					}
				}
				client := api{app.http, environmentServer("prod")}
				result := make(chan error, 1)
				go func() {
					if mode == "automatic" {
						_, err := app.request(ctx, http.MethodGet, "/api/tasks?page=1&size=1", nil)
						result <- err
						return
					}
					result <- app.finishLogin(ctx, before, "prod", client, "new", "stub")
				}()
				select {
				case <-verifying:
				case err := <-result:
					t.Fatalf("login stopped before identity check: %v", err)
				case <-time.After(5 * time.Second):
					close(resume)
					t.Fatal("missing identity check")
				}
				var err error
				switch action {
				case "login":
					err = app.finishLogin(ctx, before, "prod", client, "new", "stub")
				case "logout", "switch":
					args := map[string][]string{"logout": {"logout"}, "switch": {"env", "switch", "--name", "local"}}
					other := application{store: app.store, out: io.Discard}
					root := other.root()
					root.SetArgs(args[action])
					err = root.ExecuteContext(ctx)
				}
				if err != nil {
					close(resume)
					t.Fatal(err)
				}
				want := configBytes(t, app)
				close(resume)
				err = <-result
				message := "config_changed"
				if action == "identity-denied" {
					message = "unauthenticated"
				}
				if err == nil || err.Error() != message || !bytes.Equal(want, configBytes(t, app)) {
					t.Fatalf("stale login result: %v", err)
				}
			})
		}
	}
}

func TestCredentialSelectionAndBusinessDenial(t *testing.T) {
	for _, tc := range []struct {
		name, token, envToken, user, password, expected string
		useCache                                        bool
		wantCalls                                       int
	}{
		{"explicit", "explicit", "env", "user", "pass", "explicit", false, 2},
		{"token-env-ignored-by-cache", "", "env", "user", "pass", "cached", true, 2},
		{"password", "", "", "user", "pass", "temporary", false, 4},
		{"cache", "", "", "", "", "cached", true, 2},
		{"switched-environment", "", "", "", "", "", false, 0},
		{"partial-password", "", "", "user", "", "", false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Method == "POST" && r.URL.Path == "/api/tokens" {
					io.WriteString(w, tokenReply)
					return
				}
				if r.Method != "GET" || r.Header.Get("Authorization") != "Bearer "+tc.expected {
					t.Error("unexpected credential or method")
				}
				switch r.URL.Path {
				case "/api/auth/me":
					io.WriteString(w, identityReply)
				case "/api/shards/known/progress":
					w.WriteHeader(403)
				default:
					t.Error("unexpected route")
					w.WriteHeader(404)
				}
			}))
			defer server.Close()
			app, _ := sessionFixture(t, server)
			if !tc.useCache {
				for _, name := range []string{"local", "prod"} {
					root := app.root()
					root.SetArgs([]string{"env", "switch", "--name", name})
					if err := root.ExecuteContext(context.Background()); err != nil {
						t.Fatal(err)
					}
				}
			}
			before := configBytes(t, app)
			app.token = tc.token
			t.Setenv("DMCTL_ACCESS_TOKEN", tc.envToken)
			t.Setenv("DMCTL_USERNAME", tc.user)
			t.Setenv("DMCTL_PASSWORD", tc.password)
			_, err := app.read(context.Background(), "")
			if tc.wantCalls != 0 && err != nil {
				t.Fatal(err)
			}
			if tc.wantCalls == 0 && (err == nil || code(err) != 3) {
				t.Fatal("cached credential used")
			}
			if tc.name == "password" {
				cfg, err := app.store.access(context.Background(), nil)
				if err != nil || cfg.Session == nil || cfg.Session.Token != "temporary" || cfg.Session.Environment != "prod" {
					t.Fatal("automatic login did not cache the new session")
				}
				before = configBytes(t, app)
			}
			_, err = app.read(context.Background(), "known")
			if err == nil || code(err) != 3 || tc.wantCalls != 0 && err.Error() != "forbidden" || int(calls.Load()) != tc.wantCalls {
				t.Fatalf("err=%v calls=%d", err, calls.Load())
			}
			if !bytes.Equal(before, configBytes(t, app)) {
				t.Fatal("read changed cached identity")
			}
		})
	}
}

type partialOutput struct{ writes int }

func (out *partialOutput) Write(data []byte) (int, error) {
	out.writes++
	return len(data) / 2, io.ErrShortWrite
}

func TestPartialOutputAfterLogout(t *testing.T) {
	server := httptest.NewTLSServer(http.NotFoundHandler())
	defer server.Close()
	app, before := sessionFixture(t, server)
	out := &partialOutput{}
	app.out = out
	root := app.root()
	root.SetArgs([]string{"logout", "-o", "json"})
	err := root.ExecuteContext(context.Background())
	if err == nil || err.Error() != "output_failed" || code(err) != 6 || out.writes != 1 {
		t.Fatalf("output failure: %v", err)
	}
	after, err := app.store.access(context.Background(), nil)
	if err != nil || after.Session != nil || after.Revision != before.Revision+1 {
		t.Fatal("logout rolled back or replayed")
	}
}
