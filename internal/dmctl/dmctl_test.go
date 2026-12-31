package dmctl

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func testStore(t *testing.T) configStore {
	t.Helper()
	return configStore{filepath.Join(t.TempDir(), ".dmctl")}
}
func TestEnvironmentRoundTrip(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	_, err := store.access(ctx, func(cfg *config) error {
		cfg.Environment = "prod"
		cfg.Session = &session{"prod", "dummy", time.Now().Add(time.Hour), "user", "owner"}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	app := application{store: store, out: io.Discard}
	root := app.root()
	root.SetArgs([]string{"env", "switch", "--name", "local"})
	if err = root.ExecuteContext(ctx); err != nil {
		t.Fatal(err)
	}
	cfg, err := store.access(ctx, nil)
	if err != nil || cfg.Environment != "local" || cfg.Session != nil || cfg.Revision != 2 {
		t.Fatalf("unexpected state or error: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(store.dir, "config.yaml"))
	if err != nil || bytes.Contains(data, []byte("dummy")) {
		t.Fatal("old token persisted")
	}
}
func TestAtomicConfig(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	if _, err := store.access(ctx, func(cfg *config) error { return nil }); err != nil {
		t.Fatal(err)
	}
	tmp := filepath.Join(store.dir, "config.yaml.tmp")
	if err := os.WriteFile(tmp, []byte("unfinished"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.access(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(tmp); !os.IsNotExist(err) {
		t.Fatal("unexpected leftover")
	}
	path := filepath.Join(store.dir, "config.yaml")
	data := []byte("schema_version: 99\nprofiles: {}\n")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.access(ctx, func(cfg *config) error { return nil }); err == nil {
		t.Fatal("invalid schema accepted")
	}
	after, _ := os.ReadFile(path)
	if !bytes.Equal(data, after) {
		t.Fatal("invalid config overwritten")
	}
}
func TestRemoteRead(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   int
	}{{"ok", 200, `{"bytes_done":0,"transfers":0,"speed":0}`, 0}, {"denied", 403, "secret", 3}, {"missing", 404, "secret", 4}, {"oversize", 200, strings.Repeat(" ", 17000), 6}, {"unexpected collection", 200, `{"bytes_done":1,"transfers":0,"speed":0,"transferring":["file"]}`, 6}} {
		t.Run(tc.name, func(t *testing.T) {
			requests := 0
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests++
				if r.Method != "GET" || r.URL.String() != "/api/shards/s-1/progress" || r.Header.Get("Authorization") != "Bearer fake" {
					t.Errorf("unexpected request")
				}
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			}))
			defer server.Close()
			cfg := testStore(t)
			ctx := context.Background()
			_, err := cfg.access(ctx, func(c *config) error { c.Environment = "prod"; return nil })
			if err != nil {
				t.Fatal(err)
			}
			app := application{store: cfg, http: environmentHTTP(t, server), token: "fake"}
			_, err = app.read(ctx, "s-1")
			if (tc.want == 0) != (err == nil) || err != nil && code(err) != tc.want || requests != 1 {
				t.Fatalf("requests=%d err=%v", requests, err)
			}
			t.Setenv("DMCTL_SERVER", "https://other.invalid")
			if _, _, target, err := app.target(ctx); err != nil || target.server != environmentServer("prod") || requests != 1 {
				t.Fatal("environment URL overridden")
			}
		})
	}
}
func TestPasswordTokenAndIdentity(t *testing.T) {
	var routes []string
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		routes = append(routes, r.Method+" "+r.URL.Path)
		switch r.URL.Path {
		case "/api/tokens":
			if r.Header.Get("Authorization") != "" {
				t.Error("authorization on login")
			}
			io.WriteString(w, `{"code":0,"token_type":"Bearer","access_token":"short","expires_in":60,"refresh_token":"discard"}`)
		case "/api/auth/me":
			if r.Header.Get("Authorization") != "Bearer short" {
				t.Error("wrong token")
			}
			io.WriteString(w, `{"user":{"username":"usr"},"ownership_id":"opaque","capabilities_available":false}`)
		default:
			t.Error("unexpected endpoint")
		}
	}))
	defer server.Close()
	client := api{server.Client(), server.URL}
	token, _, err := client.login(context.Background(), "usr", "pass")
	if err != nil {
		t.Fatal(err)
	}
	me, err := client.me(context.Background(), token)
	if err != nil || me["ownership_id"] != "opaque" || me["capabilities_available"] != false || me["email"] != "" || len(me) != 4 || len(routes) != 2 {
		t.Fatal("unexpected login/identity")
	}
}
func TestOfflineCompletion(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	for _, shell := range []string{"bash", "zsh", "fish", "powershell"} {
		var out bytes.Buffer
		status := Run(context.Background(), []string{"completion", shell}, os.Stdin, &out, os.Stderr)
		if status != 0 || !strings.Contains(out.String(), "dmctl") {
			t.Fatal(shell, status)
		}
	}
	for _, args := range [][]string{{"task", "shard", "progress", "--shard-id", ""}, {"whoami", "--token", ""}, {"env", "switch", "--name", "prod", ""}} {
		var out bytes.Buffer
		status := Run(context.Background(), append([]string{"__complete"}, args...), os.Stdin, &out, os.Stderr)
		if status != 0 || strings.TrimSpace(out.String()) != ":4" {
			t.Fatalf("%v: %d %q", args, status, out.String())
		}
	}
	if _, err := os.Stat(filepath.Join(home, ".dmctl")); !os.IsNotExist(err) {
		t.Fatal("completion touched config")
	}
}
func TestRedirectNeverReplays(t *testing.T) {
	other := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("credential sent to redirect") }))
	defer other.Close()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, other.URL, 307) }))
	defer server.Close()
	client := api{newHTTP(), server.URL}
	client.http.Transport = server.Client().Transport
	_, err := client.me(context.Background(), "dummy")
	if err == nil {
		t.Fatal("redirect accepted")
	}
}

func remoteTestStore(t *testing.T) configStore {
	t.Helper()
	s := testStore(t)
	if _, err := s.access(context.Background(), func(c *config) error {
		c.Environment = "prod"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return s
}
