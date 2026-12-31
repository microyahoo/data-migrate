package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestLocalEnvironmentServerOverride(t *testing.T) {
	t.Setenv("DMCTL_LOCAL_SERVER", " http://192.168.1.10:8443/ ")
	if got := environmentServer("local"); got != "http://192.168.1.10:8443" {
		t.Fatalf("local server = %q", got)
	}
	t.Setenv("DMCTL_LOCAL_SERVER", "")
	if got := environmentServer("local"); got != defaultLocalServer {
		t.Fatalf("default local server = %q", got)
	}
	t.Setenv("DMCTL_LOCAL_SERVER", "http://127.0.0.1:8080/")
	if got := environmentServer("local"); got != "http://127.0.0.1:8080" {
		t.Fatalf("canonical local server = %q", got)
	}
}

func TestLocalEnvironmentAllowsAnonymousRequests(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Fatalf("local request carried Authorization: %q", r.Header.Get("Authorization"))
		}
		if r.Method != http.MethodGet || r.URL.Path != "/api/admin/log-level" {
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"level":"info"}`))
	}))
	defer server.Close()
	t.Setenv("DMCTL_LOCAL_SERVER", server.URL)

	var output bytes.Buffer
	app := application{store: testStore(t), http: server.Client(), out: &output}
	root := app.root()
	root.SetArgs([]string{"env", "switch", "--name", "local"})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	output.Reset()
	root = app.root()
	root.SetArgs([]string{"log-level", "show", "-o", "json"})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	var result map[string]string
	if err := json.Unmarshal(output.Bytes(), &result); err != nil || result["level"] != "info" {
		t.Fatalf("output = %s, err=%v", output.String(), err)
	}
}

func TestLocalEnvironmentRejectsLogin(t *testing.T) {
	t.Setenv("DMCTL_LOCAL_SERVER", "")
	app := application{store: testStore(t), out: new(bytes.Buffer)}
	root := app.root()
	root.SetArgs([]string{"env", "switch", "--name", "local"})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	root = app.root()
	root.SetArgs([]string{"login"})
	err := root.ExecuteContext(context.Background())
	if err == nil || code(err) != 2 || !strings.Contains(err.Error(), "local_environment_uses_no_login") {
		t.Fatalf("err = %v, want local login rejection", err)
	}
}

func TestLocalEnvironmentIgnoresAmbientCredentialsAndSession(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Fatalf("local request carried Authorization: %q", r.Header.Get("Authorization"))
		}
		if r.Method != http.MethodGet || r.URL.Path != "/api/admin/log-level" {
			t.Fatalf("unexpected request (login must not run): %s %s", r.Method, r.URL)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"level":"info"}`))
	}))
	defer server.Close()
	t.Setenv("DMCTL_LOCAL_SERVER", server.URL)
	t.Setenv("DMCTL_USERNAME", "ambient-user")
	t.Setenv("DMCTL_PASSWORD", "ambient-password")

	store := testStore(t)
	if _, err := store.access(context.Background(), func(cfg *config) error {
		cfg.Environment = "local"
		cfg.Session = &session{"local", "cached-token", time.Now().Add(time.Hour), "cached-user", "cached-owner"}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	app := application{store: store, http: server.Client(), out: &output}
	root := app.root()
	root.SetArgs([]string{"log-level", "show", "-o", "json"})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), `"level":"info"`) {
		t.Fatalf("output = %s", output.String())
	}
}

func TestLocalEnvironmentRejectsReservedOrInvalidServer(t *testing.T) {
	for _, server := range []string{
		"https://dataflux.example.com",
		"https://dataflux.example.com.",
		"ftp://127.0.0.1:8080",
		"not-a-url",
		"http://127.0.0.1:8080/api",
		"http://127.0.0.1:8080?x=1",
		"http://u:p@127.0.0.1:8080",
	} {
		t.Run(server, func(t *testing.T) {
			t.Setenv("DMCTL_LOCAL_SERVER", server)
			app := application{store: testStore(t), out: new(bytes.Buffer)}
			root := app.root()
			root.SetArgs([]string{"env", "switch", "--name", "local"})
			err := root.ExecuteContext(context.Background())
			if err == nil || code(err) != 2 || !strings.Contains(err.Error(), "invalid_local_server") {
				t.Fatalf("err = %v, want invalid_local_server", err)
			}
		})
	}
}

func TestConfirmationTargetLabelIncludesLocalServer(t *testing.T) {
	if got := confirmationTargetLabel(&authorization{config: config{Environment: "local"}, client: api{server: "http://192.168.1.10:8443"}}); got != "local http://192.168.1.10:8443" {
		t.Fatalf("local label = %q", got)
	}
	if got := confirmationTargetLabel(&authorization{config: config{Environment: "prod"}}); got != "prod" {
		t.Fatalf("prod label = %q", got)
	}
}

func TestLocalAuthenticationRequiredUsesTokenHint(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"unauthorized"}`))
	}))
	defer server.Close()
	t.Setenv("DMCTL_LOCAL_SERVER", server.URL)

	store := testStore(t)
	if _, err := store.access(context.Background(), func(cfg *config) error {
		cfg.Environment = "local"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	app := application{store: store, http: server.Client(), out: new(bytes.Buffer)}
	root := app.root()
	root.SetArgs([]string{"log-level", "show"})
	err := root.ExecuteContext(context.Background())
	if err == nil || code(err) != 3 || !strings.Contains(err.Error(), "local_authentication_required") {
		t.Fatalf("err = %v, want local_authentication_required", err)
	}
}

func TestEnvironmentListMarksInvalidLocal(t *testing.T) {
	t.Setenv("DMCTL_LOCAL_SERVER", "ftp://127.0.0.1:8080")
	var output bytes.Buffer
	app := application{store: testStore(t), out: &output}
	root := app.root()
	root.SetArgs([]string{"env", "list", "-o", "json"})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	var result struct {
		Items []struct {
			Environment string `json:"environment"`
			Invalid     bool   `json:"invalid"`
		} `json:"items"`
	}
	if err := json.Unmarshal(output.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	for _, item := range result.Items {
		if item.Environment == "local" && !item.Invalid {
			t.Fatalf("local not marked invalid: %s", output.String())
		}
	}

	var table bytes.Buffer
	tableApp := application{store: testStore(t), out: &table}
	tableRoot := tableApp.root()
	tableRoot.SetArgs([]string{"env", "list"})
	if err := tableRoot.ExecuteContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(table.String(), "无效") || !strings.Contains(table.String(), "是") {
		t.Fatalf("table does not mark local invalid: %s", table.String())
	}
}

func TestHealthcheckRejectsInvalidLocalServer(t *testing.T) {
	store := testStore(t)
	if _, err := store.access(context.Background(), func(cfg *config) error {
		cfg.Environment = "local"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DMCTL_LOCAL_SERVER", "ftp://127.0.0.1:8080")
	app := application{store: store, out: new(bytes.Buffer)}
	root := app.root()
	root.SetArgs([]string{"healthcheck"})
	if err := root.ExecuteContext(context.Background()); err == nil {
		t.Fatal("healthcheck accepted an invalid local server")
	}
}

func TestLocalWriteWithoutYesNeedsConfirmation(t *testing.T) {
	t.Setenv("DMCTL_LOCAL_SERVER", "http://127.0.0.1:8080")
	store := testStore(t)
	if _, err := store.access(context.Background(), func(cfg *config) error {
		cfg.Environment = "local"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	app := application{store: store, out: new(bytes.Buffer)}
	root := app.root()
	root.SetArgs([]string{"log-level", "set", "--level", "info"})
	err := root.ExecuteContext(context.Background())
	if err == nil || code(err) != 2 || !strings.Contains(err.Error(), "confirmation_requires_yes") {
		t.Fatalf("err = %v, want confirmation_requires_yes", err)
	}
}
