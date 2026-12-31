package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type environmentTransport struct {
	target    *url.URL
	transport http.RoundTripper
}

func (transport environmentTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.URL.Scheme != "https" || request.URL.Host != "dataflux.example.com" {
		return nil, fmt.Errorf("unexpected environment URL")
	}
	request = request.Clone(request.Context())
	request.URL.Scheme = transport.target.Scheme
	request.URL.Host = transport.target.Host
	return transport.transport.RoundTrip(request)
}

func environmentHTTP(t *testing.T, server *httptest.Server) *http.Client {
	t.Helper()
	target, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	client := newHTTP()
	client.Transport = environmentTransport{target, server.Client().Transport}
	return client
}

func TestEnvironmentCommands(t *testing.T) {
	t.Setenv("DMCTL_LOCAL_SERVER", "")
	app := application{store: testStore(t)}
	execute := func(args ...string) (string, error) {
		var out bytes.Buffer
		app.out = &out
		root := app.root()
		root.SetArgs(append(args, "-o", "json"))
		err := root.ExecuteContext(context.Background())
		return out.String(), err
	}
	for _, environment := range []string{"prod", "local", "prod"} {
		if _, err := execute("env", "switch", "--name", environment); err != nil {
			t.Fatal(err)
		}
		out, err := execute("env", "list")
		var result struct {
			Environment string `json:"environment"`
			Server      string `json:"server"`
			Items       []struct {
				Environment string `json:"environment"`
				Server      string `json:"server"`
				Current     bool   `json:"current"`
			} `json:"items"`
		}
		if err != nil || json.Unmarshal([]byte(out), &result) != nil || result.Environment != environment || result.Server != environmentServer(environment) || len(result.Items) != 2 {
			t.Fatalf("%s: %s %v", environment, out, err)
		}
		for index, name := range []string{"prod", "local"} {
			item := result.Items[index]
			if item.Environment != name || item.Server != environmentServer(name) || item.Current != (name == environment) {
				t.Fatalf("incorrect environment list: %s", out)
			}
		}
	}
	before := configBytes(t, &app)
	for _, args := range [][]string{
		{"env", "local"}, {"env", "--switch", "local"}, {"env", "dev"},
		{"env", "list", "local"}, {"env", "list", "--name", "local"},
		{"env", "switch"}, {"env", "switch", "--name="}, {"env", "switch", "--name", "dev"},
		{"env", "switch", "local"}, {"env", "switch", "--name", "local", "prod"},
		{"profile", "show"}, {"auth", "whoami"},
		{"whoami", "--profile", "local"}, {"login", "--server", "https://other.invalid"},
	} {
		if _, err := execute(args...); err == nil {
			t.Fatalf("accepted %v", args)
		}
		if !bytes.Equal(before, configBytes(t, &app)) {
			t.Fatal("invalid command changed config")
		}
	}
	for _, name := range []string{"login", "logout", "whoami"} {
		command, args, err := app.root().Find([]string{name})
		if err != nil || len(args) != 0 || command.Name() != name || command.Parent().Name() != "dmctl" {
			t.Fatalf("not a top-level command: %s", name)
		}
	}
}

func TestEnvironmentHelpOffline(t *testing.T) {
	for _, args := range [][]string{
		{"env"}, {"env", "--help"}, {"env", "list", "--help"}, {"env", "switch", "--help"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			var output bytes.Buffer
			app := application{store: testStore(t), out: &output}
			command := app.root()
			command.SetArgs(args)
			if err := command.ExecuteContext(context.Background()); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(output.String(), "用法：") || strings.Contains(output.String(), "--switch") {
				t.Fatalf("unexpected help: %s", output.String())
			}
			if _, err := os.Stat(app.store.dir); !os.IsNotExist(err) {
				t.Fatal("help accessed config")
			}
		})
	}
}

func TestEnvironmentInvalidSwitchDoesNotCreateConfig(t *testing.T) {
	for _, args := range [][]string{
		{"env", "switch"}, {"env", "switch", "--name="}, {"env", "switch", "--name", "dev"},
		{"env", "switch", "local"}, {"env", "list", "--name", "prod"}, {"env", "--switch", "prod"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			var output bytes.Buffer
			app := application{store: testStore(t), out: &output}
			command := app.root()
			command.SetArgs(args)
			if err := command.ExecuteContext(context.Background()); err == nil || code(err) != 2 {
				t.Fatalf("expected argument error: %v", err)
			}
			if output.Len() != 0 {
				t.Fatalf("invalid arguments produced stdout: %s", output.String())
			}
			if _, err := os.Stat(app.store.dir); !os.IsNotExist(err) {
				t.Fatal("invalid arguments accessed config")
			}
		})
	}
}

func TestEnvironmentDefaultAndNoop(t *testing.T) {
	app := application{store: testStore(t), out: io.Discard}
	cfg, err := app.store.access(context.Background(), nil)
	if err != nil || cfg.Environment != "local" {
		t.Fatalf("default: %+v %v", cfg, err)
	}
	server := httptest.NewTLSServer(http.NotFoundHandler())
	defer server.Close()
	loggedIn, _ := sessionFixture(t, server)
	before := configBytes(t, loggedIn)
	root := loggedIn.root()
	root.SetArgs([]string{"env", "switch", "--name", "prod"})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, configBytes(t, loggedIn)) {
		t.Fatal("same environment discarded login")
	}
	root = loggedIn.root()
	root.SetArgs([]string{"env", "list"})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, configBytes(t, loggedIn)) {
		t.Fatal("listing environments changed config")
	}
}

func TestEnvironmentCompletionOffline(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	var out bytes.Buffer
	status := Run(context.Background(), []string{"__complete", "env", "switch", "--name", ""}, os.Stdin, &out, os.Stderr)
	if status != 0 || !strings.Contains(out.String(), "local\n") || !strings.Contains(out.String(), "prod\n") {
		t.Fatalf("completion: %d %s", status, out.String())
	}
	if _, err := os.Stat(filepath.Join(home, ".dmctl")); !os.IsNotExist(err) {
		t.Fatal("completion accessed config")
	}
}

func TestEnvironmentTableMarksCurrent(t *testing.T) {
	for _, scenario := range []struct {
		name        string
		args        []string
		environment string
	}{
		{"default", []string{"env", "list"}, "local"},
		{"explicit table", []string{"env", "list", "-o", "table"}, "local"},
		{"switch local", []string{"env", "switch", "--name", "local"}, "local"},
		{"switch prod", []string{"env", "switch", "--name", "prod"}, "prod"},
		{"switch prod table", []string{"env", "switch", "--name", "prod", "-o", "table"}, "prod"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			var output bytes.Buffer
			app := application{store: testStore(t), out: &output}
			command := app.root()
			command.SetArgs(scenario.args)
			if err := command.ExecuteContext(context.Background()); err != nil {
				t.Fatal(err)
			}
			for _, want := range []string{"环境", "服务地址", environmentServer("prod"), environmentServer("local")} {
				if strings.Count(output.String(), want) != 1 {
					t.Fatalf("expected %s exactly once: %s", want, output.String())
				}
			}
			if !strings.Contains(output.String(), "| 当前 | "+scenario.environment+" ") {
				t.Fatalf("missing current environment marker: %s", output.String())
			}
			if strings.Contains(output.String(), "true") || strings.Contains(output.String(), "false") {
				t.Fatalf("raw boolean in table: %s", output.String())
			}
			assertTableAlignment(t, output.String())
		})
	}
}

func TestRejectInvalidEnvironmentConfig(t *testing.T) {
	for _, data := range []string{
		"schema_version: 2\nenvironment: dev\n",
		"schema_version: 2\nenvironment: local\nserver: https://other.invalid\n",
		"schema_version: 2\nenvironment: local\nactive_session:\n  environment: prod\n  access_token: secret\n",
		"schema_version: 1\ncurrent_profile: custom\nprofiles:\n  custom:\n    server: https://other.invalid\n",
	} {
		if _, err := decodeConfig([]byte(data)); err == nil {
			t.Fatal("invalid environment config accepted")
		}
	}
}

func TestEnvironmentDefinitionsAreSingleSource(t *testing.T) {
	if got := strings.Join(environmentNames(), ","); got != "prod,local" {
		t.Fatalf("environment names = %q", got)
	}
	hosts := reservedEnvironmentHosts()
	if len(hosts) != 1 || !hosts["dataflux.example.com"] {
		t.Fatalf("reserved hosts = %v", hosts)
	}

}

func TestDefaultEnvironmentIsExplicit(t *testing.T) {
	if defaultEnvironment != "local" || environmentServer(defaultEnvironment) == "" {
		t.Fatalf("default environment = %q", defaultEnvironment)
	}
}
