package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestVersionIsOffline(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	old := Version
	Version = "test-version"
	t.Cleanup(func() { Version = old })
	var out bytes.Buffer
	if status := Run(context.Background(), []string{"version", "--client-only"}, os.Stdin, &out, os.Stderr); status != 0 {
		t.Fatalf("status=%d", status)
	}
	if !strings.Contains(out.String(), "CLI 版本:") || !strings.Contains(out.String(), "test-version") {
		t.Fatalf("output=%q", out.String())
	}
	if _, err := os.Stat(home + "/.dmctl"); !os.IsNotExist(err) {
		t.Fatalf("version touched config: %v", err)
	}
}

func TestVersionQueriesSelectedServerWithoutCredentials(t *testing.T) {
	for _, environment := range []string{"local", "prod"} {
		for _, scenario := range []struct {
			name, body   string
			status, exit int
		}{
			{"success", `{"version":"v2.3.4"}`, 200, 0},
			{"old server", `{"error":"not found"}`, 404, 4},
			{"empty version", `{"version":""}`, 200, 6},
			{"wrong type", `{"version":123}`, 200, 6},
			{"html fallback", `<html>login</html>`, 200, 6},
			{"unavailable", `{}`, 503, 6},
			{"forbidden", `{}`, 403, 3},
			{"too large", strings.Repeat(" ", (16<<10)+1), 200, 6},
		} {
			t.Run(environment+"/"+scenario.name, func(t *testing.T) {
				calls := 0
				client := newHTTP()
				client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
					calls++
					if request.Method != http.MethodGet || request.URL.String() != environmentServer(environment)+"/api/version" || request.Header.Get("Authorization") != "" {
						t.Fatalf("unexpected request: %s %s", request.Method, request.URL)
					}
					if _, ok := request.Context().Deadline(); !ok {
						t.Fatal("version request has no deadline")
					}
					return &http.Response{StatusCode: scenario.status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(scenario.body)), Request: request}, nil
				})
				var output bytes.Buffer
				app := application{store: testStore(t), http: client, out: &output}
				_, err := app.store.access(context.Background(), func(cfg *config) error { cfg.Environment = environment; cfg.Session = nil; return nil })
				if err != nil {
					t.Fatal(err)
				}
				before := configBytes(t, &app)
				t.Setenv("DMCTL_USERNAME", "must-not-login")
				t.Setenv("DMCTL_PASSWORD", "must-not-send")
				command := app.root()
				command.SetArgs([]string{"version", "-o=json"})
				err = command.ExecuteContext(context.Background())
				if calls != 1 || err != nil {
					t.Fatalf("calls=%d error=%v", calls, err)
				}
				var result record
				if json.Unmarshal(output.Bytes(), &result) != nil || result["version"] != Version {
					t.Fatalf("invalid version output: %s", output.String())
				}
				if scenario.exit == 0 && (result["server_version"] != "v2.3.4" || result["environment"] != environment) || scenario.exit != 0 && len(result) != 1 {
					t.Fatalf("invalid server version: %s", output.String())
				}
				if !bytes.Equal(before, configBytes(t, &app)) {
					t.Fatal("version changed config")
				}
			})
		}
	}
}

func TestVersionNetworkFailureKeepsClientVersion(t *testing.T) {
	client := newHTTP()
	client.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, fmt.Errorf("offline") })
	var output bytes.Buffer
	app := application{store: testStore(t), http: client, out: &output}
	command := app.root()
	command.SetArgs([]string{"version", "-o=json"})
	err := command.ExecuteContext(context.Background())
	if err != nil || strings.TrimSpace(output.String()) != `{"version":"`+Version+`"}` {
		t.Fatalf("error=%v output=%s", err, output.String())
	}
}

func TestVersionFailureIsSilent(t *testing.T) {
	for _, format := range []string{"table", "json", "yaml"} {
		t.Run(format, func(t *testing.T) {
			client := newHTTP()
			client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody, Header: make(http.Header), Request: request}, nil
			})
			stderr, err := os.Create(filepath.Join(t.TempDir(), "stderr"))
			if err != nil {
				t.Fatal(err)
			}
			defer stderr.Close()
			var output bytes.Buffer
			app := application{store: testStore(t), http: client, out: &output, errOut: stderr}
			status := app.execute(context.Background(), []string{"version", "-o", format})
			info, err := stderr.Stat()
			if err != nil || status != 0 || info.Size() != 0 || !strings.Contains(output.String(), Version) || strings.Contains(strings.ToLower(output.String()), "server") || strings.Contains(output.String(), "错误") {
				t.Fatalf("status=%d output=%s stderr=%v err=%v", status, output.String(), info, err)
			}
		})
	}
}
