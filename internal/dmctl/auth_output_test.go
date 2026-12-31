package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"go.yaml.in/yaml/v3"
)

func TestLogoutOnlyClearsCachedSession(testContext *testing.T) {
	var calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		calls.Add(1)
		switch request.Method + " " + request.URL.Path {
		case "POST /api/tokens":
			io.WriteString(writer, tokenReply)
		case "GET /api/auth/me":
			io.WriteString(writer, identityReply)
		default:
			testContext.Error("unexpected request")
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	app, _ := sessionFixture(testContext, server)
	command := app.root()
	command.SetArgs([]string{"logout"})
	if err := command.ExecuteContext(context.Background()); err != nil {
		testContext.Fatal(err)
	}
	for _, args := range [][]string{{"whoami"}, {"tasks", "list"}} {
		command := app.root()
		command.SetArgs(args)
		if err := command.ExecuteContext(context.Background()); err == nil || err.Error() != "login_required" || code(err) != 3 {
			testContext.Fatalf("logout retained a session for %v: %v", args, err)
		}
	}
	if calls.Load() != 0 {
		testContext.Fatalf("logout made %d authentication/business requests", calls.Load())
	}
	fresh := application{store: app.store, http: app.http, out: io.Discard}
	command = fresh.root()
	command.SetArgs([]string{"whoami", "--token=explicit"})
	if err := command.ExecuteContext(context.Background()); err != nil || calls.Load() != 1 {
		testContext.Fatalf("explicit token rejected: %v calls=%d", err, calls.Load())
	}
	before, err := app.store.access(context.Background(), nil)
	if err != nil || before.Session != nil || bytes.Contains(configBytes(testContext, app), []byte("logged_out")) {
		testContext.Fatalf("logout retained state or explicit token was cached: %v", err)
	}
	testContext.Setenv("DMCTL_USERNAME", "new")
	testContext.Setenv("DMCTL_PASSWORD", "stub")
	command = fresh.root()
	command.SetArgs([]string{"whoami"})
	if err := command.ExecuteContext(context.Background()); err != nil || calls.Load() != 4 {
		testContext.Fatalf("automatic login after logout failed: %v calls=%d", err, calls.Load())
	}
	after, err := app.store.access(context.Background(), nil)
	if err != nil || after.Session == nil || after.Session.Environment != "prod" || after.Session.Token != "temporary" {
		testContext.Fatalf("automatic login did not cache session: %v", err)
	}
	command = fresh.root()
	command.SetArgs([]string{"whoami"})
	if err := command.ExecuteContext(context.Background()); err != nil || calls.Load() != 5 {
		testContext.Fatalf("new session rejected: %v calls=%d", err, calls.Load())
	}
}

func TestAuthenticationOutput(testContext *testing.T) {
	for _, format := range []string{"table", "json", "yaml"} {
		testContext.Run(format, func(testContext *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				if request.URL.Path == "/api/tokens" {
					io.WriteString(writer, tokenReply)
					return
				}
				io.WriteString(writer, identityReply)
			}))
			defer server.Close()
			app, _ := sessionFixture(testContext, server)
			testContext.Setenv("DMCTL_USERNAME", "new")
			testContext.Setenv("DMCTL_PASSWORD", "stub")
			var output bytes.Buffer
			app.out = &output
			for _, name := range []string{"login", "whoami", "logout"} {
				output.Reset()
				command := app.root()
				command.SetArgs([]string{name, "-o=" + format})
				if err := command.ExecuteContext(context.Background()); err != nil {
					testContext.Fatal(err)
				}
				if strings.Contains(output.String(), "ownership_id") || strings.Contains(output.String(), "new-owner") || strings.Contains(output.String(), "capabilities_available") || strings.Contains(output.String(), "temporary") {
					testContext.Fatalf("identity output exposes internal fields: %s", output.String())
				}
				if format == "table" {
					if name == "logout" {
						if output.String() != "✓ 已清除登录缓存（prod）\n" {
							testContext.Fatalf("logout output: %q", output.String())
						}
					} else if !strings.Contains(output.String(), "环境:") || !strings.Contains(output.String(), "用户名:") || !strings.Contains(output.String(), "prod") || !strings.Contains(output.String(), "new") {
						testContext.Fatalf("identity output: %q", output.String())
					}
					if name == "login" && !strings.HasPrefix(output.String(), "✓ 登录成功\n") {
						testContext.Fatalf("missing login success: %q", output.String())
					}
					continue
				}
				var value map[string]any
				var err error
				if format == "json" {
					err = json.Unmarshal(output.Bytes(), &value)
				} else {
					err = yaml.Unmarshal(output.Bytes(), &value)
				}
				if err != nil || len(value) != 2 || value["environment"] != "prod" || name != "logout" && value["username"] != "new" || name == "logout" && value["session_cleared"] != true {
					testContext.Fatalf("structured authentication output: %#v %v", value, err)
				}
			}
		})
	}
}

func TestAuthenticationEmailOutput(testContext *testing.T) {
	for _, email := range []string{"alice@example.com", "", "  "} {
		for _, format := range []string{"table", "json", "yaml"} {
			testContext.Run(format+"/"+email, func(testContext *testing.T) {
				var calls atomic.Int32
				server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
					calls.Add(1)
					if request.URL.Path == "/api/tokens" {
						io.WriteString(writer, tokenReply)
						return
					}
					if request.URL.Path != "/api/auth/me" {
						testContext.Errorf("unexpected request: %s", request.URL.Path)
					}
					json.NewEncoder(writer).Encode(record{"user": record{"username": "alice"}, "ownership_id": "iam:123", "capabilities_available": true, "email": email})
				}))
				defer server.Close()
				app, _ := sessionFixture(testContext, server)
				testContext.Setenv("DMCTL_USERNAME", "alice")
				testContext.Setenv("DMCTL_PASSWORD", "stub")
				var output bytes.Buffer
				app.out = &output
				for _, name := range []string{"login", "whoami"} {
					output.Reset()
					command := app.root()
					command.SetArgs([]string{name, "-o=" + format})
					if err := command.ExecuteContext(context.Background()); err != nil {
						testContext.Fatal(err)
					}
					wantEmail := strings.TrimSpace(email)
					if format == "table" {
						if wantEmail != "" {
							lines := strings.Split(strings.TrimSpace(output.String()), "\n")
							if !strings.HasPrefix(lines[len(lines)-1], "邮箱:") || strings.Index(output.String(), "环境:") > strings.Index(output.String(), "用户名:") {
								testContext.Fatalf("incorrect identity field order: %s", output.String())
							}
						}
						if wantEmail != "" && (!strings.Contains(output.String(), "邮箱:") || !strings.Contains(output.String(), wantEmail)) || wantEmail == "" && strings.Contains(output.String(), "邮箱:") {
							testContext.Fatalf("invalid email display: %s", output.String())
						}
					} else {
						var value record
						if err := yaml.Unmarshal(output.Bytes(), &value); err != nil {
							testContext.Fatal(err)
						}
						if value["environment"] != "prod" || value["username"] != "alice" || wantEmail != "" && (value["email"] != wantEmail || len(value) != 3) || wantEmail == "" && len(value) != 2 {
							testContext.Fatalf("invalid identity output: %#v", value)
						}
					}
				}
				if calls.Load() != 3 {
					testContext.Fatalf("extra identity requests: %d", calls.Load())
				}
			})
		}
	}
}

func TestMissingSessionHumanError(testContext *testing.T) {
	testContext.Setenv("DMCTL_USERNAME", "")
	testContext.Setenv("DMCTL_PASSWORD", "")
	errorFile, err := os.Create(filepath.Join(testContext.TempDir(), "stderr"))
	if err != nil {
		testContext.Fatal(err)
	}
	defer errorFile.Close()
	app := application{store: remoteTestStore(testContext), out: io.Discard, errOut: errorFile}
	if status := app.execute(context.Background(), []string{"whoami"}); status != 3 {
		testContext.Fatalf("status=%d", status)
	}
	if _, err := errorFile.Seek(0, io.SeekStart); err != nil {
		testContext.Fatal(err)
	}
	output, err := io.ReadAll(errorFile)
	if err != nil || string(output) != "错误: 尚未登录，请运行 dmctl login\n" {
		testContext.Fatalf("human error: %q %v", output, err)
	}
}
