package dmctl

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func confirmationTerminal(testContext *testing.T) (*os.File, *os.File) {
	testContext.Helper()
	master, err := os.OpenFile("/dev/ptmx", os.O_RDWR|unix.O_NOCTTY, 0600)
	if err != nil {
		testContext.Fatal(err)
	}
	testContext.Cleanup(func() { master.Close() })
	if err := unix.IoctlSetPointerInt(int(master.Fd()), unix.TIOCSPTLCK, 0); err != nil {
		testContext.Fatal(err)
	}
	number, err := unix.IoctlGetInt(int(master.Fd()), unix.TIOCGPTN)
	if err != nil {
		testContext.Fatal(err)
	}
	slave, err := os.OpenFile(fmt.Sprintf("/dev/pts/%d", number), os.O_RDWR|unix.O_NOCTTY, 0600)
	if err != nil {
		testContext.Fatal(err)
	}
	testContext.Cleanup(func() { slave.Close() })
	return master, slave
}

func TestWriteConfirmationPinsEnvironmentAndIdentity(testContext *testing.T) {
	for _, credentials := range []string{"token", "password", "session"} {
		for _, operation := range []string{"mutation", "upload"} {
			for _, change := range []string{"none", "same-environment", "switch", "switch-back", "login", "logout"} {
				testContext.Run(credentials+"/"+operation+"/"+change, func(testContext *testing.T) {
					testContext.Setenv("DMCTL_USERNAME", "")
					testContext.Setenv("DMCTL_PASSWORD", "")
					master, terminal := confirmationTerminal(testContext)
					var output bytes.Buffer
					var calls atomic.Int32
					app := application{store: remoteTestStore(testContext), http: newHTTP(), in: terminal, errOut: terminal, reader: bufio.NewReader(terminal), out: &output}
					app.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
						calls.Add(1)
						if request.URL.Host != "dataflux.example.com" {
							testContext.Error("request escaped the confirmed remote environment")
						}
						response := `{"id":"task-1","status":"canceling"}`
						if request.URL.Path == "/api/tokens" {
							response = tokenReply
						} else {
							wantToken := map[string]string{"token": "explicit-fixture-token", "session": "cached-fixture-token", "password": "temporary"}[credentials]
							if request.Header.Get("Authorization") != "Bearer "+wantToken {
								testContext.Error("request changed the confirmed identity")
							}
						}
						if request.Method == http.MethodGet {
							response = `{"id":"task-1","manifest_mode":true}`
						} else if strings.HasSuffix(request.URL.Path, "/paths-file") {
							response = `{"task_id":"task-1","status":"importing"}`
						}
						if request.URL.Path == "/api/auth/me" {
							response = identityReply
						}
						return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(response))}, nil
					})
					arguments := []string{"tasks", "stop", "--task-id", "task-1"}
					if operation == "upload" {
						arguments = []string{"tasks", "create", "--name", "fixture", "--source", "source:", "--destination", "dest:", "--manifest-source", "source:list.txt", "--region", "aliyun", "--list-type", "file"}
					}
					switch credentials {
					case "token":
						arguments = append(arguments, "--token=explicit-fixture-token")
					case "password":
						testContext.Setenv("DMCTL_USERNAME", "fixture-user")
						testContext.Setenv("DMCTL_PASSWORD", "fixture-password")
					case "session":
						_, err := app.store.access(context.Background(), func(cfg *config) error {
							cfg.Session = &session{"prod", "cached-fixture-token", time.Now().Add(time.Hour), "fixture-user", "fixture-owner"}
							return nil
						})
						if err != nil {
							testContext.Fatal(err)
						}
					}
					root := app.root()
					root.SetArgs(append(arguments, "-o=json"))
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					finished := make(chan error, 1)
					go func() { finished <- root.ExecuteContext(ctx) }()
					promptRead := make(chan string, 1)
					go func() {
						reader := bufio.NewReader(master)
						var text strings.Builder
						for {
							character, err := reader.ReadByte()
							if err != nil {
								promptRead <- text.String()
								return
							}
							text.WriteByte(character)
							if strings.HasSuffix(text.String(), "Type yes: ") {
								promptRead <- text.String()
								return
							}
						}
					}()
					select {
					case prompt := <-promptRead:
						if !strings.Contains(prompt, "[prod]") || strings.Contains(prompt, "fixture-token") || strings.Contains(prompt, "fixture-password") {
							testContext.Fatalf("invalid or sensitive confirmation prompt: %q", prompt)
						}
					case err := <-finished:
						testContext.Fatalf("command stopped before confirmation: %v", err)
					case <-ctx.Done():
						testContext.Fatal("missing confirmation prompt")
					}
					if calls.Load() != 0 {
						testContext.Fatal("network request before confirmation")
					}
					other := application{store: app.store, out: io.Discard}
					executeOther := func(args ...string) {
						command := other.root()
						command.SetArgs(args)
						if err := command.ExecuteContext(ctx); err != nil {
							testContext.Fatal(err)
						}
					}
					switch change {
					case "same-environment":
						executeOther("env", "switch", "--name", "prod")
					case "switch", "switch-back":
						executeOther("env", "switch", "--name", "local")
						if change == "switch-back" {
							executeOther("env", "switch", "--name", "prod")
						}
					case "login":
						_, err := app.store.access(ctx, func(cfg *config) error {
							cfg.Session = &session{"prod", "other-token", time.Now().Add(time.Hour), "other-user", "other-owner"}
							return nil
						})
						if err != nil {
							testContext.Fatal(err)
						}
					case "logout":
						executeOther("logout")
					}
					if _, err := io.WriteString(master, "yes\n"); err != nil {
						testContext.Fatal(err)
					}
					select {
					case err := <-finished:
						if change == "none" || change == "same-environment" {
							wantCalls := int32(1)
							if credentials == "password" {
								wantCalls += 2
							}
							if operation == "upload" {
								wantCalls += 2
							}
							if err != nil || calls.Load() != wantCalls || output.Len() == 0 {
								testContext.Fatalf("err=%v calls=%d output=%q", err, calls.Load(), output.String())
							}
						} else if err == nil || err.Error() != "config_changed" || code(err) != 6 || calls.Load() != 0 || output.Len() != 0 {
							testContext.Fatalf("changed config was not rejected before HTTP: err=%v calls=%d output=%q", err, calls.Load(), output.String())
						}
					case <-ctx.Done():
						testContext.Fatal("command did not finish")
					}
				})
			}
		}
	}
}
