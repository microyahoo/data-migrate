package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"
)

func TestModuleVersion(testContext *testing.T) {
	for _, scenario := range []struct{ input, want string }{
		{"1.2.3", "1.2.3"},
		{"v1.2.3", "1.2.3"},
		{"v1.2.3-rc.1+build.001", "1.2.3-rc.1+build.001"},
		{"0.0.0", "0.0.0"},
		{"devel", "0.0.0-dev+devel"},
		{"4f888787a0b1-dirty", "0.0.0-dev+4f888787a0b1-dirty"},
		{"1.02.3", "0.0.0-dev+1.02.3"},
		{"1.2.3-01", "0.0.0-dev+1.2.3-01"},
		{"1.2.3-rc.01", "0.0.0-dev+1.2.3-rc.01"},
		{"", "0.0.0-dev"},
		{"...", "0.0.0-dev"},
		{"test/build version", "0.0.0-dev+test-build-version"},
	} {
		testContext.Run(scenario.input, func(testContext *testing.T) {
			if got := moduleVersion(scenario.input); got != scenario.want {
				testContext.Fatalf("version=%q want=%q", got, scenario.want)
			}
		})
	}
}

func TestVersionProtocolOffline(testContext *testing.T) {
	for _, scenario := range []struct {
		name string
		args []string
		meta bool
	}{
		{"metadata", []string{"version", "--meta"}, true},
		{"metadata ignores table", []string{"version", "--meta", "-o", "table"}, true},
		{"metadata ignores yaml", []string{"version", "--meta", "-o", "yaml"}, true},
		{"metadata json", []string{"version", "--meta", "--json"}, true},
		{"version json", []string{"version", "--json"}, false},
		{"prefix json", []string{"--json", "version"}, false},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			var output bytes.Buffer
			client := newHTTP()
			client.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
				testContext.Fatal("protocol query made a network request")
				return nil, nil
			})
			app := application{store: testStore(testContext), http: client, out: &output}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			command := app.root()
			command.SetArgs(scenario.args)
			if err := command.ExecuteContext(ctx); err != nil {
				testContext.Fatal(err)
			}
			var result map[string]string
			decoder := json.NewDecoder(&output)
			if err := decoder.Decode(&result); err != nil {
				testContext.Fatal(err)
			}
			if err := decoder.Decode(new(any)); err != io.EOF {
				testContext.Fatalf("protocol output contains extra data: %v", err)
			}
			if scenario.meta {
				want := map[string]string{
					"protocol_version": "1", "name": "dataflux", "binary": "dmctl",
					"version": moduleVersion(Version), "min_core_version": "0.1.0",
					"description": "DataFlux 数据流转与任务管理命令行工具",
				}
				if len(result) != len(want) {
					testContext.Fatalf("unexpected metadata fields: %+v", result)
				}
				for key, value := range want {
					if result[key] != value {
						testContext.Fatalf("metadata %s=%q want=%q", key, result[key], value)
					}
				}
			} else if len(result) != 1 || result["version"] != Version {
				testContext.Fatalf("unexpected version: %+v", result)
			}
			if _, err := os.Stat(app.store.dir); !os.IsNotExist(err) {
				testContext.Fatal("protocol query accessed configuration")
			}
		})
	}
}

func TestCLIJSONFlag(testContext *testing.T) {
	for _, scenario := range []struct {
		name string
		args []string
		json bool
		exit int
	}{
		{"suffix", []string{"env", "list", "--json"}, true, 0},
		{"prefix", []string{"--json", "env", "list"}, true, 0},
		{"explicit true", []string{"env", "list", "--json=true"}, true, 0},
		{"explicit false", []string{"env", "list", "--json=false"}, false, 0},
		{"matching format", []string{"env", "list", "--json", "-o", "json"}, true, 0},
		{"conflicting yaml", []string{"env", "list", "--json", "-o", "yaml"}, true, 2},
		{"conflicting table", []string{"env", "list", "--json", "-o", "table"}, true, 2},
		{"invalid arguments", []string{"env", "list", "unexpected", "--json"}, true, 2},
		{"watch json rejected", []string{"task", "watch", "--task-id", "task_123", "--json"}, true, 2},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			stderr, err := os.CreateTemp(testContext.TempDir(), "stderr")
			if err != nil {
				testContext.Fatal(err)
			}
			defer stderr.Close()
			var output bytes.Buffer
			app := application{store: testStore(testContext), out: &output, errOut: stderr}
			status := app.execute(context.Background(), scenario.args)
			if status != scenario.exit {
				testContext.Fatalf("status=%d want=%d", status, scenario.exit)
			}
			errorOutput, err := os.ReadFile(stderr.Name())
			if err != nil {
				testContext.Fatal(err)
			}
			if scenario.exit != 0 {
				var result record
				if output.Len() != 0 || json.Unmarshal(errorOutput, &result) != nil || result["exit_code"] != float64(scenario.exit) {
					testContext.Fatalf("invalid error output: stdout=%s stderr=%s", output.String(), errorOutput)
				}
				if _, err := os.Stat(app.store.dir); !os.IsNotExist(err) {
					testContext.Fatal("invalid flags accessed configuration")
				}
			} else if len(errorOutput) != 0 || json.Valid(output.Bytes()) != scenario.json {
				testContext.Fatalf("incorrect format: stdout=%s stderr=%s", output.String(), errorOutput)
			}
		})
	}
}

func TestCLIHealthcheckReadOnly(testContext *testing.T) {
	for _, scenario := range []struct {
		name, config string
		exit         int
	}{
		{"unconfigured", "", 0},
		{"invalid", "schema_version: 99\nenvironment: prod\nsecret: do-not-print-me\n", 1},
		{"oversized", strings.Repeat("x", maxConfig+1), 1},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			store := testStore(testContext)
			file := filepath.Join(store.dir, "config.yaml")
			if scenario.config != "" {
				if err := makePrivateDir(store.dir); err != nil {
					testContext.Fatal(err)
				}
				if err := os.WriteFile(file, []byte(scenario.config), 0600); err != nil {
					testContext.Fatal(err)
				}
			}
			stderr, err := os.CreateTemp(testContext.TempDir(), "stderr")
			if err != nil {
				testContext.Fatal(err)
			}
			defer stderr.Close()
			client := newHTTP()
			client.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
				testContext.Fatal("healthcheck made a network request")
				return nil, nil
			})
			var output bytes.Buffer
			app := application{store: store, http: client, out: &output, errOut: stderr}
			status := app.execute(context.Background(), []string{"healthcheck"})
			errorOutput, err := os.ReadFile(stderr.Name())
			if err != nil || status != scenario.exit || output.Len() != 0 {
				testContext.Fatalf("status=%d stdout=%s stderr=%s err=%v", status, output.String(), errorOutput, err)
			}
			if scenario.exit == 0 && len(errorOutput) != 0 || scenario.exit != 0 && !bytes.Contains(errorOutput, []byte("健康检查失败")) || bytes.Contains(errorOutput, []byte("do-not-print-me")) {
				testContext.Fatalf("unexpected health diagnostics: %s", errorOutput)
			}
			if scenario.config == "" {
				if _, err := os.Stat(store.dir); !os.IsNotExist(err) {
					testContext.Fatal("healthcheck created configuration directory")
				}
			} else {
				data, err := os.ReadFile(file)
				entries, entriesErr := os.ReadDir(store.dir)
				if err != nil || entriesErr != nil || string(data) != scenario.config || len(entries) != 1 {
					testContext.Fatal("healthcheck changed configuration")
				}
			}
		})
	}
}

func TestCLIHelpContract(testContext *testing.T) {
	var visit func(*cobra.Command)
	visit = func(command *cobra.Command) {
		if command.Hidden {
			return
		}
		testContext.Run(command.CommandPath(), func(testContext *testing.T) {
			var output bytes.Buffer
			app := application{store: testStore(testContext), out: &output}
			root := app.root()
			arguments := append(strings.Fields(command.CommandPath())[1:], "--help")
			root.SetArgs(arguments)
			if err := root.ExecuteContext(context.Background()); err != nil {
				testContext.Fatal(err)
			}
			section := "Examples:"
			if command.HasAvailableSubCommands() {
				section = "Actions:"
				if !command.HasParent() {
					section = "Resources:"
				}
			}
			cliCommandPath := "dmctl" + strings.TrimPrefix(command.CommandPath(), command.Root().Name())
			if command.HasAvailableSubCommands() {
				if command.HasParent() {
					cliCommandPath += " [action]"
				} else {
					cliCommandPath += " [resource]"
				}
			}
			if !strings.Contains(output.String(), section) || !strings.Contains(output.String(), `Use "`+cliCommandPath+` --help"`) {
				testContext.Fatalf("missing protocol help sections: %s", output.String())
			}
			if strings.Contains(output.String(), "--meta") {
				testContext.Fatalf("internal metadata flag is not hidden: %s", output.String())
			}
			if command.Runnable() && command.Example == "" {
				testContext.Fatal("runnable command has no example")
			}
			for _, example := range strings.Split(command.Example, "\n") {
				if strings.TrimSpace(example) == "" {
					continue
				}
				if err := validateSkillCommand(strings.TrimSpace(example)); err != nil {
					testContext.Fatalf("invalid example %q: %v", example, err)
				}
			}
			if _, err := os.Stat(app.store.dir); !os.IsNotExist(err) {
				testContext.Fatal("help accessed configuration")
			}
		})
		for _, child := range command.Commands() {
			visit(child)
		}
	}
	app := application{}
	visit(app.root())
}
