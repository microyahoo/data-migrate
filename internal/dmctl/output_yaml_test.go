package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

func TestStructuredErrorOutputFormat(testContext *testing.T) {
	for _, format := range []string{"json", "yaml"} {
		testContext.Run(format, func(testContext *testing.T) {
			errorFile, err := os.Create(filepath.Join(testContext.TempDir(), "stderr"))
			if err != nil {
				testContext.Fatal(err)
			}
			defer errorFile.Close()
			var output bytes.Buffer
			app := application{out: &output, errOut: errorFile}
			status := app.execute(context.Background(), []string{"worker", "delete", "-o" + format})
			errorOutput, err := os.ReadFile(errorFile.Name())
			if err != nil || status != 2 || output.Len() != 0 {
				testContext.Fatalf("status=%d stdout=%s stderr=%s err=%v", status, output.String(), errorOutput, err)
			}
			var result struct {
				Error    string `json:"error" yaml:"error"`
				ExitCode int    `json:"exit_code" yaml:"exit_code"`
			}
			if format == "yaml" {
				if json.Valid(errorOutput) {
					testContext.Fatalf("YAML error uses JSON format: %s", errorOutput)
				}
				err = yaml.Unmarshal(errorOutput, &result)
			} else {
				err = json.Unmarshal(errorOutput, &result)
			}
			if err != nil || result.Error == "" || result.ExitCode != status {
				testContext.Fatalf("invalid error output: %s err=%v", errorOutput, err)
			}
		})
	}
}

func TestYAMLOutputFlags(testContext *testing.T) {
	for _, flags := range [][]string{{"-oyaml"}, {"-o", "yaml"}, {"--output=yaml"}} {
		testContext.Run(strings.Join(flags, " "), func(testContext *testing.T) {
			args := append([]string{"worker", "detail", "--worker-id", "worker-1"}, flags...)
			output := workerCommandOutput(testContext, args, http.MethodGet, "/api/workers/worker-1", `{"id":"worker-1","resource_summary":{"cpu_usage_cores":1.5}}`, http.StatusOK)
			if json.Valid([]byte(output)) || !strings.Contains(output, "resource_summary:\n  cpu_usage_cores: 1.5\n") {
				testContext.Fatalf("expected block-style YAML: %s", output)
			}
		})
	}
}

func TestYAMLOutputUsesBlockStyle(testContext *testing.T) {
	for _, scenario := range []struct {
		name     string
		response string
		want     []string
	}{
		{"object", `{"id":"worker-1","metrics":{"cpu":1.5,"connected":true},"paths":["数据/目录","archive/"]}`, []string{"id: worker-1\n", "metrics:\n", "  cpu: 1.5\n", "paths:\n", "- 数据/目录\n"}},
		{"list", `[{"id":"worker-1","pool":"default"},{"id":"worker-2","pool":"biz_a"}]`, []string{"- id: worker-1\n", "- id: worker-2\n", "pool: default\n"}},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			var output bytes.Buffer
			app := application{out: &output, format: "yaml"}
			if err := app.emit(json.RawMessage(scenario.response)); err != nil {
				testContext.Fatal(err)
			}
			if json.Valid(output.Bytes()) {
				testContext.Fatalf("YAML still uses JSON flow style: %s", output.String())
			}
			for _, want := range scenario.want {
				if !strings.Contains(output.String(), want) {
					testContext.Errorf("missing %q: %s", want, output.String())
				}
			}
			var original, actual any
			if err := yaml.Unmarshal([]byte(scenario.response), &original); err != nil {
				testContext.Fatal(err)
			}
			if err := yaml.Unmarshal(output.Bytes(), &actual); err != nil {
				testContext.Fatal(err)
			}
			if !reflect.DeepEqual(actual, original) {
				testContext.Fatalf("YAML changed response: got=%#v want=%#v", actual, original)
			}
		})
	}
}

func TestYAMLOutputPreservesScalarTypesAndPrecision(testContext *testing.T) {
	response := json.RawMessage(`{"large":9007199254740993,"fraction":0.12345678901234568,"null":null,"boolean":false,"zero":0,"numeric_string":"9007199254740993","boolean_string":"true","null_string":"null","date_string":"2026-11-13","multiline":"第一行\n第二行\n","empty_object":{},"empty_list":[]}`)
	var output bytes.Buffer
	app := application{out: &output, format: "yaml"}
	if err := app.emit(response); err != nil {
		testContext.Fatal(err)
	}
	var original, actual map[string]any
	if err := yaml.Unmarshal(response, &original); err != nil {
		testContext.Fatal(err)
	}
	if err := yaml.Unmarshal(output.Bytes(), &actual); err != nil {
		testContext.Fatal(err)
	}
	if !reflect.DeepEqual(actual, original) {
		testContext.Fatalf("YAML changed scalar values: got=%#v want=%#v", actual, original)
	}
	if !strings.Contains(output.String(), "large: 9007199254740993\n") {
		testContext.Fatalf("large integer lost precision: %s", output.String())
	}
}
