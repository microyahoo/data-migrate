package dmctl

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestWorkerUpdateRejectsSchedulingSwitches(testContext *testing.T) {
	for _, args := range []string{
		"worker scheduling --worker-id worker-1 --max-shards 8 --yes",
		"workers scheduling --worker-id worker-1 --max-shards 8 --yes",
		"worker update --worker-id worker-1 --disabled=true --yes",
		"worker update --worker-id worker-1 --disabled=false --max-shards 8 --yes",
		"worker update --worker-id worker-1 --disable --yes",
		"worker update --worker-id worker-1 --enable --yes",
	} {
		testContext.Run(args, func(testContext *testing.T) {
			_, err, calls := runBusiness(testContext, strings.Fields(args), func(http.ResponseWriter, *http.Request) {
				testContext.Error("removed command or flag must not send a request")
			})
			if err == nil || calls != 0 {
				testContext.Fatalf("calls=%d err=%v", calls, err)
			}
		})
	}
}

func TestWorkerUpdateRequiresFieldsWithStableErrorCode(testContext *testing.T) {
	_, err, calls := runBusiness(testContext, []string{"worker", "update", "--worker-id", "worker-1", "--yes"}, func(http.ResponseWriter, *http.Request) {
		testContext.Error("empty update must not send a request")
	})
	if err == nil || err.Error() != "worker_update_fields_required" || code(err) != 2 || calls != 0 {
		testContext.Fatalf("err=%v calls=%d", err, calls)
	}
	if message := humanError("worker_update_fields_required"); !strings.Contains(message, "--max-shards") || !strings.Contains(message, "--file") {
		testContext.Fatalf("missing readable help: %s", message)
	}
}

func TestWorkerUpdateFileFields(testContext *testing.T) {
	for _, scenario := range []struct {
		name, content string
		valid         bool
	}{
		{"json", `{"max_shards":8,"region":"aliyun","pool":"BIZ_A"}`, true},
		{"yaml", "max_shards: 8\nregion: aliyun\npool: BIZ_A\n", true},
		{"disabled-only", `{"disabled":true}`, false},
		{"disabled-mixed", `{"disabled":false,"max_shards":8}`, false},
		{"disabled-yaml", "disabled: true\npool: biz_a\n", false},
		{"scheduling-disabled", `{"scheduling_disabled":false,"region":"aliyun"}`, false},
		{"empty", `{}`, false},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			file := filepath.Join(testContext.TempDir(), "worker.yaml")
			if err := os.WriteFile(file, []byte(scenario.content), 0600); err != nil {
				testContext.Fatal(err)
			}
			args := []string{"worker", "update", "--worker-id", "worker-1", "--file", file, "--yes"}
			_, err, calls := runBusiness(testContext, args, func(writer http.ResponseWriter, request *http.Request) {
				if !scenario.valid {
					testContext.Error("invalid file must not send a request")
				}
				if request.Method != http.MethodPost || request.URL.Path != "/api/workers/worker-1/scheduling" {
					testContext.Errorf("unexpected request: %s %s", request.Method, request.URL)
				}
				var body map[string]any
				if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
					testContext.Fatal(err)
				}
				expected := map[string]any{"max_shards": float64(8), "region": "aliyun", "pool": "biz_a"}
				if !reflect.DeepEqual(body, expected) {
					testContext.Errorf("body=%v want=%v", body, expected)
				}
				io.WriteString(writer, `{"id":"worker-1"}`)
			})
			if scenario.valid && (err != nil || calls != 1) || !scenario.valid && (err == nil || calls != 0) {
				testContext.Fatalf("valid=%v calls=%d err=%v", scenario.valid, calls, err)
			}
		})
	}
}

func TestWorkerUpdateHelpHasNoSchedulingAlias(testContext *testing.T) {
	app := application{}
	root := app.root()
	command, _, err := root.Find([]string{"worker", "update"})
	if err != nil || command.CommandPath() != "dmctl workers update" {
		testContext.Fatalf("missing worker update: %v", err)
	}
	for _, help := range []string{command.Short, command.Flags().Lookup("pool").Usage} {
		if strings.Contains(help, "仅管理员") || !strings.Contains(help, "管理员或对应工作节点管理授权") {
			testContext.Errorf("worker update help must allow scoped authorization: %s", help)
		}
	}
	for _, flag := range []string{"disabled", "disable", "enable"} {
		if command.Flags().Lookup(flag) != nil {
			testContext.Errorf("update still exposes --%s", flag)
		}
	}
	for _, sibling := range command.Parent().Commands() {
		if sibling.Name() == "scheduling" || sibling.HasAlias("scheduling") {
			testContext.Error("scheduling remains as a command or alias")
		}
	}
}
