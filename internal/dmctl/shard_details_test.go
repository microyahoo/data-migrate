package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	serverapi "github.com/microyahoo/dataflux/internal/api"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
	"go.yaml.in/yaml/v3"
)

func TestShardDetailOutputAgainstAPI(t *testing.T) {
	memory := store.NewMemory()
	if err := memory.CreateTask(&model.Task{ID: "task-1", TaskType: model.TaskTypeSync, SourceFS: "source:", DestinationFS: "dest:"}); err != nil {
		t.Fatal(err)
	}
	if err := memory.CreateShard(&model.Shard{ID: "shard-1", TaskID: "task-1", Status: model.ShardStatusFailed, WorkerID: "worker-1", AttemptID: "attempt-1", Retries: 2, BytesDone: 9007199254740993, Paths: []string{"hidden-inline-path"}, LastError: "copy failed fixture", ErrorDetail: map[string]any{"user_message": "copy failed fixture", "technical_message": "permission denied fixture"}}); err != nil {
		t.Fatal(err)
	}
	router := serverapi.NewServer(memory, scheduler.New(memory), nil, nil, nil).Routes()
	for _, format := range []string{"table", "json", "yaml"} {
		t.Run(format, func(t *testing.T) {
			client, requests := queryContractClient(t, router)
			var output bytes.Buffer
			app := application{store: remoteTestStore(t), http: client, out: &output}
			command := app.root()
			command.SetArgs([]string{"task", "shard", "detail", "--shard-id", "shard-1", "--token=fixture-token", "-o=" + format})
			if err := command.ExecuteContext(context.Background()); err != nil {
				t.Fatal(err)
			}
			if len(*requests) != 1 || (*requests)[0].URL.RequestURI() != "/api/shards/shard-1" {
				t.Fatalf("unexpected queries: %v", *requests)
			}
			byteText := "9007199254740993"
			if format == "table" {
				byteText = "9.01 PB"
			}
			for _, want := range []string{"shard-1", "task-1", "worker-1", "attempt-1", "copy failed fixture", "permission denied fixture", byteText} {
				if !strings.Contains(output.String(), want) {
					t.Fatalf("missing %s: %s", want, output.String())
				}
			}
			if strings.Contains(output.String(), "hidden-inline-path") {
				t.Fatal("inline paths leaked")
			}
			if format == "table" {
				for _, want := range []string{"分片信息", "进度与时间", "错误信息", "错误详情"} {
					if !strings.Contains(output.String(), want) {
						t.Fatalf("missing section %s", want)
					}
				}
			} else {
				var result map[string]any
				if err := yaml.Unmarshal(output.Bytes(), &result); err != nil {
					t.Fatal(err)
				}
				detail, ok := result["error_detail"].(map[string]any)
				if !ok || detail["user_message"] != "copy failed fixture" {
					t.Fatalf("changed error structure: %#v", result)
				}
			}
		})
	}
}

func TestShardDetailRejectsInvalidResponseWithoutFallback(t *testing.T) {
	for _, scenario := range []struct {
		status int
		body   string
	}{
		{404, `{}`}, {200, `[]`}, {200, `{"id":"other","task_id":"task-1"}`}, {200, `{"id":"shard-1"}`},
	} {
		output, err, calls := runBusiness(t, []string{"task", "shard", "detail", "--shard-id", "shard-1", "--share", "read-token"}, func(writer http.ResponseWriter, request *http.Request) {
			if request.URL.RequestURI() != "/api/shards/shard-1?share=read-token" {
				t.Errorf("unexpected query: %s", request.URL)
			}
			writer.WriteHeader(scenario.status)
			io.WriteString(writer, scenario.body)
		})
		if err == nil || calls != 1 || output != "" {
			t.Fatalf("err=%v calls=%d output=%s", err, calls, output)
		}
	}
}

func TestTaskDetailKeepsShardErrorsUnderShard(t *testing.T) {
	response := `{"id":"task-1","status":"failed","latest_run":{},"last_error":"manifest import failed","error_shard_id":"shard-1","error_worker_id":"worker-1","error_attempt_id":"attempt-1","error_detail":{"user_message":"shard-only-error"}}`
	output := tableCommandOutput(t, []string{"task", "detail", "--task-id", "task-1"}, "/api/tasks/task-1", response)
	if !strings.Contains(output, "manifest import failed") || !strings.Contains(output, "task shard detail --shard-id shard-1") || strings.Contains(output, "shard-only-error") || strings.Contains(output, "worker-1") {
		t.Fatalf("mixed error scopes: %s", output)
	}
	var task record
	if err := json.Unmarshal([]byte(response), &task); err != nil {
		t.Fatal(err)
	}
	renderTaskDetails(task)
	if task["error_detail"] == nil {
		t.Fatal("rendering mutated original response")
	}
}
