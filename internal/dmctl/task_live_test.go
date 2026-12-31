package dmctl

import (
	"bytes"
	"context"
	"strings"
	"testing"

	serverapi "github.com/microyahoo/dataflux/internal/api"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
	"go.yaml.in/yaml/v3"
)

func TestTaskDetailHasLiveAgainstAPI(t *testing.T) {
	for _, scenario := range []struct {
		name   string
		status model.ShardStatus
		live   bool
	}{
		{"no-shards", "", false},
		{"pending", model.ShardStatusPending, true},
		{"assigned", model.ShardStatusAssigned, true},
		{"dispatched", model.ShardStatusDispatched, true},
		{"running", model.ShardStatusRunning, true},
		{"unknown", model.ShardStatusUnknown, true},
		{"succeeded", model.ShardStatusSucceeded, false},
		{"failed", model.ShardStatusFailed, false},
		{"canceled", model.ShardStatusCanceled, false},
		{"interrupted", model.ShardStatusInterrupted, false},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			memory := store.NewMemory()
			for _, taskID := range []string{"task-1", "task-other"} {
				if err := memory.CreateTask(&model.Task{ID: taskID, TaskType: model.TaskTypeSync, Status: model.TaskStatusFailed}); err != nil {
					t.Fatal(err)
				}
			}
			if err := memory.CreateShard(&model.Shard{ID: "shard-other", TaskID: "task-other", Status: model.ShardStatusRunning}); err != nil {
				t.Fatal(err)
			}
			if scenario.status != "" {
				if err := memory.CreateShard(&model.Shard{ID: "shard-1", TaskID: "task-1", Status: scenario.status}); err != nil {
					t.Fatal(err)
				}
			}
			router := serverapi.NewServer(memory, scheduler.New(memory), nil, nil, nil).Routes()
			for _, format := range []string{"table", "json", "yaml"} {
				t.Run(format, func(t *testing.T) {
					client, requests := queryContractClient(t, router)
					var output bytes.Buffer
					app := application{store: remoteTestStore(t), http: client, out: &output}
					command := app.root()
					command.SetArgs([]string{"task", "detail", "--task-id", "task-1", "--with-times=false", "--token=fixture-token", "-o=" + format})
					if err := command.ExecuteContext(context.Background()); err != nil {
						t.Fatal(err)
					}
					if len(*requests) != 1 || (*requests)[0].URL.RequestURI() != "/api/tasks/task-1" {
						t.Fatalf("unexpected detail queries: %v", *requests)
					}
					if format != "table" {
						var result map[string]any
						if err := yaml.Unmarshal(output.Bytes(), &result); err != nil {
							t.Fatal(err)
						}
						if got, exists := result["has_live"]; !exists || got != scenario.live {
							t.Fatalf("has_live=%v present=%v, want %v: %s", got, exists, scenario.live, output.String())
						}
						return
					}
					text := output.String()
					statsIndex := strings.Index(text, "进度与统计")
					liveIndex := strings.Index(text, "有未结束分片")
					timeIndex := strings.Index(text, "时间与最新执行")
					if strings.Count(text, "有未结束分片") != 1 || statsIndex < 0 || liveIndex <= statsIndex || timeIndex >= 0 && liveIndex >= timeIndex {
						t.Fatalf("task live status missing from progress section: %s", text)
					}
					want := "否"
					if scenario.live {
						want = "是"
					}
					for _, line := range strings.Split(text, "\n") {
						if strings.Contains(line, "有未结束分片") {
							columns := strings.Split(line, "|")
							if len(columns) != 4 || strings.TrimSpace(columns[2]) != want {
								t.Fatalf("wrong task live status, want %s: %s", want, line)
							}
						}
					}
				})
			}
		})
	}
}

func TestTaskDetailMissingHasLiveDoesNotGuessOrQueryShards(t *testing.T) {
	response := `{"id":"task-1","task_type":"sync","status":"running","shards_total":3,"shards_running":2}`
	output := tableCommandOutput(t, []string{"task", "detail", "--task-id", "task-1", "--with-times=false"}, "/api/tasks/task-1", response)
	if strings.Contains(output, "有未结束分片") || strings.Contains(output, "has_live") {
		t.Fatalf("task live status guessed for older server: %s", output)
	}
}
