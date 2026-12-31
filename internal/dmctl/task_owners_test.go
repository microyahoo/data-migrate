package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	serverapi "github.com/microyahoo/dataflux/internal/api"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestTaskOwnerNamesAgainstAPI(testContext *testing.T) {
	memory := store.NewMemory()
	for index, fixture := range []struct {
		id, owner, name string
		status          model.TaskStatus
	}{
		{"task-1", "iam:1", "xxxx", model.TaskStatusCompleted},
		{"task-2", "iam:2", "XxXx", model.TaskStatusCompleted},
		{"task-3", "xxxx", "xxxx", model.TaskStatusCompleted},
		{"task-4", "iam:3", "xxxx", model.TaskStatusFailed},
		{"task-5", "iam:4", "demo-operator", model.TaskStatusCompleted},
		{"task-6", "legacy-user", "旧用户", model.TaskStatusCompleted},
	} {
		created := time.Date(2026, 11, 9, 12, 0, 6-index, 0, time.UTC)
		if err := memory.CreateTask(&model.Task{ID: fixture.id, Owner: fixture.owner, OwnerDisplayName: fixture.name, Name: "dataset", TaskType: model.TaskTypeSync, Status: fixture.status, CreatedAt: created, UpdatedAt: created}); err != nil {
			testContext.Fatal(err)
		}
	}
	router := serverapi.NewServer(memory, scheduler.New(memory), nil, nil, nil).Routes()
	for _, scenario := range []struct {
		name, page string
		flags, ids []string
		total      int
		calls      int
	}{
		{"same_name_history", "2", []string{"--owner=xxxx"}, []string{"task-2"}, 3, 2},
		{"case_insensitive", "2", []string{"--owner=XXXX"}, []string{"task-2"}, 3, 2},
		{"multiple_names", "2", []string{"--owner=xxxx", "--owner=demo-operator"}, []string{"task-2"}, 4, 2},
		{"duplicate_names", "2", []string{"--owner= xxxx ", "--owner=xxxx"}, []string{"task-2"}, 3, 2},
		{"legacy_username", "1", []string{"--owner=legacy-user"}, []string{"task-6"}, 1, 1},
		{"display_name", "1", []string{"--owner=旧用户"}, []string{"task-6"}, 1, 2},
		{"unknown_name", "1", []string{"--owner=missing-user"}, []string{}, 0, 1},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			client, requests := queryContractClient(testContext, router)
			var output bytes.Buffer
			app := application{store: remoteTestStore(testContext), http: client, out: &output}
			command := app.root()
			command.SetArgs(append([]string{"task", "list", "--token=fixture-token", "-o=json", "--type=sync", "--status=completed", "--q=dataset", "--page=" + scenario.page, "--size=1"}, scenario.flags...))
			if err := command.ExecuteContext(context.Background()); err != nil {
				testContext.Fatal(err)
			}
			var response struct {
				Items []model.Task `json:"items"`
				Total int          `json:"total"`
			}
			if err := json.Unmarshal(output.Bytes(), &response); err != nil {
				testContext.Fatal(err)
			}
			ids := []string{}
			for _, task := range response.Items {
				ids = append(ids, task.ID)
			}
			if !reflect.DeepEqual(ids, scenario.ids) || response.Total != scenario.total || len(*requests) != scenario.calls {
				testContext.Fatalf("ids=%v total=%d calls=%d output=%s", ids, response.Total, len(*requests), output.String())
			}
			original := (*requests)[0].URL.Query()
			original.Del("owner")
			for _, request := range *requests {
				query := request.URL.Query()
				query.Del("owner")
				if request.URL.Path != "/api/tasks" || query.Get("page") != scenario.page || query.Get("size") != "1" || !reflect.DeepEqual(query, original) {
					testContext.Fatalf("query changed page, filters or used a directory endpoint: %s", request.URL)
				}
			}
		})
	}
}

func TestTaskOwnerResolutionRejectsInvalidResponses(testContext *testing.T) {
	for _, scenario := range []struct {
		name, response, problem string
		calls                   int
	}{
		{"missing_names", `{"items":[]}`, "owner_names_unavailable", 1},
		{"invalid_names", `{"items":[],"facets":{"owners":[{"label":"xxxx"}]}}`, "owner_names_unavailable", 1},
		{"oversized_final_page", `{"items":[],"facets":{"owners":[{"value":"iam:1","label":"xxxx"}]}}`, "invalid_page_response", 2},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			calls := 0
			client := newHTTP()
			client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
				calls++
				if request.URL.Path != "/api/tasks" || request.URL.Query().Get("page") != "2" || request.URL.Query().Get("size") != "1" {
					testContext.Fatalf("unexpected request: %s", request.URL)
				}
				recorder := httptest.NewRecorder()
				if calls == 1 {
					io.WriteString(recorder, scenario.response)
				} else {
					io.WriteString(recorder, `{"items":[{"id":"task-1"},{"id":"task-2"}]}`)
				}
				return recorder.Result(), nil
			})
			var output bytes.Buffer
			app := application{store: remoteTestStore(testContext), http: client, out: &output}
			command := app.root()
			command.SetArgs([]string{"task", "list", "--token=fixture-token", "--owner=xxxx", "--page=2", "--size=1", "-o=json"})
			err := command.ExecuteContext(context.Background())
			if err == nil || err.Error() != scenario.problem || calls != scenario.calls || output.Len() != 0 {
				testContext.Fatalf("err=%v calls=%d output=%s", err, calls, output.String())
			}
		})
	}
}

func TestTaskOwnerNameOutput(testContext *testing.T) {
	for _, scenario := range []struct {
		name, owner, display, label, want string
	}{
		{"display_name", "iam:1", "xxxx", "", "xxxx"},
		{"facet_name", "iam:1", "", "xxxx", "xxxx"},
		{"legacy_name", "xxxx", "", "", "xxxx"},
		{"unknown_name", "iam:1", "", "", "未知"},
		{"opaque_display", "iam:1", "iam:1", "iam:1", "未知"},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			task := map[string]any{"id": "task-1", "name": "任务", "source_fs": "src:", "owner": scenario.owner, "owner_display_name": scenario.display, "status": "pending"}
			facets := map[string]any{"owners": []any{map[string]any{"value": scenario.owner, "label": scenario.label}}}
			page := map[string]any{"items": []any{task}, "facets": facets}
			output := string(renderTaskPage(page))
			if !strings.Contains(output, scenario.want) || strings.Contains(output, "iam:") {
				testContext.Fatalf("invalid owner output: %s", output)
			}
			details := taskDisplayDetails(task)
			if details["owner"] != nil || strings.Contains(string(renderTable(details)), "iam:") {
				testContext.Fatalf("internal owner in task details: %v", details)
			}
			var structured bytes.Buffer
			app := application{out: &structured, format: "json"}
			if err := app.emit(task); err != nil {
				testContext.Fatal(err)
			}
			var decoded map[string]any
			if err := json.Unmarshal(structured.Bytes(), &decoded); err != nil || decoded["owner"] != scenario.owner || decoded["owner_display_name"] != scenario.display {
				testContext.Fatalf("structured identity changed: %s err=%v", structured.String(), err)
			}
		})
	}
}

func TestTaskOwnerFiltersAreBounded(testContext *testing.T) {
	for _, value := range []string{"", "   ", "xxxx\n", "xx\x00xx"} {
		if _, err := normalizeTaskOwners([]string{value}); err == nil {
			testContext.Fatalf("invalid owner accepted: %q", value)
		}
	}
	if _, err := normalizeTaskOwners(make([]string, maxTaskOwners+1)); err == nil {
		testContext.Fatal("unbounded owner input accepted")
	}
	owners := []any{}
	for index := range maxTaskOwners {
		owners = append(owners, map[string]any{"value": "iam:" + strings.Repeat("x", index+1), "label": "xxxx"})
	}
	page := map[string]any{"facets": map[string]any{"owners": owners}}
	if _, err := resolveTaskOwners([]string{"xxxx"}, page); err == nil || err.Error() != "too_many_task_owners" {
		testContext.Fatalf("unbounded identity expansion accepted: %v", err)
	}
}
