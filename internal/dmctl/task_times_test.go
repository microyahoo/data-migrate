package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestTaskTimeLookupOnlyIgnoresNotFound(testContext *testing.T) {
	for _, commandName := range []string{"detail", "watch"} {
		for _, scenario := range []struct {
			name, body, wantError string
			status                int
			initial               bool
		}{
			{name: "missing_history", status: http.StatusNotFound},
			{name: "missing_task", status: http.StatusNotFound, initial: true, wantError: "not_found"},
			{name: "unauthenticated", status: http.StatusUnauthorized, wantError: "unauthenticated"},
			{name: "forbidden", status: http.StatusForbidden, wantError: "forbidden"},
			{name: "server_error", status: http.StatusInternalServerError, wantError: "unexpected_http_status"},
			{name: "invalid_response", status: http.StatusOK, body: `invalid`, wantError: "invalid_response"},
			{name: "invalid_page", status: http.StatusOK, body: `{}`, wantError: "invalid_page_response"},
		} {
			testContext.Run(commandName+"/"+scenario.name, func(testContext *testing.T) {
				calls := 0
				client := newHTTP()
				client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
					calls++
					recorder := httptest.NewRecorder()
					switch request.URL.RequestURI() {
					case "/api/tasks/task-1":
						if scenario.initial {
							recorder.WriteHeader(scenario.status)
							break
						}
						task := `{"id":"task-1","name":"保留的任务","source_fs":"src:","destination_fs":"dst:","status":"completed"}`
						io.WriteString(recorder, task)
					case "/api/tasks/task-1/runs?page=1&size=1":
						recorder.WriteHeader(scenario.status)
						io.WriteString(recorder, scenario.body)
					default:
						testContext.Fatalf("unexpected request: %s", request.URL)
					}
					return recorder.Result(), nil
				})
				var output bytes.Buffer
				app := application{store: remoteTestStore(testContext), http: client, out: &output}
				command := app.root()
				args := []string{"task", commandName, "--task-id", "task-1", "--token=fixture-token"}
				command.SetArgs(args)
				err := command.ExecuteContext(context.Background())
				wantCalls := 2
				if scenario.initial {
					wantCalls = 1
				}
				if calls != wantCalls {
					testContext.Fatalf("calls=%d want=%d", calls, wantCalls)
				}
				if scenario.wantError != "" {
					if err == nil || err.Error() != scenario.wantError || output.Len() != 0 {
						testContext.Fatalf("error was hidden: err=%v output=%s", err, output.String())
					}
					return
				}
				if err != nil || !strings.Contains(output.String(), "保留的任务") {
					testContext.Fatalf("detail was discarded: err=%v output=%s", err, output.String())
				}
				assertTaskDisplayTime(testContext, output.String(), "started_at", nil)
				assertTaskDisplayTime(testContext, output.String(), "finished_at", nil)
			})
		}
	}
}

func TestTaskTimeLookupDoesNotHideLoginNotFound(testContext *testing.T) {
	calls := 0
	client := newHTTP()
	client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		calls++
		if request.Method != http.MethodPost || request.URL.Path != "/api/tokens" {
			testContext.Fatalf("unexpected request after login failed: %s %s", request.Method, request.URL)
		}
		recorder := httptest.NewRecorder()
		recorder.WriteHeader(http.StatusNotFound)
		return recorder.Result(), nil
	})
	app := application{store: remoteTestStore(testContext), http: client}
	testContext.Setenv("DMCTL_USERNAME", "fixture-user")
	testContext.Setenv("DMCTL_PASSWORD", "fixture-password")
	command, _, err := app.root().Find([]string{"task", "detail"})
	if err != nil {
		testContext.Fatal(err)
	}
	selected, err := app.selectAuthorization(context.Background())
	if err != nil {
		testContext.Fatal(err)
	}
	task := map[string]any{"id": "task-1", "status": "completed"}
	err = app.completeTaskTimes(context.Background(), selected, command, task)
	if err == nil || err.Error() != "not_found" || calls != 1 {
		testContext.Fatalf("login failure was hidden: calls=%d err=%v", calls, err)
	}
}

func TestTaskDisplayTimesRequireExecutionRecord(testContext *testing.T) {
	triggered := "2026-11-09T02:00:00Z"
	started := "2026-11-09T02:05:00Z"
	finished := "2026-11-09T02:10:00Z"
	for _, scenario := range []struct {
		name              string
		run               any
		started, finished any
	}{
		{name: "queued_without_run"},
		{name: "null_run", run: map[string]any(nil)},
		{name: "unknown_start", run: record{"finished_at": finished}, finished: finished},
		{name: "running", run: record{"started_at": started}, started: started},
		{name: "finished", run: record{"started_at": started, "finished_at": finished}, started: started, finished: finished},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			task := map[string]any{"id": "task-1", "name": "定时任务", "source_fs": "src:", "destination_fs": "dst:", "status": "pending", "schedule": "0 10 * * *", "last_run_at": triggered}
			if scenario.run != nil {
				var run any
				encoded, err := json.Marshal(scenario.run)
				if err != nil || json.Unmarshal(encoded, &run) != nil {
					testContext.Fatal("invalid run fixture")
				}
				task["latest_run"] = run
			}
			details := taskDisplayDetails(task)
			if details["started_at"] != scenario.started || details["finished_at"] != scenario.finished || details["last_run_at"] != triggered {
				testContext.Fatalf("trigger was confused with execution times: %v", details)
			}
			for name, output := range map[string]string{
				"detail": string(renderTaskDetails(task)),
				"watch":  string(renderTable(details)),
			} {
				testContext.Run(name, func(testContext *testing.T) {
					assertTaskDisplayTime(testContext, output, "started_at", scenario.started)
					assertTaskDisplayTime(testContext, output, "finished_at", scenario.finished)
					assertTaskDisplayTime(testContext, output, "last_run_at", triggered)
				})
			}
		})
	}
}

func TestQueuedScheduledTaskWithoutRunsHasNoStart(testContext *testing.T) {
	for _, commandName := range []string{"list", "detail"} {
		options := []bool{false}
		if commandName == "detail" {
			options = append(options, true)
		}
		for _, withTimes := range options {
			testContext.Run(commandName+"/with-times="+cell(withTimes), func(testContext *testing.T) {
				calls := 0
				client := newHTTP()
				client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
					calls++
					recorder := httptest.NewRecorder()
					task := `{"id":"task-1","name":"定时排队任务","source_fs":"src:","destination_fs":"dst:","status":"pending","schedule":"0 10 * * *","last_run_at":"2026-11-09T02:00:00Z"}`
					switch request.URL.RequestURI() {
					case "/api/tasks?page=1&size=10":
						io.WriteString(recorder, `{"items":[`+task+`],"page":1,"size":10,"total":1}`)
					case "/api/tasks/task-1":
						io.WriteString(recorder, task)
					case "/api/tasks/task-1/runs?page=1&size=1":
						io.WriteString(recorder, `{"items":[],"page":1,"size":1,"total":0}`)
					default:
						testContext.Fatalf("unexpected request: %s", request.URL)
					}
					return recorder.Result(), nil
				})
				var output bytes.Buffer
				app := application{store: remoteTestStore(testContext), http: client, out: &output}
				command := app.root()
				args := []string{"task", commandName, "--token=fixture-token"}
				if commandName == "detail" {
					args = append(args, "--task-id", "task-1", "--with-times="+cell(withTimes))
				}
				command.SetArgs(args)
				if err := command.ExecuteContext(context.Background()); err != nil {
					testContext.Fatal(err)
				}
				wantCalls := 1
				if withTimes && commandName != "list" {
					wantCalls++
				}
				if calls != wantCalls {
					testContext.Fatalf("calls=%d want=%d", calls, wantCalls)
				}
				if commandName == "detail" {
					assertTaskDisplayTime(testContext, output.String(), "started_at", nil)
					assertTaskDisplayTime(testContext, output.String(), "finished_at", nil)
					assertTaskDisplayTime(testContext, output.String(), "last_run_at", "2026-11-09T02:00:00Z")
				}
			})
		}
	}
}

func assertTaskDisplayTime(testContext *testing.T, output, key string, want any) {
	testContext.Helper()
	found := false
	for _, line := range strings.Split(output, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "|") {
			parts := strings.SplitN(strings.TrimSuffix(strings.TrimPrefix(line, "|"), "|"), "|", 2)
			if len(parts) != 2 || strings.TrimSpace(parts[0]) != fieldLabel(key) {
				continue
			}
			line = strings.TrimSpace(parts[0]) + " " + strings.TrimSpace(parts[1])
		}
		if !strings.HasPrefix(line, fieldLabel(key)) {
			continue
		}
		found = true
		value := strings.TrimSpace(strings.TrimPrefix(strings.TrimPrefix(line, fieldLabel(key)), ":"))
		if value != tableCell(key, want) {
			testContext.Fatalf("%s=%q want=%q: %s", key, value, tableCell(key, want), output)
		}
	}
	if !found {
		testContext.Fatalf("missing %s: %s", key, output)
	}
}

func TestTaskListReadsOnlyCurrentPage(testContext *testing.T) {
	for _, scenario := range []struct {
		name  string
		args  []string
		calls int
	}{
		{"human", nil, 1},
		{"json", []string{"-o=json"}, 1},
		{"yaml", []string{"-o=yaml"}, 1},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			calls := 0
			client := newHTTP()
			client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
				calls++
				recorder := httptest.NewRecorder()
				switch request.URL.RequestURI() {
				case "/api/tasks?page=2&size=1":
					io.WriteString(recorder, `{"page":2,"size":1,"total":100000,"items":[{"id":"task-2","name":"完整任务名称","owner_display_name":"测试用户","task_type":"sync","status":"completed","source_fs":"source:data","destination_fs":"dest:data","created_at":"2026-11-01T00:00:00Z","updated_at":"must-not-use-as-finish","last_run_at":"must-not-use-for-adopted-run"}]}`)
				case "/api/tasks/task-2/runs?page=1&size=1":
					io.WriteString(recorder, `{"items":[{"run_number":1,"status":"success","finished_at":"2026-11-02T02:00:00Z"}],"total":99999,"page":1,"size":1}`)
				default:
					testContext.Fatalf("unbounded or unexpected request: %s", request.URL)
				}
				return recorder.Result(), nil
			})
			var output bytes.Buffer
			app := application{store: remoteTestStore(testContext), http: client, out: &output}
			command := app.root()
			command.SetArgs(append([]string{"task", "list", "--page=2", "--size=1", "--token=fixture-token"}, scenario.args...))
			if err := command.ExecuteContext(context.Background()); err != nil {
				testContext.Fatal(err)
			}
			if calls != scenario.calls {
				testContext.Fatalf("calls=%d want=%d", calls, scenario.calls)
			}
			if scenario.name == "human" {
				if !strings.Contains(output.String(), "task-2") || strings.Contains(output.String(), "2026-11-02T02:00:00Z") || strings.Contains(output.String(), "2026-11-02 02:00:00Z") || strings.Contains(output.String(), "must-not-use") {
					testContext.Fatalf("unexpected list fields: %s", output.String())
				}
			}
		})
	}
}

func TestTaskDetailRejectsUnboundedRunResponse(testContext *testing.T) {
	client := newHTTP()
	client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		recorder := httptest.NewRecorder()
		if request.URL.Path == "/api/tasks/task-1" {
			io.WriteString(recorder, `{"id":"task-1","status":"completed"}`)
		} else {
			io.WriteString(recorder, `{"items":[{"run_number":1},{"run_number":2}]}`)
		}
		return recorder.Result(), nil
	})
	var output bytes.Buffer
	app := application{store: remoteTestStore(testContext), http: client, out: &output}
	command := app.root()
	command.SetArgs([]string{"task", "detail", "--task-id", "task-1", "--token=fixture-token"})
	if err := command.ExecuteContext(context.Background()); err == nil || err.Error() != "invalid_page_response" || output.Len() != 0 {
		testContext.Fatalf("unbounded response accepted: err=%v output=%s", err, output.String())
	}
}

func TestTaskDetailsKeepNamesAndTaskSpecificFields(testContext *testing.T) {
	name := strings.Repeat("完整任务名称", 20)
	response := `{"id":"task-1","name":"` + name + `","owner_display_name":"测试用户","task_type":"insight","source_fs":"source:data","destination_fs":"unused:destination","last_run_at":"must-not-use","latest_run":{"finished_at":"2026-11-02T02:00:00Z"}}`
	output := tableCommandOutput(testContext, []string{"task", "detail", "--task-id", "task-1"}, "/api/tasks/task-1", response)
	for _, want := range []string{name, "创建人", "测试用户", "数据源", "source:data", "开始时间", "结束时间", "2026-11-02 02:00:00Z"} {
		if !strings.Contains(output, want) {
			testContext.Fatalf("missing %q: %s", want, output)
		}
	}
	if strings.Contains(output, "unused:destination") || strings.Contains(output, "传输范围") {
		testContext.Fatalf("insight details include transfer-only fields: %s", output)
	}
}

func TestTaskReadCompletesTimesWithShareAndPinnedAuthorization(testContext *testing.T) {
	for _, commandName := range []string{"detail", "watch"} {
		for _, scenario := range []struct {
			name  string
			flags []string
			calls int
		}{
			{"human", nil, 2},
			{"disabled", []string{"--with-times=false"}, 1},
			{"structured", nil, 1},
		} {
			testContext.Run(commandName+"/"+scenario.name, func(testContext *testing.T) {
				calls := 0
				client := newHTTP()
				client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
					calls++
					if request.Header.Get("Authorization") != "Bearer fixture-token" || request.URL.Host != "dataflux.example.com" {
						testContext.Fatalf("changed authorization: %s", request.URL)
					}
					recorder := httptest.NewRecorder()
					switch request.URL.RequestURI() {
					case "/api/tasks/task-1?share=read-share":
						io.WriteString(recorder, `{"id":"task-1","task_type":"sync","name":"完整任务名称","owner":"iam:123","source_fs":"src:","destination_fs":"dst:","status":"completed"}`)
					case "/api/tasks/task-1/runs?page=1&share=read-share&size=1":
						io.WriteString(recorder, `{"items":[{"task_id":"task-1","started_at":"2026-11-02T01:00:00Z","finished_at":"2026-11-02T02:00:00Z"}]}`)
					default:
						testContext.Fatalf("unexpected request: %s", request.URL)
					}
					return recorder.Result(), nil
				})
				var output bytes.Buffer
				app := application{store: remoteTestStore(testContext), http: client, out: &output}
				command := app.root()
				args := append([]string{"task", commandName, "--task-id", "task-1", "--token=fixture-token", "--share=read-share"}, scenario.flags...)
				if scenario.name == "structured" {
					format := "json"
					if commandName == "watch" {
						format = "ndjson"
					}
					args = append(args, "-o="+format)
				}
				command.SetArgs(args)
				if err := command.ExecuteContext(context.Background()); err != nil {
					testContext.Fatal(err)
				}
				if calls != scenario.calls {
					testContext.Fatalf("calls=%d want=%d", calls, scenario.calls)
				}
				if scenario.name == "human" {
					for _, want := range []string{"创建人", "未知", "2026-11-02 01:00:00Z", "2026-11-02 02:00:00Z"} {
						if !strings.Contains(output.String(), want) {
							testContext.Fatalf("missing %q: %s", want, output.String())
						}
					}
					if strings.Contains(output.String(), "iam:123") {
						testContext.Fatalf("internal owner leaked: %s", output.String())
					}
				} else if strings.Contains(output.String(), "2026-11-02") {
					testContext.Fatalf("unexpected enriched response: %s", output.String())
				}
			})
		}
	}
}
