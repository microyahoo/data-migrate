package dmctl

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestStandaloneTaskActions(testContext *testing.T) {
	for _, scenario := range []struct {
		command, method, route, body, reply string
	}{
		{"rerun", http.MethodPost, "/scan", "", `{"status":"pending"}`},
		{"share", http.MethodPost, "/share", "", `{"share_token":"read&only"}`},
		{"share-link", http.MethodPost, "/share", "", `{"share_token":"read&only"}`},
	} {
		testContext.Run(scenario.command, func(testContext *testing.T) {
			output, err, calls := runBusiness(testContext, []string{"task", scenario.command, "--task-id", "task-1", "--yes"}, func(writer http.ResponseWriter, request *http.Request) {
				if request.Method != scenario.method || request.URL.Path != "/api/tasks/task-1"+scenario.route {
					testContext.Fatalf("unexpected action request: %s %s", request.Method, request.URL)
				}
				data, _ := io.ReadAll(request.Body)
				if strings.TrimSpace(string(data)) != scenario.body {
					testContext.Fatalf("unexpected body: %s", data)
				}
				io.WriteString(writer, scenario.reply)
			})
			if err != nil || calls != 1 {
				testContext.Fatalf("calls=%d err=%v output=%s", calls, err, output)
			}
			if scenario.route == "/share" {
				var response map[string]any
				if json.Unmarshal([]byte(output), &response) != nil || response["share_url"] != "https://dataflux.example.com/static/#/task/task-1?share=read%26only" {
					testContext.Fatalf("invalid share link: %s", output)
				}
			}
		})
	}
}

func TestRemovedTaskCommandsAreUnavailable(testContext *testing.T) {
	for _, group := range []string{"task", "tasks"} {
		for _, name := range []string{"get", "copy", "publish", "unpublish", "public", "private", "update", "upload-paths", "stats", "runs", "scan", "insight-history"} {
			testContext.Run(group+"/"+name, func(testContext *testing.T) {
				app := application{}
				for _, command := range app.taskCommands().Commands() {
					if command.Name() == name || command.HasAlias(name) {
						testContext.Fatalf("removed command is still registered: %s", name)
					}
				}
				output, err, calls := runBusiness(testContext, []string{group, name, "task-1", "--yes"}, func(http.ResponseWriter, *http.Request) {
					testContext.Error("removed command reached API")
				})
				if err == nil || calls != 0 || output != "" {
					testContext.Fatalf("calls=%d err=%v output=%s", calls, err, output)
				}
			})
		}
	}
}

func TestTaskActionsRequireConfirmation(testContext *testing.T) {
	for _, action := range []string{"rerun", "share", "visibility --public=true", "visibility --public=false"} {
		testContext.Run(action, func(testContext *testing.T) {
			args := append([]string{"task"}, strings.Fields(action)...)
			_, err, calls := runBusiness(testContext, append(args, "--task-id", "task-1"), func(http.ResponseWriter, *http.Request) {
				testContext.Fatal("request sent without confirmation")
			})
			if err == nil || calls != 0 {
				testContext.Fatalf("calls=%d err=%v", calls, err)
			}
		})
	}
}

func TestRemovedTaskUpdateRejectsBeforeRequest(testContext *testing.T) {
	for _, flag := range []string{"name", "source", "destination", "path", "transfers", "filter-type"} {
		testContext.Run(flag, func(testContext *testing.T) {
			_, err, calls := runBusiness(testContext, []string{"task", "update", "--task-id", "task-1", "--" + flag + "=changed", "--yes"}, func(http.ResponseWriter, *http.Request) {
				testContext.Fatal("immutable task update reached API")
			})
			if err == nil || code(err) != 2 || calls != 0 {
				testContext.Fatalf("calls=%d err=%v", calls, err)
			}
		})
	}
}
