package dmctl

import (
	"bytes"
	"context"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	serverapi "github.com/microyahoo/dataflux/internal/api"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestTaskListSurvivesCleanupWithoutTimeLookup(testContext *testing.T) {
	started := time.Date(2026, 11, 9, 2, 0, 0, 0, time.UTC)
	finished := started.Add(time.Minute)
	for _, scenario := range []struct {
		name  string
		flags []string
	}{
		{"default", nil},
		{"json", []string{"-o=json"}},
		{"yaml", []string{"-o=yaml"}},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			memory := store.NewMemory()
			for _, task := range []*model.Task{
				{ID: "task-deleting", Name: "清理中的任务", TaskType: model.TaskTypeSync, Status: model.TaskStatusDeleting, SourceFS: "src:", DestinationFS: "dst:", CreatedAt: started.Add(-time.Hour)},
				{ID: "task-healthy", Name: "正常任务", TaskType: model.TaskTypeSync, Status: model.TaskStatusCompleted, SourceFS: "src:", DestinationFS: "dst:", CreatedAt: started.Add(-2 * time.Hour)},
			} {
				if err := memory.CreateTask(task); err != nil {
					testContext.Fatal(err)
				}
			}
			fixture := &contractTaskRunStore{Store: memory, runs: []*model.TaskRun{{RunNumber: 1, Status: "success", StartedAt: &started, FinishedAt: &finished}}}
			dispatcher := scheduler.New(fixture)
			router := serverapi.NewServer(fixture, dispatcher, nil, nil, nil).Routes()
			client, requests := queryContractClient(testContext, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				router.ServeHTTP(writer, request)
				if request.URL.Path == "/api/tasks" {
					dispatcher.CleanupDeletingTasks()
				}
			}))
			var output bytes.Buffer
			app := application{store: remoteTestStore(testContext), http: client, out: &output}
			command := app.root()
			command.SetArgs(append([]string{"task", "list", "--page=1", "--size=2", "--token=fixture-token"}, scenario.flags...))
			err := command.ExecuteContext(context.Background())
			if _, exists := memory.GetTask("task-deleting"); exists {
				testContext.Fatal("scheduler did not remove the deleting task")
			}
			if err != nil {
				testContext.Fatalf("time lookup discarded a successful task page: err=%v output=%s", err, output.String())
			}
			for _, want := range []string{"task-deleting", "清理中的任务", "task-healthy", "正常任务"} {
				if !strings.Contains(output.String(), want) {
					testContext.Fatalf("missing %q from fetched page: %s", want, output.String())
				}
			}
			wantRoutes := []string{"/api/tasks?page=1&size=2"}
			if scenario.name == "default" {
				if !strings.Contains(output.String(), "共 2 条") {
					testContext.Fatalf("task page was changed: %s", output.String())
				}
			}
			if strings.Contains(output.String(), started.Format(time.RFC3339)) || strings.Contains(output.String(), tableCell("started_at", started.Format(time.RFC3339))) {
				testContext.Fatalf("time lookup ran despite output options: %s", output.String())
			}
			routes := make([]string, 0, len(*requests))
			for _, request := range *requests {
				routes = append(routes, request.URL.RequestURI())
			}
			if !reflect.DeepEqual(routes, wantRoutes) {
				testContext.Fatalf("routes=%v want=%v", routes, wantRoutes)
			}
		})
	}
}
