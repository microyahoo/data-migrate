package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	serverapi "github.com/microyahoo/dataflux/internal/api"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func queryContractClient(testContext *testing.T, router http.Handler) (*http.Client, *[]*http.Request) {
	testContext.Helper()
	client := newHTTP()
	requests := []*http.Request{}
	client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		requests = append(requests, request)
		if request.Method != http.MethodGet || request.URL.Host != "dataflux.example.com" {
			testContext.Errorf("unexpected contract request: %s %s", request.Method, request.URL)
		}
		request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "fixture-user", IsAdmin: true}))
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, request)
		return recorder.Result(), nil
	})
	return client, &requests
}

func TestTaskTimeFiltersAgainstAPI(testContext *testing.T) {
	memory := store.NewMemory()
	finished := time.Date(2026, 11, 2, 12, 0, 0, 0, time.UTC)
	for _, item := range []struct {
		id      string
		created time.Time
	}{
		{"task-old", time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)},
		{"task-new", time.Date(2026, 11, 2, 12, 0, 0, 0, time.UTC)},
	} {
		if err := memory.CreateTask(&model.Task{ID: item.id, Name: item.id, TaskType: model.TaskTypeSync, Status: model.TaskStatusCompleted, CreatedAt: item.created, UpdatedAt: finished}); err != nil {
			testContext.Fatal(err)
		}
	}
	router := serverapi.NewServer(memory, scheduler.New(memory), nil, nil, nil).Routes()
	for _, scenario := range []struct {
		name, field string
		flags, ids  []string
	}{
		{"no bounds", "", nil, []string{"task-new", "task-old"}},
		{"from only", "created", []string{"--time-from", "2026-11-01"}, []string{"task-new"}},
		{"to only", "created", []string{"--time-to", "2026-01-02"}, []string{"task-old"}},
		{"both bounds", "created", []string{"--time-from", "2026-11-01", "--time-to", "2026-11-03"}, []string{"task-new"}},
		{"explicit created", "created", []string{"--time-from", "2026-11-01", "--time-field", "created"}, []string{"task-new"}},
		{"explicit finished", "finished", []string{"--time-from", "2026-11-01", "--time-field", "finished"}, []string{"task-new", "task-old"}},
		{"empty field", "created", []string{"--time-from", "2026-11-01", "--time-field="}, []string{"task-new"}},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			client, requests := queryContractClient(testContext, router)
			var output bytes.Buffer
			app := application{store: remoteTestStore(testContext), http: client, out: &output}
			root := app.root()
			root.SetArgs(append([]string{"tasks", "list", "--token=fixture-token", "-o=json"}, scenario.flags...))
			if err := root.ExecuteContext(context.Background()); err != nil {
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
			if !reflect.DeepEqual(ids, scenario.ids) || response.Total != len(scenario.ids) || len(*requests) != 1 || (*requests)[0].URL.Query().Get("time_field") != scenario.field {
				testContext.Fatalf("ids=%v total=%d requests=%v", ids, response.Total, *requests)
			}
		})
	}
}

type contractTaskRunStore struct {
	store.Store
	runs []*model.TaskRun
}

func (fixture *contractTaskRunStore) ListTaskRuns(_ context.Context, _ string, offset, limit int) ([]*model.TaskRun, int, error) {
	start := min(offset, len(fixture.runs))
	end := min(start+limit, len(fixture.runs))
	return fixture.runs[start:end], len(fixture.runs), nil
}
