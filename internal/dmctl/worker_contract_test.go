package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	serverapi "github.com/microyahoo/dataflux/internal/api"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestWorkerIDsAgainstAPI(testContext *testing.T) {
	for _, workerID := range []string{"host:agent1", "host/agent1", "host/resources", "host/agent?x=1#node", "host%2Fagent", "节点 agent", "../tasks", strings.Repeat("w", 257)} {
		for _, scenario := range []struct {
			name, method, suffix string
			flags                []string
		}{
			{"detail", http.MethodGet, "", nil},
			{"resources", http.MethodGet, "/resources", nil},
			{"update", http.MethodPost, "/scheduling", []string{"--max-shards=7"}},
			{"enable", http.MethodPost, "/scheduling", nil},
			{"disable", http.MethodPost, "/scheduling", nil},
			{"delete", http.MethodDelete, "", nil},
		} {
			testContext.Run(workerID+"/"+scenario.name, func(testContext *testing.T) {
				memory := store.NewMemory()
				initial := &model.Worker{ID: workerID, SchedulingState: "enabled"}
				if scenario.name == "enable" {
					initial.SchedulingState, initial.SchedulingReason = "disabled", "operator_disabled"
				}
				if err := memory.RegisterWorker(initial); err != nil {
					testContext.Fatal(err)
				}
				router := serverapi.NewServer(memory, scheduler.New(memory), nil, nil, nil).Routes()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				sessions := auth.NewMemorySessions(ctx)
				token, err := sessions.Create(ctx, &auth.User{Provider: "iam", Username: "fixture-user", IsAdmin: true}, time.Hour)
				if err != nil {
					testContext.Fatal(err)
				}
				iam, err := auth.NewIAMClient(auth.IAMConfig{Issuer: "https://iam.invalid", ClientID: "fixture", ClientSecret: "fixture", TenantName: "fixture", TenantID: "fixture"})
				if err != nil {
					testContext.Fatal(err)
				}
				guarded := auth.NewGuard(sessions, iam, time.Hour, false, false).Middleware(router)
				client := newHTTP()
				calls := 0
				client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
					calls++
					if request.Method != scenario.method || request.URL.Host != "dataflux.example.com" || request.URL.EscapedPath() != "/api/workers/"+url.PathEscape(workerID)+scenario.suffix || request.URL.RawQuery != "" || request.URL.Fragment != "" {
						testContext.Fatalf("unexpected Worker request: %s %s", request.Method, request.URL)
					}
					request.AddCookie(&http.Cookie{Name: auth.SessionCookie, Value: token})
					recorder := httptest.NewRecorder()
					guarded.ServeHTTP(recorder, request)
					if recorder.Code != http.StatusOK && recorder.Code != http.StatusNoContent {
						testContext.Fatalf("Worker API rejected request: %d %s", recorder.Code, recorder.Body.String())
					}
					return recorder.Result(), nil
				})
				var output bytes.Buffer
				app := application{store: remoteTestStore(testContext), http: client, out: &output}
				root := app.root()
				args := append([]string{"workers", scenario.name, "--worker-id", workerID, "--token=fixture-token", "-o=json"}, scenario.flags...)
				if scenario.method != http.MethodGet {
					args = append(args, "--yes")
				}
				root.SetArgs(args)
				if err := root.ExecuteContext(context.Background()); err != nil {
					testContext.Fatal(err)
				}
				if calls != 1 {
					testContext.Fatalf("unexpected request count: %d", calls)
				}
				var response map[string]any
				if err := json.Unmarshal(output.Bytes(), &response); err != nil {
					testContext.Fatal(err)
				}
				worker, found := memory.GetWorker(workerID)
				if scenario.name == "delete" {
					if found || response["acknowledged"] != true {
						testContext.Fatalf("Worker deletion did not succeed: %s", output.String())
					}
					return
				}
				if !found || scenario.name != "resources" && response["id"] != workerID {
					testContext.Fatalf("wrong Worker returned: %s", output.String())
				}
				switch scenario.name {
				case "update":
					if worker.MaxShards != 7 {
						testContext.Fatalf("scheduling update was not persisted: %+v", worker)
					}
				case "enable", "disable":
					if worker.SchedulingDisabled != (scenario.name == "disable") {
						testContext.Fatalf("scheduling switch was not persisted: %+v", worker)
					}
				}
			})
		}
	}
}

func TestResourceIDValidationBeforeRequest(testContext *testing.T) {
	for _, invalidID := range []string{"", ".", "..", "host\x00agent", "host\xffagent"} {
		for _, name := range []string{"detail", "resources", "update", "enable", "disable", "delete"} {
			testContext.Run("workers/"+name+"/"+invalidID, func(testContext *testing.T) {
				assertResourceIDRejected(testContext, []string{"workers", name, "--worker-id", invalidID})
			})
		}
	}
	for _, args := range [][]string{
		{"tasks", "detail", "--task-id", "host:agent1"},
		{"remotes", "detail", "--remote-id", "host:agent1"},
		{"remotes", "delete", "--remote-id", "host:agent1"},
		{"regions", "delete", "--region-id", "host:agent1"},
	} {
		testContext.Run(strings.Join(args, "/"), func(testContext *testing.T) {
			assertResourceIDRejected(testContext, args)
		})
	}
}

func assertResourceIDRejected(testContext *testing.T, args []string) {
	testContext.Helper()
	client := newHTTP()
	client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		testContext.Fatalf("invalid ID sent to API: %s", request.URL)
		return nil, nil
	})
	var output bytes.Buffer
	app := application{store: remoteTestStore(testContext), http: client, out: &output}
	root := app.root()
	root.SetArgs(append(args, "--token=fixture-token"))
	err := root.ExecuteContext(context.Background())
	want := "invalid_resource_id"
	if len(args) == 4 && args[2] == "--worker-id" && args[3] == "" {
		want = "worker_id_required"
	}
	if err == nil || code(err) != 2 || err.Error() != want {
		testContext.Fatalf("unexpected invalid ID error: %v", err)
	}
}
