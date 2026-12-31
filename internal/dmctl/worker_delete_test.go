package dmctl

import (
	"bytes"
	"context"
	"net/http"
	"strings"
	"testing"

	dataFluxAPI "github.com/microyahoo/dataflux/internal/api"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestWorkerDeleteHelpExplainsOfflineOnly(testContext *testing.T) {
	var output bytes.Buffer
	app := application{out: &output}
	root := app.root()
	root.SetOut(&output)
	root.SetArgs([]string{"worker", "delete", "--help"})
	if err := root.ExecuteContext(context.Background()); err != nil {
		testContext.Fatal(err)
	}
	for _, want := range []string{"掉线工作节点", "注册记录", "在线工作节点不能删除", "不是卸载 Agent", "重新注册"} {
		if !strings.Contains(output.String(), want) {
			testContext.Errorf("missing %q: %s", want, output.String())
		}
	}
}

func TestWorkerDeleteOnlyRemovesOfflineRegistration(testContext *testing.T) {
	for _, scenario := range []struct {
		name      string
		connected bool
	}{
		{"online", true},
		{"offline", false},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			memory := store.NewMemory()
			worker := &model.Worker{ID: "worker-1", Status: model.WorkerStatusOffline}
			if scenario.connected {
				worker.ConnectionState = "connected"
			}
			if err := memory.RegisterWorker(worker); err != nil {
				testContext.Fatal(err)
			}
			server := &dataFluxAPI.Server{Store: memory}
			routes := server.Routes()
			output, err, calls := runBusiness(testContext, []string{"worker", "delete", "--worker-id", worker.ID, "--yes"}, func(writer http.ResponseWriter, request *http.Request) {
				if request.Method != http.MethodDelete || request.URL.Path != "/api/workers/worker-1" {
					testContext.Errorf("unexpected request: %s %s", request.Method, request.URL)
				}
				request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "xxxx", IsAdmin: true}))
				routes.ServeHTTP(writer, request)
			})
			if calls != 1 {
				testContext.Fatalf("requests=%d want=1", calls)
			}
			_, exists := memory.GetWorker(worker.ID)
			if scenario.connected {
				if err == nil || !exists || output != "" {
					testContext.Fatalf("online Worker deletion: exists=%v err=%v output=%s", exists, err, output)
				}
			} else if err != nil || exists {
				testContext.Fatalf("offline Worker deletion: exists=%v err=%v output=%s", exists, err, output)
			}
		})
	}
}
