package dmctl

import (
	"encoding/json"
	"net/http"
	"reflect"
	"testing"

	dataFluxAPI "github.com/microyahoo/dataflux/internal/api"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestPoolLifecycleWithRealAPIRoutes(testContext *testing.T) {
	memory := store.NewMemory()
	for _, id := range []string{"worker-1", "worker-2"} {
		if err := memory.RegisterWorker(&model.Worker{ID: id, MaxShards: 3, SchedulingState: "disabled"}); err != nil {
			testContext.Fatal(err)
		}
	}
	server := &dataFluxAPI.Server{Store: memory}
	routes := server.Routes()
	user := &auth.User{Username: "admin", IsAdmin: true}
	run := func(args ...string) map[string]any {
		testContext.Helper()
		output, err, calls := runBusiness(testContext, args, func(writer http.ResponseWriter, request *http.Request) {
			request = request.WithContext(auth.WithUser(request.Context(), user))
			routes.ServeHTTP(writer, request)
		})
		var result map[string]any
		if err != nil || calls != 1 || json.Unmarshal([]byte(output), &result) != nil {
			testContext.Fatalf("args=%v calls=%d err=%v output=%s", args, calls, err, output)
		}
		return result
	}
	created := run("pool", "create", "--code", "biz_a", "--name", "测试资源池", "--yes")
	id := created["id"].(string)
	run("pool", "update", "--pool-id", id, "--name", "新的资源池", "--yes")
	run("pool", "members", "--pool-id", id, "--member", "xxxx", "--yes")
	run("worker", "update", "--worker-id", "worker-1", "--pool", "biz_a", "--yes")
	worker, _ := memory.GetWorker("worker-1")
	if worker.Pool != "biz_a" || worker.MaxShards != 3 || worker.SchedulingState != "disabled" {
		testContext.Fatalf("pool-only change modified scheduling: %+v", worker)
	}
	detail := run("pool", "detail", "--pool-id", id)
	if detail["name"] != "新的资源池" || !reflect.DeepEqual(detail["members"], []any{"xxxx"}) || !reflect.DeepEqual(detail["worker_ids"], []any{"worker-1"}) {
		testContext.Fatalf("detail=%v", detail)
	}
	page := run("pool", "list", "--page", "2", "--size", "1")
	if items := page["items"].([]any); len(items) != 1 || items[0].(map[string]any)["id"] != id {
		testContext.Fatalf("page=%v", page)
	}
	run("pool", "workers", "--pool-id", id, "--worker-id", "worker-2", "--yes")
	first, _ := memory.GetWorker("worker-1")
	second, _ := memory.GetWorker("worker-2")
	if first.Pool != "default" || second.Pool != "biz_a" {
		testContext.Fatalf("replacement pools=%s,%s", first.Pool, second.Pool)
	}
	run("worker", "update", "--worker-id", "worker-2", "--pool", "default", "--yes")
	run("pool", "members", "--pool-id", id, "--clear", "--yes")
	run("pool", "delete", "--pool-id", id, "--yes")
	if _, exists := memory.GetPool(id); exists {
		testContext.Fatal("pool was not deleted")
	}
	user = &auth.User{Username: "xxxx"}
	output, err, calls := runBusiness(testContext, []string{"pool", "list"}, func(writer http.ResponseWriter, request *http.Request) {
		routes.ServeHTTP(writer, request.WithContext(auth.WithUser(request.Context(), user)))
	})
	if err == nil || calls != 1 || output != "" {
		testContext.Fatalf("non-admin read: calls=%d err=%v output=%s", calls, err, output)
	}
}
