package dmctl

import (
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

const poolFixture = `{"id":"pool-1","code":"biz_a","name":"测试资源池","built_in":false,"members":["xxxx"],"worker_ids":["worker-1"],"created_at":"2026-11-13T01:00:00Z","updated_at":"2026-11-13T02:00:00Z"}`

func TestPoolCommandRequests(testContext *testing.T) {
	for _, scenario := range []struct {
		args, method, route, body, response string
		status                              int
	}{
		{"pool list --page 2 --size 1", "GET", "/api/pools?page=2&size=1", "", `{"items":[` + poolFixture + `],"page":2,"size":1,"total":2}`, 200},
		{"pools detail --pool-id pool-1", "GET", "/api/pools/pool-1", "", poolFixture, 200},
		{"pool detail --pool-id builtin:default", "GET", "/api/pools/builtin:default", "", `{"id":"builtin:default","code":"default","name":"默认资源池","built_in":true,"members":[],"worker_ids":[]}`, 200},
		{"pool create --code BIZ_A --name 测试资源池 --yes", "POST", "/api/pools", `{"code":"biz_a","name":"测试资源池"}`, poolFixture, 201},
		{"pool update --pool-id pool-1 --name 新名称 --yes", "PUT", "/api/pools/pool-1", `{"name":"新名称"}`, poolFixture, 200},
		{"pool delete --pool-id pool-1 --yes", "DELETE", "/api/pools/pool-1", "", "", 204},
		{"pool members --pool-id pool-1 --member XXXX --member xxxx --yes", "PUT", "/api/pools/pool-1/members", `{"usernames":["xxxx"]}`, poolFixture, 200},
		{"pool members --pool-id pool-1 --clear --yes", "PUT", "/api/pools/pool-1/members", `{"usernames":[]}`, poolFixture, 200},
		{"pool workers --pool-id pool-1 --worker-id worker-1 --worker-id worker-2 --yes", "PUT", "/api/pools/pool-1/workers", `{"worker_ids":["worker-1","worker-2"]}`, poolFixture, 200},
		{"pool workers --pool-id pool-1 --clear --yes", "PUT", "/api/pools/pool-1/workers", `{"worker_ids":[]}`, poolFixture, 200},
		{"worker update --worker-id worker-1 --pool BIZ_A --yes", "POST", "/api/workers/worker-1/scheduling", `{"pool":"biz_a"}`, `{"id":"worker-1","pool":"biz_a"}`, 200},
		{"worker update --worker-id worker-1 --pool default --yes", "POST", "/api/workers/worker-1/scheduling", `{"pool":"default"}`, `{"id":"worker-1","pool":"default"}`, 200},
	} {
		testContext.Run(scenario.args, func(testContext *testing.T) {
			output, err, calls := runBusiness(testContext, strings.Fields(scenario.args), func(writer http.ResponseWriter, request *http.Request) {
				if request.Method != scenario.method || request.URL.String() != scenario.route {
					testContext.Errorf("unexpected request: %s %s", request.Method, request.URL)
				}
				body, _ := io.ReadAll(request.Body)
				if scenario.body == "" {
					if len(body) != 0 {
						testContext.Errorf("unexpected body: %s", body)
					}
				} else {
					var actual, expected any
					if json.Unmarshal(body, &actual) != nil || json.Unmarshal([]byte(scenario.body), &expected) != nil || !reflect.DeepEqual(actual, expected) {
						testContext.Errorf("body=%s want=%s", body, scenario.body)
					}
				}
				writer.WriteHeader(scenario.status)
				io.WriteString(writer, scenario.response)
			})
			if err != nil || calls != 1 || !json.Valid([]byte(output)) {
				testContext.Fatalf("calls=%d err=%v output=%s", calls, err, output)
			}
		})
	}
}

func TestPoolInvalidArgumentsDoNotRequest(testContext *testing.T) {
	for _, args := range []string{
		"pool list --size 101", "pool list --page 0", "pool list --all",
		"pool detail --pool-id ../bad", "pool create --code default --name test --yes",
		"pool create --code _bad --name test --yes", "pool create --code good --yes",
		"pool update --pool-id builtin:default --name test --yes", "pool delete --pool-id builtin:default --yes",
		"pool members --pool-id pool-1 --yes", "pool members --pool-id pool-1 --member xxxx --clear --yes",
		"pool workers --pool-id pool-1 --yes", "pool workers --pool-id pool-1 --worker-id worker-1 --clear --yes",
		"worker update --worker-id worker-1 --pool= --yes", "worker update --worker-id worker-1 --pool ../bad --yes",
	} {
		testContext.Run(args, func(testContext *testing.T) {
			_, err, calls := runBusiness(testContext, strings.Fields(args), func(http.ResponseWriter, *http.Request) {
				testContext.Error("invalid arguments must not send any request")
			})
			if err == nil || calls != 0 {
				testContext.Fatalf("calls=%d err=%v", calls, err)
			}
		})
	}
}

func TestPoolListRejectsUnpagedAndOversizedResponses(testContext *testing.T) {
	for _, response := range []string{
		`{"items":[` + poolFixture + `]}`,
		`{"items":[` + poolFixture + `,` + poolFixture + `],"page":1,"size":1,"total":2}`,
		`{"items":[],"page":2,"size":1,"total":2}`,
	} {
		output, err, calls := runBusiness(testContext, []string{"pool", "list", "--size", "1"}, func(writer http.ResponseWriter, request *http.Request) {
			io.WriteString(writer, response)
		})
		if err == nil || calls != 1 || output != "" {
			testContext.Fatalf("calls=%d err=%v output=%s", calls, err, output)
		}
	}
}

func TestWorkerPoolOutputAndPrivacy(testContext *testing.T) {
	for _, command := range []string{"list", "detail --worker-id worker-1"} {
		for _, pool := range []string{"biz_a", "default", ""} {
			response := `{"id":"worker-1"}`
			if pool != "" {
				response = `{"id":"worker-1","pool":"` + pool + `"}`
			}
			path := "/api/workers/worker-1"
			if command == "list" {
				response, path = "["+response+"]", "/api/workers"
			}
			output := workerCommandOutput(testContext, strings.Fields("worker "+command), "GET", path, response, 200)
			if !strings.Contains(output, "资源池") || pool != "" && !strings.Contains(output, pool) || pool == "" && strings.Contains(output, "default") {
				testContext.Fatalf("pool=%q output=%s", pool, output)
			}
		}
	}
}
