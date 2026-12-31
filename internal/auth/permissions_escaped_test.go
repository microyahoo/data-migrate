package auth

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
)

func TestPermissionsPreserveEscapedSegments(testContext *testing.T) {
	for _, scenario := range []struct {
		method, path, action, resourceID string
		taskScoped, adminBridge          bool
	}{
		{http.MethodGet, "/api/workers/host%2Fagent1", "dataflux_worker:Read", "host/agent1", false, false},
		{http.MethodGet, "/api/workers/host%2Fresources", "dataflux_worker:Read", "host/resources", false, false},
		{http.MethodGet, "/api/workers/host%252Fagent1/resources", "dataflux_worker:Read", "host%2Fagent1", false, false},
		{http.MethodPost, "/api/workers/host%2Fscheduling/scheduling", "dataflux_worker:Update", "host/scheduling", false, true},
		{http.MethodDelete, "/api/workers/%2Fhost%2F", "dataflux_worker:Delete", "/host/", false, true},
		{http.MethodGet, "/api/%77orkers/host%3Aagent1", "dataflux_worker:Read", "host:agent1", false, false},
		{http.MethodGet, "/api/tasks/task%2Fruns", "dataflux_task:Read", "task/runs", true, false},
		{http.MethodGet, "/api/tasks/task%2Fid/runs", "dataflux_task:Read", "task/id", true, false},
		{http.MethodPut, "/api/tasks/task%2Fid/visibility", "dataflux_task:Update", "task/id", true, false},
		{http.MethodGet, "/api/shards/shard%2Fid/logs", "dataflux_shard:Read", "shard/id", true, false},
		{http.MethodGet, "/api/shards/shard%2Fid", "dataflux_shard:Read", "shard/id", true, false},
		{http.MethodPut, "/api/remotes/remote%2Fid", "dataflux_remote:Update", "remote/id", false, true},
	} {
		testContext.Run(scenario.method+" "+scenario.path, func(testContext *testing.T) {
			permission, ok := permissionForRequest(httptest.NewRequest(scenario.method, scenario.path, nil))
			if !ok || permission.Action != scenario.action || permission.ResourceID != scenario.resourceID || permission.TaskScoped != scenario.taskScoped || permission.AdminBridge != scenario.adminBridge {
				testContext.Fatalf("wrong permission for escaped path: %+v, matched=%v", permission, ok)
			}
		})
	}
	for _, path := range []string{"/api/workers/host/agent1", "/api%2Fworkers/host", "/api/workers%2Fhost", "/api/workers/host%2Fagent1/unknown", "/api/workers/host%2Fagent1/resources/extra"} {
		if permission, ok := permissionForRequest(httptest.NewRequest(http.MethodGet, path, nil)); ok {
			testContext.Errorf("unknown route %q matched permission %+v", path, permission)
		}
	}
}

func TestEscapedWorkerAuthorization(testContext *testing.T) {
	workerID := "host/agent1"
	iamServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		var permission authorizationRequest
		if request.URL.Path != "/iam/authorization/authorize" || json.NewDecoder(request.Body).Decode(&permission) != nil {
			testContext.Errorf("unexpected IAM request: %s", request.URL)
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		allowed := request.Header.Get("Authorization") == "Bearer manager" && permission.Action == "dataflux_worker:Update" && permission.Resource == "urn:dataflux:*:dataflux_worker/"+workerID
		decision := "Deny"
		if allowed {
			decision = "Allow"
		}
		writeTestJSON(testContext, writer, map[string]any{"allowed": allowed, "decision": decision})
	}))
	defer iamServer.Close()
	iam := newTestIAMClient(testContext, iamServer.URL, false)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sessions := NewMemorySessions(ctx)
	guard := NewGuard(sessions, iam, time.Hour, false, false)
	for _, role := range []string{"anonymous", "admin", "user", "manager"} {
		for _, scenario := range []struct{ method, suffix string }{
			{http.MethodGet, ""}, {http.MethodGet, "/resources"},
			{http.MethodPost, "/scheduling"}, {http.MethodDelete, ""},
			{http.MethodGet, "/unknown"},
		} {
			testContext.Run(role+"/"+scenario.method+scenario.suffix, func(testContext *testing.T) {
				request := httptest.NewRequest(scenario.method, "/api/workers/"+url.PathEscape(workerID)+scenario.suffix, nil)
				if role != "anonymous" {
					token, err := sessions.Create(ctx, &User{Provider: "iam", Subject: role, Username: role, IsAdmin: role == "admin", IAMAccessToken: role, IAMTokenExpiry: time.Now().Add(time.Hour)}, time.Hour)
					if err != nil {
						testContext.Fatal(err)
					}
					request.AddCookie(&http.Cookie{Name: SessionCookie, Value: token})
				}
				expected := http.StatusNoContent
				if role == "anonymous" {
					expected = http.StatusUnauthorized
				} else if scenario.suffix == "/unknown" || scenario.method != http.MethodGet && role != "admin" && !(role == "manager" && scenario.method == http.MethodPost) {
					expected = http.StatusForbidden
				}
				reached := false
				mux := http.NewServeMux()
				mux.HandleFunc(scenario.method+" /api/workers/{id}"+scenario.suffix, func(writer http.ResponseWriter, request *http.Request) {
					reached = true
					if request.PathValue("id") != workerID {
						testContext.Errorf("router and authorization disagree about ID: %q", request.PathValue("id"))
					}
					writer.WriteHeader(http.StatusNoContent)
				})
				recorder := httptest.NewRecorder()
				guard.Middleware(mux).ServeHTTP(recorder, request)
				if recorder.Code != expected || reached != (expected == http.StatusNoContent) {
					testContext.Fatalf("status=%d want=%d handler_reached=%v body=%s", recorder.Code, expected, reached, recorder.Body.String())
				}
			})
		}
	}
}
