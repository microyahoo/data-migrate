package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/config"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

func visibilityContext(user *auth.User) context.Context {
	return auth.WithUser(context.Background(), user)
}

func setTaskVisibility(t *testing.T, server *Server, user *auth.User, id string, isPublic bool) error {
	t.Helper()
	input := &taskVisibilityInput{ID: id}
	input.Body.IsPublic = &isPublic
	_, err := server.humaSetTaskVisibility(visibilityContext(user), input)
	return err
}

func TestPublicVisibilityRequiresExplicitValue(t *testing.T) {
	for _, taskKind := range []string{"task", "manifest"} {
		t.Run(taskKind, func(t *testing.T) {
			st := store.NewMemory()
			if taskKind == "task" {
				if err := st.CreateTask(&model.Task{ID: "public", Owner: "iam:owner", IsPublic: true}); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := st.CreateDiffManifestTask(&model.DiffManifestTask{ID: "public", Owner: "iam:owner", IsPublic: true}); err != nil {
					t.Fatal(err)
				}
			}
			hub := NewEventHub(nil, "")
			events := hub.Subscribe()
			defer hub.Unsubscribe(events)
			server := &Server{Store: st, Hub: hub}
			owner := &auth.User{Provider: "iam", Subject: "owner", Username: "owner"}
			output, err := server.humaSetTaskVisibility(visibilityContext(owner), &taskVisibilityInput{ID: "public"})
			var responseError *apiError
			if output != nil || !errors.As(err, &responseError) || responseError.GetStatus() != http.StatusBadRequest || responseError.Message != "is_public is required" {
				t.Fatalf("missing visibility value: output=%+v error=%v", output, err)
			}
			if taskKind == "task" {
				task, found := st.GetTask("public")
				if !found || !task.IsPublic {
					t.Fatal("missing visibility value changed public task")
				}
			} else {
				manifest, found := st.GetDiffManifestTask("public")
				if !found || !manifest.IsPublic {
					t.Fatal("missing visibility value changed public manifest")
				}
			}
			select {
			case event := <-events:
				t.Fatalf("invalid visibility request broadcast an event: %s", event)
			default:
			}
		})
	}
}

func TestPublicTaskVisibilityIsOwnerControlledAndIndependentFromShareToken(t *testing.T) {
	st := store.NewMemory()
	finishedAt := time.Now().Add(-time.Hour)
	task := &model.Task{ID: "task-public", Owner: "iam:owner", ShareToken: "stable-share-token", UpdatedAt: finishedAt}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st}
	owner := &auth.User{Provider: "iam", Subject: "owner", Username: "owner"}
	visitor := &auth.User{Provider: "iam", Subject: "visitor", Username: "visitor"}
	strangerAdmin := &auth.User{Provider: "iam", Subject: "admin", Username: "admin", IsAdmin: true}

	if err := setTaskVisibility(t, server, visitor, task.ID, true); err == nil {
		t.Fatal("non-owner published another user's task")
	}
	if err := setTaskVisibility(t, server, strangerAdmin, task.ID, true); err == nil {
		t.Fatal("admin published a task they do not own")
	}
	if err := setTaskVisibility(t, server, owner, task.ID, true); err != nil {
		t.Fatalf("owner publish failed: %v", err)
	}
	current, _ := st.GetTask(task.ID)
	if !current.IsPublic || current.ShareToken != "stable-share-token" || !current.UpdatedAt.Equal(finishedAt) {
		t.Fatalf("publication changed unexpected fields: %+v", current)
	}
	if err := setTaskVisibility(t, server, owner, task.ID, false); err != nil {
		t.Fatalf("owner unpublish failed: %v", err)
	}
	current, _ = st.GetTask(task.ID)
	if current.IsPublic || current.ShareToken != "stable-share-token" || !current.UpdatedAt.Equal(finishedAt) {
		t.Fatalf("unpublishing affected share token: %+v", current)
	}
	if err := setTaskVisibility(t, server, nil, task.ID, true); err == nil {
		t.Fatal("unauthenticated caller published a task")
	}
}

func TestPublicTaskReadAndListAreReadOnlyAndRedactShareToken(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateTask(&model.Task{ID: "public", Owner: "iam:owner", IsPublic: true, ShareToken: "never-return-this"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTask(&model.Task{ID: "private", Owner: "iam:owner", ShareToken: "private-token"}); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st}
	visitor := &auth.User{Provider: "iam", Subject: "visitor", Username: "visitor"}
	if err := st.CreateTask(&model.Task{ID: "private-visitor", Owner: visitor.OwnershipID()}); err != nil {
		t.Fatal(err)
	}
	for _, taskType := range []model.TaskType{model.TaskTypeLanding, model.TaskTypeWarmup, model.TaskTypeInsight} {
		if err := st.CreateTask(&model.Task{ID: string(taskType), Owner: visitor.OwnershipID(), TaskType: taskType, IsPublic: true, ShareToken: "legacy-share-token"}); err != nil {
			t.Fatal(err)
		}
	}
	visible := server.visibleTasksForUser(visitor)
	if len(visible) != 3 {
		t.Fatalf("visible task count = %d, want own + public, tasks=%+v", len(visible), visible)
	}
	if _, _, _, err := server.loadTaskForReadCtx(visibilityContext(visitor), "public", ""); err != nil {
		t.Fatalf("public detail access denied: %v", err)
	}
	if _, _, _, err := server.loadTaskForReadCtx(visibilityContext(visitor), "private", ""); err == nil {
		t.Fatal("private task detail was visible")
	}
	for _, taskType := range []model.TaskType{model.TaskTypeWarmup, model.TaskTypeInsight} {
		if _, _, _, err := server.loadTaskForReadCtx(visibilityContext(visitor), string(taskType), ""); err == nil {
			t.Errorf("non-sync task %q was visible without a share link", taskType)
		}
		if _, _, _, err := server.loadTaskForReadCtx(visibilityContext(visitor), string(taskType), "legacy-share-token"); err != nil {
			t.Errorf("non-sync task %q share link unexpectedly failed", taskType)
		}
		if err := setTaskVisibility(t, server, visitor, string(taskType), true); err == nil {
			t.Errorf("ordinary user published non-sync task %q", taskType)
		}
	}
	// Landing tasks share the sync visibility rules: an owner can read and
	// publish their own landing task, and a matching share link still works.
	if _, _, _, err := server.loadTaskForReadCtx(visibilityContext(visitor), string(model.TaskTypeLanding), ""); err != nil {
		t.Errorf("own landing task was not readable without a share link: %v", err)
	}
	if _, _, _, err := server.loadTaskForReadCtx(visibilityContext(visitor), string(model.TaskTypeLanding), "legacy-share-token"); err != nil {
		t.Errorf("landing task share link unexpectedly failed: %v", err)
	}
	if err := setTaskVisibility(t, server, visitor, string(model.TaskTypeLanding), true); err != nil {
		t.Errorf("landing task owner could not publish: %v", err)
	}
	detail, err := server.humaGetTask(visibilityContext(visitor), &getTaskInput{ID: "public"})
	if err != nil {
		t.Fatalf("get public task: %v", err)
	}
	body, err := json.Marshal(detail.Body)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(body), "never-return-this") || strings.Contains(string(body), "share_token") {
		t.Fatalf("public task response leaked share credentials: %s", body)
	}
	if !detail.Body.ReadOnly {
		t.Fatal("public visitor was not marked read-only")
	}
	listed, err := server.humaListTasks(visibilityContext(visitor), &ListTasksInput{})
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range listed.Body.Items {
		if item.ReadOnly != (item.ID == "public") || item.ShareToken != "" {
			t.Fatalf("unexpected task list permissions or share token: %+v", item)
		}
	}
	if _, _, err := server.loadOwnedTaskCtx(visibilityContext(visitor), "public"); err == nil {
		t.Fatal("public visibility granted write ownership")
	}
	if _, _, err := server.loadOwnedTaskCtx(visibilityContext(&auth.User{Provider: "iam", Subject: "owner", Username: "owner"}), "public"); err != nil {
		t.Fatalf("owner access denied: %v", err)
	}
}

func TestPublicLandingTaskIsReadOnlyForOtherUsers(t *testing.T) {
	st := store.NewMemory()
	owner := &auth.User{Provider: "iam", Subject: "owner", Username: "owner"}
	visitor := &auth.User{Provider: "iam", Subject: "visitor", Username: "visitor"}
	if err := st.CreateTask(&model.Task{ID: "landing-public", Owner: owner.OwnershipID(), TaskType: model.TaskTypeLanding, IsPublic: true}); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st}

	visitorVisible := server.visibleTasksForUser(visitor)
	if len(visitorVisible) != 1 || visitorVisible[0].ID != "landing-public" {
		t.Fatalf("visitor visible landing tasks = %+v, want one read-only public landing task", visitorVisible)
	}
	listed, err := server.humaListTasks(visibilityContext(visitor), &ListTasksInput{})
	if err != nil || len(listed.Body.Items) != 1 || listed.Body.Items[0].ID != "landing-public" || !listed.Body.Items[0].ReadOnly {
		t.Fatalf("visitor landing list = %+v, err=%v; want one read-only public landing task", listed, err)
	}
	detail, err := server.humaGetTask(visibilityContext(visitor), &getTaskInput{ID: "landing-public"})
	if err != nil {
		t.Fatalf("read public landing task: %v", err)
	}
	if !detail.Body.ReadOnly {
		t.Fatal("public landing task was not marked read-only for another user")
	}
	if _, _, err := server.loadOwnedTaskCtx(visibilityContext(visitor), "landing-public"); err == nil {
		t.Fatal("public landing task granted write access to another user")
	}
	if _, _, err := server.loadOwnedTaskCtx(visibilityContext(owner), "landing-public"); err != nil {
		t.Fatalf("landing task owner cannot manage own task: %v", err)
	}
	if err := setTaskVisibility(t, server, owner, "landing-public", false); err != nil {
		t.Fatalf("landing owner could not unpublish: %v", err)
	}
	if rec := getTaskReq(server, visitor, "landing-public", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("private landing task read status = %d, want 404", rec.Code)
	}
}

func TestAdminShareLinkAllowsOrdinaryUserToReadTaskTypes(t *testing.T) {
	st := store.NewMemory()
	server := &Server{Store: st}
	admin := &auth.User{Provider: "iam", Subject: "admin", Username: "admin", IsAdmin: true}
	visitor := &auth.User{Provider: "iam", Subject: "visitor", Username: "visitor"}
	for _, taskType := range []model.TaskType{model.TaskTypeSync, model.TaskTypeLanding, model.TaskTypeWarmup, model.TaskTypeInsight} {
		t.Run(string(taskType), func(t *testing.T) {
			task := &model.Task{ID: "shared-" + string(taskType), Owner: "iam:admin", TaskType: taskType, SourceFS: "source:root"}
			if err := st.CreateTask(task); err != nil {
				t.Fatal(err)
			}
			if taskType == model.TaskTypeInsight {
				if err := st.CreateInsightSnapshot(&model.InsightSnapshot{
					ID: "snapshot", TaskID: task.ID, ShardID: "root", BytesDone: 1024, FilesDone: 2, RunAt: time.Now().UTC(),
				}); err != nil {
					t.Fatal(err)
				}
			}
			shareToken := mintShareToken(t, server, admin, task.ID)
			paths := []string{"/api/tasks/" + task.ID + "?share=" + shareToken}
			if taskType == model.TaskTypeInsight {
				paths = append(paths, "/api/tasks/"+task.ID+"/insight/export.csv?share="+shareToken)
			}
			for _, path := range paths {
				req := httptest.NewRequest(http.MethodGet, path, nil)
				req = req.WithContext(auth.WithUser(req.Context(), visitor))
				rec := httptest.NewRecorder()
				server.Routes().ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					t.Errorf("GET %s: status=%d body=%s", path, rec.Code, rec.Body.String())
				} else if strings.HasPrefix(path, "/api/tasks/"+task.ID+"?share=") && !strings.Contains(rec.Body.String(), `"read_only":true`) {
					t.Errorf("GET %s did not mark shared task read-only: %s", path, rec.Body.String())
				}
			}
		})
	}
}

func TestPublicVisibilityDoesNotRevokeShareLink(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "public-and-shared", Owner: "iam:owner", TaskType: model.TaskTypeSync}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st}
	owner := &auth.User{Provider: "iam", Subject: "owner", Username: "owner"}
	visitor := &auth.User{Provider: "iam", Subject: "visitor", Username: "visitor"}
	shareToken := mintShareToken(t, server, owner, task.ID)

	if err := setTaskVisibility(t, server, owner, task.ID, true); err != nil {
		t.Fatal(err)
	}
	if rec := getTaskReq(server, visitor, task.ID, ""); rec.Code != http.StatusOK {
		t.Fatalf("public access status = %d, want 200", rec.Code)
	}
	if err := setTaskVisibility(t, server, owner, task.ID, false); err != nil {
		t.Fatal(err)
	}
	if rec := getTaskReq(server, visitor, task.ID, ""); rec.Code != http.StatusNotFound {
		t.Fatalf("unpublished access without token status = %d, want 404", rec.Code)
	}
	if rec := getTaskReq(server, visitor, task.ID, shareToken); rec.Code != http.StatusOK {
		t.Fatalf("share access after unpublishing status = %d, want 200", rec.Code)
	}
}

func TestNonAdminStillCannotCreateWarmupAndInsightTasks(t *testing.T) {
	server := &Server{Store: store.NewMemory()}
	user := &auth.User{Provider: "iam", Subject: "user", Username: "user"}
	for _, taskType := range []model.TaskType{model.TaskTypeWarmup, model.TaskTypeInsight} {
		_, err := server.buildAndCreateTask(context.Background(), user, createTaskRequest{TaskType: string(taskType)})
		var responseError *apiError
		if !errors.As(err, &responseError) || responseError.GetStatus() != http.StatusForbidden {
			t.Errorf("create %s: error=%v, want 403", taskType, err)
		}
	}
}

func TestPublicTaskVisibilitySurvivesStaleTaskUpdateAndRevocation(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "public", Owner: "iam:owner", ShareToken: "share-token"}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	stale := *task
	if err := st.SetTaskPublic(task.ID, true); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateTask(&stale); err != nil {
		t.Fatal(err)
	}
	current, _ := st.GetTask(task.ID)
	if !current.IsPublic {
		t.Fatal("stale full-row update reverted publication")
	}
	visitor := &auth.User{Provider: "iam", Subject: "visitor", Username: "visitor"}
	server := &Server{Store: st}
	if _, _, _, err := server.loadTaskForReadCtx(visibilityContext(visitor), task.ID, ""); err != nil {
		t.Fatalf("public task not readable before revoke: %v", err)
	}
	if err := st.SetTaskPublic(task.ID, false); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := server.loadTaskForReadCtx(visibilityContext(visitor), task.ID, ""); err == nil {
		t.Fatal("revoked task remained readable without share token")
	}
	if _, _, _, err := server.loadTaskForReadCtx(visibilityContext(visitor), task.ID, "share-token"); err != nil {
		t.Fatalf("unpublishing revoked the independent share link: %v", err)
	}
}

func TestInsightManifestIsAdminOnlyAndCannotBePublished(t *testing.T) {
	st := store.NewMemory()
	manifest := &model.DiffManifestTask{ID: "manifest-public", Owner: "iam:owner", Name: "export", Status: model.DiffManifestCompleted}
	if err := st.CreateDiffManifestTask(manifest); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st}
	owner := &auth.User{Provider: "iam", Subject: "owner", Username: "owner"}
	visitor := &auth.User{Provider: "iam", Subject: "visitor", Username: "visitor"}
	if err := setTaskVisibility(t, server, owner, manifest.ID, true); err == nil {
		t.Fatal("owner published insight manifest")
	}
	for _, tc := range []struct {
		user *auth.User
		want int
	}{{visitor, 0}, {&auth.User{IsAdmin: true}, 1}} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/insight/tasks", nil).WithContext(visibilityContext(tc.user))
		server.handleListInsightTasks(rec, req)
		var page insightListResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil || rec.Code != http.StatusOK || len(page.Items) != tc.want || page.Facets.All != tc.want {
			t.Fatalf("unexpected insight visibility status=%d body=%s", rec.Code, rec.Body)
		}
	}
	if _, exists := st.GetDiffManifestTask(manifest.ID); !exists {
		t.Fatal("manifest task unexpectedly disappeared")
	}
	if err := setTaskVisibility(t, server, visitor, manifest.ID, false); err == nil {
		t.Fatal("non-owner unpublished insight manifest")
	}
	internal := &model.DiffManifestTask{ID: "internal", Owner: "iam:owner", Name: "internal precheck: private", ParentTaskID: "parent"}
	if err := st.CreateDiffManifestTask(internal); err != nil {
		t.Fatal(err)
	}
	if err := setTaskVisibility(t, server, owner, internal.ID, true); err == nil {
		t.Fatal("internal precheck manifest was publishable")
	}
}

func TestPublicTaskHTTPAccessLifecycle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	st := store.NewMemory()
	if err := st.CreateTask(&model.Task{ID: "task", Owner: "iam:owner", ShareToken: "independent-link"}); err != nil {
		t.Fatal(err)
	}
	sessions := auth.NewMemorySessions(ctx)
	tokens := make(map[string]string)
	for _, subject := range []string{"owner", "visitor"} {
		token, err := sessions.Create(ctx, &auth.User{Provider: "iam", Subject: subject, Username: subject}, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		tokens[subject] = token
	}
	server := &Server{Store: st}
	if err := server.ConfigureMonitoring(config.MonitoringConfig{Environment: "east", QueryURL: "https://vm.invalid", TaskEnabled: true}); err != nil {
		t.Fatal(err)
	}
	handler := auth.NewGuard(sessions, nil, time.Hour, false, false).Middleware(server.Routes())
	request := func(subject, method, path, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		if subject != "" {
			req.AddCookie(&http.Cookie{Name: auth.SessionCookie, Value: tokens[subject]})
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)
		return response
	}
	for _, test := range []struct {
		subject string
		method  string
		path    string
		body    string
		status  int
	}{
		{"visitor", http.MethodGet, "/api/tasks/task", "", http.StatusNotFound},
		{"owner", http.MethodGet, "/api/tasks/task/monitoring?view=window", "", http.StatusOK},
		{"owner", http.MethodGet, "/api/tasks/task/monitoring?view=runs", "", http.StatusOK},
		{"", http.MethodGet, "/api/tasks/task/monitoring?view=window", "", http.StatusUnauthorized},
		{"owner", http.MethodPut, "/api/tasks/task/visibility", `{"is_public":true}`, http.StatusOK},
		{"owner", http.MethodPut, "/api/tasks/task/visibility", `{}`, http.StatusBadRequest},
		{"owner", http.MethodPut, "/api/tasks/task/visibility", `{"is_public":null}`, http.StatusBadRequest},
		{"owner", http.MethodPut, "/api/tasks/task/visibility", "", http.StatusBadRequest},
		{"", http.MethodGet, "/api/tasks/task", "", http.StatusUnauthorized},
		{"", http.MethodPut, "/api/tasks/task/visibility", `{"is_public":false}`, http.StatusUnauthorized},
		{"visitor", http.MethodGet, "/api/tasks", "", http.StatusOK},
		{"visitor", http.MethodGet, "/api/tasks/task", "", http.StatusOK},
		{"visitor", http.MethodGet, "/api/tasks/task/monitoring?view=window", "", http.StatusOK},
		{"visitor", http.MethodGet, "/api/tasks/task/shards", "", http.StatusOK},
		{"visitor", http.MethodGet, "/api/tasks/task/errors", "", http.StatusOK},
		{"visitor", http.MethodPut, "/api/tasks/task/visibility", `{"is_public":false}`, http.StatusNotFound},
		{"owner", http.MethodPut, "/api/tasks/task/visibility", `{"is_public":false}`, http.StatusOK},
		{"visitor", http.MethodGet, "/api/tasks/task", "", http.StatusNotFound},
		{"visitor", http.MethodGet, "/api/tasks/task/monitoring?view=window", "", http.StatusNotFound},
		{"visitor", http.MethodGet, "/api/tasks/task?share=independent-link", "", http.StatusOK},
		{"visitor", http.MethodGet, "/api/tasks/task/monitoring?view=runs&share=independent-link", "", http.StatusOK},
		{"visitor", http.MethodGet, "/api/tasks/task/monitoring?view=runs&share=wrong", "", http.StatusNotFound},
		{"", http.MethodGet, "/api/tasks/task/monitoring?view=runs&share=independent-link", "", http.StatusUnauthorized},
	} {
		response := request(test.subject, test.method, test.path, test.body)
		if response.Code != test.status {
			t.Fatalf("%s %s %s: status=%d want=%d body=%s", test.subject, test.method, test.path, response.Code, test.status, response.Body.String())
		}
		if test.subject == "visitor" && test.status == http.StatusOK && strings.Contains(response.Body.String(), "independent-link") {
			t.Fatalf("visitor response leaked share token: %s", response.Body.String())
		}
		if test.subject == "visitor" && test.status == http.StatusOK && strings.Split(test.path, "?")[0] == "/api/tasks/task" {
			var detail taskDetailView
			if err := json.Unmarshal(response.Body.Bytes(), &detail); err != nil || !detail.ReadOnly || !detail.MonitoringEnabled {
				t.Fatalf("expected read-only detail with monitoring: %s", response.Body.String())
			}
		}
		if test.status == http.StatusBadRequest {
			task, _ := st.GetTask("task")
			if !task.IsPublic {
				t.Fatal("invalid visibility request silently revoked publication")
			}
		}
	}
	if err := st.UpdateTaskShareToken("task", "", time.Now()); err != nil {
		t.Fatal(err)
	}
	if got := request("visitor", http.MethodGet, "/api/tasks/task/monitoring?view=runs&share=independent-link", "").Code; got != http.StatusNotFound {
		t.Fatalf("revoked share status = %d", got)
	}
}

func TestPublicVisitorsCannotManageTasksEvenWithWriteCapabilities(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateTask(&model.Task{ID: "public", Owner: "iam:owner", IsPublic: true}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateDiffManifestTask(&model.DiffManifestTask{ID: "manifest", Owner: "iam:owner", IsPublic: true, Status: model.DiffManifestCompleted}); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st}
	handler := server.Routes()
	visitor := &auth.User{Provider: "iam", Subject: "visitor", Username: "visitor"}
	for _, test := range []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodPost, "/api/tasks/public/scan", ""},
		{http.MethodPost, "/api/tasks/public/stop", ""},
		{http.MethodPost, "/api/tasks/public/share", ""},
		{http.MethodPatch, "/api/tasks/public", `{"priority":1}`},
		{http.MethodDelete, "/api/tasks/public", ""},
		{http.MethodPost, "/api/insight/manifests/manifest/cancel", ""},
		{http.MethodDelete, "/api/insight/manifests/manifest", ""},
	} {
		req := httptest.NewRequest(test.method, test.path, strings.NewReader(test.body))
		if test.body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		req = req.WithContext(auth.WithUser(req.Context(), visitor))
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)
		if response.Code != http.StatusNotFound {
			t.Errorf("%s %s: status=%d body=%s", test.method, test.path, response.Code, response.Body.String())
		}
	}
}

func TestPublicTaskRetryEndpointStillRequiresOwner(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateTask(&model.Task{ID: "public", Owner: "iam:owner", IsPublic: true, Status: model.TaskStatusFailed}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(&model.Shard{ID: "failed-shard", TaskID: "public", Status: model.ShardStatusFailed}); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st}
	request := httptest.NewRequest(http.MethodPost, "/api/shards/failed-shard/retry", nil)
	request.SetPathValue("id", "failed-shard")
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Provider: "iam", Subject: "visitor", Username: "visitor"}))
	response := httptest.NewRecorder()
	server.handleRetryShard(response, request)
	if response.Code != http.StatusNotFound {
		t.Fatalf("public task retry status = %d, want 404", response.Code)
	}
}

type deletedBeforeVisibilityStore struct {
	store.Store
}

func (st deletedBeforeVisibilityStore) SetTaskPublic(id string, isPublic bool) error {
	if err := st.Store.DeleteTask(id); err != nil {
		return err
	}
	return st.Store.SetTaskPublic(id, isPublic)
}

func (st deletedBeforeVisibilityStore) SetDiffManifestTaskPublic(id string, isPublic bool) error {
	if err := st.Store.DeleteDiffManifestTask(id); err != nil {
		return err
	}
	return st.Store.SetDiffManifestTaskPublic(id, isPublic)
}

func TestPublicVisibilityReturnsNotFoundIfTaskDeletedBeforeUpdate(t *testing.T) {
	for _, manifest := range []bool{false, true} {
		st := store.NewMemory()
		if manifest {
			if err := st.CreateDiffManifestTask(&model.DiffManifestTask{ID: "task", Owner: "iam:owner"}); err != nil {
				t.Fatal(err)
			}
		} else if err := st.CreateTask(&model.Task{ID: "task", Owner: "iam:owner"}); err != nil {
			t.Fatal(err)
		}
		hub := NewEventHub(nil, "")
		events := hub.Subscribe()
		server := &Server{Store: deletedBeforeVisibilityStore{Store: st}, Hub: hub}
		isPublic := true
		if manifest {
			isPublic = false
		}
		err := setTaskVisibility(t, server, &auth.User{Provider: "iam", Subject: "owner", Username: "owner"}, "task", isPublic)
		var responseError *apiError
		if !errors.As(err, &responseError) || responseError.status != http.StatusNotFound {
			t.Fatalf("manifest=%v deletion race error = %v, want 404", manifest, err)
		}
		select {
		case event := <-events:
			t.Fatalf("deleted task generated a visibility event: %s", event)
		default:
		}
		hub.Unsubscribe(events)
	}
}
