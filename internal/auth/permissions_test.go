package auth

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestListSubroutesUseCollectionPermissions(t *testing.T) {
	const base = "/api/tasks"
	for _, kind := range []string{"sync", "landing", "warmup", "insight"} {
		query := "?task_type=" + kind
		want, _ := permissionForRequest(httptest.NewRequest(http.MethodGet, base+query, nil))
		suffixes := []string{"/list/page", "/list/facets"}
		for _, suffix := range suffixes {
			path := base + suffix + query
			got, ok := permissionForRequest(httptest.NewRequest(http.MethodGet, path, nil))
			if !ok || got != want || !got.TaskScoped {
				t.Errorf("%s got %+v, want %+v", path, got, want)
			}
		}
	}
}

func TestPermissionForRequest(t *testing.T) {
	tests := []struct {
		method       string
		path         string
		action       string
		resourceType string
		admin        bool
	}{
		{http.MethodPost, "/api/tasks", "dataflux_task:Create", "dataflux_task", false},
		{http.MethodPost, "/api/tasks/sync", "dataflux_task:Create", "dataflux_task", false},
		{http.MethodPost, "/api/tasks/insight", "dataflux_insight:Create", "dataflux_insight", false},
		{http.MethodPost, "/api/tasks/landing", "dataflux_landing:Create", "dataflux_landing", false},
		{http.MethodPost, "/api/tasks/warmup", "dataflux_warmup:Create", "dataflux_warmup", false},
		{http.MethodDelete, "/api/tasks/task-1", "dataflux_task:Delete", "dataflux_task", false},
		{http.MethodGet, "/api/tasks/task-1/errors", "dataflux_task:Read", "dataflux_task", false},
		{http.MethodGet, "/api/tasks/task-1/filter-paths", "dataflux_task:Read", "dataflux_task", false},
		{http.MethodGet, "/api/tasks/task-1/manifest-file", "dataflux_task:Read", "dataflux_task", false},
		{http.MethodGet, "/api/tasks/task-1/runs", "dataflux_task:Read", "dataflux_task", false},
		{http.MethodPost, "/api/tasks/task-1/share", "dataflux_task:Update", "dataflux_task", false},
		{http.MethodPost, "/api/tasks/task-1/retry-failed-shards", "dataflux_task:Execute", "dataflux_task", false},
		{http.MethodGet, "/api/tasks/task-1/insight/export.csv", "dataflux_insight:Read", "dataflux_insight", false},
		{http.MethodGet, "/api/shards/shard-1/progress", "dataflux_shard:Read", "dataflux_shard", false},
		{http.MethodGet, "/api/shards/shard-1", "dataflux_shard:Read", "dataflux_shard", false},
		{http.MethodGet, "/api/shards/shard-1/logs", "dataflux_shard:Read", "dataflux_shard", false},
		{http.MethodPost, "/api/shards/shard-1/retry", "dataflux_shard:Retry", "dataflux_shard", false},
		{http.MethodPut, "/api/tasks/task-1/visibility", "dataflux_task:Update", "dataflux_task", false},
		{http.MethodGet, "/api/workers", "dataflux_worker:Read", "dataflux_worker", false},
		{http.MethodGet, "/api/workers/worker-1", "dataflux_worker:Read", "dataflux_worker", false},
		{http.MethodPost, "/api/workers/upgrade", globalAdminAction, "dataflux", false},
		{http.MethodPost, "/api/worker-upgrade-batches/batch/release-slot", globalAdminAction, "dataflux", false},
		{http.MethodPost, "/api/worker-upgrade-batches/batch/withdraw", globalAdminAction, "dataflux", false},
		{http.MethodGet, "/api/worker-upgrade-batches/batch", globalAdminAction, "dataflux", false},
		{http.MethodGet, "/api/workers/worker-1/upgrade", globalAdminAction, "dataflux", false},
		{http.MethodPost, "/api/workers/worker-1/upgrade", globalAdminAction, "dataflux", false},
		{http.MethodGet, "/api/workers/worker-1/resources", "dataflux_worker:Read", "dataflux_worker", false},
		{http.MethodDelete, "/api/workers/worker-1", "dataflux_worker:Delete", "dataflux_worker", true},
		{http.MethodGet, "/api/remotes", "dataflux_remote:Read", "dataflux_remote", false},
		{http.MethodGet, "/api/remotes/remote-1", "dataflux_remote:Read", "dataflux_remote", false},
		{http.MethodPut, "/api/remotes/remote-1", "dataflux_remote:Update", "dataflux_remote", true},
		{http.MethodGet, "/api/users", globalAdminAction, "dataflux", false},
		{http.MethodGet, "/api/regions", "dataflux_remote:Read", "dataflux_remote", false},
		{http.MethodGet, "/api/remote-defaults", globalAdminAction, "dataflux", false},
		{http.MethodPost, "/api/regions", globalAdminAction, "dataflux", false},
		{http.MethodGet, "/api/fs/list-dirs", "dataflux_remote:Browse", "dataflux_remote", false},
		{http.MethodGet, "/api/fs/list-files", "dataflux_remote:Browse", "dataflux_remote", false},
		{http.MethodGet, "/api/events", "dataflux_event:Read", "dataflux_event", false},
		{http.MethodGet, "/api/admin/monitoring", globalAdminAction, "dataflux", false},
		{http.MethodGet, "/api/admin/monitoring/server/history", globalAdminAction, "dataflux", false},
		{http.MethodGet, "/api/admin/monitoring/server/routes", globalAdminAction, "dataflux", false},
		{http.MethodGet, "/api/admin/monitoring/window", globalAdminAction, "dataflux", false},
		{http.MethodGet, "/api/admin/monitoring/workers/node-1/history", globalAdminAction, "dataflux", false},
		{http.MethodGet, "/api/admin/monitoring/workers/node-1/interfaces", globalAdminAction, "dataflux", false},
		{http.MethodGet, "/api/admin/log-level", globalAdminAction, "dataflux", false},
		{http.MethodPut, "/api/admin/log-level", globalAdminAction, "dataflux", false},
		{http.MethodGet, "/api/pools", globalAdminAction, "dataflux", false},
		{http.MethodPut, "/api/pools/pool-1/workers", globalAdminAction, "dataflux", false},
	}
	for _, test := range tests {
		t.Run(test.method+" "+test.path, func(t *testing.T) {
			req := httptest.NewRequest(test.method, test.path, nil)
			permission, ok := permissionForRequest(req)
			if !ok || permission.Action != test.action || permission.ResourceType != test.resourceType || permission.AdminBridge != test.admin {
				t.Fatalf("permission = %#v, ok=%v", permission, ok)
			}
		})
	}
	req := httptest.NewRequest(http.MethodPost, "/api/future-unreviewed-route", nil)
	if _, ok := permissionForRequest(req); ok {
		t.Fatal("unknown API route must be denied by default")
	}

	// The execution history is task-scoped: IAM grants dataflux_task:Read on the
	// task, and the handler then filters by ownership, public visibility or share
	// token. Without the scoped flag a share reader would be denied here even
	// though the detail endpoint let them in.
	for _, path := range []string{"/api/tasks/task-1/runs", "/api/tasks/task-1/shards", "/api/tasks/task-1/errors", "/api/tasks/task-1/filter-paths", "/api/tasks/task-1/manifest-file"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		if _, ok := permissionForRequest(req); !ok {
			t.Fatalf("%s must map to a permission", path)
		}
		if !taskScopedRequest(req, requestPermission{Action: "dataflux_task:Read"}) {
			t.Fatalf("%s must be task-scoped so visibility decides access", path)
		}
	}
}

func TestEveryBusinessRouteHasPermission(t *testing.T) {
	routes := [][2]string{
		{http.MethodPost, "/api/tasks"}, {http.MethodGet, "/api/tasks"},
		{http.MethodPost, "/api/tasks/sync"}, {http.MethodPost, "/api/tasks/landing"},
		{http.MethodPost, "/api/tasks/warmup"}, {http.MethodPost, "/api/tasks/insight"},
		{http.MethodGet, "/api/tasks/id"}, {http.MethodPatch, "/api/tasks/id"}, {http.MethodDelete, "/api/tasks/id"},
		{http.MethodPost, "/api/tasks/id/scan"}, {http.MethodPost, "/api/tasks/id/stop"},
		{http.MethodPost, "/api/tasks/id/share"},
		{http.MethodPost, "/api/tasks/id/paths-file"}, {http.MethodGet, "/api/tasks/id/shards"},
		{http.MethodGet, "/api/tasks/id/filter-paths"},
		{http.MethodGet, "/api/tasks/id/errors"},
		// Manifest downloads: the handler enforces visibility, but an unmapped
		// route is rejected with 403 by the Guard before it ever runs.
		{http.MethodGet, "/api/tasks/id/manifest-file"},
		// Execution history: the UI reads it on demand, and a missing mapping
		// rejects every caller with 403 before the handler sees the request.
		{http.MethodGet, "/api/tasks/id/runs"},
		{http.MethodGet, "/api/tasks/id/insight/history"}, {http.MethodGet, "/api/tasks/id/insight/export.csv"},
		{http.MethodGet, "/api/insight/tasks"}, {http.MethodGet, "/api/insight/tasks/id"},
		{http.MethodPost, "/api/insight/manifests/id/cancel"},
		{http.MethodPost, "/api/insight/manifests"},
		{http.MethodDelete, "/api/insight/manifests/id"},
		{http.MethodGet, "/api/admin/diff-manifests"}, {http.MethodGet, "/api/admin/diff-manifests/id"},
		{http.MethodPost, "/api/admin/diff-manifests"},
		{http.MethodGet, "/api/admin/monitoring"},
		{http.MethodGet, "/api/admin/log-level"}, {http.MethodPut, "/api/admin/log-level"},
		{http.MethodPost, "/api/remotes/confirm"},
		{http.MethodGet, "/api/shards/id/progress"},
		{http.MethodPost, "/api/shards/id/retry"}, {http.MethodPost, "/api/shards/progress"}, {http.MethodGet, "/api/shards/id/logs"},
		{http.MethodGet, "/api/workers"},
		{http.MethodGet, "/api/workers/id"},
		{http.MethodGet, "/api/workers/id/resources"},
		{http.MethodPost, "/api/workers/id/scheduling"},
		{http.MethodDelete, "/api/workers/id"}, {http.MethodPost, "/api/remotes"},
		{http.MethodGet, "/api/remotes"}, {http.MethodGet, "/api/remotes/id"},
		{http.MethodPut, "/api/remotes/id"}, {http.MethodDelete, "/api/remotes/id"},
		{http.MethodGet, "/api/regions"}, {http.MethodPost, "/api/regions"},
		{http.MethodGet, "/api/remote-defaults"},
		{http.MethodPut, "/api/regions/id"}, {http.MethodDelete, "/api/regions/id"},
		{http.MethodPut, "/api/regions/id/landing-target"}, {http.MethodDelete, "/api/regions/id/landing-target"},
		{http.MethodGet, "/api/users"},
		{http.MethodGet, "/api/pools"}, {http.MethodPost, "/api/pools"}, {http.MethodGet, "/api/pools/id"},
		{http.MethodPut, "/api/pools/id"}, {http.MethodDelete, "/api/pools/id"},
		{http.MethodPut, "/api/pools/id/members"}, {http.MethodPut, "/api/pools/id/workers"},
		{http.MethodGet, "/api/fs/list-dirs"}, {http.MethodGet, "/api/fs/list-files"}, {http.MethodGet, "/api/events"},
	}
	for _, route := range routes {
		req := httptest.NewRequest(route[0], route[1], nil)
		if _, ok := permissionForRequest(req); !ok {
			t.Errorf("missing permission for %s %s", route[0], route[1])
		}
	}
	for _, removed := range [][2]string{
		{http.MethodPost, "/api/workers"},
		{http.MethodPost, "/api/workers/id/heartbeat"},
	} {
		req := httptest.NewRequest(removed[0], removed[1], nil)
		if _, ok := permissionForRequest(req); ok {
			t.Errorf("removed Worker route still has a permission: %s %s", removed[0], removed[1])
		}
	}
}

func TestTaskScopedPermissionDoesNotOpenUnrelatedWrites(t *testing.T) {
	for _, test := range []struct {
		method string
		path   string
		want   bool
	}{
		{http.MethodGet, "/api/tasks", true},
		{http.MethodGet, "/api/tasks/id", true},
		{http.MethodGet, "/api/tasks/id/unknown", false},
		{http.MethodGet, "/api/insight/tasks", true},
		{http.MethodGet, "/api/insight/manifests/id", true},
		{http.MethodGet, "/api/insight/unrelated", false},
		{http.MethodGet, "/api/shards/shard/progress", true},
		{http.MethodGet, "/api/shards/shard", true},
		{http.MethodPut, "/api/tasks/id/visibility", true},
		{http.MethodPost, "/api/tasks/id/scan", false},
		{http.MethodPost, "/api/tasks/id/stop", false},
		{http.MethodPost, "/api/tasks/id/retry-failed-shards", false},
		{http.MethodPost, "/api/shards/shard/retry", false},
		{http.MethodPost, "/api/tasks/id/share", false},
		{http.MethodPost, "/api/tasks/id/paths-file", false},
		{http.MethodGet, "/api/workers", false},
		{http.MethodPut, "/api/remotes/remote", false},
	} {
		t.Run(test.method+" "+test.path, func(t *testing.T) {
			request := httptest.NewRequest(test.method, test.path, nil)
			permission, ok := permissionForRequest(request)
			if (!ok && test.want) || permission.TaskScoped != test.want {
				t.Fatalf("permission = %#v, ok=%v, TaskScoped want %v", permission, ok, test.want)
			}
		})
	}
}

func TestFsStatPermission(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/api/fs/stat?fs=remote:path", nil)
	perm, ok := permissionForRequest(req)
	if !ok {
		t.Fatal("permissionForRequest returned false for /api/fs/stat")
	}
	if perm.Action != "dataflux_remote:Browse" || !perm.AuthenticatedRead {
		t.Errorf("got %+v, want Browse with AuthenticatedRead", perm)
	}
}

// 数据洞察采用和 task 相同的模型：读按所有权（task-scoped，不查 IAM），写和菜单
// 能力走 dataflux_insight:*。
//
// 读之所以能 task-scoped，是因为 mission 层已经按 owner 过滤、handler 再校验一次
// 所有权；写操作则由 IAM 动作控制，和 dataflux_task:Update/Delete/Execute 对齐。
func TestInsightReadsAreTaskScopedAndWritesAreAuthorized(t *testing.T) {
	reads := []struct {
		path string
	}{
		{"/api/insight/tasks"},
		{"/api/insight/tasks/diff_1"},
		{"/api/insight/tasks/diff_1/selection"},
		{"/api/insight/manifests/diff_1/attrs-file"},
		{"/api/insight/manifests/diff_1/issues-file"},
	}
	for _, test := range reads {
		req := httptest.NewRequest(http.MethodGet, test.path, nil)
		permission, ok := permissionForRequest(req)
		if !ok {
			t.Fatalf("GET %s: no permission mapping", test.path)
		}
		if !permission.TaskScoped {
			t.Fatalf("GET %s: action %q is not task-scoped; an owner would need an IAM grant to read their own task",
				test.path, permission.Action)
		}
	}

	writes := []struct {
		method   string
		path     string
		action   string
		resource string
	}{
		{http.MethodPost, "/api/insight/manifests", "dataflux_insight:Create", "*"},
		{http.MethodPost, "/api/insight/manifests/diff_1/cancel", "dataflux_insight:Execute", "diff_1"},
		{http.MethodDelete, "/api/insight/manifests/diff_1", "dataflux_insight:Delete", "diff_1"},
		{http.MethodPost, "/api/tasks/insight", "dataflux_insight:Create", "*"},
	}
	for _, test := range writes {
		req := httptest.NewRequest(test.method, test.path, nil)
		permission, ok := permissionForRequest(req)
		if !ok {
			t.Fatalf("%s %s: no permission mapping", test.method, test.path)
		}
		if permission.TaskScoped {
			t.Fatalf("%s %s: write is task-scoped; IAM would never see it", test.method, test.path)
		}
		if permission.Action != test.action || permission.ResourceType != "dataflux_insight" {
			t.Fatalf("%s %s: got %s on %s, want %s on dataflux_insight",
				test.method, test.path, permission.Action, permission.ResourceType, test.action)
		}
		if permission.ResourceID != test.resource {
			t.Fatalf("%s %s: resource id = %q, want %q",
				test.method, test.path, permission.ResourceID, test.resource)
		}
	}
}

func TestTaskMonitorReadIsTaskScoped(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/api/tasks/transfer/monitoring?view=window", nil)
	p, ok := permissionForRequest(r)
	if !ok || p.Action != "dataflux_task:Read" || p.ResourceID != "transfer" || !p.TaskScoped {
		t.Fatalf("unexpected task monitoring permission: %+v", p)
	}
}

// Landing task-ID routes carry no task type in the URL; the Guard resolves the
// stored type and rewrites the task-ID write permission to dataflux_landing.
// Reads and the owner-controlled visibility toggle stay task-scoped (same as
// sync) and therefore never reach IAM.
func TestLandingTaskWritesUseLandingResource(t *testing.T) {
	writes := []struct {
		method string
		path   string
		action string
	}{
		{http.MethodPatch, "/api/tasks/task-1", "dataflux_landing:Update"},
		{http.MethodDelete, "/api/tasks/task-1", "dataflux_landing:Delete"},
		{http.MethodPost, "/api/tasks/task-1/scan", "dataflux_landing:Execute"},
		{http.MethodPost, "/api/tasks/task-1/stop", "dataflux_landing:Execute"},
		{http.MethodPost, "/api/tasks/task-1/retry-failed-shards", "dataflux_landing:Execute"},
		{http.MethodPost, "/api/tasks/task-1/share", "dataflux_landing:Update"},
		// Manifest upload/replacement edits an existing task and follows sync's
		// design: PATCH/share/paths-file all require dataflux_landing:Update.
		{http.MethodPost, "/api/tasks/task-1/paths-file", "dataflux_landing:Update"},
	}
	for _, test := range writes {
		req := httptest.NewRequest(test.method, test.path, nil)
		permission, ok := permissionForRequest(req)
		if !ok || permission.TaskScoped {
			t.Fatalf("%s %s: permission=%+v ok=%v, want non-task-scoped task write", test.method, test.path, permission, ok)
		}
		if permission.ResourceType != "dataflux_task" || permission.ResourceID != "task-1" {
			t.Fatalf("%s %s: before rewrite = %+v", test.method, test.path, permission)
		}
		rewritten := landingTaskPermission(req, permission)
		if rewritten.Action != test.action || rewritten.ResourceType != "dataflux_landing" || rewritten.ResourceID != "task-1" || rewritten.TaskScoped {
			t.Fatalf("%s %s: rewritten = %+v, want %s on dataflux_landing/task-1", test.method, test.path, rewritten, test.action)
		}
	}

	// Visibility is owner-controlled for landing exactly like sync: it stays
	// task-scoped, so neither the resolver nor IAM is consulted and the
	// handler's ownership check decides the request.
	visibility := httptest.NewRequest(http.MethodPut, "/api/tasks/task-1/visibility", nil)
	permission, ok := permissionForRequest(visibility)
	if !ok || !permission.TaskScoped || permission.ResourceType != "dataflux_task" {
		t.Fatalf("PUT visibility permission = %+v ok=%v, want task-scoped", permission, ok)
	}

	// Task-scoped reads and collection routes are untouched by the rewrite.
	for _, test := range []struct{ method, path string }{
		{http.MethodGet, "/api/tasks/task-1"},
		{http.MethodGet, "/api/tasks/task-1/shards"},
		{http.MethodGet, "/api/tasks?task_type=landing"},
	} {
		req := httptest.NewRequest(test.method, test.path, nil)
		permission, ok := permissionForRequest(req)
		if !ok || !permission.TaskScoped {
			t.Fatalf("%s %s: permission=%+v ok=%v, want task-scoped", test.method, test.path, permission, ok)
		}
	}

	// The rewrite only applies to concrete task IDs and keeps collection or
	// non-task permissions as they are.
	for _, untouched := range []requestPermission{
		{Action: "dataflux_task:Create", ResourceType: "dataflux_task", ResourceID: "*"},
		{Action: "dataflux_task:List", ResourceType: "dataflux_task", ResourceID: "*"},
		{Action: "dataflux_remote:Update", ResourceType: "dataflux_remote", ResourceID: "task-1"},
		{Action: globalAdminAction, ResourceType: "dataflux", ResourceID: "task-1"},
	} {
		if got := landingTaskPermission(httptest.NewRequest(http.MethodDelete, "/api/tasks/task-1", nil), untouched); got != untouched {
			t.Fatalf("landingTaskPermission(%+v) = %+v, want unchanged", untouched, got)
		}
	}

	// Landing creation already carries the landing resource in the route and
	// must never be rewritten to a different action.
	create := httptest.NewRequest(http.MethodPost, "/api/tasks/landing", nil)
	created, ok := permissionForRequest(create)
	if !ok || created.Action != "dataflux_landing:Create" || created.ResourceType != "dataflux_landing" || created.TaskScoped {
		t.Fatalf("POST /api/tasks/landing permission = %+v ok=%v, want non-task-scoped landing Create", created, ok)
	}
}
