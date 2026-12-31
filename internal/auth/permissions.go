package auth

import (
	"net/http"
	"net/url"
	"slices"
	"strings"
)

const globalAdminAction = "dataflux:Admin"

type requestPermission struct {
	Action       string
	ResourceType string
	ResourceID   string
	AdminBridge  bool
	TaskScoped   bool
	// AuthenticatedRead marks read-only endpoints that any authenticated user
	// may call without an IAM authorization decision. The task creation form
	// needs worker/remote/region/browse data to populate its selectors, and
	// users in IAM are not granted those Read permissions. Access to the
	// management pages is still gated separately by UI capabilities.
	AuthenticatedRead bool
}

type uiCapability struct {
	Name       string
	Permission requestPermission
}

var uiCapabilities = []uiCapability{
	{Name: "task.create", Permission: requestPermission{Action: "dataflux_task:Create", ResourceType: "dataflux_task", ResourceID: "*"}},
	{Name: "task.list", Permission: requestPermission{Action: "dataflux_task:List", ResourceType: "dataflux_task", ResourceID: "*"}},
	{Name: "task.read", Permission: requestPermission{Action: "dataflux_task:Read", ResourceType: "dataflux_task", ResourceID: "*"}},
	{Name: "task.update", Permission: requestPermission{Action: "dataflux_task:Update", ResourceType: "dataflux_task", ResourceID: "*"}},
	{Name: "task.delete", Permission: requestPermission{Action: "dataflux_task:Delete", ResourceType: "dataflux_task", ResourceID: "*"}},
	{Name: "task.execute", Permission: requestPermission{Action: "dataflux_task:Execute", ResourceType: "dataflux_task", ResourceID: "*"}},
	{Name: "insight.list", Permission: requestPermission{Action: "dataflux_insight:List", ResourceType: "dataflux_insight", ResourceID: "*"}},
	{Name: "insight.create", Permission: requestPermission{Action: "dataflux_insight:Create", ResourceType: "dataflux_insight", ResourceID: "*"}},
	{Name: "insight.read", Permission: requestPermission{Action: "dataflux_insight:Read", ResourceType: "dataflux_insight", ResourceID: "*"}},
	{Name: "insight.delete", Permission: requestPermission{Action: "dataflux_insight:Delete", ResourceType: "dataflux_insight", ResourceID: "*"}},
	{Name: "insight.execute", Permission: requestPermission{Action: "dataflux_insight:Execute", ResourceType: "dataflux_insight", ResourceID: "*"}},
	{Name: "landing.list", Permission: requestPermission{Action: "dataflux_landing:List", ResourceType: "dataflux_landing", ResourceID: "*"}},
	{Name: "landing.create", Permission: requestPermission{Action: "dataflux_landing:Create", ResourceType: "dataflux_landing", ResourceID: "*"}},
	{Name: "landing.read", Permission: requestPermission{Action: "dataflux_landing:Read", ResourceType: "dataflux_landing", ResourceID: "*"}},
	{Name: "landing.update", Permission: requestPermission{Action: "dataflux_landing:Update", ResourceType: "dataflux_landing", ResourceID: "*"}},
	{Name: "landing.delete", Permission: requestPermission{Action: "dataflux_landing:Delete", ResourceType: "dataflux_landing", ResourceID: "*"}},
	{Name: "landing.execute", Permission: requestPermission{Action: "dataflux_landing:Execute", ResourceType: "dataflux_landing", ResourceID: "*"}},
	{Name: "warmup.list", Permission: requestPermission{Action: "dataflux_warmup:List", ResourceType: "dataflux_warmup", ResourceID: "*"}},
	{Name: "warmup.create", Permission: requestPermission{Action: "dataflux_warmup:Create", ResourceType: "dataflux_warmup", ResourceID: "*"}},
	{Name: "warmup.read", Permission: requestPermission{Action: "dataflux_warmup:Read", ResourceType: "dataflux_warmup", ResourceID: "*"}},
	{Name: "warmup.delete", Permission: requestPermission{Action: "dataflux_warmup:Delete", ResourceType: "dataflux_warmup", ResourceID: "*"}},
	{Name: "warmup.execute", Permission: requestPermission{Action: "dataflux_warmup:Execute", ResourceType: "dataflux_warmup", ResourceID: "*"}},
	{Name: "shard.read", Permission: requestPermission{Action: "dataflux_shard:Read", ResourceType: "dataflux_shard", ResourceID: "*"}},
	{Name: "shard.retry", Permission: requestPermission{Action: "dataflux_shard:Retry", ResourceType: "dataflux_shard", ResourceID: "*"}},
	{Name: "worker.read", Permission: requestPermission{Action: "dataflux_worker:Read", ResourceType: "dataflux_worker", ResourceID: "*"}},
	{Name: "worker.manage", Permission: requestPermission{Action: globalAdminAction, ResourceType: "dataflux", ResourceID: "*"}},
	{Name: "worker.update", Permission: requestPermission{Action: "dataflux_worker:Update", ResourceType: "dataflux_worker", ResourceID: "*"}},
	{Name: "worker.delete", Permission: requestPermission{Action: "dataflux_worker:Delete", ResourceType: "dataflux_worker", ResourceID: "*"}},
	{Name: "remote.read", Permission: requestPermission{Action: "dataflux_remote:Read", ResourceType: "dataflux_remote", ResourceID: "*"}},
	{Name: "remote.manage", Permission: requestPermission{Action: globalAdminAction, ResourceType: "dataflux", ResourceID: "*"}},
	{Name: "remote.browse", Permission: requestPermission{Action: "dataflux_remote:Browse", ResourceType: "dataflux_remote", ResourceID: "*"}},
	{Name: "remote.create", Permission: requestPermission{Action: "dataflux_remote:Create", ResourceType: "dataflux_remote", ResourceID: "*"}},
	{Name: "remote.update", Permission: requestPermission{Action: "dataflux_remote:Update", ResourceType: "dataflux_remote", ResourceID: "*"}},
	{Name: "remote.delete", Permission: requestPermission{Action: "dataflux_remote:Delete", ResourceType: "dataflux_remote", ResourceID: "*"}},
	{Name: "event.read", Permission: requestPermission{Action: "dataflux_event:Read", ResourceType: "dataflux_event", ResourceID: "stream"}},
}

// permissionForRequest is deliberately exhaustive. Authenticated API routes
// that are not listed here are denied by the middleware, so adding a handler
// cannot accidentally make it available without an authorization decision.
func permissionForRequest(r *http.Request) (requestPermission, bool) {
	permission, ok := businessPermissionForRequest(r)
	if ok {
		permission.TaskScoped = taskScopedRequest(r, permission)
	}
	return permission, ok
}

// RoutePermission reports the IAM action governing an API request and whether
// the route has a permission mapping. The Guard rejects an unmapped route with
// 403 for every caller, admin included, so each registered endpoint must
// report mapped=true. Route-coverage tests call this against the generated
// OpenAPI document.
func RoutePermission(r *http.Request) (action string, mapped bool) {
	permission, ok := permissionForRequest(r)
	return permission.Action, ok
}

// landingTaskPermission rewrites a concrete task-ID write permission for a
// landing task to the dataflux_landing resource. The URL only carries the task
// ID, so the Guard resolves the stored type first. Create/List already name
// the task type in the route. Reads (and owner-controlled visibility, like
// sync) stay task-scoped and never reach here; handlers decide them by
// ownership or public visibility.
//
// Every task-ID write (including POST /api/tasks/{id}/paths-file, which
// replaces a task's manifest) maps to the same action as sync: the optional
// dataflux_landing:Update for paths-file/share/PATCH. A role with only the five
// basic plus Execute actions can create and run a landing task, but uploading
// or re-uploading its manifest list requires Update, exactly as for sync.
func landingTaskPermission(r *http.Request, p requestPermission) requestPermission {
	if p.ResourceType != "dataflux_task" || p.ResourceID == "" || p.ResourceID == "*" {
		return p
	}
	suffix := strings.TrimPrefix(p.Action, "dataflux_task:")
	if suffix == p.Action || suffix == "" {
		return p
	}
	p.Action = "dataflux_landing:" + suffix
	p.ResourceType = "dataflux_landing"
	return p
}

func requestPathSegments(request *http.Request) []string {
	segments := strings.Split(strings.Trim(request.URL.EscapedPath(), "/"), "/")
	for index, segment := range segments {
		decoded, err := url.PathUnescape(segment)
		if err != nil {
			return nil
		}
		segments[index] = decoded
	}
	return segments
}

// listSubroute matches collection endpoints without reserving any task ID.
func listSubroute(parts []string) bool {
	return len(parts) == 2 && parts[0] == "list" && (parts[1] == "page" || parts[1] == "facets")
}

func taskScopedRequest(r *http.Request, permission requestPermission) bool {
	if permission.Action == "dataflux_shard:Read" {
		return true
	}
	parts := requestPathSegments(r)
	if len(parts) < 2 || parts[0] != "api" {
		return false
	}
	if r.Method == http.MethodPut && len(parts) == 4 && parts[1] == "tasks" && parts[3] == "visibility" {
		return true
	}
	if r.Method != http.MethodGet {
		return false
	}
	switch parts[1] {
	case "tasks":
		if len(parts) == 2 || len(parts) == 3 || listSubroute(parts[2:]) {
			return true
		}
		if len(parts) == 4 && (parts[3] == "shards" || parts[3] == "errors" || parts[3] == "filter-paths" || parts[3] == "runs" || parts[3] == "monitoring" || parts[3] == "manifest-file") {
			return true
		}
		return len(parts) == 5 && parts[3] == "insight" && (parts[4] == "history" || parts[4] == "export.csv")
	case "insight":
		if len(parts) == 3 || len(parts) == 4 {
			return parts[2] == "tasks" || parts[2] == "manifests"
		}
		// The artifact downloads and the pasted-selection pager are task-scoped
		// reads too. Without them the IAM guard rejects an owner who can already
		// read the task, and only an explicit per-id grant gets through.
		if len(parts) == 5 && parts[3] != "" {
			switch parts[2] {
			case "manifests":
				return parts[4] == "attrs-file" || parts[4] == "issues-file"
			case "tasks":
				return parts[4] == "selection"
			}
		}
		return false
	default:
		return false
	}
}

func businessPermissionForRequest(r *http.Request) (requestPermission, bool) {
	parts := requestPathSegments(r)
	if len(parts) < 2 || parts[0] != "api" {
		return requestPermission{}, false
	}

	switch parts[1] {
	case "tasks":
		return taskPermission(r, parts)
	case "shards":
		return shardPermission(r.Method, parts)
	case "worker-upgrade-batches":
		if (r.Method == http.MethodGet && len(parts) == 3) || (r.Method == http.MethodPost && len(parts) == 4 && (parts[3] == "withdraw" || parts[3] == "release-slot")) {
			return requestPermission{Action: globalAdminAction, ResourceType: "dataflux", ResourceID: "*"}, true
		}
	case "workers":
		return workerPermission(r.Method, parts)
	case "remotes":
		return remotePermission(r.Method, parts)
	case "users":
		// 白名单补全目录：与区域创建同一等级的管理员权限（dataflux:Admin），
		// handler 自身仍走 requireAdmin 兜底。非 IAM 管理员会在 Guard 层被拒。
		if r.Method == http.MethodGet && len(parts) == 2 {
			return requestPermission{Action: globalAdminAction, ResourceType: "dataflux", ResourceID: "*"}, true
		}
	case "regions":
		return regionPermission(r.Method, parts)
	case "remote-defaults":
		// Admin-only handler (the values are backend tuning parameters); the
		// route needs a mapping or the Guard denies admins before it runs.
		if r.Method == http.MethodGet {
			return requestPermission{Action: globalAdminAction, ResourceType: "dataflux", ResourceID: "*"}, true
		}
	case "pools":
		return poolPermission(r.Method, parts)
	case "fs":
		if r.Method == http.MethodGet && len(parts) == 3 && (parts[2] == "list-dirs" || parts[2] == "list-files" || parts[2] == "stat") {
			return requestPermission{Action: "dataflux_remote:Browse", ResourceType: "dataflux_remote", ResourceID: "*", AuthenticatedRead: true}, true
		}
	case "insight":
		if len(parts) == 5 && parts[2] == "manifests" && parts[4] == "cancel" && r.Method == http.MethodPost {
			return requestPermission{Action: "dataflux_insight:Execute", ResourceType: "dataflux_insight", ResourceID: parts[3]}, true
		}
		if len(parts) == 3 && parts[2] == "tasks" && r.Method == http.MethodGet {
			return requestPermission{Action: "dataflux_insight:List", ResourceType: "dataflux_insight", ResourceID: "*"}, true
		}
		if len(parts) == 4 && parts[2] == "tasks" && parts[3] != "" && r.Method == http.MethodGet {
			return requestPermission{Action: "dataflux_insight:Read", ResourceType: "dataflux_insight", ResourceID: parts[3]}, true
		}
		// GET /api/insight/tasks/{id}/selection pages the pasted candidate list.
		if len(parts) == 5 && parts[2] == "tasks" && parts[3] != "" && parts[4] == "selection" && r.Method == http.MethodGet {
			return requestPermission{Action: "dataflux_insight:Read", ResourceType: "dataflux_insight", ResourceID: parts[3]}, true
		}
		if len(parts) == 3 && parts[2] == "manifests" {
			action := map[string]string{http.MethodGet: "dataflux_insight:List", http.MethodPost: "dataflux_insight:Create"}[r.Method]
			if action != "" {
				return requestPermission{Action: action, ResourceType: "dataflux_insight", ResourceID: "*"}, true
			}
		}
		// GET /api/insight/manifests/{id}/attrs-file downloads the archived
		// attribute TSV, so it needs Read on that manifest.
		// Both archived artifacts of an export have the same read rule.
		if len(parts) == 5 && parts[2] == "manifests" && parts[3] != "" &&
			(parts[4] == "attrs-file" || parts[4] == "issues-file") && r.Method == http.MethodGet {
			return requestPermission{Action: "dataflux_insight:Read", ResourceType: "dataflux_insight", ResourceID: parts[3]}, true
		}
		if len(parts) == 4 && parts[2] == "manifests" && parts[3] != "" && r.Method == http.MethodGet {
			return requestPermission{Action: "dataflux_insight:Read", ResourceType: "dataflux_insight", ResourceID: parts[3]}, true
		}
		if len(parts) == 4 && parts[2] == "manifests" && parts[3] != "" && r.Method == http.MethodDelete {
			return requestPermission{Action: "dataflux_insight:Delete", ResourceType: "dataflux_insight", ResourceID: parts[3]}, true
		}
	case "admin":
		if r.Method == http.MethodGet && len(parts) >= 3 && parts[2] == "monitoring" && (len(parts) == 3 || (len(parts) == 4 && parts[3] == "window") || (len(parts) == 5 && parts[3] == "server" && slices.Contains([]string{"history", "availability", "http", "routes", "options"}, parts[4])) || (len(parts) == 6 && parts[3] == "workers" && parts[4] != "" && (parts[5] == "history" || parts[5] == "interfaces"))) {
			return requestPermission{Action: globalAdminAction, ResourceType: "dataflux", ResourceID: "*"}, true
		}
		if len(parts) == 3 && parts[2] == "log-level" && (r.Method == http.MethodGet || r.Method == http.MethodPut) {
			return requestPermission{Action: globalAdminAction, ResourceType: "dataflux", ResourceID: "*"}, true
		}
		// /api/admin/diff-manifests* are admin-only diagnostic endpoints. The
		// handlers additionally enforce requireAdmin; the mapping must still
		// exist or the Guard rejects admins before the handler runs.
		if len(parts) >= 3 && parts[2] == "diff-manifests" {
			switch r.Method {
			case http.MethodGet, http.MethodPost:
				return requestPermission{Action: globalAdminAction, ResourceType: "dataflux", ResourceID: "*"}, true
			}
		}
	case "events":
		if r.Method == http.MethodGet && len(parts) == 2 {
			return requestPermission{Action: "dataflux_event:Read", ResourceType: "dataflux_event", ResourceID: "stream"}, true
		}
	}
	return requestPermission{}, false
}

func taskPermission(r *http.Request, parts []string) (requestPermission, bool) {
	taskType := r.URL.Query().Get("task_type")
	if len(parts) == 2 || (r.Method == http.MethodGet && listSubroute(parts[2:])) {
		switch r.Method {
		case http.MethodPost:
			switch taskType {
			case "insight":
				return requestPermission{Action: "dataflux_insight:Create", ResourceType: "dataflux_insight", ResourceID: "*"}, true
			case "landing":
				return requestPermission{Action: "dataflux_landing:Create", ResourceType: "dataflux_landing", ResourceID: "*"}, true
			case "warmup":
				return requestPermission{Action: "dataflux_warmup:Create", ResourceType: "dataflux_warmup", ResourceID: "*"}, true
			}
			return requestPermission{Action: "dataflux_task:Create", ResourceType: "dataflux_task", ResourceID: "*"}, true
		case http.MethodGet:
			switch taskType {
			case "insight":
				return requestPermission{Action: "dataflux_insight:List", ResourceType: "dataflux_insight", ResourceID: "*"}, true
			case "landing":
				return requestPermission{Action: "dataflux_landing:List", ResourceType: "dataflux_landing", ResourceID: "*"}, true
			case "warmup":
				return requestPermission{Action: "dataflux_warmup:List", ResourceType: "dataflux_warmup", ResourceID: "*"}, true
			}
			return requestPermission{Action: "dataflux_task:List", ResourceType: "dataflux_task", ResourceID: "*"}, true
		}
	}
	// Create endpoints are split by task type in the path:
	// POST /api/tasks/{sync,landing,warmup,insight}. These are keyword routes,
	// not task IDs, so they map to per-type Create permissions.
	if len(parts) == 3 && r.Method == http.MethodPost {
		switch parts[2] {
		case "sync":
			return requestPermission{Action: "dataflux_task:Create", ResourceType: "dataflux_task", ResourceID: "*"}, true
		case "insight":
			return requestPermission{Action: "dataflux_insight:Create", ResourceType: "dataflux_insight", ResourceID: "*"}, true
		case "landing":
			return requestPermission{Action: "dataflux_landing:Create", ResourceType: "dataflux_landing", ResourceID: "*"}, true
		case "warmup":
			return requestPermission{Action: "dataflux_warmup:Create", ResourceType: "dataflux_warmup", ResourceID: "*"}, true
		}
	}
	if len(parts) < 3 || parts[2] == "" {
		return requestPermission{}, false
	}
	resourceID := parts[2]
	if len(parts) == 3 {
		action := map[string]string{
			http.MethodGet:    "dataflux_task:Read",
			http.MethodPatch:  "dataflux_task:Update",
			http.MethodDelete: "dataflux_task:Delete",
		}[r.Method]
		if action != "" {
			return requestPermission{Action: action, ResourceType: "dataflux_task", ResourceID: resourceID}, true
		}
	}
	if len(parts) == 4 {
		switch parts[3] {
		case "visibility":
			if r.Method == http.MethodPut {
				return requestPermission{Action: "dataflux_task:Update", ResourceType: "dataflux_task", ResourceID: resourceID}, true
			}
		case "scan", "stop":
			if r.Method == http.MethodPost {
				return requestPermission{Action: "dataflux_task:Execute", ResourceType: "dataflux_task", ResourceID: resourceID}, true
			}
		case "retry-failed-shards":
			// A bulk retry is a task-level operation, so it is authorized on the
			// task resource like scan/stop rather than on the shard collection:
			// a role granted Execute for a specific task can run it, and the
			// handler still enforces ownership.
			if r.Method == http.MethodPost {
				return requestPermission{Action: "dataflux_task:Execute", ResourceType: "dataflux_task", ResourceID: resourceID}, true
			}
		case "share":
			if r.Method == http.MethodPost {
				return requestPermission{Action: "dataflux_task:Update", ResourceType: "dataflux_task", ResourceID: resourceID}, true
			}
		case "paths-file":
			if r.Method == http.MethodPost {
				return requestPermission{Action: "dataflux_task:Update", ResourceType: "dataflux_task", ResourceID: resourceID}, true
			}
		case "shards", "errors", "filter-paths", "runs", "monitoring", "manifest-file":
			if r.Method == http.MethodGet {
				return requestPermission{Action: "dataflux_task:Read", ResourceType: "dataflux_task", ResourceID: resourceID}, true
			}
		}
	}
	if len(parts) == 5 && parts[3] == "insight" && r.Method == http.MethodGet {
		switch parts[4] {
		case "history", "export.csv":
			return requestPermission{Action: "dataflux_insight:Read", ResourceType: "dataflux_insight", ResourceID: resourceID}, true
		}
	}
	return requestPermission{}, false
}

func shardPermission(method string, parts []string) (requestPermission, bool) {
	if len(parts) == 3 && parts[2] != "" && method == http.MethodGet {
		return requestPermission{Action: "dataflux_shard:Read", ResourceType: "dataflux_shard", ResourceID: parts[2]}, true
	}
	if len(parts) == 3 && parts[2] == "progress" && method == http.MethodPost {
		return requestPermission{Action: "dataflux_shard:Read", ResourceType: "dataflux_shard", ResourceID: "*"}, true
	}
	if len(parts) != 4 || parts[2] == "" {
		return requestPermission{}, false
	}
	switch parts[3] {
	case "logs":
		if method == http.MethodGet {
			return requestPermission{Action: "dataflux_shard:Read", ResourceType: "dataflux_shard", ResourceID: parts[2]}, true
		}
	case "progress":
		if method == http.MethodGet {
			return requestPermission{Action: "dataflux_shard:Read", ResourceType: "dataflux_shard", ResourceID: parts[2]}, true
		}
	case "retry":
		if method == http.MethodPost {
			return requestPermission{Action: "dataflux_shard:Retry", ResourceType: "dataflux_shard", ResourceID: parts[2]}, true
		}
	case "resolve-rcd-assignment":
		if method == http.MethodPost {
			return requestPermission{Action: globalAdminAction, ResourceType: "dataflux", ResourceID: "*"}, true
		}
	}
	return requestPermission{}, false
}

func workerPermission(method string, parts []string) (requestPermission, bool) {
	p := requestPermission{ResourceType: "dataflux_worker", ResourceID: "*"}
	if len(parts) == 2 {
		if method == http.MethodGet {
			p.Action = "dataflux_worker:Read"
			p.AuthenticatedRead = true
			return p, true
		}
		return requestPermission{}, false
	}
	if len(parts) < 3 || parts[2] == "" {
		return requestPermission{}, false
	}
	if len(parts) == 3 && parts[2] == "upgrade" && method == http.MethodPost {
		return requestPermission{Action: globalAdminAction, ResourceType: "dataflux", ResourceID: "*"}, true
	}
	p.ResourceID = parts[2]
	if len(parts) == 3 && method == http.MethodGet {
		p.Action = "dataflux_worker:Read"
		p.AuthenticatedRead = true
		return p, true
	}
	if len(parts) == 3 && method == http.MethodDelete {
		p.Action = "dataflux_worker:Delete"
		p.AdminBridge = true
		return p, true
	}
	if len(parts) == 4 && parts[3] == "upgrade" && (method == http.MethodGet || method == http.MethodPost) {
		return requestPermission{Action: globalAdminAction, ResourceType: "dataflux", ResourceID: "*"}, true
	}
	if len(parts) == 4 && parts[3] == "scheduling" && method == http.MethodPost {
		p.Action = "dataflux_worker:Update"
		p.AdminBridge = true
		return p, true
	}
	if len(parts) == 4 && parts[3] == "resources" && method == http.MethodGet {
		p.Action = "dataflux_worker:Read"
		p.AuthenticatedRead = true
		return p, true
	}
	return requestPermission{}, false
}

func remotePermission(method string, parts []string) (requestPermission, bool) {
	p := requestPermission{ResourceType: "dataflux_remote", ResourceID: "*"}
	if len(parts) == 2 {
		if method == http.MethodGet {
			p.Action = "dataflux_remote:Read"
			p.AuthenticatedRead = true
			return p, true
		}
		if method == http.MethodPost {
			p.Action = "dataflux_remote:Create"
			p.AdminBridge = true
			return p, true
		}
	}
	// POST /api/remotes/confirm is an action endpoint (verify an SFTP key_file),
	// not an operation on a remote ID. It mirrors Create's admin requirement.
	if len(parts) == 3 && parts[2] == "confirm" && method == http.MethodPost {
		p.Action = "dataflux_remote:Create"
		p.AdminBridge = true
		return p, true
	}
	if len(parts) == 3 && parts[2] != "" {
		p.ResourceID = parts[2]
		if method == http.MethodGet {
			p.Action = "dataflux_remote:Read"
			p.AuthenticatedRead = true
			return p, true
		}
		if method == http.MethodPut {
			p.Action = "dataflux_remote:Update"
			p.AdminBridge = true
			return p, true
		}
		if method == http.MethodDelete {
			p.Action = "dataflux_remote:Delete"
			p.AdminBridge = true
			return p, true
		}
	}
	return requestPermission{}, false
}

func poolPermission(method string, parts []string) (requestPermission, bool) {
	admin := requestPermission{Action: globalAdminAction, ResourceType: "dataflux", ResourceID: "*"}
	switch {
	case len(parts) == 2 && (method == http.MethodGet || method == http.MethodPost):
		return admin, true
	case len(parts) == 3 && parts[2] != "" && (method == http.MethodGet || method == http.MethodPut || method == http.MethodDelete):
		return admin, true
	case len(parts) == 4 && parts[2] != "" && (parts[3] == "members" || parts[3] == "workers") && method == http.MethodPut:
		return admin, true
	}
	return requestPermission{}, false
}

func regionPermission(method string, parts []string) (requestPermission, bool) {
	if len(parts) == 2 {
		if method == http.MethodGet {
			return requestPermission{Action: "dataflux_remote:Read", ResourceType: "dataflux_remote", ResourceID: "*", AuthenticatedRead: true}, true
		}
		if method == http.MethodPost {
			return requestPermission{Action: globalAdminAction, ResourceType: "dataflux", ResourceID: "*"}, true
		}
	}
	if len(parts) == 3 && parts[2] != "" && (method == http.MethodPut || method == http.MethodDelete) {
		return requestPermission{Action: globalAdminAction, ResourceType: "dataflux", ResourceID: "*"}, true
	}
	if len(parts) == 4 && parts[2] != "" && parts[3] == "landing-target" && (method == http.MethodPut || method == http.MethodDelete) {
		return requestPermission{Action: globalAdminAction, ResourceType: "dataflux", ResourceID: "*"}, true
	}
	return requestPermission{}, false
}
