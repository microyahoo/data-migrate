package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestInsightTaskViewsCombineCapacityAndManifestWorkflows(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	now := time.Now().UTC()
	if err := st.CreateTask(&model.Task{ID: "capacity-1", Name: "capacity", TaskType: model.TaskTypeInsight, Owner: "alice", SourceFS: "local:/data", Status: model.TaskStatusCompleted, CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateDiffManifestTask(&model.DiffManifestTask{ID: "diff-1", Name: "export", Owner: "alice", SourceFS: "s3:bucket/data", ManifestFS: "s3:bucket/artifacts", ListType: model.DiffManifestListTypeAll, Status: model.DiffManifestSorting, SourceStatus: model.DiffManifestSideCompleted, CreatedAt: now.Add(time.Second), UpdatedAt: now.Add(time.Second)}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateDiffManifestTask(&model.DiffManifestTask{ID: "internal-1", Name: "internal precheck: sync", Owner: "alice", SourceFS: "s3:bucket/data", DestinationFS: "s3:bucket/dst", ManifestFS: "s3:bucket/artifacts", ListType: model.DiffManifestListTypeAll, Status: model.DiffManifestCompleted, CreatedAt: now.Add(2 * time.Second)}); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/insight/tasks?scope=export", nil)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice", IsAdmin: true}))
	rec := httptest.NewRecorder()
	server.handleListInsightTasks(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var response insightListResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if len(response.Items) != 1 || response.Items[0].InsightKind != "export" || response.Items[0].InsightStage != "sorting" {
		t.Fatalf("items=%+v", response.Items)
	}
	// Facets are computed over the whole visible set (capacity + export), before
	// the scope filter narrows the page.
	if response.Total != 1 {
		t.Fatalf("total=%d (want 1 after scope=export)", response.Total)
	}
	if response.Facets.All != 2 {
		t.Fatalf("facets.all=%d (want 2: capacity + export)", response.Facets.All)
	}
	if response.Facets.Scope["capacity"] != 1 || response.Facets.Scope["export"] != 1 {
		t.Fatalf("facets.scope=%+v", response.Facets.Scope)
	}

	getReq := httptest.NewRequest(http.MethodGet, "/api/insight/tasks/diff-1", nil)
	getReq.SetPathValue("id", "diff-1")
	getReq = getReq.WithContext(auth.WithUser(getReq.Context(), &auth.User{Username: "alice", IsAdmin: true}))
	getRec := httptest.NewRecorder()
	server.handleGetInsightTask(getRec, getReq)
	if getRec.Code != http.StatusOK {
		t.Fatalf("get status=%d body=%s", getRec.Code, getRec.Body.String())
	}
}

func listInsight(t *testing.T, server *Server, query string) insightListResponse {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/insight/tasks"+query, nil)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice", IsAdmin: true}))
	rec := httptest.NewRecorder()
	server.handleListInsightTasks(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var response insightListResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	return response
}

func TestInsightListReturnsCountsWithoutShareToken(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateTask(&model.Task{ID: "capacity", TaskType: model.TaskTypeInsight, ShareToken: "private"}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	routes := srv.Routes()
	get := func(path string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, r.WithContext(auth.WithUser(r.Context(), &auth.User{IsAdmin: true})))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", path, rec.Code, rec.Body)
		}
		return rec
	}
	page := get("/api/insight/tasks")
	var response insightListResponse
	if err := json.Unmarshal(page.Body.Bytes(), &response); err != nil || response.Total != 1 || response.Facets.All != 1 || strings.Contains(page.Body.String(), "private") {
		t.Fatalf("unexpected insight list: %s", page.Body)
	}
}

func TestInsightListPaginates(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	now := time.Now().UTC()
	// 25 capacity tasks; CreatedAt descending ordering comes from
	// the mixed list, newest first.
	for i := 0; i < 25; i++ {
		id := "cap-" + strconv.Itoa(i)
		if err := st.CreateTask(&model.Task{ID: id, Name: id, TaskType: model.TaskTypeInsight, Owner: "alice", SourceFS: "local:/data", Status: model.TaskStatusCompleted, CreatedAt: now.Add(time.Duration(i) * time.Second)}); err != nil {
			t.Fatal(err)
		}
	}

	first := listInsight(t, server, "?page=1&size=10")
	if first.Total != 25 || first.Page != 1 || first.Size != 10 || len(first.Items) != 10 {
		t.Fatalf("page 1: total=%d page=%d size=%d items=%d", first.Total, first.Page, first.Size, len(first.Items))
	}
	// Newest first: cap-24 leads page 1.
	if first.Items[0].ID != "cap-24" {
		t.Fatalf("page 1 first item=%s (want cap-24)", first.Items[0].ID)
	}

	third := listInsight(t, server, "?page=3&size=10&owner=alice&include_status_counts=true")
	if third.Total != 25 || len(third.Items) != 5 || third.StatusCounts == nil || (*third.StatusCounts)["completed"] != 25 || third.StatusTotal == nil || *third.StatusTotal != 25 {
		t.Fatalf("page 3: total=%d items=%d (want 25/5)", third.Total, len(third.Items))
	}

	// Out-of-range page yields an empty slice but preserves the total.
	beyond := listInsight(t, server, "?page=99&size=10")
	if beyond.Total != 25 || len(beyond.Items) != 0 {
		t.Fatalf("page 99: total=%d items=%d (want 25/0)", beyond.Total, len(beyond.Items))
	}
	maxInt := int(^uint(0) >> 1)
	for _, page := range []int{maxInt/100 + 1, maxInt/10 + 1, maxInt} {
		for _, suffix := range []string{"", "&q=missing"} {
			response := listInsight(t, server, "?page="+strconv.Itoa(page)+"&size=100"+suffix)
			expected := 25
			if suffix != "" {
				expected = 0
			}
			if response.Total != expected || response.Page != page || response.Size != 100 || response.Items == nil || len(response.Items) != 0 {
				t.Fatalf("large page=%d response=%+v", page, response)
			}
		}
	}
}

func TestInsightListScanningBucket(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	now := time.Now().UTC()
	// Capacity task still scanning: running with no shards planned.
	if err := st.CreateTask(&model.Task{ID: "cap-scan", Name: "cap-scan", TaskType: model.TaskTypeInsight, Owner: "alice", SourceFS: "local:/data", Status: model.TaskStatusRunning, ShardsTotal: 0, CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	// Capacity task genuinely running: shards in flight.
	if err := st.CreateTask(&model.Task{ID: "cap-run", Name: "cap-run", TaskType: model.TaskTypeInsight, Owner: "alice", SourceFS: "local:/data", Status: model.TaskStatusRunning, ShardsTotal: 10, ShardsRunning: 2, CreatedAt: now.Add(time.Second)}); err != nil {
		t.Fatal(err)
	}
	for index := 0; index < 10; index++ {
		status := model.ShardStatusPending
		if index < 2 {
			status = model.ShardStatusRunning
		}
		if err := st.CreateShard(&model.Shard{ID: "cap-run-" + strconv.Itoa(index), TaskID: "cap-run", Status: status}); err != nil {
			t.Fatal(err)
		}
	}
	// Manifest task in the listing stage counts as scanning.
	if err := st.CreateDiffManifestTask(&model.DiffManifestTask{ID: "diff-listing", Name: "export-listing", Owner: "alice", SourceFS: "s3:bucket/data", ManifestFS: "s3:bucket/artifacts", ListType: model.DiffManifestListTypeAll, Status: model.DiffManifestListing, CreatedAt: now.Add(2 * time.Second)}); err != nil {
		t.Fatal(err)
	}

	all := listInsight(t, server, "")
	if all.Facets.Status["scanning"] != 2 {
		t.Fatalf("facets.status.scanning=%d (want 2: capacity scan + manifest listing)", all.Facets.Status["scanning"])
	}
	if all.Facets.Status["running"] != 1 {
		t.Fatalf("facets.status.running=%d (want 1: cap-run only)", all.Facets.Status["running"])
	}

	scanning := listInsight(t, server, "?status=scanning")
	if scanning.Total != 2 {
		t.Fatalf("status=scanning total=%d (want 2)", scanning.Total)
	}
	for _, v := range scanning.Items {
		if v.ID == "cap-run" {
			t.Fatalf("cap-run must not match the scanning bucket")
		}
	}
	if err := st.CreateTask(&model.Task{ID: "cap-queued", TaskType: model.TaskTypeInsight, Owner: "alice", Status: model.TaskStatusRunning}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(&model.Shard{ID: "queued-shard", TaskID: "cap-queued", Status: model.ShardStatusPending}); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		query  string
		phases []string
	}{
		{"?status=running", []string{"running"}},
		{"?status=waiting", []string{"waiting"}},
		{"?status=scanning", []string{"scanning"}},
		{"?status=running&status=waiting", []string{"running", "waiting"}},
		{"?status=running&status=scanning", []string{"running", "scanning"}},
	} {
		response := listInsight(t, server, test.query)
		expected := 0
		for _, phase := range test.phases {
			expected += response.Facets.Status[phase]
		}
		if response.Total != expected || len(response.Items) != expected {
			t.Fatalf("query=%s response=%+v", test.query, response)
		}
	}
}

func TestInsightListStatusCountsHTTPContract(t *testing.T) {
	st := store.NewMemory()
	now := time.Date(2026, 12, 24, 1, 0, 0, 0, time.UTC)
	for _, task := range []*model.Task{
		{ID: "cap-done", Owner: "alice", TaskType: model.TaskTypeInsight, Status: model.TaskStatusCompleted, CreatedAt: now, UpdatedAt: now},
		{ID: "cap-other", Owner: "bob", TaskType: model.TaskTypeInsight, Status: model.TaskStatusCompleted, CreatedAt: now, UpdatedAt: now},
		{ID: "cap-scan", Owner: "alice", TaskType: model.TaskTypeInsight, Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now},
	} {
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
	}
	for _, task := range []*model.DiffManifestTask{
		{ID: "exp-done", Owner: "alice", Status: model.DiffManifestCompleted, ListType: model.DiffManifestListTypeAll, CreatedAt: now, UpdatedAt: now},
		{ID: "diff-failed", Owner: "alice", Status: model.DiffManifestFailed, ListType: model.DiffManifestListTypeAll, DestinationFS: "dst:/out", CreatedAt: now, UpdatedAt: now},
		{ID: "exp-canceled", Owner: "alice", Status: model.DiffManifestCanceled, ListType: model.DiffManifestListTypeAll, CreatedAt: now, UpdatedAt: now},
	} {
		if err := st.CreateDiffManifestTask(task); err != nil {
			t.Fatal(err)
		}
	}
	server := &Server{Store: st}
	get := func(query string, user *auth.User) map[string]any {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/insight/tasks?"+query, nil)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rec := httptest.NewRecorder()
		server.handleListInsightTasks(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s: %d %s", query, rec.Code, rec.Body.String())
		}
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		return body
	}
	admin := &auth.User{Username: "root", IsAdmin: true}
	alice := &auth.User{Username: "alice"}
	// Neither field is emitted unless requested.
	if body := get("status=completed", admin); body["status_total"] != nil || body["status_counts"] != nil {
		t.Fatalf("status stats leaked without include_status_counts=true: %v", body)
	}
	// Status filters only total/items; the tabs still sum up the whole range.
	body := get("status=completed&include_status_counts=true", admin)
	if body["total"].(float64) != 3 || body["status_total"].(float64) != 6 {
		t.Fatalf("completed total=%v status_total=%v", body["total"], body["status_total"])
	}
	counts := body["status_counts"].(map[string]any)
	if counts["completed"].(float64) != 3 || counts["failed"].(float64) != 2 || counts["scanning"].(float64) != 1 {
		t.Fatalf("completed status_counts=%v", counts)
	}
	// Scope narrows the range, as do search and owner. failed still includes
	// canceled; a canceled task is never presented as a separate tab count.
	body = get("status=failed&scope=capacity&include_status_counts=true", admin)
	if body["total"].(float64) != 0 || body["status_total"].(float64) != 3 {
		t.Fatalf("capacity total=%v status_total=%v", body["total"], body["status_total"])
	}
	counts = body["status_counts"].(map[string]any)
	if counts["completed"].(float64) != 2 || counts["scanning"].(float64) != 1 || counts["failed"] != nil {
		t.Fatalf("capacity status_counts=%v", counts)
	}
	body = get("status=failed&include_status_counts=true", alice)
	if body["total"].(float64) != 2 || body["status_total"].(float64) != 5 {
		t.Fatalf("alice total=%v status_total=%v", body["total"], body["status_total"])
	}
	counts = body["status_counts"].(map[string]any)
	if counts["completed"].(float64) != 2 || counts["scanning"].(float64) != 1 || counts["failed"].(float64) != 2 {
		t.Fatalf("alice status_counts=%v", counts)
	}
	// Zero range total must remain present when requested.
	body = get("status=completed&q=missing&include_status_counts=true", admin)
	if value, ok := body["status_total"]; !ok || value.(float64) != 0 {
		t.Fatalf("zero status_total missing: %v", body)
	}
}

// A sync task with diff_precheck produces a child diff-manifest record that the
// parent's detail page links to. The list hides those records - they are
// implementation details, not insights the user created - but reading one by id
// must work for the parent's owner, otherwise following the link answers 404 for
// the very person who started the task.
func TestDiffPrecheckChildReadableByParentOwner(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	now := time.Now().UTC()

	// One sync task per owner, each with the precheck record it produced.
	for _, owner := range []string{"alice", "bob"} {
		parentID := "task-" + owner
		if err := st.CreateTask(&model.Task{
			ID: parentID, Name: "precheck-" + owner, Owner: owner,
			DiffPrecheck: true, Status: model.TaskStatusCompleted, CreatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.CreateDiffManifestTask(&model.DiffManifestTask{
			ID: "diff-" + owner, Name: "internal precheck: precheck-" + owner, Owner: owner,
			ParentTaskID: parentID, SourceFS: "s3:bucket/data", DestinationFS: "s3:bucket/dst",
			ManifestFS: "s3:bucket/artifacts", ListType: model.DiffManifestListTypeAll,
			Status: model.DiffManifestCompleted, CreatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
	}

	get := func(id string, user *auth.User) int {
		req := httptest.NewRequest(http.MethodGet, "/api/insight/tasks/"+id, nil)
		req.SetPathValue("id", id)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rec := httptest.NewRecorder()
		server.handleGetInsightTask(rec, req)
		return rec.Code
	}

	cases := []struct {
		name string
		id   string
		user *auth.User
		want int
	}{
		{"parent owner reads own child", "diff-alice", &auth.User{Username: "alice"}, http.StatusOK},
		{"other user is refused", "diff-alice", &auth.User{Username: "bob"}, http.StatusNotFound},
		{"admin reads any child", "diff-alice", &auth.User{Username: "root", IsAdmin: true}, http.StatusOK},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := get(c.id, c.user); got != c.want {
				t.Fatalf("status=%d, want %d", got, c.want)
			}
		})
	}

	// The list must keep hiding the children: widening the read must not turn
	// them into entries in 数据洞察.
	response := listInsight(t, server, "?scope=export")
	for _, item := range response.Items {
		if strings.HasPrefix(item.ID, "diff-") {
			t.Fatalf("internal precheck record %s leaked into the insight list", item.ID)
		}
	}
}

// A finished task reports its row count even when no progress sample was ever
// recorded -- an Agent that predates the counters, or a row whose counters were
// lost. Showing "no data" on a task that exported everything is the wrong
// answer, and attrs_lines already knows the number.
func TestManifestViewReportsRowsDoneForCompletedTask(t *testing.T) {
	completed := &model.DiffManifestTask{
		ID: "diff_done", Name: "done", Status: model.DiffManifestCompleted,
		ListType: model.DiffManifestListTypeAll, SourceLines: 10, AttrsLines: 10,
		ExportAttrs: []string{"Path"},
	}
	if got := manifestInsightView(completed).AttrsRowsDone; got != 10 {
		t.Fatalf("attrs_rows_done = %d, want attrs_lines (10)", got)
	}

	// Still running: the live counter is the only truth, and zero means "no
	// sample yet", not "everything is done".
	running := &model.DiffManifestTask{
		ID: "diff_run", Name: "run", Status: model.DiffManifestAttributing,
		ListType: model.DiffManifestListTypeAll, SourceLines: 10,
		ExportAttrs: []string{"Path"},
	}
	if got := manifestInsightView(running).AttrsRowsDone; got != 0 {
		t.Fatalf("attrs_rows_done = %d for a running task with no sample, want 0", got)
	}
}

// A capacity insight task must open for its owner: the list returns it by owner,
// so gating the detail on IsAdmin turned every row into a dead link once the page
// was opened to ordinary users.
func TestInsightTaskDetailOpensCapacityForItsOwner(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task_cap", Name: "capacity", TaskType: model.TaskTypeInsight, Owner: "alice", Status: model.TaskStatusRunning}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	s := &Server{Store: st}
	for _, test := range []struct {
		user *auth.User
		want int
	}{
		{user: &auth.User{Username: "alice"}, want: http.StatusOK},
		{user: &auth.User{Username: "bob"}, want: http.StatusNotFound},
		{user: &auth.User{Username: "admin", IsAdmin: true}, want: http.StatusOK},
	} {
		req := httptest.NewRequest(http.MethodGet, "/api/insight/tasks/task_cap", nil)
		req.SetPathValue("id", "task_cap")
		req = req.WithContext(auth.WithUser(req.Context(), test.user))
		rec := httptest.NewRecorder()
		s.handleGetInsightTask(rec, req)
		if rec.Code != test.want {
			t.Fatalf("user=%s status=%d want=%d", test.user.Username, rec.Code, test.want)
		}
	}
}

// The manage rule must not inherit the public branch: a stranger may read a public
// manifest, but cancelling or deleting it is the owner's (or admin's) decision.
func TestManifestManageDoesNotInheritPublicVisibility(t *testing.T) {
	s := &Server{Store: store.NewMemory()}
	task := &model.DiffManifestTask{ID: "diff_pub", Owner: "alice", IsPublic: true, Status: model.DiffManifestCompleted}
	stranger := &auth.User{Username: "bob"}

	read, err := s.canReadDiffManifest(context.Background(), stranger, task)
	if err != nil {
		t.Fatal(err)
	}
	if !read {
		t.Fatal("a public manifest must stay readable by anyone authenticated")
	}
	manage, err := s.canManageDiffManifest(context.Background(), stranger, task)
	if err != nil {
		t.Fatal(err)
	}
	if manage {
		t.Fatal("a stranger must not cancel or delete a public manifest")
	}
	owner, err := s.canManageDiffManifest(context.Background(), &auth.User{Username: "alice"}, task)
	if err != nil {
		t.Fatal(err)
	}
	if !owner {
		t.Fatal("the owner must be able to manage their own manifest")
	}
}
