package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

type summaryOnlyStore struct {
	store.Store
}

func (s summaryOnlyStore) GetTask(string) (*model.Task, bool) { panic("unexpected full task read") }
func (s summaryOnlyStore) ListTasks() []*model.Task           { panic("unexpected full list read") }
func (s summaryOnlyStore) ListTaskSummaries() []*model.Task {
	panic("unexpected unbounded task summary read")
}
func (s summaryOnlyStore) ListTaskSummariesByOwner(string) []*model.Task {
	panic("unexpected unbounded owner task summary read")
}
func (s summaryOnlyStore) ListPublicTaskSummaries() []*model.Task {
	panic("unexpected unbounded public task summary read")
}
func (s summaryOnlyStore) ListShardsByTask(string) []*model.Shard {
	panic("unexpected full shard read")
}

func (s summaryOnlyStore) ListShardsByTaskPage(string, int, int, []string, string, string) ([]*model.Shard, int, error) {
	panic("unexpected full shard page read")
}

type countingSummaryStore struct {
	store.Store
	mu    sync.Mutex
	calls int
	block chan struct{}
}

func (s *countingSummaryStore) SummarizeTasks(ctx context.Context, query store.TaskQuery) (store.TaskSummary, error) {
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
	if s.block != nil {
		<-s.block
	}
	return s.Store.SummarizeTasks(ctx, query)
}

func (s *countingSummaryStore) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func TestSummaryRefreshOnTaskEvent(t *testing.T) {
	counting := &countingSummaryStore{Store: store.NewMemory()}
	srv := NewServer(counting, scheduler.New(counting), nil, nil, nil)
	for i, event := range []string{"connected", "task_progress", "task_updated", "task_deleted", "task_visibility_changed"} {
		srv.Hub.Publish(event, nil)
		if _, err := srv.humaTaskStats(testerContext(), &struct{}{}); err != nil {
			t.Fatal(err)
		}
		if counting.count() != max(1, i) {
			t.Fatalf("%s: reads=%d", event, counting.count())
		}
	}
}

func TestTaskSummaryCacheServesRepeatedReads(t *testing.T) {
	counting := &countingSummaryStore{Store: store.NewMemory()}
	srv := NewServer(counting, scheduler.New(counting), nil, nil, nil)
	srv.taskSummaryCache.ttl = 50 * time.Millisecond
	for i := 0; i < 2; i++ {
		if _, err := srv.humaTaskStats(testerContext(), &struct{}{}); err != nil {
			t.Fatal(err)
		}
	}
	if got := counting.count(); got != 1 {
		t.Fatalf("summary calls = %d, want 1 (cached)", got)
	}
	time.Sleep(60 * time.Millisecond)
	if _, err := srv.humaTaskStats(testerContext(), &struct{}{}); err != nil {
		t.Fatal(err)
	}
	if got := counting.count(); got != 2 {
		t.Fatalf("summary calls after expiry = %d, want 2", got)
	}
}

func TestTaskSummaryCacheCoalescesConcurrentReads(t *testing.T) {
	block := make(chan struct{})
	counting := &countingSummaryStore{Store: store.NewMemory(), block: block}
	srv := NewServer(counting, scheduler.New(counting), nil, nil, nil)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := srv.humaTaskStats(testerContext(), &struct{}{}); err != nil {
				t.Errorf("task stats: %v", err)
			}
		}()
	}
	deadline := time.Now().Add(time.Second)
	for counting.count() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	close(block)
	wg.Wait()
	if got := counting.count(); got != 1 {
		t.Fatalf("summary calls = %d, want 1 (singleflight)", got)
	}
}

func TestTaskQueriesPreserveExactFileDenominators(t *testing.T) {
	for _, test := range []struct {
		name           string
		pathCount      int
		pathBytes      int
		filterType     model.FilterType
		unprefilled    bool
		wantTotalFiles int64
	}{
		{name: "small file list", pathCount: 2, filterType: model.FilterFileList, wantTotalFiles: 2},
		{name: "inline count boundary", pathCount: 100, filterType: model.FilterFileList, wantTotalFiles: 100},
		{name: "above inline count limit", pathCount: 101, filterType: model.FilterFileList, wantTotalFiles: 101},
		{name: "above inline byte limit", pathCount: 17, pathBytes: 4000, filterType: model.FilterFileList, wantTotalFiles: 17},
		{name: "unprefilled shard", pathCount: 101, filterType: model.FilterFileList, unprefilled: true},
		{name: "missing explicit file list", filterType: model.FilterFileList},
		{name: "directory list", pathCount: 101, filterType: model.FilterDirList},
	} {
		t.Run(test.name, func(t *testing.T) {
			memory := store.NewMemory()
			paths := make([]string, test.pathCount)
			for index := range paths {
				paths[index] = fmt.Sprintf("file-%d%s", index, strings.Repeat("x", test.pathBytes))
			}
			task := &model.Task{
				ID: "task-files", Owner: "alice", TaskType: model.TaskTypeSync,
				Status: model.TaskStatusRunning, FilterType: test.filterType, FilterPaths: paths,
			}
			if err := memory.CreateTask(task); err != nil {
				t.Fatal(err)
			}
			if err := memory.CreateShard(&model.Shard{
				ID: "shard-files", TaskID: task.ID, Status: model.ShardStatusRunning,
				TotalFiles: int64(max(1, test.pathCount)),
			}); err != nil {
				t.Fatal(err)
			}
			if test.unprefilled {
				if err := memory.CreateShard(&model.Shard{ID: "shard-unprefilled", TaskID: task.ID, Status: model.ShardStatusPending}); err != nil {
					t.Fatal(err)
				}
			}
			if err := memory.ReconcileTaskShardCounters(task.ID); err != nil {
				t.Fatal(err)
			}
			server := &Server{Store: summaryOnlyStore{memory}}
			ctx := auth.WithUser(context.Background(), &auth.User{Username: "alice"})
			page, err := server.humaListTasks(ctx, &ListTasksInput{})
			if err != nil {
				t.Fatal(err)
			}
			if len(page.Body.Items) != 1 || page.Body.Total != 1 {
				t.Fatalf("page=%+v, want one task", page.Body)
			}
			detail, err := server.humaGetTask(ctx, &getTaskInput{ID: task.ID})
			if err != nil {
				t.Fatal(err)
			}
			for _, view := range []struct {
				name  string
				task  *model.Task
				count int
			}{
				{"page", page.Body.Items[0].Task, page.Body.Items[0].FilterPathsCount},
				{"detail", detail.Body.Task, detail.Body.FilterPathsCount},
			} {
				if view.task.TotalFiles != test.wantTotalFiles {
					t.Errorf("%s total_files=%d, want %d", view.name, view.task.TotalFiles, test.wantTotalFiles)
				}
				if view.count != test.pathCount {
					t.Errorf("%s filter_paths_count=%d, want %d", view.name, view.count, test.pathCount)
				}
				if view.name != "detail" || test.pathCount > 100 || test.pathBytes > 0 {
					if len(view.task.FilterPaths) != 0 {
						t.Errorf("%s unexpectedly returned %d inline paths", view.name, len(view.task.FilterPaths))
					}
				}
			}
		})
	}
}

func TestTaskPageAndDetailUseBoundedQueries(t *testing.T) {
	memory := store.NewMemory()
	now := time.Now().UTC()
	for _, task := range []*model.Task{
		{ID: "a", Owner: "alice", Status: model.TaskStatusCompleted, FilterPaths: make([]string, 1000)},
		{ID: "b", Owner: "bob", IsPublic: true, Status: model.TaskStatusRunning},
		{ID: "c", Owner: "bob", IsPublic: false},
		{ID: "d", Owner: "alice", TaskType: model.TaskTypeInsight, IsPublic: true},
	} {
		task.CreatedAt, task.UpdatedAt = now, now
		if err := memory.CreateTask(task); err != nil {
			t.Fatal(err)
		}
	}
	counting := &countingSummaryStore{Store: summaryOnlyStore{memory}}
	server := NewServer(counting, scheduler.New(memory), nil, nil, nil)
	request := func(path string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req = req.WithContext(auth.WithUser(context.Background(), &auth.User{Username: "alice"}))
		recorder := httptest.NewRecorder()
		server.Routes().ServeHTTP(recorder, req)
		return recorder
	}
	response := request("/api/tasks/list/page?page=2&size=1&q=absent")
	var pageOnly listTaskPageResponse
	if err := json.Unmarshal(response.Body.Bytes(), &pageOnly); err != nil || response.Code != http.StatusOK ||
		pageOnly.Items == nil || pageOnly.StatusCounts != nil || pageOnly.StatusTotal != nil || strings.Contains(response.Body.String(), `"status_total"`) || strings.Contains(response.Body.String(), `"facets"`) || counting.count() != 0 {
		t.Fatalf("page-only status=%d body=%s summary calls=%d", response.Code, response.Body, counting.count())
	}
	response = request("/api/tasks/list/page?task_type=sync&mine=true&include_status_counts=true&size=1&page=2")
	if err := json.Unmarshal(response.Body.Bytes(), &pageOnly); err != nil || pageOnly.Total != 1 || len(pageOnly.Items) != 0 || pageOnly.StatusCounts == nil || (*pageOnly.StatusCounts)["completed"] != 1 || pageOnly.StatusTotal == nil || *pageOnly.StatusTotal != 1 {
		t.Fatalf("filtered counts response: %s", response.Body)
	}
	response = request("/api/tasks/list/facets?task_type=sync")
	var facets taskListFacets
	if err := json.Unmarshal(response.Body.Bytes(), &facets); err != nil || response.Code != http.StatusOK ||
		facets.All != 2 || counting.count() != 1 {
		t.Fatalf("facets status=%d body=%s summary calls=%d", response.Code, response.Body, counting.count())
	}
	response = request("/api/tasks/list/facets?task_type=sync&owner=bob&page=2&size=1")
	var scoped taskListFacets
	if err := json.Unmarshal(response.Body.Bytes(), &scoped); err != nil || scoped.All != 1 || len(scoped.Owners) != 1 || scoped.Owners[0].Value != "bob" || scoped.Owners[0].Count != 1 {
		t.Fatalf("filtered facets must respect visibility but ignore pagination: %s", response.Body)
	}
	response = request("/api/tasks?size=1&status=completed&status=running")
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	var page listTasksResponse
	if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if page.Total != 2 || len(page.Items) != 1 || page.Items[0].ID != "b" || !page.Items[0].ReadOnly {
		t.Fatalf("page=%+v", page)
	}
	response = request("/api/tasks/a")
	if response.Code != http.StatusOK {
		t.Fatalf("detail status=%d body=%s", response.Code, response.Body.String())
	}
	var detail taskDetailView
	if err := json.Unmarshal(response.Body.Bytes(), &detail); err != nil {
		t.Fatal(err)
	}
	if detail.FilterPathsCount != 1000 || len(detail.FilterPaths) != 0 {
		t.Fatalf("detail=%+v", detail)
	}
	for _, path := range []string{"/api/tasks/b", "/api/tasks/a/shards", "/api/tasks/a/filter-paths?size=1"} {
		if response := request(path); response.Code != http.StatusOK {
			t.Fatalf("path=%s status=%d body=%s", path, response.Code, response.Body.String())
		}
	}
	response = request("/api/tasks/stats")
	var summary taskStatsResponse
	if response.Code != http.StatusOK {
		t.Fatalf("summary status=%d body=%s", response.Code, response.Body.String())
	}
	if err := json.Unmarshal(response.Body.Bytes(), &summary); err != nil {
		t.Fatal(err)
	}
	if summary.Total != 2 || summary.Active != 1 {
		t.Fatalf("summary=%+v", summary)
	}
}

func TestTaskPageUsesStableAndLegacyOwnerKeys(t *testing.T) {
	st := store.NewMemory()
	for _, task := range []*model.Task{
		{ID: "stable", Owner: "iam:subject"},
		{ID: "legacy", Owner: "alice"},
		{ID: "private", Owner: "other"},
		{ID: "public", Owner: "other", IsPublic: true},
	} {
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
	}
	server := &Server{Store: st}
	ctx := auth.WithUser(context.Background(), &auth.User{Provider: "iam", Subject: "subject", Username: "alice"})
	response, err := server.humaListTasks(ctx, &ListTasksInput{Mine: true})
	if err != nil || response.Body.Total != 2 {
		t.Fatalf("response=%+v error=%v", response, err)
	}
	for _, task := range response.Body.Items {
		if task.ID != "stable" && task.ID != "legacy" {
			t.Fatalf("unexpected task: %+v", task)
		}
	}
}

// The top of the task list is a faceted status navigator. It must keep the
// counts of every status while the table below follows the selected status.
// HTTP-level assertions pin both the new range semantics and the optional
// presence of status_total, including when the range total is zero.
func TestTaskPageStatusCountsHTTPContract(t *testing.T) {
	memory := store.NewMemory()
	now := time.Date(2026, 12, 24, 1, 0, 0, 0, time.UTC)
	specs := []struct {
		id       string
		status   model.TaskStatus
		owner    string
		taskType model.TaskType
		priority int
	}{
		{"done-a", model.TaskStatusCompleted, "alice", model.TaskTypeSync, 0},
		{"done-b", model.TaskStatusCompleted, "alice", model.TaskTypeSync, 1},
		{"fail-a", model.TaskStatusFailed, "alice", model.TaskTypeSync, 0},
		{"cancel-a", model.TaskStatusCanceled, "alice", model.TaskTypeSync, 0},
		{"pending-a", model.TaskStatusPending, "alice", model.TaskTypeSync, 0},
		{"running-a", model.TaskStatusRunning, "alice", model.TaskTypeSync, 0},
		{"done-other", model.TaskStatusCompleted, "bob", model.TaskTypeSync, 0},
	}
	for _, spec := range specs {
		if err := memory.CreateTask(&model.Task{
			ID: spec.id, Name: "contract " + spec.id, Owner: spec.owner,
			TaskType: spec.taskType, Status: spec.status, Priority: spec.priority,
			CreatedAt: now, UpdatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
	}
	server := &Server{Store: summaryOnlyStore{memory}}
	routes := server.Routes()
	get := func(query string, admin bool) (*httptest.ResponseRecorder, map[string]any) {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/tasks/list/page?"+query, nil)
		req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice", IsAdmin: admin}))
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s: %d %s", query, rec.Code, rec.Body.String())
		}
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		return rec, body
	}
	// No include_status_counts: neither count field is serialized at all.
	if _, body := get("task_type=sync&page=1&size=10", true); body["status_total"] != nil || body["status_counts"] != nil {
		t.Fatalf("status stats leaked without include_status_counts=true: %v", body)
	}
	// No status selected: range and filtered set are the same.
	_, body := get("task_type=sync&include_status_counts=true", true)
	if body["total"].(float64) != 7 || body["status_total"].(float64) != 7 {
		t.Fatalf("unselected total=%v status_total=%v", body["total"], body["status_total"])
	}
	counts := body["status_counts"].(map[string]any)
	if counts["completed"].(float64) != 3 || counts["failed"].(float64) != 2 || counts["waiting"].(float64) != 1 || counts["running"].(float64) != 1 {
		t.Fatalf("unselected status_counts=%v", counts)
	}
	// Status=completed filters only total and items.
	_, body = get("task_type=sync&status=completed&include_status_counts=true", true)
	if body["total"].(float64) != 3 || body["status_total"].(float64) != 7 {
		t.Fatalf("completed total=%v status_total=%v", body["total"], body["status_total"])
	}
	counts = body["status_counts"].(map[string]any)
	if counts["completed"].(float64) != 3 || counts["failed"].(float64) != 2 || counts["waiting"].(float64) != 1 || counts["running"].(float64) != 1 {
		t.Fatalf("completed status_counts=%v", counts)
	}
	// Search narrows both the range and the filtered result.
	_, body = get("task_type=sync&status=failed&q=done&include_status_counts=true", true)
	if body["total"].(float64) != 0 || body["status_total"].(float64) != 3 {
		t.Fatalf("searched total=%v status_total=%v", body["total"], body["status_total"])
	}
	counts = body["status_counts"].(map[string]any)
	if counts["completed"].(float64) != 3 || counts["failed"] != nil {
		t.Fatalf("searched status_counts=%v", counts)
	}
	// A zero-value range total is still serialized when requested.
	_, body = get("task_type=sync&status=completed&q=missing&include_status_counts=true", true)
	if value, ok := body["status_total"]; !ok || value.(float64) != 0 {
		t.Fatalf("zero status_total missing: %v", body)
	}
	// A non-admin does not count another owner's task.
	_, body = get("task_type=sync&status=completed&include_status_counts=true", false)
	if body["total"].(float64) != 2 || body["status_total"].(float64) != 6 {
		t.Fatalf("viewer total=%v status_total=%v", body["total"], body["status_total"])
	}
}

func TestTaskReadsMatchLiveProgressBeforeCounterReconciliation(t *testing.T) {
	for _, status := range []model.ShardStatus{
		model.ShardStatusAssigned, model.ShardStatusUnknown, model.ShardStatusDispatched,
		model.ShardStatusRunning, model.ShardStatusSucceeded, model.ShardStatusFailed,
		model.ShardStatusCanceled, model.ShardStatusInterrupted, model.ShardStatusPending,
	} {
		t.Run(string(status), func(t *testing.T) {
			memory := store.NewMemory()
			task := &model.Task{ID: "task-activity", Owner: "alice", TaskType: model.TaskTypeSync, Status: model.TaskStatusRunning}
			if err := memory.CreateTask(task); err != nil {
				t.Fatal(err)
			}
			shard := &model.Shard{ID: "shard-activity", TaskID: task.ID, Status: model.ShardStatusPending}
			if err := memory.CreateShard(shard); err != nil {
				t.Fatal(err)
			}
			if err := memory.ReconcileTaskShardCounters(task.ID); err != nil {
				t.Fatal(err)
			}
			shard.Status = status
			if err := memory.UpdateShard(shard); err != nil {
				t.Fatal(err)
			}
			server := NewServer(memory, scheduler.New(memory), nil, nil, nil)
			subscriber := server.Hub.Subscribe()
			defer server.Hub.Unsubscribe(subscriber)
			server.broadcastProgress(context.Background())
			var event struct {
				Type    string            `json:"type"`
				Payload TaskProgressEvent `json:"payload"`
			}
			select {
			case raw := <-subscriber:
				if err := json.Unmarshal(raw, &event); err != nil {
					t.Fatal(err)
				}
			default:
				t.Fatal("no progress event")
			}
			phase := "waiting"
			if event.Payload.ShardsRunning > 0 || event.Payload.ShardsDone > 0 || event.Payload.ShardsFailed > 0 {
				phase = "running"
			}
			ctx := auth.WithUser(context.Background(), &auth.User{Username: "alice"})
			page, err := server.humaListTasks(ctx, &ListTasksInput{Status: []string{phase}})
			if err != nil || page.Body.Total != 1 || len(page.Body.Items) != 1 {
				t.Fatalf("phase=%s page=%+v error=%v", phase, page, err)
			}
			if page.Body.Facets.Status[phase] != 1 {
				t.Fatalf("phase=%s facets=%+v", phase, page.Body.Facets)
			}
			detail, err := server.humaGetTask(ctx, &getTaskInput{ID: task.ID})
			if err != nil {
				t.Fatal(err)
			}
			for _, view := range []*model.Task{page.Body.Items[0].Task, detail.Body.Task} {
				if view.ShardsTotal != event.Payload.ShardsTotal || view.ShardsDone != event.Payload.ShardsDone || view.ShardsRunning != event.Payload.ShardsRunning || view.ShardsFailed != event.Payload.ShardsFailed {
					t.Errorf("task counters=%d/%d/%d/%d differ from SSE=%+v", view.ShardsTotal, view.ShardsDone, view.ShardsRunning, view.ShardsFailed, event.Payload)
				}
			}
		})
	}
}
