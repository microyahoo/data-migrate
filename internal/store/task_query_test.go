package store

import (
	"context"
	"fmt"
	"maps"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/microyahoo/dataflux/internal/model"
	dbmigrations "github.com/microyahoo/dataflux/migrations"
)

func testTaskQueries(t *testing.T, st Store) {
	t.Helper()
	ctx := context.Background()
	now := time.Date(2026, 10, 14, 1, 0, 0, 0, time.UTC)
	prefix := fmt.Sprintf("task-page-%d-", time.Now().UnixNano())
	owner := prefix + "owner"
	viewer := prefix + "viewer"
	remote := &model.Remote{ID: prefix + "remote", Name: prefix + "source", Type: "s3", Params: map[string]string{"dm_region": "query-test-region"}, CreatedAt: now, UpdatedAt: now}
	if err := st.CreateRemote(remote); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.DeleteRemote(remote.ID) })
	tasks := []*model.Task{
		{ID: prefix + "a", Owner: viewer, Name: "100%_complete", TaskType: model.TaskTypeSync, Status: model.TaskStatusCompleted, FilterPaths: []string{"a", "b"}},
		{ID: prefix + "b", Owner: owner, Name: "public", TaskType: model.TaskTypeSync, IsPublic: true, Status: model.TaskStatusRunning, Priority: 1, FilterType: model.FilterFileList, SourceFS: remote.Name + ":bucket"},
		{ID: prefix + "c", Owner: owner, Name: "private", TaskType: model.TaskTypeSync, Status: model.TaskStatusFailed},
		{ID: prefix + "d", Owner: owner, Name: "public-landing", TaskType: model.TaskTypeLanding, IsPublic: true, Status: model.TaskStatusPending},
	}
	for _, task := range tasks {
		task.CreatedAt, task.UpdatedAt = now, now
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.DeleteTask(task.ID) })
	}
	for index := 0; index < 2; index++ {
		if err := st.CreateShard(&model.Shard{ID: fmt.Sprintf("%s-shard-%d", tasks[1].ID, index), TaskID: tasks[1].ID, Status: model.ShardStatusPending, CreatedAt: now, UpdatedAt: now}); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { _ = st.DeleteShardsByTask(tasks[1].ID) })
	if err := st.ReconcileTaskShardCounters(tasks[1].ID); err != nil {
		t.Fatal(err)
	}
	query := TaskQuery{ViewerOwners: []string{viewer}, Search: prefix, Limit: 1}
	page, pageCounts, err := st.QueryTasks(ctx, query)
	if err != nil || pageCounts.Total != 3 || len(page) != 1 || page[0].ID != tasks[3].ID {
		t.Fatalf("page=%+v total=%d error=%v", page, pageCounts.Total, err)
	}
	query.IncludeStatusCounts = true
	query.Offset = 99
	emptyPage, matched, err := st.QueryTasks(ctx, query)
	if err != nil || len(emptyPage) != 0 || matched.Total != 3 || matched.StatusTotal != 3 || !maps.Equal(matched.StatusCounts, map[string]int{"completed": 1, "waiting": 2}) {
		t.Fatalf("out-of-range page has wrong filtered counts: total=%d phases=%v err=%v", matched.Total, matched.StatusCounts, err)
	}
	query.Offset = 2
	page, pageCounts, err = st.QueryTasks(ctx, query)
	if err != nil || pageCounts.Total != 3 || len(page) != 1 || page[0].ID != tasks[0].ID || len(page[0].FilterPaths) != 0 || page[0].FilterPathsCount != 2 {
		t.Fatalf("second page=%+v total=%d error=%v", page, pageCounts.Total, err)
	}
	query.Offset = 99
	page, pageCounts, err = st.QueryTasks(ctx, query)
	if err != nil || pageCounts.Total != 3 || len(page) != 0 {
		t.Fatalf("empty page=%+v total=%d error=%v", page, pageCounts.Total, err)
	}
	query.Offset = 0
	query.Statuses = []string{"waiting"}
	query.SourceRegions = []string{"query-test-region"}
	query.Scopes, query.Priorities = []string{"manifest"}, []string{"1"}
	page, pageCounts, err = st.QueryTasks(ctx, query)
	if err != nil || pageCounts.Total != 1 || len(page) != 1 || page[0].ID != tasks[1].ID {
		t.Fatalf("filtered page=%+v total=%d error=%v", page, pageCounts.Total, err)
	}
	query.Offset = 1
	page, pageCounts, err = st.QueryTasks(ctx, query)
	if err != nil || len(page) != 0 || pageCounts.Total != 1 || pageCounts.StatusTotal != 1 || !maps.Equal(pageCounts.StatusCounts, map[string]int{"waiting": 1}) {
		t.Fatalf("out-of-range waiting page: counts=%+v items=%d err=%v", pageCounts, len(page), err)
	}
	query = TaskQuery{Admin: true, ViewerOwners: []string{viewer}, MineOnly: true, Owners: []string{owner}, Search: prefix, Limit: 100}
	_, pageCounts, err = st.QueryTasks(ctx, query)
	if err != nil || pageCounts.Total != 0 {
		t.Fatalf("mine and owner filters must intersect, total=%d error=%v", pageCounts.Total, err)
	}
	for _, test := range []struct {
		name  string
		query TaskQuery
		total int
	}{
		{"queued excluded from running", TaskQuery{Statuses: []string{"running"}}, 0},
		{"queued included in waiting", TaskQuery{Statuses: []string{"waiting"}}, 2},
		{"running or waiting", TaskQuery{Statuses: []string{"running", "waiting"}}, 2},
		{"maximum offset", TaskQuery{Offset: int(^uint(0) >> 1)}, 4},
		{"raw pending", TaskQuery{Statuses: []string{"pending"}}, 1},
		{"mixed priority", TaskQuery{Priorities: []string{"bad", "1"}}, 1},
		{"invalid priority", TaskQuery{Priorities: []string{"bad"}}, 0},
		{"noncanonical priority", TaskQuery{Priorities: []string{"01"}}, 0},
		{"invalid date from", TaskQuery{FromDate: "invalid"}, 0},
		{"invalid date to", TaskQuery{ToDate: "invalid"}, 4},
		{"partial dates", TaskQuery{FromDate: "2026-10", ToDate: "2026-11"}, 4},
	} {
		t.Run(test.name, func(t *testing.T) {
			test.query.Admin, test.query.Search, test.query.Limit = true, prefix, 100
			page, pageCounts, err := st.QueryTasks(ctx, test.query)
			if err != nil || pageCounts.Total != test.total {
				t.Fatalf("total=%d want=%d error=%v", pageCounts.Total, test.total, err)
			}
			if test.query.Offset > 0 && len(page) != 0 {
				t.Fatalf("out-of-range page returned %d tasks", len(page))
			}
		})
	}
	query = TaskQuery{Admin: true, Search: "100%_complete", From: &now, To: ptrTime(now.Add(24 * time.Hour)), Limit: 100}
	page, pageCounts, err = st.QueryTasks(ctx, query)
	if err != nil || pageCounts.Total != 1 || page[0].ID != tasks[0].ID {
		t.Fatalf("literal search and date page=%+v total=%d error=%v", page, pageCounts.Total, err)
	}
	scoped, err := st.SummarizeTasks(ctx, TaskQuery{ViewerOwners: []string{viewer}, TaskType: "sync", Search: prefix,
		SourceRegions: []string{"query-test-region"}, Statuses: []string{"waiting"}})
	if err != nil || scoped.Total != 1 || len(scoped.Owners) != 1 || scoped.Owners[0].Value != owner || scoped.Priorities["1"] != 1 {
		t.Fatalf("region and status facets=%+v error=%v", scoped, err)
	}
	summary, err := st.SummarizeTasks(ctx, TaskQuery{ViewerOwners: []string{viewer}, Search: prefix})
	if err != nil || summary.Total != 3 || summary.Active != 1 || summary.Statuses["waiting"] != 2 || summary.Statuses["completed"] != 1 || summary.Scopes["manifest"] != 1 || summary.SourceRegions["query-test-region"] != 1 {
		t.Fatalf("summary=%+v error=%v", summary, err)
	}
	counts, err := st.SummarizeTasks(ctx, TaskQuery{ViewerOwners: []string{viewer}, Search: prefix, CountsOnly: true})
	if err != nil || counts.Total != summary.Total || counts.Active != summary.Active || !maps.Equal(counts.ByType, summary.ByType) || len(counts.Statuses) != 0 {
		t.Fatalf("headline counts=%+v, summary=%+v error=%v", counts, summary, err)
	}
	paths, err := st.ListTaskFilterPaths(ctx, tasks[0].ID, 1, 1)
	if err != nil || len(paths) != 1 || paths[0] != "b" {
		t.Fatalf("paths=%v error=%v", paths, err)
	}
	summaryTask, found := st.GetTaskSummary(tasks[0].ID)
	if !found || summaryTask.FilterPathsCount != 2 || len(summaryTask.FilterPaths) != 2 {
		t.Fatalf("small detail=%+v found=%t", summaryTask, found)
	}
}

func ptrTime(value time.Time) *time.Time { return &value }

// seedStatusRangeFixture populates the same mix of lifecycle states, derived
// phases and owners for every store under the given prefix. The expected
// numbers in the table below are hand-counted, not produced by the code
// being tested.
func seedStatusRangeFixture(t *testing.T, st Store, prefix string, now time.Time) {
	t.Helper()
	specs := []struct {
		suffix      string
		owner       string
		status      model.TaskStatus
		taskType    model.TaskType
		priority    int
		shards      int
		activeState model.ShardStatus
	}{
		{"completed-a", "owner-a", model.TaskStatusCompleted, model.TaskTypeSync, 0, 0, ""},
		{"completed-b", "owner-a", model.TaskStatusCompleted, model.TaskTypeSync, 1, 1, model.ShardStatusPending},
		{"failed-a", "owner-a", model.TaskStatusFailed, model.TaskTypeSync, 0, 0, ""},
		{"canceled-a", "owner-b", model.TaskStatusCanceled, model.TaskTypeSync, 0, 0, ""},
		{"waiting-a", "owner-b", model.TaskStatusPending, model.TaskTypeSync, 0, 0, ""},
		{"waiting-b", "owner-b", model.TaskStatusRunning, model.TaskTypeSync, 1, 1, model.ShardStatusPending},
		{"running-a", "owner-b", model.TaskStatusRunning, model.TaskTypeSync, 0, 0, ""},
		{"canceling-a", "owner-a", model.TaskStatusCanceling, model.TaskTypeSync, 0, 0, ""},
		{"insight-capacity", "owner-a", model.TaskStatusRunning, model.TaskTypeInsight, 0, 0, ""},
	}
	for _, spec := range specs {
		task := &model.Task{
			ID: prefix + spec.suffix, Name: spec.suffix, Owner: prefix + spec.owner,
			TaskType: spec.taskType, Status: spec.status, Priority: spec.priority,
			SourceFS: "s3:bucket/" + spec.suffix, DestinationFS: "s3:dst/" + spec.suffix,
			CreatedAt: now, UpdatedAt: now,
		}
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.DeleteTask(task.ID) })
		if spec.shards > 0 {
			shard := &model.Shard{ID: task.ID + "-shard", TaskID: task.ID, Status: spec.activeState, CreatedAt: now, UpdatedAt: now}
			if err := st.CreateShard(shard); err != nil {
				t.Fatal(err)
			}
			if err := st.ReconcileTaskShardCounters(task.ID); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// Synchronous task counts must be identical in both Store implementations,
// and selecting a status must only narrow Total/items. Selecting any status
// leaves the range distribution untouched; other filters still narrow it.
func TestTaskQueryStatusRangeCounts(t *testing.T) {
	now := time.Date(2026, 10, 14, 1, 0, 0, 0, time.UTC)
	prefix := fmt.Sprintf("range-counts-%d-", time.Now().UnixNano())
	type expectation struct {
		statuses     []string
		priorities   []string
		owners       []string
		search       string
		admin        bool
		total        int
		statusTotal  int
		statusCounts map[string]int
	}
	allRange := map[string]int{
		"completed": 2, "failed": 1, "canceled": 1, "waiting": 2, "running": 1, "canceling": 1, "scanning": 1,
	}
	cases := []struct {
		name string
		expectation
	}{
		{"unfiltered without counts", expectation{admin: true, total: 9}},
		{"unfiltered range", expectation{admin: true, total: 9, statusTotal: 9, statusCounts: allRange}},
		{"completed only", expectation{admin: true, statuses: []string{"completed"}, total: 2, statusTotal: 9, statusCounts: allRange}},
		{"failed includes canceled", expectation{admin: true, statuses: []string{"failed"}, total: 2, statusTotal: 9, statusCounts: allRange}},
		{"single running", expectation{admin: true, statuses: []string{"running"}, total: 1, statusTotal: 9, statusCounts: allRange}},
		{"missing state still has tabs", expectation{admin: true, statuses: []string{"deleting"}, total: 0, statusTotal: 9, statusCounts: allRange}},
		{"raw pending selects waiting", expectation{admin: true, statuses: []string{"pending"}, total: 1, statusTotal: 9, statusCounts: allRange}},
		{"raw canceling", expectation{admin: true, statuses: []string{"canceling"}, total: 1, statusTotal: 9, statusCounts: allRange}},
		{"multi select", expectation{admin: true, statuses: []string{"completed", "canceled"}, total: 3, statusTotal: 9, statusCounts: allRange}},
		{"priority plus status", expectation{admin: true, statuses: []string{"completed"}, priorities: []string{"1"}, total: 1, statusTotal: 2, statusCounts: map[string]int{"completed": 1, "waiting": 1}}},
		{"priority only", expectation{admin: true, priorities: []string{"1"}, total: 2, statusTotal: 2, statusCounts: map[string]int{"completed": 1, "waiting": 1}}},
		{"owner-a completed", expectation{admin: true, statuses: []string{"completed"}, owners: []string{"owner-a"}, total: 2, statusTotal: 5, statusCounts: map[string]int{"completed": 2, "failed": 1, "canceling": 1, "scanning": 1}}},
		{"viewer b failed", expectation{admin: false, statuses: []string{"failed"}, total: 1, statusTotal: 4, statusCounts: map[string]int{"canceled": 1, "waiting": 2, "running": 1}}},
		{"search plus status", expectation{admin: true, statuses: []string{"completed"}, search: "waiting", total: 0, statusTotal: 2, statusCounts: map[string]int{"waiting": 2}}},
	}
	for caseIndex, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			results := map[string]TaskPageCounts{}
			for _, backend := range []struct {
				name string
				open func(*testing.T) Store
			}{
				{"memory", func(t *testing.T) Store { return NewMemory() }},
				{"postgres", func(t *testing.T) Store { return openIntegrationPG(t) }},
			} {
				st := backend.open(t)
				// PostgreSQL is shared with other tests, so each case gets a
				// unique fixture prefix and filters scope to it; Memory is fresh.
				seedPrefix := fmt.Sprintf("%s%s-%d-", prefix, backend.name, caseIndex)
				seedStatusRangeFixture(t, st, seedPrefix, now)
				query := TaskQuery{
					Admin: tc.admin, ViewerOwners: []string{seedPrefix + "owner-b"}, Statuses: tc.statuses,
					Priorities: tc.priorities, IncludeStatusCounts: tc.name != "unfiltered without counts",
					Limit: 10,
				}
				// The owner case narrows by the prefixed owner values rather
				// than by a search term (which would overlap the owner names).
				if len(tc.owners) > 0 {
					query.Search = seedPrefix
					for _, owner := range tc.owners {
						query.Owners = append(query.Owners, seedPrefix+owner)
					}
				} else {
					query.Search = seedPrefix + tc.search
				}
				page, counts, err := st.QueryTasks(t.Context(), query)
				if err != nil {
					t.Fatal(err)
				}
				if counts.Total != tc.total || len(page) != min(tc.total, 10) {
					t.Fatalf("%s: total=%d items=%d want=%d (query=%+v)", backend.name, counts.Total, len(page), tc.total, query)
				}
				if tc.name == "unfiltered without counts" {
					if counts.StatusCounts != nil || counts.StatusTotal != 0 {
						t.Fatalf("status stats computed without request: %+v", counts)
					}
				} else if counts.StatusTotal != tc.statusTotal || !maps.Equal(counts.StatusCounts, tc.statusCounts) {
					t.Fatalf("%s: range=%d counts=%v want range=%d counts=%v", backend.name, counts.StatusTotal, counts.StatusCounts, tc.statusTotal, tc.statusCounts)
				}
				results[backend.name] = counts
			}
			if !maps.Equal(results["memory"].StatusCounts, results["postgres"].StatusCounts) ||
				results["memory"].Total != results["postgres"].Total || results["memory"].StatusTotal != results["postgres"].StatusTotal {
				t.Fatalf("memory=%+v postgres=%+v", results["memory"], results["postgres"])
			}
		})
	}
}

func TestMemoryTaskQuery(t *testing.T) {
	testTaskQueries(t, NewMemory())
}

func TestPostgresTaskQuery(t *testing.T) {
	testTaskQueries(t, openIntegrationPG(t))
}

type taskQueryCountKey struct{}

type taskQueryCountTracer struct {
	mutate func()
	once   sync.Once
}

func (tracer *taskQueryCountTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	return context.WithValue(ctx, taskQueryCountKey{}, strings.HasPrefix(data.SQL, "SELECT COUNT(*) FROM tasks") ||
		strings.HasPrefix(data.SQL, "SELECT projected.phase, COUNT(*)") ||
		strings.HasPrefix(data.SQL, "SELECT phase, COUNT(*) FROM insights"))
}

func (tracer *taskQueryCountTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	if counted, _ := ctx.Value(taskQueryCountKey{}).(bool); counted && data.Err == nil {
		tracer.once.Do(tracer.mutate)
	}
}

func TestPostgresTaskQueryUsesOneSnapshot(t *testing.T) {
	base := openIntegrationPG(t)
	ctx := context.Background()
	for _, test := range []struct {
		name       string
		initial    model.ShardStatus
		mutation   string
		wantBefore int
		wantAfter  int
	}{
		{"becomes_waiting", model.ShardStatusRunning, "pending", 0, 1},
		{"becomes_running", model.ShardStatusPending, "running", 1, 0},
		{"task_deleted", model.ShardStatusPending, "delete", 1, 0},
		{"task_created", model.ShardStatusPending, "create", 0, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			now := time.Now().UTC()
			task := &model.Task{ID: fmt.Sprintf("snapshot-%s-%d", test.name, now.UnixNano()), Owner: "snapshot-owner", TaskType: model.TaskTypeSync, Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now}
			shard := &model.Shard{ID: task.ID + "-shard", TaskID: task.ID, Status: test.initial, CreatedAt: now, UpdatedAt: now}
			create := func() error {
				if err := base.CreateTask(task); err != nil {
					return err
				}
				return base.CreateShard(shard)
			}
			t.Cleanup(func() {
				_ = base.DeleteShardsByTask(task.ID)
				_ = base.DeleteTask(task.ID)
			})
			if test.mutation != "create" {
				if err := create(); err != nil {
					t.Fatal(err)
				}
			}
			config, err := pgxpool.ParseConfig(os.Getenv("DATAFLUX_TEST_PG_DSN"))
			if err != nil {
				t.Fatal(err)
			}
			var mutationError error
			mutated := false
			config.ConnConfig.Tracer = &taskQueryCountTracer{mutate: func() {
				mutated = true
				switch test.mutation {
				case "create":
					mutationError = create()
				case "delete":
					mutationError = base.DeleteTask(task.ID)
				default:
					shard.Status = model.ShardStatus(test.mutation)
					mutationError = base.UpdateShard(shard)
				}
			}}
			pool, err := pgxpool.NewWithConfig(ctx, config)
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			querier := &PG{pool: pool}
			query := TaskQuery{ViewerOwners: []string{task.Owner}, Search: task.ID, Statuses: []string{"waiting"}, IncludeStatusCounts: true, Limit: 10}
			page, pageCounts, err := querier.QueryTasks(ctx, query)
			if err != nil || mutationError != nil || !mutated {
				t.Fatalf("query error=%v mutation error=%v mutated=%t", err, mutationError, mutated)
			}
			// The range holds the task (waiting before and after; task_created
			// appears only after its transaction), while Total/items keep the
			// filtered snapshot used by the page.
			wantRange := 1
			if test.mutation == "create" {
				wantRange = 0
			}
			if pageCounts.Total != test.wantBefore || pageCounts.StatusTotal != wantRange || pageCounts.StatusCounts["waiting"] != test.wantBefore || pageCounts.StatusCounts["running"] != wantRange-test.wantBefore || len(page) != test.wantBefore {
				t.Fatalf("total=%d items=%d, want pre-mutation snapshot=%d", pageCounts.Total, len(page), test.wantBefore)
			}
			if len(page) > 0 && page[0].ShardsRunning != 0 {
				t.Fatalf("waiting page has shard counts from a newer snapshot: %+v", page[0])
			}
			page, pageCounts, err = querier.QueryTasks(ctx, query)
			wantAfterRange := 1
			if test.mutation == "delete" {
				wantAfterRange = 0
			}
			if err != nil || pageCounts.Total != test.wantAfter || pageCounts.StatusTotal != wantAfterRange || pageCounts.StatusCounts["waiting"] != test.wantAfter || len(page) != test.wantAfter {
				t.Fatalf("next request total=%d items=%d error=%v, want post-mutation snapshot=%d", pageCounts.Total, len(page), err, test.wantAfter)
			}
		})
	}
}

func testTaskQueryLiveShardStates(t *testing.T, st Store, taskType model.TaskType) {
	t.Helper()
	ctx := context.Background()
	now := time.Now().UTC()
	task := &model.Task{ID: fmt.Sprintf("live-query-%d", now.UnixNano()), Owner: "live-query-owner", TaskType: taskType, Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = st.DeleteShardsByTask(task.ID)
		_ = st.DeleteTask(task.ID)
	})
	for _, phase := range []string{"running", "waiting", "scanning"} {
		query := TaskQuery{Admin: true, Search: task.ID, IncludeStatusCounts: true, Limit: 10}
		summary, err := st.SummarizeTasks(ctx, query)
		if err != nil {
			t.Fatal(err)
		}
		query.Statuses = []string{phase}
		_, pageCounts, err := st.QueryTasks(ctx, query)
		if err != nil || pageCounts.Total != summary.Statuses[phase] || pageCounts.StatusCounts[phase] != pageCounts.Total || pageCounts.StatusTotal != summary.Total {
			t.Fatalf("no shards phase=%s total=%d summary=%+v error=%v", phase, pageCounts.Total, summary, err)
		}
	}
	shard := &model.Shard{ID: task.ID + "-shard", TaskID: task.ID, Status: model.ShardStatusPending, CreatedAt: now, UpdatedAt: now}
	if err := st.CreateShard(shard); err != nil {
		t.Fatal(err)
	}
	if err := st.ReconcileTaskShardCounters(task.ID); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		status  model.ShardStatus
		phase   string
		done    int
		running int
		failed  int
	}{
		{status: model.ShardStatusPending, phase: "waiting"},
		{status: model.ShardStatusAssigned, phase: "running", running: 1},
		{status: model.ShardStatusUnknown, phase: "running", running: 1},
		{status: model.ShardStatusDispatched, phase: "running", running: 1},
		{status: model.ShardStatusRunning, phase: "running", running: 1},
		{status: model.ShardStatusSucceeded, phase: "running", done: 1},
		{status: model.ShardStatusFailed, phase: "running", failed: 1},
		{status: model.ShardStatusInterrupted, phase: "running", failed: 1},
		{status: model.ShardStatusCanceled, phase: "running", failed: 1},
		{status: model.ShardStatusPending, phase: "waiting"},
	} {
		t.Run(string(test.status), func(t *testing.T) {
			shard.Status = test.status
			if err := st.UpdateShard(shard); err != nil {
				t.Fatal(err)
			}
			query := TaskQuery{Admin: true, ViewerOwners: []string{task.Owner}, Search: task.ID, Statuses: []string{test.phase}, Limit: 10}
			page, pageCounts, err := st.QueryTasks(ctx, query)
			if err != nil || pageCounts.Total != 1 || len(page) != 1 {
				t.Fatalf("phase=%s page=%+v total=%d error=%v", test.phase, page, pageCounts.Total, err)
			}
			query.Statuses = nil
			summary, err := st.SummarizeTasks(ctx, query)
			if err != nil || summary.Total != 1 || summary.Statuses[test.phase] != 1 {
				t.Fatalf("phase=%s summary=%+v error=%v", test.phase, summary, err)
			}
			for _, phase := range []string{"running", "waiting", "scanning"} {
				query.Statuses = []string{phase}
				_, pageCounts, err := st.QueryTasks(ctx, query)
				if err != nil || pageCounts.Total != summary.Statuses[phase] {
					t.Fatalf("phase=%s filtered=%d facet=%d error=%v", phase, pageCounts.Total, summary.Statuses[phase], err)
				}
			}
			detail, found := st.GetTaskSummary(task.ID)
			if !found {
				t.Fatal("task summary not found")
			}
			legacy := st.ListTaskSummariesByOwner(task.Owner)
			if len(legacy) != 1 {
				t.Fatalf("legacy summary count=%d, want 1", len(legacy))
			}
			for _, view := range []*model.Task{page[0], detail, legacy[0]} {
				if view.ShardsTotal != 1 || view.ShardsDone != test.done || view.ShardsRunning != test.running || view.ShardsFailed != test.failed {
					t.Errorf("status=%s counters=%d/%d/%d/%d, want 1/%d/%d/%d", test.status, view.ShardsTotal, view.ShardsDone, view.ShardsRunning, view.ShardsFailed, test.done, test.running, test.failed)
				}
			}
			persisted, found := st.GetTask(task.ID)
			if !found || persisted.ShardsRunning != 0 || persisted.ShardsDone != 0 || persisted.ShardsFailed != 0 {
				t.Fatalf("read queries changed persisted counters: %+v", persisted)
			}
		})
	}
}

func TestMemoryTaskQueryLiveShardStates(t *testing.T) {
	for _, taskType := range []model.TaskType{model.TaskTypeSync, model.TaskTypeInsight} {
		t.Run(string(taskType), func(t *testing.T) { testTaskQueryLiveShardStates(t, NewMemory(), taskType) })
	}
}

func TestPostgresTaskQueryLiveShardStates(t *testing.T) {
	for _, taskType := range []model.TaskType{model.TaskTypeSync, model.TaskTypeInsight} {
		t.Run(string(taskType), func(t *testing.T) { testTaskQueryLiveShardStates(t, openIntegrationPG(t), taskType) })
	}
}

func TestPostgresTaskQueryMigrationBackfillsHistoricalPaths(t *testing.T) {
	ctx := context.Background()
	dsn := os.Getenv("DATAFLUX_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DATAFLUX_TEST_PG_DSN is not set")
	}
	connection, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close(ctx)
	name := fmt.Sprintf("task_query_migration_%d", time.Now().UnixNano())
	schema := pgx.Identifier{name}.Sanitize()
	if _, err := connection.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := connection.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	}()
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		parsed, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		params := parsed.Query()
		params.Set("search_path", name)
		parsed.RawQuery = params.Encode()
		dsn = parsed.String()
	} else {
		dsn += " search_path=" + name
	}
	if err := dbmigrations.Up(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	pg, err := NewPG(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close()
	now := time.Now().UTC()
	task := &model.Task{ID: fmt.Sprintf("migration-path-count-%d", now.UnixNano()), CreatedAt: now, UpdatedAt: now}
	if err := pg.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{LeaseKey: "migration-path-count", Owner: "migration-path-count", TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	drainObservations(t, pg, lease)
	if err := dbmigrations.Down(ctx, dsn, 32); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE tasks SET filter_paths='["old-a","old-b","old-c"]' WHERE id=$1`, task.ID); err != nil {
		t.Fatal(err)
	}
	if err := dbmigrations.Up(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	var definition string
	if err := pg.pool.QueryRow(ctx, "SELECT indexdef FROM pg_indexes WHERE schemaname=current_schema() AND indexname='tasks_created_id_idx'").Scan(&definition); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(definition, "(created_at DESC, id DESC)") || strings.Contains(definition, "WHERE") {
		t.Fatalf("admin ordering index is not a full-table index: %s", definition)
	}
	summary, found := pg.GetTaskSummary(task.ID)
	if !found || summary.FilterPathsCount != 3 {
		t.Fatalf("backfilled summary=%+v found=%t", summary, found)
	}
}

func TestPostgresTaskPathCountAndShardSummaries(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	now := time.Now().UTC()
	task := &model.Task{ID: fmt.Sprintf("task-summary-%d", now.UnixNano()), Owner: "summary-test", CreatedAt: now, UpdatedAt: now}
	if err := pg.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(ctx, `DELETE FROM shards WHERE task_id=$1`, task.ID)
		_ = pg.DeleteTask(task.ID)
	})
	if _, err := pg.pool.Exec(ctx, `UPDATE tasks SET filter_paths=(SELECT jsonb_agg('path-' || number)::text FROM generate_series(1,150) number) WHERE id=$1`, task.ID); err != nil {
		t.Fatal(err)
	}
	summary, found := pg.GetTaskSummary(task.ID)
	if !found || summary.FilterPathsCount != 150 || len(summary.FilterPaths) != 0 {
		t.Fatalf("large-path summary=%+v found=%t", summary, found)
	}
	paths, err := pg.ListTaskFilterPaths(ctx, task.ID, 149, 10)
	if err != nil || len(paths) != 1 || paths[0] != "path-150" {
		t.Fatalf("tail paths=%v error=%v", paths, err)
	}
	for _, shard := range []*model.Shard{
		{ID: task.ID + "-error", TaskID: task.ID, Status: model.ShardStatusRunning, AvgSpeed: 42, LastError: "failure", UpdatedAt: now},
		{ID: task.ID + "-no-error", TaskID: task.ID, Status: model.ShardStatusSucceeded, AvgSpeed: 900, UpdatedAt: now.Add(time.Minute)},
	} {
		if err := pg.CreateShard(shard); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE shards SET paths='intentionally not JSON', dirs='intentionally not JSON' WHERE task_id=$1`, task.ID); err != nil {
		t.Fatal(err)
	}
	if speed := pg.LiveShardSpeed(task.ID); speed != 42 {
		t.Fatalf("speed=%v, want 42", speed)
	}
	if latest := pg.LatestShardError(task.ID); latest == nil || latest.LastError != "failure" {
		t.Fatalf("latest=%+v", latest)
	}
	shards, total, err := pg.ListShardSummariesByTaskPage(task.ID, 0, 10, nil, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if total != 2 || len(shards) != 2 {
		t.Fatalf("shards=%v total=%d", shards, total)
	}
	for _, shard := range shards {
		if len(shard.Paths) != 0 || len(shard.Dirs) != 0 {
			t.Fatalf("summary read paths: %+v", shard)
		}
	}
}

func TestMemoryTaskQueryCapsPageSize(t *testing.T) {
	st := NewMemory()
	for index := 0; index < 150; index++ {
		if err := st.CreateTask(&model.Task{ID: fmt.Sprintf("task-%03d", index), Owner: "alice"}); err != nil {
			t.Fatal(err)
		}
	}
	page, pageCounts, err := st.QueryTasks(context.Background(), TaskQuery{ViewerOwners: []string{"alice"}, Limit: 1000})
	if err != nil || pageCounts.Total != 150 || len(page) != 100 {
		t.Fatalf("total=%d size=%d error=%v", pageCounts.Total, len(page), err)
	}
}

func TestTaskWhereDoesNotInterpolateUserInput(t *testing.T) {
	where, args := taskWhere(TaskQuery{ViewerOwners: []string{"alice"}, Search: "100%_\\", SourceRegions: []string{"region' OR TRUE--"}})
	if len(args) != 3 || args[2] != `%100\%\_\\%` {
		t.Fatalf("where=%s args=%v", where, args)
	}
}

// testListTaskOwners covers every creator recorded on a task, with the same
// lexical display-name preference as SummarizeTasks.
func testListTaskOwners(t *testing.T, st Store) {
	t.Helper()
	ctx := context.Background()
	for _, task := range []*model.Task{
		{ID: "owner-a1", Owner: "iam:user-1", OwnerDisplayName: "alice"},
		{ID: "owner-a2", Owner: "iam:user-1", OwnerDisplayName: "alice-updated"},
		{ID: "owner-b", Owner: "iam:user-2", OwnerDisplayName: "bob"},
		{ID: "owner-c", Owner: "carol"},
		{ID: "owner-none", Owner: ""},
	} {
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
	}
	owners, err := st.ListTaskOwners(ctx)
	if err != nil {
		t.Fatal(err)
	}
	byValue := make(map[string]TaskFacet, len(owners))
	for _, owner := range owners {
		byValue[owner.Value] = owner
	}
	if len(byValue) != 3 {
		t.Fatalf("owners = %#v, want 3 distinct creators (empty owner excluded)", owners)
	}
	if got := byValue["iam:user-1"]; got.Count != 2 || got.Label != "alice-updated" {
		t.Fatalf("iam:user-1 facet = %#v, want count 2 with the lexical max label", got)
	}
	if got := byValue["carol"]; got.Label != "carol" {
		t.Fatalf("carol label = %q, want the key to fall back as its own label", got.Label)
	}
	if _, ok := byValue[""]; ok {
		t.Fatal("unowned tasks must not appear in the creator directory")
	}
	for i := 1; i < len(owners); i++ {
		if owners[i-1].Value > owners[i].Value {
			t.Fatalf("owners not sorted by value: %#v", owners)
		}
	}
}

func TestMemoryListTaskOwners(t *testing.T) { testListTaskOwners(t, NewMemory()) }

func TestPostgresListTaskOwners(t *testing.T) { testListTaskOwners(t, openIntegrationPG(t)) }

func TestPostgresSummarizeTasksJoinsRemoteRegions(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	sourceName, destinationName := "summary-source-"+suffix, "summary-destination-"+suffix
	sourceRegion, destinationRegion := "region-source-"+suffix, "region-destination-"+suffix
	now := time.Now().UTC()
	for _, remote := range []*model.Remote{
		{ID: sourceName, Name: sourceName, Type: "local", Params: map[string]string{"dm_region": sourceRegion}, CreatedAt: now, UpdatedAt: now},
		{ID: destinationName, Name: destinationName, Type: "local", Params: map[string]string{"dm_region": destinationRegion}, CreatedAt: now, UpdatedAt: now},
	} {
		if err := pg.CreateRemote(remote); err != nil {
			t.Fatal(err)
		}
		id := remote.ID
		t.Cleanup(func() { _ = pg.DeleteRemote(id) })
	}
	for _, task := range []*model.Task{
		{ID: "summary-task-a-" + suffix, Name: "a", TaskType: model.TaskTypeSync, Status: model.TaskStatusCompleted, SourceFS: sourceName + ":/data", DestinationFS: destinationName + ":/dst", CreatedAt: now, UpdatedAt: now},
		{ID: "summary-task-b-" + suffix, Name: "b", TaskType: model.TaskTypeSync, Status: model.TaskStatusRunning, SourceFS: sourceName + ":/other", DestinationFS: destinationName + ":/dst2", CreatedAt: now, UpdatedAt: now},
	} {
		if err := pg.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		id := task.ID
		t.Cleanup(func() { _ = pg.DeleteTask(id) })
	}
	summary, err := pg.SummarizeTasks(ctx, TaskQuery{Admin: true})
	if err != nil {
		t.Fatal(err)
	}
	if got := summary.SourceRegions[sourceRegion]; got != 2 {
		t.Fatalf("source region %q = %d, want 2; facets=%#v", sourceRegion, got, summary.SourceRegions)
	}
	if got := summary.DestinationRegions[destinationRegion]; got != 2 {
		t.Fatalf("destination region %q = %d, want 2; facets=%#v", destinationRegion, got, summary.DestinationRegions)
	}
}

func TestMemoryTaskSummaryFilters(t *testing.T)   { testTaskSummaryFilters(t, NewMemory()) }
func TestPostgresTaskSummaryFilters(t *testing.T) { testTaskSummaryFilters(t, openIntegrationPG(t)) }

func testTaskSummaryFilters(t *testing.T, st Store) {
	t.Helper()
	now := time.Now().UTC()
	prefix := fmt.Sprintf("summary-filter-%d-", time.Now().UnixNano())
	specs := []struct {
		suffix   string
		status   model.TaskStatus
		manifest bool
	}{
		{"running", model.TaskStatusRunning, true},
		{"completed", model.TaskStatusCompleted, true},
		{"deleting", model.TaskStatusDeleting, false},
		{"failed", model.TaskStatusFailed, true},
	}
	for _, spec := range specs {
		task := &model.Task{
			ID: prefix + spec.suffix, Name: spec.suffix, TaskType: model.TaskTypeSync,
			Status: spec.status, ManifestMode: spec.manifest, CreatedAt: now, UpdatedAt: now,
		}
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		id := task.ID
		t.Cleanup(func() { _ = st.DeleteTask(id) })
	}
	ids := func(tasks []*model.Task) map[string]bool {
		result := make(map[string]bool)
		for _, task := range tasks {
			if strings.HasPrefix(task.ID, prefix) {
				result[task.ID] = true
			}
		}
		return result
	}
	statuses := ids(FilteredTaskSummaries(st, TaskSummaryFilter{
		Statuses: []model.TaskStatus{model.TaskStatusRunning, model.TaskStatusDeleting},
	}))
	if !statuses[prefix+"running"] || !statuses[prefix+"deleting"] || statuses[prefix+"completed"] || statuses[prefix+"failed"] {
		t.Fatalf("status filter ids = %#v", statuses)
	}
	manifest := ids(FilteredTaskSummaries(st, TaskSummaryFilter{ManifestOnly: true}))
	if !manifest[prefix+"running"] || !manifest[prefix+"completed"] || !manifest[prefix+"failed"] || manifest[prefix+"deleting"] {
		t.Fatalf("manifest filter ids = %#v", manifest)
	}
}
