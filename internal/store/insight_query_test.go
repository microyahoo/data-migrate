package store

import (
	"context"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/microyahoo/dataflux/internal/model"
)

func TestInsightPageAndSummary(t *testing.T) {
	t.Run("memory", func(t *testing.T) { checkInsightPage(t, NewMemory()) })
	t.Run("postgres", func(t *testing.T) { checkInsightPage(t, openIntegrationPG(t)) })
}

func checkInsightPage(t *testing.T, st Store) {
	ctx := context.Background()
	at := time.Now().Truncate(time.Second)
	owner := fmt.Sprintf("insight-query-%d", at.UnixNano())
	id := func(s string) string { return owner + s }
	for _, spec := range []struct {
		id   string
		kind model.TaskType
	}{{"b", model.TaskTypeInsight}, {"c", model.TaskTypeSync}} {
		task := &model.Task{ID: id(spec.id), Name: "literal%_", TaskType: spec.kind, Owner: owner, OwnerDisplayName: "current", CreatedAt: at, UpdatedAt: at, Status: model.TaskStatusRunning, FilterPaths: []string{"private"}}
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.DeleteTask(task.ID) })
	}
	for _, spec := range []struct {
		id, name, destination, parent string
		stage                         model.DiffManifestStatus
	}{
		{"a", "literal%_ export", "", "", model.DiffManifestListing},
		{"0", "completed export", "", "", model.DiffManifestCompleted},
		{"1", "failed export", "", "", model.DiffManifestFailed},
		{"d", "diff", "dst:/path", "", model.DiffManifestCanceled},
		{"e", "internal precheck: hidden", "", "", model.DiffManifestListing},
		{"f", "hidden", "", "parent", model.DiffManifestCompleted},
	} {
		d := &model.DiffManifestTask{ID: id(spec.id), Name: spec.name, Owner: owner, OwnerDisplayName: "latest", SourceFS: "src:/path", DestinationFS: spec.destination, ParentTaskID: spec.parent, Status: spec.stage, CreatedAt: at, UpdatedAt: at}
		if err := st.CreateDiffManifestTask(d); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.DeleteDiffManifestTask(d.ID) })
	}
	scoped, err := st.QueryInsightTasks(ctx, TaskQuery{ViewerOwners: []string{owner}, InsightFacetsOnly: true,
		Search: "literal%_", Scopes: []string{"export"}, Offset: 100})
	if err != nil || len(scoped.Items) != 0 || scoped.Summary.Total != 1 || scoped.Summary.Scopes["export"] != 1 {
		t.Fatalf("filtered insight summary=%+v error=%v", scoped, err)
	}
	for _, tc := range []struct{ statuses, phases []string }{
		{[]string{"scanning"}, []string{"scanning"}},
		{[]string{"running"}, []string{"running"}},
		{[]string{"waiting"}, []string{"waiting"}},
		{[]string{"completed"}, []string{"completed"}},
		{[]string{"failed"}, []string{"failed", "canceled"}},
		{[]string{"canceled"}, []string{"canceled"}},
		{[]string{"completed", "failed", "canceled", "failed"}, []string{"completed", "failed", "canceled"}},
		{[]string{"completed", "scanning"}, []string{"completed", "scanning"}},
	} {
		q := TaskQuery{Admin: true, Statuses: tc.statuses, IncludeStatusCounts: true, Limit: 1}
		page, err := st.QueryInsightTasks(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		want := 0
		for _, phase := range tc.phases {
			if n := page.Summary.Statuses[phase]; n > 0 {
				want += n
			}
		}
		// Selecting a status filters Total and items only. The tabs keep
		// counting every visible phase, and StatusTotal is their whole range.
		if page.Total != want || len(page.Items) != min(1, want) || page.StatusTotal != page.Summary.Total ||
			!maps.Equal(page.StatusCounts, page.Summary.Statuses) {
			t.Fatalf("statuses=%v total=%d items=%d counts=%v total=%d range=%d summary=%v", tc.statuses, page.Total, len(page.Items), page.StatusCounts, page.StatusTotal, page.Summary.Total, page.Summary.Statuses)
		}
	}
	for _, tc := range []struct {
		query TaskQuery
		total int
		want  string
	}{
		{TaskQuery{Offset: 0}, 5, "d"}, {TaskQuery{Offset: 1}, 5, "b"}, {TaskQuery{Offset: 2}, 5, "a"},
		{TaskQuery{Offset: 100}, 5, ""}, {TaskQuery{Scopes: []string{"diff"}, Statuses: []string{"failed"}}, 1, "d"},
		{TaskQuery{Statuses: []string{"scanning"}, Search: "%_"}, 2, "b"},
		{TaskQuery{Statuses: []string{"scanning"}, Scopes: []string{"export"}}, 1, "a"},
		{TaskQuery{TimeField: "created", FromDate: at.Format("2006-01-02"), ToDate: at.Format("2006-01-02"), Priorities: []string{"0"}}, 5, "d"},
		{TaskQuery{MineOnly: true, ViewerOwners: []string{"another"}}, 0, ""},
	} {
		q := tc.query
		q.Admin = true
		q.IncludeStatusCounts = true
		q.Owners = []string{owner}
		q.Limit = 1
		page, err := st.QueryInsightTasks(ctx, q)
		items, total := page.Items, page.Total
		if err != nil || total != tc.total {
			t.Fatalf("%+v total=%d err=%v", q, total, err)
		}
		// The tabs must show the same counts with or without a status
		// filter: recompute the range with that one filter removed.
		rangeQuery := q
		rangeQuery.Statuses = nil
		rangePage, err := st.QueryInsightTasks(ctx, rangeQuery)
		if err != nil || page.StatusTotal != rangePage.Total || page.StatusTotal != rangePage.StatusTotal ||
			!maps.Equal(page.StatusCounts, rangePage.StatusCounts) {
			t.Fatalf("statuses=%v total=%d range total=%d counts=%v want %d %v err=%v",
				q.Statuses, total, page.StatusTotal, page.StatusCounts, rangePage.Total, rangePage.StatusCounts, err)
		}
		if tc.want == "" {
			if len(items) != 0 {
				t.Fatal(items)
			}
			continue
		}
		if len(items) != 1 {
			t.Fatalf("got %d items", len(items))
		}
		var got string
		if c := items[0].Capacity; c != nil {
			got = c.ID
			if len(c.FilterPaths) != 0 || c.FilterPathsCount != 1 {
				t.Fatalf("unexpected summary: %+v", c)
			}
		} else {
			got = items[0].Manifest.ID
		}
		if got != id(tc.want) {
			t.Fatalf("%+v got %s want %s", q, got, id(tc.want))
		}
	}
	full, err := st.QueryInsightTasks(ctx, TaskQuery{Admin: true, Owners: []string{owner}, Scopes: []string{"diff"}, Limit: 1})
	if err != nil || full.Total != 1 || len(full.Items) != 1 || full.Summary.Total < 5 || full.Summary.Scopes["capacity"] < 1 {
		t.Fatalf("combined list lost global summary: %+v err=%v", full, err)
	}
	f := full.Summary
	for _, o := range f.Owners {
		if o.Value == owner {
			if o.Label != "latest" || o.Count != 5 || f.Statuses["scanning"] < 2 || f.Scopes["diff"] < 1 {
				t.Fatalf("summary=%+v", f)
			}
			return
		}
	}
	t.Fatalf("missing owner %s", owner)
}

func TestInsightDateCutoff(t *testing.T) {
	for _, tc := range []struct {
		zone, bound string
		upper       bool
		want        string
	}{
		{"Asia/Shanghai", "2026-12", false, "2026-11-30T16:00:00Z"},
		{"Asia/Shanghai", "2026-12", true, "2026-11-30T16:00:00Z"},
		{"America/New_York", "2026-07", false, "2026-07-01T04:00:00Z"},
		{"America/New_York", "2026-02-30", true, "2026-03-01T05:00:00Z"},
		{"America/New_York", "2026-03-08", true, "2026-03-09T04:00:00Z"},
		{"Asia/Amman", "2021-10-29", false, "2021-10-28T21:00:00Z"},
		{"Asia/Amman", "2021-10-28", true, "2021-10-28T21:00:00Z"},
		{"Pacific/Apia", "2011-12-30", false, "2011-12-30T10:00:00Z"},
		{"America/Sao_Paulo", "2018-11-04", false, "2018-11-04T03:00:00Z"},
	} {
		loc, err := time.LoadLocation(tc.zone)
		if err != nil {
			t.Fatal(err)
		}
		got := insightDateCutoff(tc.bound, tc.upper, loc).UTC().Format(time.RFC3339)
		if got != tc.want {
			t.Errorf("%s bound=%q upper=%t: got %s want %s", tc.zone, tc.bound, tc.upper, got, tc.want)
		}
	}
}

func TestPostgresInsightLocalMonth(t *testing.T) {
	pg := openIntegrationPG(t)
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.Local)
	owner := fmt.Sprintf("insight-month-%d", time.Now().UnixNano())
	for i, stamp := range []time.Time{at.Add(-time.Second), at} {
		task := &model.Task{ID: fmt.Sprintf("%s-%d", owner, i), Owner: owner, TaskType: model.TaskTypeInsight, CreatedAt: stamp, UpdatedAt: stamp}
		if err := pg.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = pg.DeleteTask(task.ID) })
	}
	for _, tc := range []struct{ from, to, want string }{
		{"2026-12", "", owner + "-1"}, {"", "2026-12", owner + "-0"},
	} {
		page, err := pg.QueryInsightTasks(t.Context(), TaskQuery{Admin: true, Owners: []string{owner}, TimeField: "created", FromDate: tc.from, ToDate: tc.to})
		if err != nil || page.Total != 1 || len(page.Items) != 1 || page.Items[0].Capacity.ID != tc.want {
			t.Fatalf("from=%s to=%s page=%+v err=%v", tc.from, tc.to, page, err)
		}
	}
}

func TestMemoryInsightPageOwnsTaskSnapshots(t *testing.T) {
	st := NewMemory()
	now := time.Now()
	if err := st.CreateTask(&model.Task{ID: "capacity", TaskType: model.TaskTypeInsight, PinnedWorkers: []string{"worker"}, LastRunAt: &now}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateDiffManifestTask(&model.DiffManifestTask{ID: "manifest", StartedAt: &now}); err != nil {
		t.Fatal(err)
	}
	page, err := st.QueryInsightTasks(t.Context(), TaskQuery{Admin: true})
	if err != nil || len(page.Items) != 2 {
		t.Fatalf("page=%+v err=%v", page, err)
	}
	for _, item := range page.Items {
		if item.Capacity != nil {
			item.Capacity.PinnedWorkers[0] = "changed"
			*item.Capacity.LastRunAt = time.Time{}
		} else {
			item.Manifest.Status = model.DiffManifestFailed
			*item.Manifest.StartedAt = time.Time{}
		}
	}
	capacity, _ := st.GetTask("capacity")
	manifest, _ := st.GetDiffManifestTask("manifest")
	if capacity.PinnedWorkers[0] != "worker" || capacity.LastRunAt.IsZero() || manifest.Status == model.DiffManifestFailed || manifest.StartedAt.IsZero() {
		t.Fatal("page result mutated the stored task")
	}
}

// The two middle instants are the two local midnights of 2021-10-29 in Amman.
func TestPostgresInsightHistoricalDate(t *testing.T) {
	if os.Getenv("DATAFLUX_TEST_PG_DSN") == "" {
		t.Skip("DATAFLUX_TEST_PG_DSN is not set")
	}
	// Go initializes time.Local once per process. Set TZ before startup so
	// this fixture always exercises both midnights, including on UTC CI hosts.
	if os.Getenv("TZ") != "Asia/Amman" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPostgresInsightHistoricalDate$")
		cmd.Env = append(os.Environ(), "TZ=Asia/Amman")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("Amman date test: %v\n%s", err, output)
		}
		return
	}
	pg := openIntegrationPG(t)
	owner := fmt.Sprintf("insight-date-%d", time.Now().UnixNano())
	stamps := []string{"2021-10-28T20:59:59Z", "2021-10-28T21:00:00Z", "2021-10-28T22:00:00Z", "2021-10-29T22:00:00Z"}
	for i, stamp := range stamps {
		at, err := time.Parse(time.RFC3339, stamp)
		if err != nil {
			t.Fatal(err)
		}
		task := &model.Task{ID: fmt.Sprintf("%s-%d", owner, i), Owner: owner, TaskType: model.TaskTypeInsight, CreatedAt: at, UpdatedAt: at}
		if err := pg.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = pg.DeleteTask(task.ID) })
	}
	for _, day := range []string{"2021-10-28", "2021-10-29"} {
		page, err := pg.QueryInsightTasks(t.Context(), TaskQuery{Admin: true, Owners: []string{owner}, TimeField: "created", FromDate: day, ToDate: day})
		if err != nil {
			t.Fatal(err)
		}
		actual := map[string]bool{}
		for _, item := range page.Items {
			actual[item.Capacity.ID] = true
		}
		for i, stamp := range stamps {
			want := (day == "2021-10-28" && i == 0) || (day == "2021-10-29" && (i == 1 || i == 2))
			if actual[fmt.Sprintf("%s-%d", owner, i)] != want {
				t.Errorf("%s date %s membership differs from Go local date", stamp, day)
			}
		}
	}
}

// A non-admin only sees the insight tasks they own, and the facets only count
// those. Both halves matter: the page query decides the rows, the summary feeds
// the filter chips and the total, so scoping only one of them either hides the
// user's own task or leaks how many tasks everyone else has.
func TestInsightListIsScopedToTheViewer(t *testing.T) {
	t.Run("memory", func(t *testing.T) { checkInsightViewerScope(t, NewMemory()) })
	t.Run("postgres", func(t *testing.T) { checkInsightViewerScope(t, openIntegrationPG(t)) })
}

func checkInsightViewerScope(t *testing.T, st Store) {
	ctx := context.Background()
	at := time.Now().Truncate(time.Second)
	mine := fmt.Sprintf("scope-mine-%d", at.UnixNano())
	theirs := fmt.Sprintf("scope-theirs-%d", at.UnixNano())
	create := func(id, owner string) {
		task := &model.Task{
			ID: id, Name: "export " + id, TaskType: model.TaskTypeInsight,
			Owner: owner, OwnerDisplayName: owner, CreatedAt: at, UpdatedAt: at,
			Status: model.TaskStatusRunning,
		}
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.DeleteTask(id) })
	}
	create(mine, "owner-a")
	create(theirs, "owner-b")

	page, err := st.QueryInsightTasks(ctx, TaskQuery{
		Admin: false, ViewerOwners: []string{"owner-a"}, Limit: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || page.Items[0].Capacity == nil || page.Items[0].Capacity.ID != mine {
		t.Fatalf("items = %+v, want only %s", page.Items, mine)
	}
	if page.Total != 1 {
		t.Fatalf("total = %d, want 1 (only the viewer's own task)", page.Total)
	}
	if got := page.Summary.Total; got != 1 {
		t.Fatalf("summary total = %d, want 1", got)
	}
	for _, facet := range page.Summary.Owners {
		if facet.Value == "owner-b" {
			t.Fatalf("owner facet leaked another owner: %+v", page.Summary.Owners)
		}
	}

	// An admin sees both.
	admin, err := st.QueryInsightTasks(ctx, TaskQuery{Admin: true, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	var seen int
	for _, item := range admin.Items {
		if item.Capacity != nil && (item.Capacity.ID == mine || item.Capacity.ID == theirs) {
			seen++
		}
	}
	if seen != 2 {
		t.Fatalf("admin saw %d of the two tasks", seen)
	}
}

// Mixed capacity/manifest insight rows must show identical status ranges in
// both Store implementations. Selecting a status narrows Total and the page
// only; every other filter still narrows the range the tabs are built from.
func TestInsightStatusRangeParity(t *testing.T) {
	now := time.Date(2026, 10, 14, 1, 0, 0, 0, time.UTC)
	prefix := fmt.Sprintf("insight-range-%d-", time.Now().UnixNano())
	seed := func(t *testing.T, st Store, p string) {
		t.Helper()
		for _, task := range []*model.Task{
			{ID: p + "cap-done-a", Owner: p + "owner-a", TaskType: model.TaskTypeInsight, Status: model.TaskStatusCompleted, Priority: 1},
			{ID: p + "cap-done-b", Owner: p + "owner-b", TaskType: model.TaskTypeInsight, Status: model.TaskStatusCompleted},
			{ID: p + "cap-run", Owner: p + "owner-a", TaskType: model.TaskTypeInsight, Status: model.TaskStatusRunning},
			{ID: p + "cap-cancel", Owner: p + "owner-a", TaskType: model.TaskTypeInsight, Status: model.TaskStatusCanceled},
		} {
			task.CreatedAt, task.UpdatedAt = now, now
			if err := st.CreateTask(task); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = st.DeleteTask(task.ID) })
		}
		for _, manifest := range []*model.DiffManifestTask{
			{ID: p + "exp-done-a", Owner: p + "owner-a", Status: model.DiffManifestCompleted, ListType: model.DiffManifestListTypeAll},
			{ID: p + "export-a", Owner: p + "owner-a", Status: model.DiffManifestListing, ListType: model.DiffManifestListTypeAll},
			{ID: p + "diff-failed-a", Owner: p + "owner-a", DestinationFS: "dst:/out", Status: model.DiffManifestFailed, ListType: model.DiffManifestListTypeAll},
			{ID: p + "diff-wait-a", Owner: p + "owner-b", DestinationFS: "dst:/out", Status: model.DiffManifestPending, ListType: model.DiffManifestListTypeAll},
		} {
			manifest.CreatedAt, manifest.UpdatedAt = now, now
			if err := st.CreateDiffManifestTask(manifest); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = st.DeleteDiffManifestTask(manifest.ID) })
		}
	}
	type tc struct {
		name        string
		statuses    []string
		admin       bool
		ownerA      bool
		scope       string
		search      string
		counts      bool
		total       int
		statusTotal int
		rangeCounts map[string]int
	}
	// Phase counts before the API folds canceled into failed:
	// completed 3, scanning 2, canceled 1, failed 1, waiting 1.
	all := map[string]int{"completed": 3, "scanning": 2, "canceled": 1, "failed": 1, "waiting": 1}
	ownerA := map[string]int{"completed": 2, "scanning": 2, "canceled": 1, "failed": 1}
	cases := []tc{
		{name: "unfiltered without counts", admin: true, total: 8},
		{name: "unfiltered", admin: true, counts: true, total: 8, statusTotal: 8, rangeCounts: all},
		{name: "completed", admin: true, statuses: []string{"completed"}, counts: true, total: 3, statusTotal: 8, rangeCounts: all},
		{name: "failed includes canceled", admin: true, statuses: []string{"failed"}, counts: true, total: 2, statusTotal: 8, rangeCounts: all},
		{name: "canceled raw", admin: true, statuses: []string{"canceled"}, counts: true, total: 1, statusTotal: 8, rangeCounts: all},
		{name: "scanning", admin: true, statuses: []string{"scanning"}, counts: true, total: 2, statusTotal: 8, rangeCounts: all},
		{name: "waiting", admin: true, statuses: []string{"waiting"}, counts: true, total: 1, statusTotal: 8, rangeCounts: all},
		{name: "running", admin: true, statuses: []string{"running"}, counts: true, total: 0, statusTotal: 8, rangeCounts: all},
		{name: "multi with raw", admin: true, statuses: []string{"completed", "failed", "canceled"}, counts: true, total: 5, statusTotal: 8, rangeCounts: all},
		{name: "ownerA completed", admin: true, statuses: []string{"completed"}, ownerA: true, counts: true, total: 2, statusTotal: 6, rangeCounts: ownerA},
		{name: "ownerA raw pending", admin: true, statuses: []string{"pending"}, ownerA: true, counts: true, total: 0, statusTotal: 6, rangeCounts: ownerA},
		{name: "ownerA export scope completed", admin: true, statuses: []string{"completed"}, ownerA: true, scope: "export", counts: true, total: 1, statusTotal: 2, rangeCounts: map[string]int{"completed": 1, "scanning": 1}},
		{name: "scope diff failed", admin: true, statuses: []string{"failed"}, scope: "diff", counts: true, total: 1, statusTotal: 2, rangeCounts: map[string]int{"failed": 1, "waiting": 1}},
		{name: "search done completed", admin: true, statuses: []string{"completed"}, search: "done", counts: true, total: 3, statusTotal: 3, rangeCounts: map[string]int{"completed": 3}},
		{name: "ownerA viewer completed", admin: false, statuses: []string{"completed"}, ownerA: true, counts: true, total: 2, statusTotal: 6, rangeCounts: ownerA},
	}
	for i, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			responses := map[string]InsightTaskPage{}
			for _, backend := range []struct {
				name string
				open func(*testing.T) Store
			}{
				{"memory", func(t *testing.T) Store { return NewMemory() }},
				{"postgres", func(t *testing.T) Store { return openIntegrationPG(t) }},
			} {
				st := backend.open(t)
				p := fmt.Sprintf("%s%s-%d-", prefix, backend.name, i)
				seed(t, st, p)
				query := TaskQuery{
					Admin: testCase.admin, ViewerOwners: []string{p + "owner-a"},
					Statuses: testCase.statuses, IncludeStatusCounts: testCase.counts, Limit: 10,
				}
				if testCase.scope != "" {
					query.Scopes = []string{testCase.scope}
				}
				if testCase.search != "" {
					query.Search = testCase.search
				} else if testCase.ownerA {
					query.Owners = []string{p + "owner-a"}
				} else {
					// PostgreSQL is shared with other tests; scope to this
					// fixture by its two owners. Manifest IDs do not carry the
					// owner prefix, so a search term cannot do this.
					query.Owners = []string{p + "owner-a", p + "owner-b"}
				}
				page, err := st.QueryInsightTasks(t.Context(), query)
				if err != nil {
					t.Fatal(err)
				}
				if page.Total != testCase.total || len(page.Items) != min(testCase.total, 10) {
					t.Fatalf("%s: total=%d items=%d want=%d", backend.name, page.Total, len(page.Items), testCase.total)
				}
				if !testCase.counts {
					if page.StatusCounts != nil || page.StatusTotal != 0 {
						t.Fatalf("%s: counts populated without request: %+v", backend.name, page.TaskPageCounts)
					}
				} else if page.StatusTotal != testCase.statusTotal || !maps.Equal(page.StatusCounts, testCase.rangeCounts) {
					t.Fatalf("%s: range=%d counts=%v want range=%d counts=%v", backend.name, page.StatusTotal, page.StatusCounts, testCase.statusTotal, testCase.rangeCounts)
				}
				responses[backend.name] = page
			}
			if responses["memory"].Total != responses["postgres"].Total ||
				responses["memory"].StatusTotal != responses["postgres"].StatusTotal ||
				!maps.Equal(responses["memory"].StatusCounts, responses["postgres"].StatusCounts) {
				t.Fatalf("memory=%+v postgres=%+v", responses["memory"].TaskPageCounts, responses["postgres"].TaskPageCounts)
			}
		})
	}
}

// A pure status selection from an admin has no other filter, so the summary
// the list already reads is also the status-ignoring range. Neither the plain
// list request nor include_status_counts may trigger an extra aggregate; only
// a real narrowing filter does.
//
// PostgreSQL is shared with the rest of the package, so nothing here assumes
// the table only holds this fixture: the counts are compared with the same
// request's total, and the fixture is only asserted through lower bounds.
func TestPostgresInsightAdminPureStatusUsesSummary(t *testing.T) {
	base := openIntegrationPG(t)
	now := time.Now().UTC()
	owner := fmt.Sprintf("summary-shortcut-%d", now.UnixNano())
	for _, spec := range []struct {
		id     string
		status model.TaskStatus
	}{
		{owner + "-done-a", model.TaskStatusCompleted},
		{owner + "-done-b", model.TaskStatusCompleted},
		{owner + "-failed", model.TaskStatusFailed},
	} {
		task := &model.Task{ID: spec.id, Owner: owner, TaskType: model.TaskTypeInsight, Status: spec.status, CreatedAt: now, UpdatedAt: now}
		if err := base.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = base.DeleteTask(task.ID) })
	}
	capture := &insightQueryTracer{}
	cfg := base.pool.Config().Copy()
	cfg.ConnConfig.Tracer = capture
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	pg := &PG{pool: pool}
	run := func(q TaskQuery) (InsightTaskPage, int, int, int) {
		t.Helper()
		capture.reset()
		page, err := pg.QueryInsightTasks(t.Context(), q)
		if err != nil {
			t.Fatal(err)
		}
		var rangeQueries, phaseQueries, totalQueries int
		for _, sql := range capture.queries {
			switch {
			case strings.Contains(sql, "SELECT phase, COUNT(*), COUNT(*) FILTER"):
				rangeQueries++
			case strings.Contains(sql, "SELECT phase, COUNT(*)"):
				phaseQueries++
			case strings.Contains(sql, "SELECT COUNT(*) FROM insights"):
				totalQueries++
			}
		}
		return page, rangeQueries, phaseQueries, totalQueries
	}
	statuses := []string{"completed"}
	// Plain list request: no include_status_counts, no extra count query.
	page, ranges, phases, totals := run(TaskQuery{Admin: true, Statuses: statuses, Limit: 10})
	if ranges != 0 || phases != 0 || totals != 0 {
		t.Fatalf("plain pure-status issued extra queries: range=%d phase=%d count=%d", ranges, phases, totals)
	}
	if page.StatusCounts != nil || page.StatusTotal != 0 || page.Total < 2 {
		t.Fatalf("plain pure-status total=%d counts=%v range=%d, want no counts and the fixture's 2 rows", page.Total, page.StatusCounts, page.StatusTotal)
	}
	// Explicitly requested range counts still come from the summary with no
	// second aggregate. Assertions stay relational so rows other tests left in
	// the shared database cannot make this flaky; the exact status-less range
	// is pinned separately by TestInsightStatusRangeParity's owner-scoped case.
	counted, ranges, phases, totals := run(TaskQuery{Admin: true, Statuses: statuses, IncludeStatusCounts: true, Limit: 10})
	if counted.Total != page.Total || counted.Total != counted.StatusCounts["completed"] ||
		ranges != 0 || phases != 0 || totals != 0 {
		t.Fatalf("pure-status counts: total=%d/%d counts=%v queries=%d/%d/%d",
			counted.Total, page.Total, counted.StatusCounts, ranges, phases, totals)
	}
	// The fixture must be reflected: two completed rows, plus one failed row
	// that keeps the range total strictly above the completed count.
	if counted.Total < 2 || counted.StatusCounts["failed"] < 1 || counted.StatusTotal <= counted.Total {
		t.Fatalf("fixture not reflected: total=%d range=%d counts=%v", counted.Total, counted.StatusTotal, counted.StatusCounts)
	}
	// A real narrowing filter must fall back to the range aggregate. This one
	// is owner-scoped, so its absolute totals stay isolated.
	page, ranges, phases, totals = run(TaskQuery{Admin: true, Owners: []string{owner}, Statuses: statuses, IncludeStatusCounts: true, Limit: 10})
	if page.Total != 2 || page.StatusTotal != 3 || ranges != 1 || phases != 0 || totals != 0 {
		t.Fatalf("owner+status: total=%d range=%d queries range=%d phase=%d count=%d", page.Total, page.StatusTotal, ranges, phases, totals)
	}
}

type insightQueryTracer struct {
	queries []string
}

func (tracer *insightQueryTracer) reset() { tracer.queries = nil }

func (tracer *insightQueryTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	tracer.queries = append(tracer.queries, data.SQL)
	return ctx
}

func (tracer *insightQueryTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
