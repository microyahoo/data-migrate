package store

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/util"
)

// Exactly one field is populated for a user-created insight workflow.
type InsightListItem struct {
	Capacity *model.Task
	Manifest *model.DiffManifestTask
}

type InsightTaskPage struct {
	TaskPageCounts
	Items   []InsightListItem
	Summary TaskSummary
}

const insightIndexSQL = `WITH insights AS (
	SELECT id, name, owner, owner_display_name, source_fs, destination_fs, created_at, updated_at,
	       priority, 'capacity' AS kind, status,
	       CASE WHEN status IN ('pending','importing') THEN 'waiting'
	            WHEN status='running' AND NOT EXISTS (SELECT 1 FROM shards WHERE task_id=tasks.id) THEN 'scanning'
	            WHEN status='running' AND NOT EXISTS (SELECT 1 FROM shards WHERE task_id=tasks.id
	                 AND status IN ('assigned','dispatched','running','unknown','succeeded','failed','canceled','interrupted')) THEN 'waiting'
	            ELSE status END AS phase
	FROM tasks WHERE task_type='insight'
	UNION ALL
	SELECT id, name, owner, owner_display_name, source_fs, destination_fs, created_at, updated_at,
	       0, CASE WHEN destination_fs ~ '[^[:space:]]' THEN 'diff' ELSE 'export' END,
	       CASE WHEN status IN ('pending','completed','failed','canceling','canceled') THEN status ELSE 'running' END,
	       CASE WHEN status='listing' THEN 'scanning' WHEN status='pending' THEN 'waiting'
	            WHEN status IN ('completed','failed','canceling','canceled') THEN status ELSE 'running' END
	FROM diff_manifest_tasks WHERE parent_task_id='' AND name NOT LIKE 'internal precheck:%'
) `

// insightDateCutoff returns the first local day whose YYYY-MM-DD label is
// >= bound (or > bound for an inclusive upper limit). Find the civil day
// first, then apply Go's zone rules for that date, including historical DST.
func insightDateCutoff(bound string, upper bool, loc *time.Location) time.Time {
	day, err := time.Parse(time.DateOnly, bound)
	if err != nil {
		// Older callers may pass prefixes or arbitrary strings. ISO date
		// labels sort chronologically across the four-digit API year range.
		first := time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC)
		end := first.AddDate(10000, 0, 0)
		days := int((end.Unix() - first.Unix()) / 86400)
		index := sort.Search(days, func(i int) bool {
			return first.AddDate(0, 0, i).Format(time.DateOnly) >= bound
		})
		day = first.AddDate(0, 0, index)
	} else if upper {
		day = day.AddDate(0, 0, 1)
	}
	y, m, d := day.Date()
	cutoff := time.Date(y, m, d, 0, 0, 0, 0, loc)
	// In a midnight DST gap, Date may normalize into the previous day.
	cy, cm, cd := cutoff.Date()
	if time.Date(cy, cm, cd, 0, 0, 0, 0, time.UTC).Before(day) {
		_, next := cutoff.ZoneBounds()
		if !next.IsZero() {
			return next
		}
	}
	// Midnight can occur twice. Check whether the preceding zone interval
	// contains the same wall-clock midnight with its earlier UTC offset.
	start, _ := cutoff.ZoneBounds()
	if !start.IsZero() {
		_, offset := start.Add(-time.Nanosecond).Zone()
		earlier := day.Add(-time.Duration(offset) * time.Second).In(loc)
		_, actualOffset := earlier.Zone()
		if earlier.Before(cutoff) && actualOffset == offset {
			return earlier
		}
	}
	return cutoff
}

// insightStatusMatchSQL renders the phase predicate for an insight status
// filter against the merged insights CTE. The caller supplies the argument
// list so a range query can add its own placeholders before this fragment.
func insightStatusMatchSQL(statuses []string, args *[]any) string {
	*args = append(*args, normalizedStatuses(statuses))
	index := len(*args)
	return fmt.Sprintf("(phase=ANY($%d::text[]) OR (status<>'running' AND status=ANY($%d::text[])))", index, index)
}

// insightAdminStatusOnly reports whether the global summary already is the
// status-ignoring range: an admin asking for statuses and nothing else. In that
// case Total (and the optional range counts) can come from the summary that
// list reads anyway, with no extra aggregate over the union.
func insightAdminStatusOnly(q TaskQuery) bool {
	if !q.Admin || len(q.Statuses) == 0 || q.MineOnly {
		return false
	}
	if len(q.Priorities) > 0 || len(q.Owners) > 0 || len(q.Scopes) > 0 ||
		len(q.SourceRegions) > 0 || len(q.DestinationRegions) > 0 || q.Search != "" {
		return false
	}
	if q.TimeField != "" && (q.FromDate != "" || q.ToDate != "") {
		return false
	}
	for _, status := range normalizedStatuses(q.Statuses) {
		switch status {
		case "waiting", "running", "scanning", "completed", "failed", "canceled":
		default:
			// Raw statuses such as pending match only part of a summary phase.
			return false
		}
	}
	return true
}

// insightStatusTotal sums the selected summary phases. Callers restrict the
// selection to displayed phases, with "failed" normalized to include canceled.
// It is the filtered Total for the admin-only shortcut.
func insightStatusTotal(counts map[string]int, statuses []string) int {
	selected := normalizedStatuses(statuses)
	total := 0
	for phase, count := range counts {
		if containsString(selected, phase) {
			total += count
		}
	}
	return total
}

func insightWhere(q TaskQuery) (string, []any) {
	var args []any
	var terms []string
	add := func(expr string, value any) {
		args = append(args, value)
		terms = append(terms, fmt.Sprintf(expr, len(args)))
	}
	// Visibility first, so its argument is $1 and every later filter keeps its
	// numbering. A non-admin only sees tasks they own: insight manifests cannot
	// be published, so unlike sync tasks there is no public branch.
	if !q.Admin {
		add("owner=ANY($%d::text[])", q.ViewerOwners)
	}
	statuses := append([]string(nil), q.Statuses...)
	if len(statuses) > 0 {
		terms = append(terms, insightStatusMatchSQL(statuses, &args))
	}
	for _, filter := range []struct {
		column string
		values []string
	}{
		{"priority::text", q.Priorities}, {"owner", q.Owners}, {"kind", q.Scopes},
		{taskRegionSQL("source_fs"), q.SourceRegions}, {taskRegionSQL("destination_fs"), q.DestinationRegions},
	} {
		if len(filter.values) > 0 {
			add(filter.column+"=ANY($%d::text[])", filter.values)
		}
	}
	if q.MineOnly {
		add("owner=ANY($%d::text[])", q.ViewerOwners)
	}
	if q.Search != "" {
		add("(name ILIKE $%[1]d OR id ILIKE $%[1]d)", "%"+escapeLike(q.Search)+"%")
	}
	if q.TimeField != "" && (q.FromDate != "" || q.ToDate != "") {
		column := "updated_at"
		if q.TimeField == "created" {
			column = "created_at"
		}
		// Match the date displayed by the server, including daylight-saving
		// transitions. A non-date bound retains the legacy lexical comparison.
		for _, bound := range []struct {
			value string
			end   bool
		}{{q.FromDate, false}, {q.ToDate, true}} {
			if bound.value == "" {
				continue
			}
			cutoff := insightDateCutoff(bound.value, bound.end, time.Local)
			if bound.end {
				add(column+" < $%d", cutoff)
			} else {
				add(column+" >= $%d", cutoff)
			}
		}
	}
	if len(terms) == 0 {
		return "", nil
	}
	where := " WHERE " + strings.Join(terms, " AND ")
	return where, args
}

func (p *PG) QueryInsightTasks(ctx context.Context, q TaskQuery) (InsightTaskPage, error) {
	page := InsightTaskPage{Items: []InsightListItem{}}
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return InsightTaskPage{}, err
	}
	defer tx.Rollback(ctx)
	// insightWhere returns a clause already prefixed with " WHERE ", while the
	// summary splices the condition into its own CTE.
	scope := TaskQuery{Admin: q.Admin, ViewerOwners: q.ViewerOwners}
	if q.InsightFacetsOnly {
		scope = q
	}
	visibility, visibilityArgs := insightWhere(scope)
	page.Summary, err = summarizeInsightTasks(ctx, tx, strings.TrimPrefix(visibility, " WHERE "), visibilityArgs)
	if err != nil {
		return InsightTaskPage{}, err
	}
	if q.InsightFacetsOnly {
		return page, nil
	}
	where, args := insightWhere(q)
	page.Total = page.Summary.Total
	if insightAdminStatusOnly(q) {
		page.Total = insightStatusTotal(page.Summary.Statuses, q.Statuses)
		if q.IncludeStatusCounts {
			page.StatusCounts = make(map[string]int, len(page.Summary.Statuses))
			for phase, count := range page.Summary.Statuses {
				page.StatusCounts[phase] = count
			}
			page.StatusTotal = page.Summary.Total
		}
	} else if q.IncludeStatusCounts && len(q.Statuses) > 0 {
		// No projection fence is needed here (unlike the task query): the union
		// is expanded into an Append whose target list computes phase once, and
		// the status FILTER reads that output. Verified with EXPLAIN ANALYZE.
		rangeQuery := q
		rangeQuery.Statuses = nil
		rangeWhere, rangeArgs := insightWhere(rangeQuery)
		matchArgs := append([]any{}, rangeArgs...)
		statusMatch := insightStatusMatchSQL(q.Statuses, &matchArgs)
		page.TaskPageCounts, err = countTaskRangePhases(ctx, tx,
			insightIndexSQL+"SELECT phase, COUNT(*), COUNT(*) FILTER (WHERE "+statusMatch+") FROM insights"+rangeWhere+" GROUP BY phase",
			matchArgs)
	} else if q.IncludeStatusCounts && where != "" {
		var counts TaskPageCounts
		counts, err = countTaskPhases(ctx, tx, insightIndexSQL+"SELECT phase, COUNT(*) FROM insights"+where+" GROUP BY phase", args)
		counts.StatusTotal = counts.Total
		page.TaskPageCounts = counts
	} else if q.IncludeStatusCounts {
		page.StatusCounts = page.Summary.Statuses
		page.StatusTotal = page.Summary.Total
	} else if where != "" {
		err = tx.QueryRow(ctx, insightIndexSQL+"SELECT COUNT(*) FROM insights"+where, args...).Scan(&page.Total)
	}
	if err != nil {
		return InsightTaskPage{}, err
	}
	if max(q.Offset, 0) >= page.Total {
		return page, tx.Commit(ctx)
	}
	limit := q.Limit
	if limit <= 0 || limit > 100 {
		limit = 100
	}
	pageSQL := fmt.Sprintf(" ORDER BY created_at DESC,id DESC,kind LIMIT $%d OFFSET $%d", len(args)+1, len(args)+2)
	rows, err := tx.Query(ctx, insightIndexSQL+"SELECT id,kind FROM insights"+where+pageSQL, append(args, limit, max(0, q.Offset))...)
	if err != nil {
		return InsightTaskPage{}, err
	}
	type pageKey struct{ ID, Kind string }
	keys, err := pgx.CollectRows(rows, pgx.RowToStructByPos[pageKey])
	if err != nil {
		return InsightTaskPage{}, err
	}
	page.Items = make([]InsightListItem, len(keys))
	var capacities, manifests []string
	capPos, manifestPos := map[string]int{}, map[string]int{}
	for i, key := range keys {
		if key.Kind == "capacity" {
			capacities = append(capacities, key.ID)
			capPos[key.ID] = i
		} else {
			manifests = append(manifests, key.ID)
			manifestPos[key.ID] = i
		}
	}
	if len(capacities) > 0 {
		rows, err := tx.Query(ctx, "SELECT "+taskLiveSummaryColumns+" FROM tasks"+taskLiveShardCountsJoin+" WHERE id=ANY($1::text[])", capacities)
		if err != nil {
			return InsightTaskPage{}, err
		}
		for rows.Next() {
			t, err := scanTaskFieldsWithCount(rows.Scan, true)
			if err != nil {
				rows.Close()
				return InsightTaskPage{}, err
			}
			page.Items[capPos[t.ID]].Capacity = t
		}
		if err := rows.Err(); err != nil {
			return InsightTaskPage{}, err
		}
	}
	if len(manifests) > 0 {
		rows, err := tx.Query(ctx, "SELECT "+diffManifestTaskColumns+" FROM diff_manifest_tasks WHERE id=ANY($1::text[])", manifests)
		if err != nil {
			return InsightTaskPage{}, err
		}
		for rows.Next() {
			m, err := scanDiffManifestTask(rows)
			if err != nil {
				rows.Close()
				return InsightTaskPage{}, err
			}
			page.Items[manifestPos[m.ID]].Manifest = m
		}
		if err := rows.Err(); err != nil {
			return InsightTaskPage{}, err
		}
	}
	return page, tx.Commit(ctx)
}

func summarizeInsightTasks(ctx context.Context, tx pgx.Tx, filter string, filterArgs []any) (TaskSummary, error) {
	s := newTaskSummary()
	// An admin has no visibility predicate, and a bare WHERE would be a syntax
	// error; the clause is spliced in whole or not at all.
	visible := ""
	if filter != "" {
		visible = "WHERE " + filter
	}
	rows, err := tx.Query(ctx, insightIndexSQL+`, regions AS MATERIALIZED (
		SELECT name,params::jsonb->>'dm_region' AS region FROM remotes
	), visible AS MATERIALIZED (
		SELECT kind, phase, priority, owner, owner_display_name, created_at, id, src.region AS src, dst.region AS dst FROM (SELECT * FROM insights `+visible+`) filtered
		LEFT JOIN regions src ON position(':' in source_fs)>1 AND src.name=split_part(source_fs,':',1)
		LEFT JOIN regions dst ON position(':' in destination_fs)>1 AND dst.name=split_part(destination_fs,':',1)
	)
	SELECT dimension,value,label,n FROM (
	SELECT d.dimension,d.value,'' AS label,count(*) AS n,NULL::timestamptz AS recent,NULL::text AS last_id,NULL::text AS last_kind FROM visible
	CROSS JOIN LATERAL (VALUES ('scope',kind),('status',phase),('priority',priority::text),
		('source',src),('destination',dst)) d(dimension,value)
	WHERE d.value<>'' GROUP BY d.dimension,d.value
	UNION ALL SELECT 'owner',owner,label,n,created_at,id,kind FROM (
		SELECT DISTINCT ON (owner) owner,coalesce(nullif(owner_display_name,''),owner) AS label,
			count(*) OVER (PARTITION BY owner) AS n,created_at,id,kind
		FROM visible WHERE owner<>'' ORDER BY owner,created_at DESC,id DESC,kind
	) owners) facets ORDER BY recent DESC NULLS LAST,last_id DESC,last_kind`, filterArgs...)
	if err != nil {
		return s, err
	}
	defer rows.Close()
	for rows.Next() {
		var dimension, value, label string
		var n int
		if err := rows.Scan(&dimension, &value, &label, &n); err != nil {
			return s, err
		}
		switch dimension {
		case "scope":
			s.Scopes[value] = n
			s.Total += n
		case "status":
			s.Statuses[value] = n
		case "priority":
			s.Priorities[value] = n
		case "source":
			s.SourceRegions[value] = n
		case "destination":
			s.DestinationRegions[value] = n
		case "owner":
			s.Owners = append(s.Owners, TaskFacet{Value: value, Label: label, Count: n})
		}
	}
	return s, rows.Err()
}

// memoryInsight is the in-memory equivalent of one narrow row in insights.
type memoryInsight struct {
	item        InsightListItem
	task        *model.Task
	kind, phase string
}

func (m *Memory) insightRows() []memoryInsight {
	var rows []memoryInsight
	counts := m.liveTaskShardCounts()
	for _, t := range m.tasks {
		if t.TaskType != model.TaskTypeInsight {
			continue
		}
		task := *t
		if task.Status == model.TaskStatusRunning || task.Status == model.TaskStatusCanceling {
			c := counts[t.ID]
			task.ShardsTotal, task.ShardsDone, task.ShardsRunning, task.ShardsFailed = c.total, c.done, c.running, c.failed
		}
		task.FilterPathsCount = len(task.FilterPaths)
		task.FilterPaths = nil
		phase := string(task.Status)
		switch {
		case task.Status == model.TaskStatusImporting || task.Status == model.TaskStatusPending:
			phase = "waiting"
		case task.Status == model.TaskStatusRunning && task.ShardsTotal == 0:
			phase = "scanning"
		case task.Status == model.TaskStatusRunning && task.ShardsDone+task.ShardsRunning+task.ShardsFailed == 0:
			phase = "waiting"
		}
		rows = append(rows, memoryInsight{InsightListItem{Capacity: &task}, &task, "capacity", phase})
	}
	for _, d := range m.diffManifestTasks {
		if d.ParentTaskID != "" || strings.HasPrefix(d.Name, "internal precheck:") {
			continue
		}
		kind := "export"
		if strings.TrimSpace(d.DestinationFS) != "" {
			kind = "diff"
		}
		t := &model.Task{ID: d.ID, Name: d.Name, Owner: d.Owner, OwnerDisplayName: d.OwnerDisplayName, CreatedAt: d.CreatedAt, UpdatedAt: d.UpdatedAt, SourceFS: d.SourceFS, DestinationFS: d.DestinationFS, Status: model.TaskStatusRunning}
		phase := "running"
		switch d.Status {
		case model.DiffManifestListing:
			phase = "scanning"
		case model.DiffManifestPending:
			t.Status = model.TaskStatusPending
			phase = "waiting"
		case model.DiffManifestCompleted, model.DiffManifestCanceled, model.DiffManifestCanceling, model.DiffManifestFailed:
			t.Status = model.TaskStatus(d.Status)
			phase = string(d.Status)
		}
		rows = append(rows, memoryInsight{InsightListItem{Manifest: d}, t, kind, phase})
	}
	sort.Slice(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		if !a.task.CreatedAt.Equal(b.task.CreatedAt) {
			return a.task.CreatedAt.After(b.task.CreatedAt)
		}
		if a.task.ID != b.task.ID {
			return a.task.ID > b.task.ID
		}
		return a.kind < b.kind
	})
	return rows
}

func (m *Memory) QueryInsightTasks(ctx context.Context, q TaskQuery) (InsightTaskPage, error) {
	if err := ctx.Err(); err != nil {
		return InsightTaskPage{}, err
	}
	page := InsightTaskPage{Items: []InsightListItem{}}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if q.IncludeStatusCounts {
		page.StatusCounts = make(map[string]int)
	}
	rows := m.insightRows()
	// Same visibility rule as the SQL path: a non-admin sees only their own
	// rows, and the summary counts only those, or the facets would leak how many
	// tasks other people have.
	visible := rows
	if !q.Admin {
		visible = make([]memoryInsight, 0, len(rows))
		for _, row := range rows {
			if containsString(q.ViewerOwners, row.task.Owner) {
				visible = append(visible, row)
			}
		}
	}
	var filtered []memoryInsight
	if !q.InsightFacetsOnly {
		page.Summary = m.summarizeInsightRows(visible)
	}
	limit := q.Limit
	if limit <= 0 || limit > 100 {
		limit = 100
	}
	for _, row := range visible {
		t := row.task
		if q.MineOnly && !containsString(q.ViewerOwners, t.Owner) {
			continue
		}
		if len(q.Scopes) > 0 && !containsString(q.Scopes, row.kind) {
			continue
		}
		if len(q.Owners) > 0 && !containsString(q.Owners, t.Owner) || len(q.Priorities) > 0 && !containsString(q.Priorities, strconv.Itoa(t.Priority)) {
			continue
		}
		if len(q.SourceRegions) > 0 && !containsString(q.SourceRegions, m.taskRegion(t.SourceFS)) || len(q.DestinationRegions) > 0 && !containsString(q.DestinationRegions, m.taskRegion(t.DestinationFS)) {
			continue
		}
		if q.TimeField != "" {
			ts := t.CreatedAt
			if q.TimeField != "created" {
				ts = t.UpdatedAt
			}
			date := ts.Format("2006-01-02")
			if q.FromDate != "" && date < q.FromDate || q.ToDate != "" && date > q.ToDate {
				continue
			}
		}
		needle := strings.ToLower(q.Search)
		if needle != "" && !strings.Contains(strings.ToLower(t.ID), needle) && !strings.Contains(strings.ToLower(t.Name), needle) {
			continue
		}
		// Everything above is the non-status range. Count it before the
		// status filter narrows the actual page; page.Total must keep
		// meaning only the filtered rows because the pagination early-stop
		// below is driven by it.
		if page.StatusCounts != nil {
			page.StatusCounts[row.phase]++
			page.StatusTotal++
		}
		if !matchesStatuses(row.phase, t.Status, q.Statuses) {
			continue
		}
		if q.InsightFacetsOnly {
			filtered = append(filtered, row)
			continue
		}
		if page.Total >= q.Offset && len(page.Items) < limit {
			item := row.item
			if item.Capacity != nil {
				item.Capacity = cloneTask(item.Capacity)
			} else {
				item.Manifest = util.MustDeepCopy(item.Manifest)
			}
			page.Items = append(page.Items, item)
		}
		page.Total++
	}
	if q.InsightFacetsOnly {
		page.Summary = m.summarizeInsightRows(filtered)
	}
	return page, nil
}

func (m *Memory) summarizeInsightRows(rows []memoryInsight) TaskSummary {
	s := newTaskSummary()
	owners := map[string]int{}
	for _, row := range rows {
		t := row.task
		s.Total++
		s.Statuses[row.phase]++
		s.Scopes[row.kind]++
		s.Priorities[strconv.Itoa(t.Priority)]++
		if region := m.taskRegion(t.SourceFS); region != "" {
			s.SourceRegions[region]++
		}
		if region := m.taskRegion(t.DestinationFS); region != "" {
			s.DestinationRegions[region]++
		}
		if t.Owner != "" {
			i, ok := owners[t.Owner]
			if !ok {
				label := t.OwnerDisplayName
				if label == "" {
					label = t.Owner
				}
				i = len(s.Owners)
				owners[t.Owner] = i
				s.Owners = append(s.Owners, TaskFacet{Value: t.Owner, Label: label})
			}
			s.Owners[i].Count++
		}
	}
	return s
}
