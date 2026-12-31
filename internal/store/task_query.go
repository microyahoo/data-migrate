package store

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/microyahoo/dataflux/internal/model"
)

type TaskQuery struct {
	InsightFacetsOnly   bool // Aggregate the filtered insight union without fetching page rows.
	IncludeStatusCounts bool
	// CountsOnly asks SummarizeTasks for Total, Active and ByType only.
	CountsOnly   bool
	Admin        bool
	ViewerOwners []string
	TaskType     string
	Statuses     []string
	Priorities   []string
	Owners       []string
	MineOnly     bool
	Scopes       []string
	// Flags filters by badge property: scheduled, dry_run, public. Values are
	// ORed, so a task matches when it carries at least one. The API layer
	// validates the vocabulary; unknown values here simply match nothing.
	Flags              []string
	SourceRegions      []string
	DestinationRegions []string
	Search             string
	TimeField          string
	From               *time.Time
	To                 *time.Time
	FromDate           string
	ToDate             string
	Offset             int
	Limit              int
}

type TaskFacet struct {
	Value string `json:"value"`
	Label string `json:"label"`
	Count int    `json:"count"`
}

type TaskSummary struct {
	Total      int            `json:"total"`
	Active     int            `json:"active"`
	ByType     map[string]int `json:"by_type"`
	Statuses   map[string]int `json:"statuses"`
	Priorities map[string]int `json:"priorities"`
	Owners     []TaskFacet    `json:"owners"`
	Scopes     map[string]int `json:"scopes"`
	// Flags counts badge properties: scheduled, dry_run, public. A task can
	// contribute to more than one flag, so these do not sum to Total.
	Flags              map[string]int `json:"flags"`
	SourceRegions      map[string]int `json:"source_regions"`
	DestinationRegions map[string]int `json:"destination_regions"`
}

func newTaskSummary() TaskSummary {
	return TaskSummary{
		ByType: map[string]int{}, Statuses: map[string]int{}, Priorities: map[string]int{},
		Owners: []TaskFacet{}, Scopes: map[string]int{}, Flags: map[string]int{}, SourceRegions: map[string]int{}, DestinationRegions: map[string]int{},
	}
}

const taskPhaseSQL = `CASE
	WHEN status IN ('pending','importing') THEN 'waiting'
	WHEN status='running' AND task_type='insight'
	  AND NOT EXISTS (SELECT 1 FROM shards WHERE task_id=tasks.id) THEN 'scanning'
	WHEN status='running'
	  AND EXISTS (SELECT 1 FROM shards WHERE task_id=tasks.id)
	  AND NOT EXISTS (SELECT 1 FROM shards WHERE task_id=tasks.id AND status IN ('assigned','dispatched','running','unknown','succeeded','failed','canceled','interrupted'))
	  AND (NOT manifest_mode OR (manifest_shards>0 AND manifest_shards=(SELECT COUNT(*) FROM shards WHERE task_id=tasks.id))) THEN 'waiting'
	ELSE status END`

// taskLiveShardCountsJoin is built once from the model status sets. Treat it as
// immutable: it is concatenated into query text, not reset per call.
var taskLiveShardCountsJoin = ` LEFT JOIN LATERAL (
	SELECT COUNT(*) AS total,
	  COUNT(*) FILTER (WHERE status='succeeded') AS done,
	  COUNT(*) FILTER (WHERE status IN (` + model.ShardStatusSQLList(model.ActiveShardStatuses()) + `)) AS running,
	  COUNT(*) FILTER (WHERE status IN ('failed','canceled','interrupted')) AS failed
	FROM shards WHERE task_id=tasks.id AND tasks.status IN ('running','canceling')
) current_shards ON tasks.status IN ('running','canceling')`

var taskLiveSummaryColumns = strings.Replace(taskSummaryColumns,
	"shards_total, shards_done, shards_running, shards_failed",
	"COALESCE(current_shards.total, tasks.shards_total), COALESCE(current_shards.done, tasks.shards_done), COALESCE(current_shards.running, tasks.shards_running), COALESCE(current_shards.failed, tasks.shards_failed)", 1)

const taskScopeSQL = `CASE WHEN manifest_mode OR filter_type IN ('file_list','dir_list') THEN 'manifest' ELSE 'all' END`

// taskFlagSQL maps a badge flag to the predicate that selects tasks wearing it.
// The second return value is false for an unknown flag, which the caller treats
// as "matches nothing" rather than an error so a stale client stays usable.
func taskFlagSQL(flag string) (string, bool) {
	switch flag {
	case "scheduled":
		return `schedule <> ''`, true
	case "dry_run":
		return `dry_run`, true
	case "public":
		return `is_public`, true
	}
	return "", false
}

func taskRegionSQL(column string) string {
	return `COALESCE((SELECT params::jsonb->>'dm_region' FROM remotes WHERE name=CASE WHEN position(':' in ` + column + `)>1 THEN split_part(` + column + `,':',1) ELSE '' END), '')`
}

func taskWhere(query TaskQuery) (string, []any) {
	conditions := []string{"TRUE"}
	args := []any{}
	add := func(expression string, value any) {
		args = append(args, value)
		conditions = append(conditions, fmt.Sprintf(expression, len(args)))
	}
	if !query.Admin {
		add(`(task_type IN ('','sync','landing') AND (is_public OR (owner<>'' AND owner=ANY($%d::text[]))))`, query.ViewerOwners)
	}
	if query.TaskType != "" {
		if query.TaskType == "sync" {
			add(`task_type=ANY($%d::text[])`, []string{"sync", ""})
		} else {
			add(`task_type=$%d`, query.TaskType)
		}
	}
	if len(query.Statuses) > 0 {
		conditions = append(conditions, taskStatusMatchSQL(query.Statuses, taskPhaseSQL, &args))
	}
	if len(query.Priorities) > 0 {
		add(`priority::text=ANY($%d::text[])`, query.Priorities)
	}
	if len(query.Owners) > 0 {
		add(`owner=ANY($%d::text[])`, query.Owners)
	}
	if query.MineOnly {
		add(`(owner<>'' AND owner=ANY($%d::text[]))`, query.ViewerOwners)
	}
	if len(query.Scopes) > 0 {
		add(`(`+taskScopeSQL+`)=ANY($%d::text[])`, query.Scopes)
	}
	// Badge flags are ORed: selecting "scheduled" and "public" returns tasks
	// carrying either badge, which is what a multi-select chip UI implies.
	if len(query.Flags) > 0 {
		terms := make([]string, 0, len(query.Flags))
		for _, flag := range query.Flags {
			if expression, ok := taskFlagSQL(flag); ok {
				terms = append(terms, expression)
			}
		}
		if len(terms) > 0 {
			conditions = append(conditions, `(`+strings.Join(terms, " OR ")+`)`)
		}
	}
	if len(query.SourceRegions) > 0 {
		add(taskRegionSQL("source_fs")+`=ANY($%d::text[])`, query.SourceRegions)
	}
	if len(query.DestinationRegions) > 0 {
		add(taskRegionSQL("destination_fs")+`=ANY($%d::text[])`, query.DestinationRegions)
	}
	if search := strings.TrimSpace(query.Search); search != "" {
		args = append(args, "%"+escapeLike(search)+"%")
		conditions = append(conditions, fmt.Sprintf(`(tasks.name ILIKE $%d OR tasks.id ILIKE $%d)`, len(args), len(args)))
	}
	column := "tasks.created_at"
	if query.TimeField == "finished" {
		column = "tasks.updated_at"
	}
	if query.From != nil {
		add(column+` >= $%d`, *query.From)
	}
	if query.To != nil {
		add(column+` < $%d`, *query.To)
	}
	if query.FromDate != "" {
		add(`to_char(`+column+` AT TIME ZONE 'UTC', 'YYYY-MM-DD') COLLATE "C" >= $%d`, query.FromDate)
	}
	if query.ToDate != "" {
		add(`to_char(`+column+` AT TIME ZONE 'UTC', 'YYYY-MM-DD') COLLATE "C" <= $%d`, query.ToDate)
	}
	return " WHERE " + strings.Join(conditions, " AND "), args
}

func (p *PG) GetTaskSummary(id string) (*model.Task, bool) {
	return p.GetTaskSummaryContext(context.Background(), id)
}

func (storage *PG) GetTaskSummaryContext(ctx context.Context, id string) (*model.Task, bool) {
	columns := strings.Replace(taskLiveSummaryColumns, "'[]'::text", "CASE WHEN filter_paths_count<=100 AND octet_length(filter_paths)<=65536 THEN filter_paths ELSE '[]' END", 1)
	task, err := scanTaskFieldsWithCount(storage.pool.QueryRow(ctx, `SELECT `+columns+` FROM tasks`+taskLiveShardCountsJoin+` WHERE id=$1`, id).Scan, true)
	return task, err == nil
}

func (p *PG) ListTaskFilterPaths(ctx context.Context, id string, offset, limit int) ([]string, error) {
	var raw []byte
	err := p.pool.QueryRow(ctx, `SELECT COALESCE(jsonb_agg(entry ORDER BY ordinal), '[]'::jsonb)
		FROM (SELECT entry, ordinal FROM tasks,
		LATERAL jsonb_array_elements_text(CASE WHEN jsonb_typeof(filter_paths::jsonb)='array' THEN filter_paths::jsonb ELSE '[]'::jsonb END)
		WITH ORDINALITY AS paths(entry, ordinal)
		WHERE tasks.id=$1 ORDER BY ordinal LIMIT $2 OFFSET $3) page`, id, limit, offset).Scan(&raw)
	if err != nil {
		return nil, err
	}
	var paths []string
	err = json.Unmarshal(raw, &paths)
	return paths, err
}

type TaskPageCounts struct {
	Total int
	// StatusTotal is the number of tasks matching every non-status filter.
	// It is populated only when IncludeStatusCounts is true.
	StatusTotal int
	// StatusCounts groups StatusTotal by derived phase. The task's status
	// filter does not participate, so the counts keep every status tab usable.
	StatusCounts map[string]int
}

// taskStatusMatchSQL renders the lifecycle predicate for a status filter
// against a phase expression and the status column. Derived phases are
// matched directly; raw non-running statuses may still match by their stored
// value (including failed meaning failed plus canceled). The caller owns the
// argument list because the same filter is needed both in a WHERE clause and
// inside a FILTER aggregate over a projected phase, with different placeholders.
func taskStatusMatchSQL(statuses []string, phaseExpr string, args *[]any) string {
	*args = append(*args, normalizedStatuses(statuses))
	index := len(*args)
	return fmt.Sprintf(`((`+phaseExpr+`)=ANY($%d::text[]) OR (status<>'running' AND status=ANY($%d::text[])))`, index, index)
}

// normalizedStatuses expands the one status alias the UI keeps: "failed"
// also matches canceled tasks. Both SQL predicates and in-memory filtering go
// through this helper so the rule cannot drift between backends.
func normalizedStatuses(statuses []string) []string {
	normalized := append([]string(nil), statuses...)
	if containsString(normalized, "failed") && !containsString(normalized, "canceled") {
		normalized = append(normalized, "canceled")
	}
	return normalized
}

// countTaskPhases counts the filtered set before pagination. Its group totals
// also supply the exact page total, including phases without a dashboard pill.
func countTaskPhases(ctx context.Context, tx pgx.Tx, sql string, args []any) (TaskPageCounts, error) {
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return TaskPageCounts{}, err
	}
	defer rows.Close()
	counts := TaskPageCounts{StatusCounts: make(map[string]int)}
	for rows.Next() {
		var phase string
		var n int
		if err := rows.Scan(&phase, &n); err != nil {
			return TaskPageCounts{}, err
		}
		counts.StatusCounts[phase] = n
		counts.Total += n
	}
	return counts, rows.Err()
}

func (p *PG) QueryTasks(ctx context.Context, query TaskQuery) ([]*model.Task, TaskPageCounts, error) {
	where, args := taskWhere(query)
	transaction, err := p.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, TaskPageCounts{}, err
	}
	defer transaction.Rollback(ctx)
	var counts TaskPageCounts
	if query.IncludeStatusCounts && len(query.Statuses) > 0 {
		rangeQuery := query
		rangeQuery.Statuses = nil
		rangeWhere, rangeArgs := taskWhere(rangeQuery)
		matchArgs := append([]any{}, rangeArgs...)
		// The FILTER reads the already projected phase, so the shard probes
		// behind taskPhaseSQL are evaluated once per range row, not again in
		// the aggregate.
		statusMatch := taskStatusMatchSQL(query.Statuses, "phase", &matchArgs)
		// One scan produces both what the status tabs show and the exact
		// filtered total. OFFSET 0 fences the projection: without it PostgreSQL
		// flattens the subquery and re-evaluates the shard-probing phase
		// expression for both the GROUP BY and the FILTER on every row.
		counts, err = countTaskRangePhases(ctx, transaction,
			"SELECT projected.phase, COUNT(*), COUNT(*) FILTER (WHERE "+statusMatch+") "+
				"FROM (SELECT status, "+taskPhaseSQL+" AS phase FROM tasks"+rangeWhere+" OFFSET 0) projected(status, phase) GROUP BY projected.phase",
			matchArgs)
		if err != nil {
			return nil, TaskPageCounts{}, err
		}
	} else if query.IncludeStatusCounts {
		counts, err = countTaskPhases(ctx, transaction, "SELECT "+taskPhaseSQL+", COUNT(*) FROM tasks"+where+" GROUP BY 1", args)
		counts.StatusTotal = counts.Total
	} else {
		err = transaction.QueryRow(ctx, `SELECT COUNT(*) FROM tasks`+where, args...).Scan(&counts.Total)
	}
	if err != nil {
		return nil, TaskPageCounts{}, err
	}
	limit := query.Limit
	if limit <= 0 || limit > 100 {
		limit = 100
	}
	args = append(args, limit, max(0, query.Offset))
	rows, err := transaction.Query(ctx, `WITH page AS MATERIALIZED (SELECT `+taskSummaryColumns+` FROM tasks`+where+
		fmt.Sprintf(` ORDER BY created_at DESC, id DESC LIMIT $%d OFFSET $%d`, len(args)-1, len(args))+
		`) SELECT `+taskLiveSummaryColumns+` FROM page AS tasks`+taskLiveShardCountsJoin+` ORDER BY created_at DESC, id DESC`, args...)
	if err != nil {
		return nil, TaskPageCounts{}, err
	}
	defer rows.Close()
	tasks := make([]*model.Task, 0)
	for rows.Next() {
		task, err := scanTaskFieldsWithCount(rows.Scan, true)
		if err != nil {
			return nil, TaskPageCounts{}, err
		}
		tasks = append(tasks, task)
	}
	if err := rows.Err(); err != nil {
		return nil, TaskPageCounts{}, err
	}
	rows.Close()
	if err := transaction.Commit(ctx); err != nil {
		return nil, TaskPageCounts{}, err
	}
	return tasks, counts, nil
}

// countTaskRangePhases reads, per derived phase, the count matching every
// filter except status plus the subset matching the full filter. The second
// number is what the current page shows; the first feeds the status tabs and
// their "all" total.
func countTaskRangePhases(ctx context.Context, tx pgx.Tx, sql string, args []any) (TaskPageCounts, error) {
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return TaskPageCounts{}, err
	}
	defer rows.Close()
	counts := TaskPageCounts{StatusCounts: make(map[string]int)}
	for rows.Next() {
		var phase string
		var rangeCount, matched int
		if err := rows.Scan(&phase, &rangeCount, &matched); err != nil {
			return TaskPageCounts{}, err
		}
		counts.StatusCounts[phase] = rangeCount
		counts.StatusTotal += rangeCount
		counts.Total += matched
	}
	return counts, rows.Err()
}

func (p *PG) SummarizeTasks(ctx context.Context, query TaskQuery) (TaskSummary, error) {
	where, args := taskWhere(query)
	if query.CountsOnly {
		return p.taskCounts(ctx, where, args)
	}
	// Parse each remote's region once. Many tasks reference the same pair of
	// remotes, and their params may contain much more than the region.
	rows, err := p.pool.Query(ctx, `WITH regions AS MATERIALIZED (
		SELECT name, params::jsonb->>'dm_region' AS region FROM remotes
	), visible AS MATERIALIZED (
		SELECT COALESCE(NULLIF(tasks.task_type,''),'sync') AS kind, (`+taskPhaseSQL+`) AS phase,
		tasks.status IN ('importing','running','canceling','deleting') AS active,
		tasks.priority, tasks.owner, tasks.owner_display_name, (`+taskScopeSQL+`) AS scope,
		COALESCE(source_remote.region,'') AS source_region,
		COALESCE(destination_remote.region,'') AS destination_region,
		tasks.schedule <> '' AS flagged_scheduled, tasks.dry_run AS flagged_dry_run, tasks.is_public AS flagged_public
		FROM tasks
		LEFT JOIN regions source_remote ON source_remote.name = CASE WHEN position(':' in tasks.source_fs)>1 THEN split_part(tasks.source_fs,':',1) ELSE '' END
		LEFT JOIN regions destination_remote ON destination_remote.name = CASE WHEN position(':' in tasks.destination_fs)>1 THEN split_part(tasks.destination_fs,':',1) ELSE '' END`+where+`)
		SELECT 'type', kind, '', COUNT(*) FROM visible GROUP BY kind
		UNION ALL SELECT 'status', phase, '', COUNT(*) FROM visible GROUP BY phase
		UNION ALL SELECT totals.dimension, totals.value, '', totals.count
		FROM (SELECT COUNT(*) FILTER (WHERE active) AS active,
		             COUNT(*) FILTER (WHERE flagged_scheduled) AS scheduled,
		             COUNT(*) FILTER (WHERE flagged_dry_run) AS dry_run,
		             COUNT(*) FILTER (WHERE flagged_public) AS public_count FROM visible) counts
		CROSS JOIN LATERAL (VALUES ('active', '', counts.active),
		                           ('flag', 'scheduled', counts.scheduled),
		                           ('flag', 'dry_run', counts.dry_run),
		                           ('flag', 'public', counts.public_count)) totals(dimension, value, count)
		UNION ALL SELECT 'priority', priority::text, '', COUNT(*) FROM visible GROUP BY priority
		UNION ALL SELECT 'owner', owner, MAX(owner_display_name), COUNT(*) FROM visible WHERE owner<>'' GROUP BY owner
		UNION ALL SELECT 'scope', scope, '', COUNT(*) FROM visible GROUP BY scope
		UNION ALL SELECT 'source', source_region, '', COUNT(*) FROM visible WHERE source_region<>'' GROUP BY source_region
		UNION ALL SELECT 'destination', destination_region, '', COUNT(*) FROM visible WHERE destination_region<>'' GROUP BY destination_region`, args...)
	summary := newTaskSummary()
	if err != nil {
		return summary, err
	}
	defer rows.Close()
	for rows.Next() {
		var dimension, value, label string
		var count int
		if err := rows.Scan(&dimension, &value, &label, &count); err != nil {
			return summary, err
		}
		switch dimension {
		case "type":
			summary.ByType[value] = count
			summary.Total += count
		case "status":
			summary.Statuses[value] = count
		case "active":
			summary.Active = count
		case "priority":
			summary.Priorities[value] = count
		case "owner":
			if label == "" {
				label = value
			}
			summary.Owners = append(summary.Owners, TaskFacet{Value: value, Label: label, Count: count})
		case "scope":
			summary.Scopes[value] = count
		case "flag":
			if count > 0 {
				summary.Flags[value] = count
			}
		case "source":
			summary.SourceRegions[value] = count
		case "destination":
			summary.DestinationRegions[value] = count
		}
	}
	sort.Slice(summary.Owners, func(first, second int) bool { return summary.Owners[first].Value < summary.Owners[second].Value })
	return summary, rows.Err()
}

// Dashboard counts depend only on task columns. They need neither shard
// phases nor the region and owner dimensions used by list filters.
func (p *PG) taskCounts(ctx context.Context, where string, args []any) (TaskSummary, error) {
	summary := newTaskSummary()
	rows, err := p.pool.Query(ctx, `SELECT COALESCE(NULLIF(task_type,''),'sync'), COUNT(*),
		COUNT(*) FILTER (WHERE status IN ('importing','running','canceling','deleting'))
		FROM tasks`+where+` GROUP BY 1`, args...)
	if err != nil {
		return summary, err
	}
	defer rows.Close()
	for rows.Next() {
		var kind string
		var count, active int
		if err := rows.Scan(&kind, &count, &active); err != nil {
			return summary, err
		}
		summary.ByType[kind] = count
		summary.Total += count
		summary.Active += active
	}
	return summary, rows.Err()
}

func (m *Memory) GetTaskSummary(id string) (*model.Task, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	task, ok := m.tasks[id]
	if !ok {
		return nil, false
	}
	snapshot := taskWithLiveShardCounts(task, m.liveTaskShardCounts()[id])
	snapshot.FilterPathsCount = len(snapshot.FilterPaths)
	if snapshot.FilterPathsCount > 100 {
		snapshot.FilterPaths = nil
	} else if encoded, _ := json.Marshal(snapshot.FilterPaths); len(encoded) > 65536 {
		snapshot.FilterPaths = nil
	}
	return snapshot, true
}

type taskShardCounts struct {
	total   int
	done    int
	running int
	failed  int
}

func (m *Memory) liveTaskShardCounts() map[string]taskShardCounts {
	counts := map[string]taskShardCounts{}
	for _, shard := range m.shards {
		task := m.tasks[shard.TaskID]
		if task == nil || (task.Status != model.TaskStatusRunning && task.Status != model.TaskStatusCanceling) {
			continue
		}
		current := counts[shard.TaskID]
		current.total++
		switch shard.Status {
		case model.ShardStatusSucceeded:
			current.done++
		case model.ShardStatusFailed, model.ShardStatusCanceled, model.ShardStatusInterrupted:
			current.failed++
		default:
			if shard.Status.IsActive() {
				current.running++
			}
		}
		counts[shard.TaskID] = current
	}
	return counts
}

func taskWithLiveShardCounts(task *model.Task, counts taskShardCounts) *model.Task {
	snapshot := cloneTask(task)
	if task.Status == model.TaskStatusRunning || task.Status == model.TaskStatusCanceling {
		snapshot.ShardsTotal, snapshot.ShardsDone = counts.total, counts.done
		snapshot.ShardsRunning, snapshot.ShardsFailed = counts.running, counts.failed
	}
	return snapshot
}

func (m *Memory) ListTaskFilterPaths(ctx context.Context, id string, offset, limit int) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	task, ok := m.tasks[id]
	if !ok {
		return []string{}, nil
	}
	start := min(max(0, offset), len(task.FilterPaths))
	end := min(start+max(0, limit), len(task.FilterPaths))
	return append([]string{}, task.FilterPaths[start:end]...), nil
}

func taskPhase(task *model.Task) string {
	if task.Status == model.TaskStatusPending || task.Status == model.TaskStatusImporting {
		return "waiting"
	}
	if task.Status == model.TaskStatusRunning {
		if task.TaskType == model.TaskTypeInsight && task.ShardsTotal == 0 {
			return "scanning"
		}
		if task.ShardsTotal > 0 && task.ShardsDone == 0 && task.ShardsRunning == 0 && task.ShardsFailed == 0 &&
			(!task.ManifestMode || (task.ManifestShards > 0 && task.ShardsTotal == task.ManifestShards)) {
			return "waiting"
		}
	}
	return string(task.Status)
}

// taskMatchesStatuses mirrors the status predicate shared by the SQL paths:
// a derived phase matches directly, while a non-running task can also match
// its raw stored status. "failed" includes canceled tasks everywhere.
func taskMatchesStatuses(task *model.Task, statuses []string) bool {
	return matchesStatuses(taskPhase(task), task.Status, statuses)
}

// matchesStatuses applies a status filter to one already-derived phase. The
// SQL paths match the derived phase or the raw stored status for non-running
// tasks; "failed" includes canceled tasks. Shared by task and insight Memory
// stores so both keep the same aliases.
func matchesStatuses(phase string, status model.TaskStatus, statuses []string) bool {
	if len(statuses) == 0 {
		return true
	}
	if containsString(statuses, phase) {
		return true
	}
	if status != model.TaskStatusRunning && containsString(statuses, string(status)) {
		return true
	}
	return status == model.TaskStatusCanceled && containsString(statuses, "failed")
}

// taskHasFlag reports whether the task carries one of the badge flags the list
// can filter on. It mirrors the SQL predicates in taskFlagSQL.
func taskHasFlag(task *model.Task, flag string) bool {
	switch flag {
	case "scheduled":
		return task.Schedule != ""
	case "dry_run":
		return task.DryRun
	case "public":
		return task.IsPublic
	}
	return false
}

func taskScope(task *model.Task) string {
	if task.ManifestMode || task.FilterType == model.FilterFileList || task.FilterType == model.FilterDirList {
		return "manifest"
	}
	return "all"
}

func containsString(values []string, value string) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}

func (m *Memory) taskRegion(fs string) string {
	name, _, ok := strings.Cut(fs, ":")
	if !ok || name == "" {
		return ""
	}
	for _, remote := range m.remotes {
		if remote.Name == name {
			return remote.Params["dm_region"]
		}
	}
	return ""
}

func (m *Memory) taskMatches(task *model.Task, query TaskQuery) bool {
	kind := string(task.TaskType)
	if kind == "" {
		kind = "sync"
	}
	if !query.Admin && ((kind != "sync" && kind != "landing") || (!task.IsPublic && (task.Owner == "" || !containsString(query.ViewerOwners, task.Owner)))) {
		return false
	}
	if query.TaskType != "" && query.TaskType != kind {
		return false
	}
	if !taskMatchesStatuses(task, query.Statuses) {
		return false
	}
	if len(query.Owners) > 0 && !containsString(query.Owners, task.Owner) {
		return false
	}
	if query.MineOnly && (task.Owner == "" || !containsString(query.ViewerOwners, task.Owner)) {
		return false
	}
	if len(query.Priorities) > 0 {
		found := false
		for _, priority := range query.Priorities {
			found = found || fmt.Sprint(task.Priority) == priority
		}
		if !found {
			return false
		}
	}
	if len(query.Scopes) > 0 && !containsString(query.Scopes, taskScope(task)) {
		return false
	}
	// Badge flags are ORed, matching the SQL implementation.
	if len(query.Flags) > 0 {
		matched := false
		for _, flag := range query.Flags {
			if taskHasFlag(task, flag) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	if len(query.SourceRegions) > 0 && !containsString(query.SourceRegions, m.taskRegion(task.SourceFS)) {
		return false
	}
	if len(query.DestinationRegions) > 0 && !containsString(query.DestinationRegions, m.taskRegion(task.DestinationFS)) {
		return false
	}
	search := strings.ToLower(strings.TrimSpace(query.Search))
	if search != "" && !strings.Contains(strings.ToLower(task.Name), search) && !strings.Contains(strings.ToLower(task.ID), search) {
		return false
	}
	date := task.CreatedAt
	if query.TimeField == "finished" {
		date = task.UpdatedAt
	}
	formatted := date.UTC().Format("2006-01-02")
	return (query.From == nil || !date.Before(*query.From)) && (query.To == nil || date.Before(*query.To)) &&
		(query.FromDate == "" || formatted >= query.FromDate) && (query.ToDate == "" || formatted <= query.ToDate)
}

func (m *Memory) QueryTasks(ctx context.Context, query TaskQuery) ([]*model.Task, TaskPageCounts, error) {
	if err := ctx.Err(); err != nil {
		return nil, TaskPageCounts{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	counts := m.liveTaskShardCounts()
	var phases map[string]int
	if query.IncludeStatusCounts {
		phases = make(map[string]int)
	}
	rangeStatus := query.IncludeStatusCounts && len(query.Statuses) > 0
	rangeQuery := query
	rangeQuery.Statuses = nil
	statusTotal := 0
	tasks := make([]*model.Task, 0)
	for _, task := range m.tasks {
		task = taskWithLiveShardCounts(task, counts[task.ID])
		// With status counts requested, the range covers every other filter;
		// the page itself still applies the status filter below.
		candidate := query
		if rangeStatus {
			candidate = rangeQuery
		}
		if !m.taskMatches(task, candidate) {
			continue
		}
		if phases != nil {
			phases[taskPhase(task)]++
			statusTotal++
		}
		if rangeStatus && !taskMatchesStatuses(task, query.Statuses) {
			continue
		}
		tasks = append(tasks, task)
	}
	sort.Slice(tasks, func(first, second int) bool {
		if tasks[first].CreatedAt.Equal(tasks[second].CreatedAt) {
			return tasks[first].ID > tasks[second].ID
		}
		return tasks[first].CreatedAt.After(tasks[second].CreatedAt)
	})
	total := len(tasks)
	offset := min(max(0, query.Offset), total)
	limit := query.Limit
	if limit <= 0 || limit > 100 {
		limit = 100
	}
	return summarizeTasks(tasks[offset:min(total, offset+limit)]), TaskPageCounts{Total: total, StatusTotal: statusTotal, StatusCounts: phases}, nil
}

func (m *Memory) SummarizeTasks(ctx context.Context, query TaskQuery) (TaskSummary, error) {
	summary := newTaskSummary()
	if err := ctx.Err(); err != nil {
		return summary, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var counts map[string]taskShardCounts
	if !query.CountsOnly || len(query.Statuses) > 0 {
		counts = m.liveTaskShardCounts()
	}
	owners := map[string]TaskFacet{}
	for _, task := range m.tasks {
		if counts != nil {
			task = taskWithLiveShardCounts(task, counts[task.ID])
		}
		if !m.taskMatches(task, query) {
			continue
		}
		summary.Total++
		kind := string(task.TaskType)
		if kind == "" {
			kind = "sync"
		}
		summary.ByType[kind]++
		switch task.Status {
		case model.TaskStatusImporting, model.TaskStatusRunning, model.TaskStatusCanceling, model.TaskStatusDeleting:
			summary.Active++
		}
		if query.CountsOnly {
			continue
		}
		summary.Statuses[taskPhase(task)]++
		summary.Priorities[fmt.Sprint(task.Priority)]++
		summary.Scopes[taskScope(task)]++
		for _, flag := range []string{"scheduled", "dry_run", "public"} {
			if taskHasFlag(task, flag) {
				summary.Flags[flag]++
			}
		}
		if task.Owner != "" {
			facet := owners[task.Owner]
			facet.Value = task.Owner
			if task.OwnerDisplayName > facet.Label {
				facet.Label = task.OwnerDisplayName
			}
			facet.Count++
			owners[task.Owner] = facet
		}
		if region := m.taskRegion(task.SourceFS); region != "" {
			summary.SourceRegions[region]++
		}
		if region := m.taskRegion(task.DestinationFS); region != "" {
			summary.DestinationRegions[region]++
		}
	}
	for _, facet := range owners {
		if facet.Label == "" {
			facet.Label = facet.Value
		}
		summary.Owners = append(summary.Owners, facet)
	}
	sort.Slice(summary.Owners, func(first, second int) bool { return summary.Owners[first].Value < summary.Owners[second].Value })
	return summary, nil
}

// ListTaskOwners returns every distinct task creator. It reuses the owner
// aggregation SummarizeTasks already performs, but deliberately ignores the
// viewer scope: the caller (an admin configuring a remote whitelist) needs the
// complete directory, not the subset they personally can see.
//
// The read is a single GROUP BY over tasks(owner), served by tasks_owner_idx
// plus the owner_display_name column. The task table is the natural durable
// record of "who ever created work here", so unlike the session store this
// list survives restarts and includes users who are logged out right now.
func (p *PG) ListTaskOwners(ctx context.Context) ([]TaskFacet, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT owner, MAX(owner_display_name), COUNT(*)
		FROM tasks WHERE owner <> ''
		GROUP BY owner ORDER BY owner`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	owners := make([]TaskFacet, 0)
	for rows.Next() {
		var owner, label string
		var count int
		if err := rows.Scan(&owner, &label, &count); err != nil {
			return nil, err
		}
		if label == "" {
			label = owner
		}
		owners = append(owners, TaskFacet{Value: owner, Label: label, Count: count})
	}
	return owners, rows.Err()
}

// ListTaskOwners implements Store by scanning the in-memory task map, matching
// the PG aggregate's MAX(owner_display_name) with a lexical maximum.
func (m *Memory) ListTaskOwners(ctx context.Context) ([]TaskFacet, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	owners := make(map[string]TaskFacet)
	for _, task := range m.tasks {
		if task.Owner == "" {
			continue
		}
		facet := owners[task.Owner]
		facet.Value = task.Owner
		if task.OwnerDisplayName > facet.Label {
			facet.Label = task.OwnerDisplayName
		}
		facet.Count++
		owners[task.Owner] = facet
	}
	out := make([]TaskFacet, 0, len(owners))
	for _, facet := range owners {
		if facet.Label == "" {
			facet.Label = facet.Value
		}
		out = append(out, facet)
	}
	sort.Slice(out, func(first, second int) bool { return out[first].Value < out[second].Value })
	return out, nil
}
