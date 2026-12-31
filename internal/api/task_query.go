package api

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

type ListTasksInput struct {
	TaskType string `query:"task_type" doc:"Restrict to one workflow: sync, landing, warmup or insight. Empty returns every type the caller may see. 'sync' also matches legacy rows that stored an empty type." example:"sync"`
	Page     int    `query:"page" doc:"1-based page number. Defaults to 1." example:"1"`
	Size     int    `query:"size" doc:"Page size, default 10 and capped at 100 regardless of the value sent." example:"20"`
	// The status filter accepts both lifecycle states and the derived phases
	// reported in facets.status, so a client can drill into a facet value
	// without translating it first.
	Status       []string `query:"status,explode" doc:"Filter by lifecycle state (pending, importing, running, canceling, deleting, completed, failed, canceled) or by the derived phase reported in facets.status (waiting, scanning). Repeat the parameter to OR several values. failed also matches canceled, so the failed facet count and this filter agree." example:"running"`
	Priority     []string `query:"priority,explode" doc:"Filter by numeric priority value, as strings (e.g. '0', '10'). Repeat for several." example:"10"`
	Owner        []string `query:"owner,explode" doc:"Filter by owner key (IAM ownership id or legacy username). Repeat for several owners." example:"alice"`
	Scope        []string `query:"scope,explode" doc:"Filter by path selection shape: 'all' copies whole trees, 'manifest' uses a file/dir list or an uploaded manifest. Only populated for sync tasks. Repeat for both." example:"manifest"`
	Flag         []string `query:"flag,explode" doc:"Filter by the marked properties shown as badges in the UI: 'scheduled' (has a cron expression), 'dry_run' (simulated run) and 'public' (published to all users). Repeat to match any of several flags; a task is returned when it carries at least one of them." example:"scheduled"`
	SourceRegion []string `query:"source_region,explode" doc:"Filter by the region of the source remote, taken from its params.dm_region. Repeat for several." example:"aliyun"`
	DestRegion   []string `query:"dest_region,explode" doc:"Filter by the region of the destination remote, taken from its params.dm_region. Repeat for several." example:"tencent"`
	TimeField    string   `query:"time_field" doc:"Which timestamp time_from/time_to apply to: 'created' (default) or 'finished'. Ignored when neither bound is set." example:"created"`
	TimeFrom     string   `query:"time_from" doc:"Lower bound for time_field. Accepts YYYY-MM-DD (inclusive, local time) or an RFC3339 timestamp. An unparsable value is passed through as-is." example:"2026-10-01"`
	TimeTo       string   `query:"time_to" doc:"Upper bound for time_field. A bare YYYY-MM-DD is treated as the end of that day (exclusive next midnight). An unparsable value is passed through as-is." example:"2026-10-21"`
	Q            string   `query:"q" doc:"Case-insensitive substring match on task name or task ID." example:"prod-sync"`
	Mine         bool     `query:"mine" doc:"Return only tasks owned by the caller. Admins default to every task when this is false." example:"true"`
}

type taskListFacets struct {
	// Facets ignore pagination. The dedicated endpoint accepts filters.
	// Note that
	// status counts are derived phases, not raw task.status values.
	All      int              `json:"all" doc:"Total number of tasks visible to the caller, within the requested scope. Equals the sum of by-type counts."`
	Status   map[string]int   `json:"status" doc:"Counts per derived phase: running, scanning (insight task still listing), waiting (pending/importing, or running with no active shard), completed, failed. Canceled tasks are folded into failed. Only non-zero phases appear."`
	Priority map[string]int   `json:"priority" doc:"Counts keyed by numeric priority value as a string (e.g. \"0\")."`
	Owners   []taskOwnerFacet `json:"owners" doc:"One entry per distinct owner, for building an owner filter."`
	Scope    map[string]int   `json:"scope" doc:"Counts per path-selection shape: all (whole tree) or manifest (file/dir list or uploaded manifest). Only filled for task_type=sync."`
	Source   map[string]int   `json:"source_region" doc:"Counts keyed by source remote region (params.dm_region). Remotes without a region are omitted."`
	Dest     map[string]int   `json:"dest_region" doc:"Counts keyed by destination remote region (params.dm_region). Remotes without a region are omitted."`
	Flags    map[string]int   `json:"flags" doc:"Counts per badge flag: scheduled (has a cron expression), dry_run (simulated run) and public (published). A task can count toward several flags. Only non-zero flags appear."`
}

type taskOwnerFacet struct {
	Value string `json:"value" doc:"Owner key to pass back in the owner filter."`
	Label string `json:"label" doc:"Human-readable owner name; falls back to the raw key when no display name is known."`
	Count int    `json:"count" doc:"Number of tasks owned by this owner."`
}

type listTasksResponse struct {
	Items  []taskEventView `json:"items" doc:"One page of task summaries. See the field descriptions on the task object for how to read progress and status."`
	Total  int             `json:"total" doc:"Total number of tasks matching the filters, across all pages."`
	Page   int             `json:"page" doc:"Echo of the effective page number after defaulting."`
	Size   int             `json:"size" doc:"Echo of the effective page size after defaulting and the 100 cap."`
	Facets taskListFacets  `json:"facets" doc:"Aggregate counts over all visible tasks, ignoring both filters and pagination."`
}

type listTasksOutput struct {
	Body listTasksResponse
}

type listTaskPageInput struct {
	ListTasksInput
	IncludeStatusCounts bool `query:"include_status_counts" doc:"Include status_counts and status_total over all pages matching the other filters. Status filters do not narrow these two fields, so the status tabs keep their counts while the page itself follows every filter."`
}

type listTaskPageResponse struct {
	StatusCounts *map[string]int `json:"status_counts,omitempty" doc:"Counts by displayed phase across all pages matching the filters except status, when requested. Canceled tasks count as failed."`
	StatusTotal  *int            `json:"status_total,omitempty" doc:"Number of tasks matching the filters except status, when requested. This feeds the status tabs' All count; total is the filtered page count."`

	Items []taskEventView `json:"items" doc:"One page of task summaries. See the field descriptions on the task object for how to read progress and status."`
	Total int             `json:"total" doc:"Total number of tasks matching the filters, across all pages."`
	Page  int             `json:"page" doc:"Echo of the effective page number after defaulting."`
	Size  int             `json:"size" doc:"Echo of the effective page size after defaulting and the 100 cap."`
}

type listTaskPageOutput struct {
	Body listTaskPageResponse
}

func taskViewerQuery(user *auth.User, taskType string) store.TaskQuery {
	owners := []string{}
	for _, owner := range []string{user.OwnershipID(), user.Username} {
		if owner != "" {
			owners = append(owners, owner)
		}
	}
	return store.TaskQuery{Admin: user.IsAdmin, ViewerOwners: owners, TaskType: taskType}
}

const taskSummaryCacheTTL = 10 * time.Second

// taskSummaryCacheKey covers the fields the task summary handlers pass to
// SummarizeTasks: the viewer scope and the optional task type. Filtered
// summaries bypass the cache entirely (cacheableSummaryQuery), so the key
// cannot collide with a query that adds status/owner/region/etc. filters.
type taskSummaryCacheKey struct {
	countsOnly bool
	admin      bool
	owners     string
	taskType   string
}

func (k taskSummaryCacheKey) string() string {
	return fmt.Sprintf("%t|%t|%s|%s", k.countsOnly, k.admin, k.owners, k.taskType)
}

type taskSummaryCacheEntry struct {
	summary store.TaskSummary
	expires time.Time
}

type taskSummaryCache struct {
	mu         sync.Mutex
	generation uint64
	entries    map[taskSummaryCacheKey]taskSummaryCacheEntry
	group      singleflight.Group
	ttl        time.Duration
}

func newTaskSummaryCache() *taskSummaryCache {
	return &taskSummaryCache{ttl: taskSummaryCacheTTL}
}

// Separate in-flight reads across mutations so an old snapshot cannot
// repopulate the cache or satisfy a request made after the event.
func (c *taskSummaryCache) invalidate() {
	c.mu.Lock()
	c.generation++
	c.entries = nil
	c.mu.Unlock()
}

func (c *taskSummaryCache) load(ctx context.Context, query store.TaskQuery, fetch func() (store.TaskSummary, error)) (store.TaskSummary, error) {
	key := taskSummaryCacheKeyFor(query)
	now := time.Now()
	c.mu.Lock()
	generation := c.generation
	if entry, ok := c.entries[key]; ok && now.Before(entry.expires) {
		summary := entry.summary
		c.mu.Unlock()
		return summary, nil
	}
	c.mu.Unlock()

	value, err, _ := c.group.Do(fmt.Sprintf("%d:%s", generation, key.string()), func() (any, error) {
		// Another waiter may have filled the cache while this caller waited
		// for the in-flight read.
		c.mu.Lock()
		if entry, ok := c.entries[key]; ok && time.Now().Before(entry.expires) {
			summary := entry.summary
			c.mu.Unlock()
			return summary, nil
		}
		c.mu.Unlock()

		summary, err := fetch()
		if err != nil {
			return nil, err
		}
		now := time.Now()
		c.mu.Lock()
		if c.generation != generation {
			c.mu.Unlock()
			return summary, nil
		}
		if c.entries == nil {
			c.entries = make(map[taskSummaryCacheKey]taskSummaryCacheEntry)
		}
		c.entries[key] = taskSummaryCacheEntry{summary: summary, expires: now.Add(c.ttl)}
		for k, entry := range c.entries {
			if !now.Before(entry.expires) {
				delete(c.entries, k)
			}
		}
		c.mu.Unlock()
		return summary, nil
	})
	if err != nil {
		return store.TaskSummary{}, err
	}
	return value.(store.TaskSummary), nil
}

func taskSummaryCacheKeyFor(query store.TaskQuery) taskSummaryCacheKey {
	// Admin summaries have no owner predicate. Owner display labels are
	// resolved per request after reading the cached counts.
	if query.Admin {
		return taskSummaryCacheKey{countsOnly: query.CountsOnly, admin: true, taskType: query.TaskType}
	}
	owners := append([]string(nil), query.ViewerOwners...)
	sort.Strings(owners)
	return taskSummaryCacheKey{countsOnly: query.CountsOnly, owners: strings.Join(owners, "\x00"), taskType: query.TaskType}
}

func cacheableSummaryQuery(query store.TaskQuery) bool {
	return len(query.Statuses) == 0 &&
		len(query.Priorities) == 0 &&
		len(query.Owners) == 0 &&
		!query.MineOnly &&
		len(query.Scopes) == 0 &&
		len(query.Flags) == 0 &&
		len(query.SourceRegions) == 0 &&
		len(query.DestinationRegions) == 0 &&
		query.Search == "" &&
		query.TimeField == "" &&
		query.From == nil &&
		query.To == nil &&
		query.FromDate == "" &&
		query.ToDate == ""
}

func (s *Server) summarizeTasks(ctx context.Context, query store.TaskQuery) (store.TaskSummary, error) {
	cache := s.taskSummaryCache
	if cache == nil || !cacheableSummaryQuery(query) {
		return s.Store.SummarizeTasks(ctx, query)
	}
	// The shared singleflight fetch must not inherit one browser's request
	// cancellation: a tab closing would fail every coalesced waiter. Keep the
	// request values but detach cancellation and bound the shared query.
	fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return cache.load(fetchCtx, query, func() (store.TaskSummary, error) {
		return s.Store.SummarizeTasks(fetchCtx, query)
	})
}

func (s *Server) humaListTasks(ctx context.Context, in *ListTasksInput) (*listTasksOutput, error) {
	started := time.Now()
	defer func() { s.taskQueryMetrics.observe(taskListOperation, time.Since(started).Seconds()) }()
	user, aerr := userFromCtx(ctx)
	if aerr != nil {
		return nil, aerr
	}
	page, err := s.queryTaskPage(ctx, in, user, false)
	if err != nil {
		return nil, err
	}
	facets, err := s.taskFacets(ctx, user, taskViewerQuery(user, in.TaskType))
	if err != nil {
		return nil, err
	}
	return &listTasksOutput{Body: listTasksResponse{
		Items: page.Items, Total: page.Total, Page: page.Page, Size: page.Size, Facets: *facets,
	}}, nil
}

func (s *Server) humaListTaskPage(ctx context.Context, in *listTaskPageInput) (*listTaskPageOutput, error) {
	started := time.Now()
	defer func() { s.taskQueryMetrics.observe(taskPageOperation, time.Since(started).Seconds()) }()
	user, aerr := userFromCtx(ctx)
	if aerr != nil {
		return nil, aerr
	}
	page, err := s.queryTaskPage(ctx, &in.ListTasksInput, user, in.IncludeStatusCounts)
	if err != nil {
		return nil, err
	}
	return &listTaskPageOutput{Body: *page}, nil
}

func taskFilterQuery(in *ListTasksInput, user *auth.User) store.TaskQuery {
	query := taskViewerQuery(user, in.TaskType)
	query.Statuses, query.Owners, query.Priorities = in.Status, in.Owner, in.Priority
	query.MineOnly, query.Scopes = in.Mine, in.Scope
	query.Flags = normalizeTaskFlags(in.Flag)
	query.SourceRegions, query.DestinationRegions = in.SourceRegion, in.DestRegion
	query.Search = strings.TrimSpace(in.Q)
	if in.TimeField != "" {
		query.TimeField = "created"
		if in.TimeField != "created" {
			query.TimeField = "finished"
		}
		for _, date := range []struct {
			raw      string
			target   **time.Time
			fallback *string
			end      bool
		}{{in.TimeFrom, &query.From, &query.FromDate, false}, {in.TimeTo, &query.To, &query.ToDate, true}} {
			if date.raw == "" {
				continue
			}
			parsed, err := time.Parse("2006-01-02", date.raw)
			if err != nil {
				*date.fallback = date.raw
				continue
			}
			if date.end {
				parsed = parsed.AddDate(0, 0, 1)
			}
			*date.target = &parsed
		}
	}
	return query
}

func (s *Server) queryTaskPage(ctx context.Context, in *ListTasksInput, user *auth.User, includeStatusCounts bool) (*listTaskPageResponse, error) {
	query := taskFilterQuery(in, user)
	page, size := normalizePage(in.Page, in.Size, 10)
	query.Offset, query.Limit = taskPageOffset(page, size), size
	query.IncludeStatusCounts = includeStatusCounts
	tasks, counts, err := s.Store.QueryTasks(ctx, query)
	if err != nil {
		return nil, &apiError{status: http.StatusInternalServerError, Message: "query task page failed", cause: err}
	}
	return &listTaskPageResponse{
		Items: s.taskListViews(ctx, user, tasks), Total: counts.Total, Page: page, Size: size,
		StatusCounts: optionalStatusCounts(includeStatusCounts, counts.StatusCounts),
		StatusTotal:  optionalStatusTotal(includeStatusCounts, counts.StatusTotal),
	}, nil
}

func displayStatusCounts(raw map[string]int) map[string]int {
	counts := map[string]int{}
	for _, status := range []string{"running", "scanning", "waiting", "completed", "failed"} {
		if count := raw[status]; count > 0 {
			counts[status] = count
		}
	}
	if count := raw["canceled"]; count > 0 {
		counts["failed"] += count
	}
	return counts
}

func optionalStatusCounts(include bool, raw map[string]int) *map[string]int {
	if !include {
		return nil
	}
	counts := displayStatusCounts(raw)
	return &counts
}

func optionalStatusTotal(include bool, total int) *int {
	if !include {
		return nil
	}
	return &total
}

type taskFacetsOutput struct {
	Body *taskListFacets
}

func (s *Server) humaTaskFacets(ctx context.Context, in *ListTasksInput) (*taskFacetsOutput, error) {
	started := time.Now()
	defer func() { s.taskQueryMetrics.observe(taskFacetsOperation, time.Since(started).Seconds()) }()
	user, aerr := userFromCtx(ctx)
	if aerr != nil {
		return nil, aerr
	}
	facets, err := s.taskFacets(ctx, user, taskFilterQuery(in, user))
	if err != nil {
		return nil, err
	}
	return &taskFacetsOutput{Body: facets}, nil
}

func (s *Server) taskFacets(ctx context.Context, user *auth.User, query store.TaskQuery) (*taskListFacets, error) {
	taskType := query.TaskType
	summary, err := s.summarizeTasks(ctx, query)
	if err != nil {
		return nil, &apiError{status: http.StatusInternalServerError, Message: "summarize tasks failed", cause: err}
	}
	facets := taskListFacets{
		All: summary.Total, Status: displayStatusCounts(summary.Statuses), Priority: summary.Priorities,
		Owners: []taskOwnerFacet{}, Scope: map[string]int{}, Flags: summary.Flags,
		Source: summary.SourceRegions, Dest: summary.DestinationRegions,
	}
	if taskType == string(model.TaskTypeSync) {
		facets.Scope = summary.Scopes
	}
	var sessionNames map[string]string
	for _, owner := range summary.Owners {
		if owner.Label == owner.Value {
			if user.Owns(owner.Value) && user.DisplayName != "" {
				owner.Label = user.DisplayName
			} else if user.IsAdmin && s.ResolveOwnerNames != nil {
				if sessionNames == nil {
					sessionNames = s.ResolveOwnerNames(ctx)
				}
				if name := sessionNames[owner.Value]; name != "" {
					owner.Label = name
				}
			}
		}
		facets.Owners = append(facets.Owners, taskOwnerFacet{Value: owner.Value, Label: owner.Label, Count: owner.Count})
	}
	return &facets, nil
}

type taskStatsResponse struct {
	Total  int            `json:"total" doc:"Number of tasks visible to the caller."`
	Active int            `json:"active" doc:"How many of those are in flight (importing, running, canceling or deleting)."`
	ByType map[string]int `json:"by_type" doc:"Counts keyed by workflow type: sync, landing, warmup, insight."`
}

type taskStatsOutput struct {
	Body taskStatsResponse
}

func (s *Server) humaTaskStats(ctx context.Context, _ *struct{}) (*taskStatsOutput, error) {
	started := time.Now()
	defer func() { s.taskQueryMetrics.observe(taskStatsOperation, time.Since(started).Seconds()) }()
	user, aerr := userFromCtx(ctx)
	if aerr != nil {
		return nil, aerr
	}
	query := taskViewerQuery(user, "")
	query.CountsOnly = true
	summary, err := s.summarizeTasks(ctx, query)
	if err != nil {
		return nil, &apiError{status: http.StatusInternalServerError, Message: "summarize tasks failed", cause: err}
	}
	return &taskStatsOutput{Body: taskStatsResponse{Total: summary.Total, Active: summary.Active, ByType: summary.ByType}}, nil
}

func remoteNameOfSpec(fs string) string {
	if index := strings.IndexByte(fs, ':'); index > 0 {
		return fs[:index]
	}
	return ""
}

// taskFlagValues are the badge flags the list can filter on. Unknown values are
// dropped rather than rejected so an older client sending a retired flag keeps
// working instead of getting a 400.
var taskFlagValues = map[string]bool{
	"scheduled": true,
	"dry_run":   true,
	"public":    true,
}

// normalizeTaskFlags keeps only the recognized badge flags, preserving order and
// dropping duplicates. An empty result means "no flag filter".
func normalizeTaskFlags(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(values))
	result := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if !taskFlagValues[value] || seen[value] {
			continue
		}
		seen[value] = true
		result = append(result, value)
	}
	return result
}
