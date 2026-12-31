package store

import (
	"fmt"
	"strings"

	"github.com/microyahoo/dataflux/internal/model"
)

// TaskSummaryFilter narrows background task summary reads before they leave
// the database. The optional extension keeps the Store interface stable for
// test doubles while PostgreSQL pushes status/manifest predicates into SQL.
type TaskSummaryFilter struct {
	Statuses     []model.TaskStatus
	ManifestOnly bool
}

// FilteredTaskSummaries returns task summaries matching filter. The store
// applies the predicate before reading rows, so background sweeps do not
// depend on a decorator remembering to forward the optional method.
func FilteredTaskSummaries(st Store, filter TaskSummaryFilter) []*model.Task {
	return st.ListTaskSummariesFiltered(filter)
}

func taskMatchesSummaryFilter(task *model.Task, filter TaskSummaryFilter) bool {
	if filter.ManifestOnly && !task.ManifestMode {
		return false
	}
	if len(filter.Statuses) == 0 {
		return true
	}
	for _, status := range filter.Statuses {
		if task.Status == status {
			return true
		}
	}
	return false
}

func (p *PG) ListTaskSummariesFiltered(filter TaskSummaryFilter) []*model.Task {
	conditions := make([]string, 0, 2)
	args := make([]any, 0, 1)
	if filter.ManifestOnly {
		conditions = append(conditions, "tasks.manifest_mode")
	}
	if len(filter.Statuses) > 0 {
		statuses := make([]string, len(filter.Statuses))
		for index, status := range filter.Statuses {
			statuses[index] = string(status)
		}
		args = append(args, statuses)
		conditions = append(conditions, fmt.Sprintf("tasks.status=ANY($%d::text[])", len(args)))
	}
	where := ""
	if len(conditions) > 0 {
		where = " WHERE " + strings.Join(conditions, " AND ")
	}
	return p.listTaskSummariesPlain(where, args)
}

func (m *Memory) ListTaskSummariesFiltered(filter TaskSummaryFilter) []*model.Task {
	m.mu.RLock()
	defer m.mu.RUnlock()
	tasks := make([]*model.Task, 0)
	for _, task := range m.tasks {
		if taskMatchesSummaryFilter(task, filter) {
			tasks = append(tasks, task)
		}
	}
	return summarizeTasks(tasks)
}
