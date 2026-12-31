package observability

import (
	"container/heap"
	"fmt"
	"sort"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const BusinessDetailLimit = 20000
const BusinessDetailReservation = 2000

var detailPriority = []string{"execution", "queue", "task_failure", "remote_failure", "shard"}

type DetailGroup struct {
	Kind      string
	StartedAt time.Time
	Identity  string
	Metrics   []prometheus.Metric
}

type detailHeap []DetailGroup

func preferredDetail(first, second DetailGroup) bool {
	if first.StartedAt.Equal(second.StartedAt) {
		return first.Identity < second.Identity
	}
	if first.Kind == "task_failure" || first.Kind == "remote_failure" {
		return first.StartedAt.After(second.StartedAt)
	}
	return first.StartedAt.Before(second.StartedAt)
}

func (items detailHeap) Len() int { return len(items) }
func (items detailHeap) Less(first, second int) bool {
	return preferredDetail(items[second], items[first])
}
func (items detailHeap) Swap(first, second int) {
	items[first], items[second] = items[second], items[first]
}
func (items *detailHeap) Push(value any) { *items = append(*items, value.(DetailGroup)) }
func (items *detailHeap) Pop() any {
	last := len(*items) - 1
	value := (*items)[last]
	(*items)[last] = DetailGroup{}
	*items = (*items)[:last]
	return value
}

type DetailBudget struct {
	candidates map[string]*detailHeap
	retained   map[string]int
	total      map[string]uint64
}

func NewDetailBudget() *DetailBudget {
	budget := &DetailBudget{candidates: map[string]*detailHeap{}, retained: map[string]int{}, total: map[string]uint64{}}
	for _, kind := range detailPriority {
		budget.candidates[kind] = &detailHeap{}
	}
	return budget
}

func (budget *DetailBudget) Add(group DetailGroup) error {
	candidates, ok := budget.candidates[group.Kind]
	if !ok || group.Identity == "" || len(group.Metrics) == 0 {
		return fmt.Errorf("invalid business detail group: %q %q", group.Kind, group.Identity)
	}
	budget.total[group.Kind] += uint64(len(group.Metrics))
	if len(group.Metrics) > BusinessDetailLimit {
		return nil
	}
	heap.Push(candidates, group)
	budget.retained[group.Kind] += len(group.Metrics)
	for candidates.Len() > 0 {
		worst := (*candidates)[0]
		if budget.retained[group.Kind]-len(worst.Metrics) < BusinessDetailLimit {
			break
		}
		heap.Pop(candidates)
		budget.retained[group.Kind] -= len(worst.Metrics)
	}
	return nil
}

func (budget *DetailBudget) Finish() ([]prometheus.Metric, map[string]uint64, map[string]uint64) {
	used, dropped := map[string]uint64{}, map[string]uint64{}
	remaining := map[string][]DetailGroup{}
	metrics := make([]prometheus.Metric, 0, BusinessDetailLimit)
	for _, kind := range detailPriority {
		items := append([]DetailGroup(nil), (*budget.candidates[kind])...)
		sort.Slice(items, func(first, second int) bool { return preferredDetail(items[first], items[second]) })
		for index, group := range items {
			if int(used[kind])+len(group.Metrics) <= BusinessDetailReservation {
				metrics = append(metrics, group.Metrics...)
				used[kind] += uint64(len(group.Metrics))
			} else {
				remaining[kind] = items[index:]
				break
			}
		}
	}
	for _, kind := range detailPriority {
		for _, group := range remaining[kind] {
			if len(metrics)+len(group.Metrics) <= BusinessDetailLimit {
				metrics = append(metrics, group.Metrics...)
				used[kind] += uint64(len(group.Metrics))
			} else {
				break
			}
		}
		dropped[kind] = budget.total[kind] - used[kind]
	}
	return metrics, used, dropped
}
