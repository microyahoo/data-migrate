package api

import (
	"context"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

// TestNormalizeTaskFlags keeps the flag vocabulary closed: unknown or duplicate
// values are dropped so a stale client cannot widen the query.
func TestNormalizeTaskFlags(t *testing.T) {
	got := normalizeTaskFlags([]string{"scheduled", "bogus", "scheduled", " dry_run "})
	if len(got) != 2 || got[0] != "scheduled" || got[1] != "dry_run" {
		t.Fatalf("normalizeTaskFlags = %v, want [scheduled dry_run]", got)
	}
	if normalizeTaskFlags(nil) != nil {
		t.Fatal("nil input should stay nil so the WHERE clause is skipped")
	}
	if out := normalizeTaskFlags([]string{"nope"}); len(out) != 0 {
		t.Fatalf("unknown flags should be dropped, got %v", out)
	}
}

// TestListTasksFiltersByFlag exercises the store predicate through the Memory
// implementation, which shares the matching rules with the SQL builder.
func TestListTasksFiltersByFlag(t *testing.T) {
	st := store.NewMemory()
	now := time.Now()
	seed := []*model.Task{
		{ID: "scheduled", Name: "scheduled", Schedule: "0 2 * * *", Status: model.TaskStatusCompleted, CreatedAt: now, UpdatedAt: now},
		{ID: "dry", Name: "dry", DryRun: true, Status: model.TaskStatusCompleted, CreatedAt: now, UpdatedAt: now},
		{ID: "public", Name: "public", IsPublic: true, Status: model.TaskStatusCompleted, CreatedAt: now, UpdatedAt: now},
		{ID: "plain", Name: "plain", Status: model.TaskStatusCompleted, CreatedAt: now, UpdatedAt: now},
	}
	for _, task := range seed {
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
	}

	cases := []struct {
		name  string
		flags []string
		want  []string
	}{
		{"single flag", []string{"scheduled"}, []string{"scheduled"}},
		{"another flag", []string{"dry_run"}, []string{"dry"}},
		// Flags are ORed: selecting two returns tasks wearing either badge.
		{"ored flags", []string{"scheduled", "public"}, []string{"scheduled", "public"}},
		{"no flag filter returns everything", nil, []string{"scheduled", "dry", "public", "plain"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tasks, pageCounts, err := st.QueryTasks(context.Background(), store.TaskQuery{Admin: true, Flags: tc.flags, Limit: 50})
			if err != nil {
				t.Fatal(err)
			}
			if pageCounts.Total != len(tc.want) {
				t.Fatalf("total = %d, want %d", pageCounts.Total, len(tc.want))
			}
			found := map[string]bool{}
			for _, task := range tasks {
				found[task.ID] = true
			}
			for _, id := range tc.want {
				if !found[id] {
					t.Errorf("expected %q in results, got %v", id, found)
				}
			}
		})
	}
}

// TestSummarizeTasksCountsFlags guards the facet that drives the filter counts.
func TestSummarizeTasksCountsFlags(t *testing.T) {
	st := store.NewMemory()
	now := time.Now()
	for _, task := range []*model.Task{
		{ID: "both", Name: "both", Schedule: "0 2 * * *", IsPublic: true, Status: model.TaskStatusCompleted, CreatedAt: now, UpdatedAt: now},
		{ID: "dry", Name: "dry", DryRun: true, Status: model.TaskStatusCompleted, CreatedAt: now, UpdatedAt: now},
	} {
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
	}
	summary, err := st.SummarizeTasks(context.Background(), store.TaskQuery{Admin: true})
	if err != nil {
		t.Fatal(err)
	}
	if summary.Flags["scheduled"] != 1 {
		t.Errorf("scheduled flag count = %d, want 1", summary.Flags["scheduled"])
	}
	if summary.Flags["public"] != 1 {
		t.Errorf("public flag count = %d, want 1", summary.Flags["public"])
	}
	if summary.Flags["dry_run"] != 1 {
		t.Errorf("dry_run flag count = %d, want 1", summary.Flags["dry_run"])
	}
}
