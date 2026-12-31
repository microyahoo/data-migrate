package api

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// TestCronMatchesFieldExpansion covers the field syntax the API promises to
// support, plus the two forms that used to pass validation but never fire.
func TestCronMatchesFieldExpansion(t *testing.T) {
	cases := []struct {
		name  string
		expr  string
		at    time.Time
		again time.Time // a time one minute later that must NOT match
	}{
		{"exact daily", "0 2 * * *", time.Date(2026, 10, 21, 2, 0, 0, 0, time.Local), time.Date(2026, 10, 21, 2, 1, 0, 0, time.Local)},
		{"every minute", "* * * * *", time.Date(2026, 10, 21, 13, 37, 0, 0, time.Local), time.Time{}},
		{"step minutes", "*/15 * * * *", time.Date(2026, 10, 21, 0, 45, 0, 0, time.Local), time.Date(2026, 10, 21, 0, 46, 0, 0, time.Local)},
		{"range hours", "0 9-17 * * *", time.Date(2026, 10, 21, 17, 0, 0, 0, time.Local), time.Date(2026, 10, 21, 18, 0, 0, 0, time.Local)},
		{"comma list", "0 2,14 * * *", time.Date(2026, 10, 21, 14, 0, 0, 0, time.Local), time.Date(2026, 10, 21, 15, 0, 0, 0, time.Local)},
		{"sunday as 0", "0 3 * * 0", time.Date(2026, 10, 25, 3, 0, 0, 0, time.Local), time.Date(2026, 10, 26, 3, 0, 0, 0, time.Local)},
		// 2026-10-25 is a Sunday. 7 must behave like 0 instead of never firing.
		{"sunday as 7", "0 3 * * 7", time.Date(2026, 10, 25, 3, 0, 0, 0, time.Local), time.Date(2026, 10, 26, 3, 0, 0, 0, time.Local)},
		{"monthly", "0 1 1 * *", time.Date(2026, 11, 1, 1, 0, 0, 0, time.Local), time.Date(2026, 11, 2, 1, 0, 0, 0, time.Local)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if !cronMatches(tc.expr, tc.at) {
				t.Fatalf("%q should match %s", tc.expr, tc.at)
			}
			if !tc.again.IsZero() && cronMatches(tc.expr, tc.again) {
				t.Fatalf("%q should not match %s", tc.expr, tc.again)
			}
		})
	}
}

// TestCronDayOfMonthAndWeekBothApply documents the deliberate difference from
// Vixie cron: both day fields must match, there is no either-field OR.
func TestCronDayOfMonthAndWeekBothApply(t *testing.T) {
	// 2026-10-01 is a Thursday, 2026-11-01 is a Sunday.
	firstOfMonthThursday := time.Date(2026, 10, 1, 2, 0, 0, 0, time.Local)
	firstOfMonthSunday := time.Date(2026, 11, 1, 2, 0, 0, 0, time.Local)
	if cronMatches("0 2 1 * 0", firstOfMonthThursday) {
		t.Fatal("dom+dow must require both fields to match, not either one")
	}
	if !cronMatches("0 2 1 * 0", firstOfMonthSunday) {
		t.Fatal("dom+dow should fire when both the 1st and Sunday coincide")
	}
}

// TestValidateCronRejectsBadExpressions guards the create/PATCH validation:
// every expression here previously passed silently and produced a task that
// was stored but never ran.
func TestValidateCronRejectsBadExpressions(t *testing.T) {
	bad := map[string]string{
		"four fields":         "0 2 * *",
		"six fields":          "0 2 * * * *",
		"minute out of range": "60 2 * * *",
		"hour out of range":   "0 25 * * *",
		"day out of range":    "0 2 32 * *",
		"month out of range":  "0 2 * 13 *",
		"dow out of range":    "0 2 * * 8",
		"reversed range":      "0 17-9 * * *",
		"named weekday":       "0 2 * * MON",
		"daily macro":         "@daily",
		"step without value":  "*/0 * * * *",
		"empty list item":     "0 2,,3 * * *",
		"february 30":         "0 0 30 2 *",
		"garbage":             "every day",
	}
	for name, expr := range bad {
		t.Run(name, func(t *testing.T) {
			if err := validateCron(expr); err == nil {
				t.Fatalf("validateCron(%q) = nil, want an error", expr)
			}
		})
	}
}

func TestValidateCronAcceptsSupportedExpressions(t *testing.T) {
	good := []string{
		"* * * * *",
		"0 2 * * *",
		"*/15 * * * *",
		"0 9-17 * * 1-5",
		"0 2,14 * * *",
		"0 1 1 * *",
		"0 3 * * 0",
		"0 3 * * 7",
		// Leap day parses and does fire, just rarely: the search horizon has to
		// reach past four years for this to be accepted.
		"0 0 29 2 *",
	}
	for _, expr := range good {
		if err := validateCron(expr); err != nil {
			t.Errorf("validateCron(%q) = %v, want nil", expr, err)
		}
	}
}

// TestCronNextIsStableForScheduledExpressions checks that a valid expression
// always yields a next run time, which is what keeps next_run_at non-nil.
func TestCronNextIsStableForScheduledExpressions(t *testing.T) {
	now := time.Date(2026, 10, 21, 13, 37, 0, 0, time.Local)
	for _, expr := range []string{"0 2 * * *", "*/15 * * * *", "0 3 * * 0", "0 1 1 * *"} {
		next, ok := cronNext(expr, now)
		if !ok {
			t.Fatalf("cronNext(%q) reported no next run", expr)
		}
		if !next.After(now) {
			t.Fatalf("cronNext(%q) = %s, want a time after %s", expr, next, now)
		}
	}
}

// newScheduleTestServer builds a Server backed by an in-memory store with the
// minimum wiring the schedule handlers touch.
func newScheduleTestServer(t *testing.T) *Server {
	t.Helper()
	st := store.NewMemory()
	return NewServer(st, scheduler.New(st), nil, nil, nil)
}

// TestTriggerScheduledTasksSkipsManifestTasks covers the regression that made
// a cron-triggered manifest task spin forever: doScan refuses ManifestMode, so
// the trigger must not move such a task to pending in the first place.
func TestTriggerScheduledTasksSkipsManifestTasks(t *testing.T) {
	server := newScheduleTestServer(t)
	server.Store.CreateTask(&model.Task{
		ID: "manifest-task", Name: "manifest", Schedule: "* * * * *",
		SourceFS: "a:/src", DestinationFS: "b:/dst",
		Status: model.TaskStatusCompleted, ManifestMode: true,
		CreatedAt: time.Now().Add(-time.Hour), UpdatedAt: time.Now(),
	})
	server.triggerScheduledTasks(context.Background(), time.Now())
	task, ok := server.Store.GetTask("manifest-task")
	if !ok {
		t.Fatal("task disappeared")
	}
	if task.Status != model.TaskStatusCompleted {
		t.Fatalf("manifest task status = %s, want completed (cron must not queue it)", task.Status)
	}
	if task.LastRunAt != nil {
		t.Fatal("manifest task should not record a cron run")
	}
}

// A scan-generated manifest is rebuilt by every scan, so cron must queue it.
// Only user-supplied manifests are skipped: their shard plan lives in the
// manifest and re-scanning would delete it.
func TestTriggerScheduledTasksQueuesScanManifestTasks(t *testing.T) {
	server := newScheduleTestServer(t)
	server.Store.CreateTask(&model.Task{
		ID: "scan-manifest-task", Name: "scan-manifest", Schedule: "* * * * *",
		SourceFS: "a:/src", DestinationFS: "b:/dst",
		Status: model.TaskStatusCompleted, ManifestMode: true,
		ManifestSource: manifestSourceScan,
		CreatedAt:      time.Now().Add(-time.Hour), UpdatedAt: time.Now(),
	})
	server.triggerScheduledTasks(context.Background(), time.Now())
	task, ok := server.Store.GetTask("scan-manifest-task")
	if !ok {
		t.Fatal("task disappeared")
	}
	if task.Status != model.TaskStatusPending {
		t.Fatalf("scan manifest task status = %s, want pending (cron must queue it)", task.Status)
	}
	if task.LastRunAt == nil {
		t.Fatal("scan manifest task should record a cron run")
	}
}

// TestTriggerScheduledTasksSkipsDeletingTasks guards the resurrection race:
// flipping a deleting task back to pending would let it be re-dispatched while
// its rows are being removed.
func TestTriggerScheduledTasksSkipsDeletingTasks(t *testing.T) {
	server := newScheduleTestServer(t)
	server.Store.CreateTask(&model.Task{
		ID: "deleting-task", Name: "deleting", Schedule: "* * * * *",
		SourceFS: "a:/src", DestinationFS: "b:/dst",
		Status:    model.TaskStatusDeleting,
		CreatedAt: time.Now().Add(-time.Hour), UpdatedAt: time.Now(),
	})
	server.triggerScheduledTasks(context.Background(), time.Now())
	task, _ := server.Store.GetTask("deleting-task")
	if task.Status != model.TaskStatusDeleting {
		t.Fatalf("deleting task status = %s, want it left alone", task.Status)
	}
}

// TestTriggerScheduledTasksQueuesPlainTask is the positive case: a plain task
// whose expression matches is moved back to pending and gets next_run_at.
func TestTriggerScheduledTasksQueuesPlainTask(t *testing.T) {
	server := newScheduleTestServer(t)
	server.Store.CreateTask(&model.Task{
		ID: "plain-task", Name: "plain", Schedule: "* * * * *",
		SourceFS: "a:/src", DestinationFS: "b:/dst",
		Status:    model.TaskStatusCompleted,
		CreatedAt: time.Now().Add(-time.Hour), UpdatedAt: time.Now(),
	})
	now := time.Now()
	server.triggerScheduledTasks(context.Background(), now)
	task, ok := server.Store.GetTask("plain-task")
	if !ok {
		t.Fatal("task disappeared")
	}
	if task.Status != model.TaskStatusPending {
		t.Fatalf("status = %s, want pending", task.Status)
	}
	if task.LastRunAt == nil {
		t.Fatal("last_run_at should record the trigger")
	}
	if task.NextRunAt == nil || !task.NextRunAt.After(now) {
		t.Fatalf("next_run_at = %v, want a time after %s", task.NextRunAt, now)
	}
}

// TestListScheduledTasksSkipsUnscheduledTasks keeps the per-minute cron scan
// from touching the whole task table.
func TestListScheduledTasksSkipsUnscheduledTasks(t *testing.T) {
	st := store.NewMemory()
	now := time.Now()
	st.CreateTask(&model.Task{ID: "scheduled", Name: "scheduled", Schedule: "0 2 * * *", Status: model.TaskStatusCompleted, CreatedAt: now, UpdatedAt: now})
	st.CreateTask(&model.Task{ID: "manual", Name: "manual", Status: model.TaskStatusCompleted, CreatedAt: now, UpdatedAt: now})

	got := st.ListScheduledTasks()
	if len(got) != 1 {
		t.Fatalf("ListScheduledTasks returned %d tasks, want 1", len(got))
	}
	if got[0].ID != "scheduled" {
		t.Fatalf("ListScheduledTasks returned %q, want the scheduled task", got[0].ID)
	}
}

// TestCronErrorMessageNamesTheField keeps the 400 body actionable: callers
// need to know which field was wrong, not just that validation failed.
func TestCronErrorMessageNamesTheField(t *testing.T) {
	err := validateCron("0 25 * * *")
	if err == nil {
		t.Fatal("want an error")
	}
	if !strings.Contains(err.Error(), "hour") {
		t.Fatalf("error %q should name the offending field", err)
	}
}

// TestCreateTaskRejectsInvalidSchedule covers the create path: a malformed
// expression must fail the request rather than be stored as an inert task.
func TestCreateTaskRejectsInvalidSchedule(t *testing.T) {
	server := newScheduleTestServer(t)
	admin := &auth.User{Username: "admin", IsAdmin: true}
	for _, expr := range []string{"0 25 * * *", "@daily", "0 2 * *", "0 0 30 2 *"} {
		_, err := server.buildAndCreateTask(context.Background(), admin, createTaskRequest{
			TaskType:      "sync",
			Name:          "bad cron",
			SourceFS:      "source:/src",
			DestinationFS: "destination:/dst",
			Schedule:      expr,
		})
		var responseError *apiError
		if !errors.As(err, &responseError) || responseError.GetStatus() != http.StatusBadRequest {
			t.Fatalf("schedule %q: error = %v, want 400", expr, err)
		}
		if !strings.Contains(responseError.Message, "schedule") {
			t.Errorf("schedule %q: message %q should mention schedule", expr, responseError.Message)
		}
	}
	if stored := server.Store.ListTasks(); len(stored) != 0 {
		t.Fatalf("invalid schedules should not be stored, got %d tasks", len(stored))
	}
}

// TestCreateTaskRejectsScheduleOnManifestTasks covers the restriction that
// keeps a cron trigger from driving a task whose re-run path resets shards.
func TestCreateTaskRejectsScheduleOnManifestTasks(t *testing.T) {
	cases := []struct {
		name string
		req  createTaskRequest
	}{
		{"manifest_mode", createTaskRequest{ManifestMode: true, FilterType: "file_list"}},
		{"list_first_copy", createTaskRequest{ListFirstCopy: true}},
		{"diff_precheck", createTaskRequest{DiffPrecheck: true, ConflictPolicy: "skip"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := newScheduleTestServer(t)
			req := tc.req
			req.TaskType = "sync"
			req.Name = "manifest cron"
			req.SourceFS = "source:/src"
			req.DestinationFS = "destination:/dst"
			req.Schedule = "0 2 * * *"
			_, err := server.buildAndCreateTask(context.Background(), &auth.User{Username: "admin", IsAdmin: true}, req)
			var responseError *apiError
			if !errors.As(err, &responseError) || responseError.GetStatus() != http.StatusBadRequest {
				t.Fatalf("error = %v, want 400", err)
			}
			if !strings.Contains(responseError.Message, "scan") {
				t.Errorf("message %q should point at the manual re-run path", responseError.Message)
			}
		})
	}
}

// TestCreateTaskAcceptsScheduleOnPlainSync is the happy path: a plain sync
// task keeps its expression and receives a computed next_run_at.
func TestCreateTaskAcceptsScheduleOnPlainSync(t *testing.T) {
	server := newScheduleTestServer(t)
	task, aerr := server.buildAndCreateTask(context.Background(), &auth.User{Username: "admin", IsAdmin: true}, createTaskRequest{
		TaskType:      "sync",
		Name:          "nightly sync",
		SourceFS:      "source:/src",
		DestinationFS: "destination:/dst",
		Schedule:      "0 2 * * *",
	})
	if aerr != nil {
		t.Fatalf("create = %v", aerr)
	}
	if task.Schedule != "0 2 * * *" {
		t.Fatalf("schedule = %q, want it preserved", task.Schedule)
	}
	if task.NextRunAt == nil {
		t.Fatal("next_run_at should be computed for a scheduled task")
	}
	if task.NextRunAt.Hour() != 2 || task.NextRunAt.Minute() != 0 {
		t.Fatalf("next_run_at = %v, want the next 02:00 in local time", task.NextRunAt)
	}
}

// TestUpdateTaskRejectsInvalidSchedule covers the PATCH path and, importantly,
// that a rejected patch leaves the stored task untouched.
func TestUpdateTaskRejectsInvalidSchedule(t *testing.T) {
	server := newScheduleTestServer(t)
	task, aerr := server.buildAndCreateTask(context.Background(), &auth.User{Username: "admin", IsAdmin: true}, createTaskRequest{
		TaskType:      "sync",
		Name:          "patch target",
		SourceFS:      "source:/src",
		DestinationFS: "destination:/dst",
		Schedule:      "0 2 * * *",
	})
	if aerr != nil {
		t.Fatalf("create = %v", aerr)
	}

	ctx := auth.WithUser(context.Background(), &auth.User{Username: "admin", IsAdmin: true})
	bad := "0 25 * * *"
	_, patchErr := server.humaUpdateTask(ctx, &updateTaskInput{ID: task.ID, Body: updateTaskRequest{Schedule: &bad}})
	var responseError *apiError
	if !errors.As(patchErr, &responseError) || responseError.GetStatus() != http.StatusBadRequest {
		t.Fatalf("patch error = %v, want 400", patchErr)
	}
	stored, ok := server.Store.GetTask(task.ID)
	if !ok {
		t.Fatal("task disappeared")
	}
	if stored.Schedule != "0 2 * * *" {
		t.Fatalf("schedule = %q, want the rejected patch to leave it unchanged", stored.Schedule)
	}

	// Clearing with an empty string stays allowed.
	empty := ""
	if _, aerr := server.humaUpdateTask(ctx, &updateTaskInput{ID: task.ID, Body: updateTaskRequest{Schedule: &empty}}); aerr != nil {
		t.Fatalf("clear schedule = %v, want it accepted", aerr)
	}
	stored, _ = server.Store.GetTask(task.ID)
	if stored.Schedule != "" || stored.NextRunAt != nil {
		t.Fatalf("schedule=%q next_run_at=%v, want both cleared", stored.Schedule, stored.NextRunAt)
	}
}
