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

// patchFixture creates a running task and returns a server plus the task id.
func patchFixture(t *testing.T, userMax int) (*Server, string, *auth.User) {
	t.Helper()
	server := newScheduleTestServer(t)
	server.userMaxShardsPerWorker = userMax
	// The owner must match the patching user, otherwise the ownership check
	// returns 404 before any validation runs.
	owner := &auth.User{Username: "owner"}
	task, aerr := server.buildAndCreateTask(context.Background(), owner, createTaskRequest{
		TaskType:      "sync",
		Name:          "patch target",
		SourceFS:      "source:/src",
		DestinationFS: "destination:/dst",
	})
	if aerr != nil {
		t.Fatalf("create = %v", aerr)
	}
	return server, task.ID, owner
}

// TestPatchMaxShardsPerWorkerRoleLimits pins the PATCH rules: a non-admin may not
// exceed the configured ceiling, may not use 0 (uncapped), and gets a message
// naming his own ceiling rather than the hard one.
func TestPatchMaxShardsPerWorkerRoleLimits(t *testing.T) {
	tests := []struct {
		name    string
		admin   bool
		value   int
		wantErr string
	}{
		{name: "user within limit", value: 2},
		{name: "user above limit", value: 3, wantErr: "exceeds the maximum of 2 for your account; use 1-2"},
		{name: "user asks for uncapped", value: 0, wantErr: "reserved for administrators"},
		{name: "user negative", value: -1, wantErr: "must not be negative"},
		{name: "admin above console max", admin: true, value: 9},
		{name: "admin uncapped", admin: true, value: 0},
		{name: "admin above hard ceiling", admin: true, value: maxTaskShardsPerWorker + 1,
			wantErr: "exceeds the maximum of 100000"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server, id, owner := patchFixture(t, 2)
			patched := &auth.User{Username: owner.Username, IsAdmin: tc.admin}
			ctx := auth.WithUser(context.Background(), patched)

			v := tc.value
			_, aerr := server.humaUpdateTask(ctx, &updateTaskInput{
				ID: id, Body: updateTaskRequest{MaxShardsPerWorker: &v},
			})

			if tc.wantErr != "" {
				if aerr == nil {
					t.Fatalf("expected an error containing %q", tc.wantErr)
				}
				if !strings.Contains(aerr.Error(), tc.wantErr) {
					t.Fatalf("error %q does not contain %q", aerr.Error(), tc.wantErr)
				}
				return
			}
			if aerr != nil {
				t.Fatalf("unexpected error: %v", aerr)
			}
			stored, _ := server.Store.GetTask(id)
			if stored.MaxShardsPerWorker != tc.value {
				t.Fatalf("stored %d, want %d", stored.MaxShardsPerWorker, tc.value)
			}
		})
	}
}

// TestPatchTransfers covers the newly patchable field.
func TestPatchTransfers(t *testing.T) {
	tests := []struct {
		name    string
		value   int
		wantErr string
	}{
		{name: "valid", value: 32},
		{name: "lower bound", value: 1},
		{name: "upper bound", value: 64},
		{name: "zero is rejected", value: 0, wantErr: "transfers must be between 1 and 64"},
		{name: "too large", value: 65, wantErr: "transfers must be between 1 and 64"},
		{name: "negative", value: -1, wantErr: "transfers must be between 1 and 64"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server, id, owner := patchFixture(t, 2)
			ctx := auth.WithUser(context.Background(), &auth.User{Username: owner.Username})

			v := tc.value
			_, aerr := server.humaUpdateTask(ctx, &updateTaskInput{
				ID: id, Body: updateTaskRequest{Transfers: &v},
			})

			if tc.wantErr != "" {
				if aerr == nil || !strings.Contains(aerr.Error(), tc.wantErr) {
					t.Fatalf("error %v does not contain %q", aerr, tc.wantErr)
				}
				return
			}
			if aerr != nil {
				t.Fatalf("unexpected error: %v", aerr)
			}
			stored, _ := server.Store.GetTask(id)
			if stored.Transfers != tc.value {
				t.Fatalf("stored transfers %d, want %d", stored.Transfers, tc.value)
			}
		})
	}
}

// TestPatchTransfersWithShardLimitUsesOneFocusedUpdate makes sure a request
// carrying both dispatch settings writes them in one selective UPDATE, so the
// rest of the task row is never rewritten.
func TestPatchTransfersWithShardLimitUsesOneFocusedUpdate(t *testing.T) {
	server, id, owner := patchFixture(t, 2)
	ctx := auth.WithUser(context.Background(), &auth.User{Username: owner.Username})

	limit, transfers := 2, 16
	if _, aerr := server.humaUpdateTask(ctx, &updateTaskInput{
		ID: id, Body: updateTaskRequest{MaxShardsPerWorker: &limit, Transfers: &transfers},
	}); aerr != nil {
		t.Fatalf("patch = %v", aerr)
	}
	stored, _ := server.Store.GetTask(id)
	if stored.Transfers != 16 {
		t.Fatalf("transfers = %d, want 16 (the focused update path dropped it)", stored.Transfers)
	}
	if stored.MaxShardsPerWorker != 2 {
		t.Fatalf("limit = %d, want 2", stored.MaxShardsPerWorker)
	}
}

// TestPatchTransfersRejectsCanceling covers the status set that matches
// max_shards_per_worker: a task on its way out will not dispatch another shard,
// so accepting a new value would be misleading.
func TestPatchTransfersRejectsCanceling(t *testing.T) {
	server, id, owner := patchFixture(t, 2)
	stored, _ := server.Store.GetTask(id)
	stored.Status = model.TaskStatusCanceling
	if err := server.Store.UpdateTask(stored); err != nil {
		t.Fatal(err)
	}

	v := 16
	_, aerr := server.humaUpdateTask(
		auth.WithUser(context.Background(), &auth.User{Username: owner.Username}),
		&updateTaskInput{ID: id, Body: updateTaskRequest{Transfers: &v}},
	)
	if aerr == nil {
		t.Fatal("expected a conflict for a canceling task")
	}
	var apiErr *apiError
	if !errors.As(aerr, &apiErr) {
		t.Fatalf("error %v is not an *apiError", aerr)
	}
	if apiErr.status != http.StatusConflict {
		t.Fatalf("status = %d, want 409", apiErr.status)
	}
}

// patchRaceStore simulates the scheduler finalizing the task between the PATCH
// handler's read and its write, and records which write path the handler used.
type patchRaceStore struct {
	store.Store
	taskID    string
	finalized bool
	selective bool
	full      bool
}

func (s *patchRaceStore) SetTaskDispatchSettings(id string, maxShardsPerWorker, transfers *int, updatedAt time.Time) error {
	if id == s.taskID && !s.finalized {
		s.finalized = true
		// The scheduler wins the race after the handler read the task.
		_ = s.Store.UpdateTaskStatus(id, model.TaskStatusCompleted, "", time.Now())
	}
	s.selective = true
	return s.Store.SetTaskDispatchSettings(id, maxShardsPerWorker, transfers, updatedAt)
}

func (s *patchRaceStore) UpdateTask(t *model.Task) error {
	s.full = true
	return s.Store.UpdateTask(t)
}

// A PATCH of transfers must not write the task row back: if the scheduler
// finalizes the task after the handler read it, a full-row write would revert
// status to running (and the progress counters with it).
func TestPatchTransfersDoesNotRevertConcurrentFinalize(t *testing.T) {
	mem := store.NewMemory()
	race := &patchRaceStore{Store: mem}
	server := NewServer(race, scheduler.New(mem), nil, nil, nil)

	owner := &auth.User{Username: "owner"}
	task, aerr := server.buildAndCreateTask(context.Background(), owner, createTaskRequest{
		TaskType:      "sync",
		Name:          "race target",
		SourceFS:      "source:/src",
		DestinationFS: "destination:/dst",
	})
	if aerr != nil {
		t.Fatalf("create = %v", aerr)
	}
	race.taskID = task.ID

	v := 16
	out, patchErr := server.humaUpdateTask(
		auth.WithUser(context.Background(), owner),
		&updateTaskInput{ID: task.ID, Body: updateTaskRequest{Transfers: &v}},
	)
	if patchErr != nil {
		t.Fatalf("patch = %v", patchErr)
	}
	// The response and the SSE publish must use the row as stored after the
	// write, not the snapshot read before the simulated finalize.
	if out.Body.Status != model.TaskStatusCompleted || out.Body.Transfers != v {
		t.Fatalf("response = status %s transfers %d, want completed/%d",
			out.Body.Status, out.Body.Transfers, v)
	}

	stored, ok := mem.GetTask(task.ID)
	if !ok {
		t.Fatal("task disappeared")
	}
	if stored.Status != model.TaskStatusCompleted {
		t.Fatalf("status = %s, want completed (PATCH reverted a concurrent finalize)", stored.Status)
	}
	if stored.Transfers != v {
		t.Fatalf("transfers = %d, want %d", stored.Transfers, v)
	}
	if !race.selective || race.full {
		t.Fatalf("write path: selective=%v full=%v, want selective only", race.selective, race.full)
	}
}

// capacity_sharding is fixed at creation: shards may already exist, so a
// PATCH carrying the field is rejected before any write, even for a running
// task. Nothing is written through either path.
func TestPatchCapacityShardingIsReadOnly(t *testing.T) {
	mem := store.NewMemory()
	race := &patchRaceStore{Store: mem}
	server := NewServer(race, scheduler.New(mem), nil, nil, nil)

	owner := &auth.User{Username: "owner"}
	task, aerr := server.buildAndCreateTask(context.Background(), owner, createTaskRequest{
		TaskType:      "sync",
		Name:          "capacity read-only target",
		SourceFS:      "source:/src",
		DestinationFS: "destination:/dst",
		FilterType:    string(model.FilterFileList),
		FilterPaths:   []string{"a.bin"},
	})
	if aerr != nil {
		t.Fatalf("create = %v", aerr)
	}
	race.taskID = task.ID

	on := true
	_, patchErr := server.humaUpdateTask(
		auth.WithUser(context.Background(), owner),
		&updateTaskInput{ID: task.ID, Body: updateTaskRequest{CapacitySharding: &on}},
	)
	var apiErr *apiError
	if !errors.As(patchErr, &apiErr) || apiErr.status != http.StatusBadRequest {
		t.Fatalf("patch error = %v, want 400", patchErr)
	}
	if !strings.Contains(apiErr.Message, "fixed at task creation") {
		t.Fatalf("message = %q, want an explicit immutable-field error", apiErr.Message)
	}
	if race.selective || race.full {
		t.Fatalf("write path: selective=%v full=%v, want no write", race.selective, race.full)
	}
	stored, ok := mem.GetTask(task.ID)
	if !ok {
		t.Fatal("task disappeared")
	}
	if stored.CapacitySharding {
		t.Fatal("capacity_sharding changed despite the rejected PATCH")
	}
}
