package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// newRetryTestServer builds a Server with an in-memory store and a no-op
// (non-Redis) event hub, suitable for exercising handleRetryShard.
func newRetryTestServer(st store.Store) *Server {
	return &Server{Store: st, Scheduler: scheduler.New(st), Hub: NewEventHub(nil, "")}
}

func adminRetryRequest(shardID string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/api/shards/"+shardID+"/retry", nil)
	return req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
}

// A failed shard whose task is canceled must not be retried: the scheduler
// never dispatches work for a canceled task, so a re-queued shard would be
// flipped straight back to failed. The handler rejects it with 409 and leaves
// the shard failed.
func TestHandleRetryShardRejectedForCanceledTask(t *testing.T) {
	for _, status := range []model.TaskStatus{model.TaskStatusCanceled, model.TaskStatusCanceling} {
		t.Run(string(status), func(t *testing.T) {
			st := store.NewMemory()
			if err := st.CreateTask(&model.Task{ID: "t1", Status: status}); err != nil {
				t.Fatal(err)
			}
			if err := st.CreateShard(&model.Shard{ID: "s1", TaskID: "t1", Status: model.ShardStatusFailed}); err != nil {
				t.Fatal(err)
			}

			srv := newRetryTestServer(st)
			rec := httptest.NewRecorder()
			srv.Routes().ServeHTTP(rec, adminRetryRequest("s1"))

			if rec.Code != http.StatusConflict {
				t.Fatalf("status = %d, want 409; body = %s", rec.Code, rec.Body.String())
			}
			got, _ := st.GetShard("s1")
			if got.Status != model.ShardStatusFailed {
				t.Fatalf("shard status = %s, want failed (retry must be a no-op)", got.Status)
			}
		})
	}
}

// A failed shard on a still-active (failed) task is retried normally: the shard
// returns to pending and the task is pulled back to running.
func TestHandleRetryShardRequeuesForActiveTask(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateTask(&model.Task{ID: "t1", Status: model.TaskStatusFailed}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(&model.Shard{
		ID: "s1", TaskID: "t1", Status: model.ShardStatusFailed,
		BytesDone: 100, FilesDone: 5, TotalFiles: 5, LastError: "boom",
	}); err != nil {
		t.Fatal(err)
	}

	srv := newRetryTestServer(st)
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, adminRetryRequest("s1"))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", rec.Code, rec.Body.String())
	}
	got, _ := st.GetShard("s1")
	if got.Status != model.ShardStatusPending {
		t.Fatalf("shard status = %s, want pending", got.Status)
	}
	// A retry re-runs the same file set, so counters reset to 0 rather than
	// accumulating into prev — otherwise the task over-counts by the retry number.
	if got.BytesDonePrev != 0 || got.FilesDonePrev != 0 {
		t.Fatalf("prev totals not reset: bytesPrev=%d filesPrev=%d", got.BytesDonePrev, got.FilesDonePrev)
	}
	if got.BytesDone != 0 || got.FilesDone != 0 {
		t.Fatalf("current totals not reset: bytes=%d files=%d", got.BytesDone, got.FilesDone)
	}
	task, _ := st.GetTask("t1")
	if task.Status != model.TaskStatusRunning {
		t.Fatalf("task status = %s, want running", task.Status)
	}
	// The handler reconciles the task counters before replying: the zeroed
	// shard must stop contributing its done counts right away while the
	// preserved TotalFiles keeps the denominator for refresh / API fallbacks.
	if task.ShardFilesDone != 0 || task.TotalFiles != 5 {
		t.Fatalf("task counters after retry: files=%d total=%d, want 0/5 (zeroed done, preserved denominator)", task.ShardFilesDone, task.TotalFiles)
	}
}

// A reverted scan manifest has no usable shard plan. Retrying one of its
// retained shards used to flip the failed task back to running and re-dispatch
// the partial manifest, which could end as a "completed" task that copied only
// part of the source. The handler must refuse it; only a rescan may rebuild.
func TestHandleRetryShardRejectedForRevertedScanManifest(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateTask(&model.Task{
		ID: "t1", Status: model.TaskStatusFailed, ManifestState: model.ManifestStateReverted,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(&model.Shard{ID: "s1", TaskID: "t1", Status: model.ShardStatusFailed}); err != nil {
		t.Fatal(err)
	}

	srv := newRetryTestServer(st)
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, adminRetryRequest("s1"))

	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409; body = %s", rec.Code, rec.Body.String())
	}
	got, _ := st.GetShard("s1")
	if got.Status != model.ShardStatusFailed {
		t.Fatalf("shard status = %s, want failed (retry must be a no-op)", got.Status)
	}
	task, _ := st.GetTask("t1")
	if task.Status != model.TaskStatusFailed {
		t.Fatalf("task status = %s, want failed (retry must not revive it)", task.Status)
	}
}

// Retrying a failed shard requires the parent task type's Create action on top
// of dataflux_shard:Retry: the injected authorizer is consulted after the
// ownership check. A denial is 403, an IAM failure fails closed with 503, and
// the owner/admin model is unchanged.
func TestHandleRetryShardRequiresParentTaskCreateAction(t *testing.T) {
	owner := &auth.User{Provider: "iam", Subject: "alice", Username: "alice"}
	newFixture := func(t *testing.T) (*Server, *store.Memory) {
		st := store.NewMemory()
		if err := st.CreateTask(&model.Task{ID: "t1", Owner: owner.OwnershipID(), TaskType: model.TaskTypeLanding, Status: model.TaskStatusFailed}); err != nil {
			t.Fatal(err)
		}
		if err := st.CreateShard(&model.Shard{ID: "s1", TaskID: "t1", Status: model.ShardStatusFailed}); err != nil {
			t.Fatal(err)
		}
		return newRetryTestServer(st), st
	}
	ownerReqWith := func(u *auth.User) *http.Request {
		req := httptest.NewRequest(http.MethodPost, "/api/shards/s1/retry", nil)
		req.SetPathValue("id", "s1")
		return req.WithContext(auth.WithUser(req.Context(), u))
	}

	// Allowed: the authorizer sees the parent landing task and its owner key.
	srv, _ := newFixture(t)
	called := 0
	srv.AuthorizeShardRetry = func(_ context.Context, _ *http.Request, u *auth.User, task *model.Task) (bool, error) {
		called++
		if task.ID != "t1" || task.TaskType != model.TaskTypeLanding || u.Username != "alice" {
			t.Fatalf("authorizer got task=%+v user=%+v", task, u)
		}
		return true, nil
	}
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, ownerReqWith(owner))
	if rec.Code != http.StatusOK || called != 1 {
		t.Fatalf("allowed retry status=%d calls=%d body=%s", rec.Code, called, rec.Body.String())
	}

	// Denied: 403 and the shard stays failed.
	srv, _ = newFixture(t)
	srv.AuthorizeShardRetry = func(context.Context, *http.Request, *auth.User, *model.Task) (bool, error) {
		return false, nil
	}
	rec = httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, ownerReqWith(owner))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("denied retry status=%d body=%s", rec.Code, rec.Body.String())
	}
	if got, _ := srv.Store.GetShard("s1"); got.Status != model.ShardStatusFailed {
		t.Fatalf("denied retry changed shard status to %s", got.Status)
	}

	// IAM error: 503 fail-closed, no mutation.
	srv.AuthorizeShardRetry = func(context.Context, *http.Request, *auth.User, *model.Task) (bool, error) {
		return false, context.DeadlineExceeded
	}
	rec = httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, ownerReqWith(owner))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("failing retry status=%d body=%s", rec.Code, rec.Body.String())
	}
	if got, _ := srv.Store.GetShard("s1"); got.Status != model.ShardStatusFailed {
		t.Fatalf("failing retry changed shard status to %s", got.Status)
	}

	// Non-owner still gets 404 without the authorizer being consulted.
	srv.AuthorizeShardRetry = func(context.Context, *http.Request, *auth.User, *model.Task) (bool, error) {
		t.Fatal("authorizer called for a non-owner")
		return false, nil
	}
	rec = httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, ownerReqWith(&auth.User{Provider: "iam", Subject: "bob", Username: "bob"}))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("non-owner retry status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Admins still retry without the extra check (Guard allows admins; the
	// injected authorizer itself is not expected to be reached with IsAdmin in
	// production, but a bare authorizer here lets us prove the admin owner path
	// is unchanged).
	srv, _ = newFixture(t)
	srv.AuthorizeShardRetry = func(_ context.Context, _ *http.Request, u *auth.User, _ *model.Task) (bool, error) {
		return u.IsAdmin, nil
	}
	rec = httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, adminRetryRequest("s1"))
	if rec.Code != http.StatusOK {
		t.Fatalf("admin retry status=%d body=%s", rec.Code, rec.Body.String())
	}
}
