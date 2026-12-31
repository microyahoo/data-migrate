package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/baseline"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// observedMemoryLocker is a real Memory locker (so contention is actually
// enforced) that counts how many leases were acquired and released.
type observedMemoryLocker struct {
	*baseline.Memory
	lockLeases atomic.Int32
	releases   atomic.Int32
}

func (l *observedMemoryLocker) LockLease(ctx context.Context, name string, ttl time.Duration) (baseline.Lease, error) {
	lease, err := l.Memory.LockLease(ctx, name, ttl)
	if err != nil {
		return nil, err
	}
	l.lockLeases.Add(1)
	return &observedLease{Lease: lease, releases: &l.releases}, nil
}

type observedLease struct {
	baseline.Lease
	releases *atomic.Int32
}

func (l *observedLease) Release(ctx context.Context) error {
	l.releases.Add(1)
	return l.Lease.Release(ctx)
}

// commandExecutor runs onUpdate for an update_remote_config command and answers
// every other command (e.g. the local-mount refresh enqueued after a delete)
// immediately.
type commandExecutor struct {
	onUpdate func(ctx context.Context, workerID string, commandType string) error
}

func (e *commandExecutor) Execute(ctx context.Context, workerID, _, commandType string, _ *agentv1.Command) (store.AgentCommandOutcome, error) {
	if e.onUpdate != nil {
		if err := e.onUpdate(ctx, workerID, commandType); err != nil {
			return store.AgentCommandOutcome{}, err
		}
	}
	return store.AgentCommandOutcome{
		Status: agentcontract.CommandCompleted, Complete: true, ResultType: commandType,
		ResultData: []byte(`{}`),
	}, nil
}

// TestDeleteRemoteReleasesBindingLockBeforeWorkerPush is the regression for the
// lock held across synchronous Worker I/O: after DELETE /api/remotes/{id}
// writes the store it must release the remote-bindings lock BEFORE pushing the
// authoritative inventory to every online Worker. While that push is blocked on
// a slow Worker, a concurrent landing-target binding request must still be
// served instead of stalling on the in-process mutex (or getting 409 on another
// replica).
func TestDeleteRemoteReleasesBindingLockBeforeWorkerPush(t *testing.T) {
	st := store.NewMemory()
	for _, remote := range []*model.Remote{
		{ID: "victim", Name: "victim", Type: "s3", Params: map[string]string{"dm_region": "test"}},
		{ID: "archive", Name: "archive", Type: "s3", Params: map[string]string{"dm_region": "idc"}},
	} {
		if err := st.CreateRemote(remote); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.RegisterWorker(&model.Worker{
		ID: "slow-worker", Region: "test", ConnectionState: "connected",
		SchedulingState: "enabled", HealthState: "healthy",
	}); err != nil {
		t.Fatal(err)
	}
	locker := &observedMemoryLocker{Memory: baseline.NewMemory()}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.Locker = locker

	pushStarted := make(chan struct{})
	releasePush := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releasePush) }) }
	// Never leave the handler blocked if the test fails early.
	t.Cleanup(release)

	var pushOnce sync.Once
	srv.AgentCommands = &commandExecutor{onUpdate: func(ctx context.Context, workerID, commandType string) error {
		if commandType != "update_remote_config" {
			return nil
		}
		if workerID != "slow-worker" {
			t.Errorf("config push targeted unexpected worker %q", workerID)
		}
		pushOnce.Do(func() { close(pushStarted) })
		select {
		case <-releasePush:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}

	deleteReq := adminRegionRequest(http.MethodDelete, "/api/remotes/victim", nil)
	deleteReq.SetPathValue("id", "victim")
	deleteRec := httptest.NewRecorder()
	deleteDone := make(chan struct{})
	go func() {
		srv.handleDeleteRemote(deleteRec, deleteReq)
		close(deleteDone)
	}()

	select {
	case <-pushStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("delete did not reach the Worker push")
	}

	// The store write is already committed and the binding lock must already be
	// released while the Worker push is still in flight.
	if _, exists := st.GetRemote("victim"); exists {
		t.Fatal("remote still present in store while Worker push is running")
	}
	if got := locker.releases.Load(); got != 1 {
		t.Fatalf("binding leases released before Worker push = %d, want 1 (lock still held across Worker I/O?)", got)
	}

	// A concurrent binding request must not block on the in-process mutex while
	// the slow Worker is still being pushed to.
	bindDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		bindDone <- callLandingTarget(t, srv, http.MethodPut, "/api/regions/volcengine/landing-target", `{"remote_id":"archive","bucket":"b"}`, true)
	}()
	select {
	case rec := <-bindDone:
		if rec.Code != http.StatusNoContent {
			release()
			t.Fatalf("concurrent binding while Worker push in flight status=%d body=%s", rec.Code, rec.Body.String())
		}
	case <-time.After(1500 * time.Millisecond):
		release()
		t.Fatal("landing-target binding blocked on the remote bindings lock while the delete handler was pushing to Workers")
	}

	// Let the push finish; Release is called both explicitly and by the deferred
	// safety net, so the lease must still be released exactly once and the guard
	// must not panic or double-unlock.
	release()
	select {
	case <-deleteDone:
	case <-time.After(2 * time.Second):
		t.Fatal("delete handler did not finish after the Worker push was released")
	}
	if deleteRec.Code != http.StatusNoContent {
		t.Fatalf("delete status=%d body=%s", deleteRec.Code, deleteRec.Body.String())
	}
	// Two leases were acquired (delete + concurrent bind) and each was released
	// exactly once; the delete's explicit Release plus deferred Release must not
	// have released anything twice (which would be a panic or a stray unlock).
	if got := locker.lockLeases.Load(); got != 2 {
		t.Fatalf("lease acquisitions = %d, want 2 (delete + concurrent bind)", got)
	}
	if got := locker.releases.Load(); got != 2 {
		t.Fatalf("lease releases after both requests completed = %d, want exactly 2 (one per lease; idempotent explicit + deferred release)", got)
	}
}

// A scriptedCountingLocker does not implement LeaseLocker, covering the
// fallback path whose unlock closure must also run once.
type scriptedCountingLocker struct{ unlocks atomic.Int32 }

func (l *scriptedCountingLocker) Lock(context.Context, string, time.Duration) (func(), error) {
	return func() { l.unlocks.Add(1) }, nil
}

func TestRemoteBindingsGuardReleaseIsIdempotent(t *testing.T) {
	t.Run("lease locker", func(t *testing.T) {
		srv, _ := newLandingTargetTestServer(t)
		srv.Locker = baseline.NewMemory()
		guard, err := srv.acquireRemoteBindingsLock(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		guard.Release()
		guard.Release() // must be a no-op: close(stop)/release/unlock happen once
		// The lock is actually free again: a new guard for the same key acquires.
		again, err := srv.acquireRemoteBindingsLock(context.Background())
		if err != nil {
			t.Fatalf("re-acquire after double release: %v", err)
		}
		again.Release()
	})
	t.Run("plain locker fallback", func(t *testing.T) {
		srv, _ := newLandingTargetTestServer(t)
		locker := &scriptedCountingLocker{}
		srv.Locker = locker
		guard, err := srv.acquireRemoteBindingsLock(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		guard.Release()
		guard.Release()
		if got := locker.unlocks.Load(); got != 1 {
			t.Fatalf("underlying unlock calls = %d, want 1", got)
		}
		// The in-process mutex was released too: a second guard can be acquired.
		again, err := srv.acquireRemoteBindingsLock(context.Background())
		if err != nil {
			t.Fatalf("re-acquire after double release: %v", err)
		}
		again.Release()
		if got := locker.unlocks.Load(); got != 2 {
			t.Fatalf("underlying unlock calls after second guard = %d, want 2", got)
		}
	})
	t.Run("nil guard is safe", func(t *testing.T) {
		var guard *remoteBindingsGuard
		guard.Release()
	})
}
