package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/baseline"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// scriptedLocker is a baseline.Locker whose Lock result the test controls. It
// deliberately does NOT implement LeaseLocker, covering the fallback path used
// by third-party lockers.
type scriptedLocker struct {
	err   error
	calls int
}

func (l *scriptedLocker) Lock(ctx context.Context, taskID string, ttl time.Duration) (func(), error) {
	l.calls++
	if l.err != nil {
		return nil, l.err
	}
	return func() {}, nil
}

// countingRemoteWrites wraps Memory and records writes so a failed lease
// verification can be asserted to have happened before any write.
type countingRemoteWrites struct {
	*store.Memory
	updates int
	deletes int
}

func (s *countingRemoteWrites) UpdateRemote(r *model.Remote) error {
	s.updates++
	return s.Memory.UpdateRemote(r)
}

func (s *countingRemoteWrites) UpdateRemotes(rs []*model.Remote) error {
	s.updates++
	return s.Memory.UpdateRemotes(rs)
}

func (s *countingRemoteWrites) DeleteRemote(id string) error {
	s.deletes++
	return s.Memory.DeleteRemote(id)
}

func TestRemoteBindingsLockClassifiesBusyAndBackendErrors(t *testing.T) {
	srv, _ := newLandingTargetTestServer(t)
	srv.Locker = &scriptedLocker{err: errors.New("dial tcp redis: connection refused")}

	rec := callLandingTarget(t, srv, http.MethodPut, "/api/regions/volcengine/landing-target", `{"remote_id":"archive","bucket":"b"}`, true)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("lock backend failure status=%d, want 503; body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), errRemoteBindingsUnavailable.Error()) {
		t.Fatalf("503 body does not mention the lock service: %s", rec.Body.String())
	}

	// Real contention must stay a retryable 409 naming the concurrent writer.
	base, _ := newLandingTargetTestServer(t)
	contender, err := baseline.NewMemory().LockLease(context.Background(), remoteBindingsLockKey, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer contender.Release(context.Background())
	base.Locker = &scriptedLocker{err: fmt.Errorf("scan for task %s is already running on another instance: %w", remoteBindingsLockKey, baseline.ErrLockBusy)}
	rec = callLandingTarget(t, base, http.MethodPut, "/api/regions/volcengine/landing-target", `{"remote_id":"archive","bucket":"b"}`, true)
	if rec.Code != http.StatusConflict {
		t.Fatalf("lock contention status=%d, want 409; body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), errRemoteBindingsBusy.Error()) {
		t.Fatalf("409 body does not mention the concurrent modification: %s", rec.Body.String())
	}
}

// updateRemoteLocked maps the guard error to the same HTTP classes as the
// landing-target handlers: 409 for contention, 503 for a lock backend failure.
func TestUpdateRemoteLockErrorClassification(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRemote(&model.Remote{ID: "r1", Name: "r1", Type: "s3", Params: map[string]string{"dm_region": "aliyun"}}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.Locker = &scriptedLocker{err: errors.New("redis unavailable")}
	_, aerr := srv.updateRemoteLocked(context.Background(), "r1", remoteRequest{}, nil)
	if aerr == nil || aerr.status != http.StatusServiceUnavailable {
		t.Fatalf("updateRemoteLocked lock backend error = %#v, want 503", aerr)
	}
	if !strings.Contains(aerr.Error(), errRemoteBindingsUnavailable.Error()) {
		t.Fatalf("503 error does not mention the lock service: %v", aerr)
	}
	srv.Locker = &scriptedLocker{err: fmt.Errorf("busy: %w", baseline.ErrLockBusy)}
	_, aerr = srv.updateRemoteLocked(context.Background(), "r1", remoteRequest{}, nil)
	if aerr == nil || aerr.status != http.StatusConflict {
		t.Fatalf("updateRemoteLocked contention error = %#v, want 409", aerr)
	}
	// The remote was not touched by either failed lock attempt.
	got, _ := st.GetRemote("r1")
	if got.Name != "r1" || got.Params["dm_landing_bucket"] != "" {
		t.Fatalf("remote changed during failed lock attempts: %+v", got)
	}
}

// A lease that is no longer owned (renew fails with ErrLockLost) must fail
// closed with 503 before the remote is written: a stalled replica can no longer
// overwrite a change made by the newer holder.
func TestRemoteBindingWriteFailsClosedWhenLeaseLost(t *testing.T) {
	st := &countingRemoteWrites{Memory: store.NewMemory()}
	if err := st.CreateRemote(&model.Remote{ID: "r1", Name: "r1", Type: "s3", Params: map[string]string{"dm_region": "aliyun"}}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.Locker = &lostLeaseLocker{}
	_, aerr := srv.updateRemoteLocked(context.Background(), "r1", remoteRequest{Name: "renamed"}, nil)
	if aerr == nil || aerr.status != http.StatusServiceUnavailable {
		t.Fatalf("updateRemoteLocked with lost lease = %#v, want 503", aerr)
	}
	if st.updates != 0 {
		t.Fatalf("remote was written despite a lost lease: updates=%d", st.updates)
	}
	if got, _ := st.GetRemote("r1"); got.Name != "r1" {
		t.Fatalf("remote changed despite a lost lease: %+v", got)
	}
}

type lostLeaseLocker struct{}

func (l *lostLeaseLocker) Lock(context.Context, string, time.Duration) (func(), error) {
	return func() {}, nil
}

func (l *lostLeaseLocker) LockLease(context.Context, string, time.Duration) (baseline.Lease, error) {
	return &lostLease{}, nil
}

type lostLease struct{}

func (l *lostLease) Renew(context.Context) error { return baseline.ErrLockLost }
func (l *lostLease) Release(context.Context) error {
	return nil
}

// The binding endpoints must also verify before writing when they hold a
// lease-capable locker: a lost lease returns 503 and writes nothing.
func TestLandingTargetBindingFailsClosedWhenLeaseLost(t *testing.T) {
	_, st := newLandingTargetTestServer(t)
	counting := &countingRemoteWrites{Memory: st}
	srv := NewServer(counting, scheduler.New(counting), nil, nil, nil)
	srv.Locker = &lostLeaseLocker{}
	rec := callLandingTarget(t, srv, http.MethodPut, "/api/regions/volcengine/landing-target", `{"remote_id":"archive","bucket":"b"}`, true)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("bind with lost lease status=%d, want 503; body=%s", rec.Code, rec.Body.String())
	}
	if counting.updates != 0 {
		t.Fatalf("binding wrote %d batches despite a lost lease", counting.updates)
	}
	archive, _ := st.GetRemote("archive")
	if landingSourceRegionsContains(archive, "volcengine") {
		t.Fatalf("binding persisted despite lost lease: %#v", landingSourceRegionsOf(archive))
	}
}

// TestRemoteBindingsLockRenewsLeaseWhileHeld ensures the background renewer
// keeps a long-held binding guard alive (TTL shortened for the test).
func TestRemoteBindingsLockRenewsLeaseWhileHeld(t *testing.T) {
	base, _ := newLandingTargetTestServer(t)
	oldTTL := remoteBindingsLockTTL
	remoteBindingsLockTTL = 60 * time.Millisecond
	defer func() { remoteBindingsLockTTL = oldTTL }()
	leaseLocker := &recordingLeaseLocker{}
	base.Locker = leaseLocker
	guard, err := base.acquireRemoteBindingsLock(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(160 * time.Millisecond)
	guard.Release()
	if got := leaseLocker.renews.Load(); got < 2 {
		t.Fatalf("renew calls=%d, want at least 2 for a guard held past several TTL/3 periods", got)
	}
	if !leaseLocker.released.Load() {
		t.Fatal("lease was not released")
	}
}

type recordingLeaseLocker struct {
	renews   atomic.Int32
	released atomic.Bool
}

func (r *recordingLeaseLocker) Lock(context.Context, string, time.Duration) (func(), error) {
	return func() {}, nil
}

func (r *recordingLeaseLocker) LockLease(context.Context, string, time.Duration) (baseline.Lease, error) {
	return &recordingLease{parent: r}, nil
}

type recordingLease struct {
	parent *recordingLeaseLocker
}

func (l *recordingLease) Renew(context.Context) error {
	l.parent.renews.Add(1)
	return nil
}

func (l *recordingLease) Release(context.Context) error {
	l.parent.released.Store(true)
	return nil
}
