package leader

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/store"
)

type fakeUOW struct {
	store.AgentUnitOfWork
	mu      sync.Mutex
	calls   int
	renewed chan struct{}
}

type memoryLeaseUOW struct {
	store.AgentUnitOfWork
	mu        sync.Mutex
	owner     string
	epoch     uint64
	expiresAt time.Time
}

func (m *memoryLeaseUOW) AcquireOrRenewLease(_ context.Context, params store.AcquireOrRenewLeaseParams) (store.SchedulerLease, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	switch {
	case m.owner == params.Owner && params.ExpectedEpoch != 0 && params.ExpectedEpoch == m.epoch,
		now.Before(m.expiresAt) && m.owner == params.Owner && params.ExpectedEpoch == 0:
		// In-tenure renewal (expired or not), or lost-response recovery of a
		// still-valid self-owned generation. This mirrors the PostgreSQL store.
	case now.Before(m.expiresAt):
		if m.owner != params.Owner {
			return store.SchedulerLease{}, store.ErrLeaseLost
		}
		return store.SchedulerLease{}, store.ErrStaleSchedulerEpoch
	default:
		m.owner = params.Owner
		m.epoch++
	}
	m.expiresAt = now.Add(params.TTL)
	return store.SchedulerLease{LeaseKey: params.LeaseKey, Owner: m.owner, Epoch: m.epoch, ExpiresAt: m.expiresAt}, nil
}

func (m *memoryLeaseUOW) ReleaseLease(_ context.Context, params store.ReleaseLeaseParams) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.owner != params.Owner || m.epoch != params.Epoch || !time.Now().Before(m.expiresAt) {
		return false, nil
	}
	m.expiresAt = time.Now()
	return true, nil
}

func (f *fakeUOW) AcquireOrRenewLease(context.Context, store.AcquireOrRenewLeaseParams) (store.SchedulerLease, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.calls == 1 {
		return store.SchedulerLease{LeaseKey: "scheduler", Owner: "server", Epoch: 7}, nil
	}
	select {
	case <-f.renewed:
	default:
		close(f.renewed)
	}
	return store.SchedulerLease{}, context.DeadlineExceeded
}

func TestElectorFailsClosedOnRenewalError(t *testing.T) {
	uow := &fakeUOW{renewed: make(chan struct{})}
	leaderStopped := make(chan struct{})
	elector, err := New(uow, Config{
		LeaseKey:   "scheduler",
		Owner:      "server",
		TTL:        time.Second,
		RenewEvery: 10 * time.Millisecond,
		RetryEvery: time.Second,
		OnBecomeLead: func(ctx context.Context, _ store.SchedulerLease) error {
			go func() {
				<-ctx.Done()
				close(leaderStopped)
			}()
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go elector.Run(ctx)

	deadline := time.After(time.Second)
	for !elector.Ready() {
		select {
		case <-deadline:
			t.Fatal("elector never became ready")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	<-uow.renewed
	deadline = time.After(time.Second)
	for elector.Ready() {
		select {
		case <-deadline:
			t.Fatal("elector stayed ready after renewal uncertainty")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	select {
	case <-leaderStopped:
	case <-time.After(time.Second):
		t.Fatal("leader context was not canceled")
	}
}

func TestTwoElectorsHaveOnePrimaryAndGracefulReleaseAcceleratesTakeover(t *testing.T) {
	uow := &memoryLeaseUOW{}
	newElector := func(owner string) *Elector {
		elector, err := New(uow, Config{
			LeaseKey: "scheduler", Owner: owner, TTL: 500 * time.Millisecond,
			RenewEvery: 50 * time.Millisecond, RetryEvery: 5 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		return elector
	}
	first, second := newElector("server-a"), newElector("server-b")
	firstCtx, cancelFirst := context.WithCancel(context.Background())
	secondCtx, cancelSecond := context.WithCancel(context.Background())
	defer cancelFirst()
	defer cancelSecond()
	firstDone, secondDone := make(chan struct{}), make(chan struct{})
	go func() { first.Run(firstCtx); close(firstDone) }()
	go func() { second.Run(secondCtx); close(secondDone) }()

	deadline := time.Now().Add(time.Second)
	for !first.Ready() && !second.Ready() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if first.Ready() == second.Ready() {
		t.Fatalf("ready states first=%t second=%t, want exactly one", first.Ready(), second.Ready())
	}
	var oldPrimary, standby *Elector
	var cancelPrimary context.CancelFunc
	if first.Ready() {
		oldPrimary, standby, cancelPrimary = first, second, cancelFirst
	} else {
		oldPrimary, standby, cancelPrimary = second, first, cancelSecond
	}
	oldEpoch := oldPrimary.Epoch()
	takeoverStarted := time.Now()
	cancelPrimary()
	for !standby.Ready() && time.Since(takeoverStarted) < 250*time.Millisecond {
		if oldPrimary.Ready() && standby.Ready() {
			t.Fatal("both electors became ready")
		}
		time.Sleep(time.Millisecond)
	}
	if !standby.Ready() {
		t.Fatalf("standby did not take over before TTL after graceful release; elapsed=%s", time.Since(takeoverStarted))
	}
	if oldPrimary.Ready() || standby.Epoch() <= oldEpoch {
		t.Fatalf("takeover old_ready=%t old_epoch=%d new_epoch=%d", oldPrimary.Ready(), oldEpoch, standby.Epoch())
	}
	cancelFirst()
	cancelSecond()
	select {
	case <-firstDone:
	case <-time.After(time.Second):
		t.Fatal("first elector did not stop")
	}
	select {
	case <-secondDone:
	case <-time.After(time.Second):
		t.Fatal("second elector did not stop")
	}
}

// A lapsed Lease still owned by this process must be renewed in place. Bumping
// the epoch would invalidate the leader-only services that are fenced at the
// old epoch, and the next renewal would then fail closed.
func TestElectorRenewsExpiredSelfOwnedLeaseWithoutFailover(t *testing.T) {
	uow := &memoryLeaseUOW{}
	var became, lost atomic.Int32
	elector, err := New(uow, Config{
		LeaseKey: "scheduler", Owner: "server-a",
		TTL: 300 * time.Millisecond, RenewEvery: 20 * time.Millisecond, RetryEvery: 10 * time.Millisecond,
		OnBecomeLead: func(context.Context, store.SchedulerLease) error {
			became.Add(1)
			return nil
		},
		OnLoseLead: func() { lost.Add(1) },
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { elector.Run(ctx); close(done) }()
	defer func() {
		cancel()
		<-done
	}()

	deadline := time.After(time.Second)
	for !elector.Ready() {
		select {
		case <-deadline:
			t.Fatal("elector never became ready")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	epoch := elector.Epoch()

	// Simulate a renewal that stalled past the TTL: the row is still owned by
	// this process but no longer valid.
	uow.mu.Lock()
	uow.expiresAt = time.Now().Add(-time.Second)
	uow.mu.Unlock()
	time.Sleep(150 * time.Millisecond)

	if !elector.Ready() {
		t.Fatal("elector dropped leadership after renewing its own lapsed Lease")
	}
	if lost.Load() != 0 || became.Load() != 1 {
		t.Fatalf("became=%d lost=%d, want 1/0", became.Load(), lost.Load())
	}
	if got := elector.Epoch(); got != epoch {
		t.Fatalf("epoch changed %d -> %d after self-renewal", epoch, got)
	}
}

type epochChangeUOW struct {
	store.AgentUnitOfWork
	mu     sync.Mutex
	epoch  uint64
	bumped bool
}

func (f *epochChangeUOW) AcquireOrRenewLease(_ context.Context, params store.AcquireOrRenewLeaseParams) (store.SchedulerLease, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case f.epoch == 0:
		f.epoch = 5
	case params.ExpectedEpoch == 0:
		// Re-campaign after the elector fails closed. This fake models a still
		// valid Lease, so the lost-response recovery reuses the generation.
	case params.ExpectedEpoch != f.epoch:
		return store.SchedulerLease{}, store.ErrStaleSchedulerEpoch
	case !f.bumped:
		// The store regenerates the Lease once, under the elector's feet.
		f.bumped = true
		f.epoch++
	}
	return store.SchedulerLease{LeaseKey: params.LeaseKey, Owner: params.Owner, Epoch: f.epoch, ExpiresAt: time.Now().Add(params.TTL)}, nil
}

func TestElectorFailsClosedWhenRenewalChangesEpoch(t *testing.T) {
	uow := &epochChangeUOW{}
	var became, lost atomic.Int32
	epochs := make(chan uint64, 4)
	elector, err := New(uow, Config{
		LeaseKey: "scheduler", Owner: "server-a",
		TTL: time.Second, RenewEvery: 10 * time.Millisecond, RetryEvery: 10 * time.Millisecond,
		OnBecomeLead: func(_ context.Context, lease store.SchedulerLease) error {
			became.Add(1)
			epochs <- lease.Epoch
			return nil
		},
		OnLoseLead: func() { lost.Add(1) },
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { elector.Run(ctx); close(done) }()
	defer func() {
		cancel()
		<-done
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if elector.Ready() && elector.Epoch() == 6 && lost.Load() == 1 && became.Load() == 2 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if !elector.Ready() || elector.Epoch() != 6 || lost.Load() != 1 || became.Load() != 2 {
		t.Fatalf("ready=%t epoch=%d became=%d lost=%d, want true/6/2/1",
			elector.Ready(), elector.Epoch(), became.Load(), lost.Load())
	}
	if first := <-epochs; first != 5 {
		t.Fatalf("first tenure epoch=%d, want 5", first)
	}
	if second := <-epochs; second != 6 {
		t.Fatalf("second tenure epoch=%d, want 6", second)
	}
}

type blockingRenewUOW struct {
	store.AgentUnitOfWork
	mu    sync.Mutex
	calls int
}

func (f *blockingRenewUOW) AcquireOrRenewLease(ctx context.Context, params store.AcquireOrRenewLeaseParams) (store.SchedulerLease, error) {
	f.mu.Lock()
	f.calls++
	call := f.calls
	f.mu.Unlock()
	if call == 1 {
		return store.SchedulerLease{LeaseKey: params.LeaseKey, Owner: params.Owner, Epoch: 3, ExpiresAt: time.Now().Add(params.TTL)}, nil
	}
	<-ctx.Done()
	return store.SchedulerLease{}, ctx.Err()
}

func TestElectorRenewalTimeoutFailsClosed(t *testing.T) {
	previous := leaseOperationTimeout
	leaseOperationTimeout = 20 * time.Millisecond
	uow := &blockingRenewUOW{}
	lost := make(chan struct{}, 1)
	elector, err := New(uow, Config{
		LeaseKey: "scheduler", Owner: "server-a",
		TTL: time.Second, RenewEvery: 10 * time.Millisecond, RetryEvery: 10 * time.Millisecond,
		OnLoseLead: func() {
			select {
			case lost <- struct{}{}:
			default:
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { elector.Run(ctx); close(done) }()
	defer func() {
		cancel()
		<-done
		leaseOperationTimeout = previous
	}()

	select {
	case <-lost:
	case <-time.After(2 * time.Second):
		t.Fatal("elector did not fail closed when a renewal outlived the Lease operation timeout")
	}
}

type failRenewalOnceUOW struct {
	*memoryLeaseUOW
	mu     sync.Mutex
	failed bool
}

func (f *failRenewalOnceUOW) AcquireOrRenewLease(ctx context.Context, params store.AcquireOrRenewLeaseParams) (store.SchedulerLease, error) {
	f.mu.Lock()
	fail := params.ExpectedEpoch != 0 && !f.failed
	if fail {
		f.failed = true
	}
	f.mu.Unlock()
	if fail {
		return store.SchedulerLease{}, errors.New("database unavailable")
	}
	return f.memoryLeaseUOW.AcquireOrRenewLease(ctx, params)
}

// After failing closed, the elector releases its Lease and campaigns with
// expectedEpoch=0. That must start a new generation, not silently reuse the
// one that just failed: late transactions from the old tenure are still
// fenced at the old epoch.
func TestElectorReCampaignAfterFailClosedStartsNewEpoch(t *testing.T) {
	uow := &failRenewalOnceUOW{memoryLeaseUOW: &memoryLeaseUOW{}}
	epochs := make(chan uint64, 4)
	elector, err := New(uow, Config{
		LeaseKey: "scheduler", Owner: "server-a",
		TTL: time.Second, RenewEvery: 10 * time.Millisecond, RetryEvery: 10 * time.Millisecond,
		OnBecomeLead: func(_ context.Context, lease store.SchedulerLease) error {
			epochs <- lease.Epoch
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { elector.Run(ctx); close(done) }()
	defer func() {
		cancel()
		<-done
	}()

	receive := func() uint64 {
		t.Helper()
		select {
		case epoch := <-epochs:
			return epoch
		case <-time.After(2 * time.Second):
			t.Fatal("elector did not become primary again")
			return 0
		}
	}
	first := receive()
	if epoch := receive(); epoch <= first {
		t.Fatalf("re-campaign epoch=%d, want greater than failed tenure %d", epoch, first)
	}
}

// A failed OnBecomeLead never activates that tenure, but the elector already
// recorded its epoch and then releases the Lease. The retry must campaign for
// a new generation instead of renewing the released one in place.
func TestElectorInitializeFailureStartsNewEpoch(t *testing.T) {
	uow := &memoryLeaseUOW{}
	epochs := make(chan uint64, 4)
	var calls atomic.Int32
	elector, err := New(uow, Config{
		LeaseKey: "scheduler", Owner: "server-a",
		TTL: time.Second, RenewEvery: 10 * time.Millisecond, RetryEvery: 10 * time.Millisecond,
		OnBecomeLead: func(_ context.Context, lease store.SchedulerLease) error {
			epochs <- lease.Epoch
			if calls.Add(1) == 1 {
				return errors.New("initialize failed")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { elector.Run(ctx); close(done) }()
	defer func() {
		cancel()
		<-done
	}()

	receive := func() uint64 {
		t.Helper()
		select {
		case epoch := <-epochs:
			return epoch
		case <-time.After(2 * time.Second):
			t.Fatal("elector did not retry initialization")
			return 0
		}
	}
	first := receive()
	second := receive()
	if second <= first {
		t.Fatalf("retry epoch=%d, want greater than failed tenure %d", second, first)
	}
	deadline := time.Now().Add(time.Second)
	for !elector.Ready() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !elector.Ready() || elector.Epoch() != second {
		t.Fatalf("ready=%t epoch=%d, want true/%d", elector.Ready(), elector.Epoch(), second)
	}
}

func TestStalePrimaryCannotReleaseNewLease(t *testing.T) {
	uow := &memoryLeaseUOW{}
	first, err := uow.AcquireOrRenewLease(context.Background(), store.AcquireOrRenewLeaseParams{
		LeaseKey: "scheduler", Owner: "server-a", TTL: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := uow.AcquireOrRenewLease(context.Background(), store.AcquireOrRenewLeaseParams{
		LeaseKey: "scheduler", Owner: "server-b", TTL: time.Second,
	}); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("premature takeover error=%v", err)
	}
	time.Sleep(15 * time.Millisecond)
	second, err := uow.AcquireOrRenewLease(context.Background(), store.AcquireOrRenewLeaseParams{
		LeaseKey: "scheduler", Owner: "server-b", TTL: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	released, err := uow.ReleaseLease(context.Background(), store.ReleaseLeaseParams{
		LeaseKey: "scheduler", Owner: "server-a", Epoch: first.Epoch,
	})
	if err != nil || released {
		t.Fatalf("stale release=%t err=%v", released, err)
	}
	if second.Epoch <= first.Epoch {
		t.Fatalf("new epoch=%d old=%d", second.Epoch, first.Epoch)
	}
}
