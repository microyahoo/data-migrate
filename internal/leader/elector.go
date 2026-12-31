// Package leader implements fail-closed PostgreSQL Lease election for the
// active/standby Server deployment.
package leader

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/store"
)

type Config struct {
	LeaseKey     string
	Owner        string
	TTL          time.Duration
	RenewEvery   time.Duration
	RetryEvery   time.Duration
	OnBecomeLead func(context.Context, store.SchedulerLease) error
	OnLoseLead   func()
	// Logger is the injected process logger (etcd-style lg). A missing logger
	// panics once logging.Setup has run; before Setup it falls back to Nop.
	// cmd/server passes logging.L().
	Logger *zap.Logger
}

type Elector struct {
	uow   store.AgentUnitOfWork
	cfg   Config
	lg    *zap.Logger
	ready atomic.Bool
	epoch atomic.Uint64
}

func New(uow store.AgentUnitOfWork, cfg Config) (*Elector, error) {
	if uow == nil || cfg.LeaseKey == "" || cfg.Owner == "" || cfg.TTL <= 0 ||
		cfg.RenewEvery <= 0 || cfg.RenewEvery >= cfg.TTL || cfg.RetryEvery <= 0 {
		return nil, fmt.Errorf("invalid leader election configuration")
	}
	lg := logging.ResolveLogger("leader elector", cfg.Logger)
	return &Elector{uow: uow, cfg: cfg, lg: lg}, nil
}

// log returns the injected logger, falling back to a no-op logger so an
// Elector built without cfg.Logger never panics.
func (e *Elector) log() *zap.Logger {
	if e.lg == nil {
		return zap.NewNop()
	}
	return e.lg
}

func (e *Elector) Ready() bool   { return e.ready.Load() }
func (e *Elector) Epoch() uint64 { return e.epoch.Load() }

// leaseOperationTimeout bounds one Lease acquire/renew round trip. A call that
// outlives it is indistinguishable from a lost database connection: the TTL is
// already running out, and waiting longer would let the Lease lapse while the
// elector still believes it is primary. It is a var so tests can shorten it.
var leaseOperationTimeout = 5 * time.Second

func (e *Elector) acquireOrRenew(ctx context.Context, expectedEpoch uint64) (store.SchedulerLease, error) {
	callCtx, cancel := context.WithTimeout(ctx, leaseOperationTimeout)
	defer cancel()
	return e.uow.AcquireOrRenewLease(callCtx, store.AcquireOrRenewLeaseParams{
		LeaseKey:      e.cfg.LeaseKey,
		Owner:         e.cfg.Owner,
		ExpectedEpoch: expectedEpoch,
		TTL:           e.cfg.TTL,
	})
}

// Run campaigns until ctx is canceled. A renewal error immediately revokes
// readiness and cancels leader-only work before another database operation is
// attempted. The caller must keep this method running for the process lifetime.
func (e *Elector) Run(ctx context.Context) {
	var expectedEpoch uint64
	for ctx.Err() == nil {
		lease, err := e.acquireOrRenew(ctx, expectedEpoch)
		if err != nil {
			if errors.Is(err, store.ErrLeaseLost) || errors.Is(err, store.ErrStaleSchedulerEpoch) {
				expectedEpoch = 0
			} else {
				e.log().Error("leader election: acquiring the lease failed", logging.Err(err))
			}
			if !wait(ctx, e.cfg.RetryEvery) {
				return
			}
			continue
		}

		expectedEpoch = lease.Epoch
		leaderCtx, cancelLeader := context.WithCancel(ctx)
		if e.cfg.OnBecomeLead != nil {
			if err := e.cfg.OnBecomeLead(leaderCtx, lease); err != nil {
				cancelLeader()
				if e.cfg.OnLoseLead != nil {
					e.cfg.OnLoseLead()
				}
				e.release(lease)
				// This tenure never became active. Start the next campaign from
				// scratch for the same reason as the lost-tenure path below: an
				// expired self-owned row must get a new epoch, not be renewed in
				// place as if the failed initialization never happened.
				expectedEpoch = 0
				e.log().Error("leader election: initializing the epoch failed",
					zap.Uint64("epoch", lease.Epoch),
					logging.Err(err))
				if !wait(ctx, e.cfg.RetryEvery) {
					return
				}
				continue
			}
		}
		e.epoch.Store(lease.Epoch)
		e.ready.Store(true)
		e.log().Info("leader election: became primary",
			zap.String("owner", e.cfg.Owner),
			zap.Uint64("epoch", lease.Epoch))

		ticker := time.NewTicker(e.cfg.RenewEvery)
		lost := false
		for !lost {
			select {
			case <-ctx.Done():
				lost = true
			case <-ticker.C:
				renewed, renewErr := e.acquireOrRenew(ctx, expectedEpoch)
				if renewErr != nil {
					e.log().Error("leader election: lease renewal failed; failing closed",
						zap.Uint64("epoch", expectedEpoch),
						logging.Err(renewErr))
					lost = true
				} else if renewed.Epoch != expectedEpoch {
					// A renewal must extend the same Lease generation. A different
					// epoch means the database regenerated the Lease (for example
					// after it briefly lapsed), while the leader-only services are
					// still fenced at expectedEpoch. Continuing would run them
					// under a dead epoch, so fail closed and elect again.
					lease = renewed
					e.log().Warn("leader election: lease epoch changed under renewal; failing closed",
						zap.Uint64("expected_epoch", expectedEpoch),
						zap.Uint64("renewed_epoch", renewed.Epoch))
					lost = true
				} else {
					lease = renewed
				}
			}
		}
		ticker.Stop()
		e.ready.Store(false)
		e.epoch.Store(0)
		cancelLeader()
		if e.cfg.OnLoseLead != nil {
			e.cfg.OnLoseLead()
		}
		e.release(lease)
		// The next campaign starts from scratch. The store only reuses a
		// self-owned generation while it is still valid (lost-response
		// recovery); an expired one gets a new epoch so work from this failed
		// tenure is fenced out.
		expectedEpoch = 0
		if ctx.Err() == nil && !wait(ctx, e.cfg.RetryEvery) {
			return
		}
	}
}

func (e *Elector) release(lease store.SchedulerLease) {
	releaser, ok := e.uow.(store.LeaseReleaser)
	if !ok || lease.Epoch == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	released, err := releaser.ReleaseLease(ctx, store.ReleaseLeaseParams{
		LeaseKey: e.cfg.LeaseKey, Owner: e.cfg.Owner, Epoch: lease.Epoch,
	})
	if err != nil {
		e.log().Error("leader election: releasing the lease failed",
			zap.String("owner", e.cfg.Owner),
			zap.Uint64("epoch", lease.Epoch),
			logging.Err(err))
		return
	}
	if released {
		e.log().Info("leader election: released the primary lease",
			zap.String("owner", e.cfg.Owner),
			zap.Uint64("epoch", lease.Epoch))
	}
}

func wait(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
