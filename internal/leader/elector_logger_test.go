package leader

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/microyahoo/dataflux/internal/store"
)

// failingBecomeLeadUOW hands out a lease once and then lets ReleaseLease
// succeed, so the first tenure logs the initialization failure and the release
// path. It never becomes active again under the test's cancellation.
type failingBecomeLeadUOW struct {
	*memoryLeaseUOW
}

// TestElectorWithLoggerCapturesInjectedRecords proves the Elector logs through
// the logger injected via Config.Logger rather than the global logger. The
// first tenure fails OnBecomeLead; that must be reported as an Error and the
// subsequent release as Info on the injected core.
func TestElectorWithLoggerCapturesInjectedRecords(t *testing.T) {
	core, observed := observer.New(zapcore.DebugLevel)
	uow := &failingBecomeLeadUOW{memoryLeaseUOW: &memoryLeaseUOW{}}
	var calls atomic.Int32
	elector, err := New(uow, Config{
		LeaseKey: "scheduler", Owner: "server-a",
		TTL: time.Second, RenewEvery: 10 * time.Millisecond, RetryEvery: 10 * time.Millisecond,
		Logger: zap.New(core),
		OnBecomeLead: func(context.Context, store.SchedulerLease) error {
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

	// Wait until the failed-initialization Error and the release Info are both
	// on the injected core.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if observed.FilterMessage("leader election: initializing the epoch failed").Len() > 0 &&
			observed.FilterMessage("leader election: released the primary lease").Len() > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-done

	if errs := observed.FilterMessage("leader election: initializing the epoch failed").All(); len(errs) != 1 {
		t.Fatalf("init failure captured %d times, want 1: %+v", len(errs), observed.All())
	} else if errs[0].Level != zapcore.ErrorLevel {
		t.Fatalf("init failure level = %s, want error", errs[0].Level)
	}
	if infos := observed.FilterMessage("leader election: released the primary lease").All(); len(infos) < 1 {
		t.Fatalf("release not captured on injected logger: %+v", observed.All())
	}
	if epoch := observed.FilterMessage("leader election: initializing the epoch failed").All()[0].ContextMap()["epoch"]; epoch == nil {
		t.Fatalf("init failure entry missing epoch field")
	}
}

// TestElectorWithoutLoggerIsSilentBeforeSetup pins the pre-Setup fallback: an
// Elector built without Config.Logger uses Nop and must not panic on the
// failure paths. After logging.Setup, New requires an injected logger.
func TestElectorWithoutLoggerIsSilentBeforeSetup(t *testing.T) {
	uow := &failingBecomeLeadUOW{memoryLeaseUOW: &memoryLeaseUOW{}}
	var calls atomic.Int32
	elector, err := New(uow, Config{
		LeaseKey: "scheduler", Owner: "server-a",
		TTL: time.Second, RenewEvery: 10 * time.Millisecond, RetryEvery: 10 * time.Millisecond,
		OnBecomeLead: func(context.Context, store.SchedulerLease) error {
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
	deadline := time.Now().Add(time.Second)
	for calls.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("silent elector did not stop")
	}
}
