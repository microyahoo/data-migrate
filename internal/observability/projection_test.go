package observability

import (
	"context"
	"errors"
	"testing"
	"time"
)

var errProjectorContended = errors.New("projector contended")

// A busy return carries no status. Recording it would overwrite the last real
// reading with zeros, which silently disables the pending/last_success alerts
// for as long as contention lasts, so the poller must skip both the status and
// the error counter.
func TestProjectionBusyKeepsLastStatusAndErrorCount(t *testing.T) {
	projection := &Projection{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// The first poll is a real reading, every later one contends. That ordering
	// matters: Start resets the status, so the seed has to come from the source
	// and the assertion is "contention did not overwrite it".
	want := ProjectionStatus{Pending: 42, OldestSeconds: 7, LastSuccess: 1_700_000_000}
	contended := make(chan struct{}, 8)
	var polls int
	source := func(context.Context) (ProjectionStatus, error) {
		polls++
		if polls == 1 {
			// Processed > 0 keeps the poller looping instead of stopping after
			// the first batch, so a contended poll actually happens.
			status := want
			status.Processed = 1
			return status, nil
		}
		select {
		case contended <- struct{}{}:
		default:
		}
		return ProjectionStatus{}, errProjectorContended
	}
	isBusy := func(err error) bool { return errors.Is(err, errProjectorContended) }

	projection.Start(ctx, source, isBusy)
	t.Cleanup(projection.Stop)

	select {
	case <-contended:
	case <-time.After(5 * time.Second):
		t.Fatal("projection never contended")
	}

	// Give the goroutine room to finish the bookkeeping for that poll.
	time.Sleep(50 * time.Millisecond)

	projection.mu.Lock()
	defer projection.mu.Unlock()
	if projection.status.Pending != want.Pending || projection.status.LastSuccess != want.LastSuccess {
		t.Fatalf("status = %+v, want the previous reading %+v", projection.status, want)
	}
	if projection.errors != 0 {
		t.Fatalf("errors = %d, want 0 for a contended poll", projection.errors)
	}
}

// Without a busy predicate every error is a failure, which is the pre-busy
// behaviour and must stay the default for callers that pass nil.
func TestProjectionWithoutBusyPredicateCountsErrors(t *testing.T) {
	projection := &Projection{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	calls := make(chan struct{}, 8)
	source := func(context.Context) (ProjectionStatus, error) {
		select {
		case calls <- struct{}{}:
		default:
		}
		return ProjectionStatus{}, errors.New("boom")
	}

	projection.Start(ctx, source, nil)
	t.Cleanup(projection.Stop)

	select {
	case <-calls:
	case <-time.After(5 * time.Second):
		t.Fatal("projection never polled")
	}
	time.Sleep(50 * time.Millisecond)

	projection.mu.Lock()
	defer projection.mu.Unlock()
	if projection.errors == 0 {
		t.Fatal("errors = 0, want the failed batch counted")
	}
}
