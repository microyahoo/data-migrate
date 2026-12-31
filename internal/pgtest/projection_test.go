package pgtest

import (
	"context"
	"errors"
	"testing"
	"time"
)

var errBusy = errors.New("projector is busy")

func isBusy(err error) bool { return errors.Is(err, errBusy) }

// RetryTransient must treat a nil busy predicate as "nothing is contention" and
// hand the outcome back unchanged. It used to dereference busy unconditionally,
// which panicked instead of letting the caller's assertion report cleanly.
func TestRetryTransientWithoutPredicateReturnsError(t *testing.T) {
	failure := errors.New("lease lost")
	value, err := RetryTransient(t, func() (string, error) {
		return "", failure
	}, nil)
	if !errors.Is(err, failure) || value != "" {
		t.Fatalf("RetryTransient = %q, %v; want the attempt's own outcome", value, err)
	}
}

func TestRetryTransientRetriesContentionThenReturns(t *testing.T) {
	attempts := 0
	value, err := RetryTransient(t, func() (int, error) {
		attempts++
		if attempts < 3 {
			return 0, errBusy
		}
		return attempts, nil
	}, isBusy)
	if err != nil || value != 3 || attempts != 3 {
		t.Fatalf("RetryTransient = %d, %v after %d attempts; want 3, nil after 3", value, err, attempts)
	}
}

// A batch that timed out at its own 2s budget is retried, exactly like a busy
// projector: neither means the batch failed. LeaseFencing asserts ErrLeaseLost,
// and on a slow runner the leftover backlog can time the batch out first.
func TestRetryTransientRetriesBatchTimeout(t *testing.T) {
	attempts := 0
	value, err := RetryTransient(t, func() (int, error) {
		attempts++
		if attempts == 1 {
			return 0, context.DeadlineExceeded
		}
		return attempts, nil
	}, isBusy)
	if err != nil || value != 2 || attempts != 2 {
		t.Fatalf("RetryTransient = %d, %v after %d attempts; want 2, nil after 2", value, err, attempts)
	}
}

func TestRetryTransientStopsOnAnUnrelatedError(t *testing.T) {
	failure := errors.New("connection refused")
	_, err := RetryTransient(t, func() (Projection, error) {
		return Projection{}, failure
	}, isBusy)
	if !errors.Is(err, failure) {
		t.Fatalf("unrelated error was not surfaced: %v", err)
	}
}

func TestDrainRetriesContentionUntilTheBacklogIsEmpty(t *testing.T) {
	rounds := 0
	status := Drain(t, func(context.Context) (Projection, error) {
		rounds++
		switch rounds {
		case 1:
			return Projection{}, errBusy
		case 2:
			return Projection{Pending: 4, Processed: 2}, nil
		default:
			return Projection{}, nil
		}
	}, isBusy)
	if rounds != 3 || status.Pending != 0 {
		t.Fatalf("Drain stopped after %d rounds with %+v; want 3 rounds and an empty backlog", rounds, status)
	}
}

// A batch timeout is retried immediately: the projection has a 2s budget of its
// own, so the next round is what a production tick would do.
func TestDrainRetriesTimedOutBatch(t *testing.T) {
	rounds := 0
	Drain(t, func(context.Context) (Projection, error) {
		rounds++
		if rounds == 1 {
			return Projection{}, context.DeadlineExceeded
		}
		return Projection{}, nil
	}, isBusy)
	if rounds != 2 {
		t.Fatalf("Drain stopped after %d rounds; want 2", rounds)
	}
}

// The retry policy is a pure function, so assert it directly rather than
// timing it. Measuring a Drain against a wall clock cannot separate "no delay"
// from "a 10ms delay" without racing scheduler jitter: an upper bound tight
// enough to catch a regression is also tight enough to trip on a loaded CI box,
// and it would then report the wrong cause.
func TestRetryPolicy(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want outcome
	}{
		{"no error", nil, settled},
		{"batch timeout", context.DeadlineExceeded, batchTimedOut},
		{"contention", errBusy, contention},
		{"unrelated failure", errors.New("connection refused"), settled},
	} {
		if got := classify(tc.err, isBusy); got != tc.want {
			t.Fatalf("classify(%s) = %v; want %v", tc.name, got, tc.want)
		}
	}
	// A batch timeout is paced by its own 2s budget, so it adds no wait.
	if delay := retryDelay(batchTimedOut); delay != 0 {
		t.Fatalf("batch timeout delay = %v; want 0", delay)
	}
	// Contention must be backed off: pg_try_advisory_xact_lock fails instantly,
	// so retrying with no pause turns Drain into an uninterrupted query loop for
	// as long as the other holder keeps the lock.
	if delay := retryDelay(contention); delay != transientRetryDelay || delay <= 0 {
		t.Fatalf("contention delay = %v; want %v", delay, transientRetryDelay)
	}
}

// Only the lower bound is timed. Sleeping at least transientRetryDelay always
// takes at least that long, so this cannot flake; the matching upper bound (that
// a batch timeout does not wait) lives in TestRetryPolicy, where it is exact.
func TestContentionIsBackedOff(t *testing.T) {
	start := time.Now()
	rounds := 0
	Drain(t, func(context.Context) (Projection, error) {
		rounds++
		if rounds == 1 {
			return Projection{}, errBusy
		}
		return Projection{}, nil
	}, isBusy)
	if elapsed := time.Since(start); elapsed < transientRetryDelay {
		t.Fatalf("contention retried after %v; want at least %v of backoff", elapsed, transientRetryDelay)
	}
}

// Drain loops until Pending reaches zero and returns that last status.
func TestDrainReturnsTheLastStatus(t *testing.T) {
	rounds := 0
	status := Drain(t, func(context.Context) (Projection, error) {
		rounds++
		if rounds == 1 {
			return Projection{Pending: 5, Processed: 4}, nil
		}
		return Projection{Pending: 0}, nil
	}, isBusy)
	if rounds != 2 || status.Pending != 0 {
		t.Fatalf("Drain ran %d rounds with %+v; want 2 rounds ending with an empty backlog", rounds, status)
	}
	if status.Processed != 0 {
		t.Fatalf("last status was not passed through: %+v", status)
	}
}
