// Package pgtest holds helpers shared by the PostgreSQL integration tests in
// more than one package.
//
// It deliberately imports no internal package: the store's tests run in
// package store, so a helper they import cannot import store back. Callers
// adapt their own projection call into a ProjectFunc, which keeps the
// retry policy (the thing that is easy to get wrong in one place only) in one
// file.
package pgtest

import (
	"context"
	"errors"
	"testing"
	"time"
)

const (
	// budget bounds one Drain, Project or RetryTransient call. A single
	// projection batch is capped at 2s internally, so this leaves room for many
	// retries on a slow CI runner while still failing a genuinely stuck
	// backlog.
	budget = 45 * time.Second
	// transientRetryDelay covers the asynchronous advisory-lock release:
	// ProjectObservations returning does not mean the transaction-scoped lock
	// is free. When the 2s batch budget expires the client gives up first, the
	// connection closes, and the backend only rolls back and frees the lock
	// once it wakes and notices. The next call can therefore observe "busy"
	// for a moment even though nobody else is projecting.
	transientRetryDelay = 10 * time.Millisecond
	// idleRetryDelay is used by Drain when a round committed but the backlog
	// did not shrink: the remaining events are deferred until a later retry_at
	// (dependency-blocked), so spinning without a pause only burns CPU.
	idleRetryDelay = 20 * time.Millisecond
)

// Projection is one projection round's observable outcome. It mirrors the
// fields the tests assert on without naming the store's own struct, which is
// what allows package store's tests to use this helper.
type Projection struct {
	Pending     int64
	Quarantined int64
	Processed   int
}

// ProjectFunc runs one projection batch.
type ProjectFunc func(ctx context.Context) (Projection, error)

// outcome classifies a projection error. Both round and RetryTransient decide
// from it, so the two can never come to disagree about what is retryable -
// which is the exact defect this package was created to remove.
type outcome int

const (
	settled       outcome = iota // not an error
	contention                   // another projector holds the advisory lock
	batchTimedOut                // the batch's own 2s budget expired client-side
)

// classify reports what an error means. A batch timeout is retried immediately
// because the batch itself is rate-limited by its 2s budget; contention is
// backed off, because pg_try_advisory_xact_lock fails instantly and an
// immediate retry would spin on the database for as long as the other holder
// keeps the lock.
func classify(err error, busy func(error) bool) outcome {
	switch {
	case err == nil:
		return settled
	case errors.Is(err, context.DeadlineExceeded):
		return batchTimedOut
	case busy != nil && busy(err):
		return contention
	default:
		return settled
	}
}

// retryDelay is how long to wait before the next attempt for a given outcome.
func retryDelay(kind outcome) time.Duration {
	if kind == contention {
		return transientRetryDelay
	}
	return 0
}

// Project runs projection rounds until one completes, retrying the transient
// outcomes (see classify). Any other error fails the test.
//
// Quarantined events are not an error here: the quarantine test drives an
// event into quarantine and keeps projecting, so checking it would make that
// test unable to use this helper.
func Project(t *testing.T, project ProjectFunc, busy func(error) bool) Projection {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	return round(t, ctx, project, busy)
}

// Drain runs rounds until nothing is pending, and returns the last status.
//
// A quarantined event fails here rather than being reported as "still
// pending": ObservationPipelineStatus counts quarantine across the whole table
// (every entity, every test), and the collector refuses to publish while any
// event is unprocessed, so a drain that shrugged at quarantine would just move
// the failure to a less specific "not fully projected" a few assertions later.
// The message names the actual problem instead.
//
// Residue from another suite in the shared CI database remains a cross-package
// ordering hazard; see the note in docs/observation-events.md. Failing loudly
// is deliberate: silently draining past it would hide the residue that has to
// be cleaned up.
func Drain(t *testing.T, project ProjectFunc, busy func(error) bool) Projection {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	for {
		status := round(t, ctx, project, busy)
		if status.Quarantined > 0 {
			t.Fatalf("quarantined observation events: %+v", status)
		}
		if status.Pending == 0 {
			return status
		}
		if status.Processed == 0 {
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(idleRetryDelay):
			}
		}
	}
}

// RetryTransient runs attempt until it produces an outcome that is not
// transient and hands that outcome back unchanged. Tests that assert an exact
// error - lease lost, cancellation - use it so a lock still being released, or
// a batch that timed out at its 2s budget, cannot be mistaken for the outcome
// under test.
//
// A nil busy means "no error is contention": the outcome is returned as is,
// the same way round treats it. Without that guard a nil busy with a non-nil
// error would panic here instead of failing the test through the caller's
// assertion.
func RetryTransient[T any](t *testing.T, attempt func() (T, error), busy func(error) bool) (T, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	for {
		value, err := attempt()
		kind := classify(err, busy)
		if kind == settled {
			return value, err
		}
		// The caller's own budget expiring is not an outcome to retry past;
		// report it instead of spinning until something else gives way.
		if ctx.Err() != nil {
			t.Fatalf("projector never settled: %v", ctx.Err())
		}
		select {
		case <-ctx.Done():
			t.Fatalf("projector never settled: %v", err)
		case <-time.After(retryDelay(kind)):
		}
	}
}

func round(t *testing.T, ctx context.Context, project ProjectFunc, busy func(error) bool) Projection {
	t.Helper()
	for {
		status, err := project(ctx)
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		switch kind := classify(err, busy); kind {
		case settled:
			if err != nil {
				t.Fatal(err)
			}
			return status
		case batchTimedOut:
			// The next attempt gets a fresh 2s budget, which is what a
			// production tick does. No delay: the budget paces this itself.
		case contention:
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(retryDelay(kind)):
			}
		}
	}
}
