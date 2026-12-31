package agentserver

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/store"
)

func newStatTestControl(t *testing.T, capabilities bool) (*Server, *fakeUOW, *session) {
	t.Helper()
	uow := &fakeUOW{}
	control, err := New(uow, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(1)
	current := &session{
		workerID:      "worker-1",
		agentEpoch:    "epoch-1",
		outbound:      make(chan *agentv1.Envelope, 4),
		close:         make(chan struct{}),
		statTransient: capabilities,
	}
	control.sessions[current.workerID] = current
	return control, uow, current
}

func TestQueryStatUsesBestEffortWithoutDurableCommand(t *testing.T) {
	control, uow, current := newStatTestControl(t, true)
	resultCh := make(chan *agentv1.StatQueryResult, 1)
	go func() {
		result, err := control.QueryStat(context.Background(), current.workerID, &agentv1.StatQuery{LocalPath: "/mnt/a"})
		if err != nil {
			t.Errorf("query local stat: %v", err)
			return
		}
		resultCh <- result
	}()

	var envelope *agentv1.Envelope
	select {
	case envelope = <-current.outbound:
	case <-time.After(time.Second):
		t.Fatal("local stat query was not dispatched")
	}
	query := envelope.GetCommand().GetStatQuery()
	if query == nil || query.GetLocalPath() != "/mnt/a" {
		t.Fatalf("query envelope = %#v", envelope)
	}
	if envelope.GetDeliveryClass() != agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT || envelope.GetCommandId() != "" {
		t.Fatalf("query envelope = %#v", envelope)
	}
	if envelope.GetCommand().GetDeadline() == nil {
		t.Fatal("stat query envelope must carry the Server probe deadline")
	}
	control.resolveStatQuery(&agentv1.StatQueryResult{
		QueryId: query.GetQueryId(),
		State:   agentv1.StatPathState_STAT_PATH_STATE_PRESENT,
		IsDir:   true,
	})

	select {
	case result := <-resultCh:
		if !result.GetIsDir() || result.GetState() != agentv1.StatPathState_STAT_PATH_STATE_PRESENT {
			t.Fatalf("result = %#v", result)
		}
	case <-time.After(time.Second):
		t.Fatal("local stat query did not resolve")
	}
	if len(uow.commands) != 0 {
		t.Fatalf("durable commands = %d, want 0", len(uow.commands))
	}
}

func TestQueryStatRequiresCapability(t *testing.T) {
	control, uow, current := newStatTestControl(t, false)
	_, err := control.QueryStat(context.Background(), current.workerID, &agentv1.StatQuery{LocalPath: "/mnt/a"})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("code = %v, err = %v, want FailedPrecondition", status.Code(err), err)
	}
	select {
	case envelope := <-current.outbound:
		t.Fatalf("unexpected envelope: %#v", envelope)
	default:
	}
	if len(uow.commands) != 0 {
		t.Fatalf("durable commands = %d, want 0", len(uow.commands))
	}
}

func TestQueryStatCoalescesSamePathButNotDifferentPaths(t *testing.T) {
	control, _, current := newStatTestControl(t, true)
	type result struct {
		path string
		err  error
	}
	results := make(chan result, 4)
	query := func(path string) {
		_, err := control.QueryStat(context.Background(), current.workerID, &agentv1.StatQuery{LocalPath: path})
		results <- result{path: path, err: err}
	}

	// Two concurrent probes for the same path share one envelope and one
	// waiter; a third probe for a different path must get its own envelope.
	go query("/mnt/same")
	go query("/mnt/same")
	var first *agentv1.Envelope
	select {
	case first = <-current.outbound:
	case <-time.After(time.Second):
		t.Fatal("same-path query was not dispatched")
	}
	select {
	case extra := <-current.outbound:
		t.Fatalf("same path was not coalesced: %#v", extra)
	case <-time.After(50 * time.Millisecond):
	}
	go query("/mnt/different")
	var second *agentv1.Envelope
	select {
	case second = <-current.outbound:
	case <-time.After(time.Second):
		t.Fatal("different-path query was not dispatched")
	}
	if first.GetCommand().GetStatQuery().GetLocalPath() == second.GetCommand().GetStatQuery().GetLocalPath() {
		t.Fatal("different paths were coalesced onto one envelope")
	}
	for _, envelope := range []*agentv1.Envelope{first, second} {
		q := envelope.GetCommand().GetStatQuery()
		control.resolveStatQuery(&agentv1.StatQueryResult{
			QueryId: q.GetQueryId(),
			State:   agentv1.StatPathState_STAT_PATH_STATE_PRESENT,
		})
	}
	for i := 0; i < 3; i++ {
		select {
		case res := <-results:
			if res.err != nil {
				t.Fatalf("query %s failed: %v", res.path, res.err)
			}
		case <-time.After(time.Second):
			t.Fatal("local stat query did not resolve")
		}
	}
}

func TestQueryStatTimeoutIsFinal(t *testing.T) {
	control, _, current := newStatTestControl(t, true)
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err := control.QueryStat(ctx, current.workerID, &agentv1.StatQuery{LocalPath: "/mnt/slow"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want deadline exceeded", err)
	}
	if elapsed := time.Since(start); elapsed < 150*time.Millisecond {
		t.Fatalf("returned after %v, want the caller deadline", elapsed)
	}
	select {
	case envelope := <-current.outbound:
		if envelope.GetCommand().GetStatQuery() == nil {
			t.Fatalf("unexpected envelope: %#v", envelope)
		}
		if envelope.GetCommand().GetDeadline() == nil {
			t.Fatal("timed-out query envelope must carry a deadline")
		}
	default:
		t.Fatal("expected the query to be dispatched before timing out")
	}
}

func TestQueryStatExpiredContextReturnsWithoutDispatch(t *testing.T) {
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		name string
		ctx  context.Context
		want error
	}{
		{name: "deadline passed", ctx: expired, want: context.DeadlineExceeded},
		{name: "canceled", ctx: canceled, want: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			control, _, current := newStatTestControl(t, true)
			_, err := control.QueryStat(tc.ctx, current.workerID, &agentv1.StatQuery{LocalPath: "/mnt/expired"})
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			select {
			case envelope := <-current.outbound:
				t.Fatalf("expired context dispatched a probe: %#v", envelope)
			default:
			}
			control.statMu.Lock()
			defer control.statMu.Unlock()
			if len(control.statQueries) != 0 || len(control.statQueryByKey) != 0 {
				t.Fatalf("expired context left waiters: %d/%d", len(control.statQueries), len(control.statQueryByKey))
			}
		})
	}
}

// A caller whose context ends while it is still handing the envelope to a
// slow session must leave the shared waiter intact: another caller coalesced
// onto the same path must not receive this caller's cancellation.
func TestQueryStatCallerCancelWhileSendingKeepsSharedWaiter(t *testing.T) {
	control, _, current := newStatTestControl(t, true)
	current.outbound = make(chan *agentv1.Envelope) // unbuffered: the send blocks

	firstCtx, cancelFirst := context.WithCancel(context.Background())
	firstErr := make(chan error, 1)
	go func() {
		_, err := control.QueryStat(firstCtx, current.workerID, &agentv1.StatQuery{LocalPath: "/mnt/shared"})
		firstErr <- err
	}()
	waitForStatWaiter(t, control)

	secondErr := make(chan error, 1)
	go func() {
		_, err := control.QueryStat(context.Background(), current.workerID, &agentv1.StatQuery{LocalPath: "/mnt/shared"})
		secondErr <- err
	}()
	// Give the second caller time to join the waiter before the first cancels.
	time.Sleep(20 * time.Millisecond)
	cancelFirst()

	select {
	case err := <-firstErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("first caller err = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled caller did not return")
	}

	// The canceled caller must not have finished the waiter: the second caller
	// is still waiting, and the background send can now hand the envelope over.
	var envelope *agentv1.Envelope
	select {
	case envelope = <-current.outbound:
	case <-time.After(time.Second):
		t.Fatal("shared query was not dispatched after the first caller canceled")
	}
	select {
	case err := <-secondErr:
		t.Fatalf("coalesced caller failed with the first caller's error: %v", err)
	default:
	}
	query := envelope.GetCommand().GetStatQuery()
	control.resolveStatQuery(&agentv1.StatQueryResult{
		QueryId: query.GetQueryId(),
		State:   agentv1.StatPathState_STAT_PATH_STATE_PRESENT,
		IsDir:   true,
	})
	select {
	case err := <-secondErr:
		if err != nil {
			t.Fatalf("coalesced caller err = %v, want success", err)
		}
	case <-time.After(time.Second):
		t.Fatal("coalesced caller did not resolve")
	}
}

func waitForStatWaiter(t *testing.T, control *Server) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for {
		control.statMu.Lock()
		registered := len(control.statQueries) > 0
		control.statMu.Unlock()
		if registered {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("stat waiter was not registered")
		}
		time.Sleep(time.Millisecond)
	}
}

// The shared waiter's timer and the Agent's command deadline are fixed: the
// first caller's shorter context must not shorten the query for callers that
// join it later.
func TestQueryStatSharedDeadlineIsFixed(t *testing.T) {
	control, _, current := newStatTestControl(t, true)
	firstCtx, cancelFirst := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancelFirst()
	firstErr := make(chan error, 1)
	go func() {
		_, err := control.QueryStat(firstCtx, current.workerID, &agentv1.StatQuery{LocalPath: "/mnt/shared"})
		firstErr <- err
	}()

	var envelope *agentv1.Envelope
	select {
	case envelope = <-current.outbound:
	case <-time.After(time.Second):
		t.Fatal("shared query was not dispatched")
	}
	if remaining := time.Until(envelope.GetCommand().GetDeadline().AsTime()); remaining < 2*time.Second {
		t.Fatalf("command deadline is only %v away, want the fixed statQueryTimeout", remaining)
	}

	secondErr := make(chan error, 1)
	go func() {
		_, err := control.QueryStat(context.Background(), current.workerID, &agentv1.StatQuery{LocalPath: "/mnt/shared"})
		secondErr <- err
	}()
	select {
	case err := <-firstErr:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("first caller err = %v, want deadline exceeded", err)
		}
	case <-time.After(time.Second):
		t.Fatal("first caller did not hit its own deadline")
	}

	// The first caller's deadline is already past. The shared waiter must
	// still be alive for the second caller.
	time.Sleep(100 * time.Millisecond)
	select {
	case err := <-secondErr:
		t.Fatalf("shared waiter ended at the first caller's deadline: %v", err)
	default:
	}
	control.resolveStatQuery(&agentv1.StatQueryResult{
		QueryId: envelope.GetCommand().GetStatQuery().GetQueryId(),
		State:   agentv1.StatPathState_STAT_PATH_STATE_PRESENT,
	})
	select {
	case err := <-secondErr:
		if err != nil {
			t.Fatalf("second caller err = %v, want success", err)
		}
	case <-time.After(time.Second):
		t.Fatal("second caller did not resolve")
	}
}

func TestQueryStatReconnectRetriesOnFreshSession(t *testing.T) {
	control, _, old := newStatTestControl(t, true)
	firstErr := make(chan error, 1)
	go func() {
		_, err := control.QueryStat(context.Background(), old.workerID, &agentv1.StatQuery{LocalPath: "/mnt/a"})
		firstErr <- err
	}()
	select {
	case <-old.outbound:
	case <-time.After(time.Second):
		t.Fatal("old session query was not dispatched")
	}

	fresh := &session{
		workerID:      old.workerID,
		agentEpoch:    "epoch-2",
		outbound:      make(chan *agentv1.Envelope, 4),
		close:         make(chan struct{}),
		statTransient: true,
	}
	control.install(fresh)
	old.stop()
	control.failSessionStatQueries(old)

	var retried *agentv1.Envelope
	select {
	case retried = <-fresh.outbound:
	case <-time.After(time.Second):
		t.Fatal("query was not retried on the replacement session")
	}
	control.resolveStatQuery(&agentv1.StatQueryResult{
		QueryId: retried.GetCommand().GetStatQuery().GetQueryId(),
		State:   agentv1.StatPathState_STAT_PATH_STATE_PRESENT,
		IsDir:   true,
	})
	select {
	case err := <-firstErr:
		if err != nil {
			t.Fatalf("retried query failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("retried query did not resolve")
	}

	// A new caller after the reconnect also reaches the fresh session.
	resultCh := make(chan *agentv1.StatQueryResult, 1)
	errCh := make(chan error, 1)
	go func() {
		result, err := control.QueryStat(context.Background(), fresh.workerID, &agentv1.StatQuery{LocalPath: "/mnt/a"})
		resultCh <- result
		errCh <- err
	}()
	var next *agentv1.Envelope
	select {
	case next = <-fresh.outbound:
	case <-time.After(time.Second):
		t.Fatal("new session query was not dispatched")
	}
	control.resolveStatQuery(&agentv1.StatQueryResult{
		QueryId: next.GetCommand().GetStatQuery().GetQueryId(),
		State:   agentv1.StatPathState_STAT_PATH_STATE_PRESENT,
		IsDir:   true,
	})
	select {
	case result := <-resultCh:
		if err := <-errCh; err != nil {
			t.Fatalf("new query failed: %v", err)
		}
		if result.GetState() != agentv1.StatPathState_STAT_PATH_STATE_PRESENT || !result.GetIsDir() {
			t.Fatalf("new query result = %#v", result)
		}
	case <-time.After(time.Second):
		t.Fatal("new query did not resolve")
	}
}

func TestQueryStatSessionClosedWithoutReplacementFails(t *testing.T) {
	control, _, current := newStatTestControl(t, true)
	errCh := make(chan error, 1)
	go func() {
		_, err := control.QueryStat(context.Background(), current.workerID, &agentv1.StatQuery{LocalPath: "/mnt/closed"})
		errCh <- err
	}()
	select {
	case <-current.outbound:
	case <-time.After(time.Second):
		t.Fatal("query was not dispatched")
	}
	current.stop()
	control.failSessionStatQueries(current)
	select {
	case err := <-errCh:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("err = %v, want Unavailable", err)
		}
	case <-time.After(time.Second):
		t.Fatal("query did not fail after the session closed")
	}
}

func TestFailSessionStatQueriesOnlyFailsMatchingSession(t *testing.T) {
	control, _, old := newStatTestControl(t, true)
	oldResult := make(chan error, 1)
	go func() {
		_, err := control.QueryStat(context.Background(), old.workerID, &agentv1.StatQuery{LocalPath: "/mnt/old"})
		oldResult <- err
	}()
	select {
	case <-old.outbound:
	case <-time.After(time.Second):
		t.Fatal("old session query was not dispatched")
	}

	fresh := &session{
		workerID:      old.workerID,
		agentEpoch:    "epoch-2",
		outbound:      make(chan *agentv1.Envelope, 4),
		close:         make(chan struct{}),
		statTransient: true,
	}
	control.install(fresh)

	freshResult := make(chan error, 1)
	go func() {
		_, err := control.QueryStat(context.Background(), fresh.workerID, &agentv1.StatQuery{LocalPath: "/mnt/fresh"})
		freshResult <- err
	}()
	var freshEnvelope *agentv1.Envelope
	select {
	case freshEnvelope = <-fresh.outbound:
	case <-time.After(time.Second):
		t.Fatal("new session query was not dispatched")
	}

	control.failSessionStatQueries(old)
	// The old waiter failed, so its caller retries once on the current
	// session. The fresh session's own waiter must not have been failed.
	var retried *agentv1.Envelope
	select {
	case retried = <-fresh.outbound:
	case <-time.After(time.Second):
		t.Fatal("old session query was not retried on the current session")
	}
	if retried.GetCommand().GetStatQuery().GetLocalPath() != "/mnt/old" {
		t.Fatalf("retried query = %#v, want the old query path", retried)
	}
	select {
	case err := <-freshResult:
		t.Fatalf("new session query was failed by old session cleanup: %v", err)
	default:
	}

	control.resolveStatQuery(&agentv1.StatQueryResult{
		QueryId: retried.GetCommand().GetStatQuery().GetQueryId(),
		State:   agentv1.StatPathState_STAT_PATH_STATE_PRESENT,
	})
	select {
	case err := <-oldResult:
		if err != nil {
			t.Fatalf("retried old query failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("old session query did not resolve after retry")
	}
	control.resolveStatQuery(&agentv1.StatQueryResult{
		QueryId: freshEnvelope.GetCommand().GetStatQuery().GetQueryId(),
		State:   agentv1.StatPathState_STAT_PATH_STATE_PRESENT,
	})
	select {
	case err := <-freshResult:
		if err != nil {
			t.Fatalf("fresh query failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("fresh query did not resolve")
	}
}

func TestQueryStatCoalescesRcloneKeyAndKeepsLocalSeparate(t *testing.T) {
	control, _, current := newStatTestControl(t, true)
	type result struct {
		path string
		err  error
	}
	results := make(chan result, 2)
	go func() {
		_, err := control.QueryStat(context.Background(), current.workerID, &agentv1.StatQuery{Fs: "remote:", Remote: "dir"})
		results <- result{path: "rclone", err: err}
	}()
	var first *agentv1.Envelope
	select {
	case first = <-current.outbound:
	case <-time.After(time.Second):
		t.Fatal("rclone query was not dispatched")
	}
	if first.GetCommand().GetStatQuery().GetLocalPath() != "" {
		t.Fatalf("unexpected local path in rclone query: %#v", first)
	}
	control.resolveStatQuery(&agentv1.StatQueryResult{
		QueryId: first.GetCommand().GetStatQuery().GetQueryId(),
		State:   agentv1.StatPathState_STAT_PATH_STATE_PRESENT,
		IsDir:   true,
	})
	select {
	case res := <-results:
		if res.err != nil {
			t.Fatalf("rclone query failed: %v", res.err)
		}
	case <-time.After(time.Second):
		t.Fatal("rclone query did not resolve")
	}

	// A local path that happens to equal the rclone fs string must not share
	// the rclone waiter.
	go func() {
		_, err := control.QueryStat(context.Background(), current.workerID, &agentv1.StatQuery{LocalPath: "/mnt/dir"})
		results <- result{path: "local", err: err}
	}()
	var second *agentv1.Envelope
	select {
	case second = <-current.outbound:
	case <-time.After(time.Second):
		t.Fatal("local query was not dispatched")
	}
	if second.GetCommand().GetStatQuery().GetLocalPath() != "/mnt/dir" {
		t.Fatalf("unexpected local query: %#v", second)
	}
	control.resolveStatQuery(&agentv1.StatQueryResult{
		QueryId: second.GetCommand().GetStatQuery().GetQueryId(),
		State:   agentv1.StatPathState_STAT_PATH_STATE_ABSENT,
	})
	select {
	case res := <-results:
		if res.err != nil || res.path != "local" {
			t.Fatalf("local query result = %+v", res)
		}
	case <-time.After(time.Second):
		t.Fatal("local query did not resolve")
	}
}

// TestQueryStatDoesNotRejectBulkConcurrency pins the absence of a per-Worker
// concurrency cap: a burst of distinct probes must all reach the Worker instead
// of failing with ResourceExhausted. The probe budget stays the only bound.
func TestQueryStatDoesNotRejectBulkConcurrency(t *testing.T) {
	control, _, current := newStatTestControl(t, true)
	const total = 64
	current.outbound = make(chan *agentv1.Envelope, total)

	results := make(chan error, total)
	for i := 0; i < total; i++ {
		path := "/mnt/bulk-" + strconv.Itoa(i)
		go func() {
			_, err := control.QueryStat(context.Background(), current.workerID, &agentv1.StatQuery{LocalPath: path})
			results <- err
		}()
	}
	queries := make([]*agentv1.StatQuery, 0, total)
	for len(queries) < total {
		select {
		case envelope := <-current.outbound:
			queries = append(queries, envelope.GetCommand().GetStatQuery())
		case <-time.After(time.Second):
			t.Fatalf("dispatched %d of %d concurrent probes", len(queries), total)
		}
	}
	for _, query := range queries {
		control.resolveStatQuery(&agentv1.StatQueryResult{
			QueryId: query.GetQueryId(),
			State:   agentv1.StatPathState_STAT_PATH_STATE_PRESENT,
		})
	}
	for i := 0; i < total; i++ {
		select {
		case err := <-results:
			if err != nil {
				t.Fatalf("probe failed: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("bulk probe did not resolve")
		}
	}
}
