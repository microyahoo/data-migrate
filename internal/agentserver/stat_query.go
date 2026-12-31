package agentserver

import (
	"context"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

const (
	// statQueryTimeout is the transient channel's own deadline. A timeout means
	// the direct path is unavailable right now; there is no durable fallback.
	// Waiters are coalesced across callers, so the shared waiter and the Agent
	// command both use this fixed budget instead of the first caller's
	// remaining time. A caller with a tighter deadline simply stops waiting at
	// its own context deadline without cutting the query short for everyone.
	statQueryTimeout = 5 * time.Second
)

type statQueryWaiter struct {
	queryID string
	key     string
	session *session
	done    chan struct{}
	close   <-chan struct{}
	result  *agentv1.StatQueryResult
	err     error
	timer   *time.Timer
}

// QueryStat sends an in-memory, best-effort stat probe over the active control
// stream. Like QueryAttemptLogs it never creates a durable Agent command,
// receipt, outbox row, or database transaction. It answers both the POSIX
// lstat route and the rclone operations/stat route; callers send one query per
// phase and keep all routing policy on the Server.
// If the bound control session is replaced while the probe is in flight, the
// read-only probe is retried once on the replacement session.
func (s *Server) QueryStat(ctx context.Context, workerID string, query *agentv1.StatQuery) (*agentv1.StatQueryResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	result, used, err := s.queryStatOnce(ctx, workerID, query)
	if err == nil || ctx.Err() != nil || status.Code(err) != codes.Unavailable || used == nil {
		return result, err
	}
	// A reconnect replaces the session and fails every waiter bound to the
	// old stream with "worker connection closed". The probe is read-only and
	// the replacement session can answer it, so retry once on whatever session
	// is current now. If the worker simply disconnected, no replacement exists
	// and the original error is returned.
	s.mu.Lock()
	current := s.sessions[workerID]
	s.mu.Unlock()
	if current == nil || current == used {
		return result, err
	}
	result, _, err = s.queryStatOnce(ctx, workerID, query)
	return result, err
}

// queryStatOnce runs one publication/coalescing attempt and also reports the
// session the query was bound to, so QueryStat can tell a replaced session
// from a permanent failure.
func (s *Server) queryStatOnce(ctx context.Context, workerID string, query *agentv1.StatQuery) (*agentv1.StatQueryResult, *session, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if s.epoch.Load() == 0 {
		return nil, nil, status.Error(codes.Unavailable, "Server is standby")
	}
	if query == nil || (query.GetLocalPath() == "" && query.GetFs() == "") {
		return nil, nil, status.Error(codes.InvalidArgument, "stat path or fs is required")
	}
	s.mu.Lock()
	current := s.sessions[workerID]
	s.mu.Unlock()
	if current == nil {
		return nil, nil, status.Error(codes.Unavailable, "worker is not connected")
	}
	if !current.statTransient {
		return nil, nil, status.Error(codes.FailedPrecondition, "Agent does not support transient stat")
	}
	// A reconnect may replace the session between the lookup and publication.
	// Recheck ownership so an old outbound channel cannot turn into a timeout.
	s.mu.Lock()
	stillCurrent := s.sessions[workerID] == current
	s.mu.Unlock()
	if !stillCurrent {
		return nil, current, status.Error(codes.Unavailable, "worker connection was replaced")
	}

	key := statQueryKey(workerID, query)
	commandDeadline := time.Now().Add(statQueryTimeout)
	s.statMu.Lock()
	if s.statQueries == nil {
		s.statQueries = make(map[string]*statQueryWaiter)
	}
	if s.statQueryByKey == nil {
		s.statQueryByKey = make(map[string]string)
	}
	if queryID, ok := s.statQueryByKey[key]; ok {
		waiter := s.statQueries[queryID]
		if waiter != nil && waiter.session == current {
			s.statMu.Unlock()
			result, err := s.awaitStatQuery(ctx, waiter)
			return result, current, err
		}
		// A session that reconnected may have left a waiter pointing at its
		// closed stream. Discard that stale entry before coalescing, otherwise
		// every query for the same key fails until the old timer expires.
		if waiter != nil {
			s.finishStatQueryLocked(queryID, nil, status.Error(codes.Unavailable, "worker connection was replaced"))
		} else {
			delete(s.statQueryByKey, key)
		}
	}

	queryID := uuid.NewString()
	copyQuery := proto.Clone(query).(*agentv1.StatQuery)
	copyQuery.QueryId = queryID
	waiter := &statQueryWaiter{
		queryID: queryID,
		key:     key,
		session: current,
		done:    make(chan struct{}),
		close:   current.close,
	}
	s.statQueries[queryID] = waiter
	s.statQueryByKey[key] = queryID
	// Bound a lost response independently of the HTTP caller: the waiter must
	// not survive a dropped or malformed reply.
	waiter.timer = time.AfterFunc(statQueryTimeout, func() {
		s.finishStatQuery(queryID, nil, context.DeadlineExceeded)
	})
	s.statMu.Unlock()
	envelope := &agentv1.Envelope{
		MessageId:     uuid.NewString(),
		WorkerId:      current.workerID,
		AgentEpoch:    current.agentEpoch,
		DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT,
		Timestamp:     timestamppb.Now(),
		Payload: &agentv1.Envelope_Command{Command: &agentv1.Command{
			Scope:    agentv1.CommandScope_COMMAND_SCOPE_WORKER,
			Deadline: timestamppb.New(commandDeadline),
			Action:   &agentv1.Command_StatQuery{StatQuery: copyQuery},
		}},
	}
	select {
	case current.outbound <- envelope:
	case <-current.close:
		s.finishStatQuery(queryID, nil, status.Error(codes.Unavailable, "worker connection closed"))
		return nil, current, status.Error(codes.Unavailable, "worker connection closed")
	case <-ctx.Done():
		// The waiter is shared. This caller leaving must not finish it with its
		// own context error: other callers coalesced onto the same query still
		// need the answer, and the fixed timer/session close bound the waiter.
		// Keep trying to hand the envelope to the session in the background so
		// those callers can still receive a response.
		go func() {
			select {
			case current.outbound <- envelope:
			case <-current.close:
				s.finishStatQuery(queryID, nil, status.Error(codes.Unavailable, "worker connection closed"))
			case <-waiter.done:
			}
		}()
		return nil, current, ctx.Err()
	}
	result, err := s.awaitStatQuery(ctx, waiter)
	return result, current, err
}

func statQueryKey(workerID string, query *agentv1.StatQuery) string {
	if query.GetLocalPath() != "" {
		return workerID + "\x00local\x00" + query.GetLocalPath()
	}
	return workerID + "\x00rclone\x00" + query.GetFs() + "\x00" + query.GetRemote() + "\x00" + query.GetRemoteConfigVersion()
}

func (s *Server) awaitStatQuery(ctx context.Context, waiter *statQueryWaiter) (*agentv1.StatQueryResult, error) {
	if waiter == nil {
		return nil, status.Error(codes.Unavailable, "stat query is unavailable")
	}
	select {
	case <-waiter.done:
		return statQueryOutcome(waiter)
	case <-waiter.close:
		s.finishStatQuery(waiter.queryID, nil, status.Error(codes.Unavailable, "worker connection closed"))
		<-waiter.done
		return statQueryOutcome(waiter)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func statQueryOutcome(waiter *statQueryWaiter) (*agentv1.StatQueryResult, error) {
	if waiter.err != nil {
		return nil, waiter.err
	}
	if waiter.result == nil {
		return nil, status.Error(codes.Unavailable, "stat query did not complete")
	}
	return waiter.result, nil
}

func (s *Server) resolveStatQuery(result *agentv1.StatQueryResult) {
	if result == nil || result.GetQueryId() == "" {
		return
	}
	s.finishStatQuery(result.GetQueryId(), result, nil)
}

func (s *Server) finishStatQuery(queryID string, result *agentv1.StatQueryResult, err error) {
	s.statMu.Lock()
	defer s.statMu.Unlock()
	s.finishStatQueryLocked(queryID, result, err)
}

func (s *Server) finishStatQueryLocked(queryID string, result *agentv1.StatQueryResult, err error) {
	waiter, ok := s.statQueries[queryID]
	if !ok {
		return
	}
	if waiter.timer != nil {
		waiter.timer.Stop()
	}
	delete(s.statQueries, queryID)
	delete(s.statQueryByKey, waiter.key)
	waiter.result = result
	waiter.err = err
	close(waiter.done)
}

func (s *Server) failSessionStatQueries(current *session) {
	s.statMu.Lock()
	defer s.statMu.Unlock()
	for queryID, waiter := range s.statQueries {
		if waiter.session == current {
			s.finishStatQueryLocked(queryID, nil, status.Error(codes.Unavailable, "worker connection closed"))
		}
	}
}
