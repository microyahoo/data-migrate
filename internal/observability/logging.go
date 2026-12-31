package observability

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"go.uber.org/zap"

	"github.com/microyahoo/dataflux/internal/logging"
)

type requestStateKey struct{}

// errorFields renders a classified error as the four operator-visible fields.
// The underlying message is never included. The kind is the unwrapped root
// type, matching how http and collection classify the same error. Errors that
// implement logging.ErrorDetailer contribute additional structured fields
// (counts and ages), never raw payloads or entity IDs.
func errorFields(details errorDescription) []zap.Field {
	fields := []zap.Field{
		zap.String("stage", details.stage),
		zap.String("error_type", details.category),
		zap.String("sqlstate", details.code),
		zap.String("error_kind", details.kind),
	}
	return append(fields, details.extra...)
}

type errorDescription struct {
	stage    string
	category string
	code     string
	kind     string
	extra    []zap.Field
	deferred bool
}

func describeError(err error) errorDescription {
	description := errorDescription{category: "unknown"}
	if err == nil {
		return description
	}
	description.category = databaseErrorType(err)
	if stage := logging.StageOf(err); stage != "" {
		description.stage = stage
	}
	var postgresError *pgconn.PgError
	if errors.As(err, &postgresError) {
		description.code = postgresError.Code
	}
	root := err
	for depth := 0; depth < 32; depth++ {
		next := errors.Unwrap(root)
		if next == nil {
			break
		}
		root = next
	}
	description.kind = fmt.Sprintf("%T", root)
	var detailed logging.ErrorDetailer
	if errors.As(err, &detailed) {
		description.extra = errorDetailFields(detailed.ErrorDetails())
	}
	var deferred logging.CollectionDeferredError
	if errors.As(err, &deferred) && deferred.CollectionDeferred() {
		description.deferred = true
	}
	return description
}

// errorDetailFields converts a detail map into zap fields in a deterministic
// order so log lines can be diffed.
func errorDetailFields(details map[string]any) []zap.Field {
	if len(details) == 0 {
		return nil
	}
	keys := make([]string, 0, len(details))
	for key := range details {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	fields := make([]zap.Field, 0, len(keys))
	for _, key := range keys {
		fields = append(fields, zap.Any(key, details[key]))
	}
	return fields
}

type requestLogState struct {
	mu       sync.Mutex
	failure  error
	expected bool
}

func RecordRequestError(ctx context.Context, err error) {
	state, _ := ctx.Value(requestStateKey{}).(*requestLogState)
	if state != nil && err != nil {
		state.mu.Lock()
		if state.failure == nil {
			state.failure = err
		}
		state.mu.Unlock()
	}
}

func MarkExpectedHTTPError(ctx context.Context) {
	state, _ := ctx.Value(requestStateKey{}).(*requestLogState)
	if state != nil {
		state.mu.Lock()
		state.expected = true
		state.mu.Unlock()
	}
}

func RecordResponseError(writer http.ResponseWriter, err error) {
	for depth := 0; depth < 16; depth++ {
		if recorder, ok := writer.(interface{ RecordError(error) }); ok {
			recorder.RecordError(err)
			return
		}
		wrapper, ok := writer.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			return
		}
		writer = wrapper.Unwrap()
	}
}

func RecordResponseEncodingError(writer http.ResponseWriter, err error) {
	for depth := 0; depth < 16; depth++ {
		if recorder, ok := writer.(interface{ RecordEncodingError(error) }); ok {
			recorder.RecordEncodingError(err)
			return
		}
		wrapper, ok := writer.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			return
		}
		writer = wrapper.Unwrap()
	}
}

type failureLogState struct {
	failed     bool
	signature  [32]byte
	lastLogged time.Time
	suppressed uint64
}

type collectionLogEvent struct {
	write      bool
	recovered  bool
	suppressed uint64
	details    errorDescription
}

func (state *failureLogState) record(now time.Time, err error) collectionLogEvent {
	if err == nil {
		event := collectionLogEvent{write: state.failed, recovered: true, suppressed: state.suppressed}
		*state = failureLogState{}
		return event
	}
	details := describeError(err)
	signature := sha256.Sum256([]byte(fmt.Sprintf("%s:%T:%t:%s", details.stage, err, details.deferred, err.Error())))
	if state.failed && signature == state.signature && now.Sub(state.lastLogged) < time.Minute {
		state.suppressed++
		return collectionLogEvent{}
	}
	event := collectionLogEvent{write: true, suppressed: state.suppressed, details: details}
	state.failed, state.signature, state.lastLogged, state.suppressed = true, signature, now, 0
	return event
}

func (event collectionLogEvent) log(logger *zap.Logger, collector string, elapsed time.Duration) {
	if !event.write {
		return
	}
	durationMS := float64(elapsed) / float64(time.Millisecond)
	if event.recovered {
		logger.Info("collection recovered",
			zap.String("collector", collector),
			zap.Float64("duration_ms", durationMS),
			zap.Uint64("suppressed", event.suppressed))
		return
	}
	fields := append([]zap.Field{
		zap.String("collector", collector),
		zap.Float64("duration_ms", durationMS),
		zap.Uint64("suppressed", event.suppressed),
	}, errorFields(event.details)...)
	if event.details.deferred {
		// A deferral is the projector saying "not yet", not a failure: the
		// observation is still inside its grace window and the next tick
		// usually collects it (that is what "collection recovered" reports).
		// Warning on it made a healthy backlog look like a problem: 74 of the
		// 74 deferrals in a 6h prod sample recovered on their own. Real
		// collection failures stay at Error below.
		logger.Info("collection deferred", fields...)
		return
	}
	logger.Error("collection failed", fields...)
}
