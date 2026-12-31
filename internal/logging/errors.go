package logging

import (
	"errors"

	"go.uber.org/zap"

	"github.com/microyahoo/dataflux/internal/errtext"
)

// Err renders a redacted error field. Credentials in URLs, access keys,
// passwords, tokens and signed-URL parameters are masked before logging.
func Err(err error) zap.Field {
	if err == nil {
		return zap.Skip()
	}
	return zap.String("error", errtext.Redact(err.Error()))
}

// OptString emits a field only when value is non-empty.
func OptString(key, value string) zap.Field {
	if value == "" {
		return zap.Skip()
	}
	return zap.String(key, value)
}

// ErrorDetailer is implemented by errors that carry safe, structured fields
// for operator logs (counts, ages and delays; never payloads or entity IDs).
type ErrorDetailer interface {
	ErrorDetails() map[string]any
}

// CollectionDeferredError marks a collection failure as self-healing: the
// observability layer logs it at warn under "collection deferred" instead of
// as a "collection failed" error.
type CollectionDeferredError interface {
	CollectionDeferred() bool
}

type stagedError struct {
	stage string
	cause error
}

func (failure *stagedError) Error() string { return failure.cause.Error() }
func (failure *stagedError) Unwrap() error { return failure.cause }

// WithErrorStage tags err with the stage that failed. The innermost stage wins:
// tagging an already-staged error returns it unchanged.
func WithErrorStage(stage string, err error) error {
	if err == nil {
		return nil
	}
	var staged *stagedError
	if errors.As(err, &staged) {
		return err
	}
	return &stagedError{stage: safeLogID(stage), cause: err}
}

// StageOf returns the stage recorded by WithErrorStage, if any.
func StageOf(err error) string {
	var staged *stagedError
	if errors.As(err, &staged) {
		return staged.stage
	}
	return ""
}
