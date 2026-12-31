package api

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/microyahoo/dataflux/internal/logging"
	"go.uber.org/zap"
)

const manifestStreamMaxReconnects = 10

// resumingManifestReader reopens a dropped stream at the exact byte offset
// already delivered. The opener is supplied by an Agent-backed transport.
type resumingManifestReader struct {
	ctx     context.Context
	open    func(context.Context, int64) (io.ReadCloser, error)
	rc      io.ReadCloser
	offset  int64
	fails   int
	backoff time.Duration
	taskID  string
	// lg is the injected logger; nil falls back to a no-op so a reader built
	// without it stays silent.
	lg *zap.Logger
}

// log returns the injected logger, falling back to a no-op logger.
func (r *resumingManifestReader) log() *zap.Logger {
	if r.lg == nil {
		return zap.NewNop()
	}
	return r.lg
}

func (r *resumingManifestReader) Read(p []byte) (int, error) {
	for {
		n, err := r.rc.Read(p)
		if n > 0 {
			r.offset += int64(n)
			r.fails = 0
		}
		if err == nil || err == io.EOF {
			return n, err
		}
		if n > 0 {
			if reconnectErr := r.reconnect(); reconnectErr != nil {
				r.rc = &erroringReadCloser{err: reconnectErr}
			}
			return n, nil
		}
		if reconnectErr := r.reconnect(); reconnectErr != nil {
			return 0, reconnectErr
		}
	}
}

func (r *resumingManifestReader) reconnect() error {
	if r.rc != nil {
		_ = r.rc.Close()
	}
	for {
		r.fails++
		if r.fails > manifestStreamMaxReconnects {
			return fmt.Errorf("manifest stream lost after %d reconnect attempts at offset %d", manifestStreamMaxReconnects, r.offset)
		}
		unit := r.backoff
		if unit <= 0 {
			unit = time.Second
		}
		select {
		case <-r.ctx.Done():
			return r.ctx.Err()
		case <-time.After(time.Duration(r.fails) * unit):
		}
		rc, err := r.open(r.ctx, r.offset)
		if err != nil {
			logging.FromContextWithOf(r.ctx, r.log(), logging.LogContext{TaskID: r.taskID}).Warn("resume manifest: reconnect attempt failed",
				zap.Int64("offset", r.offset),
				zap.Int("attempt", r.fails),
				logging.Err(err),
			)
			continue
		}
		r.rc = rc
		return nil
	}
}

func (r *resumingManifestReader) Close() error {
	if r.rc != nil {
		return r.rc.Close()
	}
	return nil
}

type erroringReadCloser struct{ err error }

func (r *erroringReadCloser) Read([]byte) (int, error) { return 0, r.err }
func (r *erroringReadCloser) Close() error             { return nil }
