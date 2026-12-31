package api

import (
	"context"
	"fmt"
	"io"
	"time"
)

// agentManifestReader turns durable, bounded Agent reads into an io.Reader.
// Each request is independently persisted by the Agent gateway, so a Server
// restart can safely resume from the last acknowledged byte offset.
type agentManifestReader struct {
	ctx    context.Context
	read   func(context.Context, int64) ([]byte, int64, bool, error)
	buf    []byte
	offset int64
	done   bool
	fails  int
}

func (r *agentManifestReader) Read(p []byte) (int, error) {
	for len(r.buf) == 0 && !r.done {
		data, next, eof, err := r.read(r.ctx, r.offset)
		if err != nil {
			r.fails++
			if r.fails > manifestStreamMaxReconnects {
				return 0, fmt.Errorf("agent manifest stream failed after %d attempts at offset %d: %w", manifestStreamMaxReconnects, r.offset, err)
			}
			select {
			case <-r.ctx.Done():
				return 0, r.ctx.Err()
			case <-time.After(time.Duration(r.fails) * 200 * time.Millisecond):
			}
			continue
		}
		if next < r.offset || next-r.offset != int64(len(data)) {
			return 0, fmt.Errorf("agent manifest returned invalid offset %d for current offset %d and %d bytes", next, r.offset, len(data))
		}
		r.fails = 0
		r.buf, r.offset, r.done = data, next, eof
		if len(data) == 0 && !eof {
			return 0, fmt.Errorf("agent manifest returned an empty non-terminal chunk")
		}
	}
	if len(r.buf) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.buf)
	r.buf = r.buf[n:]
	return n, nil
}

func (r *agentManifestReader) Close() error { return nil }
