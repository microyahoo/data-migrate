package api

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

// dropReader delivers the underlying data starting at a base offset but returns
// a non-EOF error after handing out dropAfter bytes, simulating a connection
// that drops mid-stream. When dropAfter <= 0 it streams to real EOF.
type dropReader struct {
	data      string
	base      int // absolute offset in the full file this stream starts at
	pos       int // bytes already returned from this stream
	dropAfter int // return an error after this many bytes (<=0 => never)
}

func (d *dropReader) Read(p []byte) (int, error) {
	if d.dropAfter > 0 && d.pos >= d.dropAfter {
		return 0, errors.New("connection reset by peer")
	}
	if d.base+d.pos >= len(d.data) {
		return 0, io.EOF
	}
	end := len(d.data)
	if d.dropAfter > 0 && d.base+d.dropAfter < end {
		end = d.base + d.dropAfter
	}
	n := copy(p, d.data[d.base+d.pos:end])
	d.pos += n
	return n, nil
}

func (d *dropReader) Close() error { return nil }

func TestResumingManifestReaderStitchesAcrossDrops(t *testing.T) {
	full := "line-1\nline-2\nline-3\nline-4\nline-5\n"

	// Each reopen drops after 5 bytes until the offset passes the halfway mark,
	// then streams clean to EOF. This forces several mid-stream resumes.
	var opens int
	open := func(_ context.Context, offset int64) (io.ReadCloser, error) {
		opens++
		drop := 5
		if int(offset) >= len(full)/2 {
			drop = 0 // finish cleanly once we're past halfway
		}
		return &dropReader{data: full, base: int(offset), dropAfter: drop}, nil
	}

	first, err := open(context.Background(), 0)
	if err != nil {
		t.Fatalf("initial open: %v", err)
	}
	rr := &resumingManifestReader{ctx: context.Background(), open: open, rc: first, backoff: time.Millisecond, taskID: "t"}

	got, err := io.ReadAll(rr)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(got) != full {
		t.Fatalf("resumed content mismatch:\n got %q\nwant %q", got, full)
	}
	if opens < 2 {
		t.Fatalf("expected multiple opens (drops should trigger reconnects), got %d", opens)
	}
}

func TestResumingManifestReaderGivesUpAfterMaxReconnects(t *testing.T) {
	// open always fails, so no progress is ever made and the reader must give up
	// rather than loop forever.
	open := func(_ context.Context, _ int64) (io.ReadCloser, error) {
		return nil, errors.New("worker unreachable")
	}
	rr := &resumingManifestReader{
		ctx:     context.Background(),
		open:    open,
		rc:      &dropReader{data: "abc", base: 0, dropAfter: 1},
		backoff: time.Millisecond,
		taskID:  "t",
	}
	_, err := io.ReadAll(rr)
	if err == nil {
		t.Fatal("expected error after exhausting reconnects, got nil")
	}
	if !strings.Contains(err.Error(), "reconnect attempts") {
		t.Fatalf("expected reconnect-exhaustion error, got: %v", err)
	}
}

func TestResumingManifestReaderStopsOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // already cancelled: a mid-stream drop must abort, not retry

	open := func(_ context.Context, _ int64) (io.ReadCloser, error) {
		return nil, errors.New("should not be called after cancel")
	}
	rr := &resumingManifestReader{
		ctx:    ctx,
		open:   open,
		rc:     &dropReader{data: "abcdef", base: 0, dropAfter: 1},
		taskID: "t",
	}
	_, err := io.ReadAll(rr)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", err)
	}
}
