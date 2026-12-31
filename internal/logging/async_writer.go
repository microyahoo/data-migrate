package logging

import (
	"io"
	"sync"
	"sync/atomic"
)

// asyncLogQueueCapacity bounds how many encoded log lines may wait to reach
// the sink. It is a var so tests can shrink it.
var asyncLogQueueCapacity = 1024

// asyncLogWriter keeps a blocked log sink (for example a stalled
// stderr/journald socket on a node with iowait) from blocking callers. Write
// only copies the encoded line into a bounded queue; a dedicated goroutine
// drains it to the sink. When the queue is full, new lines are dropped and
// counted instead of blocking the logger lock and, through it, the Agent's
// heartbeats and control stream.
type asyncLogWriter struct {
	dst     io.Writer
	queue   chan asyncLogEntry
	dropped atomic.Uint64
	once    sync.Once
}

type asyncLogEntry struct {
	line []byte
	done chan struct{} // non-nil for a Sync barrier
}

func newAsyncLogWriter(dst io.Writer) *asyncLogWriter {
	w := &asyncLogWriter{dst: dst, queue: make(chan asyncLogEntry, asyncLogQueueCapacity)}
	go w.run()
	return w
}

func (w *asyncLogWriter) Write(p []byte) (int, error) {
	line := make([]byte, len(p))
	copy(line, p)
	select {
	case w.queue <- asyncLogEntry{line: line}:
	default:
		w.dropped.Add(1)
	}
	// The caller cannot do anything with a drop; report the line as accepted
	// so zap does not retry or treat logging as failed.
	return len(p), nil
}

// Sync waits until every line enqueued before the barrier has been written to
// dst, then syncs dst when it supports Sync.
func (w *asyncLogWriter) Sync() error {
	done := make(chan struct{})
	w.queue <- asyncLogEntry{done: done}
	<-done
	if syncer, ok := w.dst.(interface{ Sync() error }); ok {
		return syncer.Sync()
	}
	return nil
}

// Dropped returns how many log lines were discarded because the queue was
// full. Dropping is preferable to blocking the control plane on a wedged sink.
func (w *asyncLogWriter) Dropped() uint64 { return w.dropped.Load() }

// Close flushes queued lines and stops the writer goroutine. It must not race
// with Write calls; it exists for tests and shutdown.
func (w *asyncLogWriter) Close() error {
	if w == nil {
		return nil
	}
	w.once.Do(func() {
		_ = w.Sync()
		close(w.queue)
	})
	return nil
}

func (w *asyncLogWriter) run() {
	for entry := range w.queue {
		if entry.done != nil {
			close(entry.done)
			continue
		}
		_, _ = w.dst.Write(entry.line)
	}
}
