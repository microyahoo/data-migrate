package logging

import (
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap/zapcore"
)

type gatedWriter struct {
	mu      sync.Mutex
	lines   []string
	started sync.Once
	start   chan struct{}
	release chan struct{}
}

func (w *gatedWriter) Write(p []byte) (int, error) {
	w.started.Do(func() { close(w.start) })
	<-w.release
	w.mu.Lock()
	w.lines = append(w.lines, string(p))
	w.mu.Unlock()
	return len(p), nil
}

func (w *gatedWriter) Sync() error { return nil }

func (w *gatedWriter) snapshot() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.lines...)
}

func TestAsyncLogWriterDoesNotBlockWhenSinkStalls(t *testing.T) {
	previous := asyncLogQueueCapacity
	asyncLogQueueCapacity = 2
	defer func() { asyncLogQueueCapacity = previous }()

	sink := &gatedWriter{start: make(chan struct{}), release: make(chan struct{})}
	writer := newAsyncLogWriter(sink)
	defer writer.Close()

	if _, err := writer.Write([]byte("first\n")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-sink.start:
	case <-time.After(time.Second):
		t.Fatal("async writer never started draining to the sink")
	}
	// The worker is parked inside the first sink write. Capacity is two:
	// two more lines queue, the remaining three are dropped.
	started := time.Now()
	for _, line := range []string{"second\n", "third\n", "dropped-1\n", "dropped-2\n", "dropped-3\n"} {
		if _, err := writer.Write([]byte(line)); err != nil {
			t.Fatalf("Write(%q): %v", line, err)
		}
	}
	if elapsed := time.Since(started); elapsed > 200*time.Millisecond {
		t.Fatalf("Write blocked for %s while the sink was stalled", elapsed)
	}
	if got := writer.Dropped(); got != 3 {
		t.Fatalf("Dropped() = %d, want 3", got)
	}

	close(sink.release)
	if err := writer.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	got := sink.snapshot()
	if len(got) != 3 || got[0] != "first\n" || got[1] != "second\n" || got[2] != "third\n" {
		t.Fatalf("sink lines = %q, want first/second/third", got)
	}
}

func TestAsyncLogWriterSyncFlushesQueuedLines(t *testing.T) {
	sink := &gatedWriter{start: make(chan struct{}), release: make(chan struct{})}
	close(sink.release)
	writer := newAsyncLogWriter(sink)
	defer writer.Close()

	for _, line := range []string{"a\n", "b\n", "c\n"} {
		if _, err := writer.Write([]byte(line)); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	lines := strings.Join(sink.snapshot(), "")
	if lines != "a\nb\nc\n" {
		t.Fatalf("lines after Sync = %q, want all queued lines", lines)
	}
}

func TestDroppedLogLinesReadsCurrentAsyncWriter(t *testing.T) {
	previous := currentAsyncWriter.Swap(nil)
	defer currentAsyncWriter.Store(previous)

	if got := DroppedLogLines(); got != 0 {
		t.Fatalf("DroppedLogLines() with no async writer = %d, want 0", got)
	}
	writer := &asyncLogWriter{}
	writer.dropped.Store(5)
	currentAsyncWriter.Store(writer)
	if got := DroppedLogLines(); got != 5 {
		t.Fatalf("DroppedLogLines() = %d, want 5", got)
	}
}

func TestSetupDefaultStderrInstallsAsyncWriter(t *testing.T) {
	restore := SetLogger(L())
	defer restore()
	if err := Setup(Config{Format: FormatJSON, Level: zapcore.InfoLevel}); err != nil {
		t.Fatal(err)
	}
	writer := currentAsyncWriter.Load()
	if writer == nil {
		t.Fatal("Setup without Writer did not install the async stderr writer")
	}
	if got := DroppedLogLines(); got != 0 {
		t.Fatalf("DroppedLogLines() = %d, want 0 on fresh writer", got)
	}
}
