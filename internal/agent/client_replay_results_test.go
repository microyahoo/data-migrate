package agent

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentstate"
)

// A round must read no more chunks than the result channel has room for.
// Reading the cap while the channel is nearly full materializes the whole
// batch and then drops almost all of it, every second, for as long as the
// stream is stuck.
//
// Nothing is lost by reading less: a chunk stays in result_outbox until the
// Server ACKs it, so the next round re-reads it. This test pins both halves —
// the read is capped at the free capacity, and every chunk is still pending
// afterwards.
//
// It does not reach the non-blocking send's default branch: limit <= free
// makes that send unable to block, so the branch is unreachable rather than
// covered. The free-capacity guard has its own test below.
func TestReplayResultsStopsWhenResultChannelIsFull(t *testing.T) {
	state, err := agentstate.Open(t.TempDir() + "/agent.db")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = state.Close() })
	ctx := context.Background()

	// One result per command keeps the chunk arithmetic trivial: each result is
	// smaller than defaultResultChunkSize, so it is exactly one chunk.
	const results = 8
	for i := 0; i < results; i++ {
		commandID := "replay-command-" + strconv.Itoa(i)
		if _, err := state.ReceiveCommand(ctx, agentstate.CommandReceipt{
			CommandID: commandID, PayloadHash: []byte("hash"), Payload: []byte(`{}`),
		}, nil); err != nil {
			t.Fatalf("ReceiveCommand: %v", err)
		}
		if _, err := state.PersistResult(ctx, commandID, "stat_path", "application/json",
			[]byte(`{"ok":true}`), time.Time{}); err != nil {
			t.Fatalf("PersistResult: %v", err)
		}
	}

	// A canceled context bounds the call if the test fails while the goroutine
	// is still inside replayResultsOnce, so the failure does not leave it
	// blocked forever.
	ctx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)

	client := &Client{state: state, cfg: ClientConfig{}}
	// One free slot, so exactly one chunk may be read this round.
	resultOutbound := make(chan *agentv1.Envelope, 1)
	controlOutbound := make(chan *agentv1.Envelope, 1)

	// The call must return promptly rather than blocking on the full channel.
	done := make(chan error, 1)
	go func() { done <- client.replayResultsOnce(ctx, controlOutbound, resultOutbound) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("replayResultsOnce: %v", err)
		}
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("replayResultsOnce blocked on a full result channel; replayLoop would " +
			"stall durable events behind it")
	}

	if got := len(resultOutbound); got != 1 {
		t.Fatalf("queued chunks=%d, want 1 (one free slot, so one chunk per round)", got)
	}
	// The remaining chunks are still pending, so the next round resends them.
	pending, err := state.ListPendingResultChunks(ctx, agentstate.MaxResultReplayBatch)
	if err != nil {
		t.Fatalf("ListPendingResultChunks: %v", err)
	}
	if len(pending) != results {
		t.Fatalf("pending chunks=%d, want %d: nothing is ACKed, so every chunk must "+
			"remain queued for the next round", len(pending), results)
	}
}

// A round should fill the free capacity of the result channel in one pass. The
// channel is drained concurrently, so reading by free capacity is what keeps a
// healthy session to one round instead of one round per chunk.
//
// This also guards the memory behaviour: reading MaxResultReplayBatch while the
// channel is full materializes the whole batch and then drops nearly all of it,
// which is exactly the state a stuck stream leaves behind.
func TestReplayResultsFillsFreeCapacity(t *testing.T) {
	state, err := agentstate.Open(t.TempDir() + "/agent.db")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = state.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	const results = 8
	for i := 0; i < results; i++ {
		commandID := "capacity-command-" + strconv.Itoa(i)
		if _, err := state.ReceiveCommand(ctx, agentstate.CommandReceipt{
			CommandID: commandID, PayloadHash: []byte("hash"), Payload: []byte(`{}`),
		}, nil); err != nil {
			t.Fatalf("ReceiveCommand: %v", err)
		}
		if _, err := state.PersistResult(ctx, commandID, "stat_path", "application/json",
			[]byte(`{"ok":true}`), time.Time{}); err != nil {
			t.Fatalf("PersistResult: %v", err)
		}
	}

	client := &Client{state: state, cfg: ClientConfig{}}
	const capacity = 4
	resultOutbound := make(chan *agentv1.Envelope, capacity)
	controlOutbound := make(chan *agentv1.Envelope, capacity)

	// Drain concurrently so the round sees growing free capacity, the same way
	// a healthy session does.
	var drained int32
	stopDrain := make(chan struct{})
	var drainWG sync.WaitGroup
	drainWG.Add(1)
	go func() {
		defer drainWG.Done()
		for {
			select {
			case <-resultOutbound:
				atomic.AddInt32(&drained, 1)
			case <-stopDrain:
				return
			}
		}
	}()

	// The drainer runs concurrently, so count what left the channel rather than
	// snapshotting its length.
	if err := client.replayResultsOnce(ctx, controlOutbound, resultOutbound); err != nil {
		t.Fatalf("replayResultsOnce: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if atomic.LoadInt32(&drained) >= capacity {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	close(stopDrain)
	drainWG.Wait()

	// One round can queue at most the channel's capacity; the rest waits for
	// the next round. Asserting the full capacity (not 1, and not all 8) is the
	// point: reading a hard-coded limit either stops early or reads and drops
	// most of the batch.
	if got := atomic.LoadInt32(&drained); got != capacity {
		t.Fatalf("drained=%d, want %d (one round fills the free capacity)", got, capacity)
	}
	// The remainder is still pending, so nothing was lost.
	pending, err := state.ListPendingResultChunks(ctx, agentstate.MaxResultReplayBatch)
	if err != nil {
		t.Fatalf("ListPendingResultChunks: %v", err)
	}
	if len(pending) != results {
		t.Fatalf("pending=%d, want %d: nothing is ACKed, so every chunk must remain", len(pending), results)
	}
}

// A full result channel must return before the read, not after it. A limit of
// 0 falls back to the small default inside ListPendingResultChunks, so leaving
// the guard to the store would materialize (and then drop) a whole batch every
// second for as long as the stream is stuck.
//
// The read is otherwise invisible — it has no side effect and returns nothing
// the caller keeps — so this test closes the store to make it observable: the
// guard returns before ListPendingResultChunks, so the closed database is never
// touched. Without the guard the read happens and the call fails.
func TestReplayResultsSkipsTheReadWhenResultChannelIsFull(t *testing.T) {
	state, err := agentstate.Open(t.TempDir() + "/agent.db")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx := context.Background()
	if _, err := state.ReceiveCommand(ctx, agentstate.CommandReceipt{
		CommandID: "full-channel-command", PayloadHash: []byte("hash"), Payload: []byte(`{}`),
	}, nil); err != nil {
		t.Fatalf("ReceiveCommand: %v", err)
	}
	if _, err := state.PersistResult(ctx, "full-channel-command", "stat_path", "application/json",
		[]byte(`{"ok":true}`), time.Time{}); err != nil {
		t.Fatalf("PersistResult: %v", err)
	}

	client := &Client{state: state, cfg: ClientConfig{}}
	resultOutbound := make(chan *agentv1.Envelope, 1)
	resultOutbound <- &agentv1.Envelope{} // no free capacity
	controlOutbound := make(chan *agentv1.Envelope, 1)

	if err := state.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if err := client.replayResultsOnce(ctx, controlOutbound, resultOutbound); err != nil {
		t.Fatalf("replayResultsOnce: %v (a full channel must return before the read)", err)
	}
	if got := len(resultOutbound); got != 1 {
		t.Fatalf("queued=%d, want 1: the full channel must be left untouched", got)
	}
}
