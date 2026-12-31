package agent

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

func TestWatchdogCancelsStalledSession(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var lastSend, lastHeartbeat, lastInbound atomic.Int64
	stale := time.Now().Add(-time.Hour).UnixNano()
	lastSend.Store(stale)
	lastHeartbeat.Store(stale)
	lastInbound.Store(stale)

	client := &Client{}
	stalled := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		client.watchdogLoop(ctx, cancel, stalled, 10*time.Millisecond, &lastSend, &lastHeartbeat, &lastInbound)
		close(done)
	}()

	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("watchdog did not cancel a stalled session")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("watchdog did not exit after cancellation")
	}
	select {
	case err := <-stalled:
		if !errors.Is(err, errControlStreamStalled) {
			t.Fatalf("stall reason = %v, want %v", err, errControlStreamStalled)
		}
	default:
		t.Fatal("watchdog did not record a stall reason")
	}
}

func TestWatchdogLeavesHealthySession(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var lastSend, lastHeartbeat, lastInbound atomic.Int64
	now := time.Now().UnixNano()
	lastSend.Store(now)
	lastHeartbeat.Store(now)
	lastInbound.Store(now)

	client := &Client{}
	go client.watchdogLoop(ctx, cancel, nil, 100*time.Millisecond, &lastSend, &lastHeartbeat, &lastInbound)

	time.Sleep(50 * time.Millisecond)
	select {
	case <-ctx.Done():
		t.Fatal("watchdog canceled a healthy session")
	default:
	}
}

// A full outbound queue starves heartbeats but not sends. That session is busy,
// not wedged, and must not be torn down.
func TestWatchdogIgnoresStaleHeartbeatWhileSending(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var lastSend, lastHeartbeat, lastInbound atomic.Int64
	now := time.Now().UnixNano()
	lastSend.Store(now)
	lastHeartbeat.Store(time.Now().Add(-time.Hour).UnixNano())
	lastInbound.Store(now)

	client := &Client{}
	// The threshold is 2*interval. Keep it far above a scheduler or cgroup
	// pause: if the updater goroutine below is frozen for longer than the
	// threshold, the watchdog sees a stale lastSend and cancels, which is a
	// test artifact, not the behaviour under test. The heartbeat is already an
	// hour stale, so a regression that keys off it still trips at the first
	// tick regardless of these margins.
	const watchdogInterval = 200 * time.Millisecond
	go client.watchdogLoop(ctx, cancel, nil, watchdogInterval, &lastSend, &lastHeartbeat, &lastInbound)
	// A busy stream keeps accepting envelopes even while the queue stays full
	// (so the heartbeat loop never reaches its enqueue).
	stopSends := make(chan struct{})
	defer close(stopSends)
	go func() {
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopSends:
				return
			case <-ticker.C:
				lastSend.Store(time.Now().UnixNano())
			}
		}
	}()

	time.Sleep(3 * watchdogInterval)
	select {
	case <-ctx.Done():
		t.Fatal("watchdog canceled a session whose heartbeat was starved but sends were progressing")
	default:
	}
}

type blockingSendStream struct {
	ctx         context.Context
	sendStarted chan struct{}
}

func (s *blockingSendStream) Send(*agentv1.ConnectRequest) error {
	select {
	case s.sendStarted <- struct{}{}:
	default:
	}
	<-s.ctx.Done()
	return s.ctx.Err()
}

func (s *blockingSendStream) Recv() (*agentv1.ConnectResponse, error) {
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}

// The production wedge was a sendLoop stuck in stream.Send while the transport
// still looked alive. The watchdog must cancel the session even though the
// goroutine never returns to its select.
func TestWatchdogCancelsSendLoopStuckInSend(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream := &blockingSendStream{ctx: ctx, sendStarted: make(chan struct{}, 1)}
	outbound := make(chan *agentv1.Envelope, 1)
	outbound <- &agentv1.Envelope{WorkerId: "worker-blocked"}

	var lastSend, lastHeartbeat, lastInbound atomic.Int64
	now := time.Now().UnixNano()
	lastSend.Store(now)
	lastHeartbeat.Store(now)
	lastInbound.Store(now)

	client := &Client{}
	errCh := make(chan error, 2)
	go client.sendLoop(ctx, stream, outbound, errCh, &lastSend)
	go client.watchdogLoop(ctx, cancel, nil, 10*time.Millisecond, &lastSend, &lastHeartbeat, &lastInbound)

	select {
	case <-stream.sendStarted:
	case <-time.After(time.Second):
		t.Fatal("sendLoop did not enter Send")
	}
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("watchdog did not cancel a sendLoop stuck in Send")
	}
}
