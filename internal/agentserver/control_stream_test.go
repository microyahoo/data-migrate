package agentserver

import (
	"context"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

// A full outbound queue must not pin the receive loop forever after a session
// is stopped. The liveness sweep calls stop(); that has to release the ACK
// write so the Connect handler can return and gRPC can close the stream.
func TestEnqueueAckUnblocksOnSessionClose(t *testing.T) {
	current := &session{
		outbound: make(chan *agentv1.Envelope, 1),
		close:    make(chan struct{}),
	}
	current.outbound <- &agentv1.Envelope{}

	done := make(chan error, 1)
	go func() {
		done <- (&Server{}).enqueueAck(context.Background(), current, &agentv1.Envelope{})
	}()

	select {
	case err := <-done:
		t.Fatalf("enqueueAck returned before the session was stopped: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	current.stop()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("enqueueAck returned nil after the session was stopped")
		}
	case <-time.After(time.Second):
		t.Fatal("enqueueAck did not unblock after the session was stopped")
	}
}

func TestEnqueueAckUnblocksOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	current := &session{
		outbound: make(chan *agentv1.Envelope, 1),
		close:    make(chan struct{}),
	}
	current.outbound <- &agentv1.Envelope{}

	done := make(chan error, 1)
	go func() {
		done <- (&Server{}).enqueueAck(ctx, current, &agentv1.Envelope{})
	}()

	select {
	case err := <-done:
		t.Fatalf("enqueueAck returned before cancellation: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("enqueueAck returned nil after cancellation")
		}
	case <-time.After(time.Second):
		t.Fatal("enqueueAck did not unblock after cancellation")
	}
}
