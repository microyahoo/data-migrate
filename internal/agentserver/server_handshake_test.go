package agentserver

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/microyahoo/dataflux/internal/store"
)

// A control stream that never sends WorkerHello must not pin the handler
// forever: the Agent may be gone while the ingress keeps the HTTP/2 stream
// open (or a half-open client holds it). The handler has to give up on its own.
func TestConnectWithoutWorkerHelloTimesOut(t *testing.T) {
	previous := agentHelloTimeout
	agentHelloTimeout = 50 * time.Millisecond
	t.Cleanup(func() { agentHelloTimeout = previous })

	control, err := New(&fakeUOW{}, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(1)
	client, cleanup := startBufServer(t, control)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := client.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Deliberately do not send WorkerHello.
	start := time.Now()
	if _, err := stream.Recv(); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("Recv error = %v, want DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("handshake took %s; the server-side timeout (%s) did not fire", elapsed, agentHelloTimeout)
	}
}
