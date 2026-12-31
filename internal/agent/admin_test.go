package agent

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/agentcontract"
)

func TestLocalDrainRejectsNewCopyWithoutRcloneSideEffect(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1", PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	admin, err := NewAdminServer("127.0.0.1:9081", executor)
	if err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	admin.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/drain", nil))
	if recorder.Code != http.StatusOK || !executor.IsDraining() {
		t.Fatalf("drain response=%d draining=%t", recorder.Code, executor.IsDraining())
	}
	if _, err := executor.HandleCommand(ctx, "command-drained", startCommand()); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, "attempt-1", agentcontract.AgentAttemptFailed)
	waitCommandCompleted(t, state, "command-drained")
	rclone.mu.Lock()
	starts := rclone.starts
	rclone.mu.Unlock()
	if starts != 0 {
		t.Fatalf("drained worker started %d rclone Jobs", starts)
	}
}

func TestAdminReadinessTracksServerConnection(t *testing.T) {
	t.Setenv("INVOCATION_ID", "0123456789abcdef0123456789abcdef")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	executor, err := NewExecutor(ctx, openExecutorState(t), &fakeRclone{}, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	connected := false
	admin, err := NewAdminServer("127.0.0.1:9081", executor, func() bool { return connected })
	if err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	admin.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("disconnected readiness status=%d", recorder.Code)
	}
	connected = true
	recorder = httptest.NewRecorder()
	admin.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("connected readiness status=%d", recorder.Code)
	}
	if got := recorder.Header().Get("X-DataFlux-Invocation"); got != "0123456789abcdef0123456789abcdef" {
		t.Fatalf("readiness invocation=%q", got)
	}
}
