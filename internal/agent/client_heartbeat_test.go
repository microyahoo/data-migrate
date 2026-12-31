package agent

import (
	"context"
	"database/sql"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentstate"
)

// Holding the SQLite WAL write lock from another connection must not stop
// heartbeats from being produced. Hourly cleanups used to run inside
// heartbeatLoop (taking the writer for PruneFinishedAttempts and walking
// WorkerDir for staged manifests); they now live in their own process-scoped
// loop, so only read-path work remains in the heartbeat.
func TestHeartbeatEnqueuesWhileSQLiteWriteLockIsHeld(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	path := filepath.Join(t.TempDir(), "agent.db")
	state, err := agentstate.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()

	executor, err := NewExecutor(ctx, state, &fakeRclone{finished: true, success: true}, ExecutorConfig{
		WorkerID: "worker-heartbeat", AgentEpoch: "epoch-heartbeat", RcloneInstanceID: "rclone-heartbeat",
		PollInterval: time.Hour, AttemptLogRetention: 24 * time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}

	// A second connection takes and holds the WAL write lock, as a long
	// cleanup transaction or a slow disk write on the writer would.
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
	}()

	client := &Client{
		cfg:        ClientConfig{WorkerID: "worker-heartbeat", AgentEpoch: "epoch-heartbeat", RcloneInstanceID: "rclone-heartbeat"},
		state:      state,
		executor:   executor,
		bestEffort: make(chan *agentv1.Event, 1),
	}
	outbound := make(chan *agentv1.Envelope, 4)
	var lastHeartbeat atomic.Int64
	loopCtx, stopLoop := context.WithCancel(ctx)
	defer stopLoop()
	go client.heartbeatLoop(loopCtx, 20*time.Millisecond, outbound, &lastHeartbeat)

	select {
	case envelope := <-outbound:
		if envelope.GetEvent().GetHealthEvent() == nil {
			t.Fatalf("expected a heartbeat health event, got %v", envelope)
		}
	case <-time.After(300 * time.Millisecond):
		t.Fatal("heartbeat did not enqueue while the SQLite write lock was held")
	}
}
