package agent

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agent/rcloneclient"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/agentstate"
	"github.com/microyahoo/dataflux/internal/faultinject"
)

type outcomeAckStream struct {
	recv func() (*agentv1.ConnectResponse, error)
}

func (s outcomeAckStream) Send(*agentv1.ConnectRequest) error      { return nil }
func (s outcomeAckStream) Recv() (*agentv1.ConnectResponse, error) { return s.recv() }

func TestOutcomeConfirmationDoesNotUseDurableQueueSpace(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.db")
	state, err := agentstate.Open(path)
	require.NoError(t, err)
	t.Cleanup(func() { state.Close() })
	cmd := startCommand()
	_, err = state.ReceiveCommand(ctx, agentstate.CommandReceipt{CommandID: "start", PayloadHash: []byte("start"), Payload: []byte{0}},
		&agentstate.Attempt{AttemptID: cmd.AttemptId, CommandID: "start", SchedulerEpoch: cmd.SchedulerEpoch, AssignmentVersion: cmd.AssignmentVersion, WorkerID: "w", RcloneInstanceID: "rcd"})
	require.NoError(t, err)
	db, err := sql.Open("sqlite", path)
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	_, err = db.ExecContext(ctx, `INSERT INTO attempt_outcomes(outcome_id,attempt_id,report) VALUES('outcome',?,x'00')`, cmd.AttemptId)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `INSERT INTO event_outbox(agent_epoch,durable_sequence,event_id,event_type,payload,created_at)
		VALUES('old',1,'event','job_running',zeroblob(?),?)`, agentstate.MaxDurableEventBytes, time.Now().UTC().Format(time.RFC3339Nano))
	require.NoError(t, err)
	client := &Client{cfg: ClientConfig{AgentEpoch: "current"}, state: state}
	confirm := &agentv1.Ack{ConfirmedAttemptResults: []string{"outcome"}}
	cursor := &agentv1.Ack{Kind: agentv1.AckKind_ACK_KIND_DURABLE_EVENT_CURSOR, EventAgentEpoch: "old", LastContiguousSequence: 1}
	acks := []*agentv1.Ack{confirm, cursor}
	errCh := make(chan error, 1)
	client.receiveLoop(ctx, outcomeAckStream{recv: func() (*agentv1.ConnectResponse, error) {
		if len(acks) == 0 {
			return nil, io.EOF
		}
		ack := acks[0]
		acks = acks[1:]
		return &agentv1.ConnectResponse{Envelope: &agentv1.Envelope{Payload: &agentv1.Envelope_Ack{Ack: ack}}}, nil
	}}, nil, errCh, nil)
	require.ErrorIs(t, <-errCh, io.EOF)
	reports, err := state.PendingOutcomes(ctx)
	require.NoError(t, err)
	require.Empty(t, reports)
	events, err := state.ListEventsAfter(ctx, "current", 0, 10)
	require.NoError(t, err)
	require.Empty(t, events)
}

func TestCommandResultBacklogRecoversAfterCursorACK(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	path := filepath.Join(t.TempDir(), "state.db")
	state, err := agentstate.Open(path)
	require.NoError(t, err)
	t.Cleanup(func() { state.Close() })
	db, err := sql.Open("sqlite", path)
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	_, err = db.ExecContext(ctx, `INSERT INTO event_outbox(agent_epoch,durable_sequence,event_id,event_type,payload,created_at)
		VALUES('old',1,'full','job_running',zeroblob(?),?)`, agentstate.MaxDurableEventBytes, time.Now().UTC().Format(time.RFC3339Nano))
	require.NoError(t, err)
	ex, err := NewExecutor(ctx, state, &fakeRclone{}, ExecutorConfig{WorkerID: "w", AgentEpoch: "epoch", RcloneInstanceID: "rcd", IndependentRCD: true})
	require.NoError(t, err)
	client := &Client{cfg: ClientConfig{WorkerID: "w", AgentEpoch: "epoch"}, state: state, executor: ex}
	snapshot := &agentv1.Command{SchedulerEpoch: 1, Action: &agentv1.Command_RequestSnapshot{RequestSnapshot: &agentv1.RequestSnapshot{}}}
	// Each snapshot completes inline in the receive loop. Fill its result backlog,
	// then deliver one more new command and the cursor that frees the outbox.
	var envelopes []*agentv1.Envelope
	for i := 0; i <= resultBacklogLimit; i++ {
		envelopes = append(envelopes, &agentv1.Envelope{CommandId: strconv.Itoa(i), Payload: &agentv1.Envelope_Command{Command: snapshot}})
	}
	cursor := &agentv1.Ack{Kind: agentv1.AckKind_ACK_KIND_DURABLE_EVENT_CURSOR, EventAgentEpoch: "old", LastContiguousSequence: 1}
	// Redelivery on this same stream gets another ACK but no second snapshot.
	envelopes = append(envelopes, envelopes[0], &agentv1.Envelope{Payload: &agentv1.Envelope_Ack{Ack: cursor}})
	out := make(chan *agentv1.Envelope, 2*len(envelopes))
	errCh := make(chan error, 1)
	client.receiveLoop(ctx, outcomeAckStream{recv: func() (*agentv1.ConnectResponse, error) {
		if len(envelopes) == 0 {
			return nil, io.EOF
		}
		first := envelopes[0]
		envelopes = envelopes[1:]
		return &agentv1.ConnectResponse{Envelope: first}, nil
	}}, out, errCh, nil)
	require.ErrorIs(t, <-errCh, io.EOF)
	require.Len(t, out, 2*resultBacklogLimit+1)
	for range 2 * resultBacklogLimit {
		<-out
	}
	require.True(t, (<-out).GetAck().GetDuplicate())
	deferredID := strconv.Itoa(resultBacklogLimit)
	_, err = state.CommandStatus(ctx, deferredID)
	require.ErrorIs(t, err, sql.ErrNoRows)
	ex.Drain()
	var remaining int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT count(*) FROM event_outbox WHERE agent_epoch='old'").Scan(&remaining))
	require.Zero(t, remaining)
	require.Eventually(t, func() bool {
		var completed int
		err := db.QueryRowContext(ctx, "SELECT count(*) FROM command_receipts WHERE status='completed'").Scan(&completed)
		return err == nil && completed == resultBacklogLimit
	}, 6*time.Second, 10*time.Millisecond)
	events, err := state.ListEventsAfter(ctx, "epoch", 0, resultBacklogLimit+1)
	require.NoError(t, err)
	require.Len(t, events, resultBacklogLimit)
	require.True(t, ex.IsDraining(), "clearing the result backlog must preserve an explicit drain")
	duplicate, err := ex.HandleCommand(ctx, deferredID, snapshot)
	require.NoError(t, err)
	require.False(t, duplicate)
}

func TestSnapshotRedeliveryAfterSessionEnds(t *testing.T) {
	ctx := t.Context()
	state := openExecutorState(t)
	executor, err := NewExecutor(ctx, state, &fakeRclone{}, ExecutorConfig{WorkerID: "w", AgentEpoch: "epoch", RcloneInstanceID: "rcd", IndependentRCD: true})
	require.NoError(t, err)
	client := &Client{cfg: ClientConfig{WorkerID: "w", AgentEpoch: "epoch"}, state: state, executor: executor}
	cmd := &agentv1.Command{SchedulerEpoch: 1, Action: &agentv1.Command_RequestSnapshot{RequestSnapshot: &agentv1.RequestSnapshot{}}}
	envelope := &agentv1.Envelope{CommandId: "snapshot", Payload: &agentv1.Envelope_Command{Command: cmd}}
	deliver := func(session context.Context, out chan *agentv1.Envelope) {
		pending := true
		client.receiveLoop(session, outcomeAckStream{recv: func() (*agentv1.ConnectResponse, error) {
			if !pending {
				return nil, io.EOF
			}
			pending = false
			return &agentv1.ConnectResponse{Envelope: envelope}, nil
		}}, out, make(chan error, 1), nil)
	}
	session, disconnect := context.WithCancel(ctx)
	out := make(chan *agentv1.Envelope)
	done := make(chan struct{})
	go func() { defer close(done); deliver(session, out) }()
	select {
	case ack := <-out:
		require.Equal(t, "executing", ack.GetAck().GetPersistedCommandState())
	case <-time.After(2 * time.Second):
		disconnect()
		t.Fatal("snapshot receipt not acknowledged")
	}
	disconnect()
	<-done
	out = make(chan *agentv1.Envelope, 4)
	deliver(ctx, out)
	ack := (<-out).GetAck()
	require.True(t, ack.Duplicate)
	require.Len(t, out, 1)
	require.NotNil(t, (<-out).GetSnapshot())
	deliver(ctx, out)
	require.Len(t, out, 1)
	require.Equal(t, "completed", (<-out).GetAck().GetPersistedCommandState())

	envelope.CommandId = "expired"
	cmd.Deadline = timestamppb.New(time.Now().Add(-time.Hour))
	deliver(ctx, out)
	require.Len(t, out, 1)
	require.NotNil(t, (<-out).GetAck())
	status, err := state.CommandStatus(ctx, "expired")
	require.NoError(t, err)
	require.Equal(t, "failed", status)
}

type lostStartReply struct{ *fakeRclone }

type rejectedStart struct{ *fakeRclone }

func TestIndependentManifestCancelSurvivesRestart(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	state := openExecutorState(t)
	cfg := ExecutorConfig{WorkerID: "w", NodeUID: "node", AgentEpoch: "boot", RcloneInstanceID: "rcd", IndependentRCD: true}
	ex, err := NewExecutor(ctx, state, &fakeRclone{}, cfg)
	require.NoError(t, err)
	operation, done := ex.startDiffManifest("build", "manifest")
	defer done()
	require.NoError(t, state.ObserveSchedulerEpoch(ctx, 13))
	build := &agentv1.Command{Action: &agentv1.Command_BuildDiffInventory{BuildDiffInventory: &agentv1.BuildDiffInventory{JobId: "manifest"}}}
	payload, err := proto.Marshal(build)
	require.NoError(t, err)
	_, err = state.ReceiveCommand(ctx, agentstate.CommandReceipt{CommandID: "old-build", Payload: payload, PayloadHash: []byte("old-build")}, nil)
	require.NoError(t, err)
	copyStep, _, err := state.ClaimCopyStep(ctx, "old-build", "old-copy", "rcd")
	require.NoError(t, err)

	stop := &agentv1.Command{SchedulerEpoch: 12, Deadline: timestamppb.New(time.Now().Add(-time.Minute)),
		Action: &agentv1.Command_CancelManifestOperation{CancelManifestOperation: &agentv1.CancelManifestOperation{JobId: "manifest"}}}
	_, err = ex.HandleCommand(ctx, "cancel", stop)
	require.ErrorIs(t, err, agentstate.ErrStaleSchedulerEpoch)
	require.NoError(t, operation.Err())
	stop.SchedulerEpoch = 13
	_, err = ex.HandleCommand(ctx, "cancel", stop)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return operation.Err() != nil }, time.Second, time.Millisecond)
	status, err := state.CommandStatus(ctx, "cancel")
	require.NoError(t, err)
	require.Equal(t, "executing", status)
	done()
	require.Eventually(t, func() bool {
		step, err := state.UnfinishedCopyStep(ctx, "old-build")
		return err == nil && step.Parked
	}, 3*time.Second, 10*time.Millisecond)
	status, err = state.CommandStatus(ctx, "cancel")
	require.NoError(t, err)
	require.Equal(t, "executing", status)
	copyStep.Finished, copyStep.Failure = true, "copy stopped"
	require.NoError(t, state.CheckpointCopyStep(ctx, copyStep))
	waitCommandCompleted(t, state, "cancel")
	ex, err = NewExecutor(ctx, state, &fakeRclone{}, cfg)
	require.NoError(t, err)
	resumed, done := ex.startDiffManifest("build", "manifest")
	defer done()
	require.ErrorIs(t, resumed.Err(), context.Canceled)
}

type stoppableIndependentJob struct {
	lostStartReply
	stops atomic.Int32
}

func (r *stoppableIndependentJob) StopGroup(ctx context.Context, _ string) error {
	r.stops.Add(1)
	return r.JobStop(ctx, 42)
}

func TestCommandResultBacklogAllowsCancellationAndReportsHealth(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	path := filepath.Join(t.TempDir(), "agent.db")
	state, err := agentstate.Open(path)
	require.NoError(t, err)
	t.Cleanup(func() { state.Close() })
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(5000)")
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	rc := &stoppableIndependentJob{lostStartReply: lostStartReply{&fakeRclone{}}}
	ex, err := NewExecutor(ctx, state, rc, ExecutorConfig{WorkerID: "w", NodeUID: "node", AgentEpoch: "boot",
		RcloneInstanceID: "rcd", IndependentRCD: true, PollInterval: 10 * time.Millisecond})
	require.NoError(t, err)
	start := startCommand()
	start.RcloneExecution = &agentv1.RcloneExecution{StateStoreId: ex.cfg.StateStoreID, NodeUid: "node", ExecuteId: "rcd", Group: start.AttemptId}
	_, err = ex.HandleCommand(ctx, "start", start)
	require.NoError(t, err)
	waitAttemptState(t, state, start.AttemptId, agentcontract.AgentAttemptRunning)
	operation, finish := ex.startDiffManifest("build", "manifest")
	defer finish()

	// Keep the outbox below its byte limit and fail only terminal event writes.
	_, err = db.ExecContext(ctx, `CREATE TRIGGER block_results BEFORE INSERT ON event_outbox WHEN NEW.event_type='command_result'
		BEGIN SELECT RAISE(FAIL,'injected result failure'); END`)
	require.NoError(t, err)
	snapshot := &agentv1.Command{SchedulerEpoch: start.SchedulerEpoch, Action: &agentv1.Command_RequestSnapshot{RequestSnapshot: &agentv1.RequestSnapshot{}}}
	for i := range resultBacklogLimit {
		id := strconv.Itoa(i)
		_, err := ex.HandleCommand(ctx, id, snapshot)
		require.NoError(t, err)
		ex.CompleteCommand(id, snapshot, true, nil)
	}
	client := &Client{cfg: ClientConfig{WorkerID: "w", AgentEpoch: "boot"}, state: state, executor: ex}
	heartbeat := func() *agentv1.HealthEvent {
		t.Helper()
		tick, stop := context.WithTimeout(ctx, 2*time.Second)
		defer stop()
		out := make(chan *agentv1.Envelope)
		go client.heartbeatLoop(tick, time.Millisecond, out, nil)
		select {
		case envelope := <-out:
			return envelope.GetEvent().GetHealthEvent()
		case <-tick.Done():
			t.Fatal("timed out waiting for heartbeat")
			return nil
		}
	}
	health := heartbeat() // No new delivery has observed the full queue yet.
	require.Equal(t, "degraded", health.HealthState)
	require.Equal(t, "draining", health.SchedulingState)
	require.Equal(t, "command_result_backlog", health.SchedulingReason)
	_, err = ex.HandleCommand(ctx, "later", snapshot)
	var backlog *commandResultBacklog
	require.ErrorAs(t, err, &backlog)

	stop := proto.Clone(start).(*agentv1.Command)
	stop.RcloneExecution = nil
	stop.Action = &agentv1.Command_StopJob{StopJob: &agentv1.StopJob{}}
	_, err = ex.HandleCommand(ctx, "stop", stop)
	require.NoError(t, err)
	id, _, err := state.PendingStop(ctx, start.AttemptId)
	require.NoError(t, err)
	require.Equal(t, "stop", id)
	require.Eventually(t, func() bool { return rc.stops.Load() > 0 }, 2*time.Second, 10*time.Millisecond)

	cancelManifest := &agentv1.Command{SchedulerEpoch: start.SchedulerEpoch, Action: &agentv1.Command_CancelManifestOperation{
		CancelManifestOperation: &agentv1.CancelManifestOperation{JobId: "manifest"}}}
	_, err = ex.HandleCommand(ctx, "cancel", cancelManifest)
	require.NoError(t, err)
	recorded, err := state.ManifestCanceled(ctx, "manifest")
	require.NoError(t, err)
	require.True(t, recorded)
	require.Eventually(t, func() bool { return operation.Err() != nil }, time.Second, time.Millisecond)
	finish()

	_, err = db.ExecContext(ctx, "DROP TRIGGER block_results")
	require.NoError(t, err)
	select {
	case <-backlog.resumed:
	case <-time.After(6 * time.Second):
		t.Fatal("admission paused after SQLite recovered")
	}
	health = heartbeat()
	require.Equal(t, "healthy", health.HealthState)
	require.Equal(t, "enabled", health.SchedulingState)
	_, err = ex.HandleCommand(ctx, "later", snapshot)
	require.NoError(t, err)
	waitAttemptState(t, state, start.AttemptId, agentcontract.AgentAttemptCanceled)
	require.Eventually(t, func() bool {
		status, err := state.CommandStatus(ctx, "cancel")
		return err == nil && status == "completed"
	}, 5*time.Second, 10*time.Millisecond)
}

func TestIndependentRCDStopWaitsForDurableTransition(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	faults := faultinject.New()
	state, err := agentstate.Open(filepath.Join(t.TempDir(), "state.db"), agentstate.WithFaultInjector(faults))
	require.NoError(t, err)
	t.Cleanup(func() { state.Close() })
	rc := &stoppableIndependentJob{lostStartReply: lostStartReply{&fakeRclone{}}}
	ex, err := NewExecutor(ctx, state, rc, ExecutorConfig{WorkerID: "w", NodeUID: "node", AgentEpoch: "boot", RcloneInstanceID: "rcd", IndependentRCD: true, PollInterval: 5 * time.Millisecond})
	require.NoError(t, err)
	cmd := startCommand()
	cmd.RcloneExecution = &agentv1.RcloneExecution{StateStoreId: ex.cfg.StateStoreID, NodeUid: "node", ExecuteId: "rcd", Group: cmd.AttemptId}
	_, err = ex.HandleCommand(ctx, "start", cmd)
	require.NoError(t, err)
	waitAttemptState(t, state, cmd.AttemptId, agentcontract.AgentAttemptRunning)
	point := faultinject.AgentDurableEventBeforeCommit
	before := faults.HitCount(point)
	faults.Arm(point, 20, agentstate.ErrDurableQueueFull)
	stop := proto.Clone(cmd).(*agentv1.Command)
	stop.RcloneExecution = nil
	stop.Action = &agentv1.Command_StopJob{StopJob: &agentv1.StopJob{}}
	_, err = ex.HandleCommand(ctx, "stop", stop)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return faults.HitCount(point) >= before+3 }, time.Second, time.Millisecond)
	require.Zero(t, rc.stops.Load())
	waitAttemptState(t, state, cmd.AttemptId, agentcontract.AgentAttemptCanceled)
	require.Positive(t, rc.stops.Load())
}

type missingCopyJob struct {
	*fakeRclone
	startErr    error
	generation  string
	submissions int
	jobIDs      []int64
}

func (r *missingCopyJob) StartCopyFile(_ context.Context, _, _, _, _, _ string, beforeSend func() error) (int64, error) {
	if err := beforeSend(); err != nil {
		return 0, err
	}
	r.submissions++
	if r.startErr != nil {
		return 0, r.startErr
	}
	return 42, nil
}
func (r *missingCopyJob) StopGroup(context.Context, string) error { return nil }
func (r *missingCopyJob) JobStatus(context.Context, int64) (*rcloneclient.JobStatus, error) {
	return nil, rcloneclient.ErrJobNotFound
}
func (r *missingCopyJob) ListJobs(context.Context) (*rcloneclient.JobList, error) {
	return &rcloneclient.JobList{ExecuteID: r.generation, JobIDs: r.jobIDs}, nil
}

func TestIndependentWatchFailsAfterConfirmedJobExpiry(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	state := openExecutorState(t)
	rc := &missingCopyJob{fakeRclone: &fakeRclone{}, generation: "rcd"}
	ex, err := NewExecutor(ctx, state, rc, ExecutorConfig{WorkerID: "w", NodeUID: "node", AgentEpoch: "boot", RcloneInstanceID: "rcd", IndependentRCD: true, PollInterval: 5 * time.Millisecond, WorkerDir: t.TempDir()})
	require.NoError(t, err)
	cmd := startCommand()
	cmd.RcloneExecution = &agentv1.RcloneExecution{StateStoreId: ex.cfg.StateStoreID, NodeUid: "node", ExecuteId: "rcd", Group: cmd.AttemptId}
	cmd.GetStartCopy().KnownFiles = true
	cmd.GetStartCopy().Paths = []string{"file"}
	_, err = ex.HandleCommand(ctx, "start", cmd)
	require.NoError(t, err)
	waitAttemptState(t, state, cmd.AttemptId, agentcontract.AgentAttemptFailed)
	waitCommandCompleted(t, state, "start")
	require.Eventually(t, func() bool {
		ex.mu.Lock()
		defer ex.mu.Unlock()
		return len(ex.watching) == 0
	}, time.Second, time.Millisecond)
	rc.mu.Lock()
	filesFrom := rc.filesFromPath
	rc.mu.Unlock()
	require.Equal(t, ex.independentFilesFrom(cmd.AttemptId), filesFrom)
	require.NoFileExists(t, filesFrom)
	reports, err := state.PendingOutcomes(ctx)
	require.NoError(t, err)
	require.Len(t, reports, 1)
	var report agentv1.AttemptSnapshot
	require.NoError(t, proto.Unmarshal(reports[0], &report))
	require.Equal(t, agentv1.JobState_JOB_STATE_FAILED, report.GetState())
	require.Equal(t, agentv1.ErrorCode_ERROR_CODE_RESULT_LOST, report.GetLastError().GetCode())
	require.Equal(t, int64(42), report.GetRcloneExecution().GetJobId())
	require.Equal(t, cmd.RcloneExecution.ExecuteId, report.GetRcloneExecution().GetExecuteId())
	require.NoError(t, state.ConfirmOutcomes(ctx, []string{report.GetOutcomeId()}))
	events, err := state.ListEventsAfter(ctx, "boot", 0, 20)
	require.NoError(t, err)
	_, err = state.AckEvents(ctx, "boot", events[len(events)-1].DurableSequence)
	require.NoError(t, err)
	pruned, err := state.PruneTerminalAttempts(ctx, time.Now().Add(time.Hour), time.Minute)
	require.NoError(t, err)
	require.Equal(t, 1, pruned)
}

func TestLegacyTransfersIgnoreDeliveryDeadlineAfterReceipt(t *testing.T) {
	for _, move := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		state := openExecutorState(t)
		rc := &fakeRclone{finished: true, success: true}
		ex, err := NewExecutor(ctx, state, rc, ExecutorConfig{WorkerID: "w", AgentEpoch: "boot", RcloneInstanceID: "rcd", PollInterval: 5 * time.Millisecond})
		require.NoError(t, err)
		cmd := startCommand()
		cmd.Deadline = timestamppb.New(time.Now().Add(-time.Minute))
		_, err = state.ReceiveCommand(ctx, agentstate.CommandReceipt{CommandID: "start", PayloadHash: []byte("start"), Payload: []byte{0}},
			&agentstate.Attempt{AttemptID: cmd.AttemptId, CommandID: "start", SchedulerEpoch: cmd.SchedulerEpoch, AssignmentVersion: cmd.AssignmentVersion, WorkerID: "w", RcloneInstanceID: "rcd"})
		require.NoError(t, err)
		if move {
			cmd.Action = &agentv1.Command_StartMove{StartMove: &agentv1.StartMove{}}
			ex.startMove("start", cmd)
		} else {
			ex.startCopy("start", cmd)
		}
		cancel()
		waitAttemptState(t, state, cmd.AttemptId, agentcontract.AgentAttemptSucceeded)
		require.Equal(t, 1, rc.starts)
	}
}

func TestIndependentTransferRedeliveryUsesFirstReceiptTime(t *testing.T) {
	for _, name := range []string{"timely", "expired"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			state := openExecutorState(t)
			rc := &missingCopyJob{fakeRclone: &fakeRclone{}, generation: "rcd"}
			ex, err := NewExecutor(ctx, state, rc, ExecutorConfig{WorkerID: "w", NodeUID: "node", AgentEpoch: "boot", RcloneInstanceID: "rcd", IndependentRCD: true, PollInterval: 5 * time.Millisecond})
			require.NoError(t, err)
			deadline := time.Now().Add(-time.Minute)
			received := deadline.Add(time.Second)
			expected := agentcontract.AgentAttemptFailed
			if name == "timely" {
				received = deadline.Add(-time.Second)
				expected = agentcontract.AgentAttemptFailed // fake rcd reports the submitted job as missing
			}
			cmd := startCommand()
			cmd.Deadline = timestamppb.New(deadline)
			cmd.PayloadHash = []byte("start")
			cmd.RcloneExecution = &agentv1.RcloneExecution{StateStoreId: ex.cfg.StateStoreID, NodeUid: "node", ExecuteId: "rcd", Group: cmd.AttemptId}
			payload, err := proto.Marshal(cmd)
			require.NoError(t, err)
			_, err = state.ReceiveCommand(ctx, agentstate.CommandReceipt{CommandID: "start", PayloadHash: cmd.PayloadHash, Payload: payload, ReceivedAt: received},
				&agentstate.Attempt{AttemptID: cmd.AttemptId, CommandID: "start", WorkerID: "w", AssignmentVersion: cmd.AssignmentVersion, SchedulerEpoch: cmd.SchedulerEpoch, RcloneInstanceID: "rcd"})
			require.NoError(t, err)
			duplicate, err := ex.HandleCommand(ctx, "start", cmd)
			require.NoError(t, err)
			require.True(t, duplicate)
			waitAttemptState(t, state, cmd.AttemptId, expected)
			rc.mu.Lock()
			started := rc.starts
			rc.mu.Unlock()
			if name == "timely" {
				require.Equal(t, 1, started)
			} else {
				require.Zero(t, started)
			}
		})
	}
}

type deferredCopyJob struct {
	missingCopyJob
	available    bool
	discoveryErr error
	activeGroup  string
	finished     bool
	stopErr      error
	stopped      []string
}

func (r *deferredCopyJob) UniqueJobByGroup(_ context.Context, group string) (*rcloneclient.JobStatus, error) {
	if r.discoveryErr != nil {
		return nil, r.discoveryErr
	}
	if !r.available {
		return nil, rcloneclient.ErrJobGroupNotFound
	}
	return &rcloneclient.JobStatus{ID: 42, ExecuteID: "rcd", Group: group}, nil
}

func (r *deferredCopyJob) JobStatus(ctx context.Context, jobID int64) (*rcloneclient.JobStatus, error) {
	if r.activeGroup == "" {
		return r.missingCopyJob.JobStatus(ctx, jobID)
	}
	return &rcloneclient.JobStatus{ID: jobID, ExecuteID: r.generation, Group: r.activeGroup, Finished: r.finished}, nil
}

func (r *deferredCopyJob) StopGroup(_ context.Context, group string) error {
	r.stopped = append(r.stopped, group)
	return r.stopErr
}

type blockingCopyStop struct {
	deferredCopyJob
	stopping chan struct{}
}

func (r *blockingCopyStop) StopGroup(ctx context.Context, _ string) error {
	close(r.stopping)
	<-ctx.Done()
	return ctx.Err()
}

func TestShardDiscoveryContinuesWhileCopyStopWaits(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	state := openExecutorState(t)
	_, err := state.ReceiveCommand(ctx, agentstate.CommandReceipt{CommandID: "copy", Payload: []byte("copy"), PayloadHash: []byte("copy")}, nil)
	require.NoError(t, err)
	_, _, err = state.ClaimCopyStep(ctx, "copy", "copy-group", "rcd")
	require.NoError(t, err)
	started, err := state.BeginCopyStepSubmission(ctx, "copy-group", "rcd", "")
	require.NoError(t, err)
	require.True(t, started)
	require.NoError(t, state.ParkCopyStep(ctx, "copy-group"))

	rc := &blockingCopyStop{deferredCopyJob: deferredCopyJob{
		missingCopyJob: missingCopyJob{fakeRclone: &fakeRclone{}, generation: "rcd"},
		available:      true, activeGroup: "copy-group",
	}, stopping: make(chan struct{})}
	ex, err := NewExecutor(ctx, state, rc, ExecutorConfig{
		WorkerID: "w", AgentEpoch: "boot", NodeUID: "node", RcloneInstanceID: "rcd",
		IndependentRCD: true, PollInterval: 5 * time.Millisecond,
	})
	require.NoError(t, err)
	select {
	case <-rc.stopping:
	case <-time.After(3 * time.Second):
		t.Fatal("copy reconciliation did not call StopGroup")
	}
	cmd := startCommand()
	cmd.RcloneExecution = &agentv1.RcloneExecution{
		StateStoreId: ex.cfg.StateStoreID, NodeUid: "node", ExecuteId: "rcd", Group: cmd.GetAttemptId(),
	}
	// Persist a start with an unknown submission outcome, as after restart.
	payload, err := proto.Marshal(cmd)
	require.NoError(t, err)
	_, err = state.ReceiveCommand(ctx, agentstate.CommandReceipt{CommandID: "start", Payload: payload, PayloadHash: []byte("start")},
		&agentstate.Attempt{AttemptID: cmd.GetAttemptId(), CommandID: "start", WorkerID: "w",
			AssignmentVersion: cmd.GetAssignmentVersion(), SchedulerEpoch: cmd.GetSchedulerEpoch(), RcloneInstanceID: "rcd"})
	require.NoError(t, err)
	require.True(t, ex.beginSubmission("start", cmd, "copy"))
	ex.discoverJob("start", cmd, cmd.GetAttemptId())
	require.Eventually(t, func() bool {
		attempt, err := state.GetAttempt(ctx, cmd.GetAttemptId())
		return err == nil && attempt.RcloneJobID != nil && *attempt.RcloneJobID == 42
	}, 3*time.Second, 10*time.Millisecond)
}

func TestCopyIntentWithoutJobIDRequiresGenerationFence(t *testing.T) {
	ctx := t.Context()
	state := openExecutorState(t)
	_, err := state.ReceiveCommand(ctx, agentstate.CommandReceipt{CommandID: "copy", PayloadHash: []byte("hash"), Payload: []byte("command")}, nil)
	require.NoError(t, err)
	_, _, err = state.ClaimCopyStep(ctx, "copy", "group", "old")
	require.NoError(t, err)
	step := agentstate.CopyStep{Group: "group", Generation: "old"}
	rc := &deferredCopyJob{missingCopyJob: missingCopyJob{generation: "rcd"}}
	ex := &Executor{ctx: ctx, store: state, rclone: rc, cfg: ExecutorConfig{RcloneInstanceID: "rcd"}}
	for _, discoveryErr := range []error{rcloneclient.ErrDiscoveryPending, rcloneclient.ErrJobGroupAmbiguous} {
		rc.discoveryErr = discoveryErr
		result, err := ex.observeCopyStep(&step)
		require.ErrorIs(t, err, discoveryErr)
		require.Nil(t, result)
	}
	rc.discoveryErr = nil
	rc.generation = "unverified"
	result, err := ex.observeCopyStep(&step)
	require.ErrorIs(t, err, rcloneclient.ErrJobGroupNotFound)
	require.Nil(t, result)

	rc.generation = "rcd"
	result, err = ex.observeCopyStep(&step)
	require.ErrorIs(t, err, rcloneclient.ErrJobGroupNotFound)
	require.Nil(t, result)
	// This job can register immediately after the first scan misses.
	rc.available = true
	rc.jobIDs = []int64{42}
	result, err = ex.observeCopyStep(&step)
	require.Nil(t, result)
	require.ErrorIs(t, err, rcloneclient.ErrJobNotFound)
	require.EqualValues(t, 42, step.JobID)
	require.Equal(t, "rcd", step.Generation)
	recovered, err := state.UnfinishedCopyStep(ctx, "copy")
	require.NoError(t, err)
	require.EqualValues(t, 42, recovered.JobID)

	step = agentstate.CopyStep{Group: "group", Generation: "old", GenerationBound: true}
	result, err = ex.observeCopyStep(&step)
	require.NoError(t, err)
	require.True(t, result.Finished)
	require.False(t, result.Success)
	require.Contains(t, result.Error, "verify destination")
	require.Zero(t, step.JobID)
	rc.available = false
	sameGeneration := agentstate.CopyStep{Group: "group", Generation: "rcd", GenerationBound: true}
	result, err = ex.observeCopyStep(&sameGeneration)
	require.ErrorIs(t, err, rcloneclient.ErrJobGroupNotFound)
	require.Nil(t, result)
}

func TestCopyRecheckResumesAfterAgentRestart(t *testing.T) {
	ctx := t.Context()
	db := filepath.Join(t.TempDir(), "agent.db")
	state, err := agentstate.Open(db)
	require.NoError(t, err)
	rc := &deferredCopyJob{}
	// Drive the single background worker explicitly, without real-time sleeps.
	ex := &Executor{ctx: ctx, store: state, rclone: rc, cfg: ExecutorConfig{RcloneInstanceID: "rcd"}}
	rc.generation = "rcd"
	root := t.TempDir()
	cmd := startCommand()
	cmd.RcloneExecution = &agentv1.RcloneExecution{StateStoreId: "ledger", NodeUid: "node", ExecuteId: "rcd", Group: cmd.AttemptId}
	payload, err := proto.Marshal(cmd)
	require.NoError(t, err)
	_, err = state.ReceiveCommand(ctx, agentstate.CommandReceipt{CommandID: "start", PayloadHash: []byte("hash"), Payload: payload},
		&agentstate.Attempt{AttemptID: cmd.AttemptId, CommandID: "start", WorkerID: "w", AssignmentVersion: cmd.AssignmentVersion, SchedulerEpoch: cmd.SchedulerEpoch, RcloneInstanceID: "rcd"})
	require.NoError(t, err)
	_, fresh, err := state.ClaimCopyStep(ctx, "start", "group", "rcd")
	require.NoError(t, err)
	require.True(t, fresh)
	started, err := state.BeginCopyStepSubmission(ctx, "group", "rcd", "")
	require.NoError(t, err)
	require.True(t, started)
	ex.cfg.IndependentRCD, ex.cfg.WorkerID, ex.cfg.AgentEpoch, ex.cfg.WorkerDir = true, "w", "boot", root
	ex.finishUnsubmitted("start", cmd, agentcontract.AgentAttemptReceived, "prepare", &agentv1.ErrorDetail{})
	reports, err := state.PendingOutcomes(ctx)
	require.NoError(t, err)
	require.Empty(t, reports)
	require.NoError(t, state.Close())

	state, err = agentstate.Open(db)
	require.NoError(t, err)
	defer state.Close()
	ex.store, ex.cfg.AgentEpoch, rc.available = state, "boot-2", true
	claimed, err := state.ClaimCommandExecution(ctx, "start")
	require.NoError(t, err)
	require.False(t, claimed)
	require.NoError(t, ex.recheckCopy(rc, time.Now()))
	require.NoError(t, ex.completeDeferredUnsubmitted())
	reports, err = state.PendingOutcomes(ctx)
	require.NoError(t, err)
	require.Len(t, reports, 1)
	report := new(agentv1.AttemptSnapshot)
	require.NoError(t, proto.Unmarshal(reports[0], report))
	require.True(t, report.NotSubmitted)
	require.Zero(t, rc.submissions)
	require.NoError(t, state.ConfirmOutcomes(ctx, []string{report.OutcomeId}))
	require.NoError(t, state.ConfirmOutcomes(ctx, []string{report.OutcomeId}))
	events, err := state.ListEventsAfter(ctx, "boot-2", 0, 16)
	require.NoError(t, err)
	for _, event := range events {
		require.NotEqual(t, "outcome_receipt_delivered", event.EventType)
	}
}

func TestCopySubmissionGapAfterRestart(t *testing.T) {
	t.Run("late registration", func(t *testing.T) { testCopySubmissionGap(t, true) })
	t.Run("never submitted", func(t *testing.T) { testCopySubmissionGap(t, false) })
}

func testCopySubmissionGap(t *testing.T, eventuallyVisible bool) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "agent.db")
	state, err := agentstate.Open(path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = state.Close() })
	cmd := startCommand()
	cmd.RcloneExecution = &agentv1.RcloneExecution{StateStoreId: "ledger", NodeUid: "node", ExecuteId: "rcd", Group: cmd.AttemptId}
	payload, err := proto.Marshal(cmd)
	require.NoError(t, err)
	_, err = state.ReceiveCommand(ctx, agentstate.CommandReceipt{CommandID: "start", PayloadHash: []byte("hash"), Payload: payload},
		&agentstate.Attempt{AttemptID: cmd.AttemptId, CommandID: "start", WorkerID: "w", AssignmentVersion: cmd.AssignmentVersion, SchedulerEpoch: cmd.SchedulerEpoch, RcloneInstanceID: "rcd"})
	require.NoError(t, err)
	group := copyStepGroup("start", "src", "file", "dst", "file")
	_, _, err = state.ClaimCopyStep(ctx, "start", group, "rcd")
	require.NoError(t, err)
	begun, err := state.BeginCopyStepSubmission(ctx, group, "rcd", "")
	require.NoError(t, err)
	require.True(t, begun)
	require.NoError(t, state.Close())

	state, err = agentstate.Open(path)
	require.NoError(t, err)
	rc := &deferredCopyJob{missingCopyJob: missingCopyJob{generation: "rcd"}}
	ex := &Executor{ctx: ctx, store: state, rclone: rc, cfg: ExecutorConfig{IndependentRCD: true, WorkerID: "w", AgentEpoch: "boot", RcloneInstanceID: "rcd", StateStoreID: "ledger", NodeUID: "node", WorkerDir: t.TempDir()}}
	commandCtx, cancel := context.WithTimeout(context.WithValue(ctx, copyCommandKey{}, "start"), 5*time.Second)
	defer cancel()
	err = ex.copyFile(commandCtx, "src", "file", "dst", "file")
	require.ErrorIs(t, err, errCopyRecheck)
	require.NoError(t, commandCtx.Err(), "copyfile should stop waiting before its deadline")
	ex.failAttempt("start", cmd, "stage_manifest", agentv1.ErrorCode_ERROR_CODE_RCLONE_UNAVAILABLE, err)
	attempt, err := state.GetAttempt(ctx, cmd.AttemptId)
	require.NoError(t, err)
	require.Equal(t, agentcontract.AgentAttemptReceived, attempt.State, "main job is still known to be unsubmitted")
	pending, err := state.PendingOutcomes(ctx)
	require.NoError(t, err)
	require.Empty(t, pending, "staging can still be writing")
	snapshot, err := ex.Snapshot(ctx)
	require.NoError(t, err)
	require.Len(t, snapshot.Attempts, 1)
	require.Equal(t, agentv1.JobState_JOB_STATE_UNKNOWN, snapshot.Attempts[0].State)
	require.True(t, proto.Equal(cmd.RcloneExecution, snapshot.Attempts[0].RcloneExecution))
	require.Contains(t, snapshot.Attempts[0].GetLastError().GetTechnicalMessage(), group)
	events, err := state.ListEventsAfter(ctx, "boot", 0, 10)
	require.NoError(t, err)
	require.Empty(t, events)
	now := time.Now()
	ex.copySubmissions.Store(group, struct{}{})
	require.NoError(t, ex.recheckCopy(rc, now))
	require.Empty(t, ex.copyMissingSince)
	ex.copySubmissions.Delete(group)
	now = now.Add(copyMissingGrace)
	require.NoError(t, ex.recheckCopy(rc, now))
	require.NoError(t, ex.recheckCopy(rc, now.Add(copyMissingGrace/2)))
	require.NoError(t, ex.completeDeferredUnsubmitted())
	pending, err = state.PendingOutcomes(ctx)
	require.NoError(t, err)
	require.Empty(t, pending)
	rc.available = eventuallyVisible
	require.NoError(t, ex.recheckCopy(rc, now.Add(copyMissingGrace)))
	require.Empty(t, ex.copyMissingSince)
	step, _, err := state.ClaimCopyStep(ctx, "start", group, "rcd")
	require.NoError(t, err)
	require.True(t, step.Finished)
	if eventuallyVisible {
		require.EqualValues(t, 42, step.JobID)
	} else {
		require.Zero(t, step.JobID)
		require.Contains(t, step.Failure, "group remained absent")
	}
	require.NoError(t, ex.completeDeferredUnsubmitted())
	pending, err = state.PendingOutcomes(ctx)
	require.NoError(t, err)
	require.Len(t, pending, 1)
	var report agentv1.AttemptSnapshot
	require.NoError(t, proto.Unmarshal(pending[0], &report))
	require.True(t, report.GetNotSubmitted())
	require.Zero(t, rc.submissions)
}

func TestCopyClaimBeforeSendCanSettleAfterRestart(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.db")
	state, err := agentstate.Open(path)
	require.NoError(t, err)
	cmd := startCommand()
	cmd.RcloneExecution = &agentv1.RcloneExecution{StateStoreId: "ledger", NodeUid: "node", ExecuteId: "rcd", Group: cmd.AttemptId}
	payload, err := proto.Marshal(cmd)
	require.NoError(t, err)
	_, err = state.ReceiveCommand(ctx, agentstate.CommandReceipt{CommandID: "copy", PayloadHash: []byte("copy"), Payload: payload},
		&agentstate.Attempt{AttemptID: cmd.AttemptId, CommandID: "copy", WorkerID: "w", AssignmentVersion: cmd.AssignmentVersion, SchedulerEpoch: cmd.SchedulerEpoch, RcloneInstanceID: "rcd"})
	require.NoError(t, err)
	step, fresh, err := state.ClaimCopyStep(ctx, "copy", "group", "rcd")
	require.NoError(t, err)
	require.True(t, fresh && step.Unsubmitted)
	require.NoError(t, state.ParkCopyStep(ctx, step.Group))
	require.NoError(t, state.Close())
	state, err = agentstate.Open(path)
	require.NoError(t, err)
	t.Cleanup(func() { state.Close() })
	rc := &deferredCopyJob{missingCopyJob: missingCopyJob{generation: "rcd"}, discoveryErr: errors.New("no RC call needed")}
	ex := &Executor{ctx: ctx, store: state, rclone: rc, cfg: ExecutorConfig{IndependentRCD: true, AgentEpoch: "restarted", RcloneInstanceID: "rcd"}}
	ex.finishUnsubmitted("copy", cmd, agentcontract.AgentAttemptReceived, "command_deadline", &agentv1.ErrorDetail{})
	reports, err := state.PendingOutcomes(ctx)
	require.NoError(t, err)
	require.Empty(t, reports)
	require.NoError(t, ex.recheckCopy(rc, time.Now()))
	require.NoError(t, ex.completeDeferredUnsubmitted())
	reports, err = state.PendingOutcomes(ctx)
	require.NoError(t, err)
	require.Len(t, reports, 1)
	var report agentv1.AttemptSnapshot
	require.NoError(t, proto.Unmarshal(reports[0], &report))
	require.True(t, report.NotSubmitted)
	step, fresh, err = state.ClaimCopyStep(ctx, "copy", "group", "rcd")
	require.NoError(t, err)
	require.False(t, fresh)
	require.True(t, step.Finished)
	require.Contains(t, step.Failure, "never submitted")
	allowed, err := state.BeginCopyStepSubmission(ctx, step.Group, "rcd", "")
	require.NoError(t, err)
	require.False(t, allowed)
	require.Zero(t, rc.submissions)
}

func TestUnsubmittedCopyStepResumesAfterRestart(t *testing.T) {
	for _, scenario := range []string{"resume", "manifest-canceled", "shard-canceled", "parked"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "state.db")
			state, err := agentstate.Open(path)
			require.NoError(t, err)
			t.Cleanup(func() { _ = state.Close() })
			const command, operation = "copy", "manifest"
			_, err = state.ReceiveCommand(ctx, agentstate.CommandReceipt{CommandID: command, PayloadHash: []byte("copy"), Payload: []byte("command")},
				&agentstate.Attempt{AttemptID: "attempt", CommandID: command, WorkerID: "w", AssignmentVersion: 1, SchedulerEpoch: 1, RcloneInstanceID: "old"})
			require.NoError(t, err)
			group := copyStepGroup(command, "src", "file", "dst", "file")
			step, fresh, err := state.ClaimCopyStep(ctx, command, group, "old")
			require.NoError(t, err)
			require.True(t, fresh && step.Unsubmitted)
			switch scenario {
			case "manifest-canceled":
				_, err = state.ReceiveCommand(ctx, agentstate.CommandReceipt{CommandID: "cancel", PayloadHash: []byte("cancel"),
					Payload: []byte("cancel"), ManifestCancelJobID: operation}, nil)
				require.NoError(t, err)
			case "shard-canceled":
				_, err = state.ReceiveCommand(ctx, agentstate.CommandReceipt{CommandID: "stop", PayloadHash: []byte("stop"), Payload: []byte("stop"),
					Stop: &agentstate.StopIntent{AttemptID: "attempt", AssignmentVersion: 1, SchedulerEpoch: 1}}, nil)
				require.NoError(t, err)
			case "parked":
				require.NoError(t, state.ParkCopyStep(ctx, group))
			}
			require.NoError(t, state.Close())
			state, err = agentstate.Open(path)
			require.NoError(t, err)
			rc := &finishedCopyJob{missingCopyJob: missingCopyJob{generation: "new"}, group: group}
			ex := &Executor{ctx: ctx, store: state, rclone: rc, cfg: ExecutorConfig{IndependentRCD: true, RcloneInstanceID: "new"}}
			// Use a live context to exercise the durable fence even if an
			// in-memory cancel has yet to reach the executing goroutine.
			commandCtx := context.WithValue(context.WithValue(ctx, copyCommandKey{}, command), copyOperationKey{}, operation)
			copy := func() error { return ex.copyFile(commandCtx, "src", "file", "dst", "file") }
			if scenario == "resume" {
				require.NoError(t, copy())
				require.NoError(t, copy())
				require.Equal(t, 1, rc.submissions)
				step, _, err := state.ClaimCopyStep(ctx, command, group, "new")
				require.NoError(t, err)
				require.Equal(t, "new", step.Generation)
				require.True(t, step.Finished && step.GenerationBound && !step.Unsubmitted)
			} else {
				require.Error(t, copy())
				require.Zero(t, rc.submissions)
			}
		})
	}
}

type finishedCopyJob struct {
	missingCopyJob
	group string
}

func (r *finishedCopyJob) JobStatus(_ context.Context, jobID int64) (*rcloneclient.JobStatus, error) {
	return &rcloneclient.JobStatus{ExecuteID: r.generation, ID: jobID, Group: r.group, Finished: true, Success: true}, nil
}

func TestCopyStepSettlesRejectionAndConfirmedMissingJob(t *testing.T) {
	for _, rejection := range []bool{true, false} {
		state := openExecutorState(t)
		rc := &missingCopyJob{fakeRclone: &fakeRclone{}, generation: "rcd"}
		if rejection {
			rc.startErr = &rcloneclient.HTTPError{StatusCode: 401, Path: "operations/copyfile"}
		}
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		ex, err := NewExecutor(ctx, state, rc, ExecutorConfig{WorkerID: "w", AgentEpoch: "boot", NodeUID: "node", IndependentRCD: true, RcloneInstanceID: "rcd"})
		if err != nil {
			t.Fatal(err)
		}
		_, err = state.ReceiveCommand(ctx, agentstate.CommandReceipt{CommandID: "copy", PayloadHash: []byte("hash"), Payload: []byte("payload")}, nil)
		if err != nil {
			t.Fatal(err)
		}
		commandCtx := context.WithValue(ctx, copyCommandKey{}, "copy")
		for range 2 {
			if err := ex.copyFile(commandCtx, "a", "file", "b", "file"); err == nil || ctx.Err() != nil {
				t.Fatalf("step err=%v context=%v", err, ctx.Err())
			}
		}
		if rc.submissions != 1 {
			t.Fatalf("submitted %d jobs", rc.submissions)
		}
		rc.generation = "replacement"
		job, err := ex.observeCopyStep(&agentstate.CopyStep{Generation: "rcd", Group: "group", JobID: 42})
		if job != nil || !errors.Is(err, rcloneclient.ErrJobNotFound) {
			t.Fatalf("published loss on replacement daemon: job=%v err=%v", job, err)
		}
	}
}

func (r rejectedStart) AsyncCopy(context.Context, string, string, string, string, rcloneclient.JobConfig) (int64, error) {
	return 0, &rcloneclient.HTTPError{Path: "sync/copy", StatusCode: 400, Body: "invalid filter"}
}

func TestIndependentRCDRejectedStartAndStopFence(t *testing.T) {
	state := openExecutorState(t)
	ex, err := NewExecutor(t.Context(), state, rejectedStart{&fakeRclone{}}, ExecutorConfig{WorkerID: "w", AgentEpoch: "boot", NodeUID: "node", IndependentRCD: true, RcloneInstanceID: "rcd", PollInterval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	cmd := startCommand()
	cmd.SchedulerEpoch = 2
	cmd.RcloneExecution = &agentv1.RcloneExecution{NodeUid: "node", ExecuteId: "rcd", StateStoreId: ex.cfg.StateStoreID, Group: cmd.AttemptId}
	if _, err := ex.HandleCommand(t.Context(), "start", cmd); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, cmd.AttemptId, agentcontract.AgentAttemptFailed)
	reports, err := state.PendingOutcomes(t.Context())
	var result agentv1.AttemptSnapshot
	if err != nil || len(reports) != 1 || proto.Unmarshal(reports[0], &result) != nil || !result.NotSubmitted || result.RcloneExecution.JobId != 0 {
		t.Fatalf("reports=%d result=%v err=%v", len(reports), &result, err)
	}
	stop := &agentv1.Command{Action: &agentv1.Command_StopJob{StopJob: &agentv1.StopJob{}}, AttemptId: cmd.AttemptId, AssignmentVersion: cmd.AssignmentVersion, SchedulerEpoch: 1, Deadline: timestamppb.New(time.Now().Add(-time.Hour))}
	if _, err := ex.HandleCommand(t.Context(), "stale-stop", stop); !errors.Is(err, agentstate.ErrStaleSchedulerEpoch) {
		t.Fatalf("stale stop err=%v", err)
	}
}

func TestIndependentRCDRecoverReceivedAfterReplacement(t *testing.T) {
	for _, prepare := range []bool{false, true} {
		state := openExecutorState(t)
		ctx := t.Context()
		rc := &missingCopyJob{fakeRclone: &fakeRclone{}, generation: "replacement"}
		ex, err := NewExecutor(ctx, state, rc, ExecutorConfig{WorkerID: "worker", AgentEpoch: "boot2", NodeUID: "node", IndependentRCD: true, RcloneInstanceID: rc.generation, PollInterval: time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		cmd := startCommand()
		if !prepare {
			cmd.Action = &agentv1.Command_StartSize{StartSize: &agentv1.StartSize{}}
		}
		cmd.RcloneExecution = &agentv1.RcloneExecution{StateStoreId: ex.cfg.StateStoreID, NodeUid: "node", ExecuteId: "previous", Group: cmd.AttemptId}
		payload, err := proto.Marshal(cmd)
		if err != nil {
			t.Fatal(err)
		}
		_, err = state.ReceiveCommand(ctx, agentstate.CommandReceipt{CommandID: "start", Payload: payload, PayloadHash: []byte("hash")}, &agentstate.Attempt{AttemptID: cmd.AttemptId, CommandID: "start", WorkerID: "worker", AssignmentVersion: cmd.AssignmentVersion, SchedulerEpoch: cmd.SchedulerEpoch, RcloneInstanceID: "previous"})
		if err != nil {
			t.Fatal(err)
		}
		if prepare {
			step, _, err := state.ClaimCopyStep(ctx, "start", "staging", "previous")
			if err != nil {
				t.Fatal(err)
			}
			begun, err := state.BeginCopyStepSubmission(ctx, step.Group, "previous", "")
			require.NoError(t, err)
			require.True(t, begun)
			step.JobID = 42
			if err := state.CheckpointCopyStep(ctx, step); err != nil {
				t.Fatal(err)
			}
		}
		if err := ex.Recover(ctx); err != nil {
			t.Fatal(err)
		}
		waitAttemptState(t, state, cmd.AttemptId, agentcontract.AgentAttemptFailed)
		reports, err := state.PendingOutcomes(ctx)
		var report agentv1.AttemptSnapshot
		if err != nil || len(reports) != 1 || proto.Unmarshal(reports[0], &report) != nil || !report.NotSubmitted || !proto.Equal(report.RcloneExecution, cmd.RcloneExecution) {
			t.Fatalf("wrong recovery proof: %v reports=%d err=%v", &report, len(reports), err)
		}
		if prepare {
			step, fresh, err := state.ClaimCopyStep(ctx, "start", "staging", "replacement")
			if err != nil || fresh || !step.Finished || !strings.Contains(step.Failure, "verify destination") || step.Generation != "previous" {
				t.Fatalf("staging=%+v fresh=%v err=%v", step, fresh, err)
			}
		}
		if rc.starts != 0 || rc.submissions != 0 {
			t.Fatal("replayed a write after generation change")
		}
	}
}

func TestIndependentRCDRecoversLateStartAcrossRCDReplacement(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	state := openExecutorState(t)
	cmd := startCommand()
	rc := lostStartReply{&fakeRclone{group: cmd.AttemptId, groupErr: rcloneclient.ErrJobGroupNotFound, success: true}}
	ex, err := NewExecutor(ctx, state, rc, ExecutorConfig{WorkerID: "worker", AgentEpoch: "boot", NodeUID: "node", IndependentRCD: true, RcloneInstanceID: "rcd", PollInterval: 5 * time.Millisecond})
	require.NoError(t, err)
	cmd.RcloneExecution = &agentv1.RcloneExecution{StateStoreId: ex.cfg.StateStoreID, NodeUid: "node", ExecuteId: "old", Group: cmd.AttemptId}
	payload, err := proto.Marshal(cmd)
	require.NoError(t, err)
	_, err = state.ReceiveCommand(ctx, agentstate.CommandReceipt{CommandID: "start", Payload: payload, PayloadHash: []byte("hash")},
		&agentstate.Attempt{AttemptID: cmd.AttemptId, CommandID: "start", WorkerID: "worker", AssignmentVersion: cmd.AssignmentVersion, SchedulerEpoch: cmd.SchedulerEpoch, RcloneInstanceID: "old"})
	require.NoError(t, err)
	require.NoError(t, state.BeginExecution(ctx, agentstate.ExecutionIntent{AttemptID: cmd.AttemptId, CommandID: "start", AssignmentVersion: cmd.AssignmentVersion, SchedulerEpoch: cmd.SchedulerEpoch, RcloneInstanceID: "old", RcloneGroup: cmd.AttemptId}))

	require.NoError(t, ex.Recover(ctx))
	waitAttemptState(t, state, cmd.AttemptId, agentcontract.AgentAttemptUnknown)
	events, err := state.ListEventsAfter(ctx, "boot", 0, 10)
	require.NoError(t, err)
	require.Empty(t, events, "a group miss before ServerHello should only update the local checkpoint")

	connection := "live"
	ex.connectionID.Store(&connection)
	outbound := make(chan *agentv1.Envelope, 1)
	client := &Client{executor: ex, cfg: ClientConfig{WorkerID: "worker", AgentEpoch: "boot", RcloneInstanceID: "rcd"}}
	require.NoError(t, client.enqueueSnapshot(ctx, outbound))
	attempts := (<-outbound).GetSnapshot().GetAttempts()
	require.Len(t, attempts, 1)
	item := attempts[0]
	require.Equal(t, cmd.AttemptId, item.AttemptId)
	require.Equal(t, cmd.AssignmentVersion, item.AssignmentVersion)
	require.Equal(t, cmd.SchedulerEpoch, item.SchedulerEpoch)
	require.Equal(t, agentv1.JobState_JOB_STATE_UNKNOWN, item.State)
	require.Equal(t, "rclone_group_missing", item.GetLastError().GetStage())
	require.Equal(t, "rcd", item.GetRcloneExecution().GetExecuteId())
	require.Empty(t, item.OutcomeId)
	reports, err := state.PendingOutcomes(ctx)
	require.NoError(t, err)
	require.Empty(t, reports)

	rc.mu.Lock()
	rc.groupErr = nil
	rc.finished = true
	rc.mu.Unlock()
	waitAttemptState(t, state, cmd.AttemptId, agentcontract.AgentAttemptSucceeded)
	reports, err = state.PendingOutcomes(ctx)
	require.NoError(t, err)
	require.Len(t, reports, 1)
	var report agentv1.AttemptSnapshot
	require.NoError(t, proto.Unmarshal(reports[0], &report))
	require.Equal(t, "rcd", report.GetRcloneExecution().GetExecuteId())
	require.Equal(t, "old", report.GetRcloneExecution().GetAssignedExecuteId())
	rc.mu.Lock()
	starts := rc.starts
	rc.mu.Unlock()
	require.Zero(t, starts)
}

func TestIndependentRCDReportsLostResultAcrossHandshake(t *testing.T) {
	ctx := t.Context()
	state := openExecutorState(t)
	ex, err := NewExecutor(ctx, state, &fakeRclone{}, ExecutorConfig{WorkerID: "worker", AgentEpoch: "boot", NodeUID: "node", IndependentRCD: true, RcloneInstanceID: "new", PollInterval: time.Millisecond})
	require.NoError(t, err)
	cmd := startCommand()
	cmd.RcloneExecution = &agentv1.RcloneExecution{StateStoreId: ex.cfg.StateStoreID, NodeUid: "node", ExecuteId: "old", Group: cmd.AttemptId}
	payload, err := proto.Marshal(cmd)
	require.NoError(t, err)
	_, err = state.ReceiveCommand(ctx, agentstate.CommandReceipt{CommandID: "start", Payload: payload, PayloadHash: []byte("hash")},
		&agentstate.Attempt{AttemptID: cmd.AttemptId, CommandID: "start", WorkerID: "worker", AssignmentVersion: cmd.AssignmentVersion,
			SchedulerEpoch: cmd.SchedulerEpoch, RcloneInstanceID: "old"})
	require.NoError(t, err)
	require.NoError(t, state.BeginExecution(ctx, agentstate.ExecutionIntent{AttemptID: cmd.AttemptId, CommandID: "start", AssignmentVersion: cmd.AssignmentVersion,
		SchedulerEpoch: cmd.SchedulerEpoch, RcloneInstanceID: "old", RcloneGroup: cmd.AttemptId}))
	const jobID int64 = 42
	require.NoError(t, state.MarkRunning(ctx, cmd.AttemptId, "old", jobID, time.Now()))
	require.NoError(t, ex.Recover(ctx))
	waitAttemptState(t, state, cmd.AttemptId, agentcontract.AgentAttemptFailed)
	reports, err := state.PendingOutcomes(ctx)
	require.NoError(t, err)
	require.Len(t, reports, 1)
	var item agentv1.AttemptSnapshot
	require.NoError(t, proto.Unmarshal(reports[0], &item))
	require.Equal(t, agentv1.JobState_JOB_STATE_FAILED, item.GetState())
	require.Equal(t, "old", item.GetRcloneExecution().GetExecuteId())
	require.Equal(t, jobID, item.GetRcloneExecution().GetJobId())
	require.NotEmpty(t, item.GetOutcomeId())
	require.Equal(t, "result_lost", item.GetLastError().GetStage())
}

func TestOutcomeBatchUsesWireLimit(t *testing.T) {
	c := &Client{cfg: ClientConfig{WorkerID: "w", AgentEpoch: "boot", RcloneInstanceID: "rcd"}}
	queue := make(chan *agentv1.Envelope, 4)
	var reports [][]byte
	for _, id := range []string{"first", "second", "large", "last"} {
		n := 180
		if id == "large" {
			n = 1200
		}
		item := &agentv1.AttemptSnapshot{AttemptId: id, OutcomeId: id, LastError: &agentv1.ErrorDetail{TechnicalMessage: strings.Repeat("e", n)}, SizeOutput: []byte("size")}
		b, err := proto.Marshal(item)
		if err != nil {
			t.Fatal(err)
		}
		reports = append(reports, b)
	}
	const limit = 390
	if err := c.sendOutcomes(t.Context(), queue, reports, limit); err != nil {
		t.Fatal(err)
	}
	close(queue)
	var seen []string
	for env := range queue {
		if proto.Size(&agentv1.ConnectRequest{Envelope: env}) > limit {
			t.Fatal("oversized envelope")
		}
		for _, item := range env.GetSnapshot().Attempts {
			seen = append(seen, item.OutcomeId)
			if string(item.SizeOutput) != "size" {
				t.Fatal("lost size result")
			}
		}
	}
	if strings.Join(seen, ",") != "first,second,large,last" {
		t.Fatalf("delivered %v", seen)
	}
}

func (r lostStartReply) AsyncCopy(ctx context.Context, a, b, c, group string, cfg rcloneclient.JobConfig) (int64, error) {
	_, _ = r.fakeRclone.AsyncCopy(ctx, a, b, c, group, cfg)
	return 0, errors.New("response lost after submission")
}
func (r lostStartReply) UniqueJobByGroup(ctx context.Context, group string) (*rcloneclient.JobStatus, error) {
	job, err := r.fakeRclone.UniqueJobByGroup(ctx, group)
	if err == nil {
		job.ExecuteID = "rcd"
	}
	return job, err
}
func (r lostStartReply) JobStatus(ctx context.Context, id int64) (*rcloneclient.JobStatus, error) {
	job, err := r.fakeRclone.JobStatus(ctx, id)
	if err == nil {
		job.ExecuteID = "rcd"
	}
	return job, err
}
func TestIndependentRCDLostStartReplyAndExpiredRedelivery(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rc := lostStartReply{&fakeRclone{success: true, groupErr: errors.New("temporarily unavailable")}}
	ex, err := NewExecutor(ctx, state, rc, ExecutorConfig{WorkerID: "worker", AgentEpoch: "boot", NodeUID: "node", IndependentRCD: true, RcloneInstanceID: "rcd", PollInterval: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	cmd := startCommand()
	cmd.Deadline = timestamppb.New(time.Now().Add(time.Hour))
	cmd.RcloneExecution = &agentv1.RcloneExecution{NodeUid: "node", ExecuteId: "rcd", StateStoreId: ex.cfg.StateStoreID, Group: cmd.AttemptId}
	if _, err = ex.HandleCommand(ctx, "start", cmd); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, cmd.AttemptId, agentcontract.AgentAttemptUnknown)
	ex.SetServerTime(time.Now().Add(2*time.Hour), time.Now())
	if dup, err := ex.HandleCommand(ctx, "start", cmd); !dup || err != nil {
		t.Fatalf("expired duplicate=%v err=%v", dup, err)
	}
	rc.mu.Lock()
	rc.finished = true
	rc.groupErr = nil
	rc.mu.Unlock()
	waitAttemptState(t, state, cmd.AttemptId, agentcontract.AgentAttemptSucceeded)
	waitCommandCompleted(t, state, "start")
	reports, err := state.PendingOutcomes(ctx)
	if err != nil || len(reports) != 1 {
		t.Fatalf("reports=%d err=%v", len(reports), err)
	}
	var result agentv1.AttemptSnapshot
	if err := proto.Unmarshal(reports[0], &result); err != nil {
		t.Fatal(err)
	}
	if result.GetOutcomeId() == "" || result.RcloneExecution.JobId != 42 || result.RcloneExecution.ExecuteId != "rcd" {
		t.Fatalf("report=%v", &result)
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if rc.starts != 1 {
		t.Fatalf("started %d jobs", rc.starts)
	}
}

func TestIndependentRCDStopBeforeStart(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rc := lostStartReply{&fakeRclone{}}
	ex, err := NewExecutor(ctx, state, rc, ExecutorConfig{WorkerID: "w", NodeUID: "node", AgentEpoch: "boot", RcloneInstanceID: "rcd", IndependentRCD: true, PollInterval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	cmd := startCommand()
	cmd.RcloneExecution = &agentv1.RcloneExecution{NodeUid: "node", ExecuteId: "rcd", StateStoreId: ex.cfg.StateStoreID, Group: cmd.AttemptId}
	stop := proto.Clone(cmd).(*agentv1.Command)
	stop.RcloneExecution = nil
	stop.Action = &agentv1.Command_StopJob{StopJob: &agentv1.StopJob{}}
	if _, err := ex.HandleCommand(ctx, "stop", stop); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.HandleCommand(ctx, "start", cmd); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, cmd.AttemptId, agentcontract.AgentAttemptCanceled)
	waitCommandCompleted(t, state, "stop")
	reports, err := state.PendingOutcomes(ctx)
	if err != nil || len(reports) != 1 {
		t.Fatalf("reports=%d err=%v", len(reports), err)
	}
	var report agentv1.AttemptSnapshot
	if err := proto.Unmarshal(reports[0], &report); err != nil || !report.NotSubmitted || report.RcloneExecution.JobId != 0 {
		t.Fatalf("report=%v err=%v", &report, err)
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if rc.starts != 0 {
		t.Fatalf("unexpected submissions=%d", rc.starts)
	}
}

func TestIndependentRCDReconnectReportsStopping(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	state := openExecutorState(t)
	rc := lostStartReply{&fakeRclone{}}
	ex, err := NewExecutor(ctx, state, rc, ExecutorConfig{WorkerID: "w", AgentEpoch: "boot", NodeUID: "node", IndependentRCD: true, RcloneInstanceID: "rcd", PollInterval: 5 * time.Millisecond})
	require.NoError(t, err)
	cmd := startCommand()
	cmd.RcloneExecution = &agentv1.RcloneExecution{StateStoreId: ex.cfg.StateStoreID, NodeUid: "node", ExecuteId: "rcd", Group: cmd.AttemptId}
	oldConn, newConn := "old", "new"
	_, err = ex.HandleCommand(ctx, "start", cmd)
	require.NoError(t, err)
	waitAttemptState(t, state, cmd.AttemptId, agentcontract.AgentAttemptRunning)
	events, err := state.ListEventsAfter(ctx, "boot", 0, 64)
	require.NoError(t, err)
	for _, row := range events {
		require.NotEqual(t, "job_started", row.EventType, "rediscovered job was reported before handshake")
	}
	ex.connectionID.Store(&oldConn)
	require.Eventually(t, func() bool {
		events, err := state.ListEventsAfter(ctx, "boot", 0, 64)
		if err != nil {
			return false
		}
		for _, row := range events {
			var event agentv1.Event
			if row.EventType == "job_started" && proto.Unmarshal(row.Payload, &event) == nil && event.GetJobEvent().GetConnectionId() == oldConn {
				return true
			}
		}
		return false
	}, time.Second, 10*time.Millisecond)
	stop := proto.Clone(cmd).(*agentv1.Command)
	stop.RcloneExecution = nil
	stop.Action = &agentv1.Command_StopJob{StopJob: &agentv1.StopJob{}}
	_, err = ex.HandleCommand(ctx, "stop", stop)
	require.NoError(t, err)
	waitAttemptState(t, state, cmd.AttemptId, agentcontract.AgentAttemptStopping)
	ex.connectionID.Store(&newConn)
	count := func() int {
		events, err := state.ListEventsAfter(ctx, "boot", 0, 64)
		require.NoError(t, err)
		n := 0
		for _, event := range events {
			if event.EventType != "job_stopping" {
				continue
			}
			var payload agentv1.Event
			require.NoError(t, proto.Unmarshal(event.Payload, &payload))
			job := payload.GetJobEvent()
			if job.ConnectionId == newConn && job.RcloneExecution.GetExecuteId() == "rcd" && job.RcloneJobId == 42 {
				n++
			}
		}
		return n
	}
	require.Eventually(t, func() bool { return count() == 1 }, time.Second, 10*time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, 1, count())
}

func TestIndependentRCDRetriesTerminalCommit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	faults := faultinject.New()
	state, err := agentstate.Open(filepath.Join(t.TempDir(), "agent.db"), agentstate.WithFaultInjector(faults))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { state.Close() })
	rc := lostStartReply{&fakeRclone{success: true}}
	ex, err := NewExecutor(ctx, state, rc, ExecutorConfig{WorkerID: "worker", AgentEpoch: "boot", NodeUID: "node", IndependentRCD: true, RcloneInstanceID: "rcd", PollInterval: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	command := startCommand()
	command.RcloneExecution = &agentv1.RcloneExecution{NodeUid: "node", StateStoreId: ex.cfg.StateStoreID, ExecuteId: "rcd", Group: command.AttemptId}
	if _, err := ex.HandleCommand(ctx, "start", command); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, command.AttemptId, agentcontract.AgentAttemptRunning)
	faults.Arm(faultinject.AgentDurableEventBeforeCommit, 1, errors.New("injected SQLite write failure"))
	rc.mu.Lock()
	rc.finished = true
	rc.mu.Unlock()
	waitAttemptState(t, state, command.AttemptId, agentcontract.AgentAttemptSucceeded)
	waitCommandCompleted(t, state, "start")
	reports, err := state.PendingOutcomes(ctx)
	if err != nil || len(reports) != 1 {
		t.Fatalf("committed reports=%d err=%v", len(reports), err)
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if rc.starts != 1 {
		t.Fatalf("submissions=%d", rc.starts)
	}
}
