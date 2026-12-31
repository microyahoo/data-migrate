package agentserver

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

// wedgeConnectStream lets the handshake complete, then blocks Send. It
// reproduces the production shape where the Client stops reading and the
// control writer is stuck on HTTP/2 flow control while outbound fills.
type wedgeConnectStream struct {
	ctx         context.Context
	recv        chan *agentv1.ConnectRequest
	sendStarted chan struct{}
	sendGate    chan struct{}
	blocked     atomic.Bool
	sends       atomic.Int32
}

func (s *wedgeConnectStream) Context() context.Context     { return s.ctx }
func (s *wedgeConnectStream) SetHeader(metadata.MD) error  { return nil }
func (s *wedgeConnectStream) SendHeader(metadata.MD) error { return nil }
func (s *wedgeConnectStream) SetTrailer(metadata.MD)       {}
func (s *wedgeConnectStream) SendMsg(any) error            { return nil }
func (s *wedgeConnectStream) RecvMsg(any) error            { return nil }

func (s *wedgeConnectStream) Send(*agentv1.ConnectResponse) error {
	// Connect sends the ServerHello itself before it starts connectSendLoop,
	// the only writer after the handshake. The test flips blocked as soon as
	// the session is installed, which can race ahead of that first send:
	// wedging the ServerHello would leave the outbound queue with no drainer
	// and deadlock the fill loop below. Count sends and wedge only from the
	// second one onward, which is always connectSendLoop's.
	send := s.sends.Add(1)
	if s.blocked.Load() && send > 1 {
		select {
		case s.sendStarted <- struct{}{}:
		default:
		}
		select {
		case <-s.sendGate:
		case <-s.ctx.Done():
			return s.ctx.Err()
		}
	}
	return nil
}

func (s *wedgeConnectStream) Recv() (*agentv1.ConnectRequest, error) {
	select {
	case request := <-s.recv:
		return request, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

func TestConnectHandlerReturnsWhenSessionStopsWithBlockedSend(t *testing.T) {
	uow := &fakeUOW{}
	control, err := New(uow, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(7)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream := &wedgeConnectStream{
		ctx:         ctx,
		recv:        make(chan *agentv1.ConnectRequest, 8),
		sendStarted: make(chan struct{}, 1),
		sendGate:    make(chan struct{}),
	}
	stream.recv <- &agentv1.ConnectRequest{Envelope: &agentv1.Envelope{
		WorkerId: "worker-wedge", AgentEpoch: "agent-wedge",
		Payload: &agentv1.Envelope_WorkerHello{WorkerHello: &agentv1.WorkerHello{
			ProtocolVersion: ProtocolVersion, MinCompatibleVersion: ProtocolVersion, Region: "idc",
		}},
	}}

	done := make(chan error, 1)
	go func() { done <- control.Connect(stream) }()

	var current *session
	deadline := time.Now().Add(2 * time.Second)
	for {
		control.mu.Lock()
		current = control.sessions["worker-wedge"]
		control.mu.Unlock()
		if current != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("worker session was not installed")
		}
		time.Sleep(time.Millisecond)
	}

	// Block the writer in Send, then fill the queue it can no longer drain.
	stream.blocked.Store(true)
	current.outbound <- &agentv1.Envelope{}
	select {
	case <-stream.sendStarted:
	case <-time.After(time.Second):
		t.Fatal("control writer did not enter Send")
	}
	for index := 0; index < cap(current.outbound); index++ {
		select {
		case current.outbound <- &agentv1.Envelope{}:
		case <-time.After(time.Second):
			// The wedged writer must keep draining; a stalled queue here
			// means the wrong Send got wedged. Fail fast instead of hanging
			// the package run until the global timeout.
			t.Fatal("outbound queue stopped draining while the writer was wedged")
		}
	}

	// A durable event forces handleIncoming to enqueue an ACK. With the queue
	// full and the writer blocked, this is the write that used to pin both the
	// receive loop and the session forever.
	stream.recv <- &agentv1.ConnectRequest{Envelope: &agentv1.Envelope{
		WorkerId: "worker-wedge", AgentEpoch: "agent-wedge",
		DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_DURABLE, Sequence: 1,
		Payload: &agentv1.Envelope_Event{Event: &agentv1.Event{
			EventId: "event-wedge", EventType: "job_running",
			Body: &agentv1.Event_JobEvent{JobEvent: &agentv1.JobEvent{State: agentv1.JobState_JOB_STATE_RUNNING, Stage: "copying"}},
		}},
	}}
	deadline = time.Now().Add(time.Second)
	for {
		select {
		case err := <-done:
			t.Fatalf("Connect returned before accepting the durable event: %v", err)
		default:
		}
		uow.mu.Lock()
		accepted := len(uow.events)
		uow.mu.Unlock()
		if accepted > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("durable event was not accepted before the queue filled")
		}
		time.Sleep(time.Millisecond)
	}

	current.stop()
	// Release the blocked writer before any assertion can end the test early:
	// t.Fatal calls runtime.Goexit, so a closing statement placed after it never
	// runs and the writer goroutine stays blocked forever. In a package run that
	// leaked goroutine keeps the test binary alive until the timeout, which reads
	// as an unrelated hang rather than this test's failure.
	defer close(stream.sendGate)
	defer cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Connect handler did not return after the session stopped")
	}
}

type wedgeResultStream struct {
	ctx         context.Context
	recv        chan *agentv1.ResultStreamRequest
	sendStarted chan struct{}
}

func (s *wedgeResultStream) Context() context.Context     { return s.ctx }
func (s *wedgeResultStream) SetHeader(metadata.MD) error  { return nil }
func (s *wedgeResultStream) SendHeader(metadata.MD) error { return nil }
func (s *wedgeResultStream) SetTrailer(metadata.MD)       {}
func (s *wedgeResultStream) SendMsg(any) error            { return nil }
func (s *wedgeResultStream) RecvMsg(any) error            { return nil }

func (s *wedgeResultStream) Send(*agentv1.ResultStreamResponse) error {
	select {
	case s.sendStarted <- struct{}{}:
	default:
	}
	<-s.ctx.Done()
	return s.ctx.Err()
}

func (s *wedgeResultStream) Recv() (*agentv1.ResultStreamRequest, error) {
	select {
	case request := <-s.recv:
		return request, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

func TestResultStreamHandlerReturnsWhenSessionStopsWithBlockedSend(t *testing.T) {
	uow := &fakeUOW{}
	control, err := New(uow, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(8)
	current := &session{
		workerID: "worker-result", agentEpoch: "agent-result", connectionID: "conn-result",
		outbound: make(chan *agentv1.Envelope, 64), resultOutbound: make(chan *agentv1.Envelope, 64),
		close: make(chan struct{}),
	}
	control.mu.Lock()
	control.sessions[current.workerID] = current
	control.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream := &wedgeResultStream{
		ctx:         ctx,
		recv:        make(chan *agentv1.ResultStreamRequest, 128),
		sendStarted: make(chan struct{}, 1),
	}
	stream.recv <- &agentv1.ResultStreamRequest{Envelope: &agentv1.Envelope{
		WorkerId: current.workerID, AgentEpoch: current.agentEpoch,
		Payload: &agentv1.Envelope_WorkerHello{WorkerHello: &agentv1.WorkerHello{
			ProtocolVersion: ProtocolVersion, MinCompatibleVersion: ProtocolVersion,
		}},
	}}

	done := make(chan error, 1)
	go func() { done <- control.ResultStream(stream) }()

	select {
	case <-stream.sendStarted:
	case <-time.After(time.Second):
		t.Fatal("ResultStream writer did not enter Send")
	}

	// The writer is blocked on the serverHello. Sixty-four ACKs fill the
	// result send queue; the sixty-fifth blocks the result receive loop.
	for index := 0; index < cap(current.resultOutbound)+1; index++ {
		stream.recv <- &agentv1.ResultStreamRequest{Envelope: &agentv1.Envelope{
			WorkerId: current.workerID, AgentEpoch: current.agentEpoch,
			Payload: &agentv1.Envelope_ResultChunk{ResultChunk: &agentv1.ResultChunk{
				ResultId: "result-wedge", ChunkIndex: uint64(index), Data: []byte("x"),
				EndOfFile: true, TotalChunks: uint64(index + 1), TotalBytes: uint64(index + 1),
			}},
		}}
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		uow.mu.Lock()
		accepted := len(uow.resultChunks)
		uow.mu.Unlock()
		if accepted >= cap(current.resultOutbound)+1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("result chunks were not accepted before the queue filled")
		}
		time.Sleep(time.Millisecond)
	}

	current.stop()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("ResultStream handler did not return after the session stopped")
	}
	cancel()
}

// sendErrorConnectStream completes the handshake, then fails every Send.
type sendErrorConnectStream struct {
	ctx   context.Context
	recv  chan *agentv1.ConnectRequest
	sends atomic.Int32
	err   error
}

func (s *sendErrorConnectStream) Context() context.Context     { return s.ctx }
func (s *sendErrorConnectStream) SetHeader(metadata.MD) error  { return nil }
func (s *sendErrorConnectStream) SendHeader(metadata.MD) error { return nil }
func (s *sendErrorConnectStream) SetTrailer(metadata.MD)       {}
func (s *sendErrorConnectStream) SendMsg(any) error            { return nil }
func (s *sendErrorConnectStream) RecvMsg(any) error            { return nil }

func (s *sendErrorConnectStream) Send(*agentv1.ConnectResponse) error {
	if s.sends.Add(1) == 1 {
		return nil // ServerHello
	}
	return s.err
}

func (s *sendErrorConnectStream) Recv() (*agentv1.ConnectRequest, error) {
	select {
	case request := <-s.recv:
		return request, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

// The send loop records its error and then calls stop(), which opens the close
// and done branches of the handler's select at the same time as sendErrs. The
// handler must report the send error, not the generic "connection replaced".
//
// The handler is deliberately kept busy inside handleIncoming while Send fails.
// If it were parked in the select, the sendErrs write would wake it before
// stop() runs and the race would almost never land; with all three branches
// ready when it returns, a missing pendingSendError check loses two times out
// of three.
func TestConnectReturnsSendErrorInsteadOfAborted(t *testing.T) {
	metadata := store.NewMemory()
	if err := metadata.RegisterWorker(&model.Worker{
		ID: "worker-send-error", ConnectionState: "connected", HealthState: "healthy",
		SchedulingState: "enabled", AgentEpoch: "agent-send-error", Region: "idc",
	}); err != nil {
		t.Fatal(err)
	}
	control, err := New(&fakeUOW{}, metadata)
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(11)

	batchEntered := make(chan struct{}, 1)
	releaseBatch := make(chan struct{})
	control.OnManifestShardWritten = func(*agentv1.ManifestShardWritten) {
		select {
		case batchEntered <- struct{}{}:
		default:
		}
		<-releaseBatch
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream := &sendErrorConnectStream{
		ctx: ctx, recv: make(chan *agentv1.ConnectRequest, 8),
		err: status.Error(codes.Unavailable, "control send boom"),
	}
	stream.recv <- &agentv1.ConnectRequest{Envelope: &agentv1.Envelope{
		WorkerId: "worker-send-error", AgentEpoch: "agent-send-error",
		Payload: &agentv1.Envelope_WorkerHello{WorkerHello: &agentv1.WorkerHello{
			ProtocolVersion: ProtocolVersion, MinCompatibleVersion: ProtocolVersion, Region: "idc",
			// Skip the legacy ResultResume sends so the failure comes from
			// connectSendLoop, where the close/sendErrs race lives.
			Capabilities: []string{"result_stream"},
		}},
	}}

	done := make(chan error, 1)
	go func() { done <- control.Connect(stream) }()

	var current *session
	deadline := time.Now().Add(2 * time.Second)
	for {
		control.mu.Lock()
		current = control.sessions["worker-send-error"]
		control.mu.Unlock()
		if current != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("worker session was not installed")
		}
		time.Sleep(time.Millisecond)
	}

	// Park the handler inside a shard batch; it is not in the select when the
	// writer fails.
	stream.recv <- &agentv1.ConnectRequest{Envelope: &agentv1.Envelope{
		WorkerId: "worker-send-error", AgentEpoch: "agent-send-error",
		DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT,
		Payload: &agentv1.Envelope_Event{Event: &agentv1.Event{
			EventId: "event-send-error", EventType: "manifest_shard_written",
			Body: &agentv1.Event_ManifestShardWritten{ManifestShardWritten: &agentv1.ManifestShardWritten{
				TaskId: "task-send-error", ManifestVersion: "v1", ShardIndex: 1,
				Shard: &agentv1.ManifestShard{Path: "part-1", Lines: 1},
			}},
		}},
	}}
	select {
	case <-batchEntered:
	case <-time.After(time.Second):
		t.Fatal("handler did not enter the shard batch")
	}

	// The control writer picks this up and Send fails; it records the error and
	// stops the session while the handler is still in handleIncoming.
	current.outbound <- &agentv1.Envelope{}
	select {
	case <-current.close:
	case <-time.After(time.Second):
		t.Fatal("session was not stopped after the send failure")
	}
	close(releaseBatch)

	select {
	case err := <-done:
		if err == nil || status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "control send boom" {
			t.Fatalf("Connect returned %v, want the send error", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Connect did not return after the send failed")
	}
}
