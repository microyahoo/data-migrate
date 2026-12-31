package agentserver

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	agentclient "github.com/microyahoo/dataflux/internal/agent"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

type fakeUOW struct {
	mu             sync.Mutex
	events         []store.AcceptDurableEventParams
	commands       []store.AgentCommand
	deliveryCounts map[string]int
	resets         int
	snapshots      []store.AcceptSnapshotParams
	resultChunks   []store.AcceptResultChunkParams
	resultErr      error
	resultResumes  []store.ResultResumeCursor
	agentCommand   store.CreateAgentCommandParams
	agentOutcome   store.AgentCommandOutcome
	// agentOutcomes, when non-empty, is consumed one entry per
	// GetAgentCommandOutcome call before agentOutcome applies.
	agentOutcomes  []store.AgentCommandOutcome
	outcomeReads   int
	workerChanged  bool
	failedCommands []store.FailUndeliverableCommandParams
	failResult     store.FailUndeliverableCommandResult
}

func TestPeerIPFromContext(t *testing.T) {
	tcp := &net.TCPAddr{IP: net.ParseIP("10.0.0.5"), Port: 12345}
	if got := peerIPFromContext(peer.NewContext(context.Background(), &peer.Peer{Addr: tcp})); got != "10.0.0.5" {
		t.Fatalf("TCPAddr peer ip = %q, want 10.0.0.5", got)
	}
	if got := peerIPFromContext(peer.NewContext(context.Background(), &peer.Peer{Addr: &fakeAddr{s: "10.1.2.3:9999"}})); got != "10.1.2.3" {
		t.Fatalf("host:port peer ip = %q, want 10.1.2.3", got)
	}
	if got := peerIPFromContext(peer.NewContext(context.Background(), &peer.Peer{Addr: &fakeAddr{s: "bufconn"}})); got != "" {
		t.Fatalf("non-host:port peer ip = %q, want empty", got)
	}
	if got := peerIPFromContext(context.Background()); got != "" {
		t.Fatalf("no peer ip = %q, want empty", got)
	}
}

type fakeAddr struct{ s string }

func (a *fakeAddr) Network() string { return "fake" }
func (a *fakeAddr) String() string  { return a.s }

func TestIntersectCapabilities(t *testing.T) {
	got := intersectCapabilities(
		[]string{"result_stream", "resource_metrics_v2", "split_manifest", "unknown", "split_manifest"},
		[]string{"split_manifest", "result_stream", "resource_metrics_v2", "split_manifest"},
	)
	want := []string{"split_manifest", "result_stream", "resource_metrics_v2"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("intersection = %v, want %v", got, want)
	}
}

func TestIntersectCapabilitiesDoesNotEnableUndeclared(t *testing.T) {
	got := intersectCapabilities([]string{"split_manifest"}, supportedCapabilities)
	if !reflect.DeepEqual(got, []string{"split_manifest"}) {
		t.Fatalf("intersection = %v, want only split_manifest", got)
	}
}

func TestCurrentAgentCapabilityNegotiationHasNoSilentDrop(t *testing.T) {
	declared := agentclient.SupportedCapabilities()
	got := intersectCapabilities(declared, supportedCapabilities)
	if len(got) != len(declared) {
		t.Fatalf("current Agent capabilities were silently dropped: declared=%v enabled=%v", declared, got)
	}
	for _, capability := range declared {
		if !hasCapability(got, capability) {
			t.Fatalf("current Agent capability %q is not enabled", capability)
		}
	}
}

func TestServerHelloCapabilityIntersectionKeepsOptionalFeaturesGated(t *testing.T) {
	withResource := serverHelloEnvelope("worker-1", "epoch-1", "connection-1", 1, append([]string(nil), requiredP0Capabilities...), DefaultMaxEnvelopeBytes)
	if hasCapability(withResource.GetServerHello().GetEnabledCapabilities(), "resource_metrics_v2") {
		t.Fatal("resource_metrics_v2 must not be enabled when Agent did not declare it")
	}
	legacy := serverHelloEnvelope("worker-1", "epoch-1", "connection-1", 1, []string{"split_manifest"}, DefaultMaxEnvelopeBytes)
	if got := legacy.GetServerHello().GetEnabledCapabilities(); len(got) != 1 || got[0] != "split_manifest" {
		t.Fatalf("legacy capabilities = %v, want [split_manifest]", got)
	}
}

func TestResourceEventsKeepLegacyAndV2PathsSeparate(t *testing.T) {
	metadata := store.NewMemory()
	if err := metadata.RegisterWorker(&model.Worker{ID: "worker-1", AgentEpoch: "epoch-1", ConnectionID: "connection-1", ConnectionState: "connected", HealthState: "healthy", SchedulingState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	control, err := New(&fakeUOW{}, metadata)
	if err != nil {
		t.Fatal(err)
	}
	current := &session{workerID: "worker-1", agentEpoch: "epoch-1", connectionID: "connection-1", close: make(chan struct{})}
	legacyAt := timestamppb.New(time.Unix(100, 0))
	legacy := &agentv1.Envelope{
		WorkerId: "worker-1", AgentEpoch: "epoch-1", DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT,
		Payload: &agentv1.Envelope_Event{Event: &agentv1.Event{EventType: "resource_update", Body: &agentv1.Event_ResourceMetrics{
			ResourceMetrics: &agentv1.ResourceMetrics{SampledAt: legacyAt, CpuCores: 1.5},
		}}},
	}
	if err := control.handleIncoming(context.Background(), current, legacy); err != nil {
		t.Fatal(err)
	}
	worker, ok := metadata.GetWorker("worker-1")
	if !ok || worker.MetricsSampledAt == nil || !worker.MetricsSampledAt.Equal(legacyAt.AsTime()) {
		t.Fatalf("legacy sample did not update compatibility timestamp: %+v", worker)
	}
	if _, ok := control.Resources().Get("worker-1", time.Now()); ok {
		t.Fatal("legacy v1 sample must not enter ResourceStore")
	}

	current.resourceMetricsV2 = true
	v2 := &agentv1.Envelope{
		WorkerId: "worker-1", AgentEpoch: "epoch-1", DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT,
		Payload: &agentv1.Envelope_Event{Event: &agentv1.Event{EventType: "resource_update", Body: &agentv1.Event_ResourceMetrics{
			ResourceMetrics: &agentv1.ResourceMetrics{SchemaVersion: 2, ResourceSequence: 1, SampledAt: timestamppb.New(time.Unix(101, 0))},
		}}},
	}
	if err := control.handleIncoming(context.Background(), current, v2); err != nil {
		t.Fatal(err)
	}
	if view, ok := control.Resources().Get("worker-1", time.Unix(101, 0)); !ok || view.LastSequence != 1 {
		t.Fatalf("v2 sample was not stored: %+v found=%t", view, ok)
	}
}

func TestResourceEventRejectsUnknownSchemaInsteadOfUsingLegacyPath(t *testing.T) {
	metadata := store.NewMemory()
	if err := metadata.RegisterWorker(&model.Worker{ID: "worker-1", ConnectionState: "connected", HealthState: "healthy", SchedulingState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	control, err := New(&fakeUOW{}, metadata)
	if err != nil {
		t.Fatal(err)
	}
	current := &session{workerID: "worker-1", agentEpoch: "epoch-1", close: make(chan struct{})}
	envelope := &agentv1.Envelope{WorkerId: "worker-1", AgentEpoch: "epoch-1", DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT,
		Payload: &agentv1.Envelope_Event{Event: &agentv1.Event{EventType: "resource_update", Body: &agentv1.Event_ResourceMetrics{
			ResourceMetrics: &agentv1.ResourceMetrics{SchemaVersion: 1, SampledAt: timestamppb.Now()},
		}}}}
	if err := control.handleIncoming(context.Background(), current, envelope); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unknown resource schema error=%v, want InvalidArgument", err)
	}
	worker, _ := metadata.GetWorker("worker-1")
	if worker.MetricsSampledAt != nil {
		t.Fatal("unknown schema must not update legacy metrics timestamp")
	}
}

func (*fakeUOW) WaitingWorkerUpgrades(context.Context) ([]store.WaitingWorkerUpgrade, error) {
	return nil, nil
}

type batchAdmissionUOW struct {
	fakeUOW
	visited []string
}

func (*batchAdmissionUOW) WaitingWorkerUpgrades(context.Context) ([]store.WaitingWorkerUpgrade, error) {
	return []store.WaitingWorkerUpgrade{
		{BatchID: "batch", WorkerUpgradeTarget: store.WorkerUpgradeTarget{WorkerID: "broken", TargetVersion: "next"}},
		{BatchID: "batch", WorkerUpgradeTarget: store.WorkerUpgradeTarget{WorkerID: "healthy", TargetVersion: "next"}},
	}, nil
}
func (u *batchAdmissionUOW) CreateAgentCommand(_ context.Context, p store.CreateAgentCommandParams) ([]string, error) {
	u.visited = append(u.visited, p.WorkerID)
	if p.WorkerID == "broken" {
		return nil, fmt.Errorf("admission failed")
	}
	return nil, nil
}
func TestUpgradeBatchContinuesAfterWorkerError(t *testing.T) {
	u := &batchAdmissionUOW{}
	s, err := New(u, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	s.ActivateLease(store.SchedulerLease{LeaseKey: "primary", Owner: "test", Epoch: 1})
	err = s.advanceWorkerUpgradeBatches(t.Context())
	if err == nil || !strings.Contains(err.Error(), "broken") || strings.Join(u.visited, ",") != "broken,healthy" {
		t.Fatalf("visited %v, error %v", u.visited, err)
	}
}

func (*fakeUOW) CreateAssignmentAndCommand(context.Context, store.CreateAssignmentAndCommandParams) error {
	return nil
}
func (*fakeUOW) CreateAttemptCommand(context.Context, store.CreateAttemptCommandParams) error {
	return nil
}
func (f *fakeUOW) CreateAgentCommand(_ context.Context, params store.CreateAgentCommandParams) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.agentCommand = params
	return []string{params.CommandID}, nil
}
func (f *fakeUOW) GetAgentCommandOutcome(context.Context, string) (store.AgentCommandOutcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.agentOutcomes) > 0 {
		outcome := f.agentOutcomes[0]
		f.agentOutcomes = f.agentOutcomes[1:]
		f.outcomeReads++
		return outcome, nil
	}
	f.outcomeReads++
	return f.agentOutcome, nil
}

func TestExecutePersistsAndReadsDurableCommandResult(t *testing.T) {
	uow := &fakeUOW{agentOutcome: store.AgentCommandOutcome{
		Status: agentcontract.CommandCompleted, Complete: true, ResultType: "ping", ResultData: []byte(`{}`),
	}}
	control, err := New(uow, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	control.ActivateLease(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 9})
	outcome, err := control.Execute(context.Background(), "worker-1", "worker", "ping", &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_Ping{Ping: &agentv1.Ping{}},
	})
	if err != nil || !outcome.Complete || outcome.ResultType != "ping" {
		t.Fatalf("outcome=%+v err=%v", outcome, err)
	}
	uow.mu.Lock()
	persisted := uow.agentCommand
	uow.mu.Unlock()
	if persisted.LeaseKey != "primary" || persisted.LeaseOwner != "server-1" || persisted.SchedulerEpoch != 9 ||
		persisted.WorkerID != "worker-1" || persisted.CommandType != "ping" || len(persisted.PayloadHash) != sha256.Size {
		t.Fatalf("persisted command=%+v", persisted)
	}
}

func TestDisconnectPreservesRemoteConfigSchedulingGate(t *testing.T) {
	st := store.NewMemory()
	worker := &model.Worker{
		ID: "worker-1", Status: model.WorkerStatusOnline, ConnectionID: "connection-1", AgentEpoch: "agent-1", ConnectionState: "connected",
		SchedulingDisabled: true, SchedulingState: "disabled", SchedulingReason: "remote_config_pending",
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	control, err := New(&fakeUOW{}, st)
	if err != nil {
		t.Fatal(err)
	}
	current := &session{workerID: worker.ID, agentEpoch: "agent-1", connectionID: "connection-1", close: make(chan struct{})}
	control.sessions[worker.ID] = current
	var disconnected []string
	control.OnWorkerDisconnected = func(w *model.Worker) { disconnected = append(disconnected, w.ID) }
	control.remove(current)
	updated, ok := st.GetWorker(worker.ID)
	if !ok || updated.Status != model.WorkerStatusOffline || !updated.SchedulingDisabled ||
		updated.SchedulingReason != "remote_config_pending" {
		t.Fatalf("worker after disconnect=%+v ok=%t", updated, ok)
	}
	if len(disconnected) != 1 || disconnected[0] != worker.ID {
		t.Fatalf("OnWorkerDisconnected calls=%v, want [%s]", disconnected, worker.ID)
	}
}

func TestSweepStaleWorkersMarksPersistedConnectionDisconnected(t *testing.T) {
	st := store.NewMemory()
	now := time.Now().UTC()
	stale := &model.Worker{
		ID: "worker-stale", Status: model.WorkerStatusOnline, ConnectionState: "connected",
		HealthState: "healthy", SchedulingState: "enabled", LastSeen: now.Add(-time.Minute),
	}
	fresh := &model.Worker{
		ID: "worker-fresh", Status: model.WorkerStatusOnline, ConnectionState: "connected",
		HealthState: "healthy", SchedulingState: "enabled", LastSeen: now.Add(-time.Second),
	}
	offline := &model.Worker{
		ID: "worker-offline", Status: model.WorkerStatusOffline, ConnectionState: "disconnected",
		HealthState: "unhealthy", LastSeen: now.Add(-time.Hour),
	}
	for _, w := range []*model.Worker{stale, fresh, offline} {
		if err := st.RegisterWorker(w); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.CreateShard(&model.Shard{ID: "shard-stale", TaskID: "task-1", WorkerID: stale.ID, Status: model.ShardStatusRunning}); err != nil {
		t.Fatal(err)
	}

	control, err := New(&fakeUOW{}, st)
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(1)
	var disconnected []string
	control.OnWorkerDisconnected = func(w *model.Worker) { disconnected = append(disconnected, w.ID) }

	control.sweepStaleWorkers(now, 45*time.Second)

	got, ok := st.GetWorker(stale.ID)
	if !ok {
		t.Fatal("stale worker disappeared")
	}
	if got.Status != model.WorkerStatusOffline || got.ConnectionState != "disconnected" ||
		got.HealthState != "healthy" || got.HealthReason != "" {
		t.Fatalf("stale worker was not marked disconnected: %+v", got)
	}
	if shard, _ := st.GetShard("shard-stale"); shard.Status != model.ShardStatusUnknown {
		t.Fatalf("active shard was not marked unknown: %+v", shard)
	}
	if freshWorker, _ := st.GetWorker(fresh.ID); freshWorker.ConnectionState != "connected" {
		t.Fatalf("fresh worker was incorrectly marked disconnected: %+v", freshWorker)
	}
	if offlineWorker, _ := st.GetWorker(offline.ID); offlineWorker.ConnectionState != "disconnected" {
		t.Fatalf("already offline worker was modified: %+v", offlineWorker)
	}
	if len(disconnected) != 1 || disconnected[0] != stale.ID {
		t.Fatalf("OnWorkerDisconnected calls=%v, want [%s]", disconnected, stale.ID)
	}
}

func TestSweepStaleWorkersWithLiveSessionUsesSessionTeardown(t *testing.T) {
	st := store.NewMemory()
	now := time.Now().UTC()
	worker := &model.Worker{
		ID: "worker-stale", Status: model.WorkerStatusOnline, ConnectionID: "connection-1", AgentEpoch: "agent-1", ConnectionState: "connected",
		HealthState: "healthy", SchedulingState: "enabled", LastSeen: now.Add(-time.Minute),
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	control, err := New(&fakeUOW{}, st)
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(1)
	current := &session{workerID: worker.ID, agentEpoch: "agent-1", connectionID: "connection-1", close: make(chan struct{})}
	control.sessions[worker.ID] = current
	var disconnected []string
	control.OnWorkerDisconnected = func(w *model.Worker) { disconnected = append(disconnected, w.ID) }

	control.sweepStaleWorkers(now, 45*time.Second)

	got, ok := st.GetWorker(worker.ID)
	if !ok || got.ConnectionState != "disconnected" || got.Status != model.WorkerStatusOffline {
		t.Fatalf("live stale session was not torn down: %+v ok=%t", got, ok)
	}
	if len(disconnected) != 1 || disconnected[0] != worker.ID {
		t.Fatalf("OnWorkerDisconnected calls=%v, want [%s]", disconnected, worker.ID)
	}
}

func TestSweepStaleWorkersRepairsOfflineButConnectedRow(t *testing.T) {
	st := store.NewMemory()
	now := time.Now().UTC()
	// A crash can leave status and connection_state inconsistent: status was
	// already written to offline by an earlier teardown while the connection
	// CAS never ran. Liveness must still repair connection_state because it is
	// the authoritative "is the control stream alive" signal.
	stale := &model.Worker{
		ID: "worker-stale-offline", Status: model.WorkerStatusOffline, ConnectionState: "connected",
		HealthState: "unhealthy", HealthReason: "Agent disconnected", LastSeen: now.Add(-time.Minute),
	}
	if err := st.RegisterWorker(stale); err != nil {
		t.Fatal(err)
	}
	control, err := New(&fakeUOW{}, st)
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(1)
	var disconnected []string
	control.OnWorkerDisconnected = func(w *model.Worker) { disconnected = append(disconnected, w.ID) }

	control.sweepStaleWorkers(now, 45*time.Second)

	got, ok := st.GetWorker(stale.ID)
	if !ok {
		t.Fatal("stale worker disappeared")
	}
	if got.ConnectionState != "disconnected" || got.Status != model.WorkerStatusOffline {
		t.Fatalf("offline-but-connected row was not repaired: %+v", got)
	}
	if len(disconnected) != 1 || disconnected[0] != stale.ID {
		t.Fatalf("OnWorkerDisconnected calls=%v, want [%s]", disconnected, stale.ID)
	}
}

func (f *fakeUOW) AcceptDurableEvent(_ context.Context, event store.AcceptDurableEventParams) (store.AcceptDurableEventResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, event)
	return store.AcceptDurableEventResult{LastContiguousSequence: event.DurableSequence, WorkerChanged: f.workerChanged}, nil
}
func (*fakeUOW) AdvanceCommandFromReconciliation(context.Context, store.AdvanceCommandParams) error {
	return nil
}
func (f *fakeUOW) FailUndeliverableCommand(_ context.Context, params store.FailUndeliverableCommandParams) (store.FailUndeliverableCommandResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failedCommands = append(f.failedCommands, params)
	return f.failResult, nil
}
func (*fakeUOW) AcquireOrRenewLease(context.Context, store.AcquireOrRenewLeaseParams) (store.SchedulerLease, error) {
	return store.SchedulerLease{}, nil
}
func (*fakeUOW) FinishRcloneUpgrade(context.Context, store.RcloneUpgradeReconcileParams) ([]store.AcceptDurableEventResult, error) {
	return nil, nil
}

func (*fakeUOW) UpdateConnectionCAS(context.Context, store.UpdateConnectionParams) (bool, error) {
	return true, nil
}
func (f *fakeUOW) ListCommandsForDelivery(context.Context, store.ListCommandsForDeliveryParams) ([]store.AgentCommand, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var result []store.AgentCommand
	for _, command := range f.commands {
		count := f.deliveryCounts[command.CommandID]
		if count < 3 {
			command.RetryCount = count
			result = append(result, command)
		}
	}
	return result, nil
}
func (f *fakeUOW) RecordCommandDelivery(_ context.Context, params store.RecordCommandDeliveryParams) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.deliveryCounts == nil {
		f.deliveryCounts = make(map[string]int)
	}
	if f.deliveryCounts[params.CommandID] >= 3 {
		return false, nil
	}
	f.deliveryCounts[params.CommandID]++
	return true, nil
}

func (f *fakeUOW) ResetWorkerCommandDelivery(context.Context, store.ResetWorkerCommandDeliveryParams) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.deliveryCounts == nil {
		f.deliveryCounts = make(map[string]int)
	}
	for _, command := range f.commands {
		f.deliveryCounts[command.CommandID] = 0
	}
	f.resets++
	return nil
}
func (f *fakeUOW) AcceptSnapshot(_ context.Context, snapshot store.AcceptSnapshotParams) (store.AcceptSnapshotResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.snapshots = append(f.snapshots, snapshot)
	return store.AcceptSnapshotResult{Advanced: len(snapshot.Attempts), WorkerChanged: f.workerChanged}, nil
}

func (f *fakeUOW) AcceptResultChunk(_ context.Context, chunk store.AcceptResultChunkParams) (store.AcceptResultChunkResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.resultErr != nil {
		return store.AcceptResultChunkResult{}, f.resultErr
	}
	f.resultChunks = append(f.resultChunks, chunk)
	return store.AcceptResultChunkResult{Complete: chunk.EndOfFile, HasContiguousChunk: true, LastContiguousChunk: chunk.ChunkIndex}, nil
}

func (f *fakeUOW) ListResultResumes(context.Context, string) ([]store.ResultResumeCursor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]store.ResultResumeCursor(nil), f.resultResumes...), nil
}

func TestResultChunkIsPersistedBeforeCursorAck(t *testing.T) {
	uow := &fakeUOW{}
	metadata := store.NewMemory()
	control, err := New(uow, metadata)
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(12)
	client, cleanup := startBufServer(t, control)
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, err := client.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&agentv1.ConnectRequest{Envelope: workerHello("epoch-results")}); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}
	data := []byte(`[{"path":"a.txt"}]`)
	checksum := sha256.Sum256(data)
	if err := stream.Send(&agentv1.ConnectRequest{Envelope: &agentv1.Envelope{
		MessageId: "result-message", CommandId: "command-list", WorkerId: "worker-1", AgentEpoch: "epoch-results",
		DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_DURABLE,
		Payload: &agentv1.Envelope_ResultChunk{ResultChunk: &agentv1.ResultChunk{
			ResultId: "command-list", ResultType: "list", ContentType: "application/json",
			ChunkIndex: 0, Data: data, Checksum: checksum[:], EndOfFile: true, TotalChunks: 1, TotalBytes: uint64(len(data)),
		}},
	}}); err != nil {
		t.Fatal(err)
	}
	response, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	ack := response.GetEnvelope().GetResultAck()
	if ack == nil || ack.GetResultId() != "command-list" || ack.GetLastContiguousChunk() != 0 {
		t.Fatalf("result ACK=%+v", ack)
	}
	uow.mu.Lock()
	defer uow.mu.Unlock()
	if len(uow.resultChunks) != 1 || string(uow.resultChunks[0].Data) != string(data) {
		t.Fatalf("persisted result chunks=%+v", uow.resultChunks)
	}
}

func TestResultStreamCarriesChunksApartFromControlStream(t *testing.T) {
	uow := &fakeUOW{}
	control, err := New(uow, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(12)
	client, cleanup := startBufServer(t, control)
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	controlStream, err := client.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := controlStream.Send(&agentv1.ConnectRequest{Envelope: workerHello("epoch-result-stream")}); err != nil {
		t.Fatal(err)
	}
	if _, err := controlStream.Recv(); err != nil {
		t.Fatal(err)
	}

	resultStream, err := client.ResultStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := resultStream.Send(&agentv1.ResultStreamRequest{Envelope: workerHello("epoch-result-stream")}); err != nil {
		t.Fatal(err)
	}
	if response, err := resultStream.Recv(); err != nil || response.GetEnvelope().GetServerHello() == nil {
		t.Fatalf("result stream handshake response=%+v err=%v", response, err)
	}
	data := []byte(`[{"path":"a.txt"}]`)
	checksum := sha256.Sum256(data)
	if err := resultStream.Send(&agentv1.ResultStreamRequest{Envelope: &agentv1.Envelope{
		MessageId: "result-stream-message", CommandId: "command-stream", WorkerId: "worker-1", AgentEpoch: "epoch-result-stream",
		DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_DURABLE,
		Payload: &agentv1.Envelope_ResultChunk{ResultChunk: &agentv1.ResultChunk{
			ResultId: "result-stream", ResultType: "list", ContentType: "application/json",
			ChunkIndex: 0, Data: data, Checksum: checksum[:], EndOfFile: true, TotalChunks: 1, TotalBytes: uint64(len(data)),
		}},
	}}); err != nil {
		t.Fatal(err)
	}
	response, err := resultStream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	ack := response.GetEnvelope().GetResultAck()
	if ack == nil || ack.GetResultId() != "result-stream" || ack.GetLastContiguousChunk() != 0 {
		t.Fatalf("result stream ACK=%+v", ack)
	}
	uow.mu.Lock()
	defer uow.mu.Unlock()
	if len(uow.resultChunks) != 1 || string(uow.resultChunks[0].Data) != string(data) {
		t.Fatalf("persisted result chunks=%+v", uow.resultChunks)
	}
}

func resultChunkEnvelope(workerID, epoch, commandID, resultID string) *agentv1.Envelope {
	data := []byte(`{"orphaned":true}`)
	checksum := sha256.Sum256(data)
	return &agentv1.Envelope{
		MessageId: "result-message-" + resultID, CommandId: commandID, WorkerId: workerID, AgentEpoch: epoch,
		DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_DURABLE,
		Payload: &agentv1.Envelope_ResultChunk{ResultChunk: &agentv1.ResultChunk{
			ResultId: resultID, ResultType: "list", ContentType: "application/json",
			ChunkIndex: 0, Data: data, Checksum: checksum[:], EndOfFile: true, TotalChunks: 1, TotalBytes: uint64(len(data)),
		}},
	}
}

// A result whose command was deleted by task cleanup must be reported as lost
// on the ResultStream without aborting the session; otherwise the Agent replays
// the same unacked chunk and wedges every reconnect.
func TestResultStreamReportsLostInsteadOfAborting(t *testing.T) {
	uow := &fakeUOW{resultErr: fmt.Errorf("%w: command command-list", store.ErrResultCommandGone)}
	control, err := New(uow, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(12)
	client, cleanup := startBufServer(t, control)
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	controlStream, err := client.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := controlStream.Send(&agentv1.ConnectRequest{Envelope: workerHello("epoch-result-lost")}); err != nil {
		t.Fatal(err)
	}
	if _, err := controlStream.Recv(); err != nil {
		t.Fatal(err)
	}
	resultStream, err := client.ResultStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := resultStream.Send(&agentv1.ResultStreamRequest{Envelope: workerHello("epoch-result-lost")}); err != nil {
		t.Fatal(err)
	}
	if response, err := resultStream.Recv(); err != nil || response.GetEnvelope().GetServerHello() == nil {
		t.Fatalf("result stream handshake response=%+v err=%v", response, err)
	}
	for _, resultID := range []string{"result-lost-1", "result-lost-2"} {
		if err := resultStream.Send(&agentv1.ResultStreamRequest{
			Envelope: resultChunkEnvelope("worker-1", "epoch-result-lost", "command-list", resultID),
		}); err != nil {
			t.Fatal(err)
		}
		response, err := resultStream.Recv()
		if err != nil {
			t.Fatalf("result stream aborted after orphaned chunk %s: %v", resultID, err)
		}
		lost := response.GetEnvelope().GetResultLost()
		if lost == nil || lost.GetResultId() != resultID {
			t.Fatalf("orphaned chunk %s response=%+v, want ResultLost", resultID, response.GetEnvelope())
		}
		if lost.GetError().GetCode() != agentv1.ErrorCode_ERROR_CODE_RESULT_LOST || lost.GetError().GetRetryable() {
			t.Fatalf("orphaned chunk %s error=%+v", resultID, lost.GetError())
		}
	}
}

// The legacy control-stream result path must send the same signal so an Agent
// that fell back from ResultStream can still drain its outbox.
func TestControlStreamReportsLostResultSession(t *testing.T) {
	uow := &fakeUOW{resultErr: fmt.Errorf("%w: result session result-lost is complete", store.ErrResultSessionGone)}
	control, err := New(uow, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(12)
	client, cleanup := startBufServer(t, control)
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, err := client.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&agentv1.ConnectRequest{Envelope: workerHello("epoch-result-lost-control")}); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}
	for _, resultID := range []string{"result-lost-control-1", "result-lost-control-2"} {
		if err := stream.Send(&agentv1.ConnectRequest{
			Envelope: resultChunkEnvelope("worker-1", "epoch-result-lost-control", "command-list", resultID),
		}); err != nil {
			t.Fatal(err)
		}
		response, err := stream.Recv()
		if err != nil {
			t.Fatalf("control stream aborted after orphaned chunk %s: %v", resultID, err)
		}
		lost := response.GetEnvelope().GetResultLost()
		if lost == nil || lost.GetResultId() != resultID {
			t.Fatalf("orphaned chunk %s response=%+v, want ResultLost", resultID, response.GetEnvelope())
		}
	}
}

func TestAcceptResultChunkOrdinaryErrorStaysFailedPrecondition(t *testing.T) {
	uow := &fakeUOW{resultErr: fmt.Errorf("accept result chunk: checksum mismatch")}
	control, err := New(uow, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	current := &session{workerID: "worker-1", agentEpoch: "epoch-result-error"}
	ack, err := control.acceptResultChunk(context.Background(), current,
		resultChunkEnvelope("worker-1", "epoch-result-error", "command-list", "result-error"))
	if ack != nil || status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ordinary result error ack=%+v err=%v, want FailedPrecondition", ack, err)
	}
}

func TestResultStreamRejectsMismatchedAgentEpoch(t *testing.T) {
	control, err := New(&fakeUOW{}, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(12)
	client, cleanup := startBufServer(t, control)
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	connectAgent(t, client, workerHello("epoch-current"))
	resultStream, err := client.ResultStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := resultStream.Send(&agentv1.ResultStreamRequest{Envelope: workerHello("epoch-current")}); err != nil {
		t.Fatal(err)
	}
	if response, err := resultStream.Recv(); err != nil || response.GetEnvelope().GetServerHello() == nil {
		t.Fatalf("result stream handshake response=%+v err=%v", response, err)
	}
	data := []byte("result")
	sum := sha256.Sum256(data)
	if err := resultStream.Send(&agentv1.ResultStreamRequest{Envelope: &agentv1.Envelope{
		MessageId: "mismatched-result", CommandId: "command-result", WorkerId: "worker-1", AgentEpoch: "epoch-old",
		DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_DURABLE,
		Payload: &agentv1.Envelope_ResultChunk{ResultChunk: &agentv1.ResultChunk{
			ResultId: "result-mismatch", ResultType: "list", ContentType: "application/json",
			ChunkIndex: 0, Data: data, Checksum: sum[:], EndOfFile: true, TotalChunks: 1, TotalBytes: uint64(len(data)),
		}},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := resultStream.Recv(); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("mismatched epoch error=%v, want InvalidArgument", err)
	}
}

func TestPrimarySessionDeliversCommandsAndAcksOriginalEventEpoch(t *testing.T) {
	uow := &fakeUOW{}
	metadata := store.NewMemory()
	control, err := New(uow, metadata)
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(12)
	client, cleanup := startBufServer(t, control)
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, err := client.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&agentv1.ConnectRequest{Envelope: workerHello("current-epoch")}); err != nil {
		t.Fatal(err)
	}
	hello, err := stream.Recv()
	if err != nil || hello.GetEnvelope().GetServerHello().GetSchedulerEpoch() != 12 {
		t.Fatalf("ServerHello=%+v err=%v", hello, err)
	}
	worker, ok := metadata.GetWorker("worker-1")
	if !ok || worker.SchedulingDisabled || worker.SchedulingState != "enabled" || worker.HealthState != "healthy" {
		t.Fatalf("Agent worker was not registered as schedulable: %+v", worker)
	}
	if err := stream.Send(&agentv1.ConnectRequest{Envelope: &agentv1.Envelope{
		MessageId: "snapshot-1", WorkerId: "worker-1", AgentEpoch: "current-epoch",
		DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT,
		Payload: &agentv1.Envelope_Snapshot{Snapshot: &agentv1.Snapshot{
			RcloneInstanceId: "rclone-1", Attempts: []*agentv1.AttemptSnapshot{{
				AttemptId: "attempt-1", AssignmentVersion: 1, SchedulerEpoch: 12,
				State: agentv1.JobState_JOB_STATE_RUNNING,
			}},
		}},
	}}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for {
		uow.mu.Lock()
		snapshotCount := len(uow.snapshots)
		uow.mu.Unlock()
		if snapshotCount == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Server did not persist Agent Snapshot")
		}
		time.Sleep(time.Millisecond)
	}

	command := &agentv1.Command{SchedulerEpoch: 12, AssignmentVersion: 1, AttemptId: "attempt-1", Action: &agentv1.Command_StartCopy{StartCopy: &agentv1.StartCopy{}}}
	if err := control.Deliver(ctx, "worker-1", "command-1", command); err != nil {
		t.Fatal(err)
	}
	delivered, err := stream.Recv()
	if err != nil || delivered.GetEnvelope().GetCommandId() != "command-1" {
		t.Fatalf("delivered=%+v err=%v", delivered, err)
	}

	event := &agentv1.Event{
		EventId: "event-1", AttemptId: "attempt-1", AssignmentVersion: 1, SchedulerEpoch: 12,
		Body: &agentv1.Event_JobEvent{JobEvent: &agentv1.JobEvent{State: agentv1.JobState_JOB_STATE_RUNNING, Stage: "copying"}},
	}
	if err := stream.Send(&agentv1.ConnectRequest{Envelope: &agentv1.Envelope{
		WorkerId: "worker-1", AgentEpoch: "old-epoch", DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_DURABLE,
		Sequence: 1, Payload: &agentv1.Envelope_Event{Event: event},
	}}); err != nil {
		t.Fatal(err)
	}
	ackResponse, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	ack := ackResponse.GetEnvelope().GetAck()
	if ack.GetEventAgentEpoch() != "old-epoch" || ack.GetLastContiguousSequence() != 1 {
		t.Fatalf("unexpected durable cursor ACK: %+v", ack)
	}
	uow.mu.Lock()
	defer uow.mu.Unlock()
	if len(uow.events) != 1 || uow.events[0].AgentEpoch != "old-epoch" || uow.events[0].EventType != "job_running" {
		t.Fatalf("accepted events: %+v", uow.events)
	}
}

// sentStateUOW simulates a command row stuck at sent: only a reconciliation
// attempt with From=CommandSent matches the row, every other From fails with
// ErrInvalidTransition exactly like the PostgreSQL UPDATE ... AND status = $2.
type sentStateUOW struct {
	fakeUOW
	advances []store.AdvanceCommandParams
}

func (f *sentStateUOW) AdvanceCommandFromReconciliation(_ context.Context, params store.AdvanceCommandParams) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.advances = append(f.advances, params)
	if params.From == agentcontract.CommandSent {
		return nil
	}
	return fmt.Errorf("%w: command %s is not %s", store.ErrInvalidTransition, params.CommandID, params.From)
}

func TestTerminalCommandAckReconcilesFromSentState(t *testing.T) {
	uow := &sentStateUOW{}
	control, err := New(uow, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	current := &session{workerID: "worker-1", agentEpoch: "epoch-1", connectionID: "conn-1", close: make(chan struct{})}
	// A redelivered command the Agent already finished ACKs with its persisted
	// terminal receipt state. The first receipt ACK was lost, so the server-side
	// row still sits at sent; the cascade must reach it instead of giving up.
	envelope := &agentv1.Envelope{
		WorkerId: "worker-1", AgentEpoch: "epoch-1",
		DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_DURABLE,
		Payload: &agentv1.Envelope_Ack{Ack: &agentv1.Ack{
			Kind: agentv1.AckKind_ACK_KIND_COMMAND_RECEIVED, CommandId: "command-1",
			PersistedCommandState: "completed",
		}},
	}
	if err := control.handleIncoming(context.Background(), current, envelope); err != nil {
		t.Fatalf("terminal ACK handling: %v", err)
	}
	uow.mu.Lock()
	defer uow.mu.Unlock()
	if len(uow.advances) != 2 || uow.advances[0].From != agentcontract.CommandAcked ||
		uow.advances[1].From != agentcontract.CommandSent || uow.advances[1].To != agentcontract.CommandCompleted {
		t.Fatalf("reconciliation advances = %+v, want acked-then-sent to completed", uow.advances)
	}
}

func TestStandbyRejectsAgentConnection(t *testing.T) {
	control, err := New(&fakeUOW{}, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	client, cleanup := startBufServer(t, control)
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stream, err := client.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = stream.Send(&agentv1.ConnectRequest{Envelope: workerHello("epoch")})
	if _, err := stream.Recv(); err == nil {
		t.Fatal("standby accepted Agent stream")
	}
}

func TestPersistedCommandDeliveryStopsAfterThreeAttemptRound(t *testing.T) {
	command := &agentv1.Command{
		Scope: agentv1.CommandScope_COMMAND_SCOPE_ATTEMPT, SchedulerEpoch: 12,
		AssignmentVersion: 1, AttemptId: "attempt-1",
		Action: &agentv1.Command_StartCopy{StartCopy: &agentv1.StartCopy{SourceFs: "a:", DestinationFs: "b:"}},
	}
	payload, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	uow := &fakeUOW{commands: []store.AgentCommand{{
		CommandID: "command-retry", WorkerID: "worker-1", CommandScope: "attempt",
		AttemptID: "attempt-1", AssignmentVersion: 1, SchedulerEpoch: 12,
		CommandType: "start_copy", Payload: payload, PayloadHash: []byte("hash"),
	}}}
	control, err := New(uow, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	control.Activate(12)
	client, cleanup := startBufServer(t, control)
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, err := client.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&agentv1.ConnectRequest{Envelope: workerHello("epoch")}); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for {
		uow.mu.Lock()
		count := uow.deliveryCounts["command-retry"]
		uow.mu.Unlock()
		if count >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("reconnect did not trigger command delivery")
		}
		time.Sleep(time.Millisecond)
	}
	if err := control.dispatchWorker(ctx, "worker-1"); err != nil {
		t.Fatal(err)
	}
	if err := control.dispatchWorker(ctx, "worker-1"); err != nil {
		t.Fatal(err)
	}
	if err := control.dispatchWorker(ctx, "worker-1"); err != nil {
		t.Fatal(err)
	}
	uow.mu.Lock()
	count, resets := uow.deliveryCounts["command-retry"], uow.resets
	uow.mu.Unlock()
	if count != 3 || resets != 1 {
		t.Fatalf("delivery count=%d resets=%d, want one three-attempt round", count, resets)
	}
	for i := 0; i < 3; i++ {
		response, err := stream.Recv()
		if err != nil || response.GetEnvelope().GetCommandId() != "command-retry" {
			t.Fatalf("retry[%d]=%+v err=%v", i, response, err)
		}
	}
}

func TestPersistedCommandMovesToNewPrimaryWithOriginalID(t *testing.T) {
	command := &agentv1.Command{
		Scope: agentv1.CommandScope_COMMAND_SCOPE_ATTEMPT, SchedulerEpoch: 12,
		AssignmentVersion: 1, AttemptId: "attempt-1",
		Action: &agentv1.Command_StartCopy{StartCopy: &agentv1.StartCopy{SourceFs: "a:", DestinationFs: "b:"}},
	}
	payload, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	uow := &fakeUOW{commands: []store.AgentCommand{{
		CommandID: "command-original", WorkerID: "worker-1", CommandScope: "attempt",
		AttemptID: "attempt-1", AssignmentVersion: 1, SchedulerEpoch: 12,
		CommandType: "start_copy", Payload: payload, PayloadHash: []byte("hash"),
	}}}
	metadata := store.NewMemory()
	first, err := New(uow, metadata)
	if err != nil {
		t.Fatal(err)
	}
	second, err := New(uow, metadata)
	if err != nil {
		t.Fatal(err)
	}
	first.Activate(12)
	firstClient, firstCleanup := startBufServer(t, first)
	defer firstCleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	firstStream, err := firstClient.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := firstStream.Send(&agentv1.ConnectRequest{Envelope: workerHello("agent-before")}); err != nil {
		t.Fatal(err)
	}
	if _, err := firstStream.Recv(); err != nil {
		t.Fatal(err)
	}
	firstDelivery, err := firstStream.Recv()
	if err != nil || firstDelivery.GetEnvelope().GetCommandId() != "command-original" {
		t.Fatalf("first delivery=%+v err=%v", firstDelivery, err)
	}
	first.Deactivate()

	second.Activate(13)
	secondClient, secondCleanup := startBufServer(t, second)
	defer secondCleanup()
	secondStream, err := secondClient.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := secondStream.Send(&agentv1.ConnectRequest{Envelope: workerHello("agent-after")}); err != nil {
		t.Fatal(err)
	}
	hello, err := secondStream.Recv()
	if err != nil || hello.GetEnvelope().GetServerHello().GetSchedulerEpoch() != 13 {
		t.Fatalf("new primary hello=%+v err=%v", hello, err)
	}
	redelivery, err := secondStream.Recv()
	if err != nil || redelivery.GetEnvelope().GetCommandId() != "command-original" ||
		redelivery.GetEnvelope().GetCommand().GetSchedulerEpoch() != 12 {
		t.Fatalf("new primary redelivery=%+v err=%v", redelivery, err)
	}
}

func TestDecodeLegacyStartCopyPayloadUsesDatabaseFencing(t *testing.T) {
	deadline := time.Now().UTC().Add(time.Minute)
	command, err := decodeCommand(store.AgentCommand{
		CommandID: "command-1", CommandScope: "attempt", AttemptID: "attempt-1",
		AssignmentVersion: 4, SchedulerEpoch: 9, CommandType: "start_copy",
		Payload:     []byte(`{"source":"source:","destination":"destination:","paths":["a"]}`),
		PayloadHash: []byte("hash"), Deadline: &deadline,
	})
	if err != nil {
		t.Fatal(err)
	}
	copy := command.GetStartCopy()
	if copy.GetSourceFs() != "source:" || copy.GetDestinationFs() != "destination:" ||
		command.GetAttemptId() != "attempt-1" || command.GetAssignmentVersion() != 4 ||
		command.GetSchedulerEpoch() != 9 || command.GetDeadline() == nil {
		t.Fatalf("decoded command: %+v", command)
	}
}

// TestDecodeStatPathPayloadReplaysAfterRestart guards the persisted-command
// replay path: a stat_path command that was delivered before a Server restart
// must decode back into the same action. Without this branch the command would
// surface as "unsupported persisted command type" and the probe would hang until
// its deadline.
func TestDecodeStatPathPayloadReplaysAfterRestart(t *testing.T) {
	deadline := time.Now().UTC().Add(time.Minute)
	command, err := decodeCommand(store.AgentCommand{
		CommandID: "command-stat", CommandScope: "worker",
		SchedulerEpoch: 9, CommandType: "stat_path",
		Payload:     []byte(`{"path":"/mnt/nas/data/set"}`),
		PayloadHash: []byte("hash"), Deadline: &deadline,
	})
	if err != nil {
		t.Fatal(err)
	}
	if command.GetStatPath().GetPath() != "/mnt/nas/data/set" {
		t.Fatalf("decoded stat_path = %+v", command.GetStatPath())
	}
	if command.GetSchedulerEpoch() != 9 || command.GetDeadline() == nil {
		t.Fatalf("decoded command: %+v", command)
	}
}

// connectAgent opens a stream, sends one WorkerHello and returns after the
// Server answered with ServerHello.
func connectAgent(t *testing.T, client agentv1.AgentControlServiceClient, hello *agentv1.Envelope) {
	t.Helper()
	stream, err := client.Connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&agentv1.ConnectRequest{Envelope: hello}); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatalf("ServerHello: %v", err)
	}
}

func TestConnectWithoutRegionMarksUnhealthy(t *testing.T) {
	control, err := New(&fakeUOW{}, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	control.RegionKnown = func(string) bool { return true }
	control.Activate(5)
	client, cleanup := startBufServer(t, control)
	defer cleanup()
	connectAgent(t, client, workerHelloInRegion("epoch-1", ""))
	worker, ok := control.store.GetWorker("worker-1")
	if !ok {
		t.Fatal("worker was not registered")
	}
	if worker.HealthState != "unhealthy" || worker.HealthReason != "missing_region" {
		t.Fatalf("missing region must mark worker unhealthy with an explicit reason: %+v", worker)
	}
	if worker.SchedulingDisabled || worker.SchedulingState != "enabled" || worker.SchedulingReason != "" {
		t.Fatalf("missing region must not leak into scheduling fields: %+v", worker)
	}
	if worker.Region != "" {
		t.Fatalf("empty region must not overwrite the stored region: %+v", worker)
	}
}

func TestConnectWithUnknownRegionMarksUnhealthy(t *testing.T) {
	control, err := New(&fakeUOW{}, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	control.RegionKnown = func(region string) bool { return region == "idc" }
	control.Activate(5)
	client, cleanup := startBufServer(t, control)
	defer cleanup()
	connectAgent(t, client, workerHelloInRegion("epoch-1", "volc-shanghai-99"))
	worker, ok := control.store.GetWorker("worker-1")
	if !ok {
		t.Fatal("worker was not registered")
	}
	if worker.HealthState != "unhealthy" || worker.HealthReason != "unknown_region" {
		t.Fatalf("unknown region must mark worker unhealthy with an explicit reason: %+v", worker)
	}
	if worker.SchedulingDisabled || worker.SchedulingState != "enabled" || worker.SchedulingReason != "" {
		t.Fatalf("unknown region must not leak into scheduling fields: %+v", worker)
	}
	if worker.Region != "volc-shanghai-99" {
		t.Fatalf("reported region must be persisted for observability: %+v", worker)
	}
}

func TestConnectWithMissingCapabilitiesMarksUnhealthy(t *testing.T) {
	control, err := New(&fakeUOW{}, store.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	control.RegionKnown = func(string) bool { return true }
	control.Activate(5)
	client, cleanup := startBufServer(t, control)
	defer cleanup()
	hello := &agentv1.Envelope{
		WorkerId: "worker-1", AgentEpoch: "epoch-1",
		Payload: &agentv1.Envelope_WorkerHello{WorkerHello: &agentv1.WorkerHello{
			ProtocolVersion: ProtocolVersion, MinCompatibleVersion: ProtocolVersion,
			Region: "idc",
		}},
	}
	connectAgent(t, client, hello)
	worker, ok := control.store.GetWorker("worker-1")
	if !ok {
		t.Fatal("worker was not registered")
	}
	if worker.HealthState != "unhealthy" || worker.HealthReason != "protocol_incompatible" {
		t.Fatalf("missing capabilities must mark worker unhealthy: %+v", worker)
	}
	if worker.SchedulingDisabled || worker.SchedulingState != "enabled" || worker.SchedulingReason != "" {
		t.Fatalf("missing capabilities must not leak into scheduling fields: %+v", worker)
	}
}

func TestConnectRecoversOnceRegionBecomesKnown(t *testing.T) {
	metadata := store.NewMemory()
	if err := metadata.RegisterWorker(&model.Worker{ID: "worker-1", Region: "old-region", SchedulingDisabled: true, SchedulingState: "disabled", SchedulingReason: "unknown_region"}); err != nil {
		t.Fatal(err)
	}
	control, err := New(&fakeUOW{}, metadata)
	if err != nil {
		t.Fatal(err)
	}
	known := false
	control.RegionKnown = func(string) bool { return known }
	control.Activate(5)
	client, cleanup := startBufServer(t, control)
	defer cleanup()
	// First connect with the region still unknown. Keep the stream open so the
	// session stays alive while we assert the persisted state.
	first, err := client.Connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Send(&agentv1.ConnectRequest{Envelope: workerHelloInRegion("epoch-1", "idc")}); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Recv(); err != nil {
		t.Fatalf("ServerHello: %v", err)
	}
	if worker, ok := metadata.GetWorker("worker-1"); !ok || worker.HealthReason != "unknown_region" || worker.HealthState != "unhealthy" {
		t.Fatalf("unknown region must mark worker unhealthy: %+v ok=%t", worker, ok)
	}
	if worker, ok := metadata.GetWorker("worker-1"); !ok || worker.SchedulingReason != "" || worker.SchedulingDisabled {
		t.Fatalf("unknown region must not leak into scheduling fields: %+v ok=%t", worker, ok)
	}
	if err := first.CloseSend(); err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := first.Recv(); err != nil {
			break
		}
	}
	// The operator registers the region; the next reconnect must recover.
	known = true
	second, err := client.Connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := second.Send(&agentv1.ConnectRequest{Envelope: workerHelloInRegion("epoch-2", "idc")}); err != nil {
		t.Fatal(err)
	}
	if _, err := second.Recv(); err != nil {
		t.Fatalf("ServerHello: %v", err)
	}
	worker, ok := metadata.GetWorker("worker-1")
	if !ok {
		t.Fatal("worker was not registered")
	}
	if worker.Region != "idc" {
		t.Fatalf("Agent-reported region must win: %+v", worker)
	}
	if worker.SchedulingDisabled || worker.SchedulingState != "enabled" || worker.SchedulingReason != "" {
		t.Fatalf("known region must restore schedulability: %+v", worker)
	}
	if worker.HealthState != "healthy" || worker.HealthReason != "" {
		t.Fatalf("known region must restore health: %+v", worker)
	}
}

func workerHello(epoch string) *agentv1.Envelope {
	return workerHelloInRegion(epoch, "idc")
}

func workerHelloInRegion(epoch, region string) *agentv1.Envelope {
	return &agentv1.Envelope{
		WorkerId: "worker-1", AgentEpoch: epoch,
		Payload: &agentv1.Envelope_WorkerHello{WorkerHello: &agentv1.WorkerHello{
			ProtocolVersion: ProtocolVersion, MinCompatibleVersion: ProtocolVersion, Region: region,
			Capabilities: append([]string(nil), requiredP0Capabilities...),
		}},
	}
}

func startBufServer(t *testing.T, control *Server) (agentv1.AgentControlServiceClient, func()) {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	agentv1.RegisterAgentControlServiceServer(server, control)
	go func() { _ = server.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
	)
	if err != nil {
		t.Fatal(err)
	}
	return agentv1.NewAgentControlServiceClient(conn), func() {
		_ = conn.Close()
		server.Stop()
		_ = listener.Close()
	}
}

// A stale local mount check error must heal through the heartbeat path: the
// worker is heartbeating, so the retry hook re-enqueues the mount query
// instead of waiting for the next reconnect. LocalMountCheckedAt records the
// last attempt time and throttles the retry to one per interval.
func TestHeartbeatRetriesStaleLocalMountCheckError(t *testing.T) {
	st := store.NewMemory()
	staleAt := time.Now().UTC().Add(-time.Hour)
	worker := &model.Worker{
		ID: "worker-mount", Status: model.WorkerStatusOnline, ConnectionState: "connected",
		Region: "hz", HealthState: "healthy", SchedulingState: "enabled", LastSeen: staleAt,
		LocalMountCheckError: "context deadline exceeded", LocalMountCheckedAt: &staleAt,
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	control, err := New(&fakeUOW{}, st)
	if err != nil {
		t.Fatal(err)
	}
	current := &session{workerID: worker.ID, agentEpoch: "agent-1", connectionID: "connection-1", close: make(chan struct{})}
	control.sessions[worker.ID] = current

	var retries int
	control.OnMountCheckRetry = func(*model.Worker) { retries++ }

	heartbeat := func() error {
		return control.handleIncoming(context.Background(), current, &agentv1.Envelope{
			WorkerId: worker.ID, AgentEpoch: "agent-1",
			DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT,
			Payload: &agentv1.Envelope_Event{Event: &agentv1.Event{
				EventId: "event-hb", Body: &agentv1.Event_HealthEvent{HealthEvent: &agentv1.HealthEvent{
					HealthState: "healthy", SchedulingState: "enabled",
				}},
			}},
		})
	}
	// The last attempt is an hour old, so this heartbeat re-enqueues the query.
	if err := heartbeat(); err != nil {
		t.Fatal(err)
	}
	if retries != 1 {
		t.Fatalf("retries after stale check error = %d, want 1", retries)
	}
	// Once the api layer refreshes LocalMountCheckedAt (the query actually
	// ran, successfully or not), heartbeats inside the retry interval must
	// not re-enqueue it again.
	freshAt := time.Now().UTC()
	updated, ok := st.GetWorker(worker.ID)
	if !ok {
		t.Fatal("worker disappeared")
	}
	updated.LocalMountCheckedAt = &freshAt
	if err := st.UpdateWorker(updated); err != nil {
		t.Fatal(err)
	}
	if err := heartbeat(); err != nil {
		t.Fatal(err)
	}
	if retries != 1 {
		t.Fatalf("retries after fresh check = %d, want unchanged 1", retries)
	}
	// A cleared error stops the retry loop entirely.
	updated, _ = st.GetWorker(worker.ID)
	updated.LocalMountCheckError = ""
	if err := st.UpdateWorker(updated); err != nil {
		t.Fatal(err)
	}
	if err := heartbeat(); err != nil {
		t.Fatal(err)
	}
	if retries != 1 {
		t.Fatalf("retries after cleared error and fresh snapshot = %d, want unchanged 1", retries)
	}
}

// A successful snapshot must also be re-probed once it ages past the retry
// interval: otherwise a mount removed hours later would stay trusted until
// the next reconnect, and pinned splits would trust a stale snapshot.
func TestHeartbeatReprobesAgingSuccessfulMountSnapshot(t *testing.T) {
	st := store.NewMemory()
	oldAt := time.Now().UTC().Add(-time.Hour)
	worker := &model.Worker{
		ID: "worker-mount", Status: model.WorkerStatusOnline, ConnectionState: "connected",
		Region: "hz", HealthState: "healthy", SchedulingState: "enabled", LastSeen: oldAt,
		LocalMountPoints: []string{"/data/storage"}, LocalMountCheckedAt: &oldAt,
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	control, err := New(&fakeUOW{}, st)
	if err != nil {
		t.Fatal(err)
	}
	current := &session{workerID: worker.ID, agentEpoch: "agent-1", connectionID: "connection-1", close: make(chan struct{})}
	control.sessions[worker.ID] = current

	var retries int
	control.OnMountCheckRetry = func(*model.Worker) { retries++ }

	heartbeat := func() error {
		return control.handleIncoming(context.Background(), current, &agentv1.Envelope{
			WorkerId: worker.ID, AgentEpoch: "agent-1",
			DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT,
			Payload: &agentv1.Envelope_Event{Event: &agentv1.Event{
				EventId: "event-hb", Body: &agentv1.Event_HealthEvent{HealthEvent: &agentv1.HealthEvent{
					HealthState: "healthy", SchedulingState: "enabled",
				}},
			}},
		})
	}
	// No check error, but the successful snapshot is an hour old: the
	// heartbeat re-probes it.
	if err := heartbeat(); err != nil {
		t.Fatal(err)
	}
	if retries != 1 {
		t.Fatalf("retries for an aging successful snapshot = %d, want 1", retries)
	}
	// A freshly refreshed snapshot is not re-probed again inside the
	// interval.
	freshAt := time.Now().UTC()
	updated, ok := st.GetWorker(worker.ID)
	if !ok {
		t.Fatal("worker disappeared")
	}
	updated.LocalMountCheckedAt = &freshAt
	if err := st.UpdateWorker(updated); err != nil {
		t.Fatal(err)
	}
	if err := heartbeat(); err != nil {
		t.Fatal(err)
	}
	if retries != 1 {
		t.Fatalf("retries after fresh snapshot = %d, want unchanged 1", retries)
	}
}

// The remote_config_pending marker may only clear from a heartbeat when the
// Agent demonstrably applies the version the Server expects, or when the
// Server no longer expects any version. While the delivery command is still
// stuck in the Server outbox the Agent legitimately reports the OLD effective
// version with no pending config; clearing then would re-enable scheduling
// with stale remotes that fail the Agent's RemoteConfigVersion fence.
func TestHeartbeatClearsRemoteConfigPendingOnlyOnExpectedVersion(t *testing.T) {
	newWorker := func(id, serverPending string) *model.Worker {
		return &model.Worker{
			ID: id, Status: model.WorkerStatusOnline, AgentEpoch: "agent-1", ConnectionID: "connection-1", ConnectionState: "connected",
			Region: "hz", HealthState: "healthy",
			SchedulingDisabled: true, SchedulingState: "disabled", SchedulingReason: "remote_config_pending",
			PendingConfigVersion: serverPending, EffectiveConfigVersion: "v1",
		}
	}
	heartbeat := func(t *testing.T, control *Server, current *session, effective, pending string) {
		t.Helper()
		if err := control.handleIncoming(context.Background(), current, &agentv1.Envelope{
			WorkerId: current.workerID, AgentEpoch: "agent-1",
			DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT,
			Payload: &agentv1.Envelope_Event{Event: &agentv1.Event{
				EventId: "event-hb", Body: &agentv1.Event_HealthEvent{HealthEvent: &agentv1.HealthEvent{
					HealthState: "healthy", SchedulingState: "enabled",
					StateSummary: &agentv1.AgentStateSummary{EffectiveConfigVersion: effective, PendingConfigVersion: pending},
				}},
			}},
		}); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("delivery in flight keeps the marker", func(t *testing.T) {
		st := store.NewMemory()
		worker := newWorker("worker-inflight", "v2")
		if err := st.RegisterWorker(worker); err != nil {
			t.Fatal(err)
		}
		control, err := New(&fakeUOW{}, st)
		if err != nil {
			t.Fatal(err)
		}
		current := &session{workerID: worker.ID, agentEpoch: "agent-1", connectionID: "connection-1", close: make(chan struct{})}
		control.sessions[worker.ID] = current
		// The Server expects v2 but the command is still in the outbox; the
		// Agent reports the old effective version and no pending config.
		heartbeat(t, control, current, "v1", "")
		updated, ok := st.GetWorker(worker.ID)
		if !ok || !updated.SchedulingDisabled || updated.SchedulingReason != "remote_config_pending" {
			t.Fatalf("marker cleared while delivery in flight: %+v", updated)
		}
		// The Agent's empty pending report must not wipe the Server's
		// persisted expectation, or the NEXT heartbeat would see an empty
		// serverPendingVersion and wrongly treat the marker as leftover.
		if updated.PendingConfigVersion != "v2" {
			t.Fatalf("server expectation wiped by empty agent report: pending=%q", updated.PendingConfigVersion)
		}
		// A second heartbeat (Agent still on v1, no pending config) must
		// keep the marker: the expectation survived the first heartbeat.
		heartbeat(t, control, current, "v1", "")
		updated, ok = st.GetWorker(worker.ID)
		if !ok || !updated.SchedulingDisabled || updated.SchedulingReason != "remote_config_pending" || updated.PendingConfigVersion != "v2" {
			t.Fatalf("marker or expectation lost on second heartbeat: %+v", updated)
		}
	})

	t.Run("applied expected version clears the marker", func(t *testing.T) {
		st := store.NewMemory()
		worker := newWorker("worker-applied", "v2")
		if err := st.RegisterWorker(worker); err != nil {
			t.Fatal(err)
		}
		control, err := New(&fakeUOW{}, st)
		if err != nil {
			t.Fatal(err)
		}
		current := &session{workerID: worker.ID, agentEpoch: "agent-1", connectionID: "connection-1", close: make(chan struct{})}
		control.sessions[worker.ID] = current
		// The Agent applied exactly the version the Server expects.
		heartbeat(t, control, current, "v2", "")
		updated, ok := st.GetWorker(worker.ID)
		if !ok || updated.SchedulingDisabled || updated.SchedulingReason != "" || updated.SchedulingState != "enabled" {
			t.Fatalf("marker kept after applying expected version: %+v", updated)
		}
		if updated.EffectiveConfigVersion != "v2" || updated.PendingConfigVersion != "" {
			t.Fatalf("config versions after apply = effective=%q pending=%q, want v2/empty", updated.EffectiveConfigVersion, updated.PendingConfigVersion)
		}
	})

	t.Run("leftover marker without server expectation clears", func(t *testing.T) {
		st := store.NewMemory()
		worker := newWorker("worker-leftover", "")
		if err := st.RegisterWorker(worker); err != nil {
			t.Fatal(err)
		}
		control, err := New(&fakeUOW{}, st)
		if err != nil {
			t.Fatal(err)
		}
		current := &session{workerID: worker.ID, agentEpoch: "agent-1", connectionID: "connection-1", close: make(chan struct{})}
		control.sessions[worker.ID] = current
		// Restart window skipped the Execute rollback: the Server expects no
		// version, so any applied config makes the marker pure leftover.
		heartbeat(t, control, current, "v1", "")
		updated, ok := st.GetWorker(worker.ID)
		if !ok || updated.SchedulingDisabled || updated.SchedulingReason != "" {
			t.Fatalf("leftover marker kept without server expectation: %+v", updated)
		}
	})
}

func TestOnWorkerChangedFiresOnlyForVisibleWorkerChanges(t *testing.T) {
	newControl := func(t *testing.T, uow *fakeUOW) (*Server, *session, *[]string) {
		t.Helper()
		st := store.NewMemory()
		if err := st.RegisterWorker(&model.Worker{
			ID: "worker-changed", Status: model.WorkerStatusOnline, ConnectionState: "connected", Region: "hz",
			HealthState: "healthy", SchedulingState: "enabled", EffectiveConfigVersion: "v1",
		}); err != nil {
			t.Fatal(err)
		}
		control, err := New(uow, st)
		if err != nil {
			t.Fatal(err)
		}
		var changed []string
		control.OnWorkerChanged = func(id string) { changed = append(changed, id) }
		current := &session{
			workerID: "worker-changed", agentEpoch: "agent-1", connectionID: "connection-1",
			outbound: make(chan *agentv1.Envelope, 4), close: make(chan struct{}),
		}
		control.sessions[current.workerID] = current
		return control, current, &changed
	}
	heartbeat := func(t *testing.T, control *Server, current *session, healthState string) {
		t.Helper()
		if err := control.handleIncoming(context.Background(), current, &agentv1.Envelope{
			WorkerId: current.workerID, AgentEpoch: current.agentEpoch,
			DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT,
			Payload: &agentv1.Envelope_Event{Event: &agentv1.Event{
				EventId: "event-hb", Body: &agentv1.Event_HealthEvent{HealthEvent: &agentv1.HealthEvent{
					HealthState: healthState, SchedulingState: "enabled",
					StateSummary: &agentv1.AgentStateSummary{EffectiveConfigVersion: "v1"},
				}},
			}},
		}); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("heartbeat", func(t *testing.T) {
		control, current, changed := newControl(t, &fakeUOW{})
		heartbeat(t, control, current, "healthy")
		if len(*changed) != 0 {
			t.Fatalf("unchanged heartbeat published: %v", *changed)
		}
		heartbeat(t, control, current, "degraded")
		if len(*changed) != 1 || (*changed)[0] != current.workerID {
			t.Fatalf("health change calls=%v, want one for %s", *changed, current.workerID)
		}
	})

	durable := func(t *testing.T, control *Server, current *session) {
		t.Helper()
		if err := control.handleIncoming(context.Background(), current, &agentv1.Envelope{
			WorkerId: current.workerID, AgentEpoch: current.agentEpoch,
			DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_DURABLE, Sequence: 1,
			Payload: &agentv1.Envelope_Event{Event: &agentv1.Event{
				EventId: "event-1", AttemptId: "attempt-1", AssignmentVersion: 1, SchedulerEpoch: 1,
				Body: &agentv1.Event_JobEvent{JobEvent: &agentv1.JobEvent{State: agentv1.JobState_JOB_STATE_RUNNING}},
			}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	snapshot := func(t *testing.T, control *Server, current *session) {
		t.Helper()
		if err := control.handleIncoming(context.Background(), current, &agentv1.Envelope{
			MessageId: "snapshot-1", WorkerId: current.workerID, AgentEpoch: current.agentEpoch,
			DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT,
			Payload:       &agentv1.Envelope_Snapshot{Snapshot: &agentv1.Snapshot{EffectiveConfigVersion: "v2"}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	for _, workerChanged := range []bool{false, true} {
		t.Run(fmt.Sprintf("durable and snapshot changed=%t", workerChanged), func(t *testing.T) {
			control, current, changed := newControl(t, &fakeUOW{workerChanged: workerChanged})
			durable(t, control, current)
			snapshot(t, control, current)
			want := 0
			if workerChanged {
				want = 2
			}
			if len(*changed) != want {
				t.Fatalf("OnWorkerChanged calls=%v, want %d", *changed, want)
			}
		})
	}
}

func TestHeartbeatRechecksUnknownRegion(t *testing.T) {
	for _, tc := range []struct{ name, state, reason, wantState, gate string }{
		{"healthy", "healthy", "", "healthy", ""},
		{"local fault", "degraded", "storage_unavailable", "unhealthy", ""},
		{"disabled", "healthy", "", "healthy", "operator_disabled"},
		{"config pending", "healthy", "", "healthy", "remote_config_pending"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := store.NewMemory()
			control, err := New(&fakeUOW{}, st)
			if err != nil {
				t.Fatal(err)
			}
			lookups := 0
			control.RegionKnown = func(code string) bool {
				lookups++
				_, ok := st.GetRegionByCode(code)
				return ok
			}
			current := &session{workerID: "worker-1", agentEpoch: "epoch", connectionID: "conn", close: make(chan struct{})}
			control.sessions[current.workerID] = current
			w := &model.Worker{ID: current.workerID, AgentEpoch: current.agentEpoch, ConnectionID: current.connectionID,
				ConnectionState: "connected", Region: "shanghai", HealthState: "unhealthy", HealthReason: "unknown_region", SchedulingState: "enabled"}
			if tc.gate != "" {
				w.SchedulingState, w.SchedulingReason, w.SchedulingDisabled = "disabled", tc.gate, true
			}
			if err := st.RegisterWorker(w); err != nil {
				t.Fatal(err)
			}
			heartbeat := func() *model.Worker {
				t.Helper()
				err := control.handleIncoming(context.Background(), current, &agentv1.Envelope{
					WorkerId: w.ID, AgentEpoch: current.agentEpoch, DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT,
					Payload: &agentv1.Envelope_Event{Event: &agentv1.Event{EventId: "hb", Body: &agentv1.Event_HealthEvent{HealthEvent: &agentv1.HealthEvent{
						HealthState: tc.state, HealthReason: tc.reason, SchedulingState: "enabled",
					}}}},
				})
				if err != nil {
					t.Fatal(err)
				}
				got, ok := st.GetWorker(w.ID)
				if !ok || got.ConnectionID != current.connectionID {
					t.Fatal("worker connection changed")
				}
				return got
			}
			if got := heartbeat(); got.HealthReason != "unknown_region" || got.HealthState != "unhealthy" {
				t.Fatalf("unregistered region: %+v", got)
			}
			if err := st.CreateRegion(&model.Region{ID: "r1", Code: "shanghai", Name: "上海"}); err != nil {
				t.Fatal(err)
			}
			if got := heartbeat(); got.HealthState != tc.wantState || got.HealthReason != tc.reason || got.SchedulingReason != tc.gate || got.SchedulingDisabled != (tc.gate != "") {
				t.Fatalf("after region creation: %+v", got)
			}
			heartbeat()
			if lookups != 2 {
				t.Fatalf("got %d lookups, want 2", lookups)
			}
		})
	}
}
