package agent

import (
	"context"
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agent/resource"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type resourceLoopCollector struct {
	mu      sync.Mutex
	detects int
	samples int
	modes   []agentv1.CgroupMode
}

func (f *resourceLoopCollector) Detect(context.Context) (resource.Topology, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.detects++
	if f.detects == 1 {
		return resource.Topology{Environment: agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER}, errors.New("mountinfo temporarily unavailable")
	}
	return resource.Topology{Environment: agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER, CgroupMode: agentv1.CgroupMode_CGROUP_MODE_V2, Generation: "stable"}, nil
}

func (f *resourceLoopCollector) Collect(_ context.Context, topology resource.Topology) (*agentv1.ResourceMetrics, error) {
	f.mu.Lock()
	f.samples++
	f.modes = append(f.modes, topology.CgroupMode)
	sequence := uint64(f.samples)
	f.mu.Unlock()
	return &agentv1.ResourceMetrics{
		SchemaVersion: 2, ResourceSequence: sequence, SampledAt: timestamppb.Now(),
		Environment: topology.Environment, CgroupMode: topology.CgroupMode,
	}, nil
}

func (f *resourceLoopCollector) SampleInterval() time.Duration          { return 2 * time.Millisecond }
func (f *resourceLoopCollector) TopologyRefreshInterval() time.Duration { return 4 * time.Millisecond }

func TestResourceSampleLoopContinuesAfterTopologyDetectionFailure(t *testing.T) {
	collector := &resourceLoopCollector{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client := &Client{cfg: ClientConfig{WorkerID: "worker-1", AgentEpoch: "epoch-1", ResourceCollector: collector}, resourceNotify: make(chan struct{}, 1)}
	done := make(chan struct{})
	go func() {
		defer close(done)
		client.resourceSampleLoop(ctx)
	}()

	// Wait for the loop to refresh topology and sample again after the first
	// detection failed, instead of giving it a fixed window: under a loaded
	// `go test ./...` the 4ms refresh ticker may not fire within a few ms.
	counts := func() (int, int) {
		collector.mu.Lock()
		defer collector.mu.Unlock()
		return collector.detects, collector.samples
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if detects, samples := counts(); detects >= 2 && samples >= 2 {
			break
		}
		if time.Now().After(deadline) {
			detects, samples := counts()
			cancel()
			<-done
			t.Fatalf("detection/sample loop stopped after error: detects=%d samples=%d", detects, samples)
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("resource sample loop did not return after context cancellation")
	}

	collector.mu.Lock()
	modes := append([]agentv1.CgroupMode(nil), collector.modes...)
	collector.mu.Unlock()
	if len(modes) == 0 || modes[0] != agentv1.CgroupMode_CGROUP_MODE_UNKNOWN {
		t.Fatalf("first degraded sample topology mode=%v, want unknown", modes)
	}
	latest := client.resourceLatest.Load()
	if latest.GetEnvironment() != agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER {
		t.Fatalf("detection error erased explicit environment: %v", latest.GetEnvironment())
	}
	if client.resourceErrors.Load() == 0 || client.resourceLatest.Load() == nil {
		t.Fatalf("degraded loop metrics errors=%d latest=%v", client.resourceErrors.Load(), client.resourceLatest.Load())
	}
}

func TestQueueResourceEnvelopeCountsLatestOnlyOverwrite(t *testing.T) {
	client := &Client{resourceNotify: make(chan struct{}, 1)}
	client.queueResourceEnvelope(&agentv1.Envelope{MessageId: "first"})
	client.queueResourceEnvelope(&agentv1.Envelope{MessageId: "second"})
	if got := client.resourceDropped.Load(); got != 1 {
		t.Fatalf("dropped samples=%d, want 1", got)
	}
	if got := client.resourcePending.Load().GetMessageId(); got != "second" {
		t.Fatalf("pending envelope=%q, want second", got)
	}
	recorder := httptest.NewRecorder()
	client.MetricsHandler().ServeHTTP(recorder, httptest.NewRequest("GET", "/metrics", nil))
	body, _ := io.ReadAll(recorder.Result().Body)
	if !strings.Contains(string(body), `dataflux_agent_resource_samples_dropped_total{reason="pending_overwritten"} 1`) {
		t.Fatalf("dropped counter missing from Agent metrics: %s", body)
	}
}

func TestMetricsHandlerExposesDroppedLogLines(t *testing.T) {
	client := &Client{}
	recorder := httptest.NewRecorder()
	client.MetricsHandler().ServeHTTP(recorder, httptest.NewRequest("GET", "/metrics", nil))
	body := recorder.Body.String()
	if !strings.Contains(body, "# TYPE dataflux_agent_log_lines_dropped_total counter\n") {
		t.Fatalf("log lines dropped metric type missing: %s", body)
	}
	if !strings.Contains(body, "\ndataflux_agent_log_lines_dropped_total ") {
		t.Fatalf("log lines dropped metric missing: %s", body)
	}
}
