package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	resourceStore "github.com/microyahoo/dataflux/internal/resource"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestMetricsExportsOneHotResourceStatesAndConnectedGate(t *testing.T) {
	metadata := store.NewMemory()
	if err := metadata.RegisterWorker(&model.Worker{ID: "worker-1", Region: "region-a", ConnectionState: "connected"}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	srv.ResourceStore = resourceStore.NewStore()
	srv.ResourceStore.SetNegotiated("worker-1", "epoch-1", true)
	srv.ResourceStore.SetConnected("worker-1", "epoch-1", true)
	_, err := srv.ResourceStore.Accept("worker-1", "epoch-1", &agentv1.ResourceMetrics{SchemaVersion: 2, ResourceSequence: 1, SampledAt: timestamppb.New(time.Now().UTC())}, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	load1, load5, load15 := 1.25, 0.75, 0.5
	_, err = srv.ResourceStore.Accept("worker-1", "epoch-1", &agentv1.ResourceMetrics{SchemaVersion: 2, ResourceSequence: 3, SampledAt: timestamppb.New(time.Now().UTC()), HostLoad: &agentv1.HostLoadMetrics{Status: &agentv1.CollectionStatus{State: agentv1.CollectionState_COLLECTION_STATE_AVAILABLE}, Load1: &load1, Load5: &load5, Load15: &load15}}, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	startWorkerMetrics(t, srv)
	families := scrapeMetrics(t, srv)
	labels := map[string]string{"worker_id": "worker-1", "region": "region-a", "worker_url": "", "ip_address": ""}
	for name, value := range map[string]float64{"connected": 1, "resource_protocol_supported": 1, "resource_sequence_gap": 1, "host_load1": 1.25} {
		requireMetricGauge(t, families, "dataflux_worker_"+name, labels, value)
	}
	for name, current := range map[string]string{"resource_sample_state": "fresh", "resource_pressure_state": "unknown"} {
		for _, state := range workerMetricStates[name] {
			requireMetricGauge(t, families, "dataflux_worker_"+name, map[string]string{"worker_id": "worker-1", "region": "region-a", "worker_url": "", "ip_address": "", "state": state}, metricBool(state == current))
		}
	}
}

func TestWorkerSummaryExposesCapabilityDowngrade(t *testing.T) {
	metadata := store.NewMemory()
	if err := metadata.RegisterWorker(&model.Worker{ID: "legacy", Region: "region-a", ConnectionState: "connected"}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	srv.ResourceStore = resourceStore.NewStore()
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/workers", nil).WithContext(auth.WithUser(context.Background(), &auth.User{Username: "admin", IsAdmin: true}))
	srv.Routes().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK || !strings.Contains(recorder.Body.String(), `"resource_observation_degradation_reason":"resource_metrics_v2_not_negotiated"`) {
		t.Fatalf("legacy worker summary status=%d body=%s", recorder.Code, recorder.Body.String())
	}
}

func TestGetWorkerReturnsResourceSummary(t *testing.T) {
	metadata := store.NewMemory()
	if err := metadata.RegisterWorker(&model.Worker{ID: "worker-detail", Region: "region-a", ConnectionState: "connected"}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	srv.ResourceStore = resourceStore.NewStore()
	request := httptest.NewRequest(http.MethodGet, "/api/workers/worker-detail", nil).WithContext(auth.WithUser(context.Background(), &auth.User{Username: "admin", IsAdmin: true}))
	request.SetPathValue("id", "worker-detail")
	recorder := httptest.NewRecorder()
	srv.handleGetWorker(recorder, request)
	if recorder.Code != http.StatusOK || !strings.Contains(recorder.Body.String(), `"id":"worker-detail"`) || !strings.Contains(recorder.Body.String(), `"resource_summary"`) {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
}

func TestWorkerSummaryExposesBoundedResourceErrors(t *testing.T) {
	metadata := store.NewMemory()
	if err := metadata.RegisterWorker(&model.Worker{ID: "worker-errors", Region: "region-a", ConnectionState: "connected"}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	srv.ResourceStore = resourceStore.NewStore()
	srv.ResourceStore.SetNegotiated("worker-errors", "epoch-1", true)
	longMessage := strings.Repeat("x", 300)
	metrics := &agentv1.ResourceMetrics{
		SchemaVersion:    2,
		ResourceSequence: 1,
		SampledAt:        timestamppb.New(time.Now().UTC()),
		CollectionErrors: []*agentv1.CollectionError{{
			Domain:  agentv1.ResourceDomain_RESOURCE_DOMAIN_CPU,
			ScopeId: "worker",
			Code:    agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_PARSE_ERROR,
			Message: longMessage,
		}},
		ServiceCgroup: &agentv1.ResourceScopeMetrics{
			ScopeId: "worker",
			CpuStatus: &agentv1.CollectionStatus{
				State:        agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE,
				ErrorCode:    agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_PERMISSION_DENIED,
				ErrorMessage: "cpu denied",
			},
		},
	}
	for i := 0; i < 20; i++ {
		metrics.CollectionErrors = append(metrics.CollectionErrors, &agentv1.CollectionError{
			Domain: agentv1.ResourceDomain_RESOURCE_DOMAIN_MEMORY,
			Code:   agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_TRANSIENT_IO,
		})
	}
	if _, err := srv.ResourceStore.Accept("worker-errors", "epoch-1", metrics, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/workers", nil).WithContext(auth.WithUser(context.Background(), &auth.User{Username: "admin", IsAdmin: true}))
	srv.handleListWorkers(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	body := recorder.Body.String()
	if !strings.Contains(body, `"resource_errors":[`) || !strings.Contains(body, `"code":"COLLECTION_ERROR_CODE_PARSE_ERROR"`) || !strings.Contains(body, `"message":"`+strings.Repeat("x", 256)+`"`) {
		t.Fatalf("resource errors missing or not truncated: %s", body)
	}
	if strings.Contains(body, longMessage) {
		t.Fatal("resource error message was not truncated")
	}
	if strings.Count(body, `"domain":`) > 16 {
		t.Fatalf("resource errors exceed limit: %d", strings.Count(body, `"domain":`))
	}
}

func TestMetricsEscapesWorkerLabels(t *testing.T) {
	metadata := store.NewMemory()
	if err := metadata.RegisterWorker(&model.Worker{ID: "worker\"newline\n", Region: "region\\a", ConnectionState: "disconnected"}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	startWorkerMetrics(t, srv)
	requireMetricGauge(t, scrapeMetrics(t, srv), "dataflux_worker_connected", map[string]string{"worker_id": "worker\"newline\n", "region": "region\\a", "worker_url": "", "ip_address": ""}, 0)
}

func TestMetricsRetainsDisconnectedResourceSeries(t *testing.T) {
	metadata := store.NewMemory()
	if err := metadata.RegisterWorker(&model.Worker{ID: "worker-offline", Region: "region-a", ConnectionState: "disconnected"}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	srv.ResourceStore = resourceStore.NewStore()
	srv.ResourceStore.SetNegotiated("worker-offline", "epoch-1", true)
	srv.ResourceStore.SetConnected("worker-offline", "epoch-1", false)
	received := time.Now().UTC().Add(-10 * time.Second)
	if _, err := srv.ResourceStore.Accept("worker-offline", "epoch-1", &agentv1.ResourceMetrics{SchemaVersion: 2, ResourceSequence: 1, SampledAt: timestamppb.New(received)}, received); err != nil {
		t.Fatal(err)
	}
	startWorkerMetrics(t, srv)
	families := scrapeMetrics(t, srv)
	labels := map[string]string{"worker_id": "worker-offline", "region": "region-a", "worker_url": "", "ip_address": ""}
	requireMetricGauge(t, families, "dataflux_worker_connected", labels, 0)
	if findMetric(families["dataflux_worker_resource_sample_age_seconds"], labels).GetGauge().GetValue() < 10 {
		t.Fatal("disconnected sample age was lost")
	}
}

func TestWorkerSummaryReportsFilesystemPressureTrigger(t *testing.T) {
	metadata := store.NewMemory()
	srv := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	srv.ResourceStore = resourceStore.NewStore()
	srv.ResourceStore.SetNegotiated("node", "epoch", true)
	srv.ResourceStore.SetConnected("node", "epoch", true)
	total, available := uint64(100<<30), uint64(0)
	at := time.Unix(100, 0)
	for i := uint64(1); i <= 4; i++ {
		at = at.Add(5 * time.Second)
		m := &agentv1.ResourceMetrics{SchemaVersion: 2, ResourceSequence: i, SampledAt: timestamppb.New(at),
			Filesystems: []*agentv1.FilesystemMetrics{{Status: &agentv1.CollectionStatus{State: agentv1.CollectionState_COLLECTION_STATE_AVAILABLE}, MountPoint: "/data", TotalBytes: &total, AvailableBytes: &available}}}
		if ok, err := srv.ResourceStore.Accept("node", "epoch", m, at); !ok || err != nil {
			t.Fatal(err)
		}
	}
	summary := srv.workerResourceSummary(&model.Worker{ID: "node"}, at)
	if summary.PressureState != "critical" || len(summary.PressureReasons) != 2 {
		t.Fatalf("pressure summary: %+v", summary)
	}
	reason := summary.PressureReasons[0]
	if reason.Resource != "filesystem_available" || reason.MountPoint != "/data" || reason.AvailableBytes == nil || *reason.AvailableBytes != 0 || reason.ThresholdBytes != 15<<29 {
		t.Fatalf("reserve reason: %+v", reason)
	}
	if summary.PressureReasons[1].Resource != "filesystem_used" {
		t.Fatal("missing usage ratio trigger")
	}
}
