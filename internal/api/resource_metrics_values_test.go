package api

import (
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/model"
	resourceStore "github.com/microyahoo/dataflux/internal/resource"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func workerMetricSample(sequence uint64, at time.Time) *agentv1.ResourceMetrics {
	available := &agentv1.CollectionStatus{State: agentv1.CollectionState_COLLECTION_STATE_AVAILABLE}
	return &agentv1.ResourceMetrics{
		SchemaVersion: 2, ResourceSequence: sequence, SampledAt: timestamppb.New(at),
		Environment: agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER,
		ServiceCgroup: &agentv1.ResourceScopeMetrics{
			CpuStatus: available, MemoryStatus: available,
			Cpu:    &agentv1.CpuMetrics{UsageNanosecondsTotal: proto.Uint64(sequence * 4_000_000_000), CapacityCores: proto.Float64(1)},
			Memory: &agentv1.MemoryMetrics{WorkingSetBytes: proto.Uint64(95), LimitBytes: proto.Uint64(100), LimitKind: agentv1.LimitKind_LIMIT_KIND_FINITE},
		},
		Host: &agentv1.ResourceScopeMetrics{
			MemoryStatus: available, Memory: &agentv1.MemoryMetrics{CurrentBytes: proto.Uint64(90), TotalBytes: proto.Uint64(100)},
		},
		HostLoad: &agentv1.HostLoadMetrics{Status: available, Load1: proto.Float64(2)},
		BlockDevices: []*agentv1.BlockDeviceMetrics{
			{DeviceId: "disk-a", Status: available, IoTimeMillisecondsTotal: proto.Uint64(sequence * 2000)},
			{DeviceId: "disk-b", Status: available, IoTimeMillisecondsTotal: proto.Uint64(sequence * 2000)},
		},
		NetworkInterfaces: []*agentv1.NetworkInterfaceMetrics{{
			InterfaceId: "eth0", Status: available, ReceiveBytesTotal: proto.Uint64(sequence * 2500), TransmitBytesTotal: proto.Uint64(0), LinkSpeedBitsPerSecond: proto.Uint64(8000),
		}},
		Filesystems: []*agentv1.FilesystemMetrics{{Status: available, TotalBytes: proto.Uint64(100), AvailableBytes: proto.Uint64(25)}},
	}
}

func TestMetricsResourceValuesFollowLatestSample(t *testing.T) {
	for _, scenario := range []string{"idle", "missing", "unavailable", "counter reset"} {
		t.Run(scenario, func(t *testing.T) {
			metadata := store.NewMemory()
			if err := metadata.RegisterWorker(&model.Worker{ID: "worker-values", Region: "region-a", ConnectionState: "connected"}); err != nil {
				t.Fatal(err)
			}
			server := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
			server.ResourceStore = resourceStore.NewStore()
			server.ResourceStore.SetNegotiated("worker-values", "epoch", true)
			server.ResourceStore.SetConnected("worker-values", "epoch", true)
			accept := func(metrics *agentv1.ResourceMetrics) {
				t.Helper()
				accepted, err := server.ResourceStore.Accept("worker-values", "epoch", metrics, time.Now().UTC())
				if err != nil || !accepted {
					t.Fatalf("accept=%t err=%v", accepted, err)
				}
			}
			base := time.Now().UTC().Add(-10 * time.Second)
			accept(workerMetricSample(1, base))
			busy := workerMetricSample(2, base.Add(5*time.Second))
			busy.ServiceCgroup.Memory.CurrentBytes = proto.Uint64(99)
			busy.ServiceCgroup.Memory.CacheBytes = proto.Uint64(16)
			busy.Host.Memory.CacheBytes = proto.Uint64(0)
			busy.RcloneProcess = &agentv1.ResourceScopeMetrics{
				ProcessStatus: busy.ServiceCgroup.MemoryStatus,
				Process:       &agentv1.ProcessMetrics{ResidentMemoryBytes: proto.Uint64(42)},
			}
			accept(busy)
			startWorkerMetrics(t, server)
			labels := map[string]string{"worker_id": "worker-values", "region": "region-a", "worker_url": "", "ip_address": ""}
			families := scrapeMetrics(t, server)
			expected := map[string]float64{
				"cpu_usage_cores": .8, "cpu_capacity_cores": 1, "cpu_utilization_ratio": .8,
				"memory_utilization_ratio": .95, "host_memory_utilization_ratio": .9,
				"memory_usage_bytes": 95, "memory_capacity_bytes": 100,
				"service_memory_current_bytes": 99, "service_memory_working_set_bytes": 95,
				"service_memory_current_ratio": .99, "rclone_resident_memory_bytes": 42,
				"service_memory_cache_bytes": 16, "host_memory_cache_bytes": 0,
				"disk_busy_ratio": .4, "network_utilization_ratio": .5, "filesystem_max_used_ratio": .75, "host_load1": 2,
			}
			for name, value := range expected {
				requireMetricGauge(t, families, "dataflux_worker_"+name, labels, value)
			}
			server.StopMetrics()
			next := proto.Clone(busy).(*agentv1.ResourceMetrics)
			next.ResourceSequence = 3
			next.SampledAt = timestamppb.New(base.Add(10 * time.Second))
			switch scenario {
			case "missing":
				next.ServiceCgroup, next.Host, next.HostLoad, next.RcloneProcess = nil, nil, nil, nil
				next.BlockDevices, next.NetworkInterfaces, next.Filesystems = nil, nil, nil
			case "unavailable":
				unavailable := &agentv1.CollectionStatus{State: agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE}
				next.RcloneProcess.ProcessStatus = unavailable
				next.ServiceCgroup.CpuStatus, next.ServiceCgroup.MemoryStatus, next.Host.MemoryStatus, next.HostLoad.Status = unavailable, unavailable, unavailable, unavailable
				for _, device := range next.BlockDevices {
					device.Status = unavailable
				}
				next.NetworkInterfaces[0].Status, next.Filesystems[0].Status = unavailable, unavailable
			case "counter reset":
				next.ServiceCgroup.Cpu.UsageNanosecondsTotal = proto.Uint64(0)
				for _, device := range next.BlockDevices {
					device.IoTimeMillisecondsTotal = proto.Uint64(0)
				}
				next.NetworkInterfaces[0].ReceiveBytesTotal = proto.Uint64(0)
			}
			accept(next)
			startWorkerMetrics(t, server)
			families = scrapeMetrics(t, server)
			for name, value := range expected {
				rate := name == "cpu_usage_cores" || name == "cpu_utilization_ratio" || name == "disk_busy_ratio" || name == "network_utilization_ratio"
				if scenario == "missing" || scenario == "unavailable" || scenario == "counter reset" && (rate || name == "cpu_capacity_cores") {
					if metric := findMetric(families["dataflux_worker_"+name], labels); metric != nil {
						t.Errorf("%s retained invalid metric %s: %v", scenario, name, metric)
					}
					continue
				}
				if scenario == "idle" && rate {
					value = 0
				}
				requireMetricGauge(t, families, "dataflux_worker_"+name, labels, value)
			}
		})
	}
}

func TestWorkerMemoryWithoutServiceLimit(t *testing.T) {
	sample := workerMetricSample(1, time.Now())
	sample.Environment = agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_BARE_METAL
	sample.Host.Memory.CacheBytes = proto.Uint64(40)
	m := sample.ServiceCgroup.Memory
	m.CurrentBytes, m.WorkingSetBytes = proto.Uint64(12), nil
	m.LimitKind = agentv1.LimitKind_LIMIT_KIND_UNLIMITED
	observed := map[string]float64{}
	collectWorkerMemory(sample, func(name string, value float64, _ ...string) {
		observed[name] = value
	})
	if len(observed) != 2 || observed["host_memory_cache_bytes"] != 40 || observed["service_memory_current_bytes"] != 12 {
		t.Fatalf("expected independent service and host data without a fabricated limit, cache or RSS: %v", observed)
	}
}
