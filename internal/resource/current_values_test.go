package resource

import (
	"math"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func completeResourceSample(sequence uint64, at time.Time) *agentv1.ResourceMetrics {
	metrics := observedSample(sequence, at, (sequence-1)*4_000_000_000, 20, 0)
	available := metrics.ServiceCgroup.CpuStatus
	metrics.ServiceCgroup.Cpu.PeriodsTotal = uint64PtrForTest(sequence * 100)
	metrics.ServiceCgroup.Cpu.ThrottledPeriodsTotal = uint64PtrForTest(sequence)
	metrics.Host = bareMetalObservedSample(sequence, at, 0, 30).Host
	metrics.RcloneProcess = &agentv1.ResourceScopeMetrics{ProcessStatus: available, Process: &agentv1.ProcessMetrics{CpuUsageNanosecondsTotal: uint64PtrForTest(sequence * 100_000_000)}}
	metrics.HostLoad = &agentv1.HostLoadMetrics{Status: available, Load1: float64PtrForTest(1.25), Load5: float64PtrForTest(0.75), Load15: float64PtrForTest(0.5)}
	metrics.BlockDevices = []*agentv1.BlockDeviceMetrics{{
		Status: available, DeviceId: "disk-a", IoTimeMillisecondsTotal: uint64PtrForTest((sequence - 1) * 2000),
		ReadBytesTotal: uint64PtrForTest(sequence * 100), WriteBytesTotal: uint64PtrForTest(sequence * 200),
		ReadOpsTotal: uint64PtrForTest(sequence * 10), WriteOpsTotal: uint64PtrForTest(sequence * 20),
	}}
	metrics.NetworkInterfaces = []*agentv1.NetworkInterfaceMetrics{{
		Status: available, InterfaceId: "eth0", ReceiveBytesTotal: uint64PtrForTest((sequence - 1) * 2500), TransmitBytesTotal: uint64PtrForTest(0), LinkSpeedBitsPerSecond: uint64PtrForTest(8000),
		ReceivePacketsTotal: uint64PtrForTest(sequence * 100), TransmitPacketsTotal: uint64PtrForTest(sequence * 100), ReceiveDropsTotal: uint64PtrForTest(sequence), TransmitDropsTotal: uint64PtrForTest(sequence),
	}}
	metrics.Filesystems = []*agentv1.FilesystemMetrics{{Status: available, TotalBytes: uint64PtrForTest(100 << 30), AvailableBytes: uint64PtrForTest(80 << 30)}}
	return metrics
}

func acceptResourceView(t *testing.T, store *Store, epoch string, metrics *agentv1.ResourceMetrics) View {
	t.Helper()
	at := metrics.GetSampledAt().AsTime()
	accepted, err := store.Accept("worker-1", epoch, metrics, at)
	if err != nil || !accepted {
		t.Fatalf("accept=%t err=%v", accepted, err)
	}
	view, found := store.Get("worker-1", at)
	if !found {
		t.Fatal("worker view missing")
	}
	return view
}

func requireResourceValue(t *testing.T, name string, actual *float64, expected float64) {
	t.Helper()
	if actual == nil || math.Abs(*actual-expected) > 1e-9 {
		t.Fatalf("%s=%v, want %g", name, actual, expected)
	}
}

func rateValues(view View) map[string]*float64 {
	return map[string]*float64{
		"cpu_usage": view.CPUUsageCores, "cpu_capacity": view.CPUCapacityCores, "cpu_ratio": view.CPUUtilizationRatio, "cpu_throttled": view.CPUThrottledRatio,
		"service_usage": view.ServiceCPUUsageCores, "service_capacity": view.ServiceCPUCapacityCores, "service_ratio": view.ServiceCPUUtilizationRatio,
		"rclone_cpu": view.RcloneCPUUsageCores, "disk_busy": view.DiskBusyRatio, "network_busy": view.NetworkUtilizationRatio,
	}
}

func requireUnknownRates(t *testing.T, view View) {
	t.Helper()
	for name, value := range rateValues(view) {
		if value != nil {
			t.Errorf("%s retained value %g", name, *value)
		}
	}
}

func TestCurrentResourceIdleValuesReplaceBusyValues(t *testing.T) {
	store := NewStore()
	base := time.Unix(100, 0)
	acceptResourceView(t, store, "epoch", completeResourceSample(1, base))
	busy := completeResourceSample(2, base.Add(5*time.Second))
	previous := acceptResourceView(t, store, "epoch", busy)
	requireResourceValue(t, "disk", previous.DiskBusyRatio, .4)
	requireResourceValue(t, "network", previous.NetworkUtilizationRatio, .5)
	idle := proto.Clone(busy).(*agentv1.ResourceMetrics)
	idle.ResourceSequence = 3
	idle.SampledAt = timestamppb.New(base.Add(10 * time.Second))
	idle.ServiceCgroup.Cpu.PeriodsTotal = uint64PtrForTest(300)
	view := acceptResourceView(t, store, "epoch", idle)
	for name, value := range rateValues(view) {
		if name == "cpu_capacity" || name == "service_capacity" {
			continue
		}
		requireResourceValue(t, name, value, 0)
	}
	requireResourceValue(t, "disk_read", view.BlockDeviceRates["disk-a"].ReadBytesPerSecond, 0)
	requireResourceValue(t, "network_receive", view.NetworkInterfaceRates["eth0"].ReceiveBytesPerSecond, 0)
	if ratio, found := view.NetworkInterfaceUtilizationRatios["eth0"]; !found || ratio != 0 {
		t.Fatal("idle network did not produce an explicit zero")
	}
	if ratio, found := view.BlockDeviceBusyRatios["disk-a"]; !found || ratio != 0 {
		t.Fatal("idle disk did not produce an explicit zero")
	}
	point := store.workers["worker-1"].points[1]
	requireResourceValue(t, "point_disk", point.diskBusyRatio, 0)
	requireResourceValue(t, "point_network", point.networkUtilizationRatio, 0)
	requireResourceValue(t, "previous_disk", previous.DiskBusyRatio, .4)
	if previous.BlockDeviceBusyRatios["disk-a"] != .4 {
		t.Fatal("new sample mutated a previous view")
	}
	if previous.NetworkInterfaceUtilizationRatios["eth0"] != .5 {
		t.Fatal("new sample mutated previous network utilization")
	}
}

func TestCurrentResourceMissingValuesInvalidateAllFields(t *testing.T) {
	tests := []struct {
		name   string
		modify func(*agentv1.ResourceMetrics)
	}{
		{"missing payloads", func(metrics *agentv1.ResourceMetrics) {
			metrics.ServiceCgroup, metrics.Host, metrics.RcloneProcess, metrics.HostLoad = nil, nil, nil, nil
			metrics.BlockDevices, metrics.NetworkInterfaces, metrics.Filesystems = nil, nil, nil
		}},
		{"missing optional values", func(metrics *agentv1.ResourceMetrics) {
			metrics.ServiceCgroup.Cpu = &agentv1.CpuMetrics{}
			metrics.ServiceCgroup.Memory.WorkingSetBytes = nil
			metrics.Host.Memory.CurrentBytes = nil
			metrics.RcloneProcess.Process = &agentv1.ProcessMetrics{}
			metrics.HostLoad = &agentv1.HostLoadMetrics{Status: metrics.HostLoad.Status}
			metrics.BlockDevices = []*agentv1.BlockDeviceMetrics{{DeviceId: "disk-a", Status: metrics.BlockDevices[0].Status}}
			metrics.NetworkInterfaces = []*agentv1.NetworkInterfaceMetrics{{InterfaceId: "eth0", Status: metrics.NetworkInterfaces[0].Status, LinkSpeedBitsPerSecond: uint64PtrForTest(8000)}}
			metrics.Filesystems[0].AvailableBytes = nil
		}},
	}
	for _, state := range []agentv1.CollectionState{agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE, agentv1.CollectionState_COLLECTION_STATE_NOT_APPLICABLE, agentv1.CollectionState_COLLECTION_STATE_UNSPECIFIED} {
		tests = append(tests, struct {
			name   string
			modify func(*agentv1.ResourceMetrics)
		}{state.String(), func(metrics *agentv1.ResourceMetrics) {
			for _, scope := range []*agentv1.ResourceScopeMetrics{metrics.ServiceCgroup, metrics.Host, metrics.RcloneProcess} {
				scope.CpuStatus, scope.MemoryStatus, scope.ProcessStatus = &agentv1.CollectionStatus{State: state}, &agentv1.CollectionStatus{State: state}, &agentv1.CollectionStatus{State: state}
			}
			metrics.HostLoad.Status = &agentv1.CollectionStatus{State: state}
			metrics.BlockDevices[0].Status, metrics.NetworkInterfaces[0].Status, metrics.Filesystems[0].Status = &agentv1.CollectionStatus{State: state}, &agentv1.CollectionStatus{State: state}, &agentv1.CollectionStatus{State: state}
		}})
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := NewStore()
			base := time.Unix(100, 0)
			acceptResourceView(t, store, "epoch", completeResourceSample(1, base))
			acceptResourceView(t, store, "epoch", completeResourceSample(2, base.Add(5*time.Second)))
			missing := completeResourceSample(3, base.Add(10*time.Second))
			test.modify(missing)
			view := acceptResourceView(t, store, "epoch", missing)
			requireUnknownRates(t, view)
			for name, value := range map[string]*float64{"memory": view.MemoryUtilizationRatio, "memory_usage": view.MemoryUsageBytes, "memory_capacity": view.MemoryCapacityBytes, "host_memory": view.HostMemoryUtilizationRatio, "filesystem": view.FilesystemMaxUsedRatio, "load1": view.HostLoad1, "load5": view.HostLoad5, "load15": view.HostLoad15} {
				if value != nil {
					t.Errorf("%s retained %g", name, *value)
				}
			}
			if view.FilesystemMinAvailableBytes != nil || len(view.BlockDeviceBusyRatios)+len(view.BlockDeviceRates)+len(view.NetworkInterfaceRates)+len(view.NetworkPacketLossRates)+len(view.NetworkInterfaceUtilizationRatios) != 0 {
				t.Fatal("missing sample retained device or filesystem values")
			}
		})
	}
}

func TestCurrentResourceInvalidIntervalAndGenerationPreserveInstantValues(t *testing.T) {
	for _, name := range []string{"first sample", "short interval", "long interval", "same timestamp", "backward timestamp", "topology", "epoch"} {
		t.Run(name, func(t *testing.T) {
			store := NewStore()
			base := time.Unix(100, 0)
			if name != "first sample" {
				acceptResourceView(t, store, "epoch", completeResourceSample(1, base))
				acceptResourceView(t, store, "epoch", completeResourceSample(2, base.Add(5*time.Second)))
			}
			metrics := completeResourceSample(3, base.Add(10*time.Second))
			epoch := "epoch"
			switch name {
			case "short interval":
				metrics.SampledAt = timestamppb.New(base.Add(6 * time.Second))
			case "long interval":
				metrics.SampledAt = timestamppb.New(base.Add(36 * time.Second))
			case "same timestamp":
				metrics.SampledAt = timestamppb.New(base.Add(5 * time.Second))
			case "backward timestamp":
				metrics.SampledAt = timestamppb.New(base.Add(4 * time.Second))
			case "topology":
				metrics.TopologyGeneration = "new-topology"
			case "epoch":
				epoch = "new-epoch"
			}
			metrics.ServiceCgroup.Memory.WorkingSetBytes = uint64PtrForTest(30)
			view := acceptResourceView(t, store, epoch, metrics)
			requireUnknownRates(t, view)
			requireResourceValue(t, "memory", view.MemoryUtilizationRatio, .3)
			requireResourceValue(t, "host_memory", view.HostMemoryUtilizationRatio, .3)
			requireResourceValue(t, "filesystem", view.FilesystemMaxUsedRatio, .2)
			requireResourceValue(t, "load", view.HostLoad1, 1.25)
			if len(view.BlockDeviceBusyRatios)+len(view.BlockDeviceRates)+len(view.NetworkInterfaceRates)+len(view.NetworkPacketLossRates)+len(view.NetworkInterfaceUtilizationRatios) != 0 {
				t.Fatal("invalid interval retained per-device rates")
			}
		})
	}
}

func TestCurrentResourceCounterResetAndInvalidBaseline(t *testing.T) {
	for _, invalid := range []string{"reset", "missing baseline", "unavailable baseline"} {
		t.Run(invalid, func(t *testing.T) {
			store := NewStore()
			base := time.Unix(100, 0)
			first := completeResourceSample(1, base)
			second := completeResourceSample(2, base.Add(5*time.Second))
			if invalid == "missing baseline" {
				first.ServiceCgroup.Cpu.UsageNanosecondsTotal = nil
				first.RcloneProcess.Process.CpuUsageNanosecondsTotal = nil
				first.BlockDevices[0].IoTimeMillisecondsTotal = nil
				first.NetworkInterfaces[0].ReceiveBytesTotal = nil
			}
			if invalid == "unavailable baseline" {
				unavailable := &agentv1.CollectionStatus{State: agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE}
				first.ServiceCgroup.CpuStatus, first.RcloneProcess.ProcessStatus = unavailable, unavailable
				first.BlockDevices[0].Status, first.NetworkInterfaces[0].Status = unavailable, unavailable
			}
			acceptResourceView(t, store, "epoch", first)
			view := acceptResourceView(t, store, "epoch", second)
			if invalid == "reset" {
				reset := completeResourceSample(1, base.Add(10*time.Second))
				reset.ResourceSequence = 3
				view = acceptResourceView(t, store, "epoch", reset)
			}
			requireUnknownRates(t, view)
			requireResourceValue(t, "memory", view.MemoryUtilizationRatio, .2)
		})
	}
}

func TestCurrentResourceDeviceMaximumAndUnavailableDevices(t *testing.T) {
	for _, test := range []struct {
		name     string
		io       uint64
		state    agentv1.CollectionState
		expected float64
	}{
		{"equal devices", 2000, agentv1.CollectionState_COLLECTION_STATE_AVAILABLE, .4},
		{"busier device", 3500, agentv1.CollectionState_COLLECTION_STATE_AVAILABLE, .7},
		{"unavailable busier device", 5000, agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE, .4},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := NewStore()
			base := time.Unix(100, 0)
			first := completeResourceSample(1, base)
			second := completeResourceSample(2, base.Add(5*time.Second))
			status := &agentv1.CollectionStatus{State: test.state}
			first.BlockDevices = append(first.BlockDevices, &agentv1.BlockDeviceMetrics{DeviceId: "disk-b", Status: status, IoTimeMillisecondsTotal: uint64PtrForTest(0)})
			second.BlockDevices = append(second.BlockDevices, &agentv1.BlockDeviceMetrics{DeviceId: "disk-b", Status: status, IoTimeMillisecondsTotal: uint64PtrForTest(test.io)})
			acceptResourceView(t, store, "epoch", first)
			view := acceptResourceView(t, store, "epoch", second)
			requireResourceValue(t, "disk", view.DiskBusyRatio, test.expected)
			requireResourceValue(t, "point_disk", store.workers["worker-1"].points[0].diskBusyRatio, test.expected)
		})
	}
}

func TestCurrentResourceIdleSamplesAllowPressureRecovery(t *testing.T) {
	for _, domain := range []string{"disk", "network"} {
		t.Run(domain, func(t *testing.T) {
			store := NewStore()
			base := time.Unix(100, 0)
			for sequence := uint64(1); sequence <= 13; sequence++ {
				metrics := completeResourceSample(sequence, base.Add(time.Duration(sequence-1)*5*time.Second))
				metrics.ServiceCgroup.Cpu.UsageNanosecondsTotal = uint64PtrForTest(sequence * 100_000_000)
				metrics.BlockDevices[0].IoTimeMillisecondsTotal = uint64PtrForTest(0)
				metrics.NetworkInterfaces[0].ReceiveBytesTotal = uint64PtrForTest(0)
				busyIntervals := min(sequence-1, 4)
				if domain == "disk" {
					metrics.BlockDevices[0].IoTimeMillisecondsTotal = uint64PtrForTest(busyIntervals * 5000)
				}
				if domain == "network" {
					metrics.NetworkInterfaces[0].ReceiveBytesTotal = uint64PtrForTest(busyIntervals * 5000)
				}
				view := acceptResourceView(t, store, "epoch", metrics)
				if sequence == 5 && view.PressureState != PressureCritical {
					t.Fatalf("busy pressure=%s", view.PressureState)
				}
				if sequence == 13 && view.PressureState != PressureNormal {
					t.Fatalf("idle pressure=%s", view.PressureState)
				}
			}
		})
	}
}

func TestCurrentResourceNetworkMissingInputsAndRecovery(t *testing.T) {
	for _, missing := range []string{"receive", "transmit", "link speed"} {
		t.Run(missing, func(t *testing.T) {
			store := NewStore()
			base := time.Unix(100, 0)
			acceptResourceView(t, store, "epoch", completeResourceSample(1, base))
			acceptResourceView(t, store, "epoch", completeResourceSample(2, base.Add(5*time.Second)))
			incomplete := completeResourceSample(3, base.Add(10*time.Second))
			switch missing {
			case "receive":
				incomplete.NetworkInterfaces[0].ReceiveBytesTotal = nil
			case "transmit":
				incomplete.NetworkInterfaces[0].TransmitBytesTotal = nil
			case "link speed":
				incomplete.NetworkInterfaces[0].LinkSpeedBitsPerSecond = nil
			}
			view := acceptResourceView(t, store, "epoch", incomplete)
			if view.NetworkUtilizationRatio != nil {
				t.Fatal("missing network input retained utilization")
			}
			if len(view.NetworkInterfaceUtilizationRatios) != 0 {
				t.Fatal("missing network input retained per-interface utilization")
			}
			rates := view.NetworkInterfaceRates["eth0"]
			if missing != "receive" {
				requireResourceValue(t, "receive rate", rates.ReceiveBytesPerSecond, 500)
			}
			if missing != "transmit" {
				requireResourceValue(t, "transmit rate", rates.TransmitBytesPerSecond, 0)
			}
			view = acceptResourceView(t, store, "epoch", completeResourceSample(4, base.Add(15*time.Second)))
			if missing == "link speed" {
				requireResourceValue(t, "restored link speed", view.NetworkUtilizationRatio, .5)
			} else if view.NetworkUtilizationRatio != nil {
				t.Fatal("incomplete previous counters produced utilization")
			}
			view = acceptResourceView(t, store, "epoch", completeResourceSample(5, base.Add(20*time.Second)))
			requireResourceValue(t, "recovered utilization", view.NetworkUtilizationRatio, .5)
		})
	}
}
