package resource

import (
	"math"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func sample(sequence uint64) *agentv1.ResourceMetrics {
	return &agentv1.ResourceMetrics{
		SchemaVersion:    2,
		ResourceSequence: sequence,
		SampledAt:        timestamppb.New(time.Unix(100, 0)),
	}
}

func observedSample(sequence uint64, at time.Time, cpuUsage, memory, oom uint64) *agentv1.ResourceMetrics {
	available := &agentv1.CollectionStatus{State: agentv1.CollectionState_COLLECTION_STATE_AVAILABLE, SampledAt: timestamppb.New(at)}
	capacity := 1.0
	limit := uint64(100)
	return &agentv1.ResourceMetrics{
		SchemaVersion: 2, ResourceSequence: sequence, SampledAt: timestamppb.New(at),
		ServiceCgroup: &agentv1.ResourceScopeMetrics{
			ScopeId: "worker", CpuStatus: available, Cpu: &agentv1.CpuMetrics{UsageNanosecondsTotal: &cpuUsage, CapacityCores: &capacity},
			MemoryStatus: available, Memory: &agentv1.MemoryMetrics{WorkingSetBytes: &memory, LimitKind: agentv1.LimitKind_LIMIT_KIND_FINITE, LimitBytes: &limit, OomTotal: &oom},
		},
	}
}

func bareMetalObservedSample(sequence uint64, at time.Time, cpuUsage, currentMemory uint64) *agentv1.ResourceMetrics {
	available := &agentv1.CollectionStatus{State: agentv1.CollectionState_COLLECTION_STATE_AVAILABLE, SampledAt: timestamppb.New(at)}
	capacity := 2.0
	totalMemory := uint64(100)
	return &agentv1.ResourceMetrics{
		SchemaVersion: 2, ResourceSequence: sequence, SampledAt: timestamppb.New(at),
		Environment: agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_BARE_METAL,
		CgroupMode:  agentv1.CgroupMode_CGROUP_MODE_NONE,
		Host: &agentv1.ResourceScopeMetrics{
			ScopeId: "host", CpuStatus: available, Cpu: &agentv1.CpuMetrics{UsageNanosecondsTotal: &cpuUsage, CapacityCores: &capacity},
			MemoryStatus: available, Memory: &agentv1.MemoryMetrics{CurrentBytes: &currentMemory, TotalBytes: &totalMemory, LimitKind: agentv1.LimitKind_LIMIT_KIND_UNLIMITED},
		},
	}
}

func TestStoreAcceptsGapsAndRejectsOlderSamples(t *testing.T) {
	store := NewStore()
	now := time.Unix(110, 0)
	if accepted, err := store.Accept("worker-1", "epoch-1", sample(1), now); err != nil || !accepted {
		t.Fatalf("first sample accepted=%t err=%v", accepted, err)
	}
	if accepted, err := store.Accept("worker-1", "epoch-1", sample(3), now.Add(time.Second)); err != nil || !accepted {
		t.Fatalf("gap sample accepted=%t err=%v", accepted, err)
	}
	if accepted, err := store.Accept("worker-1", "epoch-1", sample(2), now.Add(2*time.Second)); err != nil || accepted {
		t.Fatalf("older sample accepted=%t err=%v", accepted, err)
	}
	view, ok := store.Get("worker-1", now.Add(3*time.Second))
	if !ok || view.LastSequence != 3 || view.ResourceSequenceGap != 1 || view.SampleState != SampleFresh {
		t.Fatalf("view = %+v found=%t", view, ok)
	}
}

func TestStoreResetsSequenceGapBaselineOnEpochChange(t *testing.T) {
	store := NewStore()
	now := time.Unix(110, 0)
	if accepted, err := store.Accept("worker-1", "epoch-1", sample(100), now); err != nil || !accepted {
		t.Fatalf("first sample accepted=%t err=%v", accepted, err)
	}
	if accepted, err := store.Accept("worker-1", "epoch-1", sample(103), now.Add(time.Second)); err != nil || !accepted {
		t.Fatalf("gap sample accepted=%t err=%v", accepted, err)
	}
	view, ok := store.Get("worker-1", now.Add(2*time.Second))
	if !ok || view.ResourceSequenceGap != 2 {
		t.Fatalf("view before epoch reset = %+v found=%t", view, ok)
	}
	if accepted, err := store.Accept("worker-1", "epoch-2", sample(1000), now.Add(3*time.Second)); err != nil || !accepted {
		t.Fatalf("new epoch sample accepted=%t err=%v", accepted, err)
	}
	view, ok = store.Get("worker-1", now.Add(4*time.Second))
	if !ok || view.AgentEpoch != "epoch-2" || view.ResourceSequenceGap != 0 {
		t.Fatalf("view after epoch reset = %+v found=%t", view, ok)
	}
}

func TestStoreResetsSequenceOnEpochChange(t *testing.T) {
	store := NewStore()
	now := time.Unix(110, 0)
	_, _ = store.Accept("worker-1", "epoch-1", sample(9), now)
	accepted, err := store.Accept("worker-1", "epoch-2", sample(1), now)
	if err != nil || !accepted {
		t.Fatalf("new epoch accepted=%t err=%v", accepted, err)
	}
	view, _ := store.Get("worker-1", now)
	if view.AgentEpoch != "epoch-2" || view.LastSequence != 1 {
		t.Fatalf("view after epoch reset = %+v", view)
	}
}

func TestStoreDeleteRemovesWorkerObservationState(t *testing.T) {
	store := NewStore()
	if accepted, err := store.Accept("worker-1", "epoch-1", sample(1), time.Unix(100, 0)); err != nil || !accepted {
		t.Fatalf("sample accepted=%t err=%v", accepted, err)
	}
	store.Delete("worker-1")
	if _, ok := store.Get("worker-1", time.Unix(101, 0)); ok {
		t.Fatal("deleted Worker still has resource observation state")
	}
}

func TestStoreFreshnessUsesReceivedAt(t *testing.T) {
	store := NewStore()
	received := time.Unix(100, 0)
	_, _ = store.Accept("worker-1", "epoch-1", sample(1), received)
	for _, test := range []struct {
		age   time.Duration
		state SampleState
	}{
		{59 * time.Second, SampleFresh},
		{60 * time.Second, SampleFresh},
		{61 * time.Second, SampleAging},
		{5 * time.Minute, SampleAging},
		{5*time.Minute + time.Second, SampleStale},
	} {
		view, _ := store.Get("worker-1", received.Add(test.age))
		if view.SampleState != test.state {
			t.Errorf("age %s state=%s want=%s", test.age, view.SampleState, test.state)
		}
	}
}

func TestStoreDerivesAvailabilityCoverageAndPressureWithHysteresis(t *testing.T) {
	store := NewStore()
	base := time.Unix(100, 0)
	for sequence, usage := range []uint64{0, 5_000_000_000, 10_000_000_000, 15_000_000_000, 20_000_000_000} {
		accepted, err := store.Accept("worker-1", "epoch-1", observedSample(uint64(sequence+1), base.Add(time.Duration(sequence)*5*time.Second), usage, 20, 0), base.Add(time.Duration(sequence)*5*time.Second))
		if err != nil || !accepted {
			t.Fatalf("sample %d accepted=%t err=%v", sequence, accepted, err)
		}
	}
	view, _ := store.Get("worker-1", base.Add(20*time.Second))
	if view.AvailabilityState != AvailabilityComplete || view.CoverageState != CoveragePartial || view.PressureState != PressureCritical {
		t.Fatalf("derived view = %+v", view)
	}
	// The low signal first has to dilute the time-weighted window, then pass
	// the configured three-sample recovery confirmation. The old critical
	// points remain in the bounded window but do not pin state forever.
	for index, usage := range []uint64{20_500_000_000, 21_000_000_000, 21_500_000_000, 22_000_000_000, 22_500_000_000} {
		at := base.Add(time.Duration(index+5) * 5 * time.Second)
		if accepted, err := store.Accept("worker-1", "epoch-1", observedSample(uint64(index+6), at, usage, 20, 0), at); err != nil || !accepted {
			t.Fatalf("recovery sample %d accepted=%t err=%v", index, accepted, err)
		}
	}
	view, _ = store.Get("worker-1", base.Add(45*time.Second))
	if view.PressureState != PressureNormal {
		t.Fatalf("pressure did not recover: %+v", view)
	}
}

func TestStoreUsesHostScopeForBareMetalEffectiveResources(t *testing.T) {
	store := NewStore()
	base := time.Unix(100, 0)
	first := bareMetalObservedSample(1, base, 10_000_000_000, 40)
	second := bareMetalObservedSample(2, base.Add(5*time.Second), 15_000_000_000, 50)
	if accepted, err := store.Accept("bare-metal", "epoch-1", first, base); err != nil || !accepted {
		t.Fatalf("first sample accepted=%t err=%v", accepted, err)
	}
	if accepted, err := store.Accept("bare-metal", "epoch-1", second, base.Add(5*time.Second)); err != nil || !accepted {
		t.Fatalf("second sample accepted=%t err=%v", accepted, err)
	}
	view, ok := store.Get("bare-metal", base.Add(5*time.Second))
	if !ok || view.AvailabilityState != AvailabilityComplete {
		t.Fatalf("bare-metal availability=%s found=%t, want complete", view.AvailabilityState, ok)
	}
	if view.CPUUtilizationRatio == nil || math.Abs(*view.CPUUtilizationRatio-0.5) > 1e-9 {
		t.Fatalf("bare-metal cpu ratio=%v, want 0.5", view.CPUUtilizationRatio)
	}
	if view.MemoryUtilizationRatio == nil || math.Abs(*view.MemoryUtilizationRatio-0.5) > 1e-9 {
		t.Fatalf("bare-metal memory ratio=%v, want 0.5", view.MemoryUtilizationRatio)
	}
}

func TestStoreDoesNotUseHostCPUForContainerFallback(t *testing.T) {
	store := NewStore()
	base := time.Unix(100, 0)
	first := bareMetalObservedSample(1, base, 10_000_000_000, 40)
	second := bareMetalObservedSample(2, base.Add(5*time.Second), 15_000_000_000, 50)
	first.Environment = agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER
	first.CgroupMode = agentv1.CgroupMode_CGROUP_MODE_V2
	second.Environment = agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER
	second.CgroupMode = agentv1.CgroupMode_CGROUP_MODE_V2
	if accepted, err := store.Accept("container", "epoch-1", first, base); err != nil || !accepted {
		t.Fatalf("first sample accepted=%t err=%v", accepted, err)
	}
	if accepted, err := store.Accept("container", "epoch-1", second, base.Add(5*time.Second)); err != nil || !accepted {
		t.Fatalf("second sample accepted=%t err=%v", accepted, err)
	}
	view, ok := store.Get("container", base.Add(5*time.Second))
	if !ok || view.CPUUtilizationRatio != nil || view.AvailabilityState != AvailabilityUnavailable {
		t.Fatalf("container host fallback leaked into view=%+v found=%t", view, ok)
	}
}

func TestStoreDerivesPerDeviceBusyRatio(t *testing.T) {
	store := NewStore()
	firstAt := time.Unix(100, 0)
	available := &agentv1.CollectionStatus{State: agentv1.CollectionState_COLLECTION_STATE_AVAILABLE, SampledAt: timestamppb.New(firstAt)}
	firstIO := uint64(100)
	secondIO := uint64(1100)
	firstOps, secondOps := uint64(10), uint64(20)
	firstReadBytes, secondReadBytes := uint64(1024), uint64(6144)
	firstWriteBytes, secondWriteBytes := uint64(2048), uint64(10248)
	first := observedSample(1, firstAt, 0, 1, 0)
	first.BlockDevices = []*agentv1.BlockDeviceMetrics{{Status: available, DeviceId: "8:0", IoTimeMillisecondsTotal: &firstIO, ReadBytesTotal: &firstReadBytes, WriteBytesTotal: &firstWriteBytes, ReadOpsTotal: &firstOps}}
	secondAt := firstAt.Add(5 * time.Second)
	second := observedSample(2, secondAt, 1, 1, 0)
	second.BlockDevices = []*agentv1.BlockDeviceMetrics{{Status: available, DeviceId: "8:0", IoTimeMillisecondsTotal: &secondIO, ReadBytesTotal: &secondReadBytes, WriteBytesTotal: &secondWriteBytes, ReadOpsTotal: &secondOps}}
	if accepted, err := store.Accept("worker-1", "epoch-1", first, firstAt); err != nil || !accepted {
		t.Fatalf("first sample accepted=%t err=%v", accepted, err)
	}
	if accepted, err := store.Accept("worker-1", "epoch-1", second, secondAt); err != nil || !accepted {
		t.Fatalf("second sample accepted=%t err=%v", accepted, err)
	}
	view, ok := store.Get("worker-1", secondAt)
	if !ok || view.BlockDeviceBusyRatios["8:0"] != 0.2 {
		t.Fatalf("per-device busy ratios = %+v found=%t", view.BlockDeviceBusyRatios, ok)
	}
	rate, ok := view.BlockDeviceRates["8:0"]
	if !ok || rate.ReadBytesPerSecond == nil || rate.WriteBytesPerSecond == nil || rate.ReadIOPS == nil {
		t.Fatalf("per-device rates = %+v found=%t", view.BlockDeviceRates, ok)
	}
	if *rate.ReadBytesPerSecond != 1024 || *rate.WriteBytesPerSecond != 1640 || *rate.ReadIOPS != 2 {
		t.Fatalf("per-device rates = %+v", rate)
	}
}

func TestStoreDerivesRcloneCPUAndNetworkPacketLossRates(t *testing.T) {
	store := NewStore()
	firstAt := time.Unix(100, 0)
	first := observedSample(1, firstAt, 0, 1, 0)
	secondAt := firstAt.Add(5 * time.Second)
	second := observedSample(2, secondAt, 1_000_000_000, 1, 0)
	firstRcloneCPU := uint64(1_000_000_000)
	secondRcloneCPU := uint64(1_100_000_000)
	firstReceivePackets, secondReceivePackets := uint64(100), uint64(200)
	firstReceiveDrops, secondReceiveDrops := uint64(2), uint64(3)
	firstTransmitPackets, secondTransmitPackets := uint64(100), uint64(200)
	firstTransmitDrops, secondTransmitDrops := uint64(0), uint64(2)
	firstReceiveBytes, secondReceiveBytes := uint64(1000), uint64(6000)
	firstTransmitBytes, secondTransmitBytes := uint64(2000), uint64(12000)
	first.NetworkInterfaces = []*agentv1.NetworkInterfaceMetrics{{
		Status:      first.ServiceCgroup.CpuStatus,
		InterfaceId: "eth0", ReceiveBytesTotal: &firstReceiveBytes, ReceivePacketsTotal: &firstReceivePackets, ReceiveDropsTotal: &firstReceiveDrops,
		TransmitBytesTotal: &firstTransmitBytes, TransmitPacketsTotal: &firstTransmitPackets, TransmitDropsTotal: &firstTransmitDrops,
	}}
	second.NetworkInterfaces = []*agentv1.NetworkInterfaceMetrics{{
		Status:      second.ServiceCgroup.CpuStatus,
		InterfaceId: "eth0", ReceiveBytesTotal: &secondReceiveBytes, ReceivePacketsTotal: &secondReceivePackets, ReceiveDropsTotal: &secondReceiveDrops,
		TransmitBytesTotal: &secondTransmitBytes, TransmitPacketsTotal: &secondTransmitPackets, TransmitDropsTotal: &secondTransmitDrops,
	}}
	first.RcloneProcess = &agentv1.ResourceScopeMetrics{ProcessStatus: first.ServiceCgroup.CpuStatus, Process: &agentv1.ProcessMetrics{CpuUsageNanosecondsTotal: &firstRcloneCPU}}
	second.RcloneProcess = &agentv1.ResourceScopeMetrics{ProcessStatus: second.ServiceCgroup.CpuStatus, Process: &agentv1.ProcessMetrics{CpuUsageNanosecondsTotal: &secondRcloneCPU}}

	if accepted, err := store.Accept("worker-1", "epoch-1", first, firstAt); err != nil || !accepted {
		t.Fatalf("first sample accepted=%t err=%v", accepted, err)
	}
	if accepted, err := store.Accept("worker-1", "epoch-1", second, secondAt); err != nil || !accepted {
		t.Fatalf("second sample accepted=%t err=%v", accepted, err)
	}
	view, ok := store.Get("worker-1", secondAt)
	if !ok || view.RcloneCPUUsageCores == nil || math.Abs(*view.RcloneCPUUsageCores-0.02) > 1e-9 {
		t.Fatalf("rclone cpu usage = %v found=%t, want 0.02 cores", view.RcloneCPUUsageCores, ok)
	}
	if view.ServiceCPUUsageCores == nil || math.Abs(*view.ServiceCPUUsageCores-0.2) > 1e-9 {
		t.Fatalf("service cpu usage = %v, want 0.2 cores", view.ServiceCPUUsageCores)
	}
	loss, ok := view.NetworkPacketLossRates["eth0"]
	if !ok || loss.Receive == nil || loss.Transmit == nil {
		t.Fatalf("network packet loss rates = %+v found=%t", view.NetworkPacketLossRates, ok)
	}
	if math.Abs(*loss.Receive-1.0/101.0) > 1e-9 || math.Abs(*loss.Transmit-2.0/102.0) > 1e-9 {
		t.Fatalf("network packet loss rates = %+v", loss)
	}
	rate, ok := view.NetworkInterfaceRates["eth0"]
	if !ok || rate.ReceiveBytesPerSecond == nil || rate.TransmitBytesPerSecond == nil || rate.ReceivePacketsPerSecond == nil || rate.TransmitPacketsPerSecond == nil {
		t.Fatalf("network interface rates = %+v found=%t", view.NetworkInterfaceRates, ok)
	}
	if *rate.ReceiveBytesPerSecond != 1000 || *rate.TransmitBytesPerSecond != 2000 || *rate.ReceivePacketsPerSecond != 20 || *rate.TransmitPacketsPerSecond != 20 {
		t.Fatalf("network interface rates = %+v", rate)
	}
}

func TestStoreRejectsInvalidV2SampleBounds(t *testing.T) {
	store := NewStore()
	invalid := sample(1)
	invalid.ConfiguredSampleIntervalMilliseconds = 1000
	if accepted, err := store.Accept("worker-1", "epoch-1", invalid, time.Now()); accepted || err == nil {
		t.Fatalf("invalid interval accepted=%t err=%v", accepted, err)
	}
	invalid = sample(1)
	invalid.ServiceCgroup = &agentv1.ResourceScopeMetrics{Cpu: &agentv1.CpuMetrics{CapacityCores: float64PtrForTest(1)}}
	invalid.ServiceCgroup.Cpu.Pressure = &agentv1.PressureMetrics{SomeAvg10: float64PtrForTest(1)}
	// NaN is constructed explicitly because protobuf decoding must never allow
	// it to reach a pressure or rate calculation.
	invalid.ServiceCgroup.Cpu.Pressure.SomeAvg10 = float64PtrForTest(math.NaN())
	if accepted, err := store.Accept("worker-1", "epoch-1", invalid, time.Now()); accepted || err == nil {
		t.Fatalf("invalid float accepted=%t err=%v", accepted, err)
	}
}

func TestStoreIgnoresInvalidFilesystemWhenDerivingMinimumAvailable(t *testing.T) {
	store := NewStore()
	base := time.Unix(100, 0)
	available := &agentv1.CollectionStatus{State: agentv1.CollectionState_COLLECTION_STATE_AVAILABLE, SampledAt: timestamppb.New(base)}
	first := observedSample(1, base, 0, 10, 0)
	first.Filesystems = []*agentv1.FilesystemMetrics{
		{Status: &agentv1.CollectionStatus{State: agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE}, TotalBytes: uint64PtrForTest(100), AvailableBytes: uint64PtrForTest(0)},
		{Status: available, TotalBytes: uint64PtrForTest(100), AvailableBytes: uint64PtrForTest(80)},
	}
	second := proto.Clone(first).(*agentv1.ResourceMetrics)
	second.ResourceSequence = 2
	second.SampledAt = timestamppb.New(base.Add(5 * time.Second))
	second.Filesystems[1].AvailableBytes = uint64PtrForTest(70)
	if _, err := store.Accept("worker-1", "epoch-1", first, base); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Accept("worker-1", "epoch-1", second, base.Add(5*time.Second)); err != nil {
		t.Fatal(err)
	}
	view, _ := store.Get("worker-1", base.Add(5*time.Second))
	if view.FilesystemMinAvailableBytes == nil || *view.FilesystemMinAvailableBytes != 70 {
		t.Fatalf("minimum available = %v, want 70", view.FilesystemMinAvailableBytes)
	}
}

func float64PtrForTest(value float64) *float64 { return &value }
func uint64PtrForTest(value uint64) *uint64    { return &value }

func TestFilesystemReservePerVolume(t *testing.T) {
	const mib = 1 << 20
	const gib = 1 << 30
	for _, tc := range []struct {
		name             string
		total, available uint64
		want             PressureState
	}{
		{"small volume", 960 * mib, 565 * mib, PressureNormal},
		{"high usage", 960 * mib, 85 * mib, PressureHigh},
		{"exactly 7.5 percent", 960 * mib, 72 * mib, PressureHigh},
		{"below 7.5 percent", 960 * mib, 72*mib - 1, PressureCritical},
		{"large volume capped at 10 GiB", 1024 * gib, 70 * gib, PressureHigh},
		{"exactly 10 GiB", 140 * gib, 10 * gib, PressureHigh},
		{"below 10 GiB", 140 * gib, 10*gib - 1, PressureCritical},
		{"percentage still critical", 500 * gib, 20 * gib, PressureCritical},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := NewStore()
			at := time.Unix(100, 0)
			sampleVolume := func(i, available uint64) PressureState {
				t.Helper()
				at = at.Add(5 * time.Second)
				m := observedSample(i, at, 0, 10, 0)
				status := m.ServiceCgroup.MemoryStatus
				m.Filesystems = []*agentv1.FilesystemMetrics{
					{Status: status, MountPoint: "/data", TotalBytes: uint64PtrForTest(tc.total), AvailableBytes: uint64PtrForTest(available)},
					{Status: status, MountPoint: "/boot", TotalBytes: uint64PtrForTest(100 * mib), AvailableBytes: uint64PtrForTest(60 * mib)},
				}
				if ok, err := store.Accept("worker", "epoch", m, at); err != nil || !ok {
					t.Fatalf("accepted=%v err=%v", ok, err)
				}
				view, _ := store.Get("worker", at)
				if view.FilesystemMinAvailableBytes == nil || *view.FilesystemMinAvailableBytes != 60*mib {
					t.Fatal("reported minimum must include boot volumes")
				}
				return view.PressureState
			}
			var got PressureState
			for i := uint64(1); i <= 6; i++ {
				got = sampleVolume(i, tc.available)
			}
			if got != tc.want {
				t.Fatalf("pressure=%v want %v", got, tc.want)
			}
			for i := uint64(7); i <= 22; i++ {
				got = sampleVolume(i, tc.total/2)
			}
			if got != PressureNormal {
				t.Fatalf("pressure after recovery=%v", got)
			}
		})
	}
}

func TestPressureConfirmationsMustBeConsecutive(t *testing.T) {
	v := storedView{config: DefaultConfig()}
	v.config.CriticalConfirmSamples = 2
	step := func(level int, low bool, want PressureState) {
		t.Helper()
		v.applyPressureCandidate(level, low, nil)
		if v.PressureState != want {
			t.Fatalf("candidate=%d low=%v got %s want %s", level, low, v.PressureState, want)
		}
	}
	step(0, true, PressureNormal)
	step(1, false, PressureNormal)
	step(0, true, PressureNormal)
	step(1, false, PressureNormal)
	step(2, false, PressureNormal)
	step(2, false, PressureCritical)
	step(0, true, PressureRecovering)
	step(1, false, PressureCritical)
	step(0, true, PressureRecovering)
	step(0, false, PressureCritical)
	step(0, true, PressureRecovering)
	step(0, true, PressureRecovering)
	step(0, true, PressureNormal)
	v.config.RecoveryConfirmSamples = 1
	step(1, false, PressureNormal)
	step(1, false, PressureHigh)
	step(0, true, PressureNormal)
}

func TestInvalidIntervalDoesNotConfirmPreviousPoint(t *testing.T) {
	store := NewStore()
	at := time.Unix(100, 0)
	for i, delta := range []int{0, 5, 5, 5, 1} {
		at = at.Add(time.Duration(delta) * time.Second)
		if ok, err := store.Accept("node", "epoch", observedSample(uint64(i+1), at, 0, 90, 0), at); !ok || err != nil {
			t.Fatal(err)
		}
	}
	view, _ := store.Get("node", at)
	if view.PressureState != PressureUnknown || view.WindowValidDurationSeconds != 0 {
		t.Fatalf("reused previous point: %+v", view)
	}
}
