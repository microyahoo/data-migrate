package resource

import (
	"fmt"
	"math"
	"slices"
	"sort"
	"sync"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/resource/filesystem"
	"google.golang.org/protobuf/proto"
)

type SampleState string

const (
	SampleMissing SampleState = "missing"
	SampleFresh   SampleState = "fresh"
	SampleAging   SampleState = "aging"
	SampleStale   SampleState = "stale"
)

type AvailabilityState string

const (
	AvailabilityComplete    AvailabilityState = "complete"
	AvailabilityPartial     AvailabilityState = "partial"
	AvailabilityUnavailable AvailabilityState = "unavailable"
)

type CoverageState string

const (
	CoverageInsufficient CoverageState = "insufficient"
	CoveragePartial      CoverageState = "partial"
	CoverageSufficient   CoverageState = "sufficient"
	CoverageComplete     CoverageState = "complete"
)

type PressureState string

const (
	PressureUnknown    PressureState = "unknown"
	PressureNormal     PressureState = "normal"
	PressureHigh       PressureState = "high"
	PressureCritical   PressureState = "critical"
	PressureRecovering PressureState = "recovering"
)

type Config struct {
	Window                        time.Duration
	AgingAfter                    time.Duration
	StaleAfter                    time.Duration
	Retention                     time.Duration
	MinSupportedSampleInterval    time.Duration
	MaxSupportedSampleInterval    time.Duration
	MaxSamplesPerWorker           int
	CPUUtilizationLow             float64
	CPUUtilizationHigh            float64
	CPUUtilizationCritical        float64
	CPUThrottledLow               float64
	CPUThrottledHigh              float64
	CPUThrottledCritical          float64
	MemoryUtilizationLow          float64
	MemoryUtilizationHigh         float64
	MemoryUtilizationCritical     float64
	HostMemoryUtilizationLow      float64
	HostMemoryUtilizationHigh     float64
	HostMemoryUtilizationCritical float64
	DiskBusyLow                   float64
	DiskBusyHigh                  float64
	DiskBusyCritical              float64
	NetworkUtilizationLow         float64
	NetworkUtilizationHigh        float64
	NetworkUtilizationCritical    float64
	FilesystemUsedLow             float64
	FilesystemUsedHigh            float64
	FilesystemUsedCritical        float64
	// FilesystemAvailableCriticalBytes caps the observation-only reserve at
	// the smaller of this value and 7.5% of each filesystem's capacity.
	// A zero value disables the absolute reserve check; percentage thresholds
	// remain active independently.
	FilesystemAvailableCriticalBytes uint64
	HighConfirmSamples               int
	CriticalConfirmSamples           int
	RecoveryConfirmSamples           int
}

func DefaultConfig() Config {
	return Config{
		Window: 60 * time.Second, AgingAfter: 60 * time.Second, StaleAfter: 5 * time.Minute,
		Retention:                  90 * time.Second,
		MinSupportedSampleInterval: 2 * time.Second, MaxSupportedSampleInterval: 30 * time.Second,
		MaxSamplesPerWorker: 47,
		CPUUtilizationLow:   .70, CPUUtilizationHigh: .85, CPUUtilizationCritical: .97,
		CPUThrottledLow: .05, CPUThrottledHigh: .20, CPUThrottledCritical: .50,
		MemoryUtilizationLow: .70, MemoryUtilizationHigh: .85, MemoryUtilizationCritical: .95,
		HostMemoryUtilizationLow: .75, HostMemoryUtilizationHigh: .90, HostMemoryUtilizationCritical: .95,
		DiskBusyLow: .70, DiskBusyHigh: .85, DiskBusyCritical: .95,
		NetworkUtilizationLow: .70, NetworkUtilizationHigh: .85, NetworkUtilizationCritical: .95,
		FilesystemUsedLow: .80, FilesystemUsedHigh: .90, FilesystemUsedCritical: .95,
		FilesystemAvailableCriticalBytes: 10 << 30,
		HighConfirmSamples:               2, CriticalConfirmSamples: 1, RecoveryConfirmSamples: 3,
	}
}

func (c Config) Validate() error {
	if c.Window <= 0 || c.AgingAfter <= 0 || c.StaleAfter <= c.AgingAfter || c.Retention < c.Window || c.MinSupportedSampleInterval <= 0 || c.MaxSupportedSampleInterval < c.MinSupportedSampleInterval || c.MaxSupportedSampleInterval > c.Window {
		return fmt.Errorf("invalid resource observation window configuration")
	}
	required := int(math.Ceil(c.Retention.Seconds()/c.MinSupportedSampleInterval.Seconds())) + 2
	if c.MaxSamplesPerWorker < required {
		return fmt.Errorf("max samples per worker must be at least %d", required)
	}
	for name, values := range map[string][3]float64{
		"cpu_utilization":         {c.CPUUtilizationLow, c.CPUUtilizationHigh, c.CPUUtilizationCritical},
		"cpu_throttled":           {c.CPUThrottledLow, c.CPUThrottledHigh, c.CPUThrottledCritical},
		"memory_utilization":      {c.MemoryUtilizationLow, c.MemoryUtilizationHigh, c.MemoryUtilizationCritical},
		"host_memory_utilization": {c.HostMemoryUtilizationLow, c.HostMemoryUtilizationHigh, c.HostMemoryUtilizationCritical},
		"disk_busy":               {c.DiskBusyLow, c.DiskBusyHigh, c.DiskBusyCritical},
		"network_utilization":     {c.NetworkUtilizationLow, c.NetworkUtilizationHigh, c.NetworkUtilizationCritical},
		"filesystem_used":         {c.FilesystemUsedLow, c.FilesystemUsedHigh, c.FilesystemUsedCritical},
	} {
		if math.IsNaN(values[0]) || math.IsNaN(values[1]) || math.IsNaN(values[2]) || math.IsInf(values[0], 0) || math.IsInf(values[1], 0) || math.IsInf(values[2], 0) || values[0] < 0 || values[0] >= values[1] || values[1] >= values[2] || values[2] > 1 {
			return fmt.Errorf("invalid %s pressure thresholds", name)
		}
	}
	if c.HighConfirmSamples <= 0 || c.CriticalConfirmSamples <= 0 || c.RecoveryConfirmSamples <= 0 {
		return fmt.Errorf("pressure confirmation samples must be positive")
	}
	return nil
}

// View is the current observation-only resource view. The scheduler must not
// consume this type in this rollout; it is shared by API and metrics readers.
type View struct {
	WorkerID                    string
	AgentEpoch                  string
	TopologyGeneration          string
	Latest                      *agentv1.ResourceMetrics
	ReceivedAt                  time.Time
	Connected                   bool
	NegotiatedResourceMetricsV2 bool
	DegradationReason           string
	SampleState                 SampleState
	AvailabilityState           AvailabilityState
	CoverageState               CoverageState
	PressureState               PressureState
	PressureReasons             []PressureReason
	RecoveringFrom              PressureState
	LastSequence                uint64
	CPUUsageCores               *float64
	RcloneCPUUsageCores         *float64
	CPUCapacityCores            *float64
	CPUUtilizationRatio         *float64
	ServiceCPUUsageCores        *float64
	ServiceCPUCapacityCores     *float64
	ServiceCPUUtilizationRatio  *float64
	CPUThrottledRatio           *float64
	MemoryUtilizationRatio      *float64
	MemoryUsageBytes            *float64
	MemoryCapacityBytes         *float64
	HostMemoryUtilizationRatio  *float64
	DiskBusyRatio               *float64
	NetworkUtilizationRatio     *float64
	FilesystemMaxUsedRatio      *float64
	FilesystemMinAvailableBytes *uint64
	CollectionErrorCount        int
	WindowValidDurationSeconds  float64
	// ResourceSequenceGap is the cumulative number of sequence slots not
	// observed by Server in the current agent epoch. It is a delivery-gap
	// signal, not proof that the Agent itself dropped the samples.
	ResourceSequenceGap               uint64
	HostLoad1                         *float64
	HostLoad5                         *float64
	HostLoad15                        *float64
	BlockDeviceBusyRatios             map[string]float64
	BlockDeviceRates                  map[string]BlockDeviceRate
	NetworkInterfaceRates             map[string]NetworkInterfaceRate
	NetworkInterfaceUtilizationRatios map[string]float64
	NetworkPacketLossRates            map[string]NetworkPacketLossRate
}

// BlockDeviceRate contains rates derived from the delta of two cumulative
// /proc/diskstats samples. A nil field means that its counter delta was not
// valid for the current sample interval.
type BlockDeviceRate struct {
	ReadBytesPerSecond  *float64 `json:"read_bytes_per_second,omitempty"`
	WriteBytesPerSecond *float64 `json:"write_bytes_per_second,omitempty"`
	ReadIOPS            *float64 `json:"read_iops,omitempty"`
	WriteIOPS           *float64 `json:"write_iops,omitempty"`
}

// NetworkInterfaceRate contains rates derived from two cumulative
// /proc/net/dev samples.
type NetworkInterfaceRate struct {
	ReceiveBytesPerSecond    *float64 `json:"receive_bytes_per_second,omitempty"`
	TransmitBytesPerSecond   *float64 `json:"transmit_bytes_per_second,omitempty"`
	ReceivePacketsPerSecond  *float64 `json:"receive_packets_per_second,omitempty"`
	TransmitPacketsPerSecond *float64 `json:"transmit_packets_per_second,omitempty"`
}

// NetworkPacketLossRate contains the observed receive and transmit packet
// loss ratios for one interface. A nil direction means that the counter
// delta was unavailable (for example, the counter was reset or there was no
// packet activity), not that the loss rate was zero.
type NetworkPacketLossRate struct {
	Receive  *float64 `json:"receive,omitempty"`
	Transmit *float64 `json:"transmit,omitempty"`
}

type derivedPoint struct {
	at                      time.Time
	validDuration           time.Duration
	cpuUtilization          *float64
	throttledRatio          *float64
	memoryRatio             *float64
	hostMemoryRatio         *float64
	diskBusyRatio           *float64
	networkUtilizationRatio *float64
	filesystemRatio         *float64
	immediateReasons        []PressureReason
}

type storedView struct {
	View
	config        Config
	previous      *agentv1.ResourceMetrics
	points        []derivedPoint
	pressureLevel int
	pendingLevel  int
	confirmCount  int
	recoveryCount int
}

type Store struct {
	mu      sync.RWMutex
	workers map[string]*storedView
	config  Config
}

func NewStore() *Store {
	store, err := NewStoreWithConfig(DefaultConfig())
	if err != nil {
		panic(err)
	}
	return store
}

func NewStoreWithConfig(config Config) (*Store, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	return &Store{workers: make(map[string]*storedView), config: config}, nil
}

// Accept stores only v2 samples from the current epoch. Sequence gaps are
// allowed because resource delivery is latest-only best effort.
func (s *Store) Accept(workerID, agentEpoch string, metrics *agentv1.ResourceMetrics, receivedAt time.Time) (bool, error) {
	if metrics == nil || metrics.GetSchemaVersion() != 2 {
		return false, fmt.Errorf("resource sample schema_version must be 2")
	}
	if metrics.GetResourceSequence() == 0 {
		return false, fmt.Errorf("resource sample sequence must be positive")
	}
	if metrics.GetSampledAt() == nil || !metrics.GetSampledAt().IsValid() {
		return false, fmt.Errorf("resource sample sampled_at is required")
	}
	if err := validateResourceMetrics(metrics); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	current := s.workers[workerID]
	if current == nil || current.AgentEpoch != agentEpoch {
		current = s.newStoredView(workerID, agentEpoch)
		s.workers[workerID] = current
	}
	if current.Latest != nil && metrics.GetResourceSequence() <= current.LastSequence {
		return false, nil
	}
	if current.Latest != nil {
		gap := metrics.GetResourceSequence() - current.LastSequence - 1
		current.ResourceSequenceGap += gap
		if gap > 0 {
			current.confirmCount, current.recoveryCount = 0, 0
		}
	}
	if current.Latest != nil && metrics.GetTopologyGeneration() != current.TopologyGeneration {
		current.previous = nil
		current.points = nil
		current.resetPressure()
	}
	metrics = proto.Clone(metrics).(*agentv1.ResourceMetrics)
	metrics.Filesystems = slices.DeleteFunc(metrics.Filesystems, func(sample *agentv1.FilesystemMetrics) bool {
		return filesystem.IsPseudoType(sample.GetFilesystemType())
	})
	reasons := current.updateCurrentValues(metrics)
	if !current.addPoint(metrics, reasons) {
		// Never confirm a transition by evaluating the preceding point twice.
		current.points = nil
	}
	current.Latest = metrics
	current.ReceivedAt = receivedAt
	current.LastSequence = metrics.GetResourceSequence()
	current.TopologyGeneration = metrics.GetTopologyGeneration()
	current.SampleState = SampleFresh
	current.updateAvailability()
	current.updateCoverageAndPressure()
	// Latest and previous share the immutable, store-owned clone.
	current.previous = metrics
	return true, nil
}

func validateResourceMetrics(metrics *agentv1.ResourceMetrics) error {
	if interval := metrics.GetConfiguredSampleIntervalMilliseconds(); interval != 0 && (interval < 2000 || interval > 30000) {
		return fmt.Errorf("resource sample interval %dms is outside [2000,30000]", interval)
	}
	if len(metrics.GetFilesystems()) > 64 || len(metrics.GetBlockDevices()) > 64 || len(metrics.GetNetworkInterfaces()) > 32 || len(metrics.GetCollectionErrors()) > 32 {
		return fmt.Errorf("resource sample exceeds bounded collection limits")
	}
	check := func(name string, values ...float64) error {
		for _, value := range values {
			if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
				return fmt.Errorf("resource sample %s contains invalid numeric value", name)
			}
		}
		return nil
	}
	for _, scope := range []*agentv1.ResourceScopeMetrics{metrics.GetHost(), metrics.GetServiceCgroup(), metrics.GetRcloneProcess()} {
		if scope == nil {
			continue
		}
		if cpu := scope.GetCpu(); cpu != nil {
			if err := check("cpu", cpu.GetCapacityCores(), cpu.GetQuotaCores(), cpu.GetPressure().GetSomeAvg10(), cpu.GetPressure().GetFullAvg10()); err != nil {
				return err
			}
		}
		if memory := scope.GetMemory(); memory != nil {
			if err := check("memory", memory.GetPressure().GetSomeAvg10(), memory.GetPressure().GetFullAvg10()); err != nil {
				return err
			}
		}
	}
	if load := metrics.GetHostLoad(); load != nil {
		if err := check("host_load", load.GetLoad1(), load.GetLoad5(), load.GetLoad15()); err != nil {
			return err
		}
	}
	return nil
}

func (v *storedView) addPoint(metrics *agentv1.ResourceMetrics, reasons []PressureReason) bool {
	if v.previous == nil || v.previous.GetSampledAt() == nil {
		return false
	}
	previousAt := v.previous.GetSampledAt().AsTime()
	currentAt := metrics.GetSampledAt().AsTime()
	delta := currentAt.Sub(previousAt)
	if delta < 2*time.Second || delta > 30*time.Second {
		return false
	}
	point := derivedPoint{
		at: currentAt, validDuration: delta,
		memoryRatio: v.MemoryUtilizationRatio, hostMemoryRatio: v.HostMemoryUtilizationRatio,
		filesystemRatio: v.FilesystemMaxUsedRatio, immediateReasons: reasons,
	}
	cpu, _ := effectiveCPU(metrics)
	oldCPU, _ := effectiveCPU(v.previous)
	usage, capacity, utilization := deriveCPUValues(cpu, oldCPU, delta)
	if usage != nil {
		v.CPUUsageCores, v.CPUCapacityCores, v.CPUUtilizationRatio = usage, capacity, utilization
		if utilization != nil {
			point.cpuUtilization = utilization
		}
		if cpu.PeriodsTotal != nil && oldCPU.PeriodsTotal != nil && cpu.ThrottledPeriodsTotal != nil && oldCPU.ThrottledPeriodsTotal != nil && cpu.GetPeriodsTotal() > oldCPU.GetPeriodsTotal() && cpu.GetThrottledPeriodsTotal() >= oldCPU.GetThrottledPeriodsTotal() {
			ratio := float64(cpu.GetThrottledPeriodsTotal()-oldCPU.GetThrottledPeriodsTotal()) / float64(cpu.GetPeriodsTotal()-oldCPU.GetPeriodsTotal())
			if finiteRatio(ratio) {
				point.throttledRatio = &ratio
				v.CPUThrottledRatio = &ratio
			}
		}
	}
	if collectionAvailable(metrics.GetServiceCgroup().GetCpuStatus()) && collectionAvailable(v.previous.GetServiceCgroup().GetCpuStatus()) {
		v.ServiceCPUUsageCores, v.ServiceCPUCapacityCores, v.ServiceCPUUtilizationRatio = deriveCPUValues(metrics.GetServiceCgroup().GetCpu(), v.previous.GetServiceCgroup().GetCpu(), delta)
	}
	if collectionAvailable(metrics.GetRcloneProcess().GetProcessStatus()) && collectionAvailable(v.previous.GetRcloneProcess().GetProcessStatus()) {
		if rclone, oldRclone := metrics.GetRcloneProcess().GetProcess(), v.previous.GetRcloneProcess().GetProcess(); rclone != nil && oldRclone != nil && rclone.CpuUsageNanosecondsTotal != nil && oldRclone.CpuUsageNanosecondsTotal != nil && rclone.GetCpuUsageNanosecondsTotal() >= oldRclone.GetCpuUsageNanosecondsTotal() {
			usage := float64(rclone.GetCpuUsageNanosecondsTotal()-oldRclone.GetCpuUsageNanosecondsTotal()) / float64(delta)
			if finiteRatio(usage) {
				v.RcloneCPUUsageCores = &usage
			}
		}
	}
	old := v.previous
	v.BlockDeviceBusyRatios = make(map[string]float64)
	v.BlockDeviceRates = make(map[string]BlockDeviceRate)
	v.NetworkInterfaceRates = make(map[string]NetworkInterfaceRate)
	v.NetworkInterfaceUtilizationRatios = make(map[string]float64)
	v.NetworkPacketLossRates = make(map[string]NetworkPacketLossRate)
	var diskBusy float64
	var networkBusy float64
	hasDiskBusy, hasNetworkBusy := false, false
	if old != nil {
		for _, device := range metrics.GetBlockDevices() {
			if !collectionAvailable(device.GetStatus()) {
				continue
			}
			for _, previous := range old.GetBlockDevices() {
				if device.GetDeviceId() != previous.GetDeviceId() || !collectionAvailable(previous.GetStatus()) {
					continue
				}
				if device.IoTimeMillisecondsTotal != nil && previous.IoTimeMillisecondsTotal != nil && device.GetIoTimeMillisecondsTotal() >= previous.GetIoTimeMillisecondsTotal() {
					ioDelta := device.GetIoTimeMillisecondsTotal() - previous.GetIoTimeMillisecondsTotal()
					ratio := math.Min(1, float64(ioDelta)/(float64(delta)/float64(time.Millisecond)))
					v.BlockDeviceBusyRatios[device.GetDeviceId()] = ratio
					diskBusy = math.Max(diskBusy, ratio)
					hasDiskBusy = true
				}
				deviceRate := BlockDeviceRate{
					ReadBytesPerSecond:  optionalCounterRate(device.ReadBytesTotal, previous.ReadBytesTotal, delta),
					WriteBytesPerSecond: optionalCounterRate(device.WriteBytesTotal, previous.WriteBytesTotal, delta),
					ReadIOPS:            optionalCounterRate(device.ReadOpsTotal, previous.ReadOpsTotal, delta),
					WriteIOPS:           optionalCounterRate(device.WriteOpsTotal, previous.WriteOpsTotal, delta),
				}
				if deviceRate.ReadBytesPerSecond != nil || deviceRate.WriteBytesPerSecond != nil || deviceRate.ReadIOPS != nil || deviceRate.WriteIOPS != nil {
					v.BlockDeviceRates[device.GetDeviceId()] = deviceRate
				}
				break
			}
		}
		for _, network := range metrics.GetNetworkInterfaces() {
			if !collectionAvailable(network.GetStatus()) {
				continue
			}
			for _, previous := range old.GetNetworkInterfaces() {
				if network.GetInterfaceId() != previous.GetInterfaceId() || !collectionAvailable(previous.GetStatus()) {
					continue
				}
				interfaceRate := NetworkInterfaceRate{
					ReceiveBytesPerSecond:    optionalCounterRate(network.ReceiveBytesTotal, previous.ReceiveBytesTotal, delta),
					TransmitBytesPerSecond:   optionalCounterRate(network.TransmitBytesTotal, previous.TransmitBytesTotal, delta),
					ReceivePacketsPerSecond:  optionalCounterRate(network.ReceivePacketsTotal, previous.ReceivePacketsTotal, delta),
					TransmitPacketsPerSecond: optionalCounterRate(network.TransmitPacketsTotal, previous.TransmitPacketsTotal, delta),
				}
				if interfaceRate.ReceiveBytesPerSecond != nil || interfaceRate.TransmitBytesPerSecond != nil || interfaceRate.ReceivePacketsPerSecond != nil || interfaceRate.TransmitPacketsPerSecond != nil {
					v.NetworkInterfaceRates[network.GetInterfaceId()] = interfaceRate
				}
				lossRate := NetworkPacketLossRate{}
				lossRate.Receive = optionalPacketLossRate(network.ReceivePacketsTotal, network.ReceiveDropsTotal, previous.ReceivePacketsTotal, previous.ReceiveDropsTotal)
				lossRate.Transmit = optionalPacketLossRate(network.TransmitPacketsTotal, network.TransmitDropsTotal, previous.TransmitPacketsTotal, previous.TransmitDropsTotal)
				if lossRate.Receive != nil || lossRate.Transmit != nil {
					v.NetworkPacketLossRates[network.GetInterfaceId()] = lossRate
				}
				break
			}
			if network.GetLinkSpeedBitsPerSecond() == 0 {
				continue
			}
			for _, previous := range old.GetNetworkInterfaces() {
				if network.GetInterfaceId() != previous.GetInterfaceId() || !collectionAvailable(previous.GetStatus()) || network.ReceiveBytesTotal == nil || previous.ReceiveBytesTotal == nil || network.TransmitBytesTotal == nil || previous.TransmitBytesTotal == nil || network.GetReceiveBytesTotal() < previous.GetReceiveBytesTotal() || network.GetTransmitBytesTotal() < previous.GetTransmitBytesTotal() {
					continue
				}
				bytesDelta := float64(network.GetReceiveBytesTotal()-previous.GetReceiveBytesTotal()) + float64(network.GetTransmitBytesTotal()-previous.GetTransmitBytesTotal())
				ratio := bytesDelta * 8 / (float64(network.GetLinkSpeedBitsPerSecond()) * delta.Seconds())
				if finiteRatio(ratio) {
					v.NetworkInterfaceUtilizationRatios[network.GetInterfaceId()] = math.Min(1, ratio)
					networkBusy = math.Max(networkBusy, math.Min(1, ratio))
					hasNetworkBusy = true
				}
				break
			}
		}
	}
	if hasDiskBusy {
		point.diskBusyRatio = &diskBusy
		v.DiskBusyRatio = &diskBusy
	}
	if hasNetworkBusy {
		point.networkUtilizationRatio = &networkBusy
		v.NetworkUtilizationRatio = &networkBusy
	}
	service := metrics.GetServiceCgroup()
	oldService := v.previous.GetServiceCgroup()
	if collectionAvailable(service.GetMemoryStatus()) && collectionAvailable(oldService.GetMemoryStatus()) && service.GetMemory() != nil && oldService.GetMemory() != nil && service.GetMemory().OomTotal != nil && oldService.GetMemory().OomTotal != nil && service.GetMemory().GetOomTotal() > oldService.GetMemory().GetOomTotal() {
		point.immediateReasons = append(point.immediateReasons, PressureReason{Resource: "oom"})
	}
	v.points = append(v.points, point)
	cutoff := currentAt.Add(-v.config.Retention)
	first := 0
	for first < len(v.points) && v.points[first].at.Before(cutoff) {
		first++
	}
	if first > 0 {
		v.points = append([]derivedPoint(nil), v.points[first:]...)
	}
	if excess := len(v.points) - v.config.MaxSamplesPerWorker; excess > 0 {
		v.points = append([]derivedPoint(nil), v.points[excess:]...)
	}
	return true
}

func deriveCPUValues(current, previous *agentv1.CpuMetrics, delta time.Duration) (usage, capacity, utilization *float64) {
	if current == nil || previous == nil || current.UsageNanosecondsTotal == nil || previous.UsageNanosecondsTotal == nil || current.GetUsageNanosecondsTotal() < previous.GetUsageNanosecondsTotal() || delta <= 0 {
		return nil, nil, nil
	}
	usageValue := float64(current.GetUsageNanosecondsTotal()-previous.GetUsageNanosecondsTotal()) / float64(delta)
	if !finiteRatio(usageValue) {
		return nil, nil, nil
	}
	usage = &usageValue
	capacityValue := current.GetQuotaCores()
	if capacityValue <= 0 {
		capacityValue = current.GetCapacityCores()
	}
	if capacityValue > 0 {
		capacity = &capacityValue
		utilizationValue := usageValue / capacityValue
		if finiteRatio(utilizationValue) {
			utilization = &utilizationValue
		}
	}
	return usage, capacity, utilization
}

func optionalPacketLossRate(packets, drops, oldPackets, oldDrops *uint64) *float64 {
	if packets == nil || drops == nil || oldPackets == nil || oldDrops == nil {
		return nil
	}
	return packetLossRate(*packets, *drops, *oldPackets, *oldDrops)
}

func packetLossRate(packets, drops, oldPackets, oldDrops uint64) *float64 {
	if packets < oldPackets || drops < oldDrops {
		return nil
	}
	packetDelta := packets - oldPackets
	dropDelta := drops - oldDrops
	denominator := packetDelta + dropDelta
	if denominator == 0 {
		return nil
	}
	rate := float64(dropDelta) / float64(denominator)
	if !finiteRatio(rate) || rate > 1 {
		return nil
	}
	return &rate
}

func counterRate(current, previous uint64, delta time.Duration) *float64 {
	if current < previous || delta <= 0 {
		return nil
	}
	rate := float64(current-previous) / delta.Seconds()
	if !finiteRatio(rate) {
		return nil
	}
	return &rate
}

func optionalCounterRate(current, previous *uint64, delta time.Duration) *float64 {
	if current == nil || previous == nil {
		return nil
	}
	return counterRate(*current, *previous, delta)
}

// effectiveCPU selects the CPU scope used for derived resource values. Host
// CPU is a valid fallback only for bare-metal/none topologies; a container
// with a broken service cgroup must remain unavailable rather than being
// silently represented by host-wide CPU usage.
func effectiveCPU(metrics *agentv1.ResourceMetrics) (*agentv1.CpuMetrics, bool) {
	if metrics == nil {
		return nil, false
	}
	if usesHostScope(metrics) {
		if host := metrics.GetHost(); collectionAvailable(host.GetCpuStatus()) {
			return host.GetCpu(), true
		}
		return nil, true
	}
	if service := metrics.GetServiceCgroup(); collectionAvailable(service.GetCpuStatus()) {
		return service.GetCpu(), false
	}
	return nil, false
}

// effectiveMemory prefers a finite service limit. When no service limit is
// available, a collected Host scope provides the host-used ratio used by
// bare-metal workers (and is safe for containers because the collector does
// not emit Host scope there).
func effectiveMemory(metrics *agentv1.ResourceMetrics) (*agentv1.MemoryMetrics, bool) {
	if metrics == nil {
		return nil, false
	}
	service := metrics.GetServiceCgroup()
	if collectionAvailable(service.GetMemoryStatus()) && service.GetMemory() != nil {
		memory := service.GetMemory()
		if memory.GetLimitKind() == agentv1.LimitKind_LIMIT_KIND_FINITE && memory.GetLimitBytes() > 0 {
			return memory, false
		}
		if usesHostScope(metrics) {
			if host := metrics.GetHost(); collectionAvailable(host.GetMemoryStatus()) && host.GetMemory() != nil && host.GetMemory().GetTotalBytes() > 0 {
				return host.GetMemory(), true
			}
		}
		return memory, false
	}
	if usesHostScope(metrics) {
		if host := metrics.GetHost(); collectionAvailable(host.GetMemoryStatus()) && host.GetMemory() != nil && host.GetMemory().GetTotalBytes() > 0 {
			return host.GetMemory(), true
		}
	}
	return nil, false
}

func usesHostScope(metrics *agentv1.ResourceMetrics) bool {
	return metrics != nil && metrics.GetEnvironment() == agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_BARE_METAL
}

func availableCPU(metrics *agentv1.ResourceMetrics) bool {
	if metrics == nil {
		return false
	}
	var scope *agentv1.ResourceScopeMetrics
	if usesHostScope(metrics) {
		scope = metrics.GetHost()
	} else {
		scope = metrics.GetServiceCgroup()
	}
	return scope != nil && scope.GetCpuStatus().GetState() == agentv1.CollectionState_COLLECTION_STATE_AVAILABLE && scope.GetCpu() != nil
}

func availableMemory(metrics *agentv1.ResourceMetrics) bool {
	if metrics == nil {
		return false
	}
	var scope *agentv1.ResourceScopeMetrics
	if usesHostScope(metrics) {
		scope = metrics.GetHost()
	} else {
		scope = metrics.GetServiceCgroup()
	}
	return scope != nil && scope.GetMemoryStatus().GetState() == agentv1.CollectionState_COLLECTION_STATE_AVAILABLE && scope.GetMemory() != nil
}

func (v *storedView) updateAvailability() {
	if v.Latest == nil {
		v.AvailabilityState = AvailabilityUnavailable
		v.CollectionErrorCount = 0
		return
	}
	v.CollectionErrorCount = len(v.Latest.GetCollectionErrors())
	keyAvailable := availableCPU(v.Latest) && availableMemory(v.Latest)
	if !keyAvailable {
		v.AvailabilityState = AvailabilityUnavailable
		return
	}
	partial := false
	for _, filesystem := range v.Latest.GetFilesystems() {
		if filesystem.GetStatus().GetState() == agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE {
			partial = true
		}
	}
	for _, device := range v.Latest.GetBlockDevices() {
		if device.GetStatus().GetState() == agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE {
			partial = true
		}
	}
	for _, network := range v.Latest.GetNetworkInterfaces() {
		if network.GetStatus().GetState() == agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE {
			partial = true
		}
	}
	if len(v.Latest.GetCollectionErrors()) > 0 || v.Latest.GetTruncated() {
		partial = true
	}
	if partial {
		v.AvailabilityState = AvailabilityPartial
	} else {
		v.AvailabilityState = AvailabilityComplete
	}
}

// PressureReason records the observation that triggered the confirmed level.
// Ratios are duration-weighted, while reserve and OOM events are instantaneous.
type PressureReason struct {
	Resource       string  `json:"resource"`
	MountPoint     string  `json:"mount_point,omitempty"`
	AvailableBytes *uint64 `json:"available_bytes,omitempty"`
	ThresholdBytes uint64  `json:"threshold_bytes,omitempty"`
	Ratio          float64 `json:"ratio,omitempty"`
	ThresholdRatio float64 `json:"threshold_ratio,omitempty"`
}

func (v *storedView) resetPressure() {
	v.PressureState, v.RecoveringFrom = PressureUnknown, ""
	v.pressureLevel, v.pendingLevel, v.confirmCount, v.recoveryCount = 0, 0, 0, 0
	v.PressureReasons = nil
}

func (v *storedView) updateCoverageAndPressure() {
	var duration time.Duration
	for _, point := range v.points {
		duration += point.validDuration
	}
	ratio := math.Min(1, duration.Seconds()/v.config.Window.Seconds())
	v.WindowValidDurationSeconds = duration.Seconds()
	switch {
	case ratio < .20:
		v.CoverageState = CoverageInsufficient
	case ratio < .50:
		v.CoverageState = CoveragePartial
	case ratio < .90:
		v.CoverageState = CoverageSufficient
	default:
		v.CoverageState = CoverageComplete
	}
	if v.CoverageState == CoverageInsufficient {
		v.resetPressure()
		return
	}
	reasons := slices.Clone(v.points[len(v.points)-1].immediateReasons)
	candidate := 0
	if len(reasons) > 0 {
		candidate = 2
	}
	recoveryReady := candidate == 0
	observed := false
	check := func(name string, value func(derivedPoint) *float64, low, high, critical float64) {
		avg := weightedAverage(v.points, value)
		if avg == nil {
			return
		}
		observed = true
		if *avg >= low {
			recoveryReady = false
		}
		level := pressureLevel(*avg, high, critical)
		if level == 0 || level < candidate {
			return
		}
		if level > candidate {
			reasons = nil
			candidate = level
		}
		threshold := high
		if level == 2 {
			threshold = critical
		}
		reasons = append(reasons, PressureReason{Resource: name, Ratio: *avg, ThresholdRatio: threshold})
	}
	c := v.config
	check("cpu", func(p derivedPoint) *float64 { return p.cpuUtilization }, c.CPUUtilizationLow, c.CPUUtilizationHigh, c.CPUUtilizationCritical)
	check("cpu_throttled", func(p derivedPoint) *float64 { return p.throttledRatio }, c.CPUThrottledLow, c.CPUThrottledHigh, c.CPUThrottledCritical)
	check("memory", func(p derivedPoint) *float64 { return p.memoryRatio }, c.MemoryUtilizationLow, c.MemoryUtilizationHigh, c.MemoryUtilizationCritical)
	check("filesystem_used", func(p derivedPoint) *float64 { return p.filesystemRatio }, c.FilesystemUsedLow, c.FilesystemUsedHigh, c.FilesystemUsedCritical)
	check("host_memory", func(p derivedPoint) *float64 { return p.hostMemoryRatio }, c.HostMemoryUtilizationLow, c.HostMemoryUtilizationHigh, c.HostMemoryUtilizationCritical)
	check("disk_busy", func(p derivedPoint) *float64 { return p.diskBusyRatio }, c.DiskBusyLow, c.DiskBusyHigh, c.DiskBusyCritical)
	check("network", func(p derivedPoint) *float64 { return p.networkUtilizationRatio }, c.NetworkUtilizationLow, c.NetworkUtilizationHigh, c.NetworkUtilizationCritical)
	v.applyPressureCandidate(candidate, observed && recoveryReady, reasons)
}

func weightedAverage(points []derivedPoint, value func(derivedPoint) *float64) *float64 {
	var total time.Duration
	var weighted float64
	for _, point := range points {
		current := value(point)
		if current == nil || point.validDuration <= 0 {
			continue
		}
		total += point.validDuration
		weighted += *current * point.validDuration.Seconds()
	}
	if total <= 0 {
		return nil
	}
	result := weighted / total.Seconds()
	return &result
}

func (v *storedView) applyPressureCandidate(candidate int, recoveryReady bool, reasons []PressureReason) {
	if candidate != v.pendingLevel || candidate <= v.pressureLevel {
		v.pendingLevel, v.confirmCount = candidate, 0
	}
	if candidate == 0 && recoveryReady && v.pressureLevel > 0 {
		v.recoveryCount++
		if v.recoveryCount < v.config.RecoveryConfirmSamples {
			v.PressureState, v.RecoveringFrom = PressureRecovering, pressureState(v.pressureLevel)
			return
		}
		v.pressureLevel = 0
		v.PressureReasons = nil
	}
	// An interrupted recovery returns to the last confirmed level.
	v.recoveryCount, v.RecoveringFrom = 0, ""
	if candidate > v.pressureLevel {
		v.confirmCount++
		required := v.config.HighConfirmSamples
		if candidate == 2 {
			required = v.config.CriticalConfirmSamples
		}
		if v.confirmCount < required {
			if v.pressureLevel > 0 {
				v.PressureState = pressureState(v.pressureLevel)
			}
			return
		}
		v.pressureLevel, v.confirmCount = candidate, 0
	}
	if candidate == v.pressureLevel {
		v.PressureReasons = reasons
	}
	v.PressureState = pressureState(v.pressureLevel)
}

func pressureLevel(value, high, critical float64) int {
	if value >= critical {
		return 2
	}
	if value >= high {
		return 1
	}
	return 0
}

func pressureState(level int) PressureState {
	if level >= 2 {
		return PressureCritical
	}
	if level == 1 {
		return PressureHigh
	}
	return PressureNormal
}
func finiteRatio(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0) && value >= 0
}

func (s *Store) SetConnected(workerID, agentEpoch string, connected bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current := s.ensureLocked(workerID, agentEpoch)
	current.Connected = connected
}

// Delete removes all observation state for a Worker registration. A
// disconnected Worker intentionally remains in the store until this explicit
// lifecycle event, so transient disconnects retain their last resource view.
func (s *Store) Delete(workerID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.workers, workerID)
}

// SetNegotiated records the capability result for the current stream. Agent
// capabilities are declarations; this flag is the Server-side truth used by
// the API, so an Agent that declares v2 but is connected to an older Server is
// observable as degraded rather than appearing to have an unexplained sample gap.
func (s *Store) SetNegotiated(workerID, agentEpoch string, enabled bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current := s.ensureLocked(workerID, agentEpoch)
	current.NegotiatedResourceMetricsV2 = enabled
	if enabled {
		current.DegradationReason = ""
	} else {
		current.DegradationReason = "resource_metrics_v2_not_negotiated"
	}
}

func (s *Store) ensureLocked(workerID, agentEpoch string) *storedView {
	current := s.workers[workerID]
	if current == nil || current.AgentEpoch != agentEpoch {
		current = s.newStoredView(workerID, agentEpoch)
		s.workers[workerID] = current
	}
	return current
}

func (s *Store) newStoredView(workerID, agentEpoch string) *storedView {
	return &storedView{config: s.config, View: View{WorkerID: workerID, AgentEpoch: agentEpoch, SampleState: SampleMissing, AvailabilityState: AvailabilityUnavailable, CoverageState: CoverageInsufficient, PressureState: PressureUnknown}}
}

func (s *Store) GetWorkerView(workerID string, now time.Time) (View, bool) {
	return s.Get(workerID, now)
}

func (s *Store) Get(workerID string, now time.Time) (View, bool) {
	s.mu.RLock()
	current, ok := s.workers[workerID]
	if !ok {
		s.mu.RUnlock()
		return View{}, false
	}
	view := current.View
	view.PressureReasons = slices.Clone(view.PressureReasons)
	if current.Latest != nil {
		view.Latest = proto.Clone(current.Latest).(*agentv1.ResourceMetrics)
	}
	s.mu.RUnlock()
	if view.Latest == nil {
		view.SampleState = SampleMissing
		view.AvailabilityState = AvailabilityUnavailable
		view.CoverageState = CoverageInsufficient
		view.PressureState = PressureUnknown
		return view, true
	}
	age := now.Sub(view.ReceivedAt)
	switch {
	case age <= current.config.AgingAfter:
		view.SampleState = SampleFresh
	case age <= current.config.StaleAfter:
		view.SampleState = SampleAging
	default:
		view.SampleState = SampleStale
	}
	return view, true
}

// List returns a point-in-time copy for metrics and administrative readers.
// It deliberately exposes only the bounded latest view, never the internal
// derived-point window.
func (s *Store) List(now time.Time) []View {
	s.mu.RLock()
	ids := make([]string, 0, len(s.workers))
	for workerID := range s.workers {
		ids = append(ids, workerID)
	}
	s.mu.RUnlock()
	sort.Strings(ids)
	views := make([]View, 0, len(ids))
	for _, workerID := range ids {
		if view, ok := s.Get(workerID, now); ok {
			views = append(views, view)
		}
	}
	return views
}
