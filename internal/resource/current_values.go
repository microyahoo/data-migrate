package resource

import agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"

func collectionAvailable(status *agentv1.CollectionStatus) bool {
	return status.GetState() == agentv1.CollectionState_COLLECTION_STATE_AVAILABLE
}

func (v *storedView) updateCurrentValues(metrics *agentv1.ResourceMetrics) (reasons []PressureReason) {
	v.CPUUsageCores, v.CPUCapacityCores, v.CPUUtilizationRatio, v.CPUThrottledRatio = nil, nil, nil, nil
	v.ServiceCPUUsageCores, v.ServiceCPUCapacityCores, v.ServiceCPUUtilizationRatio = nil, nil, nil
	v.RcloneCPUUsageCores = nil
	v.MemoryUtilizationRatio, v.HostMemoryUtilizationRatio = nil, nil
	v.MemoryUsageBytes, v.MemoryCapacityBytes = nil, nil
	v.DiskBusyRatio, v.NetworkUtilizationRatio = nil, nil
	v.FilesystemMaxUsedRatio, v.FilesystemMinAvailableBytes = nil, nil
	v.HostLoad1, v.HostLoad5, v.HostLoad15 = nil, nil, nil
	v.BlockDeviceBusyRatios, v.BlockDeviceRates = nil, nil
	v.NetworkInterfaceRates, v.NetworkPacketLossRates = nil, nil
	v.NetworkInterfaceUtilizationRatios = nil

	memory, usesHost := effectiveMemory(metrics)
	if memory != nil {
		var used, capacity *uint64
		if usesHost {
			used, capacity = memory.CurrentBytes, memory.TotalBytes
		} else if memory.GetLimitKind() == agentv1.LimitKind_LIMIT_KIND_FINITE {
			used, capacity = memory.WorkingSetBytes, memory.LimitBytes
		}
		v.MemoryUtilizationRatio = memoryRatio(used, capacity)
		if v.MemoryUtilizationRatio != nil {
			usedBytes, capacityBytes := float64(*used), float64(*capacity)
			v.MemoryUsageBytes, v.MemoryCapacityBytes = &usedBytes, &capacityBytes
		}
	}
	if host := metrics.GetHost(); collectionAvailable(host.GetMemoryStatus()) && host.GetMemory() != nil {
		v.HostMemoryUtilizationRatio = memoryRatio(host.GetMemory().CurrentBytes, host.GetMemory().TotalBytes)
	}
	for _, filesystem := range metrics.GetFilesystems() {
		if !collectionAvailable(filesystem.GetStatus()) || filesystem.AvailableBytes == nil || filesystem.GetTotalBytes() == 0 || filesystem.GetAvailableBytes() > filesystem.GetTotalBytes() {
			continue
		}
		used := 1 - float64(filesystem.GetAvailableBytes())/float64(filesystem.GetTotalBytes())
		available := filesystem.GetAvailableBytes()
		if v.FilesystemMaxUsedRatio == nil || used > *v.FilesystemMaxUsedRatio {
			v.FilesystemMaxUsedRatio = &used
		}
		if v.FilesystemMinAvailableBytes == nil || available < *v.FilesystemMinAvailableBytes {
			v.FilesystemMinAvailableBytes = &available
		}
		// Limit the reserve to 7.5% (3/40) of each volume. Divide first
		// to avoid overflowing uint64, retaining the fractional remainder.
		total := filesystem.GetTotalBytes()
		reserve := (total/40)*3 + (total%40)*3/40
		if threshold := min(v.config.FilesystemAvailableCriticalBytes, reserve); available < threshold {
			mount := filesystem.GetMountPoint()
			if mount == "" {
				mount = filesystem.GetPath()
			}
			reasons = append(reasons, PressureReason{Resource: "filesystem_available", MountPoint: mount, AvailableBytes: &available, ThresholdBytes: threshold})
		}
	}
	if load := metrics.GetHostLoad(); collectionAvailable(load.GetStatus()) {
		v.HostLoad1 = validResourceValue(load.Load1)
		v.HostLoad5 = validResourceValue(load.Load5)
		v.HostLoad15 = validResourceValue(load.Load15)
	}
	return reasons
}

func memoryRatio(used, capacity *uint64) *float64 {
	if used == nil || capacity == nil || *capacity == 0 {
		return nil
	}
	ratio := float64(*used) / float64(*capacity)
	return validResourceValue(&ratio)
}

func validResourceValue(value *float64) *float64 {
	if value == nil || !finiteRatio(*value) {
		return nil
	}
	copyValue := *value
	return &copyValue
}
