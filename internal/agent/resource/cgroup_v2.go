package resource

import (
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

func (c *Collector) collectCgroupV2CPU(roots []string, sampledAt time.Time) (*agentv1.CpuMetrics, *agentv1.CollectionStatus) {
	var lastStatus *agentv1.CollectionStatus
	for _, root := range roots {
		cpu, status := c.collectCgroupV2CPUAt(root, sampledAt)
		if cpu != nil {
			return cpu, status
		}
		lastStatus = status
	}
	if lastStatus == nil {
		lastStatus = statusProto(agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE, sampledAt, agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_PERMISSION_DENIED, "cgroup v2 mount unavailable")
	}
	return nil, lastStatus
}

func (c *Collector) collectCgroupV2Pressure(scope *agentv1.ResourceScopeMetrics, roots []string) []*agentv1.CollectionError {
	if scope == nil {
		return nil
	}
	var collectionErrors []*agentv1.CollectionError
	collect := func(domain agentv1.ResourceDomain, filename string, target func(*agentv1.PressureMetrics)) {
		var lastErr error
		for _, root := range roots {
			pressure, err, supported := c.collectPressure(filepath.Join(root, filename))
			if pressure != nil {
				target(pressure)
				return
			}
			if err != nil && supported {
				lastErr = err
			}
		}
		if lastErr != nil {
			collectionErrors = append(collectionErrors, c.collectionError(domain, scope.GetScopeId(), agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_PARSE_ERROR, lastErr))
		}
	}
	collect(agentv1.ResourceDomain_RESOURCE_DOMAIN_CPU, "cpu.pressure", func(value *agentv1.PressureMetrics) {
		if scope.Cpu == nil {
			scope.Cpu = &agentv1.CpuMetrics{}
		}
		scope.Cpu.Pressure = value
	})
	collect(agentv1.ResourceDomain_RESOURCE_DOMAIN_MEMORY, "memory.pressure", func(value *agentv1.PressureMetrics) {
		if scope.Memory == nil {
			scope.Memory = &agentv1.MemoryMetrics{}
		}
		scope.Memory.Pressure = value
	})
	return collectionErrors
}

func (c *Collector) collectCgroupV2CPUAt(root string, sampledAt time.Time) (*agentv1.CpuMetrics, *agentv1.CollectionStatus) {
	stat, err := readKeyValues(c.fs, filepath.Join(root, "cpu.stat"))
	if err != nil {
		return nil, statusProto(agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE, sampledAt, agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_PERMISSION_DENIED, err.Error())
	}
	usage, okUsage := stat["usage_usec"]
	periods, okPeriods := stat["nr_periods"]
	throttled, okThrottled := stat["nr_throttled"]
	throttledUsec, okThrottledUsec := stat["throttled_usec"]
	if !okUsage {
		return nil, statusProto(agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE, sampledAt, agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_PARSE_ERROR, "cpu.stat missing usage_usec")
	}
	usageValue, err := strconv.ParseUint(usage, 10, 64)
	if err != nil {
		return nil, statusProto(agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE, sampledAt, agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_PARSE_ERROR, "invalid cpu.stat usage_usec")
	}
	usageValue *= 1000
	cpu := &agentv1.CpuMetrics{UsageNanosecondsTotal: &usageValue}
	if value, ok := parseOptionalUint(periods, okPeriods); ok {
		cpu.PeriodsTotal = &value
	}
	if value, ok := parseOptionalUint(throttled, okThrottled); ok {
		cpu.ThrottledPeriodsTotal = &value
	}
	if value, ok := parseOptionalUint(throttledUsec, okThrottledUsec); ok {
		value *= 1000
		cpu.ThrottledNanosecondsTotal = &value
	}
	if max, err := readText(c.fs, filepath.Join(root, "cpu.max")); err == nil {
		parts := strings.Fields(max)
		if len(parts) >= 2 {
			if parts[0] == "max" {
				cpu.QuotaKind = agentv1.LimitKind_LIMIT_KIND_UNLIMITED
				capacity := float64(runtime.NumCPU())
				cpu.CapacityCores = &capacity
			} else if quota, qErr := strconv.ParseUint(parts[0], 10, 64); qErr == nil {
				if period, pErr := strconv.ParseUint(parts[1], 10, 64); pErr == nil && period > 0 {
					cores := float64(quota) / float64(period)
					cpu.QuotaKind = agentv1.LimitKind_LIMIT_KIND_FINITE
					cpu.QuotaCores = &cores
					cpu.CapacityCores = &cores
				}
			}
		}
	} else if os.IsNotExist(err) {
		// cpu.stat is available for accounting even when the v2 CPU
		// controller is not delegated to this hierarchy. In that case there
		// is no quota boundary to read, so expose the host-visible CPU count
		// as the observation capacity while keeping the quota unlimited.
		cpu.QuotaKind = agentv1.LimitKind_LIMIT_KIND_UNLIMITED
		capacity := float64(runtime.NumCPU())
		cpu.CapacityCores = &capacity
	}
	return cpu, statusProto(agentv1.CollectionState_COLLECTION_STATE_AVAILABLE, sampledAt, agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_UNSPECIFIED, "")
}

func (c *Collector) collectCgroupV2Memory(roots []string, sampledAt time.Time) (*agentv1.MemoryMetrics, *agentv1.CollectionStatus) {
	var lastStatus *agentv1.CollectionStatus
	for _, root := range roots {
		memory, status := c.collectCgroupV2MemoryAt(root, sampledAt)
		if memory != nil {
			return memory, status
		}
		lastStatus = status
	}
	if lastStatus == nil {
		lastStatus = statusProto(agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE, sampledAt, agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_PERMISSION_DENIED, "cgroup v2 mount unavailable")
	}
	return nil, lastStatus
}

func (c *Collector) collectCgroupV2MemoryAt(root string, sampledAt time.Time) (*agentv1.MemoryMetrics, *agentv1.CollectionStatus) {
	current, err := parseUintFile(c.fs, filepath.Join(root, "memory.current"))
	if err != nil {
		return nil, statusProto(agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE, sampledAt, agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_PERMISSION_DENIED, err.Error())
	}
	memory := &agentv1.MemoryMetrics{CurrentBytes: &current}
	if value, err := parseUintFile(c.fs, filepath.Join(root, "memory.max")); err == nil {
		memory.LimitKind = agentv1.LimitKind_LIMIT_KIND_FINITE
		memory.LimitBytes = &value
	} else if max, readErr := readText(c.fs, filepath.Join(root, "memory.max")); readErr == nil && strings.TrimSpace(max) == "max" {
		memory.LimitKind = agentv1.LimitKind_LIMIT_KIND_UNLIMITED
	}
	if stat, err := readKeyValues(c.fs, filepath.Join(root, "memory.stat")); err == nil {
		if inactive, ok := parseOptionalUint(stat["inactive_file"], stat["inactive_file"] != ""); ok {
			workingSet := current
			if inactive < workingSet {
				workingSet -= inactive
			} else {
				workingSet = 0
			}
			memory.WorkingSetBytes = &workingSet
		}
		if cache, ok := parseOptionalUint(stat["file"], stat["file"] != ""); ok {
			memory.CacheBytes = &cache
		}
	}
	if events, err := readKeyValues(c.fs, filepath.Join(root, "memory.events")); err == nil {
		if oom, ok := parseOptionalUint(events["oom"], events["oom"] != ""); ok {
			memory.OomTotal = &oom
		}
	}
	return memory, statusProto(agentv1.CollectionState_COLLECTION_STATE_AVAILABLE, sampledAt, agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_UNSPECIFIED, "")
}

func readText(fs FileSystem, path string) (string, error) {
	b, err := fs.ReadFile(path)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

func readKeyValues(fs FileSystem, path string) (map[string]string, error) {
	text, err := readText(fs, path)
	if err != nil {
		return nil, err
	}
	values := make(map[string]string)
	for _, line := range strings.Split(text, "\n") {
		parts := strings.Fields(line)
		if len(parts) >= 2 {
			values[parts[0]] = parts[1]
		}
	}
	return values, nil
}

func parseOptionalUint(value string, present bool) (uint64, bool) {
	if !present || value == "" {
		return 0, false
	}
	parsed, err := strconv.ParseUint(value, 10, 64)
	return parsed, err == nil
}
