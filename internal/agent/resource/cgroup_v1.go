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

func (c *Collector) collectCgroupV1CPU(roots []string, sampledAt time.Time) (*agentv1.CpuMetrics, *agentv1.CollectionStatus) {
	var lastStatus *agentv1.CollectionStatus
	for _, root := range roots {
		cpu, status := c.collectCgroupV1CPUAt(root, sampledAt)
		if cpu != nil {
			return cpu, status
		}
		lastStatus = status
	}
	if lastStatus == nil {
		lastStatus = unavailableStatus(sampledAt, os.ErrNotExist)
	}
	return nil, lastStatus
}

func (c *Collector) collectCgroupV1CPUAt(root string, sampledAt time.Time) (*agentv1.CpuMetrics, *agentv1.CollectionStatus) {
	usage, usageErr := firstUintFile(c.fs, filepath.Join(root, "cpuacct.usage"))
	if usageErr != nil {
		return nil, unavailableStatus(sampledAt, usageErr)
	}
	cpu := &agentv1.CpuMetrics{UsageNanosecondsTotal: &usage}
	if quota, err := firstText(c.fs, filepath.Join(root, "cpu.cfs_quota_us")); err == nil {
		period, periodErr := firstUintFile(c.fs, filepath.Join(root, "cpu.cfs_period_us"))
		if strings.TrimSpace(quota) == "-1" {
			cpu.QuotaKind = agentv1.LimitKind_LIMIT_KIND_UNLIMITED
			capacity := float64(runtime.NumCPU())
			cpu.CapacityCores = &capacity
		} else if q, qErr := strconv.ParseInt(strings.TrimSpace(quota), 10, 64); qErr == nil && periodErr == nil && q > 0 && period > 0 {
			cores := float64(q) / float64(period)
			cpu.QuotaKind = agentv1.LimitKind_LIMIT_KIND_FINITE
			cpu.QuotaCores, cpu.CapacityCores = &cores, &cores
		}
	}
	if stat, err := firstKeyValues(c.fs, filepath.Join(root, "cpu.stat")); err == nil {
		if value, ok := parseOptionalUint(stat["nr_periods"], stat["nr_periods"] != ""); ok {
			cpu.PeriodsTotal = &value
		}
		if value, ok := parseOptionalUint(stat["nr_throttled"], stat["nr_throttled"] != ""); ok {
			cpu.ThrottledPeriodsTotal = &value
		}
		if value, ok := parseOptionalUint(stat["throttled_time"], stat["throttled_time"] != ""); ok {
			cpu.ThrottledNanosecondsTotal = &value
		}
	}
	return cpu, availableStatus(sampledAt)
}

func (c *Collector) collectCgroupV1Memory(roots []string, sampledAt time.Time) (*agentv1.MemoryMetrics, *agentv1.CollectionStatus) {
	var lastStatus *agentv1.CollectionStatus
	for _, root := range roots {
		memory, status := c.collectCgroupV1MemoryAt(root, sampledAt)
		if memory != nil {
			return memory, status
		}
		lastStatus = status
	}
	if lastStatus == nil {
		lastStatus = unavailableStatus(sampledAt, os.ErrNotExist)
	}
	return nil, lastStatus
}

func (c *Collector) collectCgroupV1MemoryAt(root string, sampledAt time.Time) (*agentv1.MemoryMetrics, *agentv1.CollectionStatus) {
	current, err := firstUintFile(c.fs, filepath.Join(root, "memory.usage_in_bytes"))
	if err != nil {
		return nil, unavailableStatus(sampledAt, err)
	}
	memory := &agentv1.MemoryMetrics{CurrentBytes: &current}
	if limit, limitErr := firstUintFile(c.fs, filepath.Join(root, "memory.limit_in_bytes")); limitErr == nil && limit < 1<<60 {
		memory.LimitKind = agentv1.LimitKind_LIMIT_KIND_FINITE
		memory.LimitBytes = &limit
	} else {
		memory.LimitKind = agentv1.LimitKind_LIMIT_KIND_UNLIMITED
	}
	if stat, statErr := firstKeyValues(c.fs, filepath.Join(root, "memory.stat")); statErr == nil {
		inactiveKey := "total_inactive_file"
		if stat[inactiveKey] == "" {
			inactiveKey = "inactive_file"
		}
		if inactive, ok := parseOptionalUint(stat[inactiveKey], stat[inactiveKey] != ""); ok {
			workingSet := current
			if inactive < workingSet {
				workingSet -= inactive
			} else {
				workingSet = 0
			}
			memory.WorkingSetBytes = &workingSet
		}
		if cache, ok := parseOptionalUint(stat["cache"], stat["cache"] != ""); ok {
			memory.CacheBytes = &cache
		}
	}
	if failcnt, failErr := firstUintFile(c.fs, filepath.Join(root, "memory.failcnt")); failErr == nil {
		memory.OomTotal = &failcnt
	}
	return memory, availableStatus(sampledAt)
}

func (c *Collector) cgroupV1ControllerRoots(root string, controllers ...string) []string {
	// Compatibility fallback for fixtures and older deployments that do not
	// expose /proc/self/mountinfo. Real Linux collection uses resolved mount
	// paths from parseCgroupMounts instead.
	relative := strings.TrimPrefix(root, c.config.CgroupRoot)
	if relative == root {
		relative = ""
	}
	var roots []string
	for _, controller := range controllers {
		roots = appendUniquePath(roots, filepath.Join(c.config.CgroupRoot, controller, relative))
		if controller != "cpu,cpuacct" {
			roots = appendUniquePath(roots, filepath.Join(c.config.CgroupRoot, controller+",cpuacct", relative))
		}
	}
	return roots
}

func (c *Collector) collectHost(sampledAt time.Time) *agentv1.ResourceScopeMetrics {
	scope := &agentv1.ResourceScopeMetrics{ScopeId: "host"}
	if cpu, status := c.collectHostCPU(sampledAt); cpu != nil {
		scope.Cpu, scope.CpuStatus = cpu, status
	} else {
		scope.CpuStatus = status
	}
	if memory, status := c.collectHostMemory(sampledAt); memory != nil {
		scope.Memory, scope.MemoryStatus = memory, status
	} else {
		scope.MemoryStatus = status
	}
	return scope
}

func availableStatus(sampledAt time.Time) *agentv1.CollectionStatus {
	return statusProto(agentv1.CollectionState_COLLECTION_STATE_AVAILABLE, sampledAt, agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_UNSPECIFIED, "")
}
func unavailableStatus(sampledAt time.Time, err error) *agentv1.CollectionStatus {
	return statusProto(agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE, sampledAt, agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_PERMISSION_DENIED, err.Error())
}

func firstUintFile(fs FileSystem, paths ...string) (uint64, error) {
	var last error
	for _, path := range paths {
		value, err := parseUintFile(fs, path)
		if err == nil {
			return value, nil
		}
		last = err
	}
	return 0, last
}
func firstText(fs FileSystem, paths ...string) (string, error) {
	var last error
	for _, path := range paths {
		value, err := readText(fs, path)
		if err == nil {
			return value, nil
		}
		last = err
	}
	return "", last
}
func firstKeyValues(fs FileSystem, paths ...string) (map[string]string, error) {
	var last error
	for _, path := range paths {
		value, err := readKeyValues(fs, path)
		if err == nil {
			return value, nil
		}
		last = err
	}
	return nil, last
}
