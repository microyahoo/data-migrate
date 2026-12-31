package resource

import (
	"context"
	"crypto/sha256"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/resource/filesystem"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func NewCollector(config Config) (*Collector, error) {
	config = config.withDefaults()
	if err := config.Validate(); err != nil {
		return nil, err
	}
	return &Collector{fs: osFileSystem{}, config: config}, nil
}

// NewCollectorWithFileSystem is intended for fixture-driven tests and for
// future platform-specific readers.
func NewCollectorWithFileSystem(config Config, fs FileSystem) (*Collector, error) {
	if fs == nil {
		return nil, fmt.Errorf("resource collector filesystem is required")
	}
	config = config.withDefaults()
	if err := config.Validate(); err != nil {
		return nil, err
	}
	return &Collector{fs: fs, config: config}, nil
}

func (c *Collector) SampleInterval() time.Duration { return c.config.SampleInterval }

func (c *Collector) TopologyRefreshInterval() time.Duration { return c.config.TopologyRefreshInterval }

func (c *Collector) Detect(_ context.Context) (Topology, error) {
	return c.detect()
}

func (c *Collector) detect() (Topology, error) {
	data, err := c.fs.ReadFile(filepath.Join(c.config.ProcRoot, "self", "cgroup"))
	if err != nil {
		return Topology{Environment: c.config.Environment, CgroupMode: agentv1.CgroupMode_CGROUP_MODE_UNKNOWN}, err
	}
	rawMode, _ := detectCgroupMode(string(data))
	v1Relative, v2Relative := detectCgroupPaths(string(data))
	mountInfo, _ := c.fs.ReadFile(filepath.Join(c.config.ProcRoot, "self", "mountinfo"))
	resolvedMounts := parseCgroupMounts(string(data), string(mountInfo), c.config.CgroupRoot)
	mode, relative := c.detectEffectiveCgroupMode(rawMode, v1Relative, v2Relative, resolvedMounts)
	return Topology{
		Environment:  c.config.Environment,
		CgroupMode:   mode,
		CgroupPath:   filepath.Join(c.config.CgroupRoot, relative),
		CgroupMounts: resolvedMounts,
		Generation:   topologyGeneration(c.config.Environment, mode, filepath.Join(c.config.CgroupRoot, relative)),
	}, nil
}

func topologyGeneration(environment agentv1.ResourceEnvironment, mode agentv1.CgroupMode, path string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d:%d:%s", environment, mode, path)))
	return fmt.Sprintf("%x", sum[:8])
}

func detectCgroupMode(content string) (agentv1.CgroupMode, string) {
	v1Path, v2Path := detectCgroupPaths(content)
	switch {
	case v1Path != "" && v2Path != "":
		return agentv1.CgroupMode_CGROUP_MODE_HYBRID, v2Path
	case v2Path != "":
		return agentv1.CgroupMode_CGROUP_MODE_V2, v2Path
	case v1Path != "":
		return agentv1.CgroupMode_CGROUP_MODE_V1, v1Path
	default:
		return agentv1.CgroupMode_CGROUP_MODE_NONE, ""
	}
}

func detectCgroupPaths(content string) (v1Path, v2Path string) {
	var hasV1, hasV2 bool
	for _, line := range strings.Split(content, "\n") {
		parts := strings.SplitN(strings.TrimSpace(line), ":", 3)
		if len(parts) != 3 {
			continue
		}
		if parts[0] == "0" {
			hasV2 = true
			v2Path = parts[2]
		} else if parts[2] != "" {
			hasV1 = true
			if v1Path == "" {
				v1Path = parts[2]
			}
		}
	}
	if !hasV1 {
		v1Path = ""
	}
	if !hasV2 {
		v2Path = ""
	}
	return v1Path, v2Path
}

// detectEffectiveCgroupMode reports the hierarchy that actually supplies the
// service CPU/memory metrics. A host can expose both cgroup v1 and v2 (for
// example, a legacy systemd hierarchy alongside a unified mount) while the
// Worker resource controllers are entirely on one side. Such a topology is
// reported as v1 or v2, not hybrid. Hybrid is reserved for CPU/memory being
// supplied by different hierarchies.
func (c *Collector) detectEffectiveCgroupMode(rawMode agentv1.CgroupMode, v1Relative, v2Relative string, mounts []CgroupMount) (agentv1.CgroupMode, string) {
	v1Topology := Topology{CgroupMounts: mounts, CgroupPath: filepath.Join(c.config.CgroupRoot, v1Relative)}
	v2Topology := Topology{CgroupMounts: mounts, CgroupPath: filepath.Join(c.config.CgroupRoot, v2Relative)}
	v1CPU := c.hasV1CPU(c.cgroupV1Roots(v1Topology, "cpu", "cpuacct"))
	v1Memory := c.hasV1Memory(c.cgroupV1Roots(v1Topology, "memory"))
	v2CPU := c.hasV2CPU(c.cgroupV2Roots(v2Topology))
	v2Memory := c.hasV2Memory(c.cgroupV2Roots(v2Topology))

	// The collector prefers v2 for a domain and falls back to v1 only when
	// the v2 domain is unavailable. Match that selection when reporting mode.
	usesV2 := v2CPU || v2Memory
	usesV1 := (!v2CPU && v1CPU) || (!v2Memory && v1Memory)
	switch {
	case usesV1 && usesV2:
		return agentv1.CgroupMode_CGROUP_MODE_HYBRID, v2Relative
	case usesV2:
		return agentv1.CgroupMode_CGROUP_MODE_V2, v2Relative
	case usesV1:
		return agentv1.CgroupMode_CGROUP_MODE_V1, v1Relative
	case rawMode == agentv1.CgroupMode_CGROUP_MODE_HYBRID:
		return agentv1.CgroupMode_CGROUP_MODE_UNKNOWN, v2Relative
	case rawMode == agentv1.CgroupMode_CGROUP_MODE_V2:
		return rawMode, v2Relative
	default:
		return rawMode, v1Relative
	}
}

func (c *Collector) hasV1CPU(roots []string) bool {
	for _, root := range roots {
		if _, err := parseUintFile(c.fs, filepath.Join(root, "cpuacct.usage")); err == nil {
			return true
		}
	}
	return false
}

func (c *Collector) hasV1Memory(roots []string) bool {
	for _, root := range roots {
		if _, err := parseUintFile(c.fs, filepath.Join(root, "memory.usage_in_bytes")); err == nil {
			return true
		}
	}
	return false
}

func (c *Collector) hasV2CPU(roots []string) bool {
	for _, root := range roots {
		values, err := readKeyValues(c.fs, filepath.Join(root, "cpu.stat"))
		if err != nil {
			continue
		}
		if value, ok := values["usage_usec"]; ok {
			if _, err := strconv.ParseUint(value, 10, 64); err == nil {
				return true
			}
		}
	}
	return false
}

func (c *Collector) hasV2Memory(roots []string) bool {
	for _, root := range roots {
		if _, err := parseUintFile(c.fs, filepath.Join(root, "memory.current")); err == nil {
			return true
		}
	}
	return false
}

func (c *Collector) Collect(ctx context.Context, topology Topology) (*agentv1.ResourceMetrics, error) {
	return c.collect(ctx, topology)
}

func (c *Collector) collect(ctx context.Context, topology Topology) (*agentv1.ResourceMetrics, error) {
	now := time.Now().UTC()
	c.sequence++
	metrics := &agentv1.ResourceMetrics{
		Environment:                          topology.Environment,
		CgroupMode:                           topology.CgroupMode,
		TopologyGeneration:                   topology.Generation,
		SchemaVersion:                        SchemaVersionV2,
		SampledAt:                            timestamppb.New(now),
		ConfiguredSampleIntervalMilliseconds: uint32(c.config.SampleInterval / time.Millisecond),
		ResourceSequence:                     c.sequence,
	}
	metrics.HostLoad, _ = c.collectHostLoad(now)
	if topology.DetectionErrorCode != agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_UNSPECIFIED {
		metrics.CollectionErrors = append(metrics.CollectionErrors, &agentv1.CollectionError{
			Domain: agentv1.ResourceDomain_RESOURCE_DOMAIN_UNSPECIFIED,
			Code:   topology.DetectionErrorCode, Message: topology.DetectionErrorMessage, ScopeId: "topology",
		})
	}
	service := &agentv1.ResourceScopeMetrics{ScopeId: "worker"}
	service.CpuStatus = statusProto(agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE, now, agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_NOT_SUPPORTED, "CPU collector unavailable")
	service.MemoryStatus = statusProto(agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE, now, agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_NOT_SUPPORTED, "memory collector unavailable")
	switch topology.CgroupMode {
	case agentv1.CgroupMode_CGROUP_MODE_V2, agentv1.CgroupMode_CGROUP_MODE_HYBRID:
		service.Cpu, service.CpuStatus = c.collectCgroupV2CPU(c.cgroupV2Roots(topology), now)
		service.Memory, service.MemoryStatus = c.collectCgroupV2Memory(c.cgroupV2Roots(topology), now)
		if topology.CgroupMode == agentv1.CgroupMode_CGROUP_MODE_HYBRID {
			if service.Cpu == nil || service.CpuStatus.GetState() != agentv1.CollectionState_COLLECTION_STATE_AVAILABLE {
				service.Cpu, service.CpuStatus = c.collectCgroupV1CPU(c.cgroupV1Roots(topology, "cpu", "cpuacct"), now)
			}
			if service.Memory == nil || service.MemoryStatus.GetState() != agentv1.CollectionState_COLLECTION_STATE_AVAILABLE {
				service.Memory, service.MemoryStatus = c.collectCgroupV1Memory(c.cgroupV1Roots(topology, "memory"), now)
			}
		}
	case agentv1.CgroupMode_CGROUP_MODE_V1:
		service.Cpu, service.CpuStatus = c.collectCgroupV1CPU(c.cgroupV1Roots(topology, "cpu", "cpuacct"), now)
		service.Memory, service.MemoryStatus = c.collectCgroupV1Memory(c.cgroupV1Roots(topology, "memory"), now)
	}
	metrics.ServiceCgroup = service
	if topology.CgroupMode == agentv1.CgroupMode_CGROUP_MODE_V2 || topology.CgroupMode == agentv1.CgroupMode_CGROUP_MODE_HYBRID {
		metrics.CollectionErrors = append(metrics.CollectionErrors, c.collectCgroupV2Pressure(service, c.cgroupV2Roots(topology))...)
	}
	if topology.Environment == agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_BARE_METAL {
		metrics.Host = c.collectHost(now)
		metrics.CollectionErrors = append(metrics.CollectionErrors, c.collectHostPressure(metrics.Host)...)
	}
	if c.config.RclonePID > 0 {
		process, status := c.collectProcess(c.config.RclonePID, now)
		metrics.RcloneProcess = &agentv1.ResourceScopeMetrics{ScopeId: "rclone", Process: process, ProcessStatus: status}
	}
	if c.config.RcloneInfo != nil || c.config.RcloneStats != nil {
		var rcloneErr *agentv1.CollectionError
		metrics.RcloneInfo, rcloneErr = c.collectRcloneInfo(ctx)
		if rcloneErr != nil {
			metrics.CollectionErrors = append(metrics.CollectionErrors, rcloneErr)
		}
	}
	var filesystemTruncated bool
	metrics.Filesystems, filesystemTruncated = c.collectFilesystems(now)
	var deviceErrors []*agentv1.CollectionError
	metrics.BlockDevices, metrics.NetworkInterfaces, deviceErrors, metrics.Truncated = c.collectProcDevices(now)
	metrics.CollectionErrors = append(metrics.CollectionErrors, deviceErrors...)
	metrics.Truncated = metrics.Truncated || filesystemTruncated
	return metrics, nil
}

// collectRcloneInfo merges static rclone deployment configuration with live
// business statistics from the RC API. Static fields are always reported when
// configured; dynamic fields are best-effort and a failing RC call surfaces as
// a collection error on the RESOURCE_DOMAIN_RCLONE domain instead of dropping
// the static section.
func (c *Collector) collectRcloneInfo(ctx context.Context) (*agentv1.RcloneInfoMetrics, *agentv1.CollectionError) {
	var info *agentv1.RcloneInfoMetrics
	if c.config.RcloneInfo != nil {
		info = proto.Clone(c.config.RcloneInfo).(*agentv1.RcloneInfoMetrics)
	}
	if c.config.RcloneStats == nil {
		return info, nil
	}
	stats, err := c.config.RcloneStats(ctx)
	if err != nil {
		return info, &agentv1.CollectionError{
			Domain:  agentv1.ResourceDomain_RESOURCE_DOMAIN_RCLONE,
			ScopeId: "rclone",
			Code:    agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_TRANSIENT_IO,
			Message: fmt.Sprintf("rclone rc core/stats: %v", err),
		}
	}
	if info == nil {
		info = &agentv1.RcloneInfoMetrics{}
	}
	if stats != nil {
		info.TransferSpeedBytesPerSecond = stats.TransferSpeedBytesPerSecond
		info.BytesTransferredTotal = stats.BytesTransferredTotal
		info.TransfersCompletedTotal = stats.TransfersCompletedTotal
		info.TransfersPending = stats.TransfersPending
		info.TransfersInProgress = stats.TransfersInProgress
		info.RetryErrors = stats.RetryErrors
		info.LastError = stats.LastError
	}
	return info, nil
}

func (c *Collector) cgroupV1Roots(topology Topology, controllers ...string) []string {
	var roots []string
	for _, mount := range topology.CgroupMounts {
		if mount.Unified || mount.ResolvedPath == "" || !controllersOverlap(mount.Controllers, controllers) {
			continue
		}
		roots = appendUniquePath(roots, mount.ResolvedPath)
	}
	if len(roots) == 0 {
		roots = append(roots, topology.CgroupPath)
		roots = append(roots, c.cgroupV1ControllerRoots(topology.CgroupPath, controllers...)...)
	}
	return appendUniquePaths(nil, roots...)
}

func (c *Collector) cgroupV2Roots(topology Topology) []string {
	var roots []string
	for _, mount := range topology.CgroupMounts {
		if mount.Unified && mount.ResolvedPath != "" {
			roots = appendUniquePath(roots, mount.ResolvedPath)
		}
	}
	if len(roots) == 0 {
		roots = append(roots, topology.CgroupPath)
	}
	return appendUniquePaths(nil, roots...)
}

func appendUniquePath(paths []string, path string) []string {
	for _, existing := range paths {
		if existing == path {
			return paths
		}
	}
	return append(paths, path)
}

func appendUniquePaths(paths []string, additions ...string) []string {
	for _, path := range additions {
		if path != "" {
			paths = appendUniquePath(paths, path)
		}
	}
	return paths
}

func (c *Collector) collectFilesystems(sampledAt time.Time) ([]*agentv1.FilesystemMetrics, bool) {
	mountInfo, _ := c.fs.ReadFile(filepath.Join(c.config.ProcRoot, "self", "mountinfo"))
	mounts := parseFilesystemMountInfo(string(mountInfo))
	paths := make([]PathSpec, 0, len(c.config.ExtraPaths)+len(mounts)+1)
	// The root filesystem is the one local filesystem that is always useful.
	paths = appendFilesystemPath(paths, PathSpec{Path: "/", Role: "root"}, mounts)
	// Explicit paths identify Worker data/log locations. Resolve them to their
	// containing mount so a log file under / does not create a duplicate row.
	for _, spec := range c.config.ExtraPaths {
		path := filepath.Clean(spec.Path)
		if path == "." || path == "" {
			continue
		}
		if mount, ok := findFilesystemMount(path, mounts); ok {
			if filepath.Clean(mount.MountPoint) != "/" && isSystemFilesystemMountPoint(filepath.Clean(mount.MountPoint)) {
				continue
			}
			if filepath.Clean(mount.MountPoint) != "/" {
				path = mount.MountPoint
			}
		} else {
			// Without mountinfo we cannot tell whether an explicit path is a
			// Worker remote or just an arbitrary local directory. Keep the
			// contract strict and rely on the root row in that case.
			continue
		}
		paths = appendFilesystemPath(paths, PathSpec{Path: path, Role: spec.Role}, mounts)
	}
	for _, mount := range mounts {
		if !isUsefulFilesystemMount(mount, c.fs) {
			continue
		}
		paths = appendFilesystemPath(paths, PathSpec{Path: mount.MountPoint, Role: "remote"}, mounts)
	}
	truncated := false
	if len(paths) > c.config.MaxFilesystems {
		paths = paths[:c.config.MaxFilesystems]
		truncated = true
	}
	filesystems := make([]*agentv1.FilesystemMetrics, 0, len(paths))
	for index, spec := range paths {
		path := filepath.Clean(spec.Path)
		id := fmt.Sprintf("fs-%d", index)
		if path == "." || path == "" {
			path = "/"
		}
		filesystem := &agentv1.FilesystemMetrics{FilesystemId: id, Role: spec.Role, Path: path}
		if mount, ok := findFilesystemMount(path, mounts); ok {
			filesystem.MountSource = mount.Source
			filesystem.MountOptions = mount.Options
			filesystem.MountPoint = mount.MountPoint
			filesystem.FilesystemType = mount.Type
		}
		stats, err := c.fs.Statfs(path)
		if err != nil {
			// mountinfo is visibility information, not a readability guarantee.
			// Skip inaccessible implementation mounts rather than surfacing them
			// as Worker resource collection errors.
			continue
		}
		total := stats.BlockSize * stats.Blocks
		available := stats.BlockSize * stats.BlocksAvail
		if total > 0 {
			filesystem.TotalBytes = &total
			filesystem.AvailableBytes = &available
		}
		filesystem.ReadOnly = stats.ReadOnly
		if filesystem.FilesystemType == "" && stats.FilesystemType != "" && stats.FilesystemType != "unknown" {
			filesystem.FilesystemType = stats.FilesystemType
		}
		if stats.InodesTotal > 0 {
			filesystem.InodesTotal = &stats.InodesTotal
			filesystem.InodesAvailable = &stats.InodesFree
		}
		filesystem.Status = statusProto(agentv1.CollectionState_COLLECTION_STATE_AVAILABLE, sampledAt, agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_UNSPECIFIED, "")
		filesystems = append(filesystems, filesystem)
	}
	return filesystems, truncated
}

func appendFilesystemPath(paths []PathSpec, spec PathSpec, mounts []FilesystemMount) []PathSpec {
	if mount, found := findFilesystemMount(spec.Path, mounts); found && filesystem.IsPseudoType(mount.Type) {
		return paths
	}
	key := filesystemPathKey(spec.Path, mounts)
	for _, existing := range paths {
		if filesystemPathKey(existing.Path, mounts) == key {
			return paths
		}
	}
	return append(paths, spec)
}

func filesystemPathKey(path string, mounts []FilesystemMount) string {
	if mount, ok := findFilesystemMount(path, mounts); ok {
		return filepath.Clean(mount.MountPoint)
	}
	return filepath.Clean(path)
}

func statusProto(state agentv1.CollectionState, sampledAt time.Time, code agentv1.CollectionErrorCode, message string) *agentv1.CollectionStatus {
	return &agentv1.CollectionStatus{State: state, SampledAt: timestamppb.New(sampledAt), ErrorCode: code, ErrorMessage: message}
}

func parseUintFile(fs FileSystem, path string) (uint64, error) {
	b, err := fs.ReadFile(path)
	if err != nil {
		return 0, err
	}
	return strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
}
