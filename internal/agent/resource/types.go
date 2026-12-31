package resource

import (
	"context"
	"fmt"
	"os"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

const (
	SchemaVersionV2                uint32 = 2
	DefaultSampleInterval                 = 5 * time.Second
	DefaultTopologyRefreshInterval        = 5 * time.Minute
	MinSampleInterval                     = 2 * time.Second
	MaxSampleInterval                     = 30 * time.Second
)

// FileSystem is the small host-I/O surface used by the collector. Keeping it
// injectable makes cgroup/proc fixtures deterministic and avoids coupling
// unit tests to the host running them.
type FileSystem interface {
	ReadFile(string) ([]byte, error)
	ReadDir(string) ([]os.DirEntry, error)
	Statfs(string) (StatfsInfo, error)
}

type StatfsInfo struct {
	BlockSize      uint64
	Blocks         uint64
	BlocksFree     uint64
	BlocksAvail    uint64
	FilesystemType string
	InodesTotal    uint64
	InodesFree     uint64
	ReadOnly       bool
}

type Config struct {
	ProcRoot   string
	SysRoot    string
	CgroupRoot string
	// Environment is an explicit deployment declaration. Cgroup mode is
	// detected independently from /proc/self/cgroup.
	Environment agentv1.ResourceEnvironment
	// RclonePID is captured for this Agent generation. If rclone is restarted
	// under the same Agent, the process scope becomes unavailable until a new
	// PID is supplied by a new Agent generation.
	RclonePID int
	// RcloneInfo carries static rclone deployment configuration that is
	// reported verbatim in every snapshot. Nil omits the rclone info section.
	RcloneInfo *agentv1.RcloneInfoMetrics
	// RcloneStats fetches live rclone business statistics (RC core/stats,
	// global aggregation). Optional; when nil the dynamic fields stay
	// omitted instead of surfacing errors.
	RcloneStats             func(ctx context.Context) (*agentv1.RcloneInfoMetrics, error)
	SampleInterval          time.Duration
	TopologyRefreshInterval time.Duration
	ExtraPaths              []PathSpec
	MaxFilesystems          int
}

type PathSpec struct {
	Path string
	Role string
}

func (c Config) withDefaults() Config {
	if c.ProcRoot == "" {
		c.ProcRoot = "/proc"
	}
	if c.SysRoot == "" {
		c.SysRoot = "/sys"
	}
	if c.CgroupRoot == "" {
		c.CgroupRoot = "/sys/fs/cgroup"
	}
	if c.SampleInterval == 0 {
		c.SampleInterval = DefaultSampleInterval
	}
	if c.TopologyRefreshInterval == 0 {
		c.TopologyRefreshInterval = DefaultTopologyRefreshInterval
	}
	if c.MaxFilesystems == 0 {
		c.MaxFilesystems = 64
	}
	if c.Environment == agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_UNSPECIFIED {
		c.Environment = agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_BARE_METAL
	}
	return c
}

func (c Config) Validate() error {
	if c.SampleInterval < MinSampleInterval || c.SampleInterval > MaxSampleInterval {
		return fmt.Errorf("sample interval must be between 2s and 30s")
	}
	if c.MaxFilesystems < 1 || c.MaxFilesystems > 64 {
		return fmt.Errorf("max filesystems must be between 1 and 64")
	}
	if c.TopologyRefreshInterval <= 0 {
		return fmt.Errorf("topology refresh interval must be positive")
	}
	if c.Environment != agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_BARE_METAL && c.Environment != agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER {
		return fmt.Errorf("resource environment must be bare_metal or container")
	}
	return nil
}

type Topology struct {
	Environment           agentv1.ResourceEnvironment
	CgroupMode            agentv1.CgroupMode
	CgroupPath            string
	CgroupMounts          []CgroupMount
	Generation            string
	DetectionErrorCode    agentv1.CollectionErrorCode
	DetectionErrorMessage string
}

// CgroupMount describes the cgroup filesystem path visible to this Agent.
// The path in /proc/self/cgroup is relative to the hierarchy root, which is
// not necessarily the directory mounted at CgroupRoot (especially inside a
// cgroup namespace). ResolvedPath is the path that should be read.
type CgroupMount struct {
	MountPoint   string
	MountRoot    string
	ResolvedPath string
	Controllers  []string
	Unified      bool
}

type CollectionStatus struct {
	State        agentv1.CollectionState
	SampledAt    time.Time
	ErrorCode    agentv1.CollectionErrorCode
	ErrorMessage string
}

type Collector struct {
	fs       FileSystem
	config   Config
	sequence uint64
}

type osFileSystem struct{}

func (osFileSystem) ReadFile(path string) ([]byte, error)       { return os.ReadFile(path) }
func (osFileSystem) ReadDir(path string) ([]os.DirEntry, error) { return os.ReadDir(path) }

func (osFileSystem) Statfs(path string) (StatfsInfo, error) {
	return statfs(path)
}
