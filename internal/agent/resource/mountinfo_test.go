package resource

import (
	"context"
	"os"
	"runtime"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

func TestParseCgroupMountsUsesMountRoot(t *testing.T) {
	cgroup := "2:cpu,cpuacct:/system.slice/containerd.service/pod.slice/worker\n3:memory:/system.slice/containerd.service/pod.slice/worker\n"
	mountInfo := "40 1 0:25 /system.slice/containerd.service/pod.slice/worker /sys/fs/cgroup/cpu,cpuacct rw,relatime - cgroup cgroup rw,cpu,cpuacct\n" +
		"41 1 0:27 /system.slice/containerd.service/pod.slice/worker /sys/fs/cgroup/memory rw,relatime - cgroup cgroup rw,memory\n"

	mounts := parseCgroupMounts(cgroup, mountInfo, "/sys/fs/cgroup")
	if len(mounts) != 2 {
		t.Fatalf("mounts = %+v, want two controller mounts", mounts)
	}
	if mounts[0].ResolvedPath != "/sys/fs/cgroup/cpu,cpuacct" || mounts[1].ResolvedPath != "/sys/fs/cgroup/memory" {
		t.Fatalf("resolved mounts = %+v", mounts)
	}
}

func TestParseCgroupMountsHandlesHostMountedHierarchy(t *testing.T) {
	cgroup := "0::/kubepods.slice/pod.slice/worker\n"
	mountInfo := "50 1 0:34 / /sys/fs/cgroup rw,relatime - cgroup2 cgroup rw\n"

	mounts := parseCgroupMounts(cgroup, mountInfo, "/sys/fs/cgroup")
	if len(mounts) != 1 || mounts[0].ResolvedPath != "/sys/fs/cgroup/kubepods.slice/pod.slice/worker" || !mounts[0].Unified {
		t.Fatalf("mounts = %+v", mounts)
	}
}

func TestParseMountInfoDecodesEscapedFields(t *testing.T) {
	mounts := parseMountInfo("50 1 0:34 / /sys/fs/cgroup/my\\040cgroup rw,relatime - cgroup2 cgroup rw\n")
	if len(mounts) != 1 || mounts[0].MountPoint != "/sys/fs/cgroup/my cgroup" {
		t.Fatalf("mounts = %+v", mounts)
	}
}

func TestParseFilesystemMountInfoAndFindsLongestMatch(t *testing.T) {
	mounts := parseFilesystemMountInfo("50 1 0:34 / / rw,relatime - overlay overlay rw\n" +
		"51 1 0:35 / /var/lib rw,nosuid - ext4 /dev/sda1 rw\n")
	if len(mounts) != 2 {
		t.Fatalf("mounts=%+v", mounts)
	}
	mount, ok := findFilesystemMount("/var/lib/data", mounts)
	if !ok || mount.MountPoint != "/var/lib" || mount.Type != "ext4" || mount.Source != "/dev/sda1" {
		t.Fatalf("mount=%+v found=%t", mount, ok)
	}
	root, ok := findFilesystemMount("/tmp/dataflux/rclone.log", mounts)
	if !ok || root.MountPoint != "/" || root.Source != "overlay" {
		t.Fatalf("root mount=%+v found=%t", root, ok)
	}
}

func TestUsefulFilesystemMountFiltersSystemAndKeepsRemote(t *testing.T) {
	// Cases that resolve without touching the real filesystem: root is always
	// kept, system paths are always dropped, and fuse types are kept by their
	// mountinfo type string alone.
	fs := fixtureFS{
		files: map[string]string{},
		stats: map[string]StatfsInfo{},
	}
	tests := []struct {
		name  string
		mount FilesystemMount
		want  bool
	}{
		{name: "root", mount: FilesystemMount{MountPoint: "/", Type: "ext4"}, want: true},
		{name: "proc", mount: FilesystemMount{MountPoint: "/proc", Type: "proc"}, want: false},
		{name: "docker overlay", mount: FilesystemMount{MountPoint: "/var/lib/docker/overlay2/x/merged", Type: "overlay"}, want: false},
		{name: "docker netns", mount: FilesystemMount{MountPoint: "/run/docker/netns/x", Type: "nsfs"}, want: false},
		// A fuse mount under a system path is still filtered by path first.
		{name: "application fuse mount", mount: FilesystemMount{MountPoint: "/tmp/.mount_app", Type: "fuse.app"}, want: false},
		// fuse/fuse.* mounts outside system paths are kept by type alone, no statfs.
		{name: "bare fuse mount", mount: FilesystemMount{MountPoint: "/mnt/fuse", Type: "fuse"}, want: true},
		{name: "rclone remote", mount: FilesystemMount{MountPoint: "/mnt/rclone", Type: "fuse.rclone"}, want: true},
		// A non-fuse mount whose mount point does not exist fails statfs and is dropped.
		{name: "missing local mount", mount: FilesystemMount{MountPoint: "/nonexistent-dataflux-mount", Type: "ext4"}, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isUsefulFilesystemMount(tt.mount, fs); got != tt.want {
				t.Fatalf("isUsefulFilesystemMount(%+v)=%t, want %t", tt.mount, got, tt.want)
			}
		})
	}

	// A real, existing mount point outside the system-path filter resolves its
	// filesystem type via statfs and is kept when the magic is recognized. The
	// working directory is a stable existing path for this; skip when its magic
	// is not in the known map so the suite stays portable.
	t.Run("existing local mount via statfs", func(t *testing.T) {
		dir, err := os.Getwd()
		if err != nil {
			t.Fatalf("getwd: %v", err)
		}
		if isSystemFilesystemMountPoint(dir) {
			t.Skipf("working directory %q is under a system path filter", dir)
		}
		// Try to statfs the working directory - if it fails or returns unknown type, skip
		info, err := osFileSystem{}.Statfs(dir)
		if err != nil || info.FilesystemType == "unknown" {
			t.Skipf("working directory filesystem not accessible or magic not in known map: %v", err)
		}
		if !isUsefulFilesystemMount(FilesystemMount{MountPoint: dir, Type: "ext4"}, osFileSystem{}) {
			t.Fatalf("existing local mount %q should be useful", dir)
		}
	})
}

func TestStatfsRejectsMissingPath(t *testing.T) {
	_, err := osFileSystem{}.Statfs("/nonexistent-dataflux-mount")
	if err == nil {
		t.Fatal("expected error for a path that does not exist")
	}
}

func TestCollectorUsesResolvedCgroupMountPaths(t *testing.T) {
	cgroup := "2:cpu,cpuacct:/system.slice/containerd.service/pod.slice/worker\n3:memory:/system.slice/containerd.service/pod.slice/worker\n"
	mountInfo := "40 1 0:25 /system.slice/containerd.service/pod.slice/worker /sys/fs/cgroup/cpu,cpuacct rw,relatime - cgroup cgroup rw,cpu,cpuacct\n" +
		"41 1 0:27 /system.slice/containerd.service/pod.slice/worker /sys/fs/cgroup/memory rw,relatime - cgroup cgroup rw,memory\n"
	fs := fixtureFS{files: map[string]string{
		"/proc/self/cgroup":                            cgroup,
		"/proc/self/mountinfo":                         mountInfo,
		"/sys/fs/cgroup/cpu,cpuacct/cpuacct.usage":     "2500000",
		"/sys/fs/cgroup/cpu,cpuacct/cpu.cfs_quota_us":  "200000",
		"/sys/fs/cgroup/cpu,cpuacct/cpu.cfs_period_us": "100000",
		"/sys/fs/cgroup/memory/memory.usage_in_bytes":  "4096",
		"/sys/fs/cgroup/memory/memory.limit_in_bytes":  "8192",
		"/sys/fs/cgroup/memory/memory.stat":            "total_inactive_file 1024\n",
	}, stats: map[string]StatfsInfo{}}
	collector, err := NewCollectorWithFileSystem(Config{SampleInterval: 5 * time.Second, Environment: agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER}, fs)
	if err != nil {
		t.Fatal(err)
	}
	topology, err := collector.Detect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := collector.Collect(context.Background(), topology)
	if err != nil {
		t.Fatal(err)
	}
	if topology.CgroupMode != agentv1.CgroupMode_CGROUP_MODE_V1 {
		t.Fatalf("topology mode = %v", topology.CgroupMode)
	}
	if snapshot.GetServiceCgroup().GetCpu().GetUsageNanosecondsTotal() != 2500000 {
		t.Fatalf("cpu = %+v", snapshot.GetServiceCgroup().GetCpu())
	}
	if snapshot.GetServiceCgroup().GetMemory().GetCurrentBytes() != 4096 {
		t.Fatalf("memory = %+v", snapshot.GetServiceCgroup().GetMemory())
	}
	if snapshot.GetHost() != nil {
		t.Fatalf("container sample unexpectedly includes host scope: %+v", snapshot.GetHost())
	}
}

func TestCollectorUsesResolvedV2MountPath(t *testing.T) {
	cgroup := "0::/kubepods.slice/pod.slice/worker\n"
	mountInfo := "50 1 0:34 / /sys/fs/cgroup rw,relatime - cgroup2 cgroup rw\n"
	fs := fixtureFS{files: map[string]string{
		"/proc/self/cgroup":    cgroup,
		"/proc/self/mountinfo": mountInfo,
		"/sys/fs/cgroup/kubepods.slice/pod.slice/worker/cpu.stat":       "usage_usec 42\n",
		"/sys/fs/cgroup/kubepods.slice/pod.slice/worker/cpu.max":        "max 100000\n",
		"/sys/fs/cgroup/kubepods.slice/pod.slice/worker/memory.current": "2048\n",
		"/sys/fs/cgroup/kubepods.slice/pod.slice/worker/memory.max":     "max\n",
	}, stats: map[string]StatfsInfo{}}
	collector, err := NewCollectorWithFileSystem(Config{SampleInterval: 5 * time.Second, Environment: agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER}, fs)
	if err != nil {
		t.Fatal(err)
	}
	topology, err := collector.Detect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := collector.Collect(context.Background(), topology)
	if err != nil {
		t.Fatal(err)
	}
	if topology.CgroupMode != agentv1.CgroupMode_CGROUP_MODE_V2 {
		t.Fatalf("topology mode = %v", topology.CgroupMode)
	}
	if snapshot.GetServiceCgroup().GetCpu().GetUsageNanosecondsTotal() != 42000 {
		t.Fatalf("cpu = %+v", snapshot.GetServiceCgroup().GetCpu())
	}
	if got := snapshot.GetServiceCgroup().GetCpu().GetCapacityCores(); got != float64(runtime.NumCPU()) {
		t.Fatalf("v2 unlimited cpu capacity = %v, want %d", got, runtime.NumCPU())
	}
	if snapshot.GetServiceCgroup().GetMemory().GetCurrentBytes() != 2048 {
		t.Fatalf("memory = %+v", snapshot.GetServiceCgroup().GetMemory())
	}
	if snapshot.GetHost() != nil {
		t.Fatalf("container sample unexpectedly includes host scope: %+v", snapshot.GetHost())
	}
}

func TestCollectorReportsEffectiveV2WhenLegacyV1HierarchyIsAlsoVisible(t *testing.T) {
	cgroup := "1:name=systemd:/worker\n2:cpu,cpuacct:/worker\n3:memory:/worker\n0::/worker\n"
	mountInfo := "40 1 0:25 / /sys/fs/cgroup/cpu,cpuacct rw,relatime - cgroup cgroup rw,cpu,cpuacct\n" +
		"41 1 0:27 / /sys/fs/cgroup/memory rw,relatime - cgroup cgroup rw,memory\n" +
		"42 1 0:28 / /sys/fs/cgroup/unified rw,relatime - cgroup2 cgroup2 rw\n"
	fs := fixtureFS{files: map[string]string{
		"/proc/self/cgroup":                            cgroup,
		"/proc/self/mountinfo":                         mountInfo,
		"/sys/fs/cgroup/unified/worker/cpu.stat":       "usage_usec 42\n",
		"/sys/fs/cgroup/unified/worker/memory.current": "2048\n",
	}, stats: map[string]StatfsInfo{}}
	collector, err := NewCollectorWithFileSystem(Config{SampleInterval: 5 * time.Second, Environment: agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER}, fs)
	if err != nil {
		t.Fatal(err)
	}
	topology, err := collector.Detect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if topology.CgroupMode != agentv1.CgroupMode_CGROUP_MODE_V2 {
		t.Fatalf("effective topology mode = %v, want v2", topology.CgroupMode)
	}
}
