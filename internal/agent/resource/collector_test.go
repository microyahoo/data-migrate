package resource

import (
	"context"
	"errors"
	"os"
	"runtime"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

type fixtureFS struct {
	files map[string]string
	stats map[string]StatfsInfo
}

func (f fixtureFS) ReadFile(path string) ([]byte, error) {
	value, ok := f.files[path]
	if !ok {
		return nil, os.ErrNotExist
	}
	return []byte(value), nil
}

func (f fixtureFS) ReadDir(string) ([]os.DirEntry, error) { return nil, errors.New("not implemented") }

func (f fixtureFS) Statfs(path string) (StatfsInfo, error) {
	value, ok := f.stats[path]
	if !ok {
		return StatfsInfo{}, os.ErrNotExist
	}
	return value, nil
}

func TestDetectCgroupMode(t *testing.T) {
	tests := []struct {
		name string
		text string
		mode agentv1.CgroupMode
		path string
	}{
		{name: "v2", text: "0::/kubepods.slice/worker", mode: agentv1.CgroupMode_CGROUP_MODE_V2, path: "/kubepods.slice/worker"},
		{name: "v1", text: "2:cpu:/kubepods/worker\n3:memory:/kubepods/worker", mode: agentv1.CgroupMode_CGROUP_MODE_V1, path: "/kubepods/worker"},
		{name: "hybrid", text: "0::/worker\n1:name=systemd:/worker", mode: agentv1.CgroupMode_CGROUP_MODE_HYBRID, path: "/worker"},
		{name: "none", text: "", mode: agentv1.CgroupMode_CGROUP_MODE_NONE},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mode, path := detectCgroupMode(tt.text)
			if mode != tt.mode || path != tt.path {
				t.Fatalf("detectCgroupMode() = %v, %q; want %v, %q", mode, path, tt.mode, tt.path)
			}
		})
	}
}

func TestCollectorEnvironmentIsIndependentFromCgroupMode(t *testing.T) {
	baseFiles := map[string]string{
		"/proc/stat":      "cpu 100 0 0 50 10 0 0 0 0 0\n",
		"/proc/meminfo":   "MemTotal: 1024 kB\nMemAvailable: 256 kB\n",
		"/proc/loadavg":   "0 0 0 0/0 0\n",
		"/proc/diskstats": "",
		"/proc/net/dev":   "Inter-| Receive | Transmit\n",
	}
	for _, test := range []struct {
		name        string
		environment agentv1.ResourceEnvironment
		cgroup      string
		wantHost    bool
	}{
		{name: "bare metal none", environment: agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_BARE_METAL, cgroup: "", wantHost: true},
		{name: "bare metal v1", environment: agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_BARE_METAL, cgroup: "2:cpu,cpuacct:/worker\n3:memory:/worker\n", wantHost: true},
		{name: "bare metal v2", environment: agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_BARE_METAL, cgroup: "0::/worker\n", wantHost: true},
		{name: "container none", environment: agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER, cgroup: "", wantHost: false},
		{name: "container v1", environment: agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER, cgroup: "2:cpu,cpuacct:/worker\n3:memory:/worker\n", wantHost: false},
		{name: "container v2", environment: agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER, cgroup: "0::/worker\n", wantHost: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			files := make(map[string]string, len(baseFiles)+1)
			for path, value := range baseFiles {
				files[path] = value
			}
			files["/proc/self/cgroup"] = test.cgroup
			collector, err := NewCollectorWithFileSystem(Config{
				ProcRoot: "/proc", CgroupRoot: "/sys/fs/cgroup", Environment: test.environment,
			}, fixtureFS{files: files, stats: map[string]StatfsInfo{}})
			if err != nil {
				t.Fatal(err)
			}
			topology, err := collector.Detect(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if topology.Environment != test.environment {
				t.Fatalf("topology environment=%v, want %v", topology.Environment, test.environment)
			}
			snapshot, err := collector.Collect(context.Background(), topology)
			if err != nil {
				t.Fatal(err)
			}
			if (snapshot.GetHost() != nil) != test.wantHost {
				t.Fatalf("host scope present=%t, want %t; snapshot=%+v", snapshot.GetHost() != nil, test.wantHost, snapshot)
			}
		})
	}
}

func TestTopologyGenerationIncludesEnvironment(t *testing.T) {
	path := "/sys/fs/cgroup/worker"
	mode := agentv1.CgroupMode_CGROUP_MODE_V2
	bareMetal := topologyGeneration(agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_BARE_METAL, mode, path)
	container := topologyGeneration(agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER, mode, path)
	if bareMetal == container {
		t.Fatalf("topology generation must change with environment: %q", bareMetal)
	}
}

func TestCollectorCollectsCgroupV2AndFilesystem(t *testing.T) {
	fs := fixtureFS{
		files: map[string]string{
			"/proc/self/cgroup":                     "0::/worker",
			"/proc/self/mountinfo":                  "50 1 0:1 / / rw,relatime - ext4 /dev/sda1 rw\n51 1 0:2 / /data rw - ext4 /dev/sdb1 rw\n",
			"/sys/fs/cgroup/worker/cpu.stat":        "usage_usec 1234\nnr_periods 20\nnr_throttled 2\nthrottled_usec 30\n",
			"/sys/fs/cgroup/worker/cpu.max":         "200000 100000",
			"/sys/fs/cgroup/worker/memory.current":  "4096",
			"/sys/fs/cgroup/worker/memory.max":      "8192",
			"/sys/fs/cgroup/worker/memory.stat":     "inactive_file 1024\nfile 512\n",
			"/sys/fs/cgroup/worker/memory.events":   "oom 1\n",
			"/proc/loadavg":                         "1.25 2.50 3.75 1/100 42\n",
			"/sys/fs/cgroup/worker/cpu.pressure":    "some avg10=1.25 avg60=2.00 avg300=3.00 total=400\nfull avg10=0.25 avg60=0.50 avg300=0.75 total=100\n",
			"/sys/fs/cgroup/worker/memory.pressure": "some avg10=4.25 avg60=5.00 avg300=6.00 total=500\nfull avg10=1.25 avg60=2.00 avg300=3.00 total=200\n",
		},
		stats: map[string]StatfsInfo{
			"/data": {BlockSize: 4096, Blocks: 100, BlocksAvail: 25},
		},
	}
	collector, err := NewCollectorWithFileSystem(Config{
		ProcRoot:       "/proc",
		CgroupRoot:     "/sys/fs/cgroup",
		Environment:    agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER,
		SampleInterval: 5 * time.Second,
		ExtraPaths:     []PathSpec{{Path: "/data", Role: "state"}},
	}, fs)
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
	if snapshot.GetSchemaVersion() != SchemaVersionV2 || snapshot.GetResourceSequence() != 1 {
		t.Fatalf("snapshot identity = schema %d sequence %d", snapshot.GetSchemaVersion(), snapshot.GetResourceSequence())
	}
	cpu := snapshot.GetServiceCgroup().GetCpu()
	if cpu == nil || cpu.GetUsageNanosecondsTotal() != 1_234_000 || cpu.GetQuotaCores() != 2 {
		t.Fatalf("cpu = %+v", cpu)
	}
	memory := snapshot.GetServiceCgroup().GetMemory()
	if memory == nil || memory.GetCurrentBytes() != 4096 || memory.GetWorkingSetBytes() != 3072 || memory.GetOomTotal() != 1 {
		t.Fatalf("memory = %+v", memory)
	}
	if cpu.GetPressure().GetSomeAvg10() != 1.25 || cpu.GetPressure().GetFullStallMicrosecondsTotal() != 100 || memory.GetPressure().GetSomeAvg10() != 4.25 {
		t.Fatalf("PSI = cpu=%+v memory=%+v", cpu.GetPressure(), memory.GetPressure())
	}
	if snapshot.GetHostLoad().GetLoad1() != 1.25 || snapshot.GetHostLoad().GetLoad15() != 3.75 {
		t.Fatalf("host load = %+v", snapshot.GetHostLoad())
	}
	if len(snapshot.GetFilesystems()) != 1 || snapshot.GetFilesystems()[0].GetAvailableBytes() != 102400 {
		t.Fatalf("filesystems = %+v", snapshot.GetFilesystems())
	}
}

func TestCollectorCollectsFilesystemMetadataAndRemoteMountPoints(t *testing.T) {
	fs := fixtureFS{
		files: map[string]string{
			"/proc/self/mountinfo": "50 1 0:1 / / rw,relatime - ext4 /dev/sda1 rw\n" +
				"51 1 0:2 / /data rw,nosuid - nfs4 server:/export rw\n",
		},
		stats: map[string]StatfsInfo{
			"/":     {BlockSize: 4096, Blocks: 100, BlocksAvail: 25, FilesystemType: "ext4", InodesTotal: 1000, InodesFree: 400},
			"/data": {BlockSize: 4096, Blocks: 200, BlocksAvail: 50, FilesystemType: "nfs", InodesTotal: 2000, InodesFree: 1500},
		},
	}
	collector, err := NewCollectorWithFileSystem(Config{ExtraPaths: []PathSpec{{Path: "/", Role: "root"}}}, fs)
	if err != nil {
		t.Fatal(err)
	}
	filesystems, truncated := collector.collectFilesystems(time.Now().UTC())
	if truncated || len(filesystems) != 2 {
		t.Fatalf("filesystems=%+v truncated=%t", filesystems, truncated)
	}
	if filesystems[0].GetFilesystemType() != "ext4" || filesystems[0].GetMountSource() != "/dev/sda1" || filesystems[0].GetMountPoint() != "/" || filesystems[0].GetInodesTotal() != 1000 || filesystems[0].GetInodesAvailable() != 400 {
		t.Fatalf("root filesystem metadata=%+v", filesystems[0])
	}
	if filesystems[1].GetRole() != "remote" || filesystems[1].GetFilesystemType() != "nfs4" || filesystems[1].GetMountSource() != "server:/export" || filesystems[1].GetMountOptions() != "rw,nosuid" {
		t.Fatalf("data filesystem metadata=%+v", filesystems[1])
	}
}

func TestCollectorFiltersSystemMountsAndSkipsInaccessibleFilesystems(t *testing.T) {
	fs := fixtureFS{
		files: map[string]string{
			"/proc/self/mountinfo": "50 1 0:1 / / rw,relatime - ext4 /dev/sda1 rw\n" +
				"51 1 0:2 / /proc rw,nosuid - proc proc rw\n" +
				"52 1 0:3 / /sys rw,nosuid - sysfs sysfs rw\n" +
				"53 1 0:4 / /var/lib/docker/overlay2/x/merged rw - overlay overlay rw\n" +
				"54 1 0:5 / /run/docker/netns/x rw - nsfs nsfs rw\n" +
				"55 1 0:6 / /local rw - ext4 /dev/sdb1 rw\n" +
				"56 1 0:7 / /remote rw - fuse.rclone rclone rw\n",
		},
		stats: map[string]StatfsInfo{
			"/":       {BlockSize: 4096, Blocks: 100, BlocksAvail: 25},
			"/remote": {BlockSize: 4096, Blocks: 200, BlocksAvail: 50},
		},
	}
	collector, err := NewCollectorWithFileSystem(Config{ExtraPaths: []PathSpec{
		{Path: "/", Role: "root"},
		{Path: "/tmp/rclone.log", Role: "rclone_log"},
	}}, fs)
	if err != nil {
		t.Fatal(err)
	}
	filesystems, truncated := collector.collectFilesystems(time.Now().UTC())
	if truncated || len(filesystems) != 2 {
		t.Fatalf("filesystems=%+v truncated=%t", filesystems, truncated)
	}
	if filesystems[0].GetPath() != "/" || filesystems[1].GetPath() != "/remote" {
		t.Fatalf("selected filesystem paths=%q,%q", filesystems[0].GetPath(), filesystems[1].GetPath())
	}
	for _, filesystem := range filesystems {
		if filesystem.GetStatus().GetState() != agentv1.CollectionState_COLLECTION_STATE_AVAILABLE {
			t.Fatalf("filesystem status=%+v", filesystem.GetStatus())
		}
	}
}

func TestCollectorExcludesPseudoFilesystemsBeforeLimit(t *testing.T) {
	fs := fixtureFS{
		files: map[string]string{
			"/proc/self/mountinfo": "50 1 0:1 / / rw - xfs /dev/mapper/root rw\n" +
				"51 1 0:2 / /boot/efi rw - vfat /dev/sda1 rw\n" +
				"52 1 0:3 / /var/lib/nfs/rpc_pipefs rw - rpc_pipefs sunrpc rw\n" +
				"53 1 0:4 / /diagnostics rw - debugfs debugfs rw\n",
		},
		stats: map[string]StatfsInfo{
			"/":                       {BlockSize: 4096, Blocks: 100, BlocksAvail: 25, FilesystemType: "xfs"},
			"/boot/efi":               {BlockSize: 4096, Blocks: 200, BlocksAvail: 150, FilesystemType: "vfat"},
			"/var/lib/nfs/rpc_pipefs": {BlockSize: 4096, Blocks: 100, FilesystemType: "unknown"},
			"/diagnostics":            {BlockSize: 4096, Blocks: 100, FilesystemType: "unknown"},
		},
	}
	collector, err := NewCollectorWithFileSystem(Config{
		MaxFilesystems: 2,
		ExtraPaths:     []PathSpec{{Path: "/var/lib/nfs/rpc_pipefs", Role: "remote"}},
	}, fs)
	if err != nil {
		t.Fatal(err)
	}
	filesystems, truncated := collector.collectFilesystems(time.Now().UTC())
	if truncated || len(filesystems) != 2 {
		t.Fatalf("filesystems=%+v truncated=%t", filesystems, truncated)
	}
	if filesystems[0].GetPath() != "/" || filesystems[1].GetPath() != "/boot/efi" || filesystems[1].GetFilesystemType() != "vfat" || filesystems[1].GetTotalBytes() == 0 {
		t.Fatalf("useful filesystem metadata=%+v", filesystems)
	}
}

func TestConfigRejectsUnsupportedSampleInterval(t *testing.T) {
	if _, err := NewCollector(Config{SampleInterval: time.Second}); err == nil {
		t.Fatal("expected short sample interval to be rejected")
	}
	if _, err := NewCollector(Config{SampleInterval: 31 * time.Second}); err == nil {
		t.Fatal("expected long sample interval to be rejected")
	}
}

func TestCgroupV2CPUWithoutQuotaFileUsesHostCapacity(t *testing.T) {
	collector, err := NewCollectorWithFileSystem(Config{SampleInterval: 5 * time.Second}, fixtureFS{files: map[string]string{
		"/sys/fs/cgroup/worker/cpu.stat": "usage_usec 42\n",
	}, stats: map[string]StatfsInfo{}})
	if err != nil {
		t.Fatal(err)
	}
	cpu, status := collector.collectCgroupV2CPUAt("/sys/fs/cgroup/worker", time.Now().UTC())
	if cpu == nil || status.GetState() != agentv1.CollectionState_COLLECTION_STATE_AVAILABLE {
		t.Fatalf("cpu=%+v status=%+v", cpu, status)
	}
	if cpu.GetQuotaKind() != agentv1.LimitKind_LIMIT_KIND_UNLIMITED || cpu.GetCapacityCores() != float64(runtime.NumCPU()) {
		t.Fatalf("unlimited cpu=%+v, want capacity=%d", cpu, runtime.NumCPU())
	}
}

func TestCollectorCollectsCgroupV1HostProcessAndProcDevices(t *testing.T) {
	fs := fixtureFS{files: map[string]string{
		"/proc/self/cgroup":                           "2:cpu,cpuacct:/worker\n3:memory:/worker",
		"/sys/fs/cgroup/worker/cpuacct.usage":         "2500000",
		"/sys/fs/cgroup/worker/cpu.cfs_quota_us":      "-1",
		"/sys/fs/cgroup/worker/cpu.cfs_period_us":     "100000",
		"/sys/fs/cgroup/worker/memory.usage_in_bytes": "4096",
		"/sys/fs/cgroup/worker/memory.limit_in_bytes": "9223372036854771712",
		"/sys/fs/cgroup/worker/memory.stat":           "total_inactive_file 1024\ncache 512\n",
		"/sys/fs/cgroup/worker/memory.failcnt":        "3",
		"/proc/stat":                                  "cpu 100 0 0 50 10 0 0 0 0 0\n",
		"/proc/meminfo":                               "MemTotal:       1024 kB\nMemAvailable:    256 kB\nCached:          128 kB\n",
		"/proc/123/stat":                              "123 (rclone) S 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22\n",
		"/proc/123/io":                                "read_bytes: 100\nwrite_bytes: 200\n",
		"/proc/diskstats":                             "8 0 sda 10 0 20 0 30 0 40 0 50 0 60 0\n7 0 loop0 1 0 2 0 3 0 4 0 5 0 6 0\n1 0 ram0 1 0 2 0 3 0 4 0 5 0 6 0\n",
		// eth0 columns: rx bytes packets errs drop fifo frame compressed multicast,
		// then tx bytes packets errs drop fifo colls carrier compressed. multicast=7
		// guards against receive multicast leaking into transmit drops.
		"/proc/net/dev":             "Inter-| Receive | Transmit\n eth0: 100 10 1 2 0 0 0 7 200 20 3 4 0 0 0 0\n lo: 1 1 0 0 0 0 0 0 1 1 0 0 0 0 0 0\n veth123: 2 3 0 0 0 0 0 0 4 5 0 0 0 0 0 0\n docker0: 6 7 0 0 0 0 0 0 8 9 0 0 0 0 0 0\n br-123: 10 11 0 0 0 0 0 0 12 13 0 0 0 0 0 0\n",
		"/sys/class/net/eth0/speed": "1000\n",
	}, stats: map[string]StatfsInfo{}}
	collector, err := NewCollectorWithFileSystem(Config{ProcRoot: "/proc", CgroupRoot: "/sys/fs/cgroup", Environment: agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER, RclonePID: 123}, fs)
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
	if topology.CgroupMode != agentv1.CgroupMode_CGROUP_MODE_V1 || snapshot.GetTopologyGeneration() == "" {
		t.Fatalf("topology = %+v", topology)
	}
	if snapshot.GetServiceCgroup().GetCpu().GetUsageNanosecondsTotal() != 2500000 {
		t.Fatalf("v1 cpu = %+v", snapshot.GetServiceCgroup().GetCpu())
	}
	if got := snapshot.GetServiceCgroup().GetCpu().GetCapacityCores(); got != float64(runtime.NumCPU()) {
		t.Fatalf("v1 unlimited cpu capacity = %v, want %d", got, runtime.NumCPU())
	}
	memory := snapshot.GetServiceCgroup().GetMemory()
	if memory.GetWorkingSetBytes() != 3072 || memory.GetOomTotal() != 3 || memory.GetLimitKind() != agentv1.LimitKind_LIMIT_KIND_UNLIMITED {
		t.Fatalf("v1 memory = %+v", memory)
	}
	if snapshot.GetHost() != nil {
		t.Fatalf("host scope should not be used to masquerade v1 container data: %+v", snapshot.GetHost())
	}
	if process := snapshot.GetRcloneProcess().GetProcess(); process == nil || process.GetReadBytesTotal() != 100 || process.GetWriteBytesTotal() != 200 {
		t.Fatalf("process = %+v", process)
	}
	if len(snapshot.GetBlockDevices()) != 1 || snapshot.GetBlockDevices()[0].GetDeviceId() != "sda" || snapshot.GetBlockDevices()[0].GetReadBytesTotal() != 20*512 {
		t.Fatalf("block devices = %+v", snapshot.GetBlockDevices())
	}
	if len(snapshot.GetNetworkInterfaces()) != 1 {
		t.Fatalf("network interfaces = %+v", snapshot.GetNetworkInterfaces())
	}
	network := snapshot.GetNetworkInterfaces()[0]
	if network.GetReceiveBytesTotal() != 100 || network.GetReceivePacketsTotal() != 10 || network.GetReceiveErrorsTotal() != 1 || network.GetReceiveDropsTotal() != 2 {
		t.Fatalf("network receive counters = %+v", network)
	}
	if network.GetTransmitBytesTotal() != 200 || network.GetTransmitPacketsTotal() != 20 || network.GetTransmitErrorsTotal() != 3 || network.GetTransmitDropsTotal() != 4 {
		t.Fatalf("network transmit counters = %+v", network)
	}
	if snapshot.GetNetworkInterfaces()[0].GetLinkSpeedBitsPerSecond() != 1_000_000_000 {
		t.Fatalf("network link speed = %d", snapshot.GetNetworkInterfaces()[0].GetLinkSpeedBitsPerSecond())
	}
}

func TestCollectorFiltersBlockPartitionsAndVirtualDevices(t *testing.T) {
	fs := fixtureFS{files: map[string]string{
		"/proc/diskstats": "8 0 sda 10 0 20 0 30 0 40 0 50 0 60 0\n" +
			"8 1 sda1 1 0 2 0 3 0 4 0 5 0 6 0\n" +
			"259 0 nvme0n1 11 0 22 0 33 0 44 0 55 0 66 0\n" +
			"259 1 nvme0n1p1 1 0 2 0 3 0 4 0 5 0 6 0\n" +
			"253 0 dm-0 1 0 2 0 3 0 4 0 5 0 6 0\n" +
			"9 0 md0 1 0 2 0 3 0 4 0 5 0 6 0\n" +
			"252 0 zram0 1 0 2 0 3 0 4 0 5 0 6 0\n",
		"/sys/class/block/sda1/partition":      "1\n",
		"/sys/class/block/nvme0n1p1/partition": "1\n",
	}}
	collector, err := NewCollectorWithFileSystem(Config{ProcRoot: "/proc", SysRoot: "/sys", CgroupRoot: "/sys/fs/cgroup"}, fs)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := collector.Collect(context.Background(), Topology{Environment: agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_BARE_METAL, CgroupMode: agentv1.CgroupMode_CGROUP_MODE_NONE})
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.GetBlockDevices()) != 2 || snapshot.GetBlockDevices()[0].GetDeviceId() != "nvme0n1" || snapshot.GetBlockDevices()[1].GetDeviceId() != "sda" {
		t.Fatalf("block devices = %+v", snapshot.GetBlockDevices())
	}
}

func TestCollectorLeavesUnavailableNetworkLinkSpeedUnset(t *testing.T) {
	fs := fixtureFS{files: map[string]string{
		"/proc/net/dev": "Inter-| Receive | Transmit\n eth1: 1 2 0 0 0 0 0 0 3 4 0 0 0 0 0 0\n",
	}}
	collector, err := NewCollectorWithFileSystem(Config{ProcRoot: "/proc", SysRoot: "/sys", CgroupRoot: "/sys/fs/cgroup"}, fs)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := collector.Collect(context.Background(), Topology{Environment: agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_BARE_METAL, CgroupMode: agentv1.CgroupMode_CGROUP_MODE_NONE})
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.GetNetworkInterfaces()) != 1 || snapshot.GetNetworkInterfaces()[0].GetInterfaceId() != "eth1" || snapshot.GetNetworkInterfaces()[0].LinkSpeedBitsPerSecond != nil {
		t.Fatalf("network interface speed should be unset: %+v", snapshot.GetNetworkInterfaces())
	}
}

func TestVirtualNetworkInterfaceNames(t *testing.T) {
	for _, name := range []string{"lo", "veth123", "docker0", "docker_gwbridge", "br-abc", "cni0", "flannel.1", "cali123", "virbr0", "tun0", "tap0", "vxlan.calico"} {
		if !isVirtualNetworkInterface(name) {
			t.Errorf("%q should be filtered as virtual", name)
		}
	}
	for _, name := range []string{"eth0", "ens5", "enp3s0", "bond0", "ib0"} {
		if isVirtualNetworkInterface(name) {
			t.Errorf("%q should remain visible", name)
		}
	}
}

func TestCollectorCollectsHostPSI(t *testing.T) {
	fs := fixtureFS{files: map[string]string{
		"/proc/self/cgroup":     "",
		"/proc/stat":            "cpu 100 0 0 50 10 0 0 0 0 0\n",
		"/proc/meminfo":         "MemTotal: 1024 kB\nMemAvailable: 256 kB\n",
		"/proc/diskstats":       "",
		"/proc/net/dev":         "Inter-| Receive | Transmit\n",
		"/proc/pressure/cpu":    "some avg10=1.5 avg60=2 avg300=3 total=42\nfull avg10=0.5 avg60=1 avg300=1.5 total=7\n",
		"/proc/pressure/memory": "some avg10=2.5 avg60=3 avg300=4 total=52\nfull avg10=0.75 avg60=1 avg300=1.5 total=8\n",
	}}
	collector, err := NewCollectorWithFileSystem(Config{ProcRoot: "/proc", CgroupRoot: "/sys/fs/cgroup"}, fs)
	if err != nil {
		t.Fatal(err)
	}
	topology, err := collector.Detect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := collector.Collect(context.Background(), topology)
	if err != nil || snapshot.GetHost().GetCpu().GetPressure().GetSomeAvg10() != 1.5 || len(snapshot.GetCollectionErrors()) != 0 {
		t.Fatalf("host PSI = %+v errors=%v err=%v", snapshot.GetHost(), snapshot.GetCollectionErrors(), err)
	}
}

func TestCollectorReportsMalformedPSI(t *testing.T) {
	fs := fixtureFS{files: map[string]string{
		"/proc/self/cgroup":  "",
		"/proc/stat":         "cpu 100 0 0 50 10 0 0 0 0 0\n",
		"/proc/meminfo":      "MemTotal: 1024 kB\nMemAvailable: 256 kB\n",
		"/proc/pressure/cpu": "some avg10=bad total=1\n",
		"/proc/loadavg":      "0 0 0 0/0 0\n",
		"/proc/diskstats":    "",
		"/proc/net/dev":      "Inter-| Receive | Transmit\n",
	}}
	collector, err := NewCollectorWithFileSystem(Config{ProcRoot: "/proc", CgroupRoot: "/sys/fs/cgroup"}, fs)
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
	found := false
	for _, item := range snapshot.GetCollectionErrors() {
		if item.GetDomain() == agentv1.ResourceDomain_RESOURCE_DOMAIN_CPU && item.GetCode() == agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_PARSE_ERROR {
			found = true
		}
	}
	if !found || snapshot.GetHost().GetCpu().GetPressure() != nil {
		t.Fatalf("malformed PSI was not isolated: snapshot=%+v", snapshot)
	}
}

func TestCollectorDoesNotCopyHostPSIIntoV1Service(t *testing.T) {
	fs := fixtureFS{files: map[string]string{
		"/proc/self/cgroup":                           "2:cpu,cpuacct:/worker\n3:memory:/worker",
		"/sys/fs/cgroup/worker/cpuacct.usage":         "2500000",
		"/sys/fs/cgroup/worker/memory.usage_in_bytes": "4096",
		"/proc/pressure/cpu":                          "some avg10=1 avg60=1 avg300=1 total=1\nfull avg10=1 avg60=1 avg300=1 total=1\n",
		"/proc/pressure/memory":                       "some avg10=1 avg60=1 avg300=1 total=1\nfull avg10=1 avg60=1 avg300=1 total=1\n",
	}}
	collector, err := NewCollectorWithFileSystem(Config{ProcRoot: "/proc", CgroupRoot: "/sys/fs/cgroup", Environment: agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER}, fs)
	if err != nil {
		t.Fatal(err)
	}
	topology, err := collector.Detect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := collector.Collect(context.Background(), topology)
	if err != nil || snapshot.GetServiceCgroup().GetCpu().GetPressure() != nil || snapshot.GetHost() != nil {
		t.Fatalf("v1 service incorrectly received host PSI: %+v", snapshot)
	}
}

func TestCollectorRcloneInfoMergesStaticAndStats(t *testing.T) {
	fs := fixtureFS{files: map[string]string{
		"/proc/self/cgroup": "0::/worker",
		"/proc/diskstats":   "",
		"/proc/net/dev":     "",
	}}
	speed, bytes := 12.5, uint64(4096)
	completed, inProgress, pending := int32(3), int32(2), int32(1)
	collector, err := NewCollectorWithFileSystem(Config{
		ProcRoot: "/proc", CgroupRoot: "/sys/fs/cgroup",
		Environment: agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER,
		RcloneInfo: &agentv1.RcloneInfoMetrics{
			RcAddress: "127.0.0.1:5572", LogFile: "/var/log/rclone.log",
			LogLevel: "INFO", Binary: "/usr/bin/rclone", Supervise: true,
		},
		RcloneStats: func(context.Context) (*agentv1.RcloneInfoMetrics, error) {
			return &agentv1.RcloneInfoMetrics{
				TransferSpeedBytesPerSecond: &speed, BytesTransferredTotal: &bytes,
				TransfersCompletedTotal: &completed, TransfersInProgress: &inProgress,
				TransfersPending: &pending, RetryErrors: nil, LastError: "boom",
			}, nil
		},
	}, fs)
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
	info := snapshot.GetRcloneInfo()
	if info == nil {
		t.Fatal("rclone info missing")
	}
	if info.GetRcAddress() != "127.0.0.1:5572" || info.GetLogFile() != "/var/log/rclone.log" || !info.GetSupervise() {
		t.Fatalf("static fields = %+v", info)
	}
	if info.GetTransferSpeedBytesPerSecond() != 12.5 || info.GetBytesTransferredTotal() != 4096 || info.GetTransfersPending() != 1 || info.GetLastError() != "boom" {
		t.Fatalf("dynamic fields = %+v", info)
	}
	if len(snapshot.GetCollectionErrors()) != 0 {
		t.Fatalf("unexpected collection errors: %+v", snapshot.GetCollectionErrors())
	}
}

func TestCollectorRcloneInfoStatsFailureKeepsStaticAndRecordsError(t *testing.T) {
	fs := fixtureFS{files: map[string]string{
		"/proc/self/cgroup": "0::/worker",
		"/proc/diskstats":   "",
		"/proc/net/dev":     "",
	}}
	collector, err := NewCollectorWithFileSystem(Config{
		ProcRoot: "/proc", CgroupRoot: "/sys/fs/cgroup",
		Environment: agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER,
		RcloneInfo:  &agentv1.RcloneInfoMetrics{RcAddress: "127.0.0.1:5572"},
		RcloneStats: func(context.Context) (*agentv1.RcloneInfoMetrics, error) {
			return nil, errors.New("connection refused")
		},
	}, fs)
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
	info := snapshot.GetRcloneInfo()
	if info == nil || info.GetRcAddress() != "127.0.0.1:5572" || info.GetTransferSpeedBytesPerSecond() != 0 {
		t.Fatalf("static fields should survive stats failure: %+v", info)
	}
	if len(snapshot.GetCollectionErrors()) != 1 {
		t.Fatalf("expected one rclone collection error, got %+v", snapshot.GetCollectionErrors())
	}
	e := snapshot.GetCollectionErrors()[0]
	if e.GetDomain() != agentv1.ResourceDomain_RESOURCE_DOMAIN_RCLONE || e.GetScopeId() != "rclone" {
		t.Fatalf("rclone error domain/scope = %s/%s", e.GetDomain(), e.GetScopeId())
	}
}

func TestCollectorRcloneInfoOmittedWithoutConfig(t *testing.T) {
	fs := fixtureFS{files: map[string]string{
		"/proc/self/cgroup": "0::/worker",
	}}
	collector, err := NewCollectorWithFileSystem(Config{
		ProcRoot: "/proc", CgroupRoot: "/sys/fs/cgroup",
		Environment: agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER,
	}, fs)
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
	if snapshot.GetRcloneInfo() != nil {
		t.Fatalf("rclone info should be omitted: %+v", snapshot.GetRcloneInfo())
	}
}
