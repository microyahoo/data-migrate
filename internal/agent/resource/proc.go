package resource

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

// collectPressure reads the kernel PSI ABI. supported=false means the kernel
// does not expose PSI for this scope; that optional capability is not zero.
func (c *Collector) collectPressure(path string) (*agentv1.PressureMetrics, error, bool) {
	text, err := readText(c.fs, path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.EOPNOTSUPP) {
			return nil, nil, false
		}
		return nil, err, true
	}
	metrics := &agentv1.PressureMetrics{}
	seenSome, seenFull := false, false
	for _, line := range strings.Split(text, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || (fields[0] != "some" && fields[0] != "full") {
			continue
		}
		var avg10 *float64
		var total *uint64
		for _, field := range fields[1:] {
			keyValue := strings.SplitN(field, "=", 2)
			if len(keyValue) != 2 {
				return nil, fmt.Errorf("invalid PSI field %q", field), true
			}
			switch keyValue[0] {
			case "avg10":
				value, parseErr := strconv.ParseFloat(keyValue[1], 64)
				if parseErr != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
					return nil, fmt.Errorf("invalid PSI avg10 %q", keyValue[1]), true
				}
				avg10 = &value
			case "total":
				value, parseErr := strconv.ParseUint(keyValue[1], 10, 64)
				if parseErr != nil {
					return nil, fmt.Errorf("invalid PSI total %q", keyValue[1]), true
				}
				total = &value
			}
		}
		if avg10 == nil || total == nil {
			return nil, fmt.Errorf("PSI %s line missing avg10 or total", fields[0]), true
		}
		if fields[0] == "some" {
			seenSome = true
			metrics.SomeAvg10 = avg10
			metrics.SomeStallMicrosecondsTotal = total
		} else {
			seenFull = true
			metrics.FullAvg10 = avg10
			metrics.FullStallMicrosecondsTotal = total
		}
	}
	if !seenSome || !seenFull {
		return nil, fmt.Errorf("PSI data must contain both some and full lines"), true
	}
	return metrics, nil, true
}

func (c *Collector) collectHostPressure(scope *agentv1.ResourceScopeMetrics) []*agentv1.CollectionError {
	if scope == nil {
		return nil
	}
	var collectionErrors []*agentv1.CollectionError
	collect := func(domain agentv1.ResourceDomain, path string, target func(*agentv1.PressureMetrics)) {
		pressure, err, supported := c.collectPressure(path)
		if pressure != nil {
			target(pressure)
		}
		if err != nil && supported {
			collectionErrors = append(collectionErrors, c.collectionError(domain, scope.GetScopeId(), agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_PARSE_ERROR, err))
		}
	}
	collect(agentv1.ResourceDomain_RESOURCE_DOMAIN_CPU, filepath.Join(c.config.ProcRoot, "pressure", "cpu"), func(value *agentv1.PressureMetrics) {
		if scope.Cpu == nil {
			scope.Cpu = &agentv1.CpuMetrics{}
		}
		scope.Cpu.Pressure = value
	})
	collect(agentv1.ResourceDomain_RESOURCE_DOMAIN_MEMORY, filepath.Join(c.config.ProcRoot, "pressure", "memory"), func(value *agentv1.PressureMetrics) {
		if scope.Memory == nil {
			scope.Memory = &agentv1.MemoryMetrics{}
		}
		scope.Memory.Pressure = value
	})
	return collectionErrors
}

func (c *Collector) collectHostLoad(sampledAt time.Time) (*agentv1.HostLoadMetrics, *agentv1.CollectionStatus) {
	text, err := readText(c.fs, filepath.Join(c.config.ProcRoot, "loadavg"))
	if err != nil {
		return &agentv1.HostLoadMetrics{Status: unavailableStatus(sampledAt, err)}, unavailableStatus(sampledAt, err)
	}
	fields := strings.Fields(text)
	if len(fields) < 3 {
		status := statusProto(agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE, sampledAt, agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_PARSE_ERROR, "loadavg has fewer than three values")
		return &agentv1.HostLoadMetrics{Status: status}, status
	}
	values := make([]float64, 3)
	for i := range values {
		value, parseErr := strconv.ParseFloat(fields[i], 64)
		if parseErr != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
			status := statusProto(agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE, sampledAt, agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_PARSE_ERROR, "invalid /proc/loadavg value")
			return &agentv1.HostLoadMetrics{Status: status}, status
		}
		values[i] = value
	}
	status := availableStatus(sampledAt)
	return &agentv1.HostLoadMetrics{Status: status, Load1: &values[0], Load5: &values[1], Load15: &values[2]}, status
}

func (c *Collector) collectHostCPU(sampledAt time.Time) (*agentv1.CpuMetrics, *agentv1.CollectionStatus) {
	text, err := readText(c.fs, filepath.Join(c.config.ProcRoot, "stat"))
	if err != nil {
		return nil, unavailableStatus(sampledAt, err)
	}
	for _, line := range strings.Split(text, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 5 || fields[0] != "cpu" {
			continue
		}
		var total, idle uint64
		for index, field := range fields[1:] {
			value, parseErr := strconv.ParseUint(field, 10, 64)
			if parseErr != nil {
				return nil, statusProto(agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE, sampledAt, agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_PARSE_ERROR, "invalid /proc/stat cpu counter")
			}
			total += value
			if index == 3 {
				idle += value
			}
			if index == 4 {
				idle += value
			} // iowait is idle for utilization purposes.
		}
		busy := total - idle
		// Linux exports USER_HZ ticks. Linux's public ABI is normally 100 Hz;
		// retain the raw counter conversion in one place and expose the source
		// as a best-effort host observation rather than pretending it is a rate.
		usage := busy * (uint64(time.Second) / 100)
		capacity := float64(runtime.NumCPU())
		return &agentv1.CpuMetrics{UsageNanosecondsTotal: &usage, CapacityCores: &capacity}, availableStatus(sampledAt)
	}
	return nil, statusProto(agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE, sampledAt, agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_PARSE_ERROR, "aggregate /proc/stat cpu line not found")
}

func (c *Collector) collectHostMemory(sampledAt time.Time) (*agentv1.MemoryMetrics, *agentv1.CollectionStatus) {
	text, err := readText(c.fs, filepath.Join(c.config.ProcRoot, "meminfo"))
	if err != nil {
		return nil, unavailableStatus(sampledAt, err)
	}
	values := make(map[string]uint64)
	for _, line := range strings.Split(text, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		value, parseErr := strconv.ParseUint(fields[1], 10, 64)
		if parseErr != nil {
			continue
		}
		// /proc/meminfo sizes are kB unless a fixture omits the unit. The
		// kernel always includes kB for these fields.
		if len(fields) > 2 && fields[2] == "kB" {
			value *= 1024
		}
		values[strings.TrimSuffix(fields[0], ":")] = value
	}
	total, totalOK := values["MemTotal"]
	available, availableOK := values["MemAvailable"]
	if !totalOK || !availableOK || total == 0 {
		return nil, statusProto(agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE, sampledAt, agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_PARSE_ERROR, "MemTotal or MemAvailable missing")
	}
	current := total - available
	memory := &agentv1.MemoryMetrics{CurrentBytes: &current, AvailableBytes: &available, TotalBytes: &total, LimitKind: agentv1.LimitKind_LIMIT_KIND_UNLIMITED}
	if cached, ok := values["Cached"]; ok {
		memory.CacheBytes = &cached
	}
	return memory, availableStatus(sampledAt)
}

func (c *Collector) collectProcess(pid int, sampledAt time.Time) (*agentv1.ProcessMetrics, *agentv1.CollectionStatus) {
	base := filepath.Join(c.config.ProcRoot, strconv.Itoa(pid))
	statText, err := readText(c.fs, filepath.Join(base, "stat"))
	if err != nil {
		return nil, unavailableStatus(sampledAt, err)
	}
	closeParen := strings.LastIndex(statText, ")")
	if closeParen < 0 || closeParen+2 > len(statText) {
		return nil, statusProto(agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE, sampledAt, agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_PARSE_ERROR, "invalid process stat")
	}
	fields := strings.Fields(statText[closeParen+2:])
	if len(fields) < 22 {
		return nil, statusProto(agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE, sampledAt, agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_PARSE_ERROR, "short process stat")
	}
	utime, uErr := strconv.ParseUint(fields[11], 10, 64)
	stimeValue, sErr := strconv.ParseUint(fields[12], 10, 64)
	threads, tErr := strconv.ParseUint(fields[17], 10, 32)
	rss, rErr := strconv.ParseInt(fields[21], 10, 64)
	if uErr != nil || sErr != nil || tErr != nil || rErr != nil || rss < 0 {
		return nil, statusProto(agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE, sampledAt, agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_PARSE_ERROR, "invalid process counters")
	}
	usage := (utime + stimeValue) * (uint64(time.Second) / 100)
	resident := uint64(rss) * uint64(os.Getpagesize())
	pidValue, threadValue := uint32(pid), uint32(threads)
	process := &agentv1.ProcessMetrics{Pid: &pidValue, CpuUsageNanosecondsTotal: &usage, ResidentMemoryBytes: &resident, Threads: &threadValue}
	if ioText, ioErr := readText(c.fs, filepath.Join(base, "io")); ioErr == nil {
		values := make(map[string]uint64)
		for _, line := range strings.Split(ioText, "\n") {
			parts := strings.Fields(line)
			if len(parts) == 2 {
				if value, parseErr := strconv.ParseUint(parts[1], 10, 64); parseErr == nil {
					values[strings.TrimSuffix(parts[0], ":")] = value
				}
			}
		}
		if value, ok := values["read_bytes"]; ok {
			process.ReadBytesTotal = &value
		}
		if value, ok := values["write_bytes"]; ok {
			process.WriteBytesTotal = &value
		}
	}
	return process, availableStatus(sampledAt)
}

func (c *Collector) collectProcDevices(sampledAt time.Time) ([]*agentv1.BlockDeviceMetrics, []*agentv1.NetworkInterfaceMetrics, []*agentv1.CollectionError, bool) {
	blocks, blockErr, blockTruncated := c.collectBlockDevices(sampledAt)
	networks, networkErr, networkTruncated := c.collectNetworkInterfaces(sampledAt)
	errors := make([]*agentv1.CollectionError, 0, 2)
	if blockErr != nil {
		errors = append(errors, c.collectionError(agentv1.ResourceDomain_RESOURCE_DOMAIN_BLOCK_DEVICE, "host", agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_TRANSIENT_IO, blockErr))
	}
	if networkErr != nil {
		errors = append(errors, c.collectionError(agentv1.ResourceDomain_RESOURCE_DOMAIN_NETWORK, "host", agentv1.CollectionErrorCode_COLLECTION_ERROR_CODE_TRANSIENT_IO, networkErr))
	}
	return blocks, networks, errors, blockTruncated || networkTruncated
}

func (c *Collector) collectBlockDevices(sampledAt time.Time) ([]*agentv1.BlockDeviceMetrics, error, bool) {
	text, err := readText(c.fs, filepath.Join(c.config.ProcRoot, "diskstats"))
	if err != nil {
		return nil, err, false
	}
	items := make([]*agentv1.BlockDeviceMetrics, 0)
	for _, line := range strings.Split(text, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 14 {
			continue
		}
		major := fields[0]
		// The third column is the human-readable device name used as the
		// identifier. Keep physical whole disks only: partitions duplicate
		// the whole-disk counters, while loop/dm/md/zram devices are virtual
		// or derived views that make the Worker page noisy.
		name := fields[2]
		if isVirtualBlockDevice(name, major) || isBlockDevicePartition(c.fs, c.config.SysRoot, name) || isLikelyBlockPartition(name) {
			continue
		}
		readOps, e1 := strconv.ParseUint(fields[3], 10, 64)
		readSectors, e2 := strconv.ParseUint(fields[5], 10, 64)
		writeOps, e3 := strconv.ParseUint(fields[7], 10, 64)
		writeSectors, e4 := strconv.ParseUint(fields[9], 10, 64)
		ioMillis, e5 := strconv.ParseUint(fields[12], 10, 64)
		if e1 != nil || e2 != nil || e3 != nil || e4 != nil || e5 != nil {
			continue
		}
		readBytes, writeBytes := readSectors*512, writeSectors*512
		items = append(items, &agentv1.BlockDeviceMetrics{Status: availableStatus(sampledAt), DeviceId: name, ReadBytesTotal: &readBytes, WriteBytesTotal: &writeBytes, ReadOpsTotal: &readOps, WriteOpsTotal: &writeOps, IoTimeMillisecondsTotal: &ioMillis})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].GetDeviceId() < items[j].GetDeviceId() })
	truncated := len(items) > 64
	if truncated {
		items = items[:64]
	}
	return items, nil, truncated
}

func isVirtualBlockDevice(name, major string) bool {
	name = strings.ToLower(strings.TrimSpace(name))
	if major == "1" || major == "7" || major == "9" {
		return true
	}
	for _, prefix := range []string{"loop", "ram", "zram", "nbd", "dm-", "md", "sr", "fd", "mtd", "zd"} {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	if strings.HasPrefix(name, "mmcblk") && (strings.Contains(name, "boot") || strings.Contains(name, "rpmb")) {
		return true
	}
	return false
}

func isBlockDevicePartition(fs FileSystem, sysRoot, name string) bool {
	data, err := fs.ReadFile(filepath.Join(sysRoot, "class", "block", name, "partition"))
	if err != nil {
		return false
	}
	value, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 32)
	return err == nil && value > 0
}

func isLikelyBlockPartition(name string) bool {
	name = strings.ToLower(strings.TrimSpace(name))
	if strings.HasPrefix(name, "nvme") || strings.HasPrefix(name, "mmcblk") || strings.HasPrefix(name, "cciss") {
		index := strings.LastIndexByte(name, 'p')
		return index > 0 && allDigits(name[index+1:])
	}
	for _, prefix := range []string{"sd", "hd", "vd", "xvd", "dasd"} {
		if strings.HasPrefix(name, prefix) {
			return len(name) > len(prefix) && allTrailingDigits(name, len(name))
		}
	}
	return false
}

func allTrailingDigits(value string, end int) bool {
	start := end
	for start > 0 && value[start-1] >= '0' && value[start-1] <= '9' {
		start--
	}
	return start < end && start > 0
}

func allDigits(value string) bool {
	if value == "" {
		return false
	}
	for _, char := range value {
		if char < '0' || char > '9' {
			return false
		}
	}
	return true
}

func (c *Collector) collectNetworkInterfaces(sampledAt time.Time) ([]*agentv1.NetworkInterfaceMetrics, error, bool) {
	text, err := readText(c.fs, filepath.Join(c.config.ProcRoot, "net", "dev"))
	if err != nil {
		return nil, err, false
	}
	items := make([]*agentv1.NetworkInterfaceMetrics, 0)
	for _, line := range strings.Split(text, "\n") {
		parts := strings.SplitN(line, ":", 2)
		if len(parts) != 2 {
			continue
		}
		name := strings.TrimSpace(parts[0])
		if name == "" || isVirtualNetworkInterface(name) {
			continue
		}
		fields := strings.Fields(parts[1])
		if len(fields) < 16 {
			continue
		}
		// /proc/net/dev exposes 16 columns per interface: 8 receive columns
		// (bytes packets errs drop fifo frame compressed multicast) followed
		// by 8 transmit columns (bytes packets errs drop fifo colls carrier
		// compressed). Counters used here are receive fields[0:4] and
		// transmit fields[8:12]; receive multicast (fields[7]) must never
		// leak into transmit drops, otherwise the derived transmit loss
		// rate becomes 100% on any NIC receiving multicast traffic.
		indexes := [8]int{0, 1, 2, 3, 8, 9, 10, 11}
		values := make([]uint64, len(indexes))
		ok := true
		for index, fieldIndex := range indexes {
			value, parseErr := strconv.ParseUint(fields[fieldIndex], 10, 64)
			if parseErr != nil {
				ok = false
				break
			}
			values[index] = value
		}
		if !ok {
			continue
		}
		item := &agentv1.NetworkInterfaceMetrics{Status: availableStatus(sampledAt), InterfaceId: name, ReceiveBytesTotal: &values[0], ReceivePacketsTotal: &values[1], ReceiveErrorsTotal: &values[2], ReceiveDropsTotal: &values[3], TransmitBytesTotal: &values[4], TransmitPacketsTotal: &values[5], TransmitErrorsTotal: &values[6], TransmitDropsTotal: &values[7]}
		// Linux exposes -1/invalid argument for many virtual interfaces. A
		// missing speed is different from a zero-speed link, so leave the
		// optional field unset unless sysfs contains a positive integer.
		if speedText, speedErr := readText(c.fs, filepath.Join(c.config.SysRoot, "class", "net", name, "speed")); speedErr == nil {
			if speedMbps, parseErr := strconv.ParseInt(strings.TrimSpace(speedText), 10, 64); parseErr == nil && speedMbps > 0 {
				speed := uint64(speedMbps) * 1000 * 1000
				item.LinkSpeedBitsPerSecond = &speed
			}
		}
		items = append(items, item)
	}
	sort.Slice(items, func(i, j int) bool { return items[i].GetInterfaceId() < items[j].GetInterfaceId() })
	truncated := len(items) > 32
	if truncated {
		items = items[:32]
	}
	return items, nil, truncated
}

// isVirtualNetworkInterface filters interfaces that are normally created by
// container runtimes, CNI plugins, or local tunnelling. The primary interface
// inside a container is often still named eth0 even though its host-side peer
// is a veth; keep that endpoint because it is the only network view available
// in the container namespace. Unknown names are retained to avoid hiding a
// real NIC with a site-specific name.
func isVirtualNetworkInterface(name string) bool {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" {
		return true
	}
	if name == "lo" || name == "docker0" || name == "docker_gwbridge" || name == "kube-ipvs0" {
		return true
	}
	for _, prefix := range []string{
		"veth", "br-", "cni", "flannel", "cali", "weave", "virbr", "lxcbr",
		"tun", "tap", "vnet", "qvb", "qvo", "qbr", "ovs", "macvlan", "ipvlan",
		"vxlan", "genev", "gre", "gretap", "erspan", "ip6tnl", "sit", "dummy",
	} {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

func (c *Collector) collectionError(domain agentv1.ResourceDomain, scope string, code agentv1.CollectionErrorCode, err error) *agentv1.CollectionError {
	message := ""
	if err != nil {
		message = err.Error()
	}
	return &agentv1.CollectionError{Domain: domain, ScopeId: scope, Code: code, Message: message}
}
