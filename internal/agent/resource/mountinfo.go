package resource

import (
	"path/filepath"
	"strings"

	"github.com/microyahoo/dataflux/internal/resource/filesystem"
)

type FilesystemMount struct {
	MountPoint string
	Type       string
	Source     string
	Options    string
}

// isUsefulFilesystemMount limits automatic filesystem discovery to the
// filesystem that contains the Agent and mounts that can represent a Worker
// remote. /proc/self/mountinfo also contains implementation details of the
// host/container (cgroups, Docker overlay layers, netns, pseudo filesystems)
// which are not Worker resources and are often intentionally inaccessible to
// the Agent.
func isUsefulFilesystemMount(mount FilesystemMount, fs FileSystem) bool {
	mountPoint := filepath.Clean(mount.MountPoint)
	if mountPoint == "." || mountPoint == "" {
		return false
	}
	if filesystem.IsPseudoType(mount.Type) {
		return false
	}
	if mountPoint == string(filepath.Separator) {
		return true
	}
	if isSystemFilesystemMountPoint(mountPoint) {
		return false
	}
	// User-space remote filesystems (rclone and friends) expose a fuse/fuse.*
	// type in mountinfo and can be classified without touching the mount.
	fsType := strings.ToLower(strings.TrimSpace(mount.Type))
	if fsType == "fuse" || strings.HasPrefix(fsType, "fuse.") {
		return true
	}
	// Otherwise probe the actual mount point: a recognized filesystem magic
	// (local ext4/xfs, network nfs/ceph/smb, cluster sharedfs_ec/gpfs, …) marks it
	// as a Worker-usable mount. An unreadable path or unknown magic drops it.
	_, err := fs.Statfs(mountPoint)
	return err == nil
}

func isSystemFilesystemMountPoint(path string) bool {
	path = filepath.Clean(path)
	for _, prefix := range []string{
		"/proc", "/sys", "/dev", "/run", "/tmp", "/var/tmp", "/var/lib/docker", "/snap",
		"/etc/hosts", "/etc/hostname", "/etc/resolv.conf",
	} {
		if path == prefix || strings.HasPrefix(path, prefix+string(filepath.Separator)) {
			return true
		}
	}
	return false
}

type cgroupMembership struct {
	Controllers []string
	Path        string
	Unified     bool
}

// parseCgroupMounts resolves the process cgroup path against each cgroup
// mount. In a container, mountinfo's root commonly equals the process's
// cgroup path; in a host-mounted hierarchy it may be "/". Both forms are
// handled here instead of assuming CgroupRoot + /proc/self/cgroup.
func parseCgroupMounts(cgroupText, mountInfo, cgroupRoot string) []CgroupMount {
	memberships := parseCgroupMembership(cgroupText)
	if len(memberships) == 0 {
		return nil
	}

	var mounts []CgroupMount
	for _, mount := range parseMountInfo(mountInfo) {
		if mount.MountPoint == "" {
			continue
		}
		if mount.Unified {
			for _, membership := range memberships {
				if !membership.Unified {
					continue
				}
				mount.ResolvedPath = resolveCgroupMountPath(mount.MountPoint, mount.MountRoot, membership.Path)
				mounts = append(mounts, mount)
				break
			}
			continue
		}
		for _, membership := range memberships {
			if membership.Unified || !controllersOverlap(mount.Controllers, membership.Controllers) {
				continue
			}
			mount.ResolvedPath = resolveCgroupMountPath(mount.MountPoint, mount.MountRoot, membership.Path)
			mounts = append(mounts, mount)
			break
		}
	}
	_ = cgroupRoot // kept in the signature to make the fallback contract explicit
	return mounts
}

func parseCgroupMembership(content string) []cgroupMembership {
	var result []cgroupMembership
	for _, line := range strings.Split(content, "\n") {
		parts := strings.SplitN(strings.TrimSpace(line), ":", 3)
		if len(parts) != 3 || parts[2] == "" {
			continue
		}
		if parts[0] == "0" {
			result = append(result, cgroupMembership{Path: parts[2], Unified: true})
			continue
		}
		controllers := make([]string, 0)
		for _, controller := range strings.Split(parts[1], ",") {
			if controller != "" {
				controllers = append(controllers, controller)
			}
		}
		result = append(result, cgroupMembership{Controllers: controllers, Path: parts[2]})
	}
	return result
}

func parseMountInfo(content string) []CgroupMount {
	var result []CgroupMount
	for _, line := range strings.Split(content, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 10 {
			continue
		}
		separator := -1
		for index, field := range fields {
			if field == "-" {
				separator = index
				break
			}
		}
		if separator < 0 || separator+3 >= len(fields) {
			continue
		}
		fsType := fields[separator+1]
		if fsType != "cgroup" && fsType != "cgroup2" {
			continue
		}
		mount := CgroupMount{
			MountRoot:  decodeMountInfoField(fields[3]),
			MountPoint: decodeMountInfoField(fields[4]),
			Unified:    fsType == "cgroup2",
		}
		if !mount.Unified {
			mount.Controllers = parseControllerOptions(fields[separator+3])
		}
		result = append(result, mount)
	}
	return result
}

func parseFilesystemMountInfo(content string) []FilesystemMount {
	var result []FilesystemMount
	for _, line := range strings.Split(content, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 10 {
			continue
		}
		separator := -1
		for index, field := range fields {
			if field == "-" {
				separator = index
				break
			}
		}
		if separator < 0 || separator+3 >= len(fields) {
			continue
		}
		result = append(result, FilesystemMount{
			MountPoint: decodeMountInfoField(fields[4]),
			Type:       decodeMountInfoField(fields[separator+1]),
			Source:     decodeMountInfoField(fields[separator+2]),
			Options:    decodeMountInfoField(fields[5]),
		})
	}
	return result
}

func findFilesystemMount(path string, mounts []FilesystemMount) (FilesystemMount, bool) {
	path = filepath.Clean(path)
	var best FilesystemMount
	bestLength := -1
	for _, mount := range mounts {
		mountPoint := filepath.Clean(mount.MountPoint)
		if path != mountPoint && mountPoint != string(filepath.Separator) && !strings.HasPrefix(path, mountPoint+string(filepath.Separator)) {
			continue
		}
		if len(mountPoint) > bestLength {
			best, bestLength = mount, len(mountPoint)
		}
	}
	return best, bestLength >= 0
}

func parseControllerOptions(options string) []string {
	known := map[string]struct{}{
		"blkio": {}, "cpu": {}, "cpuacct": {}, "cpuset": {}, "devices": {},
		"freezer": {}, "hugetlb": {}, "memory": {}, "net_cls": {}, "net_prio": {},
		"perf_event": {}, "pids": {}, "rdma": {}, "misc": {}, "io": {},
	}
	var controllers []string
	for _, option := range strings.Split(options, ",") {
		if _, ok := known[option]; ok {
			controllers = append(controllers, option)
		}
	}
	return controllers
}

func controllersOverlap(left, right []string) bool {
	for _, a := range left {
		for _, b := range right {
			if a == b {
				return true
			}
		}
	}
	return false
}

func resolveCgroupMountPath(mountPoint, mountRoot, cgroupPath string) string {
	mountPoint = filepath.Clean(mountPoint)
	mountRoot = filepath.Clean(mountRoot)
	cgroupPath = filepath.Clean(cgroupPath)
	if mountRoot == "." {
		mountRoot = "/"
	}
	if cgroupPath == mountRoot {
		return mountPoint
	}
	if mountRoot != "/" && strings.HasPrefix(cgroupPath, mountRoot+string(filepath.Separator)) {
		return filepath.Join(mountPoint, strings.TrimPrefix(cgroupPath, mountRoot+string(filepath.Separator)))
	}
	return filepath.Join(mountPoint, strings.TrimPrefix(cgroupPath, string(filepath.Separator)))
}

func decodeMountInfoField(value string) string {
	for _, replacement := range []struct{ encoded, decoded string }{
		{`\040`, " "}, {`\011`, "\t"}, {`\012`, "\n"}, {`\134`, `\`},
	} {
		value = strings.ReplaceAll(value, replacement.encoded, replacement.decoded)
	}
	return value
}
