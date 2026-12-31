package filesystem

import "testing"

func TestIsPseudoType(t *testing.T) {
	for _, filesystemType := range []string{
		"proc", "sysfs", "devpts", "devtmpfs", "cgroup", "cgroup2", "securityfs", "pstore",
		"debugfs", "tracefs", "configfs", "fusectl", "mqueue", "hugetlbfs", "binfmt_misc",
		"autofs", "nsfs", "rpc_pipefs", "nfsd", "bpf", "efivarfs", " RPC_PIPEFS ",
	} {
		t.Run(filesystemType, func(t *testing.T) {
			if !IsPseudoType(filesystemType) {
				t.Fatalf("pseudo filesystem %q was retained", filesystemType)
			}
		})
	}
	for _, filesystemType := range []string{"", "unknown", "ext4", "xfs", "btrfs", "vfat", "nfs", "nfs4", "cifs", "gpfs", "sharedfs_ec", "ceph", "fuse", "fuse.rclone", "overlay", "overlayfs", "tmpfs"} {
		t.Run(filesystemType, func(t *testing.T) {
			if IsPseudoType(filesystemType) {
				t.Fatalf("data or unresolved filesystem %q was hidden", filesystemType)
			}
		})
	}
}
