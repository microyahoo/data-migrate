//go:build linux

package resource

import "golang.org/x/sys/unix"

func statfs(path string) (StatfsInfo, error) {
	var stat unix.Statfs_t
	if err := unix.Statfs(path, &stat); err != nil {
		return StatfsInfo{}, err
	}
	return StatfsInfo{
		BlockSize:      uint64(stat.Bsize),
		Blocks:         stat.Blocks,
		BlocksFree:     stat.Bfree,
		BlocksAvail:    stat.Bavail,
		FilesystemType: linuxFilesystemType(uint64(stat.Type)),
		InodesTotal:    stat.Files,
		InodesFree:     stat.Ffree,
		ReadOnly:       stat.Flags&unix.ST_RDONLY != 0,
	}, nil
}

func linuxFilesystemType(magic uint64) string {
	switch magic {
	case 0xef53:
		return "ext4"
	case 0xef51:
		return "ext2"
	case 0xef52:
		return "ext3"
	case 0x58465342:
		return "xfs"
	case 0x794c7630:
		return "overlayfs"
	case 0x01021994:
		return "tmpfs"
	case 0x9123683e:
		return "btrfs"
	case unix.MSDOS_SUPER_MAGIC:
		return "vfat"
	case 0x6969:
		return "nfs"
	case 0x564c:
		return "nfsd"
	case 0x65735546:
		return "fuse"
	case 0xff534d42:
		return "cifs/smb"
	case 0x517B:
		return "smb"
	case 0x5346544e:
		return "ntfs"
	case 0x9fa0:
		return "proc"
	case 0x61756673:
		return "aufs"
	case 0x2fc12fc1:
		return "zfs"
	case 0x9fa1:
		return "sysfs"
	case 0xc36400:
		return "ceph"
	case 0xbd00bd0:
		return "unionfs"
	case 0x31384:
		return "sharedfs_ec"
	case 0x47504653:
		return "gpfs"
	default:
		return "unknown"
	}
}
