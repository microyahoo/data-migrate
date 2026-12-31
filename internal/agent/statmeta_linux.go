//go:build linux

package agent

import (
	"os"
	"time"

	"golang.org/x/sys/unix"
)

// fillPlatformMeta reads every field with ONE unix.Lstat call.
//
// The obvious implementation -- os.Lstat for size/mode, then unix.Lstat for the
// timestamps -- syscalls twice per file. On a local NVMe that costs ~6 us extra;
// on vePFS every lstat is a metadata RPC, so it doubles the wall time of the
// whole phase. One call fills both.
//
// It deliberately does not call statx: CreationTime is not in the export_attrs
// whitelist (all three production filesystems return 0 for STATX_BTIME), so the
// extra syscall, the kernel >= 4.11 requirement and the "mask bit unset" branch
// would all be dead weight.
func fillPlatformMeta(path string, meta *fileMeta) error {
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		return &os.PathError{Op: "lstat", Path: path, Err: err}
	}
	meta.Size = st.Size
	meta.Mode = fileModeFromStat(st.Mode)
	meta.Type = fileKind(meta.Mode)
	meta.AccessTime = time.Unix(st.Atim.Sec, st.Atim.Nsec)
	meta.ChangeTime = time.Unix(st.Ctim.Sec, st.Ctim.Nsec)
	meta.ModifyTime = time.Unix(st.Mtim.Sec, st.Mtim.Nsec)
	return nil
}

// fileModeFromStat converts a POSIX mode_t into Go's os.FileMode.
//
// A cast is not enough and is actively wrong: unix.Stat_t.Mode carries the type
// in S_IFMT (0170000), while os.FileMode puts it in the HIGH bits (ModeDir is
// 1<<31). Casting leaves every type bit clear, so IsRegular() answers true for
// sockets, FIFOs and device nodes -- and the export then tries to hash them.
// That is not cosmetic: a FIFO blocks on open, and /dev/zero never reaches EOF.
//
// This mirrors Go's own conversion in the syscall package.
func fileModeFromStat(mode uint32) os.FileMode {
	out := os.FileMode(mode & 0o777)
	switch mode & unix.S_IFMT {
	case unix.S_IFBLK:
		out |= os.ModeDevice
	case unix.S_IFCHR:
		out |= os.ModeDevice | os.ModeCharDevice
	case unix.S_IFDIR:
		out |= os.ModeDir
	case unix.S_IFIFO:
		out |= os.ModeNamedPipe
	case unix.S_IFLNK:
		out |= os.ModeSymlink
	case unix.S_IFSOCK:
		out |= os.ModeSocket
	}
	if mode&unix.S_ISUID != 0 {
		out |= os.ModeSetuid
	}
	if mode&unix.S_ISGID != 0 {
		out |= os.ModeSetgid
	}
	if mode&unix.S_ISVTX != 0 {
		out |= os.ModeSticky
	}
	return out
}
