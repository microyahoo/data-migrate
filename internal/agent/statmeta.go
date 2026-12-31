package agent

import (
	"os"
	"time"
)

// fileMeta is the subset of POSIX metadata the data-insight export writes into
// its attribute TSV. It deliberately has no BirthTime: CreationTime is not in
// the export_attrs whitelist because all three production network filesystems
// return 0 for STATX_BTIME, which would emit a column of empty cells.
type fileMeta struct {
	Size int64
	Mode os.FileMode
	// Type is one of "file", "dir", "symlink", "other". It classifies by
	// lstat semantics, so a symlink is "symlink" even when its target is a
	// regular file.
	Type string
	// A zero time means "not available on this platform". The writer turns it
	// into an empty TSV cell; it never invents a value.
	AccessTime time.Time
	ChangeTime time.Time
	ModifyTime time.Time
}

// statMeta reads one path's metadata with lstat semantics (never following
// symlinks) and classifies it.
//
// The error return is the raw lstat failure. Callers decide what to do with it:
// ENOENT is a legitimate "the file is gone" answer that the export filters out,
// while every other error (permissions, I/O) must abort the phase rather than
// be silently reported as absence.
func statMeta(path string) (fileMeta, error) {
	var meta fileMeta
	if err := fillPlatformMeta(path, &meta); err != nil {
		return fileMeta{}, err
	}
	return meta, nil
}

// fileKind maps a FileMode onto the TSV "type" vocabulary. Keep it in sync with
// localFileKind, which renders the same classification as an English phrase for
// error messages.
func fileKind(mode os.FileMode) string {
	switch {
	case mode.IsRegular():
		return "file"
	case mode.IsDir():
		return "dir"
	case mode&os.ModeSymlink != 0:
		return "symlink"
	default:
		return "other"
	}
}
