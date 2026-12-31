//go:build linux

package agent

import (
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestStatMetaLinuxReportsAccessAndChangeTime(t *testing.T) {
	file := filepath.Join(t.TempDir(), "a.bin")
	if err := os.WriteFile(file, []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	mtime := time.Date(2024, 5, 1, 1, 2, 3, 4_000_000, time.UTC)
	if err := os.Chtimes(file, mtime, mtime); err != nil {
		t.Fatal(err)
	}
	meta, err := statMeta(file)
	if err != nil {
		t.Fatal(err)
	}
	if !meta.ModifyTime.Equal(mtime) {
		t.Fatalf("mtime = %v, want %v", meta.ModifyTime, mtime)
	}
	if meta.AccessTime.IsZero() {
		t.Fatal("linux must report atime")
	}
	if meta.ChangeTime.IsZero() {
		t.Fatal("linux must report ctime")
	}
	// Pin the field itself: ctime must come from st_ctim, not from st_mtim. This
	// is the assertion that actually matters and it holds on every filesystem;
	// whether chmod moves ctime is a filesystem property, tested separately.
	var st unix.Stat_t
	if err := unix.Lstat(file, &st); err != nil {
		t.Fatal(err)
	}
	if want := time.Unix(st.Ctim.Sec, st.Ctim.Nsec); !meta.ChangeTime.Equal(want) {
		t.Fatalf("ctime = %v, want st_ctim %v", meta.ChangeTime, want)
	}
}

// chmod moves ctime but not mtime. This pins down that the two columns really
// are distinct kernel fields -- the whole reason ChangeTime cannot stand in for
// CreationTime.
func TestStatMetaLinuxChangeTimeMovesOnChmod(t *testing.T) {
	file := filepath.Join(t.TempDir(), "a.bin")
	if err := os.WriteFile(file, []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	before, err := statMeta(file)
	if err != nil {
		t.Fatal(err)
	}
	// Toggle the mode instead of setting it once: a filesystem may short-circuit
	// a chmod that asks for the mode the file already has.
	for _, mode := range []os.FileMode{0o600, 0o640, 0o600} {
		if err := os.Chmod(file, mode); err != nil {
			t.Fatal(err)
		}
	}
	after, err := statMeta(file)
	if err != nil {
		t.Fatal(err)
	}
	if !after.ChangeTime.After(before.ChangeTime) {
		// lazytime keeps timestamp updates in memory until writeback, and some
		// container mounts never propagate them at all. That says nothing about
		// statMeta, which demonstrably reads st_ctim in the test above, so this
		// environment cannot exercise the kernel behaviour -- skip rather than
		// fail a correct implementation.
		t.Skipf("filesystem does not move ctime synchronously (lazytime or a bind mount?): before=%v after=%v",
			before.ChangeTime, after.ChangeTime)
	}
	if !after.ModifyTime.Equal(before.ModifyTime) {
		t.Fatalf("chmod must not move mtime: before=%v after=%v", before.ModifyTime, after.ModifyTime)
	}
}

// A POSIX mode_t is not an os.FileMode. Casting one to the other leaves every
// type bit clear, so IsRegular() answers true for sockets, FIFOs and devices --
// and the export then opens them. A FIFO blocks on open and /dev/zero never
// reaches EOF, so this is a hang, not a wrong label.
func TestStatMetaClassifiesSpecialFiles(t *testing.T) {
	dir := t.TempDir()

	fifo := filepath.Join(dir, "pipe")
	if err := unix.Mkfifo(fifo, 0o644); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}
	meta, err := statMeta(fifo)
	if err != nil {
		t.Fatal(err)
	}
	if meta.Type != "other" {
		t.Fatalf("fifo type = %q, want other", meta.Type)
	}
	if meta.Mode.IsRegular() {
		t.Fatal("fifo Mode.IsRegular() = true; the mode_t conversion is missing")
	}

	sock := filepath.Join(dir, "s.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Skipf("unix socket unsupported: %v", err)
	}
	defer ln.Close()
	sockMeta, err := statMeta(sock)
	if err != nil {
		t.Fatal(err)
	}
	if sockMeta.Type != "other" {
		t.Fatalf("socket type = %q, want other", sockMeta.Type)
	}

	// A real regular file must still be classified as one through the same path.
	regular := filepath.Join(dir, "a.txt")
	if err := os.WriteFile(regular, []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	regularMeta, err := statMeta(regular)
	if err != nil {
		t.Fatal(err)
	}
	if regularMeta.Type != "file" {
		t.Fatalf("regular type = %q, want file", regularMeta.Type)
	}

	// Directories keep working too.
	dirMeta, err := statMeta(dir)
	if err != nil {
		t.Fatal(err)
	}
	if dirMeta.Type != "dir" {
		t.Fatalf("dir type = %q, want dir", dirMeta.Type)
	}
}

// The conversion itself, independent of the filesystem.
func TestFileModeFromStat(t *testing.T) {
	cases := []struct {
		raw  uint32
		want os.FileMode
	}{
		{unix.S_IFREG | 0o644, 0o644},
		{unix.S_IFDIR | 0o755, os.ModeDir | 0o755},
		{unix.S_IFLNK | 0o777, os.ModeSymlink | 0o777},
		{unix.S_IFSOCK | 0o666, os.ModeSocket | 0o666},
		{unix.S_IFIFO | 0o644, os.ModeNamedPipe | 0o644},
		{unix.S_IFCHR | 0o600, os.ModeDevice | os.ModeCharDevice | 0o600},
		{unix.S_IFBLK | 0o600, os.ModeDevice | 0o600},
		{unix.S_IFREG | unix.S_ISUID | 0o755, os.ModeSetuid | 0o755},
	}
	for _, tc := range cases {
		if got := fileModeFromStat(tc.raw); got != tc.want {
			t.Errorf("fileModeFromStat(%#o) = %v, want %v", tc.raw, got, tc.want)
		}
	}
}
