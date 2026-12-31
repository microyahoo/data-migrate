package agent

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestStatMetaReportsSizeAndType(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "a.bin")
	if err := os.WriteFile(file, bytes.Repeat([]byte("x"), 4096), 0o640); err != nil {
		t.Fatal(err)
	}
	meta, err := statMeta(file)
	if err != nil {
		t.Fatal(err)
	}
	if meta.Size != 4096 {
		t.Fatalf("size = %d, want 4096", meta.Size)
	}
	if meta.Type != "file" {
		t.Fatalf("type = %q, want file", meta.Type)
	}

	dirMeta, err := statMeta(dir)
	if err != nil {
		t.Fatal(err)
	}
	if dirMeta.Type != "dir" {
		t.Fatalf("dir type = %q, want dir", dirMeta.Type)
	}
}

// A symlink must be classified as a symlink even when it points at a regular
// file: the export never follows links (an os.Open would hash the target and
// refresh the target's atime).
func TestStatMetaDoesNotFollowSymlink(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target.bin")
	if err := os.WriteFile(target, []byte("payload"), 0o640); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link.bin")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symlinks unsupported: %v", err)
	}
	meta, err := statMeta(link)
	if err != nil {
		t.Fatal(err)
	}
	if meta.Type != "symlink" {
		t.Fatalf("type = %q, want symlink", meta.Type)
	}
}

func TestStatMetaMissingFileReportsNotExist(t *testing.T) {
	_, err := statMeta(filepath.Join(t.TempDir(), "absent"))
	if !os.IsNotExist(err) {
		t.Fatalf("err = %v, want not-exist", err)
	}
}

func TestFileKindVocabulary(t *testing.T) {
	cases := []struct {
		mode os.FileMode
		want string
	}{
		{0, "file"},
		{os.ModeDir, "dir"},
		{os.ModeSymlink, "symlink"},
		{os.ModeNamedPipe, "other"},
		{os.ModeSocket, "other"},
	}
	for _, tc := range cases {
		if got := fileKind(tc.mode); got != tc.want {
			t.Errorf("fileKind(%v) = %q, want %q", tc.mode, got, tc.want)
		}
	}
}
