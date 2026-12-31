package agent

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

func TestCompareDiffManifestPublishesCompleteResult(t *testing.T) {
	for _, differences := range []int{0, 30, 20000} {
		t.Run(fmt.Sprint(differences), func(t *testing.T) {
			dir := t.TempDir()
			var source, destination, want strings.Builder
			for i := 0; i < differences*2; i++ {
				line := fmt.Sprintf("3d/final-gt-v4/pcd/202510/YR-C01-56_20251027_014624/1761529611_%06d.pcd\n", i)
				source.WriteString(line)
				if i%2 == 0 {
					destination.WriteString(line)
				} else {
					want.WriteString(line)
				}
			}
			src, dst := filepath.Join(dir, "source.sorted.txt"), filepath.Join(dir, "destination.sorted.txt")
			for name, content := range map[string]string{src: source.String(), dst: destination.String(), filepath.Join(dir, "source-minus-destination.txt"): "old result\n"} {
				if err := os.WriteFile(name, []byte(content), 0o640); err != nil {
					t.Fatal(err)
				}
			}
			e := &Executor{}
			result, err := e.compareDiffManifest(context.Background(), &agentv1.BuildDiffManifest{
				JobId: "diff-output", ManifestPath: src, TargetInventoryPath: dst,
			}, dir)
			if err != nil {
				t.Fatal(err)
			}
			if result.DifferenceLines != uint64(differences) {
				t.Fatalf("lines=%d want=%d", result.DifferenceLines, differences)
			}
			for _, name := range []string{result.LocalPath, result.OutputPath} {
				data, err := os.ReadFile(name)
				if err != nil {
					t.Fatal(err)
				}
				if string(data) != want.String() {
					t.Fatalf("%s: got %d bytes, want complete %d-byte result", name, len(data), want.Len())
				}
			}
		})
	}
}

// Simulate a filesystem copy fast path that silently copies only one line.
// The ordinary Reader/Writer methods still expose all of the contents.
type truncatedManifestFastPath struct {
	bytes.Buffer
	fastPathCalled bool
}

func (f *truncatedManifestFastPath) WriteTo(w io.Writer) (int64, error) {
	f.fastPathCalled = true
	n, err := w.Write(f.Bytes()[:74])
	return int64(n), err
}

func (f *truncatedManifestFastPath) ReadFrom(r io.Reader) (int64, error) {
	f.fastPathCalled = true
	return io.CopyN(&f.Buffer, r, 74)
}

func TestCopyManifestContentsBypassesTruncatingFastPaths(t *testing.T) {
	content := strings.Repeat(strings.Repeat("x", 73)+"\n", 30)
	src := &truncatedManifestFastPath{}
	src.WriteString(content)
	dst := &truncatedManifestFastPath{}
	if err := copyManifestContents(dst, src, int64(len(content)), 30); err != nil {
		t.Fatal(err)
	}
	if src.fastPathCalled || dst.fastPathCalled || dst.String() != content {
		t.Fatal("manifest copy used a truncating fast path or lost contents")
	}
}

func TestCopyManifestContentsRejectsShortCopy(t *testing.T) {
	var dst bytes.Buffer
	err := copyManifestContents(&dst, strings.NewReader(strings.Repeat("x", 73)+"\n"), 2220, 30)
	if err == nil || !strings.Contains(err.Error(), "copied=74 expected=2220") {
		t.Fatalf("short copy error=%v", err)
	}
}

type failingManifestWriter struct{}

func (failingManifestWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestCopyManifestContentsReportsWriteError(t *testing.T) {
	err := copyManifestContents(failingManifestWriter{}, strings.NewReader("a\n"), 2, 1)
	if !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("write error=%v", err)
	}
}

func TestPublishManifestFileWithoutTruncatingExistingReaders(t *testing.T) {
	dir := t.TempDir()
	source, destination := filepath.Join(dir, "source.txt"), filepath.Join(dir, "result.txt")
	for name, content := range map[string]string{source: "one\ntwo\n", destination: "old\n"} {
		if err := os.WriteFile(name, []byte(content), 0o640); err != nil {
			t.Fatal(err)
		}
	}
	old, err := os.Open(destination)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	if err := publishManifestFile(source, destination, 2); err != nil {
		t.Fatal(err)
	}
	previous, err := io.ReadAll(old)
	if err != nil || string(previous) != "old\n" {
		t.Fatalf("existing reader saw modified contents: %q err=%v", previous, err)
	}
	current, err := os.ReadFile(destination)
	if err != nil || string(current) != "one\ntwo\n" {
		t.Fatalf("published contents=%q err=%v", current, err)
	}
}

func TestPublishManifestFileRejectsTruncatedSource(t *testing.T) {
	dir := t.TempDir()
	source, destination := filepath.Join(dir, "source.txt"), filepath.Join(dir, "result.txt")
	for name, content := range map[string]string{source: "one\n", destination: "previous result\n"} {
		if err := os.WriteFile(name, []byte(content), 0o640); err != nil {
			t.Fatal(err)
		}
	}
	// Source metadata and the bytes read agree, but only one of the expected
	// thirty lines survived. The existing published result must remain intact.
	err := publishManifestFile(source, destination, 30)
	if err == nil || !strings.Contains(err.Error(), "copied=1 expected=30") || !strings.Contains(err.Error(), "partial retained") {
		t.Fatalf("truncated source error=%v", err)
	}
	data, err := os.ReadFile(destination)
	if err != nil || string(data) != "previous result\n" {
		t.Fatalf("previous result modified: %q err=%v", data, err)
	}
	partial, err := filepath.Glob(destination + artifactTmpGlob)
	if err != nil || len(partial) != 1 {
		t.Fatalf("partial files=%v err=%v", partial, err)
	}
}

func TestFinishManifestFileRejectsUnexpectedSize(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "result-*")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString("a\n"); err != nil {
		t.Fatal(err)
	}
	if err := finishManifestFile(f, 2220); err == nil || !strings.Contains(err.Error(), "stored=2 expected=2220") {
		t.Fatalf("size mismatch error=%v", err)
	}
}
