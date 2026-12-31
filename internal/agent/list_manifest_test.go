package agent

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

func TestListManifestSelectionLinksLocalInput(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "input.txt")
	if err := os.WriteFile(source, []byte("a.txt\nb.txt\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	executor := &Executor{cfg: ExecutorConfig{WorkerDir: dir}}
	selection, err := executor.listManifestSelection(context.Background(), &agentv1.BuildListManifest{
		TaskId: "task-1", ManifestVersion: "manifest-1", ListType: "file_list", SelectionPath: source,
	})
	if err != nil {
		t.Fatal(err)
	}
	original, err := os.Stat(source)
	if err != nil {
		t.Fatal(err)
	}
	linked, err := os.Stat(selection)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(original, linked) {
		t.Fatal("local selection was copied instead of linked")
	}
}

func TestListManifestSelectionRejectsRelativePathWithoutRemote(t *testing.T) {
	executor := &Executor{cfg: ExecutorConfig{WorkerDir: t.TempDir()}}
	_, err := executor.listManifestSelection(context.Background(), &agentv1.BuildListManifest{
		TaskId: "task-1", ManifestVersion: "manifest-1", ListType: "file_list", SelectionPath: "input.txt",
	})
	if err == nil {
		t.Fatal("relative selection without a remote must be rejected")
	}
}
