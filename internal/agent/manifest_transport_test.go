package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.uber.org/zap/zapcore"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/logging/loggingtest"
)

func TestManifestMaterializationLocalHintAndNetworkFallback(t *testing.T) {
	for _, visible := range []bool{true, false} {
		t.Run(map[bool]string{true: "link", false: "copy"}[visible], func(t *testing.T) {
			dir := t.TempDir()
			local := filepath.Join(dir, "source.txt")
			if visible {
				if err := os.WriteFile(local, []byte("local\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			rc := &fakeRclone{readData: []byte("network\n")}
			e := &Executor{rclone: rc}
			out := filepath.Join(dir, "selection.txt")
			if err := e.materializeManifestFile(context.Background(), "sftp:", "/root/list.txt", local, out); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(out)
			if err != nil {
				t.Fatal(err)
			}
			want, copies := "network\n", 1
			if visible {
				want, copies = "local\n", 0
			}
			if string(data) != want || len(rc.copyFiles) != copies || rc.catCalls != 0 {
				t.Fatalf("data=%q copies=%v cat=%d", data, rc.copyFiles, rc.catCalls)
			}
		})
	}
}

func TestCrossRegionManifestDoesNotReuseSameNamedLocalFile(t *testing.T) {
	dir := t.TempDir()
	local := filepath.Join(dir, "part-000001.txt")
	if err := os.WriteFile(local, []byte("wrong-region\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	rc := &fakeRclone{readData: []byte("correct-region\n")}
	e := &Executor{ctx: context.Background(), rclone: rc, cfg: ExecutorConfig{WorkerDir: dir}}
	out, err := e.ensureManifestAvailable(context.Background(), local, "sftp:/shared/part-000001.txt", "task", "attempt", false)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(out)
	if err != nil || string(data) != "correct-region\n" {
		t.Fatalf("data=%q err=%v", data, err)
	}
}

func TestSplitManifestCopiesOnceThenSplitsRelativeEntries(t *testing.T) {
	for _, kind := range []string{"file_list", "dir_list"} {
		t.Run(kind, func(t *testing.T) {
			rc := &fakeRclone{readData: []byte("/share/a\nshare/b\n")}
			e := &Executor{rclone: rc, cfg: ExecutorConfig{WorkerDir: t.TempDir()}}
			value, err := e.splitManifest(context.Background(), &agentv1.SplitManifest{Fs: "sftp:/unrelated", ManifestPath: "list.txt", TaskId: "task", ManifestVersion: "v1", ListType: kind, EntriesPerShard: 1})
			if err != nil {
				t.Fatal(err)
			}
			result := value.(*agentv1.ManifestSplitResult)
			if len(result.Shards) != 2 || result.TotalLines != 2 || len(rc.copyFiles) != 1 || rc.catCalls != 0 {
				t.Fatalf("result=%v copy=%v cat=%d", result, rc.copyFiles, rc.catCalls)
			}
			data, err := os.ReadFile(result.Shards[0].Path)
			want := "share/a\n"
			if kind == "dir_list" {
				want = "share/a/\n"
			}
			if err != nil || string(data) != want {
				t.Fatalf("data=%q err=%v", data, err)
			}
		})
	}
}

func TestSplitManifestCancellationDoesNotPublish(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	dir := t.TempDir()
	e := &Executor{rclone: &fakeRclone{}, cfg: ExecutorConfig{WorkerDir: dir}}
	_, err := e.splitManifest(ctx, &agentv1.SplitManifest{Fs: "sftp:", ManifestPath: "/list.txt", TaskId: "task", ManifestVersion: "v1"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "sync-tasks/task/manifests/v1/_COMMITTED.json")); !os.IsNotExist(err) {
		t.Fatalf("commit marker exists: %v", err)
	}
}

// TestManifestTransportEmitsStructuredLogs pins the structured messages and
// fields for the manifest transport path. Agent contexts carry no IDs, so
// identifiers must arrive as explicit fields.
func TestManifestTransportEmitsStructuredLogs(t *testing.T) {
	logger, observed := loggingtest.New(t)
	for _, visible := range []bool{true, false} {
		t.Run(map[bool]string{true: "local", false: "rc"}[visible], func(t *testing.T) {
			dir := t.TempDir()
			local := filepath.Join(dir, "source.txt")
			if visible {
				if err := os.WriteFile(local, []byte("local\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			rc := &fakeRclone{readData: []byte("network\n")}
			e := &Executor{lg: logger, rclone: rc}
			out := filepath.Join(dir, "selection.txt")
			if err := e.materializeManifestFile(context.Background(), "sftp:/root", "list.txt", local, out); err != nil {
				t.Fatal(err)
			}
			if visible {
				// The link kind depends on filesystem support, so only assert it
				// is present rather than hard-coding "hard".
				entries := observed.FilterMessage("manifest local input").All()
				if len(entries) != 1 || entries[0].Level != zapcore.InfoLevel {
					t.Fatalf("local input entries = %v, want one info", entries)
				}
				if fields := entries[0].ContextMap(); fields["path"] != local || fields["destination"] != out || fields["link"] == "" {
					t.Fatalf("local input fields = %v", fields)
				}
				return
			}
			// The local hint does not exist, so the path degrades to RC copy.
			requireLogEntry(t, observed, "manifest local input unavailable", map[string]any{
				"path": local, "transport": "sftp:/root/list.txt",
			})
			requireLogEntry(t, observed, "inventory RC copyfile start", map[string]any{
				"src_fs": "sftp:/root", "src_remote": "list.txt",
				"dst_fs": dir, "dst_remote": "selection.txt",
			})
			requireLogEntry(t, observed, "inventory RC copyfile complete", map[string]any{
				"source": "sftp:/root/list.txt", "destination": out, "bytes": int64(8),
			})
		})
	}
	for _, entry := range observed.All() {
		if entry.Message == "inventory RC copyfile complete" {
			fields := entry.ContextMap()
			if _, ok := fields["elapsed_ms"].(float64); !ok {
				t.Fatalf("copyfile complete missing elapsed_ms: %v", fields)
			}
			if entry.Level != zapcore.InfoLevel {
				t.Fatalf("copyfile complete level = %v, want info", entry.Level)
			}
		}
	}
}

func TestManifestCopyFailureAndStagingEmitStructuredLogs(t *testing.T) {
	logger, observed := loggingtest.New(t)
	dir := t.TempDir()
	e := &Executor{lg: logger, ctx: context.Background(), rclone: &failedManifestCopy{fakeRclone: fakeRclone{readData: []byte("partial")}}}
	out := filepath.Join(dir, "selection.txt")
	if err := e.materializeInventory(context.Background(), "sftp:", "/list.txt", out); err == nil {
		t.Fatal("expected failed copy")
	}
	requireLogEntry(t, observed, "inventory RC copyfile failed", map[string]any{
		"source": "sftp:/list.txt",
	})

	// A locally readable manifest is used directly; its absence stages through
	// rclone RC. Neither path may stat the producer path in stageManifest.
	local := filepath.Join(dir, "producer.txt")
	if err := os.WriteFile(local, []byte("x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	e = &Executor{lg: logger, ctx: context.Background(), rclone: &fakeRclone{readData: []byte("y\n")}, cfg: ExecutorConfig{WorkerDir: dir}}
	if staged, err := e.ensureManifestAvailable(context.Background(), local, "", "task", "attempt", false); err != nil || staged != local {
		t.Fatalf("staged=%q err=%v", staged, err)
	}
	requireLogEntry(t, observed, "manifest is locally accessible", map[string]any{
		"attempt_id": "attempt", "manifest": local,
	})
	if _, err := e.ensureManifestAvailable(context.Background(), local, "sftp:/shared/producer.txt", "task", "attempt", false); err != nil {
		t.Fatal(err)
	}
	requireLogEntry(t, observed, "manifest is not locally visible; staging through rclone RC", map[string]any{
		"attempt_id": "attempt", "manifest": local, "source": "sftp:/shared/producer.txt",
	})
	requireLogEntry(t, observed, "manifest staging copyfile", map[string]any{
		"task_id": "task", "attempt_id": "attempt", "source": "sftp:/shared/producer.txt",
		"src_fs": "sftp:/shared", "src_remote": "producer.txt",
	})
	requireLogEntry(t, observed, "manifest staged by rclone RC", map[string]any{
		"task_id": "task", "attempt_id": "attempt", "source": "sftp:/shared/producer.txt",
	})
}

func TestSplitManifestEmitsStructuredLogsAndDebugShards(t *testing.T) {
	logger, observed := loggingtest.New(t)
	rc := &fakeRclone{readData: []byte("/share/a\nshare/b\n")}
	e := &Executor{lg: logger, rclone: rc, cfg: ExecutorConfig{WorkerDir: t.TempDir()}}
	if _, err := e.splitManifest(context.Background(), &agentv1.SplitManifest{Fs: "sftp:/unrelated", ManifestPath: "list.txt", TaskId: "task", ManifestVersion: "v1", ListType: "file_list", EntriesPerShard: 1}); err != nil {
		t.Fatal(err)
	}
	workDir := filepath.Join(e.cfg.WorkerDir, "sync-tasks", "task", "manifests", "v1")
	requireLogEntry(t, observed, "manifest split materialize start", map[string]any{
		"task_id": "task", "source": "sftp:/unrelated/list.txt", "destination": filepath.Join(workDir, "selection.txt"),
	})
	requireLogEntry(t, observed, "manifest split complete", map[string]any{
		"task_id": "task", "lines": uint64(2), "shards": int64(2), "bytes": uint64(16),
	})
	// Per-shard detail is Debug, never Info.
	debug := observed.FilterMessage("manifest split shard written").All()
	if len(debug) != 2 {
		t.Fatalf("shard debug entries = %d, want 2: %v", len(debug), observed.AllUntimed())
	}
	for _, entry := range debug {
		if entry.Level != zapcore.DebugLevel {
			t.Fatalf("shard entry level = %v, want debug", entry.Level)
		}
	}
}

type failedManifestCopy struct{ fakeRclone }

func (f *failedManifestCopy) CopyFile(ctx context.Context, sf, sp, df, dp string) error {
	if err := f.fakeRclone.CopyFile(ctx, sf, sp, df, dp); err != nil {
		return err
	}
	return errors.New("transfer failed after partial write")
}

func TestFailedManifestCopyDoesNotPublishPartial(t *testing.T) {
	dir := t.TempDir()
	e := &Executor{rclone: &failedManifestCopy{fakeRclone: fakeRclone{readData: []byte("partial")}}}
	out := filepath.Join(dir, "selection.txt")
	if err := e.materializeInventory(context.Background(), "sftp:", "/list.txt", out); err == nil {
		t.Fatal("expected failed copy")
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Fatalf("published partial file: %v", err)
	}
	files, err := filepath.Glob(out + ".*" + artifactSuffix)
	if err != nil || len(files) != 1 {
		t.Fatalf("diagnostic partials=%v err=%v", files, err)
	}
}

func TestLocalManifestMissingExplainsSFTPTransport(t *testing.T) {
	dir := t.TempDir()
	missing := filepath.Join(dir, "missing", "list.txt")
	err := (&Executor{}).materializeInventory(context.Background(), "", missing, filepath.Join(dir, "out.txt"))
	if err == nil ||
		!strings.Contains(err.Error(), "read as a local path on this Worker") ||
		!strings.Contains(err.Error(), "must use its SFTP transport") {
		t.Fatalf("error = %v, want actionable local-vs-SFTP transport message", err)
	}
}
