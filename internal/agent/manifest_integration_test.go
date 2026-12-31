package agent

import (
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agent/rcloneclient"
	"github.com/microyahoo/dataflux/internal/agentcontract"
)

// Exercises the file handoff with a real RC server; no production remote or
// database is touched. A local rclone remote stands in for network transport.
func TestManifestWorkflowsWithRealRclone(t *testing.T) {
	if os.Getenv("DATAFLUX_RCLONE_POC") != "1" {
		t.Skip("set DATAFLUX_RCLONE_POC=1 and install rclone to run")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	root := t.TempDir()
	logFile, err := os.Create(filepath.Join(root, "rclone.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()
	cmd := exec.CommandContext(ctx, "rclone", "rcd", "--rc-no-auth", "--rc-addr="+addr, "--config="+filepath.Join(root, "rclone.conf"))
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	rc := rcloneclient.New("http://"+addr, "", "")
	for rc.Ping(ctx) != nil {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	if err := rc.ConfigCreate(ctx, "artifact", "local", nil); err != nil {
		t.Fatal(err)
	}
	write := func(name, data string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(name), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, []byte(data), 0o640); err != nil {
			t.Fatal(err)
		}
	}
	for _, kind := range []string{"file_list", "dir_list", "all_files"} {
		t.Run(kind, func(t *testing.T) {
			base := filepath.Join(root, kind)
			src, dst := filepath.Join(base, "source"), filepath.Join(base, "target")
			write(filepath.Join(src, "sub/only.txt"), "only")
			write(filepath.Join(src, "sub/common.txt"), "common")
			write(filepath.Join(src, "extra.txt"), "extra")
			write(filepath.Join(dst, "sub/common.txt"), "common")
			write(filepath.Join(dst, "extra.txt"), "extra")
			input := filepath.Join(base, "input.txt")
			selection := "sub/only.txt\nsub/common.txt\nmissing.txt\n"
			if kind == "dir_list" {
				selection = "sub\n"
			}
			write(input, selection)
			e := &Executor{ctx: ctx, rclone: rc, cfg: ExecutorConfig{WorkerDir: filepath.Join(base, "worker")}}
			wantLines := uint64(2)
			streamKind := kind
			if kind == "all_files" {
				wantLines, streamKind = 3, "all"
			}
			listed, err := e.buildListManifest(ctx, &agentv1.BuildListManifest{
				TaskId: "stream", ManifestVersion: "v1", Fs: src, ListType: streamKind,
				SelectionFs: "artifact:", SelectionPath: input, LocalSelectionPath: "/missing/input.txt", EntriesPerShard: 1,
			})
			if err != nil || listed.GetTotalLines() != wantLines || len(listed.GetShards()) != int(wantLines) {
				t.Fatalf("stream=%v err=%v", listed, err)
			}
			inventory := func(fs, side string) *agentv1.DiffInventoryResult {
				t.Helper()
				result, err := e.buildDiffInventoryContext(ctx, &agentv1.BuildDiffInventory{
					JobId: "diff", Fs: fs, ListType: kind, ManifestFs: "artifact:", ManifestPath: input,
					LocalManifestPath: "/missing/input.txt", StagingPath: "raw/" + side + ".txt", Phase: agentcontract.DiffInventoryPhaseList,
				})
				if err != nil {
					t.Fatal(err)
				}
				return result
			}
			a, b := inventory(src, "source"), inventory(dst, "destination")
			if a.Lines != wantLines {
				t.Fatalf("source lines=%d", a.Lines)
			}
			exported, err := e.buildDiffManifestContext(ctx, &agentv1.BuildDiffManifest{
				JobId: "export", ManifestPath: a.LocalPath, Phase: agentcontract.DiffManifestPhaseSortExport,
			})
			if err != nil || exported.GetDifferenceLines() != wantLines {
				t.Fatalf("export=%v err=%v", exported, err)
			}
			staged, err := e.buildDiffManifestContext(ctx, &agentv1.BuildDiffManifest{
				JobId: "diff", ManifestFs: "artifact:", ManifestPath: a.LocalPath, TargetInventoryFs: "artifact:", TargetInventoryPath: b.LocalPath,
				Phase: agentcontract.DiffManifestPhaseStage,
			})
			if err != nil {
				t.Fatal(err)
			}
			diff, err := e.buildDiffManifestContext(ctx, &agentv1.BuildDiffManifest{
				JobId: "diff", ManifestPath: staged.SourceRawPath, TargetInventoryPath: staged.DestinationRawPath,
				Phase: agentcontract.DiffManifestPhaseSortAndCompare,
			})
			if err != nil || diff.GetDifferenceLines() != 1 {
				t.Fatalf("diff=%v err=%v", diff, err)
			}
			value, err := e.splitManifest(ctx, &agentv1.SplitManifest{
				TaskId: "sync", ManifestVersion: "v1", Fs: "artifact:", ManifestPath: diff.OutputPath, ListType: "file_list", EntriesPerShard: 1,
			})
			if err != nil {
				t.Fatal(err)
			}
			split := value.(*agentv1.ManifestSplitResult)
			file, err := e.ensureManifestAvailable(ctx, split.Shards[0].Path, "artifact:"+split.Shards[0].Path, "sync", "attempt", false)
			if err != nil {
				t.Fatal(err)
			}
			job, err := rc.AsyncCopy(ctx, src, dst, "", "copy-"+kind, rcloneclient.JobConfig{FilesFromRaw: file})
			if err != nil {
				t.Fatal(err)
			}
			for {
				status, err := rc.JobStatus(ctx, job)
				if err != nil {
					t.Fatal(err)
				}
				if status.Finished {
					if !status.Success {
						t.Fatal(status.Error)
					}
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(50 * time.Millisecond):
				}
			}
			data, err := os.ReadFile(filepath.Join(dst, "sub/only.txt"))
			if err != nil || string(data) != "only" {
				t.Fatalf("copy result=%q err=%v", data, err)
			}
		})
	}
}
