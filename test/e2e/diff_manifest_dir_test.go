package e2e

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

// Diff inventories and results now live below the region manifest_dir instead
// of worker_dir. Both same-region and cross-region builds must write there and
// still complete.
func (s *E2ETestSuite) TestDiffManifestWritesUnderRegionManifestDir() {
	ctx := context.Background()

	s.writeTree(filepath.Join(s.mountA1, "diff-md-src"), map[string]string{
		"a.txt": "same\n", "only-src.txt": "src\n",
	})
	s.writeTree(filepath.Join(s.mountA2, "diff-md-dst"), map[string]string{
		"a.txt": "same\n", "only-dst.txt": "dst\n",
	})

	task, err := s.serverClient.CreateDiffManifest(ctx, map[string]any{
		"name":           "e2e-diff-manifest-root",
		"mode":           "diff",
		"source_fs":      remoteA + ":" + filepath.Join(s.mountA1, "diff-md-src"),
		"destination_fs": remoteA + ":" + filepath.Join(s.mountA2, "diff-md-dst"),
		"list_type":      "all_files",
	})
	s.Require().NoError(err, "create diff manifest")
	done, err := s.serverClient.WaitForDiffManifest(ctx, task.ID, model.DiffManifestCompleted, 2*time.Minute)
	s.Require().NoError(err, "wait diff manifest (status=%s last_error=%q)", done.Status, done.LastError)
	s.Assert().Equal(uint64(1), done.DifferenceLines, "only-src.txt is the single difference")
	s.Assert().Equal(s.workerA, done.ProcessorWorkerID)

	prefix := strings.TrimRight(s.manifestDirA, "/") + "/"
	for label, path := range map[string]string{
		"source raw":        done.SourceRawPath,
		"destination raw":   done.DestinationRawPath,
		"difference output": done.OutputPath,
	} {
		s.Assert().True(strings.HasPrefix(path, prefix),
			"%s %q must be under the region manifest_dir %q", label, path, s.manifestDirA)
	}

	workerDirJob := filepath.Join(s.env.WorkDir(), "agents", s.workerA, "insight-tasks", task.ID)
	_, statErr := os.Stat(workerDirJob)
	s.Assert().True(os.IsNotExist(statErr),
		"with manifest_dir configured, %s must not be created under worker_dir (err=%v)", workerDirJob, statErr)
}

func (s *E2ETestSuite) TestDiffManifestCrossRegionWritesUnderRegions() {
	ctx := context.Background()

	s.writeTree(filepath.Join(s.mountA1, "diff-md-xr-src"), map[string]string{
		"a.txt": "same\n", "only-src.txt": "src\n",
	})
	s.writeTree(filepath.Join(s.mountB, "diff-md-xr-dst"), map[string]string{
		"a.txt": "same\n", "only-dst.txt": "dst\n",
	})

	task, err := s.serverClient.CreateDiffManifest(ctx, map[string]any{
		"name":           "e2e-diff-manifest-xr",
		"mode":           "diff",
		"source_fs":      remoteA + ":" + filepath.Join(s.mountA1, "diff-md-xr-src"),
		"destination_fs": remoteB + ":" + filepath.Join(s.mountB, "diff-md-xr-dst"),
		"list_type":      "all_files",
	})
	s.Require().NoError(err, "create cross-region diff manifest")
	done, err := s.serverClient.WaitForDiffManifest(ctx, task.ID, model.DiffManifestCompleted, 3*time.Minute)
	s.Require().NoError(err, "wait cross-region diff manifest (status=%s last_error=%q)", done.Status, done.LastError)
	s.Assert().Equal(uint64(1), done.DifferenceLines)

	s.Assert().True(strings.HasPrefix(done.SourceRawPath, strings.TrimRight(s.manifestDirA, "/")+"/"),
		"source inventory %q must be under region A manifest_dir", done.SourceRawPath)
	s.Assert().True(strings.HasPrefix(done.DestinationRawPath, strings.TrimRight(s.manifestDirB, "/")+"/"),
		"destination inventory %q must be under region B manifest_dir", done.DestinationRawPath)

	processorDir := s.manifestDirA
	if done.ProcessorWorkerID == s.workerB {
		processorDir = s.manifestDirB
	}
	s.Assert().True(strings.HasPrefix(done.OutputPath, strings.TrimRight(processorDir, "/")+"/"),
		"difference output %q must be under the processor region manifest_dir %q", done.OutputPath, processorDir)
}
