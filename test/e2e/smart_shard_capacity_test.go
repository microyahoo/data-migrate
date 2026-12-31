package e2e

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
)

// Capacity-aware sharding, end to end. See docs/smart-sharding.md.
//
// Fixtures are sparse files: the planner reads logical sizes, so a multi-TiB
// fixture costs nothing on disk. Tasks run with dry_run so rclone plans the
// copy without moving data.
//
// With the defaults (400 GiB per shard, at most 2,000 shards), 600 files of
// 8 GiB each are 4.8 TiB. Each shard should hold ceil(600 × 400 / 4800) = 50
// files, so the task splits into 12 shards.
const (
	smartFixtureFiles      = 600
	smartFixtureSize       = int64(8) << 30
	smartFixtureFilesShard = 50
	smartFixtureShards     = 12
)

func (s *E2ETestSuite) makeSparseFile(path string, size int64) {
	s.Require().NoError(os.MkdirAll(filepath.Dir(path), 0o755))
	if _, err := exec.LookPath("truncate"); err != nil {
		s.T().Skip("need truncate to build sparse fixtures")
	}
	out, err := exec.Command("truncate", "-s", strconv.FormatInt(size, 10), path).CombinedOutput()
	s.Require().NoError(err, "create sparse file %s: %s", path, out)
}

// makeSparseFileFast avoids spawning truncate once per file; the scale case
// creates 100k files.
func (s *E2ETestSuite) makeSparseFileFast(path string, size int64) {
	s.Require().NoError(os.MkdirAll(filepath.Dir(path), 0o755))
	f, err := os.Create(path)
	s.Require().NoError(err)
	s.Require().NoError(f.Truncate(size))
	s.Require().NoError(f.Close())
}

func (s *E2ETestSuite) buildSparseTree(root string, count int, size int64) []string {
	paths := make([]string, 0, count)
	for i := 0; i < count; i++ {
		rel := fmt.Sprintf("dir-%02d/file-%04d.bin", i/100, i)
		s.makeSparseFile(filepath.Join(root, filepath.FromSlash(rel)), size)
		paths = append(paths, rel)
	}
	return paths
}

func (s *E2ETestSuite) TestCapacityShardingPastedList() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "smart-paste-src")
	paths := s.buildSparseTree(srcDir, smartFixtureFiles, smartFixtureSize)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:             "e2e-smart-paste",
		SourceFS:         remoteA + ":" + srcDir,
		DestinationFS:    remoteA + ":" + filepath.Join(s.mountA2, "smart-paste-dst"),
		FilterType:       string(model.FilterFileList),
		FilterPaths:      paths,
		DryRun:           true,
		CapacitySharding: true,
	})
	s.Require().NoError(err, "create pasted-list task")
	s.Require().NoError(s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 5*time.Minute))

	s.assertSmartShardPlanned(task.ID, "inline")
	s.assertSmartShards(task.ID)
}

func (s *E2ETestSuite) TestCapacityShardingUploadedManifest() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "smart-upload-src")
	paths := s.buildSparseTree(srcDir, smartFixtureFiles, smartFixtureSize)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:             "e2e-smart-upload",
		SourceFS:         remoteA + ":" + srcDir,
		DestinationFS:    remoteA + ":" + filepath.Join(s.mountA2, "smart-upload-dst"),
		FilterType:       string(model.FilterFileList),
		ManifestMode:     true,
		DryRun:           true,
		CapacitySharding: true,
	})
	s.Require().NoError(err, "create upload task")
	status, resp := s.serverClient.UploadPathsFile(ctx, task.ID, "file_list", "manifest.txt",
		[]byte(strings.Join(paths, "\n")+"\n"))
	s.Require().Equal(202, status, "upload manifest: %s", resp)
	s.Require().NoError(s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 5*time.Minute))

	s.assertSmartShardPlanned(task.ID, "upload")
	s.assertSmartShards(task.ID)
}

func (s *E2ETestSuite) TestCapacityShardingRemoteManifest() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "smart-remote-src")
	paths := s.buildSparseTree(srcDir, smartFixtureFiles, smartFixtureSize)
	manifest := filepath.Join(s.mountA1, "smart-remote-list.txt")
	// Absolute lines exercise the same relativization the split applies.
	lines := make([]string, len(paths))
	for i, p := range paths {
		lines[i] = filepath.Join(srcDir, p)
	}
	s.Require().NoError(os.WriteFile(manifest, []byte(strings.Join(lines, "\n")+"\n"), 0o644))

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:             "e2e-smart-remote",
		SourceFS:         remoteA + ":" + srcDir,
		DestinationFS:    remoteA + ":" + filepath.Join(s.mountA2, "smart-remote-dst"),
		FilterType:       string(model.FilterFileList),
		ManifestMode:     true,
		DryRun:           true,
		CapacitySharding: true,
	})
	s.Require().NoError(err, "create remote-manifest task")
	status, resp := s.serverClient.UploadPathsFileFromRemote(ctx, task.ID, "file_list", remoteA+":"+manifest)
	s.Require().Equal(202, status, "read the list from a remote path: %s", resp)
	s.Require().NoError(s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 5*time.Minute))

	// C (remote_split) when the split Worker can stat the source, D
	// (remote_measure) otherwise. Both are valid here; the plan must exist.
	line := s.smartShardOutcome(task.ID)
	s.Require().Contains(line, logJSONStringField("outcome", "planned"), "remote manifest did not plan: %s", line)
	s.Assert().True(strings.Contains(line, logJSONStringField("source", "remote_split")) || strings.Contains(line, logJSONStringField("source", "remote_measure")), line)
	s.assertSmartShards(task.ID)
}

// Without the opt-in, the same task keeps the count-based split and logs
// nothing; an explicit files_per_shard is also untouched.
func (s *E2ETestSuite) TestCapacityShardingDefaultOff() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "smart-off-src")
	paths := s.buildSparseTree(srcDir, smartFixtureFiles, smartFixtureSize)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-smart-off",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + filepath.Join(s.mountA2, "smart-off-dst"),
		FilterType:    string(model.FilterFileList),
		FilterPaths:   paths,
		DryRun:        true,
	})
	s.Require().NoError(err)
	s.Require().NoError(s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 5*time.Minute))

	s.Require().Empty(s.smartShardOutcomes(task.ID), "a task without capacity_sharding must not log an outcome")
	stored, err := s.serverClient.GetTask(ctx, task.ID)
	s.Require().NoError(err)
	s.Assert().Zero(stored.FilesPerShard)
}

// A list that fits in one target shard keeps the default split.
func (s *E2ETestSuite) TestCapacityShardingSingleShardFallback() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "smart-small-src")
	paths := s.buildSparseTree(srcDir, smartFixtureFiles, 1<<20) // 600 MiB total

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:             "e2e-smart-small",
		SourceFS:         remoteA + ":" + srcDir,
		DestinationFS:    remoteA + ":" + filepath.Join(s.mountA2, "smart-small-dst"),
		FilterType:       string(model.FilterFileList),
		FilterPaths:      paths,
		DryRun:           true,
		CapacitySharding: true,
	})
	s.Require().NoError(err)
	s.Require().NoError(s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 5*time.Minute))
	s.Assert().Contains(s.smartShardOutcome(task.ID), logJSONStringField("outcome", "skipped_single_shard"))
}

// Regression: a remote file_list manifest without capacity_sharding must keep
// the user's files_per_shard. Planning returns 0 for every non-planning case,
// and forwarding that 0 would make the Agent use its 500,000 default.
func (s *E2ETestSuite) TestRemoteManifestKeepsUserFilesPerShard() {
	ctx := context.Background()
	const (
		fileCount     = 2500
		filesPerShard = 1000
	)
	srcDir := filepath.Join(s.mountA1, "smart-remote-batch-src")
	manifest := filepath.Join(s.mountA1, "smart-remote-batch-list.txt")
	lines := make([]string, 0, fileCount)
	for i := 0; i < fileCount; i++ {
		rel := fmt.Sprintf("dir-%02d/file-%04d.bin", i/100, i)
		s.makeSparseFile(filepath.Join(srcDir, filepath.FromSlash(rel)), 2<<10)
		lines = append(lines, filepath.Join(srcDir, rel))
	}
	s.Require().NoError(os.WriteFile(manifest, []byte(strings.Join(lines, "\n")+"\n"), 0o644))

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-remote-batch",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + filepath.Join(s.mountA2, "smart-remote-batch-dst"),
		FilterType:    string(model.FilterFileList),
		ManifestMode:  true,
		FilesPerShard: filesPerShard,
		DryRun:        true,
	})
	s.Require().NoError(err)
	status, resp := s.serverClient.UploadPathsFileFromRemote(ctx, task.ID, "file_list", remoteA+":"+manifest)
	s.Require().Equal(202, status, "read the list from a remote path: %s", resp)
	s.Require().NoError(s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 5*time.Minute))

	s.Require().Empty(s.smartShardOutcomes(task.ID), "an unopted task must stay silent")
	shards, err := s.dbClient.ListShards(ctx, task.ID)
	s.Require().NoError(err)
	s.Require().Len(shards, 3, "2500 files at 1000 per shard must stay three shards")
	var total int64
	for _, shard := range shards {
		s.Assert().LessOrEqual(shard.TotalFiles, int64(filesPerShard))
		total += shard.TotalFiles
	}
	s.Assert().Equal(int64(fileCount), total)
}

// Measurement must run in the source remote's region. Before the region
// preference was added, a Worker from the other region could win the shuffle
// and the stat then had to cross a region boundary (or time out) even though a
// same-region Worker was available.
func (s *E2ETestSuite) TestCapacityShardingMeasuresInSourceRegion() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "smart-region-src")
	const fileCount = 100
	const fileSize = int64(8) << 30
	paths := s.buildSparseTree(srcDir, fileCount, fileSize)

	// Repeat the task to make a regression to random Worker selection unlikely:
	// the old behavior had a 50% chance per run of picking Worker A, so three
	// runs still pass with probability 1/8. The deterministic guard is the
	// unit-test region policy (measureCandidates / waitMeasureCandidates).
	for attempt := 0; attempt < 3; attempt++ {
		task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
			Name:             fmt.Sprintf("e2e-smart-region-%d", attempt),
			SourceFS:         remoteA + ":" + srcDir,
			DestinationFS:    remoteA + ":" + filepath.Join(s.mountA2, "smart-region-dst"),
			FilterType:       string(model.FilterFileList),
			FilterPaths:      paths,
			DryRun:           true,
			CapacitySharding: true,
		})
		s.Require().NoError(err)
		s.Require().NoError(s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 5*time.Minute))

		line := s.smartShardOutcome(task.ID)
		s.Require().Contains(line, logJSONStringField("outcome", "planned"), line)
		// remoteA (source) is in region-a, so worker A must stat the sample.
		s.Assert().Contains(line, logJSONStringField("worker_id", s.workerA), "measurement should use the source-region Worker: %s", line)
		s.Assert().NotContains(line, logJSONStringField("worker_id", s.workerB))
	}
}

// 100k similar-size files through a remote manifest: the target/mean formula
// should yield exactly 400 files/shard and 250 shards, with no long tail.
// The fixture is 100 TiB of sparse files, so it is opt-in.
func (s *E2ETestSuite) TestCapacityShardingScaleSimilarSize() {
	if os.Getenv("RUN_SMART_SHARD_SCALE") != "true" {
		s.T().Skip("set RUN_SMART_SHARD_SCALE=true to run the 100k-file scale case")
	}
	ctx := context.Background()
	const (
		fileCount     = 100_000
		fileSize      = int64(1) << 30
		filesPerShard = 400
		wantShards    = 250
	)
	srcDir := filepath.Join(s.mountA1, "smart-scale-src")
	manifest := filepath.Join(s.mountA1, "smart-scale-list.txt")
	lines := make([]string, 0, fileCount)
	for i := 0; i < fileCount; i++ {
		rel := fmt.Sprintf("data/%06d.bin", i)
		s.makeSparseFileFast(filepath.Join(srcDir, filepath.FromSlash(rel)), fileSize)
		lines = append(lines, filepath.Join(srcDir, rel))
	}
	s.Require().NoError(os.WriteFile(manifest, []byte(strings.Join(lines, "\n")+"\n"), 0o644))

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:             "e2e-smart-scale",
		SourceFS:         remoteA + ":" + srcDir,
		DestinationFS:    remoteA + ":" + filepath.Join(s.mountA2, "smart-scale-dst"),
		FilterType:       string(model.FilterFileList),
		ManifestMode:     true,
		DryRun:           true,
		CapacitySharding: true,
	})
	s.Require().NoError(err)
	status, resp := s.serverClient.UploadPathsFileFromRemote(ctx, task.ID, "file_list", remoteA+":"+manifest)
	s.Require().Equal(202, status, "read the list from a remote path: %s", resp)
	s.Require().NoError(s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 20*time.Minute))

	line := s.smartShardOutcome(task.ID)
	s.Require().Contains(line, logJSONStringField("outcome", "planned"), line)
	s.Assert().Contains(line, logJSONIntField("files_per_shard", filesPerShard))
	s.Assert().True(strings.Contains(line, logJSONStringField("source", "remote_split")) || strings.Contains(line, logJSONStringField("source", "remote_measure")), line)

	shards, err := s.dbClient.ListShards(ctx, task.ID)
	s.Require().NoError(err)
	s.Require().Len(shards, wantShards)
	var total int64
	for _, shard := range shards {
		s.Assert().LessOrEqual(shard.TotalFiles, int64(filesPerShard))
		total += shard.TotalFiles
	}
	s.Assert().Equal(int64(fileCount), total)
	stored, err := s.serverClient.GetTask(ctx, task.ID)
	s.Require().NoError(err)
	s.Assert().Zero(stored.FilesPerShard)
}

// A heavy-tailed list like the real Lance manifests: a few files are each
// as large as the per-shard target, the rest are tiny. The planner is expected
// to pick files per shard from the mean, so the average is close to the target
// but the bytes per shard are not balanced. This test pins that known
// limitation: when byte-aware packing lands, this assertion should change.
//
// It creates 4 TiB of sparse files, so it is opt-in (like the other scale
// reproductions) to avoid filling test disks on filesystems without sparse
// support or with tight quotas.
func (s *E2ETestSuite) TestCapacityShardingHeavyTailSkew() {
	if os.Getenv("RUN_SMART_SHARD_HEAVY_TAIL") != "true" {
		s.T().Skip("set RUN_SMART_SHARD_HEAVY_TAIL=true to run the 4 TiB sparse heavy-tail case")
	}
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "smart-skew-src")
	const (
		fileCount  = 200
		bigFiles   = 10
		bigSize    = int64(400) << 30 // exactly one target shard
		bigStart   = 100              // all big files land in the same count batch
		smallSize  = int64(2) << 10
		filesShard = 20
		shards     = 10
	)

	paths := make([]string, 0, fileCount)
	sizes := make(map[string]int64, fileCount)
	for i := 0; i < fileCount; i++ {
		rel := fmt.Sprintf("dir-%02d/file-%04d.bin", i/100, i)
		size := smallSize
		if i >= bigStart && i < bigStart+bigFiles {
			size = bigSize
		}
		s.makeSparseFile(filepath.Join(srcDir, filepath.FromSlash(rel)), size)
		paths = append(paths, rel)
		sizes[rel] = size
	}

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:             "e2e-smart-skew",
		SourceFS:         remoteA + ":" + srcDir,
		DestinationFS:    remoteA + ":" + filepath.Join(s.mountA2, "smart-skew-dst"),
		FilterType:       string(model.FilterFileList),
		FilterPaths:      paths,
		DryRun:           true,
		CapacitySharding: true,
	})
	s.Require().NoError(err)
	s.Require().NoError(s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 5*time.Minute))

	line := s.smartShardOutcome(task.ID)
	s.Require().Contains(line, logJSONStringField("outcome", "planned"), line)
	s.Assert().Contains(line, logJSONIntField("files_per_shard", filesShard))

	shardRows, err := s.dbClient.ListShards(ctx, task.ID)
	s.Require().NoError(err)
	s.Require().Len(shardRows, shards)

	var totalFiles int64
	var shardBytes []int64
	for _, shard := range shardRows {
		s.Assert().LessOrEqual(shard.TotalFiles, int64(filesShard))
		totalFiles += shard.TotalFiles
		var bytes int64
		for _, path := range shard.Paths {
			bytes += sizes[path]
		}
		shardBytes = append(shardBytes, bytes)
	}
	s.Assert().Equal(int64(fileCount), totalFiles)
	sort.Slice(shardBytes, func(i, j int) bool { return shardBytes[i] < shardBytes[j] })
	s.T().Logf("heavy-tail shard bytes (GiB): min=%d median=%d max=%d; target=%d",
		shardBytes[0]>>30, shardBytes[len(shardBytes)/2]>>30, shardBytes[len(shardBytes)-1]>>30,
		int64(400))
	// Ten 400 GiB files in one count batch: that shard is 10x the target while
	// the others hold only small files.
	s.Assert().Equal(bigFiles*bigSize+(filesShard-bigFiles)*smallSize, shardBytes[len(shardBytes)-1])
	s.Assert().Greater(shardBytes[len(shardBytes)-1], int64(4*(400<<30)))

	stored, err := s.serverClient.GetTask(ctx, task.ID)
	s.Require().NoError(err)
	s.Assert().Zero(stored.FilesPerShard)

	// The same fixture without the opt-in keeps the count-based split: no
	// planner line, far fewer shards, and many more files per shard.
	unplanned, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-smart-skew-off",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + filepath.Join(s.mountA2, "smart-skew-off-dst"),
		FilterType:    string(model.FilterFileList),
		FilterPaths:   paths,
		DryRun:        true,
	})
	s.Require().NoError(err)
	s.Require().NoError(s.serverClient.WaitForTaskStatus(ctx, unplanned.ID, model.TaskStatusCompleted, 5*time.Minute))
	s.Require().Empty(s.smartShardOutcomes(unplanned.ID), "a task without capacity_sharding must not log an outcome")

	unplannedShards, err := s.dbClient.ListShards(ctx, unplanned.ID)
	s.Require().NoError(err)
	s.Assert().Less(len(unplannedShards), len(shardRows), "the default split must use fewer shards")
	var unplannedFiles int64
	var unplannedMaxFiles int64
	for _, shard := range unplannedShards {
		unplannedFiles += shard.TotalFiles
		if shard.TotalFiles > unplannedMaxFiles {
			unplannedMaxFiles = shard.TotalFiles
		}
	}
	s.Assert().Equal(int64(fileCount), unplannedFiles)
	s.Assert().Greater(unplannedMaxFiles, int64(filesShard),
		"the default split packs more files per shard than the capacity plan")
}

// The manifest type is known at upload time, so a capacity task must not be
// allowed to import a dir_list manifest: that would store a combination that
// creation and PATCH both reject.
func (s *E2ETestSuite) TestCapacityShardingRejectsDirListManifest() {
	ctx := context.Background()
	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:             "e2e-smart-dir-upload",
		SourceFS:         remoteA + ":" + filepath.Join(s.mountA1, "smart-dir-upload-src"),
		DestinationFS:    remoteA + ":" + filepath.Join(s.mountA2, "smart-dir-upload-dst"),
		FilterType:       string(model.FilterFileList),
		ManifestMode:     true,
		DryRun:           true,
		CapacitySharding: true,
	})
	s.Require().NoError(err)
	status, body := s.serverClient.UploadPathsFile(ctx, task.ID, "dir_list", "manifest.txt", []byte("dir-01/\n"))
	s.Assert().Equal(400, status, body)
}

// The opt-in conflicts with an explicit batch size and with selections the
// planner does not handle; these are rejected instead of silently ignored.
func (s *E2ETestSuite) TestCapacityShardingRejectsConflicts() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "smart-conflict-src")
	paths := s.buildSparseTree(srcDir, 4, 1<<20)

	base := clients.CreateTaskRequest{
		Name:             "e2e-smart-conflict",
		SourceFS:         remoteA + ":" + srcDir,
		DestinationFS:    remoteA + ":" + filepath.Join(s.mountA2, "smart-conflict-dst"),
		FilterType:       string(model.FilterFileList),
		FilterPaths:      paths,
		DryRun:           true,
		CapacitySharding: true,
	}
	withBatch := base
	withBatch.FilesPerShard = 2
	status, body := s.serverClient.CreateTaskExpectError(ctx, withBatch)
	s.Assert().Equal(400, status, body)

	withDirs := base
	withDirs.FilterType = string(model.FilterDirList)
	withDirs.FilterPaths = []string{"dir-00/"}
	status, body = s.serverClient.CreateTaskExpectError(ctx, withDirs)
	s.Assert().Equal(400, status, body)
}

func (s *E2ETestSuite) assertSmartShardPlanned(taskID, source string) {
	line := s.smartShardOutcome(taskID)
	s.Require().Contains(line, logJSONStringField("outcome", "planned"), "capacity sharding did not plan task %s: %s", taskID, line)
	s.Assert().Contains(line, logJSONStringField("source", source))
	s.Assert().Contains(line, logJSONIntField("files_per_shard", smartFixtureFilesShard))
}

// assertSmartShards checks the shards the plan produced. The suite's lowered
// inline byte budget may split a planned batch further, so the count is a
// lower bound; every shard must stay within the planned size.
func (s *E2ETestSuite) assertSmartShards(taskID string) {
	shards, err := s.dbClient.ListShards(context.Background(), taskID)
	s.Require().NoError(err)
	s.Assert().GreaterOrEqual(len(shards), smartFixtureShards, "a planned task must split into at least the planned shards")
	var total int64
	for _, shard := range shards {
		s.Assert().LessOrEqual(shard.TotalFiles, int64(smartFixtureFilesShard),
			"shard %s holds %d files, more than the plan", shard.ID, shard.TotalFiles)
		total += shard.TotalFiles
	}
	s.Assert().Equal(int64(smartFixtureFiles), total, "shards must cover every listed file")
	stored, err := s.serverClient.GetTask(context.Background(), taskID)
	s.Require().NoError(err)
	s.Assert().Zero(stored.FilesPerShard, "the plan must not be stored as a user files_per_shard")
}

// smartShardOutcomeRE matches one JSON log line carrying the smart-shard
// decision message. The helpers below embed JSON fragments and rely on zap's
// JSON encoder emitting the fields we pass, so the message must stay exact.
var smartShardOutcomeRE = regexp.MustCompile(`\{[^\n]*"msg":"smart_shard: sharding decision"[^\n]*\}`)

// logField renders the JSON fragment for a string field in the server's
// structured log line, e.g. logJSONStringField("outcome", "planned").
func logJSONStringField(key, value string) string {
	return fmt.Sprintf("%q:%q", key, value)
}

// logIntField renders the JSON fragment for an integer field.
func logJSONIntField(key string, value int) string {
	return fmt.Sprintf("%q:%d", key, value)
}

func (s *E2ETestSuite) smartShardOutcomes(taskID string) []string {
	logs, err := s.serverHandle.GetLogs()
	s.Require().NoError(err)
	var found []string
	for _, line := range smartShardOutcomeRE.FindAllString(string(logs), -1) {
		if strings.Contains(line, logJSONStringField("task_id", taskID)) {
			found = append(found, line)
		}
	}
	return found
}

// smartShardOutcome returns the task's single outcome line from the server log.
func (s *E2ETestSuite) smartShardOutcome(taskID string) string {
	found := s.smartShardOutcomes(taskID)
	s.Require().Len(found, 1, "want exactly one smart_shard outcome line for task %s, got %v", taskID, found)
	return found[0]
}
