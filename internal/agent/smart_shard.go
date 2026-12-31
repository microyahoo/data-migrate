package agent

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"go.uber.org/zap"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/rclonemodel"
)

const defaultSmartShardSampleSize = 2048

// manifestSample is the first planning pass: N and a reservoir of relativized
// entries. It applies exactly the split's line filter, so N matches
// ManifestSplitResult.TotalLines.
type manifestSample struct {
	TotalEntries int64
	Items        []string
}

// filterManifestLine is the single filter used by the real split and by the
// planning pass; it is the Server's filter too (rclonemodel.FilterManifestLine).
// On keep, line is the relativized entry (dir_list gets its trailing slash); on
// outsideRoot it is the trimmed original for the skipped paths file.
func filterManifestLine(rawLine, sourceRoot, listType string) (line string, keep, outsideRoot bool) {
	return rclonemodel.FilterManifestLine(rawLine, sourceRoot, listType == "dir_list")
}

func scanManifestSample(ctx context.Context, path, sourceRoot, listType string, sampleSize int, seed int64) (manifestSample, error) {
	in, err := os.Open(path)
	if err != nil {
		return manifestSample{}, err
	}
	defer in.Close()
	if sampleSize <= 0 {
		sampleSize = defaultSmartShardSampleSize
	}
	reservoir := agentcontract.NewReservoir(sampleSize, seed)
	var total int64
	scanner := newManifestScanner(in)
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		if err := ctx.Err(); err != nil {
			return manifestSample{}, err
		}
		line, keep, _ := filterManifestLine(scanner.Text(), sourceRoot, listType)
		if !keep {
			continue
		}
		total++
		reservoir.Add(line)
	}
	if err := manifestScanError(scanner.Err(), lineNo); err != nil {
		return manifestSample{}, err
	}
	return manifestSample{TotalEntries: total, Items: reservoir.Items()}, nil
}

// sampledSizes is what one stat pass measured. Entries is the sample size, not
// the readable count: unreadable entries still take a shard slot.
type sampledSizes struct {
	Entries   int64
	Readable  int64
	Bytes     int64
	Dirs      int64
	DirsKnown bool
	CV        float64
}

// manifestPlan is the Agent-side result of the SplitManifest sampling pass.
type manifestPlan struct {
	entriesPerShard int
	shardCount      int
	totalEntries    int64
	stats           sampledSizes
	// skipError is the concrete failure behind failed_measure; the Server
	// includes it in its conclusion log.
	skipError string
}

// planManifestSplit samples the materialized list and stats the sample. It is
// deliberately failure-tolerant: a non-empty reason means the plan was skipped
// and the caller keeps the requested entries_per_shard. The reason uses the
// same outcome vocabulary as the other paths so the Server can log it.
func (e *Executor) planManifestSplit(ctx context.Context, action *agentv1.SplitManifest, inputPath, sourceFS string) (manifestPlan, string) {
	timeout := time.Duration(action.GetMeasureTimeoutMs()) * time.Millisecond
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	// Reading the materialized list is local disk I/O whose cost grows with the
	// manifest. Bound it by the command's build budget (24h), not by the
	// backend-stat timeout: a large manifest is exactly the case this feature
	// exists for.
	sample, err := scanManifestSample(ctx, inputPath, action.GetSourceRoot(), action.GetListType(),
		int(action.GetSampleSize()), action.GetSampleSeed())
	if err != nil {
		e.logCtx(ctx).Error("smart shard sample failed",
			zap.String("task_id", action.GetTaskId()),
			zap.String("input_path", inputPath),
			logging.Err(err))
		return manifestPlan{skipError: err.Error()}, "failed_measure"
	}
	plan := manifestPlan{
		totalEntries: sample.TotalEntries,
		stats:        sampledSizes{Entries: int64(len(sample.Items))},
	}
	minFiles := int64(action.GetMinFiles())
	if minFiles <= 0 {
		minFiles = 2
	}
	if sample.TotalEntries == 0 {
		return plan, "skipped_empty"
	}
	if sample.TotalEntries < minFiles {
		return plan, "skipped_below_files"
	}
	// Only the backend stat is bounded by the measurement timeout.
	statCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	stats, err := e.measureSmartShardSample(statCtx, action.GetTaskId(), sourceFS, sample.Items)
	if err != nil {
		e.logCtx(ctx).Error("smart shard stat failed",
			zap.String("task_id", action.GetTaskId()),
			zap.String("source_fs", sourceFS),
			logging.Err(err))
		plan.skipError = err.Error()
		return plan, "failed_measure"
	}
	plan.stats = stats
	if stats.Readable*2 < stats.Entries {
		e.logCtx(ctx).Warn("smart shard sample is below 50% readable; skipping the smart plan",
			zap.String("task_id", action.GetTaskId()),
			zap.Int64("readable", stats.Readable),
			zap.Int64("sample_entries", stats.Entries))
		plan.skipError = fmt.Sprintf("readable %d/%d is below 50%%", stats.Readable, stats.Entries)
		return plan, "failed_measure"
	}
	// total = bytes/entries × N, computed in integers so the 2^53 float
	// precision ceiling cannot round it before the clamp.
	total := agentcontract.EstimatedTotalBytes(stats.Bytes, stats.Entries, sample.TotalEntries)
	perShard, shardCount := agentcontract.PlanFilesPerShard(int(sample.TotalEntries), total,
		int64(action.GetTargetBytesPerShard()), int(action.GetMaxShards()))
	if perShard <= 0 || shardCount <= 1 {
		return plan, "skipped_single_shard"
	}
	plan.entriesPerShard = perShard
	plan.shardCount = shardCount
	return plan, ""
}

// measureSmartShardSample stats the given entries against sourceFS. A local
// root uses os.Lstat; any other root uses one lsf --files-from-raw.
func (e *Executor) measureSmartShardSample(ctx context.Context, taskID, sourceFS string, entries []string) (sampledSizes, error) {
	sizes := sampledSizes{Entries: int64(len(entries))}
	if len(entries) == 0 {
		return sizes, fmt.Errorf("measure source size requires sample entries")
	}
	root := strings.TrimSpace(sourceFS)
	if root == "" {
		return sizes, fmt.Errorf("measure source size requires a source root")
	}
	values := make([]int64, len(entries))
	if filepath.IsAbs(root) {
		sizes.DirsKnown = true
		for i, entry := range entries {
			if err := ctx.Err(); err != nil {
				return sizes, err
			}
			cleaned := strings.Trim(strings.TrimSpace(entry), "/")
			if cleaned == "" || strings.HasPrefix(cleaned, "#") {
				continue
			}
			info, err := os.Lstat(filepath.Join(root, filepath.FromSlash(cleaned)))
			if err != nil {
				continue
			}
			if info.IsDir() {
				sizes.Dirs++
				continue
			}
			if !info.Mode().IsRegular() {
				continue
			}
			sizes.Readable++
			sizes.Bytes += info.Size()
			values[i] = info.Size()
		}
	} else {
		observed, err := e.measureRemoteEntries(ctx, taskID, root, entries)
		if err != nil {
			return sizes, err
		}
		readable, bytes, remoteValues := tallyRemoteSample(entries, observed)
		sizes.Readable = readable
		sizes.Bytes = bytes
		values = remoteValues
	}
	if sizes.Readable == 0 {
		return sizes, fmt.Errorf("measure source size found no readable file")
	}
	sizes.CV = agentcontract.CoefficientOfVariation(values)
	return sizes, nil
}

// sizedPath is one lsf output line.
type sizedPath struct {
	path string
	size int64
}

// tallyRemoteSample keeps only lines that name one of the sampled entries.
// lsf may emit more lines than the sample (a directory entry that it recursed
// into, a duplicate line), and counting those would inflate both Readable and
// the mean beyond the sampled denominator. values has one slot per sample
// entry, so CV keeps the same all-entries denominator as the local path.
func tallyRemoteSample(entries []string, observed []sizedPath) (readable, bytes int64, values []int64) {
	wanted := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		wanted[normalizeSamplePath(entry)] = struct{}{}
	}
	values = make([]int64, len(entries))
	seen := make(map[string]struct{}, len(wanted))
	for _, item := range observed {
		key := normalizeSamplePath(item.path)
		if _, ok := wanted[key]; !ok {
			continue
		}
		if _, duplicate := seen[key]; duplicate {
			continue
		}
		seen[key] = struct{}{}
		if int(readable) < len(values) {
			values[readable] = item.size
		}
		readable++
		bytes += item.size
	}
	return readable, bytes, values
}

func normalizeSamplePath(path string) string {
	cleaned := strings.TrimPrefix(strings.TrimSpace(path), "./")
	return strings.TrimPrefix(cleaned, "/")
}

// measureRemoteEntries returns the path/size pairs lsf observed, in its output
// order. Missing entries simply do not appear; tallyRemoteSample pads the
// denominator.
func (e *Executor) measureRemoteEntries(ctx context.Context, taskID, fs string, entries []string) ([]sizedPath, error) {
	listPath, cleanup, err := e.writeSmartShardSelection(taskID, entries)
	if err != nil {
		return nil, err
	}
	defer cleanup()
	cmd, err := e.rcloneCommand(ctx, "lsf", directoryRemotePath(fs, ""), "--recursive", "--files-only", "--format", "ps",
		"--files-from-raw", listPath, "--no-traverse")
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	var observed []sizedPath
	scanner := newLargeScanner(stdout)
	for scanner.Scan() {
		if path, size, ok := parseSizeLine(scanner.Text()); ok {
			observed = append(observed, sizedPath{path: path, size: size})
		}
	}
	if err := scanner.Err(); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return nil, err
	}
	if err := cmd.Wait(); err != nil {
		return nil, fmt.Errorf("rclone lsf %s: %w: %s", fs, err, strings.TrimSpace(stderr.String()))
	}
	return observed, nil
}

func (e *Executor) writeSmartShardSelection(taskID string, entries []string) (string, func(), error) {
	if taskID == "" {
		taskID = "unknown"
	}
	workDir, err := e.syncManifestWorkDir(taskID, "size-probe")
	if err != nil {
		return "", nil, err
	}
	out, err := os.CreateTemp(workDir, "selection-*.txt")
	if err != nil {
		return "", nil, err
	}
	cleanup := func() {
		_ = os.Remove(out.Name())
		// Remove the probe directory too when this was its only file; a shared
		// directory with another live probe stays.
		_ = os.Remove(workDir)
	}
	for _, entry := range entries {
		if _, err := fmt.Fprintln(out, entry); err != nil {
			_ = out.Close()
			cleanup()
			return "", nil, err
		}
	}
	if err := out.Close(); err != nil {
		cleanup()
		return "", nil, err
	}
	return out.Name(), cleanup, nil
}

// parseSizeLine splits "path;size" on the last ';', so a path containing ';'
// still parses. A line without a valid size is not counted.
func parseSizeLine(raw string) (path string, size int64, ok bool) {
	idx := strings.LastIndexByte(raw, ';')
	if idx <= 0 {
		return raw, -1, false
	}
	parsed, err := strconv.ParseInt(strings.TrimSpace(raw[idx+1:]), 10, 64)
	if err != nil || parsed < 0 {
		return raw, -1, false
	}
	return raw[:idx], parsed, true
}
