package agent

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.uber.org/zap"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

// splitManifest materializes one input file, then splits it locally without
// an RC cat request or a Server data relay. Only complete shards are published.
func (e *Executor) splitManifest(ctx context.Context, action *agentv1.SplitManifest) (any, error) {
	fs := strings.TrimSpace(action.GetFs())
	manifestPath := strings.TrimSpace(action.GetManifestPath())
	uploadID := strings.TrimSpace(action.GetUploadId())
	if action.GetTaskId() == "" {
		return nil, fmt.Errorf("split manifest requires task_id")
	}
	if uploadID == "" && ((fs == "" && !filepath.IsAbs(manifestPath)) || manifestPath == "") {
		return nil, fmt.Errorf("split manifest requires fs and manifest_path, or an upload_id")
	}
	entriesPerShard := int(action.GetEntriesPerShard())
	if entriesPerShard <= 0 {
		entriesPerShard = 500000
	}
	const maxManifestShardBytes = 128 << 20
	version := action.GetManifestVersion()
	if version == "" {
		version = "v1"
	}
	outputDir, err := e.manifestTaskWorkDir(action.GetManifestDir(), action.GetTaskId(), version)
	if err != nil {
		return nil, err
	}
	metadata, err := json.MarshalIndent(map[string]any{
		"task_id":             action.GetTaskId(),
		"manifest_version":    version,
		"source_fs":           fs,
		"source_manifest":     manifestPath,
		"local_manifest_path": action.GetLocalManifestPath(),
		"list_type":           action.GetListType(),
		"worker_directory":    outputDir,
	}, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(outputDir, "metadata.json"), append(metadata, '\n'), 0o640); err != nil {
		return nil, fmt.Errorf("write manifest split metadata: %w", err)
	}
	inputPath := filepath.Join(outputDir, "selection.txt")
	fullManifest := inputPath
	if uploadID != "" {
		e.logCtx(ctx).Info("manifest split fetch start",
			zap.String("task_id", action.GetTaskId()),
			zap.String("upload_id", uploadID),
			zap.Uint64("bytes", action.GetUploadSize()),
			zap.String("destination", inputPath))
		if err := e.fetchUploadedManifest(ctx, action.GetTaskId(), uploadID, inputPath, action.GetUploadSize()); err != nil {
			return nil, err
		}
	} else {
		fullManifest = joinRemotePath(fs, manifestPath)
		e.logCtx(ctx).Info("manifest split materialize start",
			zap.String("task_id", action.GetTaskId()),
			zap.String("source", fullManifest),
			zap.String("local_hint", action.GetLocalManifestPath()),
			zap.String("destination", inputPath))
		if err := e.materializeManifestFile(ctx, fs, manifestPath, action.GetLocalManifestPath(), inputPath); err != nil {
			return nil, fmt.Errorf("materialize manifest %s: %w", fullManifest, err)
		}
	}
	result := &agentv1.ManifestSplitResult{ManifestVersion: version, EntriesPerShard: uint32(entriesPerShard)}
	// Planning reads the materialized list once, without writing shards or
	// emitting manifest_shard_written. Any failure keeps the requested split.
	if sourceFS := strings.TrimSpace(action.GetSourceFs()); sourceFS != "" &&
		action.GetTargetBytesPerShard() > 0 && action.GetMaxShards() > 0 {
		plan, reason := e.planManifestSplit(ctx, action, inputPath, sourceFS)
		// Report N and whatever sample stats were gathered even when the plan is
		// skipped, so the Server log does not show list_files=0 for a real list.
		result.TotalEntries = uint64(plan.totalEntries)
		result.SampledEntries = uint64(plan.stats.Entries)
		result.ReadableEntries = uint64(plan.stats.Readable)
		result.SampledBytes = uint64(plan.stats.Bytes)
		result.Cv = plan.stats.CV
		result.Dirs = uint64(plan.stats.Dirs)
		result.DirsKnown = plan.stats.DirsKnown
		if reason == "" {
			entriesPerShard = plan.entriesPerShard
			result.Planned = true
			result.EntriesPerShard = uint32(plan.entriesPerShard)
			e.logCtx(ctx).Info("manifest split smart plan",
				zap.String("task_id", action.GetTaskId()),
				zap.Int("entries_per_shard", plan.entriesPerShard),
				zap.Int("shards", plan.shardCount),
				zap.Int64("total_entries", plan.totalEntries),
				zap.Int64("sample_entries", plan.stats.Entries),
				zap.Int64("readable_entries", plan.stats.Readable),
				zap.Int64("sample_bytes", plan.stats.Bytes),
				zap.Float64("cv", plan.stats.CV))
		} else {
			result.PlanSkipReason = reason
			result.PlanSkipError = plan.skipError
			e.logCtx(ctx).Warn("manifest split smart plan skipped",
				zap.String("task_id", action.GetTaskId()),
				zap.String("reason", reason),
				zap.String("skip_error", plan.skipError),
				zap.Int("entries_per_shard", entriesPerShard))
		}
	}
	reader, err := os.Open(inputPath)
	if err != nil {
		return nil, fmt.Errorf("open staged manifest %s: %w", inputPath, err)
	}
	defer reader.Close()
	e.logCtx(ctx).Info("manifest split scan start", zap.String("task_id", action.GetTaskId()))
	// Same reader/limit as the planning pass, so a line accepted by one pass is
	// never rejected by the other.
	scanner := newManifestScanner(reader)
	hash := sha256.New()
	var shard strings.Builder
	var shardLines, totalLines, totalBytes uint64
	dirEntryIgnored := 0
	var skippedPaths strings.Builder
	sourceRoot := action.GetSourceRoot()
	shardIndex := 0
	lastLogTime := time.Now()
	batcher := newManifestShardBatcher(e, action.GetTaskId(), version)
	defer batcher.flush()
	flush := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if shardLines == 0 {
			return nil
		}
		shardIndex++
		name := fmt.Sprintf("part-%06d.txt", shardIndex)
		localPath := filepath.Join(outputDir, name)
		content := shard.String()
		if err := writeManifestArtifact(localPath, []byte(content)); err != nil {
			return fmt.Errorf("write manifest shard %s: %w", localPath, err)
		}
		manifestShard := &agentv1.ManifestShard{Path: localPath, Lines: shardLines, Bytes: uint64(len(content))}
		shardHash := sha256.Sum256([]byte(content))
		result.Shards = append(result.Shards, manifestShard)

		batcher.add(uint32(shardIndex), manifestShard, totalLines, totalBytes, fmt.Sprintf("%x", shardHash))

		e.logCtx(ctx).Debug("manifest split shard written",
			zap.String("task_id", action.GetTaskId()),
			zap.Int("index", shardIndex),
			zap.Uint64("lines", shardLines),
			zap.Uint64("total_lines", totalLines),
			zap.String("path", localPath))

		shard.Reset()
		shardLines = 0
		return nil
	}
	linesRead := 0
	for scanner.Scan() {
		linesRead++
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// Log progress every 30 seconds
		if time.Since(lastLogTime) >= 30*time.Second {
			e.logCtx(ctx).Debug("manifest split scan progress",
				zap.String("task_id", action.GetTaskId()),
				zap.Uint64("lines", totalLines),
				zap.Int("shards", shardIndex))
			lastLogTime = time.Now()
		}
		relativized, keep, outsideRoot := filterManifestLine(scanner.Text(), sourceRoot, action.GetListType())
		if outsideRoot {
			skippedPaths.WriteString(relativized)
			skippedPaths.WriteByte('\n')
			continue
		}
		if !keep {
			if action.GetListType() == "file_list" &&
				strings.HasSuffix(strings.TrimSpace(scanner.Text()), "/") {
				dirEntryIgnored++
			}
			continue
		}
		lineBytes := []byte(relativized)
		_, _ = hash.Write(lineBytes)
		_, _ = hash.Write([]byte{'\n'})
		shard.Write(lineBytes)
		shard.WriteByte('\n')
		shardLines++
		totalLines++
		totalBytes += uint64(len(lineBytes) + 1)
		if int(shardLines) >= entriesPerShard || shard.Len() >= maxManifestShardBytes {
			if err := flush(); err != nil {
				return nil, err
			}
		}
	}
	if err := manifestScanError(scanner.Err(), linesRead); err != nil {
		return nil, fmt.Errorf("read manifest %s: %w", fullManifest, err)
	}
	e.logCtx(ctx).Info("manifest split scan complete",
		zap.String("task_id", action.GetTaskId()),
		zap.Int("dir_entry_ignored", dirEntryIgnored))
	if err := flush(); err != nil {
		return nil, err
	}
	if totalLines == 0 {
		return nil, fmt.Errorf("manifest %s is empty", fullManifest)
	}
	if skippedPaths.Len() > 0 {
		skippedPathsFile := filepath.Join(outputDir, "skipped_paths.txt")
		if err := writeManifestArtifact(skippedPathsFile, []byte(skippedPaths.String())); err != nil {
			return nil, fmt.Errorf("write skipped paths file %s: %w", skippedPathsFile, err)
		}
		result.SkippedPathsFile = skippedPathsFile
		skippedCount := strings.Count(skippedPaths.String(), "\n")
		e.logCtx(ctx).Info("manifest split skipped paths written",
			zap.String("task_id", action.GetTaskId()),
			zap.Int("skipped_paths", skippedCount),
			zap.String("path", skippedPathsFile))
	}
	e.logCtx(ctx).Info("manifest split complete",
		zap.String("task_id", action.GetTaskId()),
		zap.Uint64("lines", totalLines),
		zap.Int("shards", shardIndex),
		zap.Uint64("bytes", totalBytes))
	result.TotalLines = totalLines
	result.TotalBytes = totalBytes
	result.ManifestChecksum = fmt.Sprintf("%x", hash.Sum(nil))
	marker := filepath.Join(outputDir, "_COMMITTED.json")
	markerBody, _ := json.Marshal(result)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := writeManifestArtifact(marker, markerBody); err != nil {
		return nil, fmt.Errorf("write manifest commit marker %s: %w", marker, err)
	}
	result.CommitMarker = marker
	return result, nil
}
