package agent

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.uber.org/zap"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
)

const (
	maxListManifestShardBytes = 128 << 20
	maxListFilesFromBatch     = 500000
)

// buildListManifest turns a task selection into file-list shards directly.
// Unlike SplitManifest it never creates an intermediate, monolithic manifest:
// a shard is published as soon as its contents have been committed locally.
func (e *Executor) buildListManifest(ctx context.Context, action *agentv1.BuildListManifest) (*agentv1.ListManifestResult, error) {
	if action == nil {
		return nil, fmt.Errorf("list manifest request is required")
	}
	fs := strings.TrimSpace(action.GetFs())
	if fs == "" || strings.TrimSpace(action.GetTaskId()) == "" {
		return nil, fmt.Errorf("list manifest requires fs and task_id")
	}
	listType := action.GetListType()
	if listType != "all" && listType != "file_list" && listType != "dir_list" {
		return nil, fmt.Errorf("unsupported list manifest type %q", listType)
	}
	entriesPerShard := int(action.GetEntriesPerShard())
	if entriesPerShard <= 0 {
		entriesPerShard = 500000
	}
	version := action.GetManifestVersion()
	if version == "" {
		version = "v1"
	}
	workDir, err := e.manifestTaskWorkDir(action.GetManifestDir(), action.GetTaskId(), version)
	if err != nil {
		return nil, err
	}
	if err := writeListManifestMetadata(workDir, action, version); err != nil {
		return nil, err
	}
	publisher := newListManifestPublisher(ctx, e, action.GetTaskId(), workDir, version, entriesPerShard)
	started := time.Now()
	e.logCtx(ctx).Info("manifest list-first start",
		zap.String("task_id", action.GetTaskId()),
		zap.String("fs", fs),
		zap.String("list_type", listType),
		zap.String("list_mode", action.GetListMode()),
		zap.String("work_dir", workDir),
		zap.Int("entries_per_shard", entriesPerShard))

	if filepath.IsAbs(fs) {
		err = e.streamLocalListManifest(ctx, action, publisher)
	} else {
		err = e.streamRcloneListManifest(ctx, action, publisher)
	}
	if err != nil {
		return nil, err
	}
	if err := publisher.Close(); err != nil {
		return nil, err
	}
	if publisher.lines == 0 {
		return nil, errors.New(agentcontract.ListManifestEmptyMessage)
	}
	result := &agentv1.ListManifestResult{
		ManifestVersion:  version,
		ManifestChecksum: fmt.Sprintf("%x", publisher.hash.Sum(nil)),
		TotalLines:       publisher.lines,
		TotalBytes:       publisher.bytes,
		ShardCount:       uint32(publisher.shards),
	}
	for _, part := range publisher.parts {
		result.Shards = append(result.Shards, &agentv1.ManifestShard{Path: part.Path, Lines: part.Lines, Bytes: part.Bytes})
	}
	markerBody, err := publisher.commitMarker(result, action)
	if err != nil {
		return nil, err
	}
	localMarker := filepath.Join(workDir, "_COMMITTED.json")
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := writeManifestArtifact(localMarker, markerBody); err != nil {
		return nil, fmt.Errorf("write local list manifest commit marker: %w", err)
	}
	result.CommitMarker = localMarker
	e.logCtx(ctx).Info("manifest list-first complete",
		zap.String("task_id", action.GetTaskId()),
		zap.Uint64("lines", result.TotalLines),
		zap.Uint64("bytes", result.TotalBytes),
		zap.Uint32("shards", result.ShardCount),
		zap.Float64("elapsed_ms", float64(time.Since(started))/float64(time.Millisecond)),
		zap.String("marker", result.CommitMarker))
	return result, nil
}

type listManifestPublisher struct {
	e *Executor
	// ctx is the build's context; flush logs every shard through it.
	ctx             context.Context
	taskID          string
	workDir         string
	version         string
	entriesPerShard int
	shard           strings.Builder
	shardLines      uint64
	lines           uint64
	bytes           uint64
	shards          int
	hash            hash.Hash
	parts           []listManifestPart
	batch           *manifestShardBatcher
}

type listManifestPart struct {
	Index  int    `json:"index"`
	Path   string `json:"path"`
	Lines  uint64 `json:"lines"`
	Bytes  uint64 `json:"bytes"`
	SHA256 string `json:"sha256"`
}

func newListManifestPublisher(ctx context.Context, e *Executor, taskID, workDir, version string, entriesPerShard int) *listManifestPublisher {
	return &listManifestPublisher{
		e:               e,
		ctx:             ctx,
		taskID:          taskID,
		workDir:         workDir,
		version:         version,
		entriesPerShard: entriesPerShard,
		hash:            sha256.New(),
		batch:           newManifestShardBatcher(e, taskID, version),
	}
}

func (p *listManifestPublisher) Add(raw string) error {
	line := strings.Trim(strings.TrimSpace(raw), "/")
	if line == "" {
		return nil
	}
	if _, err := p.hash.Write([]byte(line)); err != nil {
		return err
	}
	if _, err := p.hash.Write([]byte{'\n'}); err != nil {
		return err
	}
	p.shard.WriteString(line)
	p.shard.WriteByte('\n')
	p.shardLines++
	p.lines++
	p.bytes += uint64(len(line) + 1)
	if int(p.shardLines) >= p.entriesPerShard || p.shard.Len() >= maxListManifestShardBytes {
		return p.flush()
	}
	return nil
}

func (p *listManifestPublisher) AddBuffer(buffer []byte) error {
	scanner := newLargeScanner(strings.NewReader(string(buffer)))
	for scanner.Scan() {
		if err := p.Add(scanner.Text()); err != nil {
			return err
		}
	}
	return scanner.Err()
}

func (p *listManifestPublisher) Close() error {
	err := p.flush()
	p.batch.flush()
	return err
}

func (p *listManifestPublisher) flush() error {
	if p.shardLines == 0 {
		return nil
	}
	p.shards++
	name := fmt.Sprintf("part-%06d.txt", p.shards)
	content := p.shard.String()
	localPath := filepath.Join(p.workDir, name)
	if err := writeManifestArtifact(localPath, []byte(content)); err != nil {
		return fmt.Errorf("write local list manifest shard %s: %w", localPath, err)
	}
	shardSum := sha256.Sum256([]byte(content))
	manifestShard := &agentv1.ManifestShard{Path: localPath, Lines: p.shardLines, Bytes: uint64(len(content))}
	p.parts = append(p.parts, listManifestPart{Index: p.shards, Path: localPath, Lines: p.shardLines, Bytes: uint64(len(content)), SHA256: fmt.Sprintf("%x", shardSum)})
	p.e.logCtx(p.ctx).Debug("manifest list-first shard committed",
		zap.String("task_id", p.taskID),
		zap.Int("index", p.shards),
		zap.Uint64("lines", p.shardLines),
		zap.Uint64("total_lines", p.lines),
		zap.String("sha256", fmt.Sprintf("%x", shardSum)),
		zap.String("path", manifestShard.Path))
	p.batch.add(uint32(p.shards), manifestShard, p.lines, p.bytes, fmt.Sprintf("%x", shardSum))
	p.shard.Reset()
	p.shardLines = 0
	return nil
}

func (p *listManifestPublisher) commitMarker(result *agentv1.ListManifestResult, action *agentv1.BuildListManifest) ([]byte, error) {
	return json.Marshal(struct {
		TaskID       string             `json:"task_id"`
		Version      string             `json:"version"`
		SourceFS     string             `json:"source_fs"`
		WorkDir      string             `json:"work_dir"`
		Lines        uint64             `json:"lines"`
		Bytes        uint64             `json:"bytes"`
		Shards       uint32             `json:"shards"`
		Checksum     string             `json:"checksum"`
		Parts        []listManifestPart `json:"parts"`
		CreatedAtUTC string             `json:"created_at_utc"`
	}{p.taskID, p.version, action.GetFs(), p.workDir, result.GetTotalLines(), result.GetTotalBytes(), result.GetShardCount(), result.GetManifestChecksum(), p.parts, time.Now().UTC().Format(time.RFC3339Nano)})
}

func writeListManifestMetadata(workDir string, action *agentv1.BuildListManifest, version string) error {
	body, err := json.MarshalIndent(struct {
		TaskID   string `json:"task_id"`
		Version  string `json:"version"`
		SourceFS string `json:"source_fs"`
		ListType string `json:"list_type"`
		WorkDir  string `json:"work_dir"`
	}{action.GetTaskId(), version, action.GetFs(), action.GetListType(), workDir}, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(workDir, "metadata.json"), append(body, '\n'), 0o640)
}

func (e *Executor) streamLocalListManifest(ctx context.Context, action *agentv1.BuildListManifest, publisher *listManifestPublisher) error {
	root := filepath.Clean(action.GetFs())
	selection, err := e.listManifestSelection(ctx, action)
	if err != nil {
		return err
	}
	switch action.GetListType() {
	case "file_list":
		in, err := os.Open(selection)
		if err != nil {
			return err
		}
		defer in.Close()
		scanner := newLargeScanner(in)
		for scanner.Scan() {
			if err := ctx.Err(); err != nil {
				return err
			}
			entry, ok, err := normalizedSelectionEntry(scanner.Text(), false)
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
			info, err := os.Lstat(filepath.Join(root, filepath.FromSlash(entry)))
			if os.IsNotExist(err) {
				// Stale file-list entries are omitted; permission and I/O failures
				// must not silently turn a failed listing into a successful copy.
				continue
			}
			if err != nil {
				return fmt.Errorf("stat selected source file %q: %w", entry, err)
			}
			if !info.Mode().IsRegular() {
				return fmt.Errorf("file_list entry is not a regular file: %s", entry)
			}
			if err := publisher.Add(entry); err != nil {
				return err
			}
		}
		return scanner.Err()
	case "dir_list", "all":
		if action.GetListType() == "all" {
			selection = filepath.Join(filepath.Dir(selection), "all-files.selection.txt")
			if err := os.WriteFile(selection, []byte(".\n"), 0o640); err != nil {
				return err
			}
		}
		_, err := walkSelectedDirectoriesToSink(ctx, root, selection, int(action.GetListConcurrency()), publisher.AddBuffer)
		return err
	default:
		return fmt.Errorf("unsupported local list type %q", action.GetListType())
	}
}

func (e *Executor) streamRcloneListManifest(ctx context.Context, action *agentv1.BuildListManifest, publisher *listManifestPublisher) error {
	selection, err := e.listManifestSelection(ctx, action)
	if err != nil {
		return err
	}
	switch action.GetListType() {
	case "all":
		return e.rcloneLSFToPublisher(ctx, action.GetFs(), "", "", publisher)
	case "dir_list":
		in, err := os.Open(selection)
		if err != nil {
			return err
		}
		defer in.Close()
		scanner := newLargeScanner(in)
		for scanner.Scan() {
			dir, ok, err := normalizedSelectionEntry(scanner.Text(), true)
			if err != nil {
				return err
			}
			if ok {
				if err := e.rcloneLSFToPublisher(ctx, action.GetFs(), dir, "", publisher); err != nil {
					return err
				}
			}
		}
		return scanner.Err()
	case "file_list":
		return e.streamRcloneSelectedFiles(ctx, action.GetFs(), selection, publisher)
	default:
		return fmt.Errorf("unsupported rclone list type %q", action.GetListType())
	}
}

func (e *Executor) listManifestSelection(ctx context.Context, action *agentv1.BuildListManifest) (string, error) {
	workDir, err := e.manifestTaskWorkDir(action.GetManifestDir(), action.GetTaskId(), action.GetManifestVersion())
	if err != nil {
		return "", err
	}
	selection := filepath.Join(workDir, "selection.txt")
	if action.GetListType() == "all" {
		return selection, nil
	}
	if len(action.GetSelectionPaths()) > 0 {
		out, err := os.OpenFile(selection, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o640)
		if err != nil {
			return "", err
		}
		for _, item := range action.GetSelectionPaths() {
			if _, err := fmt.Fprintln(out, item); err != nil {
				out.Close()
				return "", err
			}
		}
		if err := out.Close(); err != nil {
			return "", err
		}
		return selection, nil
	}
	if strings.Trim(strings.TrimSpace(action.GetSelectionPath()), "/") == "" ||
		(strings.TrimSpace(action.GetSelectionFs()) == "" && !filepath.IsAbs(action.GetSelectionPath())) {
		return "", fmt.Errorf("%s list manifest requires a selection manifest", action.GetListType())
	}
	// Same-region selections arrive as absolute local paths; other regions
	// retain their network source and are staged through RC copyfile.
	if err := e.materializeManifestFile(ctx, action.GetSelectionFs(), action.GetSelectionPath(), action.GetLocalSelectionPath(), selection); err != nil {
		return "", fmt.Errorf("materialize list selection: %w", err)
	}
	return selection, nil
}

func (e *Executor) streamRcloneSelectedFiles(ctx context.Context, fs, selection string, publisher *listManifestPublisher) error {
	in, err := os.Open(selection)
	if err != nil {
		return err
	}
	defer in.Close()
	workDir := filepath.Dir(selection)
	batch := make([]string, 0, maxListFilesFromBatch)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		batchFile, err := os.CreateTemp(workDir, "files-from-*.txt")
		if err != nil {
			return err
		}
		for _, item := range batch {
			if _, err := fmt.Fprintln(batchFile, item); err != nil {
				batchFile.Close()
				return err
			}
		}
		if err := batchFile.Close(); err != nil {
			return err
		}
		err = e.rcloneLSFToPublisher(ctx, fs, "", batchFile.Name(), publisher)
		_ = os.Remove(batchFile.Name())
		batch = batch[:0]
		return err
	}
	scanner := newLargeScanner(in)
	for scanner.Scan() {
		entry, ok, err := normalizedSelectionEntry(scanner.Text(), false)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		batch = append(batch, entry)
		if len(batch) >= maxListFilesFromBatch {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	return flush()
}

func (e *Executor) rcloneLSFToPublisher(ctx context.Context, fs, dir, filesFrom string, publisher *listManifestPublisher) error {
	target := directoryRemotePath(fs, dir)
	args := []string{"lsf", target, "--recursive", "--files-only", "--format", "p"}
	if filesFrom != "" {
		args = append(args, "--files-from-raw", filesFrom)
	}
	cmd, err := e.rcloneCommand(ctx, args...)
	if err != nil {
		return err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return err
	}
	scanner := newLargeScanner(stdout)
	for scanner.Scan() {
		entry := strings.Trim(scanner.Text(), "/")
		if entry == "" {
			continue
		}
		if dir != "" {
			entry = joinRelative(dir, entry)
		}
		if err := publisher.Add(entry); err != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			return err
		}
	}
	if err := scanner.Err(); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return err
	}
	if err := cmd.Wait(); err != nil {
		return fmt.Errorf("rclone lsf %s: %w: %s", target, err, strings.TrimSpace(stderr.String()))
	}
	return nil
}
