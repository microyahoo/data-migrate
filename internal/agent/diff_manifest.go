package agent

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agent/rcloneclient"
	"github.com/microyahoo/dataflux/internal/agentcontract"
)

const diffManifestScannerMaxToken = 16 << 20

type diffInventoryRequest struct {
	fs           string
	manifestFS   string
	manifestPath string
	listType     string
	jobID        string
}

// buildDiffInventoryContext runs independently on each data-side Worker. It only
// writes a raw inventory; a separately selected Worker sorts and compares it.
func (e *Executor) buildDiffInventoryContext(ctx context.Context, action *agentv1.BuildDiffInventory) (*agentv1.DiffInventoryResult, error) {
	if action == nil {
		return nil, fmt.Errorf("diff inventory request is required")
	}
	req := diffInventoryRequest{fs: action.GetFs(), manifestFS: action.GetManifestFs(), manifestPath: action.GetManifestPath(), listType: action.GetListType(), jobID: action.GetJobId()}
	workDir, err := e.diffWorkDir(action.GetManifestDir(), req.jobID, diffInventorySide(action))
	if err != nil {
		return nil, err
	}
	if action.GetPhase() == agentcontract.DiffInventoryPhasePrepare {
		probe := filepath.Join(workDir, "transport-probe.txt")
		if err := os.WriteFile(probe, []byte(req.jobID+"\n"), 0o640); err != nil {
			return nil, fmt.Errorf("prepare worker_dir probe: %w", err)
		}
		e.logCtx(ctx).Info("diff manifest worker_dir probe prepared",
			zap.String("job_id", req.jobID),
			zap.String("probe", probe),
			zap.String("work_dir", workDir))
		return &agentv1.DiffInventoryResult{LocalPath: probe}, nil
	}
	if action.GetPhase() == agentcontract.DiffInventoryPhaseMaterialize {
		return e.materializeSelectionPhase(ctx, action, workDir)
	}
	if req.listType != "file_list" && req.listType != "dir_list" && req.listType != "all_files" {
		return nil, fmt.Errorf("unsupported diff list_type %q", req.listType)
	}
	selection := filepath.Join(workDir, "selection.txt")
	if err := writeDiffInventoryMetadata(workDir, action); err != nil {
		return nil, err
	}
	e.logCtx(ctx).Info("diff manifest inventory start",
		zap.String("job_id", req.jobID),
		zap.String("side", diffInventorySide(action)),
		zap.String("fs", req.fs),
		zap.String("list_type", req.listType),
		zap.String("list_mode", action.GetListMode()),
		zap.Uint32("concurrency", action.GetListConcurrency()),
		zap.String("work_dir", workDir))
	if req.listType != "all_files" {
		if len(action.GetSelectionPaths()) > 0 {
			err = os.WriteFile(selection, []byte(strings.Join(action.GetSelectionPaths(), "\n")+"\n"), 0o640)
		} else {
			err = e.materializeManifestFile(ctx, req.manifestFS, req.manifestPath, action.GetLocalManifestPath(), selection)
		}
		if err != nil {
			return nil, fmt.Errorf("materialize selection manifest: %w", err)
		}
	}
	inventory := filepath.Join(workDir, "inventory.raw.txt")
	var lines uint64
	var missingLines uint64
	switch action.GetListMode() {
	case "", "native_local":
		if !filepath.IsAbs(req.fs) {
			return nil, fmt.Errorf("native_local listing requires an absolute local filesystem path")
		}
		switch req.listType {
		case "dir_list":
			lines, err = writeLocalDirectoryInventory(ctx, req.fs, selection, inventory, int(action.GetListConcurrency()))
		case "file_list":
			lines, missingLines, err = writeLocalSelectedFiles(ctx, req.fs, selection, inventory, diffInventorySide(action) == "source")
		case "all_files":
			lines, err = writeLocalAllFilesInventory(ctx, req.fs, inventory, int(action.GetListConcurrency()))
			if os.IsNotExist(err) && diffInventorySide(action) == "destination" {
				err = os.WriteFile(inventory, nil, 0o640)
			}
		}
	case "rclone_lsf":
		switch req.listType {
		case "dir_list":
			lines, err = e.writeRcloneDirectoryInventory(ctx, req.fs, selection, inventory)
		case "file_list":
			lines, missingLines, err = e.writeRemoteSelectedFiles(ctx, req.fs, selection, inventory, diffInventorySide(action) == "source")
		case "all_files":
			lines, err = e.rcloneLSFToFile(ctx, req.fs, "", inventory)
		}
	default:
		return nil, fmt.Errorf("unsupported diff inventory list mode %q", action.GetListMode())
	}
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(inventory)
	if err != nil {
		return nil, fmt.Errorf("stat raw inventory: %w", err)
	}
	e.logCtx(ctx).Info("diff manifest raw inventory complete",
		zap.String("job_id", req.jobID),
		zap.String("side", diffInventorySide(action)),
		zap.Uint64("lines", lines),
		zap.Int64("bytes", info.Size()),
		zap.String("local", inventory))
	// Do not remove temporary files until Agent-owned retention is enabled.
	e.logCtx(ctx).Info("diff manifest retaining temporary files",
		zap.String("job_id", req.jobID),
		zap.String("work_dir", workDir))
	result := &agentv1.DiffInventoryResult{LocalPath: inventory, Lines: lines, RawBytes: uint64(info.Size())}
	if req.listType == "file_list" && diffInventorySide(action) == "source" {
		result.MissingPath = filepath.Join(workDir, "source-missing.txt")
		result.MissingLines = missingLines
	}
	return result, nil
}

func writeDiffInventoryMetadata(workDir string, action *agentv1.BuildDiffInventory) error {
	body, err := json.MarshalIndent(map[string]any{
		"job_id":           action.GetJobId(),
		"side":             diffInventorySide(action),
		"source_fs":        action.GetFs(),
		"list_type":        action.GetListType(),
		"list_mode":        action.GetListMode(),
		"selection_fs":     action.GetManifestFs(),
		"selection_path":   action.GetManifestPath(),
		"list_concurrency": action.GetListConcurrency(),
		"worker_directory": workDir,
	}, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(workDir, "metadata.json"), append(body, '\n'), 0o640); err != nil {
		return fmt.Errorf("write diff inventory metadata: %w", err)
	}
	return nil
}

func diffInventorySide(action *agentv1.BuildDiffInventory) string {
	stagingPath := strings.TrimPrefix(filepath.ToSlash(filepath.Clean(action.GetStagingPath())), "./")
	if stagingPath == "raw/source.txt" || strings.HasSuffix(stagingPath, "/raw/source.txt") {
		return "source"
	}
	if stagingPath == "raw/destination.txt" || strings.HasSuffix(stagingPath, "/raw/destination.txt") {
		return "destination"
	}
	return "inventory"
}

// buildDiffManifestContext runs on the processor Worker after both Workers have
// written raw inventories below worker_dir. Cross-region inputs use explicit
// network specs; an identical absolute path in another region is not evidence
// of shared storage.
func (e *Executor) buildDiffManifestContext(ctx context.Context, action *agentv1.BuildDiffManifest) (*agentv1.DiffManifestResult, error) {
	if action == nil {
		return nil, fmt.Errorf("diff manifest request is required")
	}
	workDir, err := e.diffWorkDir(action.GetManifestDir(), action.GetJobId(), "processor")
	if err != nil {
		return nil, err
	}
	if err := writeDiffProcessorMetadata(workDir, action); err != nil {
		return nil, err
	}
	phase := action.GetPhase()
	if phase == "" {
		phase = agentcontract.DiffManifestPhaseSortAndCompare
	}
	e.logCtx(ctx).Info("diff manifest processor start",
		zap.String("job_id", action.GetJobId()),
		zap.String("phase", phase),
		zap.String("work_dir", workDir))
	if phase == agentcontract.DiffManifestPhaseStage || phase == agentcontract.DiffManifestPhaseStageProbe {
		suffix := ".raw.txt"
		if phase == agentcontract.DiffManifestPhaseStageProbe {
			suffix = ".probe.txt"
		}
		source := filepath.Join(workDir, "source"+suffix)
		destination := filepath.Join(workDir, "destination"+suffix)
		if err := e.materializeManifestFile(ctx, action.GetManifestFs(), action.GetManifestPath(), action.GetLocalSourcePath(), source); err != nil {
			return nil, fmt.Errorf("stage source inventory: %w", err)
		}
		if err := e.materializeManifestFile(ctx, action.GetTargetInventoryFs(), action.GetTargetInventoryPath(), action.GetLocalTargetPath(), destination); err != nil {
			return nil, fmt.Errorf("stage destination inventory: %w", err)
		}
		return &agentv1.DiffManifestResult{SourceRawPath: source, DestinationRawPath: destination}, nil
	}
	if phase == agentcontract.DiffManifestPhaseExportAttrs {
		return e.exportAttrsPhase(ctx, action, workDir)
	}
	if phase == agentcontract.DiffManifestPhaseSortExport {
		return e.sortAndExportManifest(ctx, action, workDir)
	}
	if phase == agentcontract.DiffManifestPhaseCompare {
		return e.compareDiffManifest(ctx, action, workDir)
	}
	if phase != agentcontract.DiffManifestPhaseSort && phase != agentcontract.DiffManifestPhaseSortAndCompare {
		return nil, fmt.Errorf("unsupported diff manifest processor phase %q", phase)
	}
	sourceRaw := filepath.Join(workDir, "source.raw.txt")
	if action.GetManifestFs() == "" && filepath.IsAbs(action.GetManifestPath()) {
		linkType, err := linkProcessorRawFile(action.GetManifestPath(), sourceRaw)
		if err != nil {
			return nil, fmt.Errorf("link source raw inventory into processor directory: %w", err)
		}
		e.logCtx(ctx).Info("diff manifest processor source raw linked",
			zap.String("job_id", action.GetJobId()),
			zap.String("side", "source"),
			zap.String("link", linkType),
			zap.String("path", sourceRaw),
			zap.String("target", action.GetManifestPath()))
	} else if err := e.copyInventoryFile(ctx, action.GetManifestFs(), action.GetManifestPath(), sourceRaw); err != nil {
		return nil, fmt.Errorf("download source raw inventory: %w", err)
	}
	targetRaw := filepath.Join(workDir, "destination.raw.txt")
	if action.GetTargetInventoryFs() == "" && filepath.IsAbs(action.GetTargetInventoryPath()) {
		linkType, err := linkProcessorRawFile(action.GetTargetInventoryPath(), targetRaw)
		if err != nil {
			return nil, fmt.Errorf("link destination raw inventory into processor directory: %w", err)
		}
		e.logCtx(ctx).Info("diff manifest processor destination raw linked",
			zap.String("job_id", action.GetJobId()),
			zap.String("side", "destination"),
			zap.String("link", linkType),
			zap.String("path", targetRaw),
			zap.String("target", action.GetTargetInventoryPath()))
	} else if err := e.copyInventoryFile(ctx, action.GetTargetInventoryFs(), action.GetTargetInventoryPath(), targetRaw); err != nil {
		return nil, fmt.Errorf("download destination raw inventory: %w", err)
	}
	sourceSorted := filepath.Join(workDir, "source.sorted.txt")
	destinationSorted := filepath.Join(workDir, "destination.sorted.txt")
	e.logCtx(ctx).Debug("diff manifest processor sorting",
		zap.String("job_id", action.GetJobId()),
		zap.String("source", sourceRaw),
		zap.String("destination", targetRaw),
		zap.Uint32("parallel", action.GetSortParallel()),
		zap.String("memory", action.GetSortMemory()))
	if err := sortUniqueWithOptions(ctx, sourceRaw, sourceSorted, int(action.GetSortParallel()), action.GetSortMemory()); err != nil {
		return nil, fmt.Errorf("sort source inventory: %w", err)
	}
	if err := sortUniqueWithOptions(ctx, targetRaw, destinationSorted, int(action.GetSortParallel()), action.GetSortMemory()); err != nil {
		return nil, fmt.Errorf("sort destination inventory: %w", err)
	}
	e.logCtx(ctx).Info("diff manifest processor sorting complete",
		zap.String("job_id", action.GetJobId()),
		zap.String("source_raw", sourceRaw),
		zap.String("destination_raw", targetRaw),
		zap.String("source_sorted", sourceSorted),
		zap.String("destination_sorted", destinationSorted))
	if phase == agentcontract.DiffManifestPhaseSort {
		return &agentv1.DiffManifestResult{SourceSortedPath: sourceSorted, DestinationSortedPath: destinationSorted}, nil
	}
	// Clone the message without copying its internal protobuf state and mutex.
	compare := proto.Clone(action).(*agentv1.BuildDiffManifest)
	compare.ManifestFs, compare.ManifestPath = "", sourceSorted
	compare.TargetInventoryFs, compare.TargetInventoryPath = "", destinationSorted
	return e.compareDiffManifest(ctx, compare, workDir)
}

// sortAndExportManifest turns one inventory into a sorted, unique file list.
//
// RESERVED FOR THE DIFF MANIFEST -- do not delete as dead code.
//
// Nothing dispatches this phase today: a single-sided export uses export_attrs
// instead (which does not sort, see its Ordering type), so the only caller is
// the integration test. That is deliberate. plan §4.10.7 keeps sort_export ON
// for the diff manifest, where the two lists must be sorted and unique before
// comm can merge them, and where sorting happens BEFORE stat so the sort input
// stays bare paths (plan §4.10.2).
//
// It intentionally shares the same worker directory and sort settings as the
// two-sided diff path so export and diff have identical path ordering.
func (e *Executor) sortAndExportManifest(ctx context.Context, action *agentv1.BuildDiffManifest, workDir string) (*agentv1.DiffManifestResult, error) {
	sourceRaw := strings.TrimSpace(action.GetManifestPath())
	if !filepath.IsAbs(sourceRaw) {
		return nil, fmt.Errorf("export phase requires an absolute source inventory path")
	}
	sourceSorted := filepath.Join(workDir, "source.sorted.txt")
	e.logCtx(ctx).Info("diff manifest export start",
		zap.String("job_id", action.GetJobId()),
		zap.String("source", sourceRaw),
		zap.Uint32("parallel", action.GetSortParallel()),
		zap.String("memory", action.GetSortMemory()))
	if err := sortUniqueWithOptions(ctx, sourceRaw, sourceSorted, int(action.GetSortParallel()), action.GetSortMemory()); err != nil {
		return nil, fmt.Errorf("sort source inventory for export: %w", err)
	}
	outputPath := strings.TrimSpace(action.GetOutputPath())
	lines, err := countLines(sourceSorted)
	if err != nil {
		return nil, fmt.Errorf("count exported manifest lines: %w", err)
	}
	if outputPath == "" {
		// Same derivation the attrs phase uses, so a diff manifest can run this
		// phase for either side without the two runs writing one file.
		outputPath = attrArtifactNamesFor(workDir, defaultAttrArtifactPrefix).Paths
	}
	if outputPath != sourceSorted {
		if err := publishManifestFile(sourceSorted, outputPath, lines); err != nil {
			return nil, fmt.Errorf("write exported manifest: %w", err)
		}
	}
	e.logCtx(ctx).Info("diff manifest export complete",
		zap.String("job_id", action.GetJobId()),
		zap.Uint64("lines", lines),
		zap.String("local", sourceSorted),
		zap.String("output", outputPath))
	// Do not remove temporary files until Agent-owned retention is enabled.
	e.logCtx(ctx).Info("diff manifest retaining temporary files",
		zap.String("job_id", action.GetJobId()),
		zap.String("work_dir", workDir))
	return &agentv1.DiffManifestResult{LocalPath: sourceSorted, OutputPath: outputPath, DifferenceLines: lines}, nil
}

func (e *Executor) compareDiffManifest(ctx context.Context, action *agentv1.BuildDiffManifest, workDir string) (*agentv1.DiffManifestResult, error) {
	sourceSorted, destinationSorted := strings.TrimSpace(action.GetManifestPath()), strings.TrimSpace(action.GetTargetInventoryPath())
	if !filepath.IsAbs(sourceSorted) || !filepath.IsAbs(destinationSorted) {
		return nil, fmt.Errorf("compare phase requires absolute sorted inventory paths")
	}
	e.logCtx(ctx).Info("diff manifest processor compare start",
		zap.String("job_id", action.GetJobId()),
		zap.String("source_sorted", sourceSorted),
		zap.String("destination_sorted", destinationSorted))
	output := filepath.Join(workDir, "diff-files.txt")
	comparison, err := subtractSortedFiles(ctx, sourceSorted, destinationSorted, output)
	if err != nil {
		return nil, fmt.Errorf("compute source minus destination: %w", err)
	}
	outputPath := strings.TrimSpace(action.GetOutputPath())
	if outputPath == "" {
		outputPath = filepath.Join(workDir, "source-minus-destination.txt")
	}
	if outputPath != output {
		if err := publishManifestFile(output, outputPath, comparison); err != nil {
			return nil, fmt.Errorf("write diff manifest: %w", err)
		}
	}
	e.logCtx(ctx).Info("diff manifest processor comparison complete",
		zap.String("job_id", action.GetJobId()),
		zap.Uint64("difference", comparison),
		zap.String("local", output),
		zap.String("output", outputPath))
	// Do not remove temporary files until Agent-owned retention is enabled.
	e.logCtx(ctx).Info("diff manifest retaining temporary files",
		zap.String("job_id", action.GetJobId()),
		zap.String("work_dir", workDir))
	return &agentv1.DiffManifestResult{LocalPath: output, OutputPath: outputPath, DifferenceLines: comparison}, nil
}

// linkProcessorRawFile keeps all processor inputs visible in the processor
// directory without copying a multi-gigabyte raw inventory through staging.
// A hard link is preferred so the input remains available if its source entry
// is later removed; a symbolic link is used when the worker directories span
// filesystems. Existing artifacts are preserved for diagnosis.
func linkProcessorRawFile(source, link string) (string, error) {
	if !filepath.IsAbs(source) {
		return "", fmt.Errorf("source raw inventory must be an absolute path")
	}
	info, err := os.Stat(source)
	if err != nil {
		return "", fmt.Errorf("stat processor-local inventory %s: %w; cross-region inventories must be staged through a network remote", source, err)
	}
	if info.IsDir() {
		return "", fmt.Errorf("source raw inventory is a directory: %s", source)
	}
	if _, err := os.Lstat(link); err == nil {
		linkedInfo, statErr := os.Stat(link)
		if statErr == nil && os.SameFile(info, linkedInfo) {
			return "existing", nil
		}
		return "", fmt.Errorf("processor raw inventory already exists: %s", link)
	} else if !os.IsNotExist(err) {
		return "", fmt.Errorf("inspect processor raw inventory link: %w", err)
	}
	if err := os.Link(source, link); err == nil {
		return "hard", nil
	}
	if err := os.Symlink(source, link); err != nil {
		return "", fmt.Errorf("create symbolic link after hard-link failure: %w", err)
	}
	return "symbolic", nil
}

func writeDiffProcessorMetadata(workDir string, action *agentv1.BuildDiffManifest) error {
	body, err := json.MarshalIndent(map[string]any{
		"job_id":                     action.GetJobId(),
		"phase":                      action.GetPhase(),
		"source_inventory_path":      action.GetManifestPath(),
		"destination_inventory_path": action.GetTargetInventoryPath(),
		"worker_directory":           workDir,
	}, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(workDir, "metadata.json"), append(body, '\n'), 0o640); err != nil {
		return fmt.Errorf("write diff processor metadata: %w", err)
	}
	return nil
}

func (e *Executor) diffWorkDir(root, jobID, side string) (string, error) {
	return e.insightTaskWorkDir(root, jobID, side)
}

func (e *Executor) writeLocalFileInventory(root, selection, output string, requireEveryFile bool) (uint64, error) {
	lines, _, err := writeLocalSelectedFiles(context.Background(), root, selection, output, requireEveryFile)
	return lines, err
}

func writeLocalSelectedFiles(ctx context.Context, root, selection, output string, source bool) (lines, missingLines uint64, resultErr error) {
	in, err := os.Open(selection)
	if err != nil {
		return 0, 0, err
	}
	defer in.Close()
	out, err := os.OpenFile(output, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o640)
	if err != nil {
		return 0, 0, err
	}
	defer out.Close()
	var missing *os.File
	if source {
		missing, err = os.OpenFile(filepath.Join(filepath.Dir(output), "source-missing.txt"), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o640)
		if err != nil {
			return 0, 0, err
		}
		defer missing.Close()
	}
	writer := bufio.NewWriterSize(out, diffWalkWriterBuffer)
	defer func() {
		if err := writer.Flush(); resultErr == nil {
			resultErr = err
		}
	}()
	var lineNumber uint64
	scanner := newLargeScanner(in)
	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		lineNumber++
		entry, ok, err := normalizedSelectionEntry(scanner.Text(), false)
		if err != nil {
			return 0, 0, err
		}
		if !ok {
			continue
		}
		info, statErr := os.Lstat(filepath.Join(root, filepath.FromSlash(entry)))
		if statErr != nil {
			if !os.IsNotExist(statErr) {
				return 0, 0, fmt.Errorf("stat selected file %q: %w", entry, statErr)
			}
			if missing != nil {
				if _, err := fmt.Fprintln(missing, entry); err != nil {
					return 0, 0, err
				}
				missingLines++
			}
			continue
		}
		if !info.Mode().IsRegular() {
			if source {
				return 0, 0, invalidFileListEntry(lineNumber, entry, localFileKind(info.Mode()))
			}
			continue
		}
		{
			if _, err := fmt.Fprintln(writer, entry); err != nil {
				return 0, 0, err
			}
			lines++
		}
	}
	if err := scanner.Err(); err != nil {
		return 0, 0, err
	}
	return lines, missingLines, nil
}

func invalidFileListEntry(lineNumber uint64, entry, kind string) error {
	return fmt.Errorf("specified file list line %d %q is %s; every source entry must be a regular file", lineNumber, entry, kind)
}

func localFileKind(mode os.FileMode) string {
	if mode.IsDir() {
		return "a directory"
	}
	if mode&os.ModeSymlink != 0 {
		return "a symbolic link"
	}
	return "not a regular file"
}

// writeRcloneDirectoryInventory deliberately writes all listed paths to one
// raw file. The native-local path uses the concurrent walker in its own file.
func (e *Executor) writeRcloneDirectoryInventory(ctx context.Context, fs, selection, output string) (uint64, error) {
	in, err := os.Open(selection)
	if err != nil {
		return 0, err
	}
	defer in.Close()
	out, err := os.OpenFile(output, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o640)
	if err != nil {
		return 0, err
	}
	defer out.Close()
	var lines uint64
	scanner := newLargeScanner(in)
	for scanner.Scan() {
		dir, ok, err := normalizedSelectionEntry(scanner.Text(), true)
		if err != nil {
			return 0, err
		}
		if !ok {
			continue
		}
		count, err := e.rcloneLSFDirectoryToWriter(ctx, fs, dir, out)
		if err != nil {
			return 0, err
		}
		lines += count
	}
	if err := scanner.Err(); err != nil {
		return 0, err
	}
	return lines, nil
}

func (e *Executor) rcloneLSFDirectoryToWriter(ctx context.Context, fs, dir string, output io.Writer) (uint64, error) {
	target := directoryRemotePath(fs, dir)
	cmd, err := e.rcloneCommand(ctx, "lsf", target, "--recursive", "--files-only", "--format", "p")
	if err != nil {
		return 0, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return 0, err
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return 0, err
	}
	var lines uint64
	scanner := newLargeScanner(stdout)
	for scanner.Scan() {
		path := strings.Trim(scanner.Text(), "/")
		if path == "" {
			continue
		}
		if _, err := fmt.Fprintln(output, joinRelative(dir, path)); err != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			return 0, err
		}
		lines++
	}
	if err := scanner.Err(); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return 0, err
	}
	if err := cmd.Wait(); err != nil {
		return 0, fmt.Errorf("rclone lsf %s: %w: %s", target, err, strings.TrimSpace(stderr.String()))
	}
	return lines, nil
}

func (e *Executor) rcloneLSFToFile(ctx context.Context, fs, filesFrom, output string) (uint64, error) {
	args := []string{"lsf", directoryRemotePath(fs, ""), "--recursive", "--files-only", "--format", "p"}
	if filesFrom != "" {
		args = append(args, "--files-from-raw", filesFrom)
	}
	file, err := os.OpenFile(output, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o640)
	if err != nil {
		return 0, err
	}
	defer file.Close()
	cmd, err := e.rcloneCommand(ctx, args...)
	if err != nil {
		return 0, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return 0, err
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return 0, err
	}
	writer := bufio.NewWriterSize(file, diffWalkWriterBuffer)
	var lines uint64
	scanner := newLargeScanner(stdout)
	for scanner.Scan() {
		entry := strings.TrimSpace(scanner.Text())
		if entry == "" {
			continue
		}
		if _, err := fmt.Fprintln(writer, entry); err != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			return 0, err
		}
		lines++
	}
	if err := scanner.Err(); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return 0, err
	}
	if err := writer.Flush(); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return 0, err
	}
	if err := cmd.Wait(); err != nil {
		return 0, fmt.Errorf("rclone %s: %w: %s", args[0], err, strings.TrimSpace(stderr.String()))
	}
	return lines, nil
}

func (e *Executor) rcloneCommand(ctx context.Context, args ...string) (*exec.Cmd, error) {
	binary := strings.TrimSpace(e.cfg.RcloneBinary)
	if binary == "" {
		return nil, fmt.Errorf("rclone binary is not configured for diff manifests")
	}
	if config := strings.TrimSpace(e.cfg.RcloneConfigFile); config != "" {
		args = append([]string{"--config", config}, args...)
	}
	return exec.CommandContext(ctx, binary, args...), nil
}

func normalizeSelection(input, output string, directories bool) (uint64, error) {
	in, err := os.Open(input)
	if err != nil {
		return 0, err
	}
	defer in.Close()
	out, err := os.OpenFile(output, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o640)
	if err != nil {
		return 0, err
	}
	defer out.Close()
	var lines uint64
	scanner := newLargeScanner(in)
	for scanner.Scan() {
		line, ok, err := normalizedSelectionEntry(scanner.Text(), directories)
		if err != nil {
			return 0, err
		}
		if !ok {
			continue
		}
		if _, err := fmt.Fprintln(out, line); err != nil {
			return 0, err
		}
		lines++
	}
	if err := scanner.Err(); err != nil {
		return 0, err
	}
	return lines, nil
}

func normalizedSelectionEntry(raw string, directories bool) (string, bool, error) {
	line := strings.TrimLeft(strings.TrimSpace(raw), "/")
	if line == "" || strings.HasPrefix(line, "#") {
		return "", false, nil
	}
	if directories {
		line = strings.TrimRight(line, "/")
	}
	if line == "" || line == "." || strings.HasPrefix(line, "../") || strings.Contains(line, "/../") {
		return "", false, fmt.Errorf("invalid manifest path %q", raw)
	}
	return line, true, nil
}

func sortUniqueWithOptions(ctx context.Context, input, output string, parallel int, memory string) error {
	args := []string{"-u", "-o", output, input}
	if parallel > 0 {
		args = append([]string{"--parallel", fmt.Sprint(parallel)}, args...)
	}
	if memory = strings.TrimSpace(memory); memory != "" {
		args = append([]string{"-S", memory}, args...)
	}
	cmd := exec.CommandContext(ctx, "sort", args...)
	cmd.Env = append(os.Environ(), "LC_ALL=C", "TMPDIR="+filepath.Dir(output))
	if data, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("external sort: %w: %s", err, strings.TrimSpace(string(data)))
	}
	return nil
}

// subtractSortedFiles is equivalent to `comm -23 source destination`. It
// writes the source-only paths while both raw inventory line counts remain the
// values recorded during generation.
func subtractSortedFiles(ctx context.Context, source, destination, output string) (uint64, error) {
	src, err := os.Open(source)
	if err != nil {
		return 0, err
	}
	defer src.Close()
	dst, err := os.Open(destination)
	if err != nil {
		return 0, err
	}
	defer dst.Close()
	out, err := os.OpenFile(output, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o640)
	if err != nil {
		return 0, err
	}
	defer out.Close()
	writer := bufio.NewWriterSize(out, 1024*1024)
	sourceScanner, destinationScanner := newLargeScanner(src), newLargeScanner(dst)
	var differenceLines uint64
	var differenceBytes int64
	var destinationLine string
	destinationOK := destinationScanner.Scan()
	if destinationOK {
		destinationLine = destinationScanner.Text()
	}
	for sourceScanner.Scan() {
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		default:
		}
		sourceLine := sourceScanner.Text()
		for destinationOK && destinationLine < sourceLine {
			destinationOK = destinationScanner.Scan()
			if destinationOK {
				destinationLine = destinationScanner.Text()
			}
		}
		if !destinationOK || destinationLine != sourceLine {
			n, err := fmt.Fprintln(writer, sourceLine)
			if err != nil {
				return 0, err
			}
			differenceBytes += int64(n)
			differenceLines++
		}
	}
	if err := sourceScanner.Err(); err != nil {
		return 0, err
	}
	if err := destinationScanner.Err(); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := writer.Flush(); err != nil {
		return 0, fmt.Errorf("flush difference file: %w", err)
	}
	// Distributed filesystems can defer write errors until Sync or Close.
	// Do not report an in-memory line count as a successfully written result.
	if err := finishManifestFile(out, differenceBytes); err != nil {
		return 0, err
	}
	return differenceLines, nil
}

func remotePath(fs, remote string) string {
	fs, remote = strings.TrimSpace(fs), strings.TrimSpace(remote)
	if strings.HasSuffix(fs, ":") {
		return fs + remote
	}
	remote = strings.TrimLeft(remote, "/")
	if filepath.IsAbs(fs) {
		return filepath.Join(fs, filepath.FromSlash(remote))
	}
	if remote == "" {
		return fs
	}
	return strings.TrimRight(fs, "/") + "/" + remote
}

// directoryRemotePath builds the target of a recursive directory listing and
// keeps a bucket prefix explicit. Listings fed from normalized selection lines
// have their trailing slash stripped for relative result paths; without this
// marker rclone would list only the same-named object (and silently omit every
// child under the prefix) instead of the directory.
func directoryRemotePath(fs, dir string) string {
	target := fs
	if dir != "" {
		target = remotePath(fs, dir)
	}
	return rcloneclient.WithDirectoryMarker(target)
}

func joinRelative(prefix, name string) string {
	prefix, name = strings.Trim(prefix, "/"), strings.Trim(name, "/")
	if prefix == "" {
		return name
	}
	if name == "" {
		return prefix
	}
	return prefix + "/" + name
}

func newLargeScanner(r io.Reader) *bufio.Scanner {
	s := bufio.NewScanner(r)
	s.Buffer(make([]byte, 64*1024), diffManifestScannerMaxToken)
	return s
}

func countLines(file string) (uint64, error) {
	in, err := os.Open(file)
	if err != nil {
		return 0, err
	}
	defer in.Close()
	var count uint64
	scanner := newLargeScanner(in)
	for scanner.Scan() {
		count++
	}
	return count, scanner.Err()
}
