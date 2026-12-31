package agent

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

// This file owns the two Agent-side phases the data-insight export needs:
//
//	export_attrs  read a path list, lstat each entry, write the TSV
//	materialize   drop a user selection on local disk and de-duplicate it
//
// They are separate phases rather than one because file_list skips listing
// entirely: the selection has to exist on this Worker before export_attrs can
// read it, and reusing build_diff_inventory's existing materializeManifestFile
// is cheaper than teaching BuildDiffManifest a second selection transport.

// exportAttrsPhase renders the attribute TSV for one path list.
//
// manifest_path carries the list to read in both list_type cases (the inventory
// for all_files/dir_list, the materialized selection for file_list). There is
// deliberately no separate list_path field: two fields with one meaning is how
// the next reader gets it wrong.
func (e *Executor) exportAttrsPhase(
	ctx context.Context,
	action *agentv1.BuildDiffManifest,
	workDir string,
) (*agentv1.DiffManifestResult, error) {
	sourceRoot := strings.TrimSpace(action.GetSourceRoot())
	if !filepath.IsAbs(sourceRoot) {
		return nil, fmt.Errorf("export_attrs requires an absolute source_root, got %q", sourceRoot)
	}
	listPath := strings.TrimSpace(action.GetManifestPath())
	if !filepath.IsAbs(listPath) {
		return nil, fmt.Errorf("export_attrs requires an absolute manifest_path, got %q", listPath)
	}
	if _, err := os.Stat(listPath); err != nil {
		return nil, fmt.Errorf("export_attrs path list %s: %w", listPath, err)
	}

	// Resolve the artifact prefix before taking the execution slot: the slot is
	// per (job, phase, PREFIX), and the prefix is what distinguishes the two sides
	// of a diff manifest.
	prefix := strings.TrimSpace(action.GetOutPrefix())
	if prefix == "" {
		// Single-sided export: historical "source-files.txt" contract.
		prefix = defaultAttrArtifactPrefix
	}

	// One execution per (job, phase, prefix) on this Agent.
	//
	// Two commands can arrive for the same attrs pass: the delivery layer re-sends
	// an in-flight command after any reconnect, and the Server's resume sweep may
	// re-dispatch at the same moment. Letting both run would have them append to
	// the same artifacts and the same checkpoint.
	//
	// The loser does NOT return an error: an error would come back to the Server as
	// a failed command and mark the task failed while the winner is still working.
	// It returns a result with executed=false, which the Server treats as "nothing
	// happened here, leave the task alone".
	release, running := e.beginAttrsRun(action.GetJobId(), action.GetPhase(), prefix)
	if running {
		e.logCtx(ctx).Info("diff manifest export attrs skipped: already running",
			zap.String("job_id", action.GetJobId()),
			zap.String("phase", action.GetPhase()),
			zap.String("out_prefix", prefix),
			zap.Uint64("dispatch_version", action.GetDispatchVersion()))
		return &agentv1.DiffManifestResult{
			Executed:        proto.Bool(false),
			DispatchVersion: action.GetDispatchVersion(),
		}, nil
	}
	defer release()

	// Artifact names are derived from out_prefix, not literal: the diff manifest
	// runs this same phase once per side, each needing its own artifacts AND its own
	// checkpoint. Sharing one would let the second run resume on the first run's
	// artifacts -- the fingerprint matches (same job, same phase), so nothing would
	// refuse it, and the two sides would silently mix.
	names := attrArtifactNamesFor(workDir, prefix)
	filesPath := names.Paths
	attrsPath := strings.TrimSpace(action.GetOutputPath())
	if attrsPath == "" {
		attrsPath = names.Attrs
	}

	concurrency := int(action.GetHashConcurrency())
	if concurrency <= 0 {
		concurrency = exportAttrDefaultConcurrency
	}
	started := time.Now().UTC()
	e.logCtx(ctx).Info("diff manifest export attrs start",
		zap.String("job_id", action.GetJobId()),
		zap.String("list_path", listPath),
		zap.String("source_root", sourceRoot),
		zap.String("source_root_display", action.GetSourceRootDisplay()),
		zap.String("list_type", action.GetListType()),
		zap.Strings("attrs", action.GetExportAttrs()),
		zap.String("hash", action.GetExportHash()),
		zap.Int("hash_concurrency", concurrency))

	options := exportAttrOptions{
		SourceRoot:        sourceRoot,
		SourceRootDisplay: strings.TrimSpace(action.GetSourceRootDisplay()),
		ListType:          action.GetListType(),
		Attrs:             action.GetExportAttrs(),
		Hash:              action.GetExportHash(),
		Concurrency:       concurrency,
		// Rows are written in input order by construction, so this is informational
		// rather than a constraint.
		Order: OrderAny,
		// Same value as Concurrency today, because there is only one knob on the
		// wire. Kept as a separate field so the hash pool can be sized
		// independently once a second knob exists: stat is latency-bound and wants
		// many workers, hash is bandwidth-bound and wants few.
		HashConcurrency: concurrency,
		JobID:           action.GetJobId(),
		Phase:           action.GetPhase(),
		ListPath:        listPath,
		ResumeMaxAge:    e.attrResumeMaxAge(),
		// Progress is reported on the best-effort channel: dropping a sample costs
		// freshness only (counters are absolute), and an older Server ignores the
		// event instead of rejecting it.
		Progress: func(rows, pathsRows, bytesDone uint64) {
			e.emitAttrsProgress(action.GetJobId(), prefix, rows, pathsRows, bytesDone)
		},
	}
	columns, err := exportAttrColumnSet(options.Attrs, options.Hash != "")
	if err != nil {
		return nil, err
	}
	// Derive the checkpoint from the ACTUAL attrs path, not
	// from the default one: output_path may be overridden, and a checkpoint that
	// lives beside some other file would be invisible to the next run.
	paths := attrsPaths{
		Files:  filesPath,
		Attrs:  attrsPath,
		State:  attrsStatePathFor(attrsPath, prefix),
		Prefix: prefix,
		Issues: attrsIssuesPathFor(attrsPath),
	}
	stats, err := writeExportAttrs(ctx, paths, options, e.logCtx(ctx))
	if err != nil {
		// Record how far the run got before returning. The partials are deleted
		// on failure, so this file is the only durable evidence of progress.
		failure := exportAttrFailure{
			OutPrefix:    prefix,
			RowsWritten:  stats.Lines,
			Error:        err.Error(),
			StartedAtUTC: started.Format(time.RFC3339Nano),
			FailedAtUTC:  time.Now().UTC().Format(time.RFC3339Nano),
			ListPath:     listPath,
			SourceRoot:   sourceRoot,
		}
		if writeErr := writeExportAttrFailure(names.Failure, failure); writeErr != nil {
			e.logCtx(ctx).Error("diff manifest export attrs: write failure record failed",
				zap.String("job_id", action.GetJobId()),
				zap.Error(writeErr))
		}
		e.logCtx(ctx).Error("diff manifest export attrs failed",
			zap.String("job_id", action.GetJobId()),
			zap.String("list_path", listPath),
			zap.String("attrs_path", attrsPath),
			zap.Uint64("rows_written", stats.Lines),
			zap.Error(err))
		return nil, err
	}

	meta := exportAttrMeta{
		TaskID:             action.GetJobId(),
		SourceFS:           action.GetFs(),
		SourceRoot:         sourceRoot,
		SourceRootDisplay:  strings.TrimSpace(action.GetSourceRootDisplay()),
		Attrs:              action.GetExportAttrs(),
		Columns:            columnsWithStatus(columns),
		Hash:               action.GetExportHash(),
		HashConcurrency:    concurrency,
		TimeLayout:         attrTimeLayout,
		MtimePrecision:     attrTimePrecision,
		Lines:              stats.Lines,
		Missing:            stats.Missing,
		Skipped:            stats.Skipped,
		SkippedOutsideRoot: stats.SkippedOutsideRoot,
		SkippedNonRegular:  stats.SkippedNonRegular,
		HashErrors:         stats.HashErrors,
		HashBytes:          stats.HashBytes,
		StartedAtUTC:       started.Format(time.RFC3339Nano),
		CompletedAtUTC:     time.Now().UTC().Format(time.RFC3339Nano),
	}
	if err := writeExportAttrMeta(names.Meta, meta); err != nil {
		return nil, err
	}

	e.logCtx(ctx).Info("diff manifest export attrs complete",
		zap.String("job_id", action.GetJobId()),
		zap.Uint64("lines", stats.Lines),
		zap.Uint64("bytes", stats.Bytes),
		zap.Uint64("hash_bytes", stats.HashBytes),
		zap.Uint64("hash_errors", stats.HashErrors),
		zap.Uint64("missing", stats.Missing),
		zap.Uint64("skipped", stats.Skipped),
		zap.String("attrs_path", attrsPath),
		zap.String("files_path", filesPath),
		zap.Float64("elapsed_ms", float64(time.Since(started))/float64(time.Millisecond)))

	return &agentv1.DiffManifestResult{
		LocalPath:    filesPath,
		OutputPath:   attrsPath,
		AttrsPath:    attrsPath,
		AttrsLines:   stats.Lines,
		AttrsBytes:   stats.Bytes,
		HashBytes:    stats.HashBytes,
		HashErrors:   stats.HashErrors,
		AttrsMissing: stats.Missing,
		AttrsSkipped: stats.Skipped,
		FilesPath:    filesPath,
		// Resume outcome: what the detail page shows.
		Resumed:        stats.Resumed,
		ResumedFromRow: stats.ResumedRow,
		ResumeReason:   stats.ResumeReason,
		ResumeDetail:   stats.ResumeDetail,
		// Explicit true: nil also means "executed" (that is how an old Agent's
		// result is read), so a new Agent that forgot this would be interpreted
		// correctly by luck. Being explicit keeps that luck out of the contract.
		Executed: proto.Bool(true),
		// Echo the dispatch version unchanged: the Server fences late results by
		// it, and 0 (never set) means "no fencing", which is the old-Agent path.
		DispatchVersion: action.GetDispatchVersion(),
	}, nil
}

// materializeSelectionPhase drops a user selection on local disk and
// de-duplicates it, without traversing anything.
//
// De-duplication is not optional: sort_export used to run `sort -u`, and
// without it a selection with repeated lines would put the same path into two
// copy shards. The external sort is bounded by the same SortParallel/SortMemory
// knobs the diff pipeline uses, so a 30M-line selection does not fall back to
// GNU's single-threaded default.
func (e *Executor) materializeSelectionPhase(
	ctx context.Context,
	action *agentv1.BuildDiffInventory,
	workDir string,
) (*agentv1.DiffInventoryResult, error) {
	selection := filepath.Join(workDir, "selection.txt")
	if err := writeDiffInventoryMetadata(workDir, action); err != nil {
		return nil, err
	}

	var err error
	if len(action.GetSelectionPaths()) > 0 {
		body := strings.Join(action.GetSelectionPaths(), "\n") + "\n"
		err = os.WriteFile(selection, []byte(body), 0o640)
	} else {
		err = e.materializeManifestFile(ctx, action.GetManifestFs(), action.GetManifestPath(),
			action.GetLocalManifestPath(), selection)
	}
	if err != nil {
		return nil, fmt.Errorf("materialize selection: %w", err)
	}

	// Clean BEFORE sorting, not after.
	//
	// sort -u only collapses byte-identical lines. "./a.txt" and "a.txt" are
	// different strings to it, so both survive and only become the same path
	// later, inside the attrs phase (cleanRelativeListPath). The result is a
	// source-files.txt with duplicate rows -- which breaks the uniqueness the
	// diff manifest's comm depends on.
	//
	// One extra streaming pass over a selection that is at most a few hundred
	// thousand lines is a rounding error next to the sort that follows, and it
	// is the only order in which the output can actually be unique.
	cleaned := selection + ".clean"
	if err := rewriteSelectionCleaned(selection, cleaned); err != nil {
		return nil, fmt.Errorf("clean selection: %w", err)
	}
	deduped := selection + ".dedup"
	if err := sortUniqueWithOptions(ctx, cleaned, deduped,
		int(action.GetSortParallel()), action.GetSortMemory()); err != nil {
		return nil, fmt.Errorf("dedup selection: %w", err)
	}
	_ = os.Remove(cleaned)
	if err := os.Rename(deduped, selection); err != nil {
		return nil, fmt.Errorf("publish deduped selection: %w", err)
	}

	e.logCtx(ctx).Info("diff inventory materialize complete",
		zap.String("job_id", action.GetJobId()),
		zap.String("path", selection),
		zap.Uint32("sort_parallel", action.GetSortParallel()),
		zap.String("sort_memory", action.GetSortMemory()))
	return &agentv1.DiffInventoryResult{LocalPath: selection}, nil
}

// writeExportAttrMeta publishes the reproducibility sidecar atomically.
func writeExportAttrMeta(path string, meta exportAttrMeta) error {
	body, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return fmt.Errorf("encode export attrs meta: %w", err)
	}
	partial, err := createPartial(path)
	if err != nil {
		return err
	}
	defer partial.discard()
	if _, err := partial.temp.Write(append(body, '\n')); err != nil {
		return fmt.Errorf("write export attrs meta: %w", err)
	}
	return partial.publish()
}

// rewriteSelectionCleaned writes input with every usable line normalised by the
// canonical rule and blank/comment lines dropped.
//
// It deliberately does not de-duplicate: sort -u does that, and doing it twice
// would need a map over the whole selection in memory for no benefit.
func rewriteSelectionCleaned(input, output string) (resultErr error) {
	in, err := os.Open(input)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(output, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o640)
	if err != nil {
		return err
	}
	defer func() {
		if err := out.Close(); resultErr == nil {
			resultErr = err
		}
	}()
	writer := bufio.NewWriterSize(out, 1<<20)
	defer func() {
		if err := writer.Flush(); resultErr == nil {
			resultErr = err
		}
	}()
	scanner := newLargeScanner(in)
	for scanner.Scan() {
		line := normalizeAttrListLine(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		// Absolute lines are kept as they are: resolveAttrPath matches them
		// against the source root and reports anything else as outside_root.
		// Stripping the leading slash here (the old behaviour) turned every
		// absolute path into a relative one that does not exist, so a list copied
		// from a terminal reported each entry as "missing".
		cleaned, ok := cleanSelectionLine(line)
		if !ok {
			continue
		}
		if _, err := writer.WriteString(cleaned + "\n"); err != nil {
			return err
		}
	}
	return scanner.Err()
}

// writeExportAttrFailure records a failed run next to where its artifacts would
// have been published.
func writeExportAttrFailure(path string, failure exportAttrFailure) error {
	body, err := json.MarshalIndent(failure, "", "  ")
	if err != nil {
		return fmt.Errorf("encode export attrs failure: %w", err)
	}
	if err := os.WriteFile(path, append(body, '\n'), 0o640); err != nil {
		return fmt.Errorf("write export attrs failure: %w", err)
	}
	return nil
}

// beginAttrsRun takes the per-(job, phase, prefix) execution slot.
//
// The Agent already has a job-level cancellation registry (diffCancels), but that
// one tracks cancels, not ownership: two deliveries of the same phase would both
// register and both run. This is a separate, explicit ownership test.
//
// Returns running=true when another execution already owns the slot, in which
// case the caller must NOT run and must not report an error.
func (e *Executor) beginAttrsRun(jobID, phase, outPrefix string) (release func(), running bool) {
	// The prefix is part of the key, not decoration.
	//
	// The diff manifest runs this phase once per side under the SAME job id and the
	// SAME phase name. Keying on (job, phase) alone would make the second side
	// collide, return executed=false, and never run at all -- turning a mutex meant
	// to prevent two writers into a rule that forbids the two sides from running in
	// parallel, which is the whole point of running them.
	key := strings.TrimSpace(jobID) + "\x00" + strings.TrimSpace(phase) +
		"\x00" + strings.TrimSpace(outPrefix)
	if strings.TrimSpace(jobID) == "" {
		// No job id means no identity to deduplicate on; run it.
		return func() {}, false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.attrsRunning == nil {
		e.attrsRunning = make(map[string]struct{})
	}
	if _, ok := e.attrsRunning[key]; ok {
		return nil, true
	}
	e.attrsRunning[key] = struct{}{}
	return func() {
		e.mu.Lock()
		delete(e.attrsRunning, key)
		e.mu.Unlock()
	}, false
}
