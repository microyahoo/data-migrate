package agent

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
)

// measureSourceSize serves two modes gated by measure_source_size_v2:
//
//   - stat mode: stat selection_paths and return their size totals.
//   - sample_only: materialize the manifest once, scan it with the split's line
//     filter, and return N, a bounded sample and the local path SplitManifest
//     can reuse.
func (e *Executor) measureSourceSize(ctx context.Context, action *agentv1.MeasureSourceSize) (*agentv1.MeasureSourceSizeResult, error) {
	started := time.Now()
	if action == nil {
		return nil, fmt.Errorf("measure source size request is required")
	}
	if listType := strings.TrimSpace(action.GetListType()); listType != "" && listType != "file_list" {
		return nil, fmt.Errorf("measure source size supports file_list only, got %q", listType)
	}
	if action.GetSampleOnly() {
		return e.sampleManifestOnly(ctx, action, started)
	}

	fs := strings.TrimSpace(action.GetFs())
	if fs == "" {
		return nil, fmt.Errorf("measure source size requires fs")
	}
	entries := action.GetSelectionPaths()
	if len(entries) == 0 {
		return nil, fmt.Errorf("measure source size requires selection_paths in stat mode")
	}
	listingStarted := time.Now()
	sizes, err := e.measureSmartShardSample(ctx, action.GetTaskId(), fs, entries)
	if err != nil {
		return nil, err
	}
	return &agentv1.MeasureSourceSizeResult{
		SourceFileCount:   uint64(sizes.Readable),
		SourceTotalBytes:  uint64(sizes.Bytes),
		ListingMs:         uint64(time.Since(listingStarted).Milliseconds()),
		TotalMs:           uint64(time.Since(started).Milliseconds()),
		UsedLocalManifest: filepath.IsAbs(fs),
		TotalEntries:      uint64(sizes.Entries),
		SampledEntries:    uint64(sizes.Entries),
		SampledBytes:      uint64(sizes.Bytes),
		ReadableEntries:   uint64(sizes.Readable),
		Cv:                sizes.CV,
		Dirs:              uint64(sizes.Dirs),
		DirsKnown:         sizes.DirsKnown,
	}, nil
}

func (e *Executor) sampleManifestOnly(ctx context.Context, action *agentv1.MeasureSourceSize, started time.Time) (*agentv1.MeasureSourceSizeResult, error) {
	manifestFS := strings.TrimSpace(action.GetManifestFs())
	if manifestFS == "" {
		return nil, fmt.Errorf("measure source size sample_only requires manifest_fs")
	}
	manifestPath := strings.TrimSpace(action.GetManifestPath())
	if manifestPath == "" {
		return nil, fmt.Errorf("measure source size sample_only requires manifest_path")
	}
	version := action.GetManifestVersion()
	if version == "" {
		version = "v1"
	}
	workDir, err := e.syncManifestWorkDir(action.GetTaskId(), version)
	if err != nil {
		return nil, err
	}
	materialized := filepath.Join(workDir, "selection.txt")
	listingStarted := time.Now()
	if err := e.materializeManifestFile(ctx, manifestFS, manifestPath, action.GetLocalManifestPath(), materialized); err != nil {
		return nil, fmt.Errorf("materialize size sample manifest: %w", err)
	}
	sample, err := scanManifestSample(ctx, materialized, action.GetSourceRoot(), action.GetListType(),
		int(action.GetSampleSize()), action.GetSampleSeed())
	if err != nil {
		return nil, fmt.Errorf("sample size manifest: %w", err)
	}
	paths := agentcontract.ShuffleAndTruncate(sample.Items, agentcontract.SmartShardSampleByteLimit, action.GetSampleSeed())
	return &agentv1.MeasureSourceSizeResult{
		SourceFileCount:  uint64(sample.TotalEntries),
		ListingMs:        uint64(time.Since(listingStarted).Milliseconds()),
		TotalMs:          uint64(time.Since(started).Milliseconds()),
		TotalEntries:     uint64(sample.TotalEntries),
		SampledEntries:   uint64(len(paths)),
		SampledPaths:     paths,
		MaterializedPath: materialized,
	}, nil
}
