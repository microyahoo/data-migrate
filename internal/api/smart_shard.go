package api

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/rand"
	"os"
	"strings"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/config"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/rclonemodel"
	"go.uber.org/zap"
)

// Capacity-aware sharding decisions for file-list tasks. See
// docs/smart-sharding.md. Only tasks that explicitly set
// capacity_sharding=true reach this code; everything else keeps the default
// count-based split and stays silent.

// measureWorkerPollInterval is how often a planning pass rechecks for a
// measurement Worker in the allowed regions while waiting out MeasureTimeout.
// It is a var so tests can shorten the wait.
var measureWorkerPollInterval = 2 * time.Second

// SetSmartShardSettings injects the resolved [scheduler] smart_shard_*
// configuration. Call before serving requests.
func (s *Server) SetSmartShardSettings(settings config.SmartShardSettings) {
	s.smartShard = &settings
}

func (s *Server) smartShardSettings() config.SmartShardSettings {
	if s.smartShard != nil {
		return *s.smartShard
	}
	return config.SmartShardSettings{
		Enabled:             true,
		MinFiles:            config.DefaultSmartShardMinFiles,
		TargetBytesPerShard: config.DefaultSmartShardTargetBytesPerShard,
		MaxShards:           config.DefaultSmartShardMaxShards,
		SampleSize:          config.DefaultSmartShardSampleSize,
		MeasureTimeout:      config.DefaultSmartShardMeasureTimeout,
	}
}

// smartShardGate decides whether this task should be planned at all. proceed
// is false when the task did not opt in (outcome is then empty and the caller
// stays silent) or when an explicit outcome should be logged once.
func (s *Server) smartShardGate(task *model.Task, listType model.FilterType) (proceed bool, outcome, reason string) {
	if task == nil || !task.CapacitySharding {
		return false, "", ""
	}
	settings := s.smartShardSettings()
	if !settings.Enabled {
		return false, "disabled", "global smart_sharding switch is off"
	}
	// Legacy rows predate TaskType and are sync-only, so an empty type counts
	// as sync here, matching UpdateTask's normalization.
	if (task.TaskType != "" && task.TaskType != model.TaskTypeSync) || listType != model.FilterFileList {
		return false, "unsupported_task_kind", "capacity sharding requires sync + file_list"
	}
	if task.ListFirstCopy {
		return false, "skipped_list_first", "list-first tasks have no list yet"
	}
	if task.FilesPerShard > 0 {
		return false, "skipped_user_override", "files_per_shard was set explicitly"
	}
	return true, "", ""
}

func (s *Server) smartShardLog(ctx context.Context, task *model.Task, outcome, source string, fields []zap.Field, started time.Time) {
	all := append([]zap.Field{
		zap.String("outcome", outcome),
		zap.String("source", source),
		zap.Int64("total_ms", time.Since(started).Milliseconds()),
	}, fields...)
	logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: task.ID}).Info("smart_shard: sharding decision", all...)
}

// smartShardMeasurement is the sample statistics used by the common formula.
type smartShardMeasurement struct {
	Entries   int64
	Readable  int64
	Bytes     int64
	Dirs      int64
	DirsKnown bool
	CV        float64
	// WorkerID is the Worker that statted the sample. It is logged so an
	// operator can see which region actually served the measurement.
	WorkerID string
}

func (m smartShardMeasurement) meanBytes() float64 {
	if m.Entries <= 0 {
		return 0
	}
	return float64(m.Bytes) / float64(m.Entries)
}

// totalBytes uses the same integer estimate as the Agent.
func (m smartShardMeasurement) totalBytes(files int) int64 {
	return agentcontract.EstimatedTotalBytes(m.Bytes, m.Entries, int64(files))
}

func (m smartShardMeasurement) statsFields() []zap.Field {
	fields := []zap.Field{
		zap.Int64("sample", m.Entries),
		zap.Int64("readable", m.Readable),
		zap.Int64("sample_bytes", m.Bytes),
		zap.Float64("mean_bytes", m.meanBytes()),
		zap.Float64("cv", m.CV),
		zap.Bool("dirs_known", m.DirsKnown),
	}
	if m.DirsKnown {
		fields = append(fields, zap.Int64("dirs", m.Dirs))
	}
	if m.WorkerID != "" {
		fields = append(fields, zap.String("worker_id", m.WorkerID))
	}
	return fields
}

// planInlineShards implements path A. Zero means "keep the default split".
func (s *Server) planInlineShards(ctx context.Context, task *model.Task) int {
	started := time.Now()
	proceed, outcome, reason := s.smartShardGate(task, task.FilterType)
	if !proceed {
		if outcome != "" {
			s.smartShardLog(ctx, task, outcome, "inline", []zap.Field{
				zap.Int("list_files", len(task.FilterPaths)),
				zap.String("reason", reason),
			}, started)
		}
		return 0
	}
	files := len(task.FilterPaths)
	if files == 0 {
		s.smartShardLog(ctx, task, "skipped_empty", "inline", []zap.Field{zap.Int("list_files", 0)}, started)
		return 0
	}
	settings := s.smartShardSettings()
	if files < settings.MinFiles {
		s.smartShardLog(ctx, task, "skipped_below_files", "inline", []zap.Field{zap.Int("list_files", files)}, started)
		return 0
	}
	seed := agentcontract.SmartShardSeed(task.ID, task.ProgressEpoch)
	sample := sampleEntries(task.FilterPaths, settings.SampleSize, seed)
	measurement, err := s.measureSample(ctx, task, sample, seed)
	if err != nil {
		s.smartShardLog(ctx, task, "failed_measure", "inline", []zap.Field{
			zap.Int("list_files", files),
			logging.Err(err),
		}, started)
		return 0
	}
	filesPerShard, shardCount := agentcontract.PlanFilesPerShard(files, measurement.totalBytes(files),
		settings.TargetBytesPerShard, settings.MaxShards)
	if filesPerShard <= 0 || shardCount <= 1 {
		s.smartShardLog(ctx, task, "skipped_single_shard", "inline",
			append([]zap.Field{zap.Int("list_files", files)}, measurement.statsFields()...), started)
		return 0
	}
	// doScanFileList clamps the returned batch size to
	// maxInlineFileListPathsPerShard. Apply the same clamp here so "planned"
	// reports the split that actually runs, not the pre-cap target.
	capped := filesPerShard > maxInlineFileListPathsPerShard
	if capped {
		filesPerShard = maxInlineFileListPathsPerShard
		shardCount = (files + filesPerShard - 1) / filesPerShard
	}
	plannedFields := append([]zap.Field{zap.Int("list_files", files)}, measurement.statsFields()...)
	plannedFields = append(plannedFields,
		zap.Int64("target_bytes", settings.TargetBytesPerShard),
		zap.Int("max_shards", settings.MaxShards),
		zap.Int("files_per_shard", filesPerShard),
		zap.Int("shard_count", shardCount),
		zap.Bool("capped", capped),
	)
	s.smartShardLog(ctx, task, "planned", "inline", plannedFields, started)
	return filesPerShard
}

func sampleEntries(entries []string, k int, seed int64) []string {
	if k <= 0 {
		k = config.DefaultSmartShardSampleSize
	}
	reservoir := agentcontract.NewReservoir(k, seed)
	for _, entry := range entries {
		reservoir.Add(entry)
	}
	return reservoir.Items()
}

// measureSample stats a sample on a source-reachable Worker, retrying once on
// another selection. The sample is bounded to the command budget first.
func (s *Server) measureSample(ctx context.Context, task *model.Task, sample []string, seed int64) (smartShardMeasurement, error) {
	var zero smartShardMeasurement
	if len(sample) == 0 {
		return zero, fmt.Errorf("empty sample")
	}
	trimmed := agentcontract.ShuffleAndTruncate(sample, agentcontract.SmartShardSampleByteLimit, seed)
	if len(trimmed) < agentcontract.SmartShardMinSampleEntries && len(trimmed) < len(sample) {
		return zero, fmt.Errorf("sample truncated to %d entries (minimum %d)", len(trimmed), agentcontract.SmartShardMinSampleEntries)
	}
	return s.measureOnSourceWorker(ctx, task, trimmed, seed)
}

// measureOnSourceWorker tries up to two distinct Workers that are both
// source-reachable and declare measure_source_size_v2. If only one qualifies,
// it is retried once for a transient failure; a capability mismatch never
// wastes an attempt because candidates are filtered first.
func (s *Server) measureOnSourceWorker(ctx context.Context, task *model.Task, sample []string, seed int64) (smartShardMeasurement, error) {
	var zero smartShardMeasurement
	candidates, err := s.waitMeasureCandidates(ctx, task, 2)
	if err != nil {
		return zero, err
	}
	return s.measureOnCandidates(ctx, task, candidates, sample, seed)
}

// measureOnCandidates stats the sample on already-selected Workers without
// waiting again. D reuses the candidates it resolved before sampling, so a
// Worker that drops in between fails the attempts instead of adding a second
// MeasureTimeout.
func (s *Server) measureOnCandidates(ctx context.Context, task *model.Task, candidates []*model.Worker, sample []string, seed int64) (smartShardMeasurement, error) {
	var zero smartShardMeasurement
	attempts := len(candidates)
	if attempts == 0 {
		return zero, fmt.Errorf("no measurement worker candidates")
	}
	if attempts == 1 {
		attempts = 2
	}
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		worker := candidates[attempt%len(candidates)]
		fs, _ := s.listFSForWorker(task.SourceFS, worker.Region)
		measurement, err := s.measureOnWorker(ctx, task, worker, fs, sample, seed)
		if err == nil {
			return measurement, nil
		}
		lastErr = err
		logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: task.ID}).Warn("smart_shard: measure attempt failed",
			zap.Int("attempt", attempt+1),
			zap.String("worker_id", worker.ID),
			logging.Err(err),
		)
	}
	return zero, lastErr
}

// sourceReachableWorkers lists Workers eligible to read the task's source,
// using the same online/connection/scheduling/pinned/region/mount rules as
// listing. Unlike schedulableClientForFS it returns every candidate, so the
// caller can filter by capability before choosing one.
func (s *Server) sourceReachableWorkers(task *model.Task) []*model.Worker {
	var workers []*model.Worker
	for _, worker := range s.Store.ListWorkers() {
		if s.workerCanReadSource(worker, task.SourceFS, task.PinnedWorkers) {
			workers = append(workers, worker)
		}
	}
	return workers
}

// measureRegionPolicy says which regions a measurement Worker may come from
// and whether a Worker outside them is a valid substitute.
//
//   - A local source (a mount on a Worker) is read through the mount when the
//     Worker is in the source region. Prefer that region; the destination
//     region is the configured fallback because it is the task's other
//     endpoint (deployments may have a better link between the two task
//     regions). Regions that are neither the source nor the destination are
//     never used. If neither allowed region has an online Worker, wait while
//     a capable one could still reconnect.
//   - A network source (S3, TOS, ...) is reachable from every region, so the
//     source region is only a preference; any region is acceptable. The
//     destination region is the next preference when the source region has no
//     Worker.
type measureRegionPolicy struct {
	regions []string
	strict  bool
}

func (s *Server) measureRegionPolicy(task *model.Task) measureRegionPolicy {
	sourceRegion, _ := s.remoteRegionForFS(task.SourceFS)
	sourceRegion = strings.TrimSpace(sourceRegion)
	if s.fsIsLocalRemote(task.SourceFS) {
		if sourceRegion == "" {
			// Without a source region there is no meaningful ordering; keep
			// the previous any-source-reachable-Worker behavior instead of
			// pinning to the destination region.
			return measureRegionPolicy{}
		}
		return measureRegionPolicy{
			regions: uniqueRegions(sourceRegion, s.destinationRegion(task)),
			strict:  true,
		}
	}
	return measureRegionPolicy{regions: uniqueRegions(sourceRegion, s.destinationRegion(task))}
}

func uniqueRegions(regions ...string) []string {
	var out []string
	for _, region := range regions {
		region = strings.TrimSpace(region)
		if region == "" {
			continue
		}
		duplicate := false
		for _, existing := range out {
			if existing == region {
				duplicate = true
				break
			}
		}
		if !duplicate {
			out = append(out, region)
		}
	}
	return out
}

func (s *Server) destinationRegion(task *model.Task) string {
	region, ok := s.remoteRegionForFS(task.DestinationFS)
	if !ok {
		return ""
	}
	return strings.TrimSpace(region)
}

// fsIsLocalRemote reports whether fs names a local (mounted) remote. A bare
// path is also worker-local.
func (s *Server) fsIsLocalRemote(fs string) bool {
	colon := strings.Index(fs, ":")
	if colon <= 0 {
		return true
	}
	remote, ok := s.Store.GetRemoteByName(fs[:colon])
	return ok && remote.Type == "local"
}

// measureCandidates shuffles the source-reachable Workers that declare the
// measurement capability, so a retry lands on a different one when possible.
func (s *Server) measureCandidates(task *model.Task, limit int) []*model.Worker {
	var capable []*model.Worker
	for _, worker := range s.sourceReachableWorkers(task) {
		if workerHasCapability(worker, "measure_source_size_v2") {
			capable = append(capable, worker)
		}
	}
	policy := s.measureRegionPolicy(task)
	candidates := capable
	if len(policy.regions) > 0 {
		candidates = nil
		for _, region := range policy.regions {
			var inRegion []*model.Worker
			for _, worker := range capable {
				if strings.TrimSpace(worker.Region) == region {
					inRegion = append(inRegion, worker)
				}
			}
			if len(inRegion) > 0 {
				candidates = inRegion
				break
			}
		}
		// A network source may be measured from any region when neither the
		// source nor the destination region has a Worker.
		if len(candidates) == 0 && !policy.strict {
			candidates = capable
		}
	}
	rand.Shuffle(len(candidates), func(i, j int) {
		candidates[i], candidates[j] = candidates[j], candidates[i]
	})
	if limit > 0 && len(candidates) > limit {
		candidates = candidates[:limit]
	}
	return candidates
}

// hasKnownCapableWorkerInRegion reports whether waiting can possibly help:
// a Worker in region that is eligible apart from being online right now.
// Pinned Workers, scheduling-disabled Workers and confirmed-missing mounts
// are permanent obstacles for this task, so counting them would just make the
// planner wait out MeasureTimeout for a Worker that can never be selected.
func (s *Server) hasKnownCapableWorkerInRegion(task *model.Task, region string) bool {
	for _, worker := range s.Store.ListWorkers() {
		if s.workerCouldMeasureAfterReconnect(worker, task, region) {
			return true
		}
	}
	return false
}

func (s *Server) workerCouldMeasureAfterReconnect(worker *model.Worker, task *model.Task, region string) bool {
	if worker == nil || strings.TrimSpace(worker.Region) != region {
		return false
	}
	// A local source without SFTP can only be read from its own region; a
	// Worker elsewhere can never become a candidate, no matter how long we
	// wait.
	if sourceRegion, ok := s.remoteRegionForFS(task.SourceFS); ok &&
		s.regionMandatoryForFS(task.SourceFS) &&
		strings.TrimSpace(worker.Region) != sourceRegion {
		return false
	}
	if !workerHasCapability(worker, "measure_source_size_v2") {
		return false
	}
	if worker.SchedulingDisabled {
		return false
	}
	if len(task.PinnedWorkers) > 0 {
		allowed := false
		for _, id := range task.PinnedWorkers {
			if strings.TrimSpace(id) == worker.ID {
				allowed = true
				break
			}
		}
		if !allowed {
			return false
		}
	}
	for _, remote := range s.localRemoteMountsForFS(task.SourceFS) {
		if model.ConfirmedMissingMountForRemote(worker, remote) {
			return false
		}
	}
	return true
}

// waitMeasureCandidates returns usable measurement Workers, waiting at most
// MeasureTimeout for a strict-region Worker to come back online. Non-strict
// sources never wait: any region works, so a missing Worker is a real failure.
func (s *Server) waitMeasureCandidates(ctx context.Context, task *model.Task, limit int) ([]*model.Worker, error) {
	policy := s.measureRegionPolicy(task)
	if candidates := s.measureCandidates(task, limit); len(candidates) > 0 {
		return candidates, nil
	}
	if !policy.strict {
		return nil, fmt.Errorf("no source-reachable worker declares measure_source_size_v2")
	}
	worthWaiting := false
	for _, region := range policy.regions {
		if s.hasKnownCapableWorkerInRegion(task, region) {
			worthWaiting = true
			break
		}
	}
	if !worthWaiting {
		return nil, fmt.Errorf("no measure_source_size_v2 worker in source/destination regions %s",
			strings.Join(policy.regions, "/"))
	}
	settings := s.smartShardSettings()
	deadline := time.Now().Add(settings.MeasureTimeout)
	logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: task.ID}).Info("smart_shard: measure waiting for a Worker",
		zap.String("regions", strings.Join(policy.regions, "/")),
		zap.Duration("timeout", settings.MeasureTimeout),
	)
	for {
		if candidates := s.measureCandidates(task, limit); len(candidates) > 0 {
			return candidates, nil
		}
		if !time.Now().Before(deadline) {
			return nil, fmt.Errorf("no online measure_source_size_v2 worker in source/destination regions %s after %s",
				strings.Join(policy.regions, "/"), settings.MeasureTimeout)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(measureWorkerPollInterval):
		}
	}
}

// workerEligibleForMeasureRegion applies the strict part of the region policy
// to the split Worker that would execute C. C stats on that Worker itself, so
// it qualifies only when it is in one of the allowed regions (source region
// first, destination region second); an unrelated region falls through to D.
func (s *Server) workerEligibleForMeasureRegion(worker *model.Worker, task *model.Task) bool {
	policy := s.measureRegionPolicy(task)
	if !policy.strict || len(policy.regions) == 0 {
		return true
	}
	return regionIn(worker.Region, policy.regions)
}

func regionIn(region string, regions []string) bool {
	region = strings.TrimSpace(region)
	for _, candidate := range regions {
		if region == candidate {
			return true
		}
	}
	return false
}

func (s *Server) measureOnWorker(ctx context.Context, task *model.Task, worker *model.Worker, fs string, sample []string, seed int64) (smartShardMeasurement, error) {
	var zero smartShardMeasurement
	// Callers pick from measureCandidates, which already filters this. Keep the
	// check as defense in depth so a future direct caller cannot bypass the
	// capability negotiation and send the command to an old Agent.
	if !workerHasCapability(worker, "measure_source_size_v2") {
		return zero, fmt.Errorf("worker %s does not declare measure_source_size_v2", worker.ID)
	}
	settings := s.smartShardSettings()
	measureCtx, cancel := context.WithTimeout(ctx, settings.MeasureTimeout)
	defer cancel()
	result, err := s.measureSourceSize(measureCtx, worker, &agentv1.MeasureSourceSize{
		Fs:             fs,
		SelectionPaths: sample,
		ListType:       "file_list",
		TaskId:         task.ID,
		SampleSize:     uint32(len(sample)),
		SampleSeed:     seed,
	})
	if err != nil {
		return zero, err
	}
	measurement := smartShardMeasurement{
		Entries:   int64(len(sample)),
		Readable:  int64(result.GetReadableEntries()),
		Bytes:     int64(result.GetSampledBytes()),
		Dirs:      int64(result.GetDirs()),
		DirsKnown: result.GetDirsKnown(),
		CV:        result.GetCv(),
		WorkerID:  worker.ID,
	}
	if measurement.Entries > 0 && measurement.Readable*2 < measurement.Entries {
		return zero, fmt.Errorf("only %d of %d sampled entries are readable", measurement.Readable, measurement.Entries)
	}
	return measurement, nil
}

// measureSourceSize executes the Worker-scope command. smartShardMeasure is a
// test seam; production goes through AgentCommands.
func (s *Server) measureSourceSize(ctx context.Context, worker *model.Worker, req *agentv1.MeasureSourceSize) (*agentv1.MeasureSourceSizeResult, error) {
	req.RemoteConfigVersion = worker.EffectiveConfigVersion
	if s.smartShardMeasure != nil {
		return s.smartShardMeasure(ctx, worker, req)
	}
	if s.AgentCommands == nil {
		return nil, fmt.Errorf("agent command gateway is not configured")
	}
	command := &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_MeasureSourceSize{MeasureSourceSize: req},
	}
	// The Agent only honours Command.Deadline; agentserver.Execute derives it
	// from ctx, so the context timeout reaches commandScopedContext.
	out, err := s.AgentCommands.Execute(ctx, worker.ID, "worker", "measure_source_size", command)
	if err != nil {
		return nil, err
	}
	if len(out.ResultData) == 0 {
		return nil, fmt.Errorf("empty measure_source_size result")
	}
	var result agentv1.MeasureSourceSizeResult
	if err := json.Unmarshal(out.ResultData, &result); err != nil {
		return nil, fmt.Errorf("decode measure_source_size result: %w", err)
	}
	return &result, nil
}

// planUploadedManifest implements path B. The uploaded manifest is read once
// from manifest; the caller still performs the real split from a separate
// reader. manifest must be the caller's open descriptor, not a path to reopen:
// the archive upload unlinks the temp file as soon as it is done. sourceRoot is
// the root the caller also splits with.
func (s *Server) planUploadedManifest(ctx context.Context, task *model.Task, manifest *os.File, sourceRoot string, listType model.FilterType) int {
	started := time.Now()
	proceed, outcome, reason := s.smartShardGate(task, listType)
	if !proceed {
		if outcome != "" {
			s.smartShardLog(ctx, task, outcome, "upload", []zap.Field{
				zap.Bool("list_files_known", false),
				zap.String("reason", reason),
			}, started)
		}
		return 0
	}
	settings := s.smartShardSettings()
	seed := agentcontract.SmartShardSeed(task.ID, task.ProgressEpoch)
	info, err := manifest.Stat()
	if err != nil {
		s.smartShardLog(ctx, task, "failed_measure", "upload", []zap.Field{
			zap.Bool("list_files_known", false),
			zap.String("stage", "stat"),
			logging.Err(err),
		}, started)
		return 0
	}
	sample, files, err := scanUploadedManifest(ctx, io.NewSectionReader(manifest, 0, info.Size()), sourceRoot, listType, settings.SampleSize, seed)
	if err != nil {
		s.smartShardLog(ctx, task, "failed_measure", "upload", []zap.Field{
			zap.Bool("list_files_known", false),
			zap.String("stage", "read"),
			logging.Err(err),
		}, started)
		return 0
	}
	if files == 0 {
		s.smartShardLog(ctx, task, "skipped_empty", "upload", []zap.Field{zap.Int64("list_files", 0)}, started)
		return 0
	}
	if int(files) < settings.MinFiles {
		s.smartShardLog(ctx, task, "skipped_below_files", "upload", []zap.Field{zap.Int64("list_files", files)}, started)
		return 0
	}
	measurement, err := s.measureSample(ctx, task, sample, seed)
	if err != nil {
		s.smartShardLog(ctx, task, "failed_measure", "upload", []zap.Field{
			zap.Int64("list_files", files),
			logging.Err(err),
		}, started)
		return 0
	}
	filesPerShard, shardCount := agentcontract.PlanFilesPerShard(int(files), measurement.totalBytes(int(files)),
		settings.TargetBytesPerShard, settings.MaxShards)
	if filesPerShard <= 0 || shardCount <= 1 {
		s.smartShardLog(ctx, task, "skipped_single_shard", "upload",
			append([]zap.Field{zap.Int64("list_files", files)}, measurement.statsFields()...), started)
		return 0
	}
	plannedFields := append([]zap.Field{zap.Int64("list_files", files)}, measurement.statsFields()...)
	plannedFields = append(plannedFields,
		zap.Int64("target_bytes", settings.TargetBytesPerShard),
		zap.Int("max_shards", settings.MaxShards),
		zap.Int("files_per_shard", filesPerShard),
		zap.Int("shard_count", shardCount),
	)
	s.smartShardLog(ctx, task, "planned", "upload", plannedFields, started)
	return filesPerShard
}

// filterUploadLine is the single line filter shared by the real upload split
// and the planning pass, so N and the sample cannot drift from the shards. It
// wraps rclonemodel.FilterManifestLine (the Agent's filter) with the
// Server-side path validation. outsideRoot distinguishes a line rejected for
// being outside the source root (reported and counted by the split) from
// blank/comment lines.
func filterUploadLine(rawLine, sourceRoot string, listType model.FilterType) (line string, keep, outsideRoot bool, err error) {
	line, keep, outsideRoot = rclonemodel.FilterManifestLine(rawLine, sourceRoot, listType == model.FilterDirList)
	if !keep {
		return "", false, outsideRoot, nil
	}
	if e := validateTransferPath(line); e != nil {
		return "", false, false, e
	}
	return line, true, false, nil
}

// scanUploadedManifest applies the same filter as streamManifestToShards and
// returns a reservoir sample plus the kept line count. The read is bounded and
// validated identically, so the planning pass can never accept a manifest the
// split will reject.
func scanUploadedManifest(ctx context.Context, r io.Reader, sourceRoot string, listType model.FilterType, k int, seed int64) ([]string, int64, error) {
	if k <= 0 {
		k = config.DefaultSmartShardSampleSize
	}
	reservoir := agentcontract.NewReservoir(k, seed)
	br := bufio.NewReaderSize(r, maxManifestLineBytes+1)
	var total int64
	fileLine := 0
	for {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		rawLine, readErr := readManifestLine(br)
		if errors.Is(readErr, errManifestLineTooLong) {
			return nil, 0, fmt.Errorf("manifest line %d exceeds %d bytes; a manifest line must be a path", fileLine+1, maxManifestLineBytes)
		}
		fileLine++
		line, keep, _, lineErr := filterUploadLine(rawLine, sourceRoot, listType)
		if lineErr != nil {
			return nil, 0, fmt.Errorf("manifest line %d: %w", fileLine, lineErr)
		}
		if keep {
			total++
			reservoir.Add(line)
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return nil, 0, fmt.Errorf("read manifest: %w", readErr)
		}
	}
	return reservoir.Items(), total, nil
}

// planRemoteManifest implements paths C and D before SplitManifest is sent.
// requestedPlan means the request should carry the plan fields (C); otherwise
// entriesPerShard/localManifestPath are the D result.
func (s *Server) planRemoteManifest(ctx context.Context, task *model.Task, selection *listWorkerSelection,
	fs, manifestPath, localPath string, listType model.FilterType, version string) (entriesPerShard int, planLocalPath string, requestedPlan bool) {
	started := time.Now()
	proceed, outcome, reason := s.smartShardGate(task, listType)
	if !proceed {
		if outcome != "" {
			s.smartShardLog(ctx, task, outcome, "remote_split", []zap.Field{
				zap.Bool("list_files_known", false),
				zap.String("reason", reason),
			}, started)
		}
		return 0, "", false
	}
	settings := s.smartShardSettings()
	seed := agentcontract.SmartShardSeed(task.ID, int64(crc32.ChecksumIEEE([]byte(version))))

	// C stats the sample on the split Worker itself. For a local source that is
	// only valid when the split Worker is in the source region; a cross-region
	// one would hit the same slow SFTP path as an invalid measurement Worker,
	// so fall through to D and let it wait for the source region.
	if workerHasCapability(selection.Worker, "split_manifest_plan") &&
		s.workerCanReadSource(selection.Worker, task.SourceFS, task.PinnedWorkers) &&
		s.workerEligibleForMeasureRegion(selection.Worker, task) {
		return 0, "", true
	}

	// D: the split Worker reads the manifest once, then a source-reachable
	// Worker stats the bounded sample. Region rules depend on the source type
	// (see measureRegionPolicy): a local source requires the source region, a
	// network source may use another region.
	if len(s.sourceReachableWorkers(task)) == 0 {
		s.smartShardLog(ctx, task, "skipped_unreachable_source", "remote_measure", []zap.Field{
			zap.Bool("list_files_known", false),
			zap.String("error", "no source-reachable worker"),
		}, started)
		return 0, "", false
	}
	if !workerHasCapability(selection.Worker, "measure_source_size_v2") {
		s.smartShardLog(ctx, task, "failed_measure", "remote_measure", []zap.Field{
			zap.Bool("list_files_known", false),
			zap.String("error", "split worker lacks measure_source_size_v2"),
		}, started)
		return 0, "", false
	}
	// Resolve the stat Workers before sampling and reuse them afterwards, so
	// D waits at most one MeasureTimeout.
	statCandidates, err := s.waitMeasureCandidates(ctx, task, 2)
	if err != nil {
		s.smartShardLog(ctx, task, "failed_measure", "remote_measure", []zap.Field{
			zap.Bool("list_files_known", false),
			logging.Err(err),
		}, started)
		return 0, "", false
	}
	// Downloading and reading the manifest scales with the list, so it stays
	// under the manifest build budget. Only the stat below uses MeasureTimeout.
	sampled, err := s.measureSourceSize(ctx, selection.Worker, &agentv1.MeasureSourceSize{
		ManifestFs:        fs,
		ManifestPath:      manifestPath,
		LocalManifestPath: localPath,
		TaskId:            task.ID,
		ManifestVersion:   version,
		SourceRoot:        s.sourceFilterRoot(task.SourceFS),
		ListType:          string(listType),
		SampleSize:        uint32(settings.SampleSize),
		SampleSeed:        seed,
		SampleOnly:        true,
	})
	if err != nil {
		s.smartShardLog(ctx, task, "failed_measure", "remote_measure", []zap.Field{
			zap.Bool("list_files_known", false),
			zap.String("stage", "manifest"),
			logging.Err(err),
		}, started)
		return 0, "", false
	}
	materialized := sampled.GetMaterializedPath()
	files := sampled.GetTotalEntries()
	if files == 0 {
		s.smartShardLog(ctx, task, "skipped_empty", "remote_measure", []zap.Field{zap.Uint64("list_files", 0)}, started)
		return 0, materialized, false
	}
	if files < uint64(settings.MinFiles) {
		s.smartShardLog(ctx, task, "skipped_below_files", "remote_measure", []zap.Field{zap.Uint64("list_files", files)}, started)
		return 0, materialized, false
	}
	sample := sampled.GetSampledPaths()
	if len(sample) < agentcontract.SmartShardMinSampleEntries && int64(len(sample)) < int64(files) {
		s.smartShardLog(ctx, task, "failed_measure", "remote_measure", []zap.Field{
			zap.Uint64("list_files", files),
			zap.Int("sample", len(sample)),
			zap.String("error", "sample below minimum"),
		}, started)
		return 0, materialized, false
	}
	// Sampling a large manifest can take minutes, so revalidate the stat
	// Workers without waiting: a Worker that came back online meanwhile is
	// preferred, and only an empty refresh falls back to the pre-sample list.
	// This refresh never blocks, so D still waits at most one MeasureTimeout.
	if fresh := s.measureCandidates(task, 2); len(fresh) > 0 {
		statCandidates = fresh
	}
	measurement, err := s.measureOnCandidates(ctx, task, statCandidates, sample, seed)
	if err != nil {
		s.smartShardLog(ctx, task, "failed_measure", "remote_measure", []zap.Field{
			zap.Uint64("list_files", files),
			logging.Err(err),
		}, started)
		return 0, materialized, false
	}
	filesPerShard, shardCount := agentcontract.PlanFilesPerShard(int(files), measurement.totalBytes(int(files)),
		settings.TargetBytesPerShard, settings.MaxShards)
	if filesPerShard <= 0 || shardCount <= 1 {
		s.smartShardLog(ctx, task, "skipped_single_shard", "remote_measure",
			append([]zap.Field{zap.Uint64("list_files", files)}, measurement.statsFields()...), started)
		return 0, materialized, false
	}
	plannedFields := append([]zap.Field{zap.Uint64("list_files", files)}, measurement.statsFields()...)
	plannedFields = append(plannedFields,
		zap.Int64("target_bytes", settings.TargetBytesPerShard),
		zap.Int("max_shards", settings.MaxShards),
		zap.Int("files_per_shard", filesPerShard),
		zap.Int("shard_count", shardCount),
	)
	s.smartShardLog(ctx, task, "planned", "remote_measure", plannedFields, started)
	return filesPerShard, materialized, false
}

// buildManifestSplitRequest keeps the caller's entries_per_shard unless a
// capacity plan produced a positive value. Every non-planning outcome returns
// zero, and overwriting the user's value with zero would make the Agent fall
// back to its 500,000 default, silently changing an unopted task.
func (s *Server) buildManifestSplitRequest(ctx context.Context, task *model.Task, selection *listWorkerSelection,
	fs, manifestPath, localPath string, listType model.FilterType, version string, entriesPerShard int, outputDir string) (*agentv1.SplitManifest, bool) {
	planLocalPath, planRequested := "", false
	if listType == model.FilterFileList {
		planned, local, requested := s.planRemoteManifest(ctx, task, selection, fs, manifestPath, localPath, listType, version)
		if planned > 0 {
			entriesPerShard = planned
		}
		planLocalPath, planRequested = local, requested
	}
	request := &agentv1.SplitManifest{
		Fs: fs, ManifestPath: manifestPath, LocalManifestPath: localPath,
		TaskId: task.ID, ManifestVersion: version, ListType: string(listType),
		EntriesPerShard: uint32(entriesPerShard), RemoteConfigVersion: selection.Worker.EffectiveConfigVersion,
		SourceRoot:  s.sourceFilterRoot(task.SourceFS),
		ManifestDir: outputDir,
	}
	if planLocalPath != "" {
		request.LocalManifestPath = planLocalPath
	}
	if planRequested {
		s.applySplitPlan(request, task, selection.Worker, version)
	}
	return request, planRequested
}

// workerCanReadSource applies the same eligibility rules pickSchedulableWorker
// uses, but for one specific Worker. It answers whether the split Worker may
// stat the source itself (C) rather than needing the D two-step.
func (s *Server) workerCanReadSource(worker *model.Worker, sourceFS string, pinned []string) bool {
	if worker == nil || worker.Status != model.WorkerStatusOnline ||
		worker.SchedulingDisabled || !workerHasActiveConnection(worker) {
		return false
	}
	if len(pinned) > 0 {
		allowed := false
		for _, id := range pinned {
			if strings.TrimSpace(id) == worker.ID {
				allowed = true
				break
			}
		}
		if !allowed {
			return false
		}
	}
	if region, ok := s.remoteRegionForFS(sourceFS); ok && s.regionMandatoryForFS(sourceFS) &&
		strings.TrimSpace(worker.Region) != region {
		return false
	}
	for _, remote := range s.localRemoteMountsForFS(sourceFS) {
		if model.ConfirmedMissingMountForRemote(worker, remote) {
			return false
		}
	}
	return true
}

// applySplitPlan fills the C-path planning fields on a SplitManifest request.
func (s *Server) applySplitPlan(request *agentv1.SplitManifest, task *model.Task, worker *model.Worker, version string) {
	settings := s.smartShardSettings()
	sourceFS, _ := s.listFSForWorker(task.SourceFS, worker.Region)
	request.SourceFs = sourceFS
	request.TargetBytesPerShard = uint64(settings.TargetBytesPerShard)
	request.MaxShards = uint32(settings.MaxShards)
	request.SampleSize = uint32(settings.SampleSize)
	request.SampleSeed = agentcontract.SmartShardSeed(task.ID, int64(crc32.ChecksumIEEE([]byte(version))))
	request.MeasureTimeoutMs = uint32(settings.MeasureTimeout / time.Millisecond)
	request.MinFiles = uint32(settings.MinFiles)
}

// logRemoteSplitPlan logs the conclusion the Agent reported after a C-path
// SplitManifest. Agent-side sample stats are already in the result.
func (s *Server) logRemoteSplitPlan(ctx context.Context, task *model.Task, workerID string, result *agentv1.ManifestSplitResult, started time.Time) {
	if result == nil {
		return
	}
	fields := []zap.Field{
		zap.Uint64("list_files", result.GetTotalEntries()),
		zap.Uint64("sample", result.GetSampledEntries()),
		zap.Uint64("readable", result.GetReadableEntries()),
		zap.Bool("dirs_known", result.GetDirsKnown()),
		zap.Uint64("sample_bytes", result.GetSampledBytes()),
		zap.Float64("cv", result.GetCv()),
		zap.String("worker_id", workerID),
	}
	if result.GetDirsKnown() {
		fields = append(fields, zap.Uint64("dirs", result.GetDirs()))
	}
	if result.GetPlanned() {
		settings := s.smartShardSettings()
		fields = append(fields,
			zap.Int64("target_bytes", settings.TargetBytesPerShard),
			zap.Int("max_shards", settings.MaxShards),
			zap.Uint32("files_per_shard", result.GetEntriesPerShard()),
		)
		s.smartShardLog(ctx, task, "planned", "remote_split", fields, started)
		return
	}
	outcome := result.GetPlanSkipReason()
	if outcome == "" {
		outcome = "failed_measure"
	}
	if errText := result.GetPlanSkipError(); errText != "" {
		fields = append(fields, zap.String("error", errText))
	}
	s.smartShardLog(ctx, task, outcome, "remote_split", fields, started)
}
