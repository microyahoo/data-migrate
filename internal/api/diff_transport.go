package api

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"go.uber.org/zap"
)

func (s *Server) prepareInventoryTransport(ctx context.Context, jobID, role string, worker *model.Worker) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var result agentv1.DiffInventoryResult
	err := s.executeDiffCommand(ctx, worker.ID, "build_diff_inventory", &agentv1.Command{
		Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_BuildDiffInventory{BuildDiffInventory: &agentv1.BuildDiffInventory{
			JobId: jobID, StagingPath: "raw/" + role + ".txt", Phase: agentcontract.DiffInventoryPhasePrepare,
			RemoteConfigVersion: worker.EffectiveConfigVersion,
		}},
	}, &result)
	if err != nil {
		return "", fmt.Errorf("prepare manifest workspace worker=%s: %w", worker.ID, err)
	}
	if !filepath.IsAbs(result.LocalPath) {
		return "", fmt.Errorf("worker %s did not return the manifest workspace probe; upgrade dataflux-agent", worker.ID)
	}
	return result.LocalPath, nil
}

// manifestTransportSpec converts a named local manifest path to an SFTP path
// in the same region. Manifest consumers may run outside the producer region,
// so a local remote must never be persisted as the transport contract.
func (s *Server) manifestTransportSpec(ctx context.Context, spec string) (string, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" || spec == manifestSourceDiffPrecheck {
		return "", fmt.Errorf("a remote selection manifest is required")
	}
	colon := strings.IndexByte(spec, ':')
	if colon <= 0 {
		return spec, nil
	}
	remote, ok := s.Store.GetRemoteByName(spec[:colon])
	if ok && remote.Type == "local" {
		// Older pickers stripped the leading slash even for a full path.
		// Recognize only complete configured prefixes, never partial names.
		file := spec[colon+1:]
		roots := append([]string{remote.Params["root"]}, remote.MountPoints...)
		for _, root := range roots {
			prefix := strings.Trim(root, "/")
			if prefix != "" && (file == prefix || strings.HasPrefix(file, prefix+"/")) {
				spec = spec[:colon+1] + "/" + file
				break
			}
		}
	}
	if !ok || remote.Type != "local" {
		return s.ResolveFs(spec), nil
	}
	region := strings.TrimSpace(remote.Params[dmRegionParamKey])
	if region == "" {
		return "", fmt.Errorf("local manifest remote %q has no region", remote.Name)
	}
	localPath := spec[colon+1:]
	if !filepath.IsAbs(localPath) {
		localPath = s.ResolveFs(spec)
	}
	resolved, err := s.ResolveManifestStagingPath(localPath, region)
	if err != nil {
		return "", fmt.Errorf("local manifest %q has no same-region SFTP path mapping: %w", spec, err)
	}
	s.logCtx(ctx).Info("manifest transport: local source converted",
		zap.String("source", spec),
		zap.String("resolved", resolved),
		zap.String("region", region),
		zap.String("transport", "sftp"),
	)
	return resolved, nil
}

// localManifestPath returns the absolute path and region for a named local
// manifest. Its caller must select a Worker in the same region before using it.
func (s *Server) localManifestPath(spec string) (path, region string, ok bool) {
	spec = strings.TrimSpace(spec)
	colon := strings.IndexByte(spec, ':')
	if colon <= 0 {
		return "", "", false
	}
	remote, found := s.Store.GetRemoteByName(spec[:colon])
	if !found || remote.Type != "local" {
		return "", "", false
	}
	p := remote.ResolveTaskPath(spec[colon+1:])
	if !filepath.IsAbs(p) {
		return "", "", false
	}
	return p, strings.TrimSpace(remote.Params[dmRegionParamKey]), true
}

// manifestLocalReadForWorker reports whether this Worker may read the local
// manifest path directly, and returns that path. Only a Worker in the manifest
// remote's own region can: the path is absolute in that region's mount
// namespace, so any other Worker would get ENOENT and must use SFTP instead.
func (s *Server) manifestLocalReadForWorker(sourceFS string, worker *model.Worker) (string, bool) {
	if worker == nil {
		return "", false
	}
	localPath, localRegion, isLocal := s.localManifestPath(sourceFS)
	if !isLocal || localRegion == "" || localRegion != worker.Region {
		return "", false
	}
	return localPath, true
}

func (s *Server) resolveDiffSelection(ctx context.Context, spec string) (string, string, error) {
	if strings.IndexByte(strings.TrimSpace(spec), ':') <= 0 {
		return "", "", fmt.Errorf("local selection requires a named remote with a region")
	}
	resolved, err := s.manifestTransportSpec(ctx, spec)
	if err != nil {
		return "", "", err
	}
	// Preserve absolute SFTP paths; stripping '/' changes their meaning.
	fs, path := splitDiffManifestFSPath(resolved)
	if fs == "" || path == "" {
		return "", "", fmt.Errorf("invalid selection manifest %q", spec)
	}
	return fs, path, nil
}

// resolveDiffSelectionForWorkers resolves a manifest selection spec for the
// given workers. If the manifest is on a local remote in the same region as all
// participating workers, the absolute local path is returned directly (fs="").
// Otherwise it falls back to the SFTP transport conversion.
func (s *Server) resolveDiffSelectionForWorkers(ctx context.Context, spec string, src *model.Worker, dst *listWorkerSelection) (string, string, error) {
	localPath, manifestRegion, isLocal := s.localManifestPath(spec)
	if isLocal && manifestRegion != "" {
		srcMatch := src != nil && src.Region == manifestRegion
		dstMatch := dst == nil || (dst.Worker != nil && dst.Worker.Region == manifestRegion)
		if srcMatch && dstMatch {
			s.logCtx(ctx).Info("manifest selection: local source used directly",
				zap.String("source", spec),
				zap.String("region", manifestRegion),
			)
			return "", localPath, nil
		}
	}
	return s.resolveDiffSelection(ctx, spec)
}

// selectionLocalPath is only a read optimization. Never replace the network
// source with this hint: a regional mount may be absent on an individual Agent.
func (s *Server) selectionLocalPath(ctx context.Context, fs, path string, worker *model.Worker) string {
	if worker == nil {
		return ""
	}
	if filepath.IsAbs(fs) {
		return filepath.Join(fs, filepath.FromSlash(strings.TrimLeft(path, "/")))
	}
	spec := remotePathForLog(fs, path)
	// fs/path are already canonical file coordinates. Resolving them as a
	// task path again could prepend the data root to an absolute TXT elsewhere.
	colon := strings.IndexByte(spec, ':')
	if colon <= 0 {
		return ""
	}
	remote, ok := s.Store.GetRemoteByName(spec[:colon])
	if !ok || !remote.FileSystemSFTPEnabled() {
		return ""
	}
	resolved, localized := s.sftpPathToLocal(remote, spec[colon+1:], worker.Region)
	if localized && filepath.IsAbs(resolved) {
		s.logCtx(ctx).Info("manifest selection: network source localized",
			zap.String("source", spec),
			zap.String("resolved", resolved),
			zap.String("worker_id", worker.ID),
			zap.String("region", worker.Region),
		)
		return resolved
	}
	return ""
}

func (s *Server) inventoryInput(path string, producer, processor *model.Worker) (string, string, error) {
	if producer.ID == processor.ID {
		return "", path, nil
	}
	spec, err := s.ResolveManifestStagingPath(path, producer.Region)
	if err != nil {
		if producer.Region != "" && producer.Region == processor.Region {
			// Same-region sharing remains supported without an SFTP mapping.
			return "", path, nil
		}
		return "", "", fmt.Errorf("worker_dir is not network accessible (worker=%s region=%s path=%s); configure an SFTP mapping for worker_dir: %w", producer.ID, producer.Region, path, err)
	}
	fs, file := splitDiffManifestFSPath(spec)
	return fs, file, nil
}

func (s *Server) stageDiffInputs(ctx context.Context, t *model.DiffManifestTask, src, dst, processor *model.Worker, sourcePath, destinationPath string, probe bool) (*agentv1.DiffManifestResult, error) {
	sf, sp, err := s.inventoryInput(sourcePath, src, processor)
	if err != nil {
		return nil, err
	}
	df, dp, err := s.inventoryInput(destinationPath, dst, processor)
	if err != nil {
		return nil, err
	}
	phase := agentcontract.DiffManifestPhaseStage
	if probe {
		phase = agentcontract.DiffManifestPhaseStageProbe
	}
	logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: t.ID}).Info("diff manifest: staging inputs",
		zap.String("phase", phase),
		zap.String("worker_id", processor.ID),
		zap.String("source", remotePathForLog(sf, sp)),
		zap.String("destination", remotePathForLog(df, dp)),
	)
	var result agentv1.DiffManifestResult
	sourceLocal, destinationLocal := "", ""
	if src.ID == processor.ID || (src.Region != "" && src.Region == processor.Region) {
		sourceLocal = sourcePath
	}
	if dst.ID == processor.ID || (dst.Region != "" && dst.Region == processor.Region) {
		destinationLocal = destinationPath
	}
	err = s.executeDiffCommand(ctx, processor.ID, "build_diff_manifest", &agentv1.Command{
		Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_BuildDiffManifest{BuildDiffManifest: &agentv1.BuildDiffManifest{
			JobId: t.ID, Phase: phase, ManifestFs: sf, ManifestPath: sp, TargetInventoryFs: df, TargetInventoryPath: dp,
			LocalSourcePath: sourceLocal, LocalTargetPath: destinationLocal,
			RemoteConfigVersion: processor.EffectiveConfigVersion,
		}},
	}, &result)
	if err == nil && (result.SourceRawPath == "" || result.DestinationRawPath == "") {
		err = fmt.Errorf("processor did not return staged paths; upgrade dataflux-agent")
	}
	return &result, err
}

// Prefer a data-side Worker with a usable route for the other side's artifacts.
// TODO: rank feasible processors by CPU/memory and copy placement policy.
func (s *Server) prepareDiffProcessor(ctx context.Context, t *model.DiffManifestTask, src, dst *listWorkerSelection) (*model.Worker, error) {
	sp, err := s.prepareInventoryTransport(ctx, t.ID, "source", src.Worker)
	if err != nil {
		return nil, err
	}
	dp, err := s.prepareInventoryTransport(ctx, t.ID, "destination", dst.Worker)
	if err != nil {
		return nil, err
	}
	var failures []string
	for _, processor := range []*model.Worker{src.Worker, dst.Worker} {
		probeCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		_, err := s.stageDiffInputs(probeCtx, t, src.Worker, dst.Worker, processor, sp, dp, true)
		cancel()
		if err == nil {
			return processor, nil
		}
		failures = append(failures, fmt.Sprintf("worker=%s: %v", processor.ID, err))
		if ctx.Err() != nil {
			break
		}
	}
	return nil, fmt.Errorf("inventory transfer preflight failed before listing: %s", strings.Join(failures, "; "))
}
