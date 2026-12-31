package api

import (
	"fmt"
	"strings"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
)

// regionManifestDir returns the configured shared manifest directory for a
// region, or "" when the region keeps manifests below worker_dir. Query errors
// are returned so callers fail instead of silently falling back to worker_dir.
func (s *Server) regionManifestDir(region string) (string, error) {
	region = strings.TrimSpace(region)
	if region == "" {
		return "", nil
	}
	dir, err := s.Store.GetRegionManifestDir(region)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(dir), nil
}

// applyManifestRootToCommand fills the command's manifest_dir with the Worker's
// region manifest_dir. It is applied centrally at dispatch so every
// list-first, scan and diff command carries the same root without each call
// site repeating the lookup. A region config read error fails the command.
func (s *Server) applyManifestRootToCommand(command *agentv1.Command, workerID string) error {
	if command == nil {
		return nil
	}
	if command.GetBuildListManifest() == nil && command.GetBuildDiffInventory() == nil &&
		command.GetBuildDiffManifest() == nil {
		return nil
	}
	worker, ok := s.Store.GetWorker(workerID)
	if !ok {
		// Commands to workers this Server does not know only exist in tests or
		// fakes; they keep the worker_dir fallback.
		return nil
	}
	dir, err := s.regionManifestDir(worker.Region)
	if err != nil {
		return fmt.Errorf("load region manifest_dir: %w", err)
	}
	if dir != "" && !workerHasCapability(worker, agentcontract.ManifestDirCapability) {
		// An older Agent ignores manifest_dir and would silently write below
		// worker_dir; fail the command instead.
		return fmt.Errorf("selected Agent %s does not support the region manifest_dir; upgrade dataflux-agent", worker.ID)
	}
	switch {
	case command.GetBuildListManifest() != nil:
		command.GetBuildListManifest().ManifestDir = dir
	case command.GetBuildDiffInventory() != nil:
		command.GetBuildDiffInventory().ManifestDir = dir
	case command.GetBuildDiffManifest() != nil:
		command.GetBuildDiffManifest().ManifestDir = dir
	}
	return nil
}
