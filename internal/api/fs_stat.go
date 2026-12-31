package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// AgentStatQuerier is intentionally separate from AgentCommandExecutor: a
// path probe is idempotent and read-only, so it uses the direct best-effort
// control-stream query instead of creating a durable command and its database
// transactions. Both the local POSIX stat route and the rclone operations/stat
// route use this transport.
type AgentStatQuerier interface {
	QueryStat(context.Context, string, *agentv1.StatQuery) (*agentv1.StatQueryResult, error)
}

// This file owns the routing and execution of GET /api/fs/stat.
//
// The endpoint answers one question — does this path exist, and is it a
// directory — and there are two ways to answer it:
//
//	the local route   a POSIX stat on the selected Worker, when the path lives
//	                  in that Worker's own filesystem namespace;
//	the rclone route  rclone's operations/stat, for everything else.
//
// The local route exists because rclone's operations/stat degrades to
// enumerating the parent directory when the target is missing. On a large mount
// that is 0.7–1.7s for a question the kernel answers in about a microsecond,
// and the 5s probe budget then reports the timeout as "unknown".
//
// Routing is decided in exactly one place (canStatLocally) so the rules cannot
// drift apart from the listing endpoints, which share listFSForWorker.

// errStatPathNoResult reports an Agent that answered without a result body.
// It is a probe failure, never evidence that the path is absent.
var errStatPathNoResult = errors.New("Agent returned no stat result")

// errStatQueryUnsupported means the connected Agent cannot answer transient
// probes at all. There is deliberately no durable fallback, so callers get an
// explicit service-unavailable error instead of a generic 502.
var errStatQueryUnsupported = errors.New("Agent does not support fs/stat path probes")

// statPathUnknownError turns the Agent's UNKNOWN reason into the error the
// picker renders as "unknown". An empty reason still produces an error: the
// caller must never read UNKNOWN as "does not exist".
func statPathUnknownError(reason string) error {
	if strings.TrimSpace(reason) == "" {
		return errors.New("path probe was inconclusive")
	}
	return fmt.Errorf("path probe was inconclusive: %s", reason)
}

// splitWholePath normalises the two ways a caller addresses a path into
// rclone's "root + relative sub path" split.
//
// fsStatInput accepts both shapes:
//
//   - the directory browser sends fs="<remote>:" plus remote="<sub path>";
//   - path validation puts the whole path in fs and leaves remote empty.
//
// Only the second shape needs splitting, and only when fs actually carries a
// sub path. The three conditions below are load-bearing; changing any of them
// changes what canStatLocally sees:
//
//   - colon > 0 rejects on-the-fly specs such as ":local,opt:/path", where the
//     leading colon is not a remote name;
//   - colon < len(fs)-1 keeps a bare "name:" root unsplit, so statRemote stays
//     empty and statFS keeps its trailing colon;
//   - the remote == "" guard keeps an already-split root intact; re-splitting
//     it would move part of the root into the sub path.
func splitWholePath(fs, remote string) (statFS, statRemote string) {
	statFS, statRemote = fs, remote
	if remote != "" {
		return statFS, statRemote
	}
	if colon := strings.IndexByte(fs, ':'); colon > 0 && colon < len(fs)-1 {
		statFS, statRemote = fs[:colon+1], fs[colon+1:]
	}
	return statFS, statRemote
}

// canStatLocally reports whether a POSIX stat on selection.Worker answers for
// statFS, i.e. whether selection.FS is an absolute path in that Worker's own
// filesystem namespace.
//
// statFS must be splitWholePath's output (the "name:" root form or a bare
// path). Passing anything else breaks the region check:
//
//   - the raw input ("nas:/data/set") happens to work, because
//     remoteRegionForFS only reads the part before the first colon;
//   - selection.FS does not: for a pure local remote it has already been
//     resolved to the mount path ("/mnt/nas/..."), which has no colon, so
//     remoteRegionForFS reports "no region" and every local probe would fall
//     back to rclone. That failure is invisible in the cross-region SFTP tests,
//     which expect the rclone route anyway.
func (s *Server) canStatLocally(statFS string, selection *listWorkerSelection) bool {
	if selection == nil || selection.Client == nil || selection.Worker == nil {
		return false
	}
	// An Agent that predates stat_local cannot serve the POSIX route, so route
	// the probe through rclone instead. The transient transport itself still
	// requires stat_transient, negotiated by QueryStat; Agents without it get
	// an explicit unsupported-Agent error, not a durable fallback.
	if !workerHasCapability(selection.Worker, "stat_local") {
		return false
	}
	// listFSForWorker decides this from the remote type and the Worker's region.
	// Reuse it instead of re-deriving: it already encodes the counter-intuitive
	// "cross-region SFTP must use the network form" branch.
	if !selection.LocalPath {
		return false
	}
	// A bare path has no remote, so being worker-local is the whole proof.
	if strings.IndexByte(statFS, ':') <= 0 {
		return true
	}
	// A remote-referencing path additionally needs the Worker to be in the
	// remote's own region. This is not redundant with LocalPath: a filesystem
	// remote with SFTP enabled is NOT region-mandatory (regionMandatoryForFS
	// returns false), so pickSchedulableWorker may fall back to a cross-region
	// Worker, and listFSForWorker's cross-region branch is skipped entirely when
	// dm_region is empty — it returns the bare mount path and LocalPath=true.
	// Without this check such a Worker would stat a path it cannot see and
	// report "does not exist" for data that is present elsewhere.
	//
	// No region information means the proof is impossible, so fall back rather
	// than guess.
	region, ok := s.remoteRegionForFS(statFS)
	if !ok {
		return false
	}
	return strings.TrimSpace(selection.Worker.Region) == region
}

// probeLocalStat asks the connected Agent for a POSIX stat over the transient
// best-effort channel. There is no durable fallback: the durable stat_path
// route was the source of the database pressure this endpoint is replacing.
func (s *Server) probeLocalStat(ctx context.Context, selection *listWorkerSelection, path string) (*agentv1.StatPathResult, error) {
	if s.AgentStatQueries == nil {
		return nil, errors.New("Agent stat query gateway is not configured")
	}
	result, err := s.AgentStatQueries.QueryStat(ctx, selection.Worker.ID, &agentv1.StatQuery{LocalPath: path})
	if err != nil {
		return nil, statQueryError(err)
	}
	if result == nil {
		return nil, errStatPathNoResult
	}
	return &agentv1.StatPathResult{
		State: result.GetState(),
		IsDir: result.GetIsDir(),
		Error: result.GetError(),
	}, nil
}

func statQueryError(err error) error {
	if errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded {
		return context.DeadlineExceeded
	}
	if errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled {
		return context.Canceled
	}
	if status.Code(err) == codes.FailedPrecondition {
		return errStatQueryUnsupported
	}
	return err
}

// localStatPathForWorker builds the absolute path a POSIX stat should use from
// the worker-local root (selection.FS) and the sub path.
//
// ok is false whenever the result would not be a plain absolute path:
//
//   - "remote:/path" is the cross-region SFTP form. Probing it locally would
//     stat a directory that does not exist on this Worker and report "absent"
//     for data that is present elsewhere;
//   - ":local,links:/path" is an rclone on-the-fly spec, not a filesystem path;
//   - a relative path would resolve against the Agent's working directory.
//
// The join itself is joinRootSubPath, shared with localProbePath. Only the
// prefix rule differs between the two: this one rejects a remote-name prefix
// instead of preserving it. Keeping a second copy of the join here would let the
// POSIX route and the rclone route disagree about the same path — one reporting
// "exists", the other "does not exist" — with neither side obviously wrong.
func localStatPathForWorker(fsRoot, subPath string) (string, bool) {
	fsRoot = strings.TrimSpace(fsRoot)
	// A worker-local path is absolute and carries no remote name. A colon
	// anywhere in the root disqualifies it: the two forms that can contain one
	// ("remote:path" and ":local,opt:path") both address something other than
	// this Worker's filesystem.
	if !strings.HasPrefix(fsRoot, "/") || strings.IndexByte(fsRoot, ':') > 0 {
		return "", false
	}
	return joinRootSubPath(fsRoot, strings.TrimSpace(subPath)), true
}

// mapStatPathResult converts the Agent's three-valued answer into the API
// response.
//
// ABSENT is the only state that may become exists=false. UNKNOWN — a permission
// error, a failed probe — must surface as an error so the picker renders
// "unknown" rather than telling the user the path is gone.
func mapStatPathResult(result *agentv1.StatPathResult) (*fsStatOutput, error) {
	if result == nil {
		return nil, fsStatProbeError(errStatPathNoResult)
	}
	switch result.GetState() {
	case agentv1.StatPathState_STAT_PATH_STATE_PRESENT:
		isDir := result.GetIsDir()
		return &fsStatOutput{Body: fsStatResponse{Exists: true, IsDir: &isDir}}, nil
	case agentv1.StatPathState_STAT_PATH_STATE_ABSENT:
		return &fsStatOutput{Body: fsStatResponse{Exists: false}}, nil
	default:
		return nil, fsStatProbeError(statPathUnknownError(result.GetError()))
	}
}

// probeRcloneStat probes through rclone's operations/stat over the transient
// best-effort channel, keeping the two-phase fallback that predates the local
// route. The Server keeps the directory fallback policy and issues the second
// query itself so the Agent stays a single-call primitive.
//
// Phase 1 stats the sub path: rclone answers a file directly and resolves a
// directory by listing its parent, which is cheap for the usual "pick a huge
// root" case on a worker-local mount. Some backends (SFTP) cannot see a
// directory from the remote root and return null, so phase 2 stats the whole
// path as its own fs root — that form lists the target directory itself and can
// time out on a huge root; the timeout is reported as unknown, never as missing.
func (s *Server) probeRcloneStat(ctx context.Context, selection *listWorkerSelection, statFS, statRemote string) (*agentv1.StatPathResult, error) {
	if s.AgentStatQueries == nil {
		return nil, errors.New("Agent stat query gateway is not configured")
	}
	remoteConfigVersion := ""
	if selection.Worker != nil {
		remoteConfigVersion = selection.Worker.EffectiveConfigVersion
	}
	// Phase 1 stats the sub path against the resolved root (selection.FS), not
	// the raw statFS: for a cross-region SFTP remote the resolved root is the
	// network form ("vepfs:/"), which is what selects the remote's own backend.
	first, err := s.AgentStatQueries.QueryStat(ctx, selection.Worker.ID, &agentv1.StatQuery{
		Fs:                  selection.FS,
		Remote:              statRemote,
		RemoteConfigVersion: remoteConfigVersion,
	})
	if err != nil {
		return nil, statQueryError(err)
	}
	if first == nil {
		return nil, errStatPathNoResult
	}
	if first.GetState() != agentv1.StatPathState_STAT_PATH_STATE_ABSENT || !s.statDirFallbackAllowed(statFS, statRemote) {
		return statPathResultFromQuery(first), nil
	}
	// S3 would report any prefix as an existing directory when statted as a
	// root, so only bucket roots use this fallback there. localProbePath avoids
	// doubling the root for a named remote whose sub path already contains it
	// (alias conversion).
	second, err := s.AgentStatQueries.QueryStat(ctx, selection.Worker.ID, &agentv1.StatQuery{
		Fs:                  localProbePath(selection.FS, statRemote),
		RemoteConfigVersion: remoteConfigVersion,
	})
	if err != nil {
		return nil, statQueryError(err)
	}
	if second == nil {
		return nil, errStatPathNoResult
	}
	if second.GetState() == agentv1.StatPathState_STAT_PATH_STATE_UNKNOWN {
		// Preserve the pre-transient mapping for phase-2 errors: rclone
		// reports a file root as "is a file not a directory" and a missing
		// directory root as a 404 "directory not found".
		errText := second.GetError()
		if errText != "" {
			errFromAgent := errors.New(errText)
			switch {
			case isNotADirectoryErr(errFromAgent):
				return &agentv1.StatPathResult{State: agentv1.StatPathState_STAT_PATH_STATE_PRESENT}, nil
			case (second.GetHttpStatus() == 0 || second.GetHttpStatus() == http.StatusNotFound) && isDirectoryNotFoundErr(errFromAgent):
				return &agentv1.StatPathResult{State: agentv1.StatPathState_STAT_PATH_STATE_ABSENT}, nil
			}
		}
	}
	return statPathResultFromQuery(second), nil
}

func statPathResultFromQuery(result *agentv1.StatQueryResult) *agentv1.StatPathResult {
	return &agentv1.StatPathResult{
		State: result.GetState(),
		IsDir: result.GetIsDir(),
		Error: result.GetError(),
	}
}
