package agent

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/rclonemodel"
)

// defaultMaxTopLevelEntries bounds how many names one top-level listing may
// return.
//
// The listing itself has to happen somewhere, but the *result* must not be
// unbounded: it crosses the Agent's result outbox (512MB), the Server's read
// limit (512MB) and — before this bound existed — the RC client's 30s timeout,
// all of which a directory with millions of entries blows through. 200k names
// stays far below every one of those limits, and a directory that exceeds it is
// past the point where sharding by subdirectory helps anyway.
const defaultMaxTopLevelEntries = 200_000

// maxTopLevelEntries is the live cap. Tests that drive a real Agent process
// lower it through SetMaxTopLevelEntries so the truncation fallback can be
// exercised without materializing hundreds of thousands of files.
var maxTopLevelEntries atomic.Int64

func init() { maxTopLevelEntries.Store(defaultMaxTopLevelEntries) }

// SetMaxTopLevelEntries overrides the listing cap. n below 1 is ignored, so a
// misconfigured override cannot make every listing look truncated.
func SetMaxTopLevelEntries(n int) {
	if n > 0 {
		maxTopLevelEntries.Store(int64(n))
	}
}

// listTopLevel streams the immediate children of fs+remote.
//
// It runs the rclone binary (`lsf --max-depth 1`) because that streams to
// stdout: peak memory is one line, no matter how large the directory. The RC
// alternative, operations/list, buffers the whole directory inside rclone — a
// multi-million-entry root peaks at gigabytes — so a Worker without a binary
// cannot list safely at all and is reported as misconfigured rather than
// silently degrading. Every deployment sets one: k8s via RCLONE_BINARY,
// bare metal via install-agent.sh.
//
// A target that is itself a single file is reported as an error matching
// isNotADirectoryErr's contract ("is a file not a directory"), because the scan
// rewrites those tasks to a single-file copy. `lsf` does not signal that case
// (it prints the name), so the fs is probed first. When that probe fails and
// the listing looks like a file root, resolving the ambiguity is the scan's
// job: it owns the shard plan and the one place that rule is implemented.
//
// A positive firstEntryTimeout bounds the wait for the first line. rclone reads
// a directory with one backend call and prints nothing until it returns
// (measured: 15.8 minutes on a million-entry SFTP root), so a root that is
// still silent after the bound is too large to shard by its top-level entries.
// The listing is stopped and reported truncated with no sample; the scan then
// builds a recursive manifest, which reads the root once instead of twice. The
// scan passes a bound; the browse paths pass 0.
func (e *Executor) listTopLevel(ctx context.Context, fs, remote string, firstEntryTimeout time.Duration) (rclonemodel.TopLevelListing, error) {
	if strings.TrimSpace(e.cfg.RcloneBinary) == "" {
		return rclonemodel.TopLevelListing{}, fmt.Errorf("rclone binary is required for top-level listings")
	}
	// The scan turns a single-file source into a file_list task. `lsf` cannot
	// tell us the target is a file, so keep the signal the RC call produced.
	//
	// operations/fsinfo constructs the fs and stats only its root: a file fails
	// with "is a file not a directory" without listing the parent, and a huge
	// directory answers in milliseconds even over SFTP (verified on a
	// million-entry vepfs root). operations/stat is the wrong probe here: on a
	// backend without native stat it falls back to listing the parent and can
	// hang for the whole command deadline.
	//
	// Any other probe error is non-fatal. A slow or statless backend may not
	// answer within the RC client timeout, but the streaming lsf below can
	// still list it; only the explicit single-file signal changes the plan.
	// Log it anyway: a later bad plan has to be traceable to the probe.
	target := remotePath(fs, remote)
	if infoErr := e.rclone.FsInfo(ctx, target); isNotADirectoryErr(infoErr) {
		return rclonemodel.TopLevelListing{}, fmt.Errorf("source %q: is a file not a directory", fs)
	} else if infoErr != nil {
		e.logCtx(ctx).Warn("top-level probe failed; falling back to the listing",
			zap.String("target", target),
			logging.Err(infoErr))
	}
	listing, err := e.streamTopLevelListing(ctx, fs, remote, firstEntryTimeout)
	if err != nil {
		return rclonemodel.TopLevelListing{}, err
	}
	return listing, nil
}

// isNotADirectoryErr mirrors api.isNotADirectoryErr: rclone reports an fs
// rooted at a single file with HTTP 500 and "is a file not a directory".
func isNotADirectoryErr(err error) bool {
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "is a file not a directory")
}

// streamTopLevelListing reads `lsf --max-depth 1`. A positive
// firstEntryTimeout (scan only) stops the listing when no line has arrived in
// time; the bound ends at the first line, so a slow tail is never cut short.
func (e *Executor) streamTopLevelListing(ctx context.Context, fs, remote string, firstEntryTimeout time.Duration) (rclonemodel.TopLevelListing, error) {
	target := remotePath(fs, remote)
	// -q keeps rclone's per-entry NOTICEs ("Can't follow symlink …") out of the
	// stderr buffer below, which nothing reads until the process exits. A root
	// full of unreadable symlinks would otherwise collect megabytes of text.
	// ERROR lines survive -q, so the failure path still reports a reason.
	cmd, err := e.rcloneCommand(ctx, "lsf", target, "--max-depth", "1", "-q")
	if err != nil {
		return rclonemodel.TopLevelListing{}, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return rclonemodel.TopLevelListing{}, err
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return rclonemodel.TopLevelListing{}, err
	}

	// The first-entry timer kills lsf if the directory read has not returned in
	// time. Killing closes stdout, so the read loop below ends on its own. The
	// first line stops the timer; if Stop reports the timer already fired, the
	// kill is under way and the listing counts as timed out.
	var firstEntry *time.Timer
	var timedOut atomic.Bool
	if firstEntryTimeout > 0 {
		firstEntry = time.AfterFunc(firstEntryTimeout, func() {
			timedOut.Store(true)
			_ = cmd.Process.Kill()
		})
		defer firstEntry.Stop()
	}
	stoppedByTimeout := func() (rclonemodel.TopLevelListing, error) {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		e.logCtx(ctx).Warn("top-level listing produced no entry before the timeout; treating the root as too large to shard by entry",
			zap.String("target", target),
			zap.Float64("first_entry_timeout_ms", float64(firstEntryTimeout)/float64(time.Millisecond)))
		return rclonemodel.TopLevelListing{Truncated: true, FirstEntryTimedOut: true}, nil
	}

	listing := rclonemodel.TopLevelListing{
		Directories: make([]string, 0, 64),
		Files:       make([]string, 0, 64),
	}
	sawEntry := false
	scanner := newLargeScanner(stdout)
	for scanner.Scan() {
		// Only the line terminator is stripped: a leading or trailing space is
		// part of the name, and these names become the shard's filter rules.
		// Trimming them would retarget the rule at a path that does not exist
		// and the copy would quietly transfer nothing.
		entry := strings.TrimSuffix(scanner.Text(), "\r")
		if !sawEntry {
			sawEntry = true
			if firstEntry != nil && !firstEntry.Stop() {
				return stoppedByTimeout()
			}
		}
		if entry == "" {
			continue
		}
		// rclone's lsf marks directories with a trailing slash.
		if name, isDir := strings.CutSuffix(entry, "/"); isDir {
			listing.Directories = append(listing.Directories, name)
		} else {
			listing.Files = append(listing.Files, entry)
		}
		if len(listing.Directories)+len(listing.Files) >= int(maxTopLevelEntries.Load()) {
			// Stop reading here: the first cap entries are a usable prefix for the
			// browse endpoints, and the scan caller re-lists the whole root anyway.
			listing.Truncated = true
			break
		}
	}
	if timedOut.Load() && !sawEntry {
		return stoppedByTimeout()
	}
	if listing.Truncated {
		// Stop the producer and reap it, but keep what was read: browse callers
		// render and search this prefix, and a scan caller discards it itself.
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return listing, nil
	}
	if err := scanner.Err(); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return rclonemodel.TopLevelListing{}, err
	}
	if err := cmd.Wait(); err != nil {
		return rclonemodel.TopLevelListing{}, fmt.Errorf("rclone lsf %s: %w: %s", target, err, strings.TrimSpace(stderr.String()))
	}
	return listing, nil
}
