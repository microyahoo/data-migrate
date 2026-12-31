package agent

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

// statLocalPath answers "does this path exist, and is it a directory" with a
// POSIX stat on the Agent's own filesystem namespace.
//
// It exists because rclone's operations/stat degrades to enumerating the parent
// directory when the target is missing: on a 200k-entry mount that turns a
// microsecond question into a 0.7–1.7s one, and the probe budget (5s) reports
// the timeout as "unknown". The Agent is already on the host that holds the
// mount, so it can answer directly.
//
// Semantics deliberately mirror rclone's local backend, which stats the link
// itself rather than its target:
//
//   - a symlink is PRESENT even when it dangles, so switching the Server to
//     this path cannot turn an existing entry into "does not exist". Presence
//     comes from Lstat, so it holds even when the target cannot be inspected;
//   - is_dir follows the link, so a link to a directory reports a directory.
//     That is the one intentional difference from rclone, which reports every
//     symlink as a file.
//
// "Presence is known" and "type is known" are separate questions: a dangling
// link has both (present, not a directory, matching rclone), while a link whose
// target is unreadable or loops has only the first. That second case is UNKNOWN
// rather than PRESENT — reporting it as a file would be a guess, and the caller
// renders PRESENT as a definitive answer.
//
// Errors are never signalled through the error return: a missing path is a
// legitimate answer (ABSENT), and a permission problem is UNKNOWN, never
// ABSENT. Callers must not have to parse an error string to learn existence —
// that string matching is what made the old rclone path report a permission
// error as "does not exist".
func statLocalPath(p string) (*agentv1.StatPathResult, error) {
	// Relative paths would resolve against the Agent's working directory, which
	// has nothing to do with the remote the user selected. Reject rather than
	// guess.
	if !filepath.IsAbs(p) {
		return &agentv1.StatPathResult{
			State: agentv1.StatPathState_STAT_PATH_STATE_UNKNOWN,
			Error: "path must be absolute",
		}, nil
	}
	info, err := os.Lstat(p)
	if err != nil {
		return classifyStatPathError(err), nil
	}
	if info.Mode()&os.ModeSymlink != 0 {
		target, statErr := os.Stat(p)
		switch {
		case statErr == nil:
			// Follow the link so is_dir reflects what the user selected.
			info = target
		case errors.Is(statErr, fs.ErrNotExist):
			// Dangling link: Lstat already proved the entry exists, and rclone
			// reports it as a file. Keep that answer.
		default:
			// The link exists but its target cannot be inspected (EACCES on a
			// parent, ELOOP, ...). Presence is known, the type is not.
			return classifyStatPathError(statErr), nil
		}
	}
	return &agentv1.StatPathResult{
		State: agentv1.StatPathState_STAT_PATH_STATE_PRESENT,
		IsDir: info.IsDir(),
	}, nil
}

// classifyStatPathError maps a stat failure onto the three-valued result.
//
// Only "not exist" may become ABSENT. Everything else — permissions above all —
// is UNKNOWN, because the caller renders ABSENT as a definitive answer and a
// permission error must never read as "the path is gone".
func classifyStatPathError(err error) *agentv1.StatPathResult {
	if errors.Is(err, fs.ErrNotExist) {
		return &agentv1.StatPathResult{State: agentv1.StatPathState_STAT_PATH_STATE_ABSENT}
	}
	return &agentv1.StatPathResult{
		State: agentv1.StatPathState_STAT_PATH_STATE_UNKNOWN,
		Error: err.Error(),
	}
}
