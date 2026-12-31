// Package rclonemodel contains transport-neutral values shared by the
// control plane and the Worker Agent. It deliberately contains no RC client or
// network code, so the Server cannot reach rclone directly through this package.
package rclonemodel

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// FilterRootFromFS extracts the filesystem path component of a source fs spec,
// i.e. everything after the first "remote:" prefix, trimmed of surrounding
// slashes. For "sftp-a:/mnt/a/dataset" it returns "mnt/a/dataset"; for a bare
// local path "/mnt/a/dataset" it returns "mnt/a/dataset"; for "remote:" it
// returns "". The result is the prefix that absolute manifest entries carry
// when a user pastes full paths copied from a shell.
func FilterRootFromFS(sourceFS string) string {
	s := strings.TrimSpace(sourceFS)
	if colon := strings.IndexByte(s, ':'); colon >= 0 {
		s = s[colon+1:]
	}
	return strings.Trim(s, "/")
}

// RelativizeFilterPath converts one manifest/filter line into a path relative
// to the source transfer root, so rclone filters (which match relative to the
// transfer root) line up regardless of whether the user pasted an absolute or
// a relative path.
//
//   - Relative lines ("subdir/file.txt") are returned as-is (only leading
//     slashes trimmed), matching the long-standing textarea convention.
//   - Absolute lines ("/mnt/a/dataset/subdir/file.txt") that live under the
//     source root have the root stripped, yielding "subdir/file.txt", and
//     inRoot is true.
//   - Absolute lines that do NOT live under the source root are returned with
//     leading slashes trimmed and inRoot is false, so callers can report or
//     skip them instead of silently mismatching.
//
// A line is treated as absolute only when it begins with "/". When root is
// empty (source is a remote/mount root) every absolute line is considered
// in-root and simply has its leading slashes trimmed.
func RelativizeFilterPath(root, line string) (rel string, inRoot bool) {
	trimmed := strings.TrimSpace(line)
	if !strings.HasPrefix(trimmed, "/") {
		return strings.TrimLeft(trimmed, "/"), true
	}
	abs := strings.TrimLeft(trimmed, "/")
	if root == "" {
		return abs, true
	}
	if abs == root {
		return "", true
	}
	if strings.HasPrefix(abs, root+"/") {
		return abs[len(root)+1:], true
	}
	return abs, false
}

// MaxManifestLineBytes bounds one manifest line before it is buffered whole.
// A manifest line is a path, so anything above this is a binary file uploaded
// by mistake. The Server reads with a buffer of MaxManifestLineBytes+1 (one
// byte for the newline); the Agent's bufio.Scanner counts the delimiter against
// its buffer, so a raw line exactly at the boundary can be accepted on one side
// and rejected on the other. Uploads stay far below it because every path is
// additionally bounded by maxInlineFilterPathBytesPerLine (4 KiB); the limit
// exists only to reject a binary file uploaded as a manifest.
const MaxManifestLineBytes = 64 << 10

// FilterManifestLine is the one manifest line filter shared by the Server and
// the Agent, each of which used to carry its own copy; both sides must agree
// line for line, so there is deliberately no second implementation. Blank and
// '#' lines are dropped. A file_list line ending in '/' names a directory,
// which rclone does not copy, so it is dropped too; dir_list keeps it (adding
// the trailing slash when missing). On keep, line is the path relative to
// sourceRoot. On outsideRoot, line is the trimmed original for skip reports.
func FilterManifestLine(rawLine, sourceRoot string, dirList bool) (line string, keep, outsideRoot bool) {
	line = strings.TrimSpace(rawLine)
	if line == "" || strings.HasPrefix(line, "#") {
		return "", false, false
	}
	relativized, inRoot := RelativizeFilterPath(sourceRoot, line)
	if !inRoot {
		return line, false, true
	}
	if relativized == "" {
		return "", false, false
	}
	if dirList {
		if !strings.HasSuffix(relativized, "/") {
			relativized += "/"
		}
		return relativized, true, false
	}
	// A file_list directory entry is never copied by --files-from-raw. Drop it
	// here so planning and splitting count the same files.
	if strings.HasSuffix(relativized, "/") {
		return "", false, false
	}
	return relativized, true, false
}

type HTTPError struct {
	Path       string
	StatusCode int
	Body       string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("rc call %s failed: status=%d body=%s", e.Path, e.StatusCode, e.Body)
}

type JobConfig struct {
	BWLimit            string
	Transfers          int
	Checkers           int
	Files              []string
	Dirs               []string
	MinAge             string
	Update             bool
	IgnoreExisting     bool
	CheckSum           bool
	IgnoreTimes        bool
	MultiThreadCutoff  string
	MultiThreadStreams int
	NoUpdateModTime    *bool
	Metadata           bool
	Links              bool
	FilesFromRaw       string
	NoTraverse         bool
	DryRun             bool
	// KnownFiles, when true, tells includeRules that every entry in Files
	// is confirmed to be a regular file (not a directory). This lets the
	// filter emit a single exact-match rule per path instead of the
	// file+glob pair ("/p" and "/p/**").
	KnownFiles bool
}

type JobStatus struct {
	ExecuteID string `json:"executeId"`
	ID        int64  `json:"id"`
	Group     string `json:"group"`
	Finished  bool   `json:"finished"`
	Success   bool   `json:"success"`
	Error     string `json:"error"`
	Progress  float64
	StartTime string          `json:"startTime"`
	EndTime   string          `json:"endTime"`
	Output    json.RawMessage `json:"output,omitempty"`
}

type JobList struct {
	ExecuteID   string  `json:"executeId"`
	JobIDs      []int64 `json:"jobids"`
	RunningIDs  []int64 `json:"runningIds"`
	FinishedIDs []int64 `json:"finishedIds"`
}

type SizeResult struct {
	Count int64 `json:"count"`
	Bytes int64 `json:"bytes"`
}

// TopLevelListing is the immediate children of a directory split into
// directories and files. Truncated reports that the directory held more entries
// than the Agent was willing to materialize, so the slices are only a sample
// and callers must not treat them as the complete listing.
//
// "Non-recursive" does not bound this work: a flat directory with millions of
// files has millions of immediate children. Returning them inline is what blew
// past the 30s RC timeout and the Server's 512MB result cap, so the Agent
// streams the directory and stops at a cap instead.
type TopLevelListing struct {
	Directories []string
	Files       []string
	Truncated   bool
	// FirstEntryTimedOut reports that a scan's listing produced no line within
	// its first-entry bound and was stopped. rclone prints nothing until it has
	// read the whole directory, so this means the root is too large to shard by
	// top-level entries. Truncated is also set and the slices are empty.
	FirstEntryTimedOut bool
}

type ListItem struct {
	Path    string            `json:"Path"`
	Name    string            `json:"Name"`
	Size    int64             `json:"Size"`
	ModTime time.Time         `json:"ModTime"`
	IsDir   bool              `json:"IsDir"`
	Hashes  map[string]string `json:"Hashes,omitempty"`
}

type Progress struct {
	BytesDone        int64    `json:"bytes_done"`
	BytesTotal       int64    `json:"bytes_total"`
	Speed            float64  `json:"speed"`
	SpeedValid       bool     `json:"-"`
	ObservationPhase string   `json:"-"`
	Transfers        int64    `json:"transfers"`
	TotalTransfers   int64    `json:"total_transfers"`
	Checks           int64    `json:"checks"`
	Errors           int64    `json:"errors"`
	ETA              *int64   `json:"eta,omitempty"`
	Transferring     []string `json:"transferring,omitempty"`
}
