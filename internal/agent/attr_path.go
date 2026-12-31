package agent

import (
	"path"
	"path/filepath"
	"strings"
)

// This file owns how one line of a path list becomes a local stat target.
//
// The export writes the "path" column as a path RELATIVE to the source root,
// regardless of what the input looked like. Absolute input is accepted (the
// file-list picker and the sync-task filter paths both allow it) but is
// normalized by stripping the source root, so a consumer can always do
// `cd "$source_root"` and reach every file.
//
// Why not echo the input form: a list mixing absolute and relative paths has no
// single interpretation for the consumer (where do you cd? can md5sum -c run
// directly?). Normalizing is the only rule that keeps the column self-describing.

// resolveAttrPath normalizes one list line into a local stat path plus the
// relative path that goes into the TSV.
//
// Absolute paths must pass a prefix check first. The line may be in display form
// (the business-visible prefix an alias maps onto the storage) or actual form
// (the real mount path). Both candidates are tried and the LONGEST matching
// prefix wins -- taking the first hit in array order breaks when display is a
// prefix of actual (display=/mnt/data, actual=/mnt/data/bucket), where an actual
// path would strip to "bucket/x" and stat /mnt/data/bucket/bucket/x.
//
// A line that matches no prefix points outside the source root; the caller
// counts it as skipped rather than statting a path that cannot exist.
func resolveAttrPath(raw, sourceRoot, sourceRootDisplay string) (localPath, rel string, ok bool) {
	line := normalizeAttrListLine(raw)
	if line == "" || strings.HasPrefix(line, "#") {
		return "", "", false
	}
	if !strings.HasPrefix(line, "/") {
		// Relative: the list is already relative to the source root.
		rel, ok = cleanRelativeListPath(line)
		if !ok {
			return "", "", false
		}
		return filepath.Join(sourceRoot, filepath.FromSlash(rel)), rel, true
	}
	// Absolute: longest matching prefix among the candidates.
	best, bestLen := "", 0
	for _, root := range []string{sourceRootDisplay, sourceRoot} {
		if root == "" {
			continue
		}
		if stripped, ok := stripPathPrefix(line, root); ok && len(root) > bestLen {
			best, bestLen = stripped, len(root)
		}
	}
	if bestLen == 0 || best == "" {
		// No prefix matched, or the line names the root itself (not a file).
		return "", "", false
	}
	// Clean the stripped remainder: "/root/a/./b" and "/root/a/b" name the same
	// file, and the relative branch above already cleans. Leaving this out made
	// the two input forms produce two different "path" cells for one file.
	best = path.Clean(best)
	if best == "." || best == ".." || strings.HasPrefix(best, "../") || strings.Contains(best, "/../") {
		return "", "", false
	}
	return filepath.Join(sourceRoot, filepath.FromSlash(best)), best, true
}

// cleanRelativeListPath applies the ONE canonicalisation rule for a path that
// is relative to the source root: POSIX-clean it and reject escapes.
//
// It exists so the materialize phase and the attrs phase cannot drift. The
// materialize phase runs it BEFORE sort -u (so "./a" and "a" collapse to one
// line), and the attrs phase runs it on every line it reads (so a list produced
// by someone else is still normalised). Two copies of this rule is how the two
// phases would disagree about what "the same path" means.
//
// ok=false means "not a usable path": empty, ".", or an escape.
func cleanRelativeListPath(line string) (string, bool) {
	cleaned := path.Clean(line)
	if cleaned == "." || cleaned == ".." ||
		strings.HasPrefix(cleaned, "../") || strings.Contains(cleaned, "/../") {
		return "", false
	}
	return cleaned, true
}

// normalizeAttrListLine strips only the line terminator and rejects the blank
// and comment forms. It deliberately does NOT trim whitespace.
//
// A file name may legally begin or end with a space: POSIX forbids only "/" and
// NUL. Trimming the whole line rewrites the name, and the rewritten name then
// fails to stat and is counted as "missing" -- a silent data loss reported as a
// normal, expected condition. Measured: a list containing "d/trail.txt " lost
// that file while the phase still reported success.
//
// Only absolute paths are trimmed, and only for leading whitespace: those come
// from a user pasting an indented list, where the indentation is noise and can
// never be part of a path the user meant to name. Relative paths are passed
// through byte for byte.
//
// This function is the single definition of "what a clean list line looks
// line" and is shared with the materialize phase, which cleans the selection
// BEFORE sorting it (so that "./a" and "a" collapse to one entry). Keeping two
// copies of this rule is how the two phases would drift apart.
func normalizeAttrListLine(raw string) string {
	// TrimRight over "\r\n" rather than TrimSuffix over "\n": the list may use
	// CRLF, and a trailing "\r" would otherwise end up inside the file name.
	line := strings.TrimRight(raw, "\r\n")
	// A line of ONLY whitespace is treated as blank, not as a file named "   ".
	//
	// This is the one place where bytes are discarded, and it is a deliberate
	// trade: a whitespace-only line in a pasted selection is overwhelmingly a
	// blank line, while a file whose entire name is spaces cannot be described
	// in a line-oriented format anyway (see the newline discussion for the same
	// class of limitation). Any line with at least one non-space byte keeps
	// every byte it had.
	if strings.TrimSpace(line) == "" {
		return ""
	}
	if strings.HasPrefix(line, "#") {
		return line
	}
	// Absolute paths come from a pasted list, where an indent is noise and can
	// never be part of the intended path.
	if strings.HasPrefix(line, "/") {
		return strings.TrimSpace(line)
	}
	return line
}

// stripPathPrefix removes prefix from p on a path-segment boundary: /data
// matches /data and /data/x but not /data-backup. Mirrors the rule in
// docs/remote-prefix-alias.md (D2).
func stripPathPrefix(p, prefix string) (rel string, ok bool) {
	prefix = strings.TrimRight(prefix, "/")
	if prefix == "" || !strings.HasPrefix(p, "/") {
		return "", false
	}
	if p == prefix {
		return "", true
	}
	if strings.HasPrefix(p, prefix+"/") {
		return p[len(prefix)+1:], true
	}
	return "", false
}

// cleanSelectionLine normalises one selection line before the sort/dedupe pass.
//
// Relative lines are cleaned and checked for escapes; absolute lines are only
// cleaned, because they are resolved against the source root later and an
// absolute path cannot escape it. Both forms therefore reach the dedupe pass in
// the shape the attrs phase expects.
func cleanSelectionLine(line string) (string, bool) {
	if strings.HasPrefix(line, "/") {
		return path.Clean(line), true
	}
	return cleanRelativeListPath(line)
}
