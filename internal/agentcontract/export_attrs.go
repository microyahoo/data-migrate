package agentcontract

import "strings"

// This file is the ONE declaration of the data-insight export attribute
// vocabulary.
//
// It used to exist three times: a PascalCase whitelist in internal/api, a
// lowercase TSV column list plus a case mapping in internal/agent, and a
// hand-written list in a .proto comment. Nothing kept them in sync, and the
// Agent side silently DROPPED an attribute it did not recognise -- so a typo on
// one side produced an artifact that was quietly missing a column.
//
// Anything that needs to know "which attributes exist, in what order, and what
// is the TSV header called" reads it from here.

// AttrPath is always present: a row without a path cannot be located, and the
// caller cannot opt out of it.
const AttrPath = "Path"

// Column names are the TSV headers. They are not a case fold of the attribute
// names: ModifyTime becomes "mtime", not "modifytime".
const (
	ColumnPath   = "path"
	ColumnType   = "type"
	ColumnSize   = "size"
	ColumnMtime  = "mtime"
	ColumnAtime  = "atime"
	ColumnCtime  = "ctime"
	ColumnMD5    = "md5"
	ColumnPrefix = "dest_"
)

// AttrColumns lists the accepted attributes and their TSV column, in canonical
// column order.
//
// Name and CreationTime are deliberately absent: Path already contains the
// basename, and all three production network filesystems return 0 for
// STATX_BTIME, so CreationTime would always be an empty column.
//
// Type is exported as an ordered slice rather than a map because the order IS
// the artifact contract: the caller picks a subset, never a permutation.
var AttrColumns = []struct {
	Attr   string
	Column string
}{
	{"Path", ColumnPath},
	{"Type", ColumnType},
	{"Size", ColumnSize},
	{"ModifyTime", ColumnMtime},
	{"AccessTime", ColumnAtime},
	{"ChangeTime", ColumnCtime},
}

// AttrNames returns the accepted attribute names in canonical order.
func AttrNames() []string {
	names := make([]string, 0, len(AttrColumns))
	for _, attr := range AttrColumns {
		names = append(names, attr.Attr)
	}
	return names
}

// ColumnForAttr maps one attribute name onto its TSV column, matching
// case-insensitively so a caller may send "size" or "Size".
//
// ok=false means the attribute is not in the vocabulary. Callers MUST treat
// that as an error: silently dropping it is what produced narrower artifacts
// with no other symptom.
func ColumnForAttr(attr string) (column string, ok bool) {
	attr = strings.TrimSpace(attr)
	for _, candidate := range AttrColumns {
		if strings.EqualFold(candidate.Attr, attr) {
			return candidate.Column, true
		}
	}
	return "", false
}

// NormalizeAttrs turns a requested attribute list into the canonical, ordered,
// de-duplicated subset.
//
// An empty request stays empty: "no attributes asked for" and "attributes asked
// for" are different shapes downstream (the empty one lets an export publish
// the raw inventory untouched). Only a non-empty request gains the implicit
// Path column.
//
// An unknown name is an error rather than a silent drop, for the reason above.
func NormalizeAttrs(in []string) ([]string, error) {
	if len(in) == 0 {
		return nil, nil
	}
	wanted := make(map[string]bool, len(in))
	for _, raw := range in {
		attr := strings.TrimSpace(raw)
		if attr == "" {
			continue
		}
		column, ok := ColumnForAttr(attr)
		if !ok {
			return nil, &UnknownAttrError{Attr: attr}
		}
		wanted[column] = true
	}
	wanted[ColumnPath] = true
	out := make([]string, 0, len(AttrColumns))
	for _, candidate := range AttrColumns {
		if wanted[candidate.Column] {
			out = append(out, candidate.Attr)
		}
	}
	return out, nil
}

// UnknownAttrError names an attribute that is not in the vocabulary.
type UnknownAttrError struct{ Attr string }

func (e *UnknownAttrError) Error() string {
	return "unsupported export attribute " + e.Attr + "; supported: " +
		strings.Join(AttrNames(), ", ")
}

// ColumnsForAttrs resolves a canonical attribute list into TSV column names, in
// canonical order, with an optional trailing md5 column.
//
// AttrPath is always emitted. An unknown attribute is an error (see above).
// prefix is applied to every column except path: the diff manifest needs
// "dest_size" alongside "size", and doing the prefixing here keeps the naming
// rule in the same place as the vocabulary.
func ColumnsForAttrs(attrs []string, withHash bool, prefix string) ([]string, error) {
	wanted := make(map[string]bool, len(attrs))
	for _, attr := range attrs {
		if strings.TrimSpace(attr) == "" {
			continue
		}
		column, ok := ColumnForAttr(attr)
		if !ok {
			return nil, &UnknownAttrError{Attr: attr}
		}
		wanted[column] = true
	}
	columns := make([]string, 0, len(AttrColumns)+1)
	for _, candidate := range AttrColumns {
		if candidate.Column == ColumnPath {
			columns = append(columns, candidate.Column)
			continue
		}
		if wanted[candidate.Column] {
			columns = append(columns, prefix+candidate.Column)
		}
	}
	if withHash {
		columns = append(columns, prefix+ColumnMD5)
	}
	return columns, nil
}

// OutPrefix values name one export_attrs run's artifacts.
//
// The prefix is part of the CHECKPOINT KEY, not just the file names. The diff
// manifest runs this phase once per side inside one job directory, so two runs
// sharing a prefix would share a checkpoint: the second would resume on the first
// run's part files and the artifact would silently mix two sides.
const (
	// OutPrefixSource is a single-sided export, and the source side of a diff.
	// It is also the historical contract: "source-files.txt".
	OutPrefixSource = "source"
	// OutPrefixSourceBoth is the source rows restricted to paths present on both
	// sides.
	OutPrefixSourceBoth = "source-both"
	// OutPrefixDestinationBoth is the destination rows for both-side paths.
	OutPrefixDestinationBoth = "destination-both"
)

// ColumnStatus is the implicit column of every attribute TSV, placed right
// after the path. It is
// deliberately absent from AttrColumns: it is not an attribute, and a caller
// must never be able to request it through export_attrs.
//
// Why it exists: a line that produced no row used to leave nothing behind. The
// user saw "7891 lines in, 7889 out" and no way to attribute the difference.
// In the TSV one row answers "what happened to my path". The column was
// file_list-only at first, which forced consumers to know which shape they were
// holding before they could read a row; it is now unconditional.
const ColumnStatus = "status"

// Status values for ColumnStatus.
//
// They are stable wire values: the TSV is a product, consumers group by them,
// and the UI maps them to copy.
const (
	// AttrStatusOK: the row is a real file that came out clean -- attributes
	// present and, when a checksum was requested, computed.
	//
	// A row whose checksum failed carries the reason as its status
	// (checksum_unstable / checksum_changed / read_failed) so that
	// `grep -v ^ok` finds every row worth looking at. Those rows are still
	// emitted: the file exists and the copy list must contain it.
	AttrStatusOK = "ok"
	// AttrStatusMissing: the path does not exist (or vanished between listing
	// and this pass). Omitting it would be right for a walked list; for a list
	// the user wrote, saying so is the answer.
	AttrStatusMissing = "missing"
	// AttrStatusNonRegular: a directory, symlink, socket, FIFO or device. It
	// cannot be exported as a file.
	AttrStatusNonRegular = "non_regular"
	// AttrStatusStatFailed: lstat failed for a reason other than "not found"
	// (EACCES, EIO, a stale NFS handle). One unreadable file must not fail a
	// multi-million-line export.
	AttrStatusStatFailed = "stat_failed"
	// AttrStatusOutsideRoot: the entry resolved outside the source root, so no
	// attribute applies to it.
	AttrStatusOutsideRoot = "outside_root"
)

// AttrsArtifactSuffix is the TSV name an export produces for a given prefix, and
// AttrsIssuesSuffix the anomaly list written beside it.
//
// Both sides need the second one: the Agent has to name the file it writes, and the
// Server has to name the file it tells the user to download and archive. They used
// to derive it separately -- TrimSuffix(".attrs.tsv") + ".issues.tsv" written once
// in each package -- so a rename would have left the Server pointing at a path the
// Agent never created.
const (
	AttrsArtifactSuffix = ".attrs.tsv"
	AttrsIssuesSuffix   = ".issues.tsv"
)

// AttrsIssuesPath derives the anomaly list path from the attribute TSV path.
func AttrsIssuesPath(attrsPath string) string {
	return strings.TrimSuffix(attrsPath, AttrsArtifactSuffix) + AttrsIssuesSuffix
}
