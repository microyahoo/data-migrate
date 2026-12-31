package agent

import (
	"context"
	"crypto/md5" //nolint:gosec // content checksum compatible with the user's md5sum toolchain, not a security primitive
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/microyahoo/dataflux/internal/agentcontract"
)

// This file owns the export_attrs phase: read a path list, lstat each entry,
// and write two artifacts plus a reproducibility sidecar.
//
//	crypto/md5 is intentional. It matches the md5sum toolchain operators already
//	use and the ETag semantics of the object store the result is archived to. It
//	is NOT a security primitive; do not "upgrade" it without a product decision,
//	because the value is compared against externally produced checksums.
//
// The phase is deliberately lenient about individual files and strict about
// infrastructure: a file that cannot be read becomes an ERR: cell and the pass
// continues, while a failure to write an artifact aborts the phase. Losing one
// file's checksum is recoverable; silently producing a truncated list is not.

// exportAttrListTypeFiles is the list type whose entries are the user's own
// assertion about which paths exist. Missing entries are the expected answer
// there, so the "source is gone" guard must not fire for them.
const exportAttrListTypeFiles = "file_list"

const (
	// exportAttrDefaultConcurrency bounds how many files are processed at once.
	//
	// It is the Agent-side fallback only: the Server sends an explicit value
	// (server.export_attr_concurrency) and an old Server sends 0, in which case
	// this applies. Higher than the diff pipeline's 4 because the phase is
	// latency-bound -- every lstat on a network filesystem is an RPC.
	//
	// Keep in sync with config.DefaultExportAttrConcurrency. The two cannot share
	// a constant: the Agent binary must not import the Server's config package.
	// internal/config's test pins its copy, and this one is pinned here.
	//
	// Concurrency is across files only: a single file's checksum is inherently
	// serial (Merkle-Damgard), so a larger value cannot speed up one huge file.
	exportAttrDefaultConcurrency = 32
	// exportAttrReadChunk is both the read buffer size and the granularity at
	// which the hash loop checks ctx.
	exportAttrReadChunk = 1 << 20
)

// exportAttrReadPool reuses 1 MiB buffers across the hashing workers.
var exportAttrReadPool = sync.Pool{
	New: func() any {
		buf := make([]byte, exportAttrReadChunk)
		return &buf
	},
}

// The attribute vocabulary lives in agentcontract, not here.
//
// It used to be declared three times (this file, internal/api's validator, and a
// .proto comment) with nothing keeping them in sync, and this file silently
// dropped any name it did not recognise. One declaration, one error path.

type exportAttrOptions struct {
	// SourceRoot is the absolute (actual) root every relative path is joined to.
	SourceRoot string
	// SourceRootDisplay is the same root in display form, empty when the remote
	// has no alias configured.
	SourceRootDisplay string
	// ListType decides how strict a non-regular entry is. "file_list" fails the
	// phase (the user explicitly named an entry that is not a file); every other
	// type skips it defensively.
	ListType string
	// Attrs is the normalized attribute whitelist. Empty means "path column only".
	Attrs []string
	// Hash is the hash algorithm enum: "" (off) or "md5sum".
	Hash string
	// Concurrency overrides exportAttrDefaultConcurrency when positive.
	Concurrency int
	// Order is the caller's declaration about the input list. The
	// pipeline preserves input order exactly, so this is informational today.
	Order Ordering

	// JobID / Phase identify the run for the checkpoint key. The checkpoint is
	// keyed by these, not by command id, so it survives a Server re-dispatch.
	JobID string
	Phase string
	// ListPath is recorded in the checkpoint's fingerprint so a regenerated list
	// refuses the resume instead of replaying the wrong lines.
	ListPath string
	// ResumeMaxAge is how long a checkpoint may be trusted. Zero disables resume.
	ResumeMaxAge time.Duration
	// Progress receives ABSOLUTE counters on the checkpoint cadence.
	//
	// A callback rather than an event type: the pipeline is the only thing that
	// knows when the artifacts are durable, and the phase is the only thing that knows how
	// to reach the control channel. Neither needs to know the other's plumbing.
	// Nil disables reporting.
	// rowsDone counts TSV rows written, pathsRows the files exported, bytesDone
	// the bytes read for checksums. All are absolute.
	Progress func(rowsDone, pathsRows, bytesDone uint64)
	// HashConcurrency caps concurrent checksum readers. Zero, or a value >=
	// Concurrency, runs every worker at once: the pass uses one pool, and this only
	// throttles the reading half of it.
	//
	// Separate from Concurrency because the two pools have different shapes: stat
	// is latency-bound (more workers hide the RPC round trip), hash is
	// bandwidth-bound (fewer readers avoid seek pressure).
	HashConcurrency int
}

type exportAttrStats struct {
	// Lines is the number of data rows written, excluding the header.
	Lines uint64
	// Bytes is the size of the attrs file on disk, including the header.
	Bytes uint64
	// HashBytes counts the bytes actually read while hashing.
	HashBytes uint64
	// HashErrors counts files whose content could not be hashed.
	HashErrors uint64
	// Missing counts entries that no longer exist.
	Missing uint64
	// Skipped counts entries dropped without a row, for any reason.
	Skipped uint64
	// SkippedOutsideRoot counts absolute paths that matched no source-root
	// prefix. Split out from Skipped so a run that drops everything reports WHY.
	SkippedOutsideRoot uint64
	// SkippedNonRegular counts list entries that exist but are not regular
	// files. Before this counter existed they vanished without a trace.
	SkippedNonRegular uint64
	// SkippedStatFailed counts entries whose lstat failed for a reason other
	// than "not found". file_list turns these into rows instead of failing the
	// task; a large number here means the source itself is unhealthy.
	SkippedStatFailed uint64

	// ---- resume outcome, relayed to the Server for the detail page ----
	Resumed      bool
	ResumedRow   uint64
	ResumeReason string
	ResumeDetail string
}

// exportAttrEntry is one resolved, emitted entry. It carries what the committer
// needs to render a row plus the path the worker hashes.
type exportAttrEntry struct {
	rel       string
	localPath string
	meta      fileMeta
}

// Ordering is the caller's declaration about the input path list.
//
// The phase never sorts: it reproduces INPUT order. Sorting tens of millions of
// paths needs an external sort with its own memory and tempdir behaviour, and
// doing it here would change the cost model the diff pipeline relies on: the
// sort runs on bare paths BEFORE this phase, so its input is plain path lines
// rather than attribute rows.
//
// Because it cannot verify order, the phase refuses OrderSorted instead of
// pretending to check it. That is deliberately loud: GNU comm prints "file 1 is
// not in sorted order" to stderr for unsorted input but STILL EXITS 0, so a
// caller that asked for an assertion and silently did not get one would ship a
// wrong answer with no symptom. A caller that needs sorted output must sort (or
// assert) before calling this phase.
//
// There is no row-by-row monotonicity check here, and an earlier version of this
// comment claimed there was. If you are implementing the diff manifest and rely
// on that sentence, do not: writeExportAttrs returns an error for OrderSorted
// before it reads a single line.
type Ordering int

const (
	// OrderAny passes input order through without asserting anything. Correct
	// for a single-sided export whose artifact is only read by humans.
	OrderAny Ordering = iota
	// OrderSorted is REJECTED by this phase. It exists so a caller that needs the
	// guarantee fails loudly instead of getting an unchecked artifact; sorting has
	// to happen upstream.
	OrderSorted
)

// exportAttrOutcome is one of exactly five things a worker can conclude about a
// line: emit a row, or explain why there is no row.
type exportAttrOutcome interface {
	isExportAttrOutcome()
}

// outcomeEmit produces a row. hashErr is per-file and becomes an ERR: cell.
type outcomeEmit struct {
	entry   exportAttrEntry
	sum     string
	bytes   uint64
	hashErr error
}

// outcomeMissing: the path no longer exists. rel carries the source-root-relative
// form so the artifact names the file the same way a successful row does, even
// when the list line was absolute.
type outcomeMissing struct{ rel string }

// outcomeStatFailed: lstat failed for a reason other than ENOENT. Only file_list
// turns this into a row; the walking modes keep treating it as fatal, because
// there it means the tree itself is unhealthy rather than one bad entry.
type outcomeStatFailed struct {
	err error
	rel string
}

// outcomeSkipped: rejected before stat, with a reason for the side file. rel is
// empty for outside_root, where the line has no form relative to the source root.
type outcomeSkipped struct {
	reason exportAttrSkipReason
	rel    string
}

// outcomeIgnored: a blank line or a comment. Not counted at all.
type outcomeIgnored struct{}

func (outcomeEmit) isExportAttrOutcome()       {}
func (outcomeMissing) isExportAttrOutcome()    {}
func (outcomeStatFailed) isExportAttrOutcome() {}
func (outcomeSkipped) isExportAttrOutcome()    {}
func (outcomeIgnored) isExportAttrOutcome()    {}

// exportAttrSkipReason names why a line was dropped without a row.
//
// Before this existed, a non-regular entry in dir_list/all_files was dropped as
// exportAttrIgnored and incremented NOTHING: the line vanished with no counter
// and no log. A reason that must be supplied by construction cannot be
// forgotten that way.
type exportAttrSkipReason int

const (
	// skipOutsideRoot: the absolute path matched no source-root prefix.
	skipOutsideRoot exportAttrSkipReason = iota
	// skipNonRegular: the entry is a directory, symlink, socket, ...
	skipNonRegular
)

func (r exportAttrSkipReason) String() string {
	switch r {
	case skipOutsideRoot:
		return "outside_root"
	case skipNonRegular:
		return "non_regular"
	default:
		return "unknown"
	}
}

// classifyExportAttrLine resolves one list line into an outcome.
//
// It cannot fail: every line ends up as a row, a counter, or an explicit
// "ignored". That is the contract the status column exists to keep.
func classifyExportAttrLine(raw string, opts exportAttrOptions) exportAttrOutcome {
	localPath, rel, ok := resolveAttrPath(raw, opts.SourceRoot, opts.SourceRootDisplay)
	if !ok {
		if normalizeAttrListLine(raw) != "" && !strings.HasPrefix(normalizeAttrListLine(raw), "#") {
			return outcomeSkipped{reason: skipOutsideRoot}
		}
		return outcomeIgnored{}
	}
	meta, err := statMeta(localPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			// The list is a snapshot; a file may vanish between listing and
			// this pass. Not an error in either mode -- but in file_list it
			// becomes a row, because the user asked for that path by name.
			return outcomeMissing{rel: rel}
		}
		// One unreadable entry must not fail a multi-million-line export, in any
		// mode. A fatal error here is worse than a wrong row: the inventory is
		// regenerated identically on every retry, so the task can never finish.
		// The symptom is visible instead -- the entry shows up as stat_failed and
		// a run where everything fails is caught by processBatch, which treats an
		// entire window of stat failures as the infrastructure problem it is.
		return outcomeStatFailed{err: err, rel: rel}
	}
	if meta.Type != "file" {
		// Counted with a reason in every mode. In file_list it also becomes a
		// row: a directory in a pasted list was previously a hard error that
		// failed the whole task, which told the user nothing about the other
		// 900k lines.
		return outcomeSkipped{reason: skipNonRegular, rel: rel}
	}
	return outcomeEmit{entry: exportAttrEntry{rel: rel, localPath: localPath, meta: meta}}
}

// writeExportAttrs reads listPath and writes filesPath (one existing path per
// line) plus attrsPath (the TSV), through the streaming pipeline that checkpoints
// every 30 seconds by byte offset.
func writeExportAttrs(
	ctx context.Context,
	paths attrsPaths,
	opts exportAttrOptions,
	log *zap.Logger,
) (exportAttrStats, error) {
	if log == nil {
		log = zap.NewNop()
	}
	if opts.Order == OrderSorted {
		// The pipeline reproduces INPUT order, it does not sort or verify.
		// OrderSorted is an assertion that the list is already sorted; silently
		// ignoring it would let a caller believe `comm` is safe on an artifact that
		// was never checked -- and GNU comm exits 0 on unsorted input while
		// returning a wrong answer, so nothing downstream would notice.
		return exportAttrStats{}, fmt.Errorf(
			"export attrs: OrderSorted is not supported by the streaming pipeline; sort the list before this phase")
	}
	columns, err := exportAttrColumnSet(opts.Attrs, opts.Hash != "")
	if err != nil {
		return exportAttrStats{}, err
	}
	info, err := os.Stat(opts.ListPath)
	if err != nil {
		return exportAttrStats{}, fmt.Errorf("open path list %s: %w", opts.ListPath, err)
	}
	in, err := os.Open(opts.ListPath)
	if err != nil {
		return exportAttrStats{}, fmt.Errorf("open path list %s: %w", opts.ListPath, err)
	}
	defer in.Close()

	resume := loadAttrsState(paths, opts, columns, opts.ListPath, info.Size(), info.ModTime().UnixNano(), opts.ResumeMaxAge)
	logPipelineStart(log, resume, paths)

	w := &exportAttrWriter{
		opts:      opts,
		log:       log,
		columns:   columns,
		wantsHash: opts.Hash != "",
		order:     opts.Order,
		started:   time.Now(),
	}
	// Record the decision before running: the failure path reports it, and
	// pipelineStats reads it.
	w.resume = resume
	stats, err := w.runAttrsPass(ctx, in, paths, resume, info.Size(), info.ModTime().UnixNano())
	if err != nil {
		// Record WHY it failed without disturbing the progress already on disk.
		//
		// runAttrsPass checkpoints on the progress cadence, so the file on disk is
		// the authoritative record of progress. Rebuilding it here from the writer's
		// own counters would drop every row written by a PREVIOUS attempt, so the
		// next attempt would redo work that was already durable.
		recordAttrsFailure(paths.State, resume, err, log)
		return stats, err
	}
	return stats, nil
}

// exportAttrWriter is the pipeline's per-run state.
//
// It is NOT a writer any more: the pipeline writes through attrsSink, and
// this holds only what the pools and the checkpoint need.
type exportAttrWriter struct {
	opts    exportAttrOptions
	log     *zap.Logger
	columns []string
	started time.Time

	// order is retained so a future caller asking for OrderSorted can be rejected
	// explicitly rather than silently unchecked. Nothing here sorts: rows are
	// written in input order as they are produced, window by window.
	order Ordering

	// wantsHash is fixed at construction: the worker goroutines read it, so it
	// must never change after they start.
	wantsHash bool

	// hashedBytes counts file bytes read for checksums over the WHOLE run, and is
	// the only counter the workers and the committer share. The row counters live
	// in attrsState and are written by the committer alone, so they need no atomics.
	//
	// It is never reset: the page must keep moving while one large file is being
	// digested, and a per-window reset (the old liveHashBytes) would make it jump
	// backwards.
	hashedBytes atomic.Uint64

	// hashSem caps concurrent checksum readers when the Server asks for fewer than
	// the worker count. Nil means "no separate cap".
	hashSem chan struct{}

	// resume is what the pipeline concluded about the previous run. Kept on the
	// writer so the phase can report it without threading a second return value.
	resume attrsResumeDecision
}

// header is the TSV header line. The status column is always first.
//
// It used to appear only for file_list. That left consumers branching on the
// list type to know whether a row explained a failure, and it hid the handful of
// entries that vanish between listing and the attribute pass in the walking
// modes -- they existed only in the side file. One shape is worth the ~3 bytes
// per row: on a 30M-row export that is ~2% of an artifact whose entire purpose
// is auditability.
func (w *exportAttrWriter) header() string {
	return strings.Join(columnsWithStatus(w.columns), "\t") + "\n"
}

// renderExportAttrRow builds the TSV cells for one entry.
//
// This is the single row renderer for both writers. The sequential path only
// runs when no hash was requested, so it passes an empty sum and a nil error and
// never sees an "md5" column; the parallel path passes the worker's result.
//
// It takes no exportAttrOptions: every decision that needs them (which columns,
// whether a non-regular entry is fatal) was already made by
// exportAttrColumnSet and classifyExportAttrLine.
// columnsWithStatus is the TSV header order: the path stays in column 1, because
// that is what every other artifact in this product and `cut -f1` assume, and the
// status follows it so the verdict is still in the first screenful.
func columnsWithStatus(columns []string) []string {
	if len(columns) == 0 {
		return []string{agentcontract.ColumnStatus}
	}
	out := make([]string, 0, len(columns)+1)
	out = append(out, columns[0], agentcontract.ColumnStatus)
	return append(out, columns[1:]...)
}

func renderExportAttrRow(columns []string, entry exportAttrEntry, sum string, hashErr error) []string {
	cell := make([]string, 0, len(columns))
	for _, column := range columns {
		switch column {
		case agentcontract.ColumnPath:
			cell = append(cell, escapeTSV(entry.rel))
		case agentcontract.ColumnType:
			cell = append(cell, entry.meta.Type)
		case agentcontract.ColumnSize:
			cell = append(cell, strconv.FormatInt(entry.meta.Size, 10))
		case agentcontract.ColumnMtime:
			cell = append(cell, formatAttrTime(entry.meta.ModifyTime))
		case agentcontract.ColumnAtime:
			cell = append(cell, formatAttrTime(entry.meta.AccessTime))
		case agentcontract.ColumnCtime:
			cell = append(cell, formatAttrTime(entry.meta.ChangeTime))
		case agentcontract.ColumnMD5:
			if hashErr != nil {
				cell = append(cell, hashErrorCell(hashErr))
			} else {
				cell = append(cell, sum)
			}
		default:
			// Unreachable: columns comes from exportAttrColumnSet.
			cell = append(cell, "")
		}
	}
	return cell
}

// exportAttrColumnSet maps the requested attributes onto TSV column names in
// canonical order. "path" is always present; "md5" is appended last when a hash
// algorithm was requested.
//
// An unknown attribute is an error, never a silent drop: a dropped column
// produces a narrower artifact with no other symptom, which is exactly how a
// vocabulary drift between the Server and the Agent would ship unnoticed.
func exportAttrColumnSet(attrs []string, withHash bool) ([]string, error) {
	return agentcontract.ColumnsForAttrs(attrs, withHash, "")
}

// Two distinct reasons a digest is not delivered. They look alike and are not:
// one is fixable by re-running, the other never is.
var (
	// errExportAttrFileChanged: the file really was modified while it was read
	// (size or mtime moved). The digest describes no stable snapshot.
	errExportAttrFileChanged = errors.New("file changed while its checksum was computed")
	// errExportAttrFileUnstable: the file reported a size that the read did not
	// match -- typically a virtual file (procfs / sysfs / rpc_pipefs / debugfs)
	// whose stat says 0 bytes while read returns kernel-generated content.
	//
	// This was folded into errExportAttrFileChanged, so the artifact told the
	// user "file changed" for something no re-run can fix. On a container or NFS
	// host those files are common enough that the misleading message multiplied
	// into noise.
	errExportAttrFileUnstable = errors.New("file has no stable content (virtual file)")
)

// Stable, machine-readable codes carried in the md5 cell as ERR:<code>.
//
// The cell used to hold a free-text English sentence with the absolute path
// repeated from the path column. Consumers could only treat it as a boolean, the
// frontend could only count it, and the path ate the truncation budget.
const (
	attrHashCodeRead     = "read_failed"
	attrHashCodeUnstable = "checksum_unstable"
	attrHashCodeChanged  = "checksum_changed"
)

// hashFileMD5 streams the file through MD5, checking ctx once per read chunk.
//
// io.CopyBuffer cannot be used here: it is a single internal loop with no hook
// for a cancellation check, so a cancelled task would keep reading until EOF.
//
// The size and mtime are sampled before and after the read and must agree. A
// concurrent writer would otherwise produce a digest of "some mixture of old and
// new bytes" that looks perfectly well-formed but matches nothing -- the exact
// failure mode a checksum is supposed to detect. fstat on the open descriptor
// costs nothing compared to the read and also survives the path being replaced
// mid-computation (we keep hashing whatever we actually opened, and then report
// that we cannot vouch for it).
//
// The size check is the load-bearing one. mtime is compared to whole nanoseconds
// as reported, but filesystems with coarse timestamp granularity (one second on
// some NFS servers) can rewrite a file to the same size within the same tick, so
// the mtime comparison cannot be the only guard.
func hashFileMD5(ctx context.Context, path string) (string, uint64, error) {
	return hashFileMD5WithProgress(ctx, path, nil)
}

// hashFileMD5WithProgress calls onRead after every read chunk so the pipeline can
// report bytes hashed while a large file is still being digested.
func hashFileMD5WithProgress(ctx context.Context, path string, onRead func(int)) (string, uint64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()

	before, err := f.Stat()
	if err != nil {
		return "", 0, err
	}
	if !before.Mode().IsRegular() {
		// Defensive: classifyExportAttrLine already filtered non-regular files,
		// but opening a FIFO here would block forever and opening a device would
		// never reach EOF. Cheap to re-check, impossible to debug if missed.
		return "", 0, fmt.Errorf("cannot hash %s: %s", path, localFileKind(before.Mode()))
	}

	bufp := exportAttrReadPool.Get().(*[]byte)
	defer exportAttrReadPool.Put(bufp)
	buf := *bufp

	h := md5.New() //nolint:gosec // see the file header
	var read uint64
	for {
		if err := ctx.Err(); err != nil {
			return "", read, err
		}
		n, readErr := f.Read(buf)
		if n > 0 {
			if onRead != nil {
				onRead(n)
			}
			if _, err := h.Write(buf[:n]); err != nil {
				return "", read, err
			}
			read += uint64(n)
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return "", read, readErr
		}
	}

	after, err := f.Stat()
	if err != nil {
		return "", read, err
	}
	if err := hashSnapshotError(before, after, read); err != nil {
		return "", read, err
	}
	return fmt.Sprintf("%x", h.Sum(nil)), read, nil
}

// hashSnapshotError decides whether the bytes read describe a stable snapshot.
//
// Split out so the classification can be tested without a real virtual file:
// constructing one that stats as zero bytes but reads as non-empty is not
// portable, and this is the branch that used to lie to users.
func hashSnapshotError(before, after os.FileInfo, read uint64) error {
	// Order matters. A real concurrent write moves size or mtime, and that must
	// win: checking read-vs-size first would label every racy rewrite "unstable".
	// Only when the metadata did not move but the byte count differs is the file
	// virtual.
	if after.Size() != before.Size() || !after.ModTime().Equal(before.ModTime()) {
		return errExportAttrFileChanged
	}
	if int64(read) != before.Size() {
		return fmt.Errorf("%w: stat %d bytes, read %d", errExportAttrFileUnstable, before.Size(), read)
	}
	return nil
}

// hashErrorCell renders a checksum failure as ERR:<code>[:<detail>].
//
// The code is stable and greppable; the detail is only present where it helps
// (a read error's reason), never repeats the path column, and is cut by rune so
// a multi-byte character can never be split into invalid UTF-8.
func hashErrorCell(err error) string {
	if err == nil {
		return ""
	}
	reason, detail := hashIssue(err)
	if detail == "" {
		return "ERR:" + reason
	}
	return "ERR:" + reason + ":" + detail
}

// hashIssue splits a checksum failure into its stable reason and an optional
// detail. Shared by the TSV cell and the anomaly file so the two never disagree
// about what counts as which failure.
func hashIssue(err error) (reason, detail string) {
	switch {
	case errors.Is(err, errExportAttrFileUnstable):
		return attrHashCodeUnstable, ""
	case errors.Is(err, errExportAttrFileChanged):
		return attrHashCodeChanged, ""
	}
	return attrHashCodeRead, sanitizeHashDetail(err.Error())
}

// sanitizeHashDetail flattens and shortens free text for a single TSV cell.
func sanitizeHashDetail(message string) string {
	message = strings.TrimSpace(message)
	message = strings.ReplaceAll(message, "\t", " ")
	message = strings.ReplaceAll(message, "\n", " ")
	message = strings.ReplaceAll(message, "\r", " ")
	const limit = 80
	if runes := []rune(message); len(runes) > limit {
		message = string(runes[:limit])
	}
	return strings.TrimSpace(message)
}

// attrTimeLayout is the single time format: UTC, whole seconds.
//
// Sub-second precision is deliberately dropped. What it would buy is a
// distinction nobody acts on -- the diff manifest compares mtimes at second
// granularity anyway, because nanosecond digits are not comparable across
// filesystems (NFS stops at microseconds, ext4 does not). What it costs is
// readability: 2026-12-02T06:20:49.942962452Z is nine digits of noise in every
// one of 30 million rows, and it survives into the diff output too.
//
// The layout stays fixed-width (no fraction at all) so cells are equal length,
// sortable and directly comparable as strings. time.RFC3339Nano would trim
// trailing zeros and emit two shapes for the same instant.
const attrTimeLayout = "2006-01-02T15:04:05Z"

// attrTimePrecision names what the layout above actually RECORDS, not what the
// source filesystem promises.
//
// The value goes into meta.json, where a consumer reads it to decide how to
// compare two timestamps, so it must describe the layout rather than a wish: a
// metadata that says "nanosecond" over second-precision cells would make a
// consumer trust digits that are not there.
const attrTimePrecision = "second"

// formatAttrTime renders a timestamp, mapping "unavailable" to an empty cell.
func formatAttrTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(attrTimeLayout)
}

// tsvEscaper escapes a value for a single TSV cell.
//
// The backslash MUST be replaced first. Replacing it after TAB would turn the
// literal `\t` sequence into `\\t`, and a consumer unescaping that gets a
// backslash followed by "t" instead of a tab. strings.NewReplacer makes a single
// pass, so the order below is the whole rule.
var tsvEscaper = strings.NewReplacer(
	`\`, `\\`,
	"\t", `\t`,
	"\n", `\n`,
	"\r", `\r`,
)

func escapeTSV(s string) string { return tsvEscaper.Replace(s) }

// joinTSVRow renders one row, newline included.
//
// One allocation per row: the pipeline writes a window's rows back to back, so
// this is on the hot path for 30M-row lists.
func joinTSVRow(cell []string) string {
	if len(cell) == 0 {
		return "\n"
	}
	size := len(cell) // tabs + newline
	for _, value := range cell {
		size += len(value)
	}
	row := make([]byte, 0, size)
	for i, value := range cell {
		if i > 0 {
			row = append(row, '\t')
		}
		row = append(row, value...)
	}
	row = append(row, '\n')
	return string(row)
}

// partialFile publishes an artifact by writing to a sibling temp file and
// renaming it into place, so a consumer never observes a half-written file.
//
// Publishing is deliberately TWO steps when a phase produces more than one
// artifact:
//
//	seal()    fsync + close, but the temp file keeps its name
//	precheck() prove the target can be replaced (see below)
//	commit()  rename into place
//
// writeExportAttrs seals AND prechecks every artifact before it commits any.
// The old single-step publish() let the first rename land while the second one
// failed, which left source-files.txt updated and the TSV stale -- a consumer
// reading in that window sees two files from different runs.
//
// Prechecking is what makes the ordering worth anything. Sealing alone only
// removes failures that happen BEFORE the rename; the realistic reasons a rename
// fails (the destination is a directory, or its parent went read-only) are
// knowable in advance, so they are checked while nothing has been renamed yet.
// What remains at commit() time is a genuine race, which no ordering can fix.
//
// commit() is NOT atomic across artifacts. Do not simplify this back into one
// call: the point is that every failure that can be detected up front is
// detected before the first rename, not after it.
type partialFile struct {
	final string
	temp  *os.File
	// sealed is set once the content is on disk and the handle is closed.
	sealed bool
	// checked is set once precheck() confirmed the final path is replaceable.
	checked bool
	// done is set once the temp file has been renamed into place.
	done bool
}

// createPartial opens the temp file an artifact is written to before it is
// renamed into place.
//
// The temp name is DETERMINISTIC (<artifact>+artifactSuffix), not a random one from
// os.CreateTemp. Two reasons:
//
//   - a random name makes the leftover-uniqueness problem unsolvable: every
//     failed run leaks two more files into the worker directory, and nothing
//     can find them to clean up later;
//   - a fixed name is the precondition for the checkpoint work in
//     tmp/docs/diff-export-attrs-perf-plan.md §5.4a, which needs to reopen
//     "the file I was writing" rather than "whichever random file I made".
//
// Concurrency note: two runs of the same task cannot share a worker_dir (the
// directory is per task id), and a retry of the same phase reuses the temp file
// deliberately -- the resume path truncates it first. If that ever stops being
// true, this comment is the thing to revisit, not the naming.
func createPartial(final string) (*partialFile, error) {
	tempPath := final + artifactSuffix
	temp, err := os.OpenFile(tempPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o640)
	if err != nil {
		return nil, fmt.Errorf("create partial %s: %w", tempPath, err)
	}
	return &partialFile{final: final, temp: temp}, nil
}

// precheck reports whether the final path could be replaced by a rename.
//
// os.Rename onto a directory fails with EISDIR/ENOTEMPTY on every platform, and
// that is not something the caller can recover from after the fact. Checking it
// here means the run can be validated before the first artifact becomes
// visible.
//
// A missing final path is the normal first-run case and passes. Any other error
// from Lstat is reported: an unreadable parent directory would fail the rename
// anyway, and failing early keeps the artifacts consistent.
func (p *partialFile) precheck() error {
	if p.checked {
		return nil
	}
	info, err := os.Lstat(p.final)
	switch {
	case err == nil:
		if info.IsDir() {
			return fmt.Errorf("publish %s: destination is a directory", p.final)
		}
	case errors.Is(err, fs.ErrNotExist):
		// Nothing there yet; the rename creates it.
	default:
		return fmt.Errorf("publish %s: %w", p.final, err)
	}
	p.checked = true
	return nil
}

// seal flushes the content to disk and closes the handle, keeping the temp
// name. It is idempotent so a caller can seal an artifact and still discard safely.
func (p *partialFile) seal() error {
	if p.sealed {
		return nil
	}
	if err := p.temp.Sync(); err != nil {
		return fmt.Errorf("sync %s: %w", p.final, err)
	}
	if err := p.temp.Close(); err != nil {
		return fmt.Errorf("close %s: %w", p.final, err)
	}
	p.sealed = true
	return nil
}

// commit renames a sealed temp file onto its final name.
func (p *partialFile) commit() error {
	if p.done {
		return nil
	}
	if err := p.seal(); err != nil {
		return err
	}
	if err := p.precheck(); err != nil {
		return err
	}
	if err := os.Rename(p.temp.Name(), p.final); err != nil {
		return fmt.Errorf("publish %s: %w", p.final, err)
	}
	p.done = true
	return nil
}

// publish seals, prechecks and commits in one call. Only for single-artifact
// writers, where there is nothing to keep consistent against.
func (p *partialFile) publish() error {
	return p.commit()
}

// discard closes and REMOVES the temp file when it was never published.
//
// The previous version only closed the handle and kept the file, on the theory
// that a failed run's partials helped diagnosis. They did not: before the Flush
// fix they were zero bytes, and with the Flush fix they are a prefix of a run
// nobody can identify (a deterministic name now, but still no row count, no
// error, no reason). Each failure also leaked two more files into a directory
// nothing cleans up, because the random temp name made them unenumerable.
//
// Diagnosis belongs in the log line and in failed.json, which say WHAT went
// wrong and HOW FAR the run got. A half-written TSV says neither.
func (p *partialFile) discard() {
	if p == nil || p.done {
		return
	}
	// A sealed handle is already closed; Close then reports fs.ErrClosed, which
	// is discarded on purpose. The Remove is the part that matters.
	_ = p.temp.Close()
	_ = os.Remove(p.temp.Name())
}

// exportAttrFailure is written next to the artifacts when a run fails.
//
// It replaces "keep the partial file for diagnosis", which never worked: before
// the Flush fix the partials were zero bytes, and afterwards they are a prefix
// of a run with no row count, no error and no reason -- while leaking two files
// per failure into a directory nothing cleans up.
//
// This record says WHAT went wrong and HOW FAR the run got, which is what a
// diagnosis actually needs, and it costs one small file.
type exportAttrFailure struct {
	OutPrefix string `json:"out_prefix"`
	// RowsWritten is the committed prefix: rows that are fully on disk.
	RowsWritten uint64 `json:"rows_written"`
	Error       string `json:"error"`
	// StartedAtUTC and FailedAtUTC bound how long the run lasted.
	StartedAtUTC string `json:"started_at_utc"`
	FailedAtUTC  string `json:"failed_at_utc"`
	ListPath     string `json:"list_path"`
	SourceRoot   string `json:"source_root"`
}

// exportAttrMeta is the sidecar that makes a run reproducible: it records the
// roots, column set and counters the TSV itself cannot express.
type exportAttrMeta struct {
	TaskID             string   `json:"task_id"`
	SourceFS           string   `json:"source_fs"`
	SourceRoot         string   `json:"source_root"`
	SourceRootDisplay  string   `json:"source_root_display,omitempty"`
	Attrs              []string `json:"attrs"`
	Columns            []string `json:"columns"`
	Hash               string   `json:"hash"`
	HashConcurrency    int      `json:"hash_concurrency"`
	TimeLayout         string   `json:"time_layout"`
	MtimePrecision     string   `json:"mtime_precision"`
	Lines              uint64   `json:"lines"`
	Missing            uint64   `json:"missing"`
	Skipped            uint64   `json:"skipped"`
	SkippedOutsideRoot uint64   `json:"skipped_outside_root"`
	SkippedNonRegular  uint64   `json:"skipped_non_regular"`
	HashErrors         uint64   `json:"hash_errors"`
	HashBytes          uint64   `json:"hash_bytes"`
	StartedAtUTC       string   `json:"started_at_utc"`
	CompletedAtUTC     string   `json:"completed_at_utc"`
}
