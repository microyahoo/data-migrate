package agent

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
)

// This file owns the streaming pipeline that produces the export attrs
// artifacts, and the byte-offset checkpoint that lets an interrupted run
// continue.
//
// Shape:
//
//	read window ──▶ stat+hash pool ──▶ append rows to the three artifacts
//	                                        └ every 30s: flush + record offsets
//
// There is no batch: a run is one stream of rows. A window exists only to bound
// memory and to keep the stat/hash pools fed; it is never named on disk and never
// appears in the checkpoint.
//
// Resume is by OFFSET. The state file records how far the input list was read and
// how many bytes each artifact holds; a restart seeks the list, seeks the
// artifacts and appends. No part files, no merge step, nothing to reconcile.
//
// Durability is deliberately loose: data files are written before the state file,
// and neither is fsynced. A crash loses at most the last checkpoint interval, and
// the loss is always at the TAIL -- the state can only describe rows that were
// already handed to the OS. (TODO: fsync before the state write if a workload
// ever appears where losing 30s of hashing is worse than the syscall.)

const (
	// attrsStatFailureRun and attrsMissingFailureRun are the "the source is gone"
	// guards: a vanished mount fails (or ENOENTs) every entry, while a handful of
	// unreadable files inside an otherwise healthy tree must not fail the run.
	//
	// Missing is only suspicious in the walking modes: a file_list is the user's
	// assertion about which paths exist, so a long run of missing entries there is
	// the expected answer, not a broken source.

	// exportAttrResumeMaxAgeDefault is how long a checkpoint may be trusted when
	// the Agent config does not say. See ExecutorConfig.AttrResumeMaxAge.
	//
	// It is an AGENT-side constant on purpose: the checkpoint is a local
	// judgement ("do I still believe these files"), and making the Server carry
	// it would add a wire field for a decision only this process can make.
	//
	// 48h spans a working day plus a night, which covers "it died Friday evening,
	// someone fixes it Monday" without letting a two-week-old partial file pose
	// as a valid checkpoint.
	exportAttrResumeMaxAgeDefault = 48 * time.Hour
)

// Consecutive-failure thresholds for the "the source is gone" guards. Package
// variables rather than constants only so tests can lower them; they are never
// changed at runtime.
var (
	attrsStatFailureRun    = uint64(1000)
	attrsMissingFailureRun = uint64(1000)
)

// attrsProgressInterval is the checkpoint and progress cadence: every 30s the
// artifacts are flushed, their offsets recorded, and a sample sent to the Server.
//
// 30s, not per second: the pass runs for tens of minutes and the counters are
// absolute, so a fresher sample only costs events on a channel that also carries
// command traffic. It also bounds how much work a crash can cost.
var attrsProgressInterval = 30 * time.Second

// attrsState is the single sidecar describing one attrs run: the last committed
// prefix of the input AND what the previous attempt concluded.
type attrsState struct {
	Version int `json:"version"`

	// Identity. Deliberately no command id: the checkpoint is keyed by
	// (job, phase), so it survives the Server re-dispatching under a new command.
	JobID  string `json:"job_id"`
	Phase  string `json:"phase"`
	Prefix string `json:"out_prefix"`

	// Parameter fingerprint: any difference refuses the resume rather than
	// mixing two meanings.
	SourceRoot string `json:"source_root"`
	// SourceRootDisplay looks like presentation metadata but is a RESOLVER INPUT:
	// resolveAttrPath accepts absolute list lines whose prefix matches it, so a
	// change turns "skipped outside root" into "emitted" for every line.
	SourceRootDisplay string   `json:"source_root_display"`
	ListType          string   `json:"list_type"`
	Columns           []string `json:"columns"`
	Hash              string   `json:"hash"`

	// List identity: if the list was regenerated, an offset points at a
	// different line, so all of it is part of the fingerprint.
	ListPath    string `json:"list_path"`
	ListSize    int64  `json:"list_size"`
	ListModTime int64  `json:"list_mod_time"`

	// Committed prefix. Everything up to CommittedSeq (inclusive) is fully written
	// to the artifacts, and CommittedOffset is the source-list byte offset just
	// after that line. The committer is the only thing that advances either.
	CommittedSeq    uint64 `json:"committed_seq"`
	CommittedOffset int64  `json:"committed_offset"`

	// Bytes written to each artifact. A resume truncates to these before seeking.
	AttrsSize  int64 `json:"attrs_size"`
	PathsSize  int64 `json:"paths_size"`
	IssuesSize int64 `json:"issues_size"`

	// Rows already committed. The detail page reads these as
	// attrs_rows_done / attrs_paths_rows.
	AttrsRows uint64 `json:"attrs_rows"`
	PathsRows uint64 `json:"paths_rows"`

	// Counters. Cumulative, and they describe exactly the rows on disk.
	Missing            uint64 `json:"missing"`
	Skipped            uint64 `json:"skipped"`
	SkippedOutsideRoot uint64 `json:"skipped_outside_root"`
	SkippedNonRegular  uint64 `json:"skipped_non_regular"`
	SkippedStatFailed  uint64 `json:"skipped_stat_failed"`
	HashBytes          uint64 `json:"hash_bytes"`
	HashErrors         uint64 `json:"hash_errors"`

	// LastAttempt is what the previous run concluded, on success or failure.
	LastAttempt *attrsAttempt `json:"last_attempt,omitempty"`

	// AgentEpoch is diagnostic only. It must NEVER become a resume condition: an
	// Agent restart changes it, and an Agent restart is precisely when a resume
	// happens.
	AgentEpoch string    `json:"agent_epoch,omitempty"`
	UpdatedAt  time.Time `json:"updated_at"`
}

type attrsAttempt struct {
	Executed   bool      `json:"executed"`
	Resumed    bool      `json:"resumed"`
	ResumedRow uint64    `json:"resumed_from_row,omitempty"`
	Reason     string    `json:"reason,omitempty"`
	Detail     string    `json:"detail,omitempty"`
	Error      string    `json:"error,omitempty"`
	At         time.Time `json:"at"`
}

// 5: one input stream. The checkpoint is the committed prefix (seq + byte offset)
//
//	plus the size of each artifact, instead of two streams with their own
//	offsets.
//
// A resume refuses any other version: the offsets of an older checkpoint do not
// describe the same positions in the artifacts.
const attrsStateVersion = 5

// Resume refusal reasons. Stable strings: the Server relays them and the UI maps
// them to copy, so renaming one is a user-visible change.
const (
	resumeReasonDisabled        = "resume_disabled"
	resumeReasonInvalid         = "checkpoint_invalid"
	resumeReasonParamsChanged   = "params_changed"
	resumeReasonListChanged     = "list_changed"
	resumeReasonPartialMissing  = "partial_missing"
	resumeReasonCheckpointStale = "checkpoint_expired"
)

// attrsPaths are the files one run owns.
type attrsPaths struct {
	Files  string
	Attrs  string
	State  string
	Prefix string
	// Issues is the anomaly side file: one "path<TAB>reason<TAB>detail" line per
	// candidate that did not come out clean, whether it produced no row at all
	// (missing / non_regular / stat_failed / outside_root) or produced a row
	// whose checksum failed (checksum_unstable / checksum_changed /
	// read_failed).
	//
	// One file instead of two because they answer one question: "what should I
	// look at after this run". Splitting them meant the user opened the TSV for
	// checksum problems and a second file for vanished entries, and neither told
	// them the run had both.
	//
	// It is a separate artifact on purpose. The .paths twin must stay "one line
	// per file we will actually process" -- downstream copy executes it -- so a
	// non-existent path can never become a row there.
	Issues string
}

// attrsResumeDecision is the outcome of inspecting a previous state file.
type attrsResumeDecision struct {
	Resume  bool
	FromRow uint64
	Reason  string
	Detail  string
	Prior   attrsState
}

// attrsStatePathFor derives the state file beside the artifacts.
func attrsStatePathFor(attrsPath, prefix string) string {
	return filepath.Join(filepath.Dir(attrsPath), prefix+"-attrs.state.json")
}

// attrsIssuesPathFor derives the anomaly side file from the attrs artifact, so
// the Server can name it without the Agent having to report another path.
//
// <prefix>-files.attrs.tsv -> <prefix>-files.issues.tsv
func attrsIssuesPathFor(attrsPath string) string {
	return agentcontract.AttrsIssuesPath(attrsPath)
}

func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// loadAttrsState reads the previous state and decides whether to resume.
//
// Every refusal is reported, never silent: the whole point of the sidecar is that
// "why did it start over" has an answer.
func loadAttrsState(
	paths attrsPaths,
	opts exportAttrOptions,
	columns []string,
	listPath string,
	listSize, listModTime int64,
	maxAge time.Duration,
) attrsResumeDecision {
	decision := attrsResumeDecision{}
	if maxAge <= 0 {
		// Only meaningful when there is something to resume. A first run with the
		// switch off has nothing to refuse, and reporting resume_disabled there
		// made every fresh task look like it had ignored a checkpoint.
		if _, statErr := os.Stat(paths.State); statErr == nil {
			decision.Reason = resumeReasonDisabled
			decision.Detail = "断点续跑已被配置关闭"
		}
		return decision
	}
	raw, err := os.ReadFile(paths.State)
	if err != nil {
		// No state file is a first run, not a refusal. Leaving Reason empty keeps
		// the result from claiming a resume was attempted.
		return decision
	}
	var state attrsState
	if err := json.Unmarshal(raw, &state); err != nil || state.Version != attrsStateVersion {
		decision.Reason = resumeReasonInvalid
		decision.Detail = "断点文件损坏或版本不兼容"
		return decision
	}
	if state.JobID != opts.JobID || state.Phase != opts.Phase || state.Prefix != paths.Prefix ||
		state.SourceRoot != opts.SourceRoot || state.SourceRootDisplay != opts.SourceRootDisplay ||
		state.ListType != opts.ListType ||
		state.Hash != opts.Hash || !sameStrings(state.Columns, columns) {
		decision.Reason = resumeReasonParamsChanged
		decision.Detail = "导出参数已变更，断点失效"
		return decision
	}
	if state.ListPath != listPath || state.ListSize != listSize || state.ListModTime != listModTime {
		decision.Reason = resumeReasonListChanged
		decision.Detail = "源清单在任务中断后被修改，结果集合可能已变化"
		return decision
	}
	if time.Since(state.UpdatedAt) > maxAge {
		decision.Reason = resumeReasonCheckpointStale
		decision.Detail = fmt.Sprintf("断点已过期：最后更新于 %s，超过 %s",
			state.UpdatedAt.UTC().Format(time.RFC3339), maxAge)
		return decision
	}
	// The checkpoint describes rows already written, but the artifacts must still
	// BE that long. Appending at an offset past EOF does not fail: the kernel fills
	// the gap with NUL bytes, so a truncated artifact would produce a TSV row of
	// \x00 and, worse, a path list entry that does not exist for some downstream
	// copy. The documented design has no fsync, which makes "file shorter than the
	// checkpoint" a reachable state after a power loss -- refusing the resume is the
	// only safe answer, and a full rerun is cheaper than a corrupted artifact.
	if state.CommittedSeq == 0 {
		// The sidecar exists but nothing was committed: the previous attempt died
		// before its first row. Behaving like a first run is both correct and
		// cheaper than reasoning about partial artifacts.
		return decision
	}
	if state.CommittedOffset < 0 || state.CommittedOffset > listSize {
		// Cannot happen through this code; a hand-edited or truncated sidecar could
		// describe a position the list does not have.
		decision.Reason = resumeReasonInvalid
		decision.Detail = fmt.Sprintf("断点偏移 %d 超出清单长度 %d", state.CommittedOffset, listSize)
		return decision
	}
	if state.CommittedOffset > 0 && !lineBoundary(listPath, state.CommittedOffset) {
		// Resuming mid-line would turn the tail of one path into a bogus entry.
		decision.Reason = resumeReasonInvalid
		decision.Detail = fmt.Sprintf("断点偏移 %d 不在行边界上", state.CommittedOffset)
		return decision
	}
	for _, pair := range []struct {
		path   string
		offset int64
	}{
		{paths.Attrs, state.AttrsSize},
		{paths.Files, state.PathsSize},
		{paths.Issues, state.IssuesSize},
	} {
		if pair.offset <= 0 {
			continue
		}
		info, statErr := os.Stat(pair.path + artifactSuffix)
		if statErr != nil || info.Size() < pair.offset {
			decision.Reason = resumeReasonPartialMissing
			decision.Detail = fmt.Sprintf("产物 %s 比断点记录的 %d 字节短，无法安全续写，改为重跑",
				filepath.Base(pair.path), pair.offset)
			return decision
		}
	}
	decision.Resume = true
	decision.FromRow = state.AttrsRows
	decision.Prior = state
	return decision
}

// lineBoundary reports whether offset in path is the start of a line (or EOF),
// i.e. the byte just before it is a newline.
//
// A checkpoint we wrote always satisfies this. It is checked on resume because a
// mid-line offset would otherwise be read as a path fragment, producing an entry
// that never existed.
func lineBoundary(path string, offset int64) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	if _, err := f.Seek(offset-1, io.SeekStart); err != nil {
		return false
	}
	var one [1]byte
	if _, err := io.ReadFull(f, one[:]); err != nil {
		return false
	}
	return one[0] == '\n'
}

// saveAttrsState writes the sidecar atomically.
//
// Called only after the artifacts were flushed, so the offsets it records always
// describe bytes the OS has. Loading never moves data backwards: a stale tail from
// a failed attempt is dropped at publish.
func saveAttrsState(path string, state attrsState) error {
	body, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("encode attrs state: %w", err)
	}
	partial, err := createPartial(path)
	if err != nil {
		return err
	}
	defer partial.discard()
	if _, err := partial.temp.Write(append(body, '\n')); err != nil {
		return fmt.Errorf("write attrs state: %w", err)
	}
	return partial.commit()
}

// attrsTask is one line handed to a worker: the sequence number the committer
// orders by, the normalized line, and the source-list byte offset just after it.
//
// seq is assigned by the single dispatcher, so it is dense and monotonic. The
// committer only writes a contiguous prefix of it, which is what lets one
// (CommittedSeq, CommittedOffset) pair describe a complete resume point.
type attrsTask struct {
	seq       uint64
	raw       string
	endOffset int64
}

// attrsResult is a worker's conclusion for one task. The task is embedded so the
// result carries its own ordering key.
type attrsResult struct {
	attrsTask
	outcome exportAttrOutcome
}

// runAttrsPass is a dispatcher → worker pool → committer pipeline:
//
//	dispatcher: source list ──▶ taskCh     (assigns seq, owns the read offset)
//	workers:    stat + md5 per file        (exactly one lstat per file)
//	committer:  seq order ──▶ attrs / paths / issues   (only writer, only
//	                                                     checkpoint/progress owner)
//
// A file that takes minutes to checksum holds up the committer's output position
// but neither the dispatcher nor the other workers.
func (w *exportAttrWriter) runAttrsPass(
	ctx context.Context,
	in *os.File,
	paths attrsPaths,
	resume attrsResumeDecision,
	listSize int64,
	listModTime int64,
) (exportAttrStats, error) {
	state := attrsState{
		Version:           attrsStateVersion,
		JobID:             w.opts.JobID,
		Phase:             w.opts.Phase,
		Prefix:            paths.Prefix,
		SourceRoot:        w.opts.SourceRoot,
		SourceRootDisplay: w.opts.SourceRootDisplay,
		ListType:          w.opts.ListType,
		Columns:           append([]string(nil), w.columns...),
		Hash:              w.opts.Hash,
		ListPath:          w.opts.ListPath,
		ListSize:          listSize,
		ListModTime:       listModTime,
		UpdatedAt:         time.Now().UTC(),
	}
	if resume.Resume {
		// Continue at the last committed prefix. The fingerprint fields are
		// re-stamped from THIS run's options (they already matched, or the resume
		// would have been refused); everything else is the previous progress.
		state.CommittedSeq = resume.Prior.CommittedSeq
		state.CommittedOffset = resume.Prior.CommittedOffset
		state.AttrsSize = resume.Prior.AttrsSize
		state.PathsSize = resume.Prior.PathsSize
		state.IssuesSize = resume.Prior.IssuesSize
		state.AttrsRows = resume.Prior.AttrsRows
		state.PathsRows = resume.Prior.PathsRows
		state.Missing = resume.Prior.Missing
		state.Skipped = resume.Prior.Skipped
		state.SkippedOutsideRoot = resume.Prior.SkippedOutsideRoot
		state.SkippedNonRegular = resume.Prior.SkippedNonRegular
		state.SkippedStatFailed = resume.Prior.SkippedStatFailed
		state.HashBytes = resume.Prior.HashBytes
		state.HashErrors = resume.Prior.HashErrors
	}
	// The byte counter reported in progress is cumulative for the whole run, so a
	// resumed pass starts where the checkpoint left off rather than at 0.
	w.hashedBytes.Store(state.HashBytes)

	// A fresh start truncates: a previous attempt may have left a longer tail than
	// this run will write, and the stale rows must not survive into the artifact.
	// A resumed start truncates to the recorded sizes instead (see openAttrsSink).
	sink, err := openAttrsSink(paths, !resume.Resume,
		state.AttrsSize, state.PathsSize, state.IssuesSize, w.columns)
	if err != nil {
		return exportAttrStats{}, err
	}
	defer sink.discard()
	if !resume.Resume {
		if err := sink.writeHeader(w.header()); err != nil {
			return exportAttrStats{}, err
		}
	}
	if _, err := in.Seek(state.CommittedOffset, io.SeekStart); err != nil {
		return exportAttrStats{}, fmt.Errorf("seek source list to %d: %w", state.CommittedOffset, err)
	}
	// One buffered reader for the whole run: a second one would discard whatever
	// the first had read ahead, and those lines would never come back.
	sourceReader := bufio.NewReaderSize(in, exportAttrReadChunk)

	workers := w.opts.Concurrency
	if workers <= 0 {
		workers = exportAttrDefaultConcurrency
	}
	// The checksum pool used to be separate. It is one pool now, but the Server's
	// hash_concurrency knob still has to mean something: when it asks for fewer
	// concurrent readers than workers, the extra workers wait here instead of all
	// hammering the filesystem. Equal values (the default) make this a no-op.
	if n := w.opts.HashConcurrency; n > 0 && n < workers {
		w.hashSem = make(chan struct{}, n)
	}

	// tokens is the in-flight window: the dispatcher takes one per task and the
	// committer releases it once that task is committed. It bounds both the
	// reorder map and how far the readers can run ahead of the writer.
	tokensCap := workers * 256
	if tokensCap < 65536 {
		tokensCap = 65536
	}
	tokens := make(chan struct{}, tokensCap)
	taskCh := make(chan attrsTask, workers*4)
	resultCh := make(chan attrsResult, workers*4)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var dispatchWG sync.WaitGroup
	var dispatchErr error
	dispatchWG.Add(1)
	go func() {
		defer dispatchWG.Done()
		// Closing taskCh is the dispatcher's exit signal to the workers, and the
		// head of the shutdown chain in §3.5 of the refactor plan.
		defer close(taskCh)
		dispatchErr = w.dispatch(runCtx, sourceReader, tokens, taskCh, state.CommittedSeq, state.CommittedOffset)
	}()

	var workerWG sync.WaitGroup
	for i := 0; i < workers; i++ {
		workerWG.Add(1)
		go func() {
			defer workerWG.Done()
			for task := range taskCh {
				w.work(runCtx, task, resultCh)
			}
		}()
	}
	go func() {
		// The supervisor is the only place that closes resultCh: a worker closing
		// it would race with its siblings, and without the close the committer
		// could never tell "done" from "slow".
		workerWG.Wait()
		close(resultCh)
	}()

	commitErr := w.commit(runCtx, cancel, resultCh, tokens, sink, &state, paths)
	dispatchWG.Wait()

	if commitErr != nil {
		return w.pipelineStats(state), commitErr
	}
	if err := ctx.Err(); err != nil {
		return w.pipelineStats(state), err
	}
	if dispatchErr != nil && !errors.Is(dispatchErr, context.Canceled) {
		return w.pipelineStats(state), dispatchErr
	}

	// Force one last checkpoint and sample: a short run may never reach a ticker
	// tick, and the Server should get the committed snapshot before the result.
	if err := w.checkpoint(sink, &state, paths); err != nil {
		return w.pipelineStats(state), err
	}
	w.reportProgress(&state)

	state.LastAttempt = &attrsAttempt{
		Executed:   true,
		Resumed:    resume.Resume,
		ResumedRow: resume.FromRow,
		Reason:     resume.Reason,
		Detail:     resume.Detail,
		At:         time.Now().UTC(),
	}
	// Publish: flush, drop any stale tail left by a previous attempt, then rename.
	// The rename is what makes the artifacts visible, so a half-written file is
	// never a published artifact.
	if err := sink.publish(); err != nil {
		return w.pipelineStats(state), err
	}
	// The checkpoint has no further use, and leaving it would make the next run
	// try to resume a finished task.
	_ = os.Remove(paths.State)

	stats := w.pipelineStats(state)
	stats.Bytes = uint64(fileSize(paths.Attrs))
	return stats, nil
}

// dispatch reads the source list and hands one task per non-empty, non-comment
// line to the workers.
//
// It is the only reader, which is what makes seq dense and the byte offset exact:
// blank and comment lines consume bytes but produce no seq, so their bytes land in
// the endOffset of the next real line and the checkpoint always falls on a line
// boundary.
func (w *exportAttrWriter) dispatch(
	ctx context.Context,
	reader *bufio.Reader,
	tokens chan<- struct{},
	taskCh chan<- attrsTask,
	startSeq uint64,
	startOffset int64,
) error {
	seq, offset := startSeq, startOffset
	for {
		line, n, err := readAttrsLine(reader)
		atEOF := err == io.EOF
		if err != nil && !atEOF {
			return fmt.Errorf("read path list: %w", err)
		}
		offset += n
		if line != "" && !strings.HasPrefix(line, "#") {
			select {
			case tokens <- struct{}{}:
			case <-ctx.Done():
				return ctx.Err()
			}
			seq++
			select {
			case taskCh <- attrsTask{seq: seq, raw: line, endOffset: offset}:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if atEOF {
			return nil
		}
	}
}

// work is one worker's step: classify the line (the only lstat it will ever get)
// and, when a checksum was requested, digest the file it points at.
func (w *exportAttrWriter) work(ctx context.Context, task attrsTask, resultCh chan<- attrsResult) {
	result := attrsResult{attrsTask: task}
	func() {
		defer func() {
			// An unrecovered panic would take the whole process down and lose every
			// row since the last checkpoint. One bad file is not worth that.
			if r := recover(); r != nil {
				result.outcome = outcomeStatFailed{err: fmt.Errorf("panic: %v", r)}
			}
		}()
		result.outcome = w.classifyAndHash(ctx, task)
	}()
	if result.outcome == nil {
		result.outcome = outcomeStatFailed{err: errors.New("worker produced no outcome")}
	}
	select {
	case resultCh <- result:
	case <-ctx.Done():
		// Cancelled: dropping an uncommitted result is safe, the checkpoint does
		// not include it.
	}
}

// classifyAndHash keeps stat and checksum in the same worker, so a slow digest
// never holds up another file's stat and no file is stat'd twice.
func (w *exportAttrWriter) classifyAndHash(ctx context.Context, task attrsTask) exportAttrOutcome {
	out := classifyExportAttrLine(task.raw, w.opts)
	emit, ok := out.(outcomeEmit)
	if !ok || !w.wantsHash {
		return out
	}
	if sem := w.hashSem; sem != nil {
		select {
		case sem <- struct{}{}:
			defer func() { <-sem }()
		case <-ctx.Done():
			return out
		}
	}
	emit.sum, emit.bytes, emit.hashErr = hashFileMD5WithProgress(ctx, emit.entry.localPath, func(n int) {
		w.hashedBytes.Add(uint64(n))
	})
	if errors.Is(emit.hashErr, fs.ErrNotExist) {
		// lstat succeeded but the file was gone by the time it was opened. There is
		// no second stat to catch this any more, so the open error has to become
		// the same "missing" the two-stage pipeline produced -- and the path must
		// not stay in paths.txt.
		return outcomeMissing{}
	}
	return emit
}

// commit writes results in seq order and is the only writer of both the artifacts
// and the checkpoint.
func (w *exportAttrWriter) commit(
	ctx context.Context,
	cancel context.CancelFunc,
	resultCh <-chan attrsResult,
	tokens chan struct{},
	sink *attrsSink,
	state *attrsState,
	paths attrsPaths,
) error {
	pending := make(map[uint64]attrsResult, 16)
	next := state.CommittedSeq + 1
	ticker := time.NewTicker(attrsProgressInterval)
	defer ticker.Stop()
	var writeErr error
	var consecutiveStatFailed, consecutiveMissing uint64
	// dirty is "something committed since the last checkpoint". Without it the
	// ticker rewrites a byte-identical state file every 30s while the committer
	// waits on a large file's seq -- two syscalls and a rename for no change.
	dirty := false

	for {
		select {
		case r, ok := <-resultCh:
			if !ok {
				if writeErr != nil {
					return writeErr
				}
				if len(pending) > 0 {
					// A worker dropped a result without cancelling: the pipeline would
					// silently lose rows and the artifacts would still look valid.
					return fmt.Errorf("attrs pipeline ended with %d uncommitted rows", len(pending))
				}
				return ctx.Err()
			}
			pending[r.seq] = r
			for {
				cur, ok := pending[next]
				if !ok {
					break
				}
				delete(pending, next)
				next++
				<-tokens
				if writeErr != nil {
					continue
				}
				if err := w.writeResult(sink, state, cur); err != nil {
					// Stop the readers, but keep draining: a worker blocked on send
					// would never let resultCh close.
					writeErr = err
					cancel()
					continue
				}
				if err := guardSourceFailure(state, cur.outcome, &consecutiveStatFailed, &consecutiveMissing); err != nil {
					writeErr = err
					cancel()
					continue
				}
				dirty = true
			}

		case <-ticker.C:
			// The output position can stall on one large file for minutes. The
			// ticker is what keeps the page moving: hashedBytes keeps growing even
			// while no row can be committed.
			if writeErr == nil {
				// The sample goes out every tick (hashedBytes keeps moving while a
				// large file is being read); the state file is only rewritten when
				// the committed prefix actually changed. UpdatedAt therefore only
				// advances on commits, which is what checkpoint_expired wants to
				// measure -- a hash long enough to age out a checkpoint would be
				// terabytes read without a single row, and that cannot happen.
				if dirty {
					if err := w.checkpoint(sink, state, paths); err != nil {
						// A failed checkpoint only costs reproducibility, not data:
						// the old one is still on disk and the next tick retries.
						w.log.Warn("attrs checkpoint failed", zap.Error(err))
					} else {
						dirty = false
					}
				}
				w.reportProgress(state)
			}

		case <-ctx.Done():
			for range resultCh {
				<-tokens
			}
			if writeErr != nil {
				return writeErr
			}
			return ctx.Err()
		}
	}
}

// guardSourceFailure fails the pass when the source looks gone rather than merely
// imperfect.
//
// Consecutive, not a ratio: a few unreadable files are normal, a mount that died
// fails everything in a row. Missing only counts in the walking modes -- a
// file_list is the user's assertion about which paths exist, so a long run of
// missing entries there is the expected answer.
func guardSourceFailure(state *attrsState, outcome exportAttrOutcome, statFailed, missing *uint64) error {
	switch outcome.(type) {
	case outcomeStatFailed:
		*statFailed++
		*missing = 0
	case outcomeMissing:
		*missing++
		*statFailed = 0
	default:
		*statFailed, *missing = 0, 0
	}
	if *statFailed >= attrsStatFailureRun {
		return fmt.Errorf("%d consecutive stat failures; the source looks unavailable", *statFailed)
	}
	if state.ListType != exportAttrListTypeFiles && *missing >= attrsMissingFailureRun {
		return fmt.Errorf("%d consecutive missing entries; the source looks unavailable", *missing)
	}
	return nil
}

// writeResult applies one committed result to the artifacts and the counters.
// Ordering is the committer's, so this never has to look at a seq.
func (w *exportAttrWriter) writeResult(sink *attrsSink, state *attrsState, r attrsResult) error {
	// Ordering inside this function: write the artifacts FIRST, bump the counters
	// after. A failed write must not leave a counter describing a row that is not
	// on disk -- the checkpoint would then advance over data that was never
	// written, and the counters are what the Server reports as progress.
	switch out := r.outcome.(type) {
	case outcomeMissing:
		if err := sink.writeIssue(attrsIssueRow{rel: artifactPath(r.raw, out.rel), reason: "missing"}); err != nil {
			return err
		}
		if err := sink.writeStatusRow(artifactPath(r.raw, out.rel), agentcontract.AttrStatusMissing); err != nil {
			return err
		}
		state.Missing++
		state.AttrsRows++
	case outcomeSkipped:
		// One switch decides both the status column and the counter: they describe
		// the same rejection, and two copies of the same switch drift.
		status, counter := agentcontract.AttrStatusNonRegular, &state.SkippedNonRegular
		switch out.reason {
		case skipOutsideRoot:
			status, counter = agentcontract.AttrStatusOutsideRoot, &state.SkippedOutsideRoot
		case skipNonRegular:
			// default
		}
		if err := sink.writeIssue(attrsIssueRow{rel: artifactPath(r.raw, out.rel), reason: out.reason.String()}); err != nil {
			return err
		}
		if err := sink.writeStatusRow(artifactPath(r.raw, out.rel), status); err != nil {
			return err
		}
		state.Skipped++
		*counter++
		state.AttrsRows++
	case outcomeStatFailed:
		detail := ""
		if out.err != nil {
			detail = sanitizeHashDetail(out.err.Error())
		}
		if err := sink.writeIssue(attrsIssueRow{rel: artifactPath(r.raw, out.rel), reason: "stat_failed", detail: detail}); err != nil {
			return err
		}
		if err := sink.writeStatusRow(artifactPath(r.raw, out.rel), agentcontract.AttrStatusStatFailed); err != nil {
			return err
		}
		state.Skipped++
		state.SkippedStatFailed++
		state.AttrsRows++
	case outcomeIgnored:
	case outcomeEmit:
		if err := sink.writePath(out.entry.rel); err != nil {
			return err
		}
		var issue *attrsIssueRow
		if out.hashErr != nil {
			reason, detail := hashIssue(out.hashErr)
			issue = &attrsIssueRow{rel: out.entry.rel, reason: reason, detail: detail}
		}
		cell := renderExportAttrRow(w.columns, out.entry, out.sum, out.hashErr)
		// The status column answers "does this row need attention", so a checksum
		// failure is marked here as well as in the md5 cell. It stays emitted: the
		// file exists and downstream copy must still see it.
		status := agentcontract.AttrStatusOK
		if out.hashErr != nil {
			status, _ = hashIssue(out.hashErr)
		}
		if err := sink.writeRow(attrsRow{status: status, rel: out.entry.rel, cell: cell, emitted: true}); err != nil {
			return err
		}
		if issue != nil {
			if err := sink.writeIssue(*issue); err != nil {
				return err
			}
		}
		state.PathsRows++
		state.HashBytes += out.bytes
		if out.hashErr != nil {
			state.HashErrors++
		}
		state.AttrsRows++
	}
	// Only a fully written row is committed, so the resume point can never
	// describe a row the artifact does not have.
	state.CommittedSeq = r.seq
	state.CommittedOffset = r.endOffset
	return nil
}

// checkpoint hands the buffered bytes to the OS and records the committed prefix.
func (w *exportAttrWriter) checkpoint(sink *attrsSink, state *attrsState, paths attrsPaths) error {
	attrsOff, pathsOff, issuesOff, err := sink.checkpoint()
	if err != nil {
		return err
	}
	state.AttrsSize, state.PathsSize, state.IssuesSize = attrsOff, pathsOff, issuesOff
	state.UpdatedAt = time.Now().UTC()
	// TODO(fsync): call Sync() on the three artifacts here if losing the last
	// interval to a power loss ever matters more than three syscalls every 30s.
	// Today it does not: a short artifact is caught by loadAttrsState and the pass
	// reruns from the beginning.
	return saveAttrsState(paths.State, *state)
}

// reportProgress emits one sample. Only the committer calls this, so the counters
// are read from the same goroutine that writes them -- no atomics, no race.
func (w *exportAttrWriter) reportProgress(state *attrsState) {
	if w.opts.Progress == nil {
		return
	}
	w.opts.Progress(state.AttrsRows, state.PathsRows, w.hashedBytes.Load())
}

// attrsSink owns the three artifacts while a run appends to them.
//
// Append-only, no per-row fsync: the checkpoint records how many bytes the OS has
// been given, and a resume seeks to that offset. A stale tail left by an earlier
// attempt is dropped once, at the end, by publish.
type attrsSink struct {
	attrs  *os.File
	paths  *os.File
	issues *os.File

	attrsBuf  *bufio.Writer
	pathsBuf  *bufio.Writer
	issuesBuf *bufio.Writer

	attrsN  int64
	pathsN  int64
	issuesN int64

	// finalIssues is the published name, remembered so a clean run can remove a
	// stale side file left by an earlier attempt.
	finalIssues string
	// columns is the attribute column set, needed to shape a status row.
	columns []string
}

// openAttrsSink opens the three append-only artifacts.
//
// truncate=true is a fresh start: whatever a previous attempt left is discarded
// now, not at publish, so a crash before publish cannot leave stale rows behind a
// shorter new artifact. truncate=false is a resume: the file is truncated DOWN to
// the recorded size (dropping a longer stale tail) and the write position is set
// there. Because the caller already checked that no artifact is shorter than its
// recorded size, this seek can never land past EOF.
func openAttrsSink(paths attrsPaths, truncate bool, attrsN, pathsN, issuesN int64, columns []string) (*attrsSink, error) {
	open := func(final string, off int64) (*os.File, *bufio.Writer, error) {
		flags := os.O_CREATE | os.O_WRONLY
		if truncate {
			flags |= os.O_TRUNC
		}
		f, err := os.OpenFile(final+artifactSuffix, flags, 0o640)
		if err != nil {
			return nil, nil, fmt.Errorf("open %s: %w", final, err)
		}
		if !truncate {
			if err := f.Truncate(off); err != nil {
				_ = f.Close()
				return nil, nil, fmt.Errorf("truncate %s to %d: %w", final, off, err)
			}
			if _, err := f.Seek(off, io.SeekStart); err != nil {
				_ = f.Close()
				return nil, nil, fmt.Errorf("seek %s to %d: %w", final, off, err)
			}
		}
		return f, bufio.NewWriterSize(f, 1<<20), nil
	}
	sink := &attrsSink{}
	var err error
	if sink.attrs, sink.attrsBuf, err = open(paths.Attrs, attrsN); err != nil {
		return nil, err
	}
	if sink.paths, sink.pathsBuf, err = open(paths.Files, pathsN); err != nil {
		sink.discard()
		return nil, err
	}
	if sink.issues, sink.issuesBuf, err = open(paths.Issues, issuesN); err != nil {
		sink.discard()
		return nil, err
	}
	sink.attrsN, sink.pathsN, sink.issuesN = attrsN, pathsN, issuesN
	sink.finalIssues = paths.Issues
	sink.columns = columns
	return sink, nil
}

func (s *attrsSink) writeHeader(header string) error {
	if _, err := s.attrsBuf.WriteString(header); err != nil {
		return fmt.Errorf("write attrs header: %w", err)
	}
	s.attrsN += int64(len(header))
	return nil
}

// writePath appends one surviving path to paths.txt, the copy input.
func (s *attrsSink) writePath(rel string) error {
	if _, err := s.pathsBuf.WriteString(rel + "\n"); err != nil {
		return fmt.Errorf("write path list: %w", err)
	}
	s.pathsN += int64(len(rel)) + 1
	return nil
}

// writeStatusRow appends one TSV row for a line that produced no file.
func (s *attrsSink) writeStatusRow(raw, status string) error {
	cell := make([]string, len(s.columns))
	if len(cell) > 0 {
		// Same escaping as an ok row: a name containing a tab must not become two
		// columns just because the entry produced no file.
		cell[0] = escapeTSV(raw)
	}
	return s.writeRow(attrsRow{status: status, rel: raw, cell: cell, emitted: false})
}

// writeRow appends one TSV row. The path list was written by the same committer
// just before it: an emitted row always describes a file already in paths.txt.
func (s *attrsSink) writeRow(row attrsRow) error {
	cell := make([]string, 0, len(row.cell)+1)
	if len(row.cell) > 0 {
		cell = append(cell, row.cell[0], row.status)
		cell = append(cell, row.cell[1:]...)
	} else {
		cell = append(cell, row.status)
	}
	line := joinTSVRow(cell)
	if _, err := s.attrsBuf.WriteString(line); err != nil {
		return fmt.Errorf("write attrs row: %w", err)
	}
	s.attrsN += int64(len(line))
	return nil
}

// writeIssue appends one anomaly row, writing the header on first use.
//
// The header is lazy on purpose: a run with no anomalies must leave no side file
// at all, and a header-only artifact is noise that also contradicts a TSV that
// looks clean.
func (s *attrsSink) writeIssue(row attrsIssueRow) error {
	if s.issuesN == 0 {
		const header = "path\treason\tdetail\n"
		if _, err := s.issuesBuf.WriteString(header); err != nil {
			return fmt.Errorf("write issues header: %w", err)
		}
		s.issuesN += int64(len(header))
	}
	line := joinTSVRow([]string{escapeTSV(row.rel), row.reason, escapeTSV(row.detail)})
	if _, err := s.issuesBuf.WriteString(line); err != nil {
		return fmt.Errorf("write issue row: %w", err)
	}
	s.issuesN += int64(len(line))
	return nil
}

// checkpoint hands the buffered bytes to the OS and reports the offsets that are
// now on disk. No fsync: see the file header.
func (s *attrsSink) checkpoint() (int64, int64, int64, error) {
	if err := s.flush(); err != nil {
		return 0, 0, 0, err
	}
	return s.attrsN, s.pathsN, s.issuesN, nil
}

func (s *attrsSink) flush() error {
	if err := s.attrsBuf.Flush(); err != nil {
		return fmt.Errorf("flush attrs: %w", err)
	}
	if err := s.pathsBuf.Flush(); err != nil {
		return fmt.Errorf("flush path list: %w", err)
	}
	if err := s.issuesBuf.Flush(); err != nil {
		return fmt.Errorf("flush issues: %w", err)
	}
	return nil
}

// publish flushes, drops any bytes past the last row written by THIS run, and
// renames the three artifacts into place.
//
// The truncate is the only one in the file and runs once per task: a resumed run
// appended to a file that may still carry a longer tail from a failed attempt,
// and without this the tail would be read as extra rows (and, in the path list,
// as files to copy).
func (s *attrsSink) publish() error {
	if err := s.flush(); err != nil {
		return err
	}
	if err := s.attrs.Truncate(s.attrsN); err != nil {
		return fmt.Errorf("truncate attrs: %w", err)
	}
	if err := s.paths.Truncate(s.pathsN); err != nil {
		return fmt.Errorf("truncate path list: %w", err)
	}
	if s.issuesN > 0 {
		if err := s.issues.Truncate(s.issuesN); err != nil {
			return fmt.Errorf("truncate issues: %w", err)
		}
	}
	names := []string{s.attrs.Name(), s.paths.Name()}
	issuesTemp := s.issues.Name()
	if s.issuesN > 0 {
		names = append(names, issuesTemp)
	}
	if err := s.discard(); err != nil {
		return err
	}
	if s.issuesN == 0 {
		// A clean run leaves no side file at all: not an empty one, and not a
		// stale one from an attempt that did find anomalies.
		_ = os.Remove(issuesTemp)
		_ = os.Remove(s.finalIssues)
	}
	for _, temp := range names {
		target := strings.TrimSuffix(temp, artifactSuffix)
		if err := os.Rename(temp, target); err != nil {
			return fmt.Errorf("publish %s: %w", target, err)
		}
	}
	return nil
}

func (s *attrsSink) discard() error {
	var first error
	for _, f := range []*os.File{s.attrs, s.paths, s.issues} {
		if f == nil {
			continue
		}
		if err := f.Close(); err != nil && first == nil {
			first = err
		}
	}
	s.attrs, s.paths, s.issues = nil, nil, nil
	return first
}

// readAttrsLine reads one list line, splitting on '\n' only, and reports how many
// BYTES it consumed.
//
// bufio.Reader rather than bufio.Scanner on purpose: Scanner drops the terminator
// and does not report how much it consumed, and it caps a line at a fixed size.
// The byte count is the checkpoint.
//
// The byte count is what makes the resume offset exact: ListOffset advances by the
// bytes of the lines whose rows are already on disk, so a later run can seek there
// and continue on a line boundary.
func readAttrsLine(reader *bufio.Reader) (string, int64, error) {
	raw, err := reader.ReadString('\n')
	n := int64(len(raw))
	if len(raw) > 0 {
		return normalizeAttrListLine(raw), n, err
	}
	return "", n, err
}

func (e *Executor) attrResumeMaxAge() time.Duration {
	// Zero is the operator's "disable resume" switch, documented in
	// agentconfig. Mapping it to the default made that switch unreachable: the
	// config default is already 48h, so zero can only mean it was set on purpose.
	// A negative value is treated as "unset" and falls back to the default.
	if e.cfg.AttrResumeMaxAge < 0 {
		return exportAttrResumeMaxAgeDefault
	}
	return e.cfg.AttrResumeMaxAge
}

// emitAttrsProgress reports absolute counters for one attrs run.
//
// Emitted on the checkpoint cadence (30s) by the committer, which is also what
// makes the numbers durable. rowsDone counts TSV rows (including the status rows
// for entries that produced no file); pathsRows counts the files actually
// exported; bytesDone is the checksum read counter, which keeps moving while a
// large file holds the output position.
func (e *Executor) emitAttrsProgress(jobID, outPrefix string, rows, pathsRows, bytesDone uint64) {
	if strings.TrimSpace(jobID) == "" {
		return
	}
	e.emitBestEffort(&agentv1.Event{
		EventId:   uuid.NewString(),
		EventType: "attrs_progress",
		Body: &agentv1.Event_AttrsProgress{AttrsProgress: &agentv1.AttrsProgress{
			JobId:     jobID,
			OutPrefix: outPrefix,
			RowsDone:  rows,
			PathsRows: pathsRows,
			HashBytes: bytesDone,
		}},
	})
}

// attrsIssueRow is one anomalous entry: either it produced no row, or it
// produced one whose checksum failed.
func fileSize(path string) int64 {
	info, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return info.Size()
}

// logPipelineStart records what the pipeline decided about resuming.
func logPipelineStart(log *zap.Logger, resume attrsResumeDecision, paths attrsPaths) {
	log.Info("export attrs resume decision",
		zap.Bool("resumed", resume.Resume),
		zap.String("reason", resume.Reason),
		zap.Uint64("resumed_from_row", resume.FromRow),
		zap.String("state_path", paths.State))
}

// attrsRow is one rendered row.
//
// emitted is what separates the two outputs. The TSV gets every row; the path
// list -- the file downstream copy executes -- gets only rows that name a real
// file. That is the whole reason status exists: it lets one artifact say what the
// user asked for without the other one lying about what can be copied.

type attrsRow struct {
	status  string
	rel     string
	cell    []string
	emitted bool
}

// recordAttrsFailure appends the failure reason to the checkpoint already on disk.
//
// Read-modify-write on purpose. The file is the only durable record of how far
// the run got, and only the pipeline knows that; overwriting it from here with a
// partial view would silently discard a previous attempt's progress.

func recordAttrsFailure(path string, resume attrsResumeDecision, cause error, log *zap.Logger) {
	raw, readErr := os.ReadFile(path)
	if readErr != nil {
		// No checkpoint means no progress worth preserving, and writing a skeleton
		// would be actively harmful: a zero BatchSize / empty JobID makes the next
		// attempt refuse with "批次大小已变更（0 → 50000）", which is a nonsense
		// explanation for a task that simply failed early. The failure reason lives
		// on the task row (LastError), which is where the user looks anyway.
		return
	}
	var state attrsState
	if err := json.Unmarshal(raw, &state); err != nil {
		log.Warn("export attrs: checkpoint is unreadable; not recording failure on it", zap.Error(err))
		return
	}
	// UpdatedAt is DELIBERATELY left alone. It means "last progress", and it is what
	// checkpoint_expired compares against. Refreshing it here would make a task that
	// is retried forever keep its checkpoint alive forever -- and would silently
	// undo a refusal (params_changed / checkpoint_expired) that this very attempt
	// had decided on before failing early.
	state.LastAttempt = &attrsAttempt{
		Executed:   true,
		Resumed:    resume.Resume,
		ResumedRow: resume.FromRow,
		Reason:     resume.Reason,
		Detail:     resume.Detail,
		Error:      cause.Error(),
		At:         time.Now().UTC(),
	}
	if err := saveAttrsState(path, state); err != nil {
		log.Warn("export attrs: persist failure checkpoint failed", zap.Error(err))
	}
}

// pipelineStats folds the checkpointed counters into the phase stats.
func (w *exportAttrWriter) pipelineStats(state attrsState) exportAttrStats {
	return exportAttrStats{
		// Lines is what the Server reports as attrs_lines / difference_lines: the
		// number of files that came out clean, i.e. the path-list rows. Status
		// rows for entries that produced no file are NOT files.
		Lines:              state.PathsRows,
		HashBytes:          state.HashBytes,
		HashErrors:         state.HashErrors,
		Missing:            state.Missing,
		Skipped:            state.Skipped,
		SkippedOutsideRoot: state.SkippedOutsideRoot,
		SkippedNonRegular:  state.SkippedNonRegular,
		SkippedStatFailed:  state.SkippedStatFailed,
		Resumed:            w.resume.Resume,
		ResumedRow:         w.resume.FromRow,
		ResumeReason:       w.resume.Reason,
		ResumeDetail:       w.resume.Detail,
	}
}

type attrsIssueRow struct {
	rel    string
	reason string
	detail string
}

// artifactPath is the name a row carries in the artifacts: the source-root-
// relative form when the line resolved, otherwise the line itself (an
// outside_root entry has no relative form to show).
func artifactPath(raw, rel string) string {
	if rel != "" {
		return rel
	}
	return raw
}
