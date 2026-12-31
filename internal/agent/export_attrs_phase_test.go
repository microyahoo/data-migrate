package agent

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
)

func newExportAttrsExecutor(t *testing.T) *Executor {
	t.Helper()
	return &Executor{ctx: context.Background(), cfg: ExecutorConfig{WorkerDir: t.TempDir()}}
}

// export_attrs must reject a relative source_root rather than resolving it
// against the Agent's working directory.
func TestExportAttrsPhaseRejectsRelativeSourceRoot(t *testing.T) {
	e := newExportAttrsExecutor(t)
	workDir := t.TempDir()
	list := filepath.Join(workDir, "list.txt")
	if err := os.WriteFile(list, []byte("a.txt\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	_, err := e.exportAttrsPhase(context.Background(), &agentv1.BuildDiffManifest{
		ManifestPath: list,
		SourceRoot:   "relative/root",
		Phase:        agentcontract.DiffManifestPhaseExportAttrs,
	}, workDir)
	if err == nil || !strings.Contains(err.Error(), "absolute source_root") {
		t.Fatalf("err = %v, want an absolute-source_root error", err)
	}
}

func TestExportAttrsPhaseRejectsRelativeManifestPath(t *testing.T) {
	e := newExportAttrsExecutor(t)
	workDir := t.TempDir()
	_, err := e.exportAttrsPhase(context.Background(), &agentv1.BuildDiffManifest{
		ManifestPath: "relative/list.txt",
		SourceRoot:   workDir,
		Phase:        agentcontract.DiffManifestPhaseExportAttrs,
	}, workDir)
	if err == nil || !strings.Contains(err.Error(), "absolute manifest_path") {
		t.Fatalf("err = %v, want an absolute-manifest_path error", err)
	}
}

// The phase writes three artifacts and reports their counters.
func TestExportAttrsPhaseWritesArtifacts(t *testing.T) {
	e := newExportAttrsExecutor(t)
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("hello\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	workDir := t.TempDir()
	list := filepath.Join(workDir, "list.txt")
	if err := os.WriteFile(list, []byte("a.txt\n"), 0o640); err != nil {
		t.Fatal(err)
	}

	result, err := e.exportAttrsPhase(context.Background(), &agentv1.BuildDiffManifest{
		ManifestPath: list,
		SourceRoot:   root,
		ListType:     "all_files",
		ExportAttrs:  []string{"Path", "Size"},
		ExportHash:   "md5sum",
		Phase:        agentcontract.DiffManifestPhaseExportAttrs,
	}, workDir)
	if err != nil {
		t.Fatal(err)
	}
	if result.GetAttrsLines() != 1 {
		t.Fatalf("attrs_lines = %d, want 1", result.GetAttrsLines())
	}
	for _, path := range []string{
		result.GetAttrsPath(),
		result.GetFilesPath(),
		filepath.Join(workDir, "source-files.attrs.meta.json"),
	} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("artifact %s missing: %v", path, err)
		}
	}
	meta, err := os.ReadFile(filepath.Join(workDir, "source-files.attrs.meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	// meta.columns must be the TSV header verbatim. It used to omit the implicit
	// status column, so a consumer locating a column by index read the wrong one:
	// the file had one more column than the metadata claimed.
	var metaDoc struct {
		Columns []string `json:"columns"`
	}
	if err := json.Unmarshal(meta, &metaDoc); err != nil {
		t.Fatal(err)
	}
	header, err := os.Open(filepath.Join(workDir, "source-files.attrs.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	headerLine, err := bufio.NewReader(header).ReadString('\n')
	header.Close()
	if err != nil {
		t.Fatal(err)
	}
	if got, want := strings.Join(metaDoc.Columns, ","), strings.Join(strings.Split(strings.TrimSpace(headerLine), "\t"), ","); got != want {
		t.Fatalf("meta.columns = %q, TSV header = %q", got, want)
	}
	for _, want := range []string{`"time_layout"`, `"mtime_precision": "second"`, `"hash": "md5sum"`} {
		if !strings.Contains(string(meta), want) {
			t.Fatalf("meta.json missing %s:\n%s", want, meta)
		}
	}
	// The recorded precision must describe the layout actually used: second
	// precision means the layout carries NO fractional digits.
	// Count the digits between "." and "Z" in the layout itself, rather than
	// guessing: the layout is the contract, and counting is the only way this
	// assertion keeps working if someone edits the layout.
	fracDigits := 0
	if dot := strings.Index(attrTimeLayout, "."); dot >= 0 {
		for _, r := range attrTimeLayout[dot+1:] {
			if r == 'Z' {
				break
			}
			fracDigits++
		}
	}
	if want := "second"; attrTimePrecision != want || fracDigits != 0 {
		t.Fatalf("precision = %q with %d fractional digits; meta must describe the layout",
			attrTimePrecision, fracDigits)
	}
}

// materialize drops the selection locally and removes duplicate lines.
func TestMaterializeSelectionPhaseDeduplicates(t *testing.T) {
	e := newExportAttrsExecutor(t)
	workDir := t.TempDir()
	result, err := e.materializeSelectionPhase(context.Background(), &agentv1.BuildDiffInventory{
		JobId:          "job1",
		StagingPath:    "raw/source.txt",
		Phase:          agentcontract.DiffInventoryPhaseMaterialize,
		SelectionPaths: []string{"b.txt", "a.txt", "b.txt"},
		SortParallel:   4,
		SortMemory:     "1G",
	}, workDir)
	if err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(result.GetLocalPath())
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(string(body)); got != "a.txt\nb.txt" {
		t.Fatalf("selection = %q, want a.txt\\nb.txt", got)
	}
}

// An unknown processor phase still reports the existing error.
func TestBuildDiffManifestRejectsUnknownPhase(t *testing.T) {
	e := newExportAttrsExecutor(t)
	_, err := e.buildDiffManifestContext(context.Background(), &agentv1.BuildDiffManifest{
		JobId: "job",
		Phase: "not_a_phase",
	})
	if err == nil || !strings.Contains(err.Error(), "unsupported diff manifest processor phase") {
		t.Fatalf("err = %v, want the unsupported-phase error", err)
	}
}

// The phase result must carry the resume outcome: the detail page has nothing
// else to read it from, and the checkpoint itself is local to the Worker.
func TestExportAttrsPhaseReportsResumeOutcome(t *testing.T) {
	e := newExportAttrsExecutor(t)
	workDir := t.TempDir()
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(), "a.txt")

	action := &agentv1.BuildDiffManifest{
		JobId:           "job1",
		Phase:           agentcontract.DiffManifestPhaseExportAttrs,
		ManifestPath:    list,
		SourceRoot:      root,
		ListType:        "all_files",
		ExportAttrs:     []string{"Path", "Size"},
		DispatchVersion: 7,
	}
	result, err := e.exportAttrsPhase(context.Background(), action, workDir)
	if err != nil {
		t.Fatal(err)
	}
	if result.Executed == nil || !result.GetExecuted() {
		t.Fatalf("executed = %v, want an explicit true", result.Executed)
	}
	// The dispatch version must come back untouched: it is the Server's fence
	// against a superseded command's late result.
	if result.GetDispatchVersion() != 7 {
		t.Fatalf("dispatch version = %d, want 7", result.GetDispatchVersion())
	}
	// A first run has nothing to resume and must not claim it did.
	if result.GetResumed() {
		t.Fatal("first run reported resumed=true")
	}
	if result.GetResumeReason() != "" {
		t.Fatalf("first run reported reason %q, want empty", result.GetResumeReason())
	}
}

// Two concurrent commands for the same (job, phase) must not both write: the
// loser returns executed=false instead of an error, because an error would mark
// the task failed while the winner is still working.
func TestExportAttrsPhaseRefusesConcurrentRunForSameJob(t *testing.T) {
	e := newExportAttrsExecutor(t)
	workDir := t.TempDir()
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(), "a.txt")
	action := &agentv1.BuildDiffManifest{
		JobId:        "job-concurrent",
		Phase:        agentcontract.DiffManifestPhaseExportAttrs,
		ManifestPath: list,
		SourceRoot:   root,
		ListType:     "all_files",
		ExportAttrs:  []string{"Path"},
	}

	// Hold the slot the way a running phase would.
	release, running := e.beginAttrsRun(action.GetJobId(), action.GetPhase(), defaultAttrArtifactPrefix)
	if running {
		t.Fatal("slot already held on a fresh executor")
	}
	defer release()

	result, err := e.exportAttrsPhase(context.Background(), action, workDir)
	if err != nil {
		t.Fatalf("a concurrent run must not return an error: %v", err)
	}
	if result.Executed == nil || result.GetExecuted() {
		t.Fatalf("executed = %v, want an explicit false", result.Executed)
	}
}

// The slot must be released when a run finishes, so the next dispatch can run.
func TestBeginAttrsRunReleasesSlot(t *testing.T) {
	e := newExportAttrsExecutor(t)
	release, running := e.beginAttrsRun("job", "phase", "source")
	if running {
		t.Fatal("slot already held")
	}
	release()
	release2, running := e.beginAttrsRun("job", "phase", "source")
	if running {
		t.Fatal("slot was not released")
	}
	release2()
}

// The two sides of a diff manifest share a job id and a phase name, so the
// execution slot MUST also key on the artifact prefix.
//
// Keyed on (job, phase) alone, the destination side would collide with the source
// side, return executed=false, and never run: the Server treats that as "someone
// else owns it" and returns. A mutex meant to stop two writers would become a rule
// that forbids the two sides from running in parallel at all.
func TestBeginAttrsRunSeparatesSidesByPrefix(t *testing.T) {
	e := newExportAttrsExecutor(t)

	sourceRelease, running := e.beginAttrsRun("job", "export_attrs", "source")
	if running {
		t.Fatal("source side reported as already running on a fresh executor")
	}
	defer sourceRelease()

	destRelease, running := e.beginAttrsRun("job", "export_attrs", "destination-both")
	if running {
		t.Fatal("destination side collided with the source side: the prefix is not in the key")
	}
	destRelease()

	// The same prefix still collides, which is the case the mutex exists for.
	secondRelease, running := e.beginAttrsRun("job", "export_attrs", "source")
	if !running {
		secondRelease()
		t.Fatal("the same (job, phase, prefix) did not collide")
	}
}
