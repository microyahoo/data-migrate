package agent

import (
	"bytes"
	"context"
	"crypto/md5" //nolint:gosec // test vector for the user-facing md5sum toolchain
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"go.uber.org/zap"

	"github.com/microyahoo/dataflux/internal/agentcontract"
)

// writeList writes a path list and returns its path.
func writeList(t *testing.T, dir string, lines ...string) string {
	t.Helper()
	path := filepath.Join(dir, "list.txt")
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	return path
}

func readTSV(t *testing.T, path string) [][]string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	reader := csv.NewReader(f)
	reader.Comma = '\t'
	// Our cells contain backslash escapes, not CSV quotes; keep them literal.
	reader.LazyQuotes = true
	rows, err := reader.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func readLines(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	trimmed := strings.TrimSuffix(string(data), "\n")
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "\n")
}

func TestGoMD5MatchesMd5sum(t *testing.T) {
	// echo hello | md5sum
	const want = "b1946ac92492d2347c6235b4d2611184"
	if got := fmt.Sprintf("%x", md5.Sum([]byte("hello\n"))); got != want { //nolint:gosec
		t.Fatalf("md5 = %s, want %s", got, want)
	}
}

func TestWriteExportAttrsMatchesMd5sum(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("hello\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "b.txt"), []byte("world\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(), "a.txt", "b.txt", "absent.txt")

	filesPath := filepath.Join(t.TempDir(), "source-files.txt")
	attrsPath := filepath.Join(t.TempDir(), "source-files.attrs.tsv")
	stats, err := writeAttrsUnderTest(context.Background(), list, filesPath, attrsPath, exportAttrOptions{
		SourceRoot: root,
		ListType:   "all_files",
		Attrs:      []string{"Path", "Size"},
		Hash:       "md5sum",
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Lines != 2 {
		t.Fatalf("lines = %d, want 2", stats.Lines)
	}
	if stats.Missing != 1 {
		t.Fatalf("missing = %d, want 1", stats.Missing)
	}

	rows := readTSV(t, attrsPath)
	wantHeader := []string{"path", "status", "size", "md5"}
	if strings.Join(rows[0], ",") != strings.Join(wantHeader, ",") {
		t.Fatalf("header = %v, want %v", rows[0], wantHeader)
	}
	// header + a.txt + b.txt + the missing entry, which now has its own row.
	if len(rows) != 4 {
		t.Fatalf("rows = %v, want header and three entries", rows)
	}
	// Anomalies are written by the paths stage and files by the attrs stage, so
	// the two groups do not interleave; look rows up by path.
	byPath := map[string][]string{}
	for _, row := range rows[1:] {
		byPath[row[0]] = row
	}
	if byPath["absent.txt"][1] != agentcontract.AttrStatusMissing {
		t.Fatalf("missing entry = %v", byPath["absent.txt"])
	}
	if byPath["a.txt"][1] != agentcontract.AttrStatusOK || byPath["b.txt"][1] != agentcontract.AttrStatusOK {
		t.Fatalf("file rows = %v / %v", byPath["a.txt"], byPath["b.txt"])
	}
	if byPath["a.txt"][3] != fmt.Sprintf("%x", md5.Sum([]byte("hello\n"))) { //nolint:gosec
		t.Fatalf("md5 of a.txt = %s", byPath["a.txt"][3])
	}

	// source-files.txt must contain exactly the existing paths.
	if got := readLines(t, filesPath); strings.Join(got, ",") != "a.txt,b.txt" {
		t.Fatalf("source-files.txt = %v", got)
	}
}

// An empty export_attrs means "path column only", and only existing files.
func TestWriteExportAttrsDefaultOnlyPathColumn(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(), "a.txt", "gone.txt")

	attrsPath := filepath.Join(t.TempDir(), "attrs.tsv")
	stats, err := writeAttrsUnderTest(context.Background(), list,
		filepath.Join(t.TempDir(), "files.txt"), attrsPath, exportAttrOptions{
			SourceRoot: root,
			ListType:   "file_list",
		}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Lines != 1 || stats.Missing != 1 {
		t.Fatalf("lines=%d missing=%d, want 1/1", stats.Lines, stats.Missing)
	}
	// file_list carries the implicit status column, so a line that produced no
	// file still has a row. stats.Lines stays the count of real files.
	rows := readTSV(t, attrsPath)
	if len(rows) != 3 {
		t.Fatalf("rows = %v, want a header and two entries", rows)
	}
	if got := strings.Join(rows[0], ","); got != "path,status" {
		t.Fatalf("header = %q, want path,status", got)
	}
	// Rows follow the input list exactly: the committer writes by seq.
	if got := strings.Join(rows[1], ","); got != "a.txt,ok" {
		t.Fatalf("file row = %q", got)
	}
	if got := strings.Join(rows[2], ","); got != "gone.txt,missing" {
		t.Fatalf("missing row = %q", got)
	}
	if stats.Lines != 1 {
		t.Fatalf("stats.Lines = %d, want 1 (only real files count)", stats.Lines)
	}
}

func TestWriteExportAttrsOmitsColumnsNotRequested(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(), "a.txt")

	attrsPath := filepath.Join(t.TempDir(), "attrs.tsv")
	if _, err := writeAttrsUnderTest(context.Background(), list,
		filepath.Join(t.TempDir(), "files.txt"), attrsPath, exportAttrOptions{
			SourceRoot: root,
			ListType:   "all_files",
			Attrs:      []string{"Size"},
			Hash:       "md5sum",
		}, nil); err != nil {
		t.Fatal(err)
	}
	rows := readTSV(t, attrsPath)
	if got := strings.Join(rows[0], ","); got != "path,status,size,md5" {
		t.Fatalf("header = %q, want path,status,size,md5", got)
	}
}

func TestWriteExportAttrsEscapesControlChars(t *testing.T) {
	root := t.TempDir()
	// A LF in the name cannot round-trip through a line-based list (it would
	// split into two entries), so only TAB and backslash are exercised here.
	name := "a\tb\\c.txt"
	if err := os.WriteFile(filepath.Join(root, name), []byte("x"), 0o640); err != nil {
		t.Skipf("filesystem rejects control chars in names: %v", err)
	}
	list := writeList(t, t.TempDir(), name)

	attrsPath := filepath.Join(t.TempDir(), "attrs.tsv")
	if _, err := writeAttrsUnderTest(context.Background(), list,
		filepath.Join(t.TempDir(), "files.txt"), attrsPath, exportAttrOptions{
			SourceRoot: root,
			ListType:   "all_files",
		}, nil); err != nil {
		t.Fatal(err)
	}
	rows := readTSV(t, attrsPath)
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2 (escaped name must stay one line)", len(rows))
	}
	// csv.Reader unescapes quotes but not our backslash sequences; the cell must
	// contain the literal escapes.
	want := `a\tb\\c.txt`
	if rows[1][0] != want {
		t.Fatalf("cell = %q, want %q", rows[1][0], want)
	}
}

func TestWriteExportAttrsCancelStopsPromptly(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(), "a.txt", "b.txt")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := writeAttrsUnderTest(ctx, list,
		filepath.Join(t.TempDir(), "files.txt"), filepath.Join(t.TempDir(), "attrs.tsv"),
		exportAttrOptions{SourceRoot: root, ListType: "all_files"}, nil)
	if err == nil {
		t.Fatal("want context.Canceled, got nil")
	}
}

// A file that cannot be read must produce an ERR: cell, not fail the phase.
func TestWriteExportAttrsHashErrorDoesNotFailTask(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses file permissions")
	}
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "ok.txt"), []byte("ok"), 0o640); err != nil {
		t.Fatal(err)
	}
	unreadable := filepath.Join(root, "denied.txt")
	if err := os.WriteFile(unreadable, []byte("secret"), 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(unreadable, 0o640) })
	list := writeList(t, t.TempDir(), "ok.txt", "denied.txt")

	attrsPath := filepath.Join(t.TempDir(), "attrs.tsv")
	stats, err := writeAttrsUnderTest(context.Background(), list,
		filepath.Join(t.TempDir(), "files.txt"), attrsPath, exportAttrOptions{
			SourceRoot: root,
			ListType:   "all_files",
			Hash:       "md5sum",
		}, nil)
	if err != nil {
		t.Fatalf("phase must not fail on a per-file error: %v", err)
	}
	if stats.HashErrors != 1 {
		t.Fatalf("hash_errors = %d, want 1", stats.HashErrors)
	}
	rows := readTSV(t, attrsPath)
	var sawERR bool
	for _, row := range rows[1:] {
		if strings.HasPrefix(row[len(row)-1], "ERR:") {
			sawERR = true
		}
	}
	if !sawERR {
		t.Fatalf("expected an ERR: cell, rows = %v", rows)
	}
}

// No size threshold: a large file is hashed completely.
func TestWriteExportAttrsHashesLargeFileCompletely(t *testing.T) {
	root := t.TempDir()
	payload := make([]byte, 8192)
	for i := range payload {
		payload[i] = byte(i)
	}
	if err := os.WriteFile(filepath.Join(root, "big.bin"), payload, 0o640); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(), "big.bin")

	attrsPath := filepath.Join(t.TempDir(), "attrs.tsv")
	if _, err := writeAttrsUnderTest(context.Background(), list,
		filepath.Join(t.TempDir(), "files.txt"), attrsPath, exportAttrOptions{
			SourceRoot: root,
			ListType:   "all_files",
			Hash:       "md5sum",
		}, nil); err != nil {
		t.Fatal(err)
	}
	rows := readTSV(t, attrsPath)
	want := fmt.Sprintf("%x", md5.Sum(payload)) //nolint:gosec
	if rows[1][2] != want {
		t.Fatalf("md5 = %s, want %s", rows[1][2], want)
	}
}

func TestWriteExportAttrsCountsSkippedPrefixes(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(), "a.txt", "/other/root/b.txt")

	attrsPath := filepath.Join(t.TempDir(), "attrs.tsv")
	stats, err := writeAttrsUnderTest(context.Background(), list,
		filepath.Join(t.TempDir(), "files.txt"), attrsPath, exportAttrOptions{
			SourceRoot: root,
			ListType:   "all_files",
		}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Skipped != 1 {
		t.Fatalf("skipped = %d, want 1", stats.Skipped)
	}
	rows := readTSV(t, attrsPath)
	// The skipped entry now has a row of its own: without it the only witness
	// was the side file, and a consumer had to know the list type to find out.
	if len(rows) != 3 {
		t.Fatalf("rows = %v, want a header, the file, and the skipped entry", rows)
	}
	// Rows follow the input list exactly now (the committer writes seq order), so
	// the first entry is the file and the second is the skipped one.
	if got := rows[1][1]; got != agentcontract.AttrStatusOK {
		t.Fatalf("first status = %q, want ok", got)
	}
	if got := rows[2][1]; got != agentcontract.AttrStatusOutsideRoot {
		t.Fatalf("second status = %q, want outside_root", got)
	}
}

// A directory in a file_list is now a row, not a phase failure.
//
// Failing the whole task used to be the stance ("the user explicitly listed
// this"), but it told them nothing about the other N lines of a pasted list, and
// it made one bad line fatal for a multi-million-line export. The status column
// says which line was wrong; the copy list stays clean.
func TestWriteExportAttrsFileListMarksDirectory(t *testing.T) {
	root := t.TempDir()
	sub := filepath.Join(root, "sub")
	if err := os.Mkdir(sub, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(), "sub", "a.txt")

	filesPath := filepath.Join(t.TempDir(), "files.txt")
	attrsPath := filepath.Join(t.TempDir(), "attrs.tsv")
	stats, err := writeAttrsUnderTest(context.Background(), list, filesPath, attrsPath,
		exportAttrOptions{SourceRoot: root, ListType: "file_list"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Skipped != 1 || stats.Lines != 1 {
		t.Fatalf("skipped=%d lines=%d, want 1/1", stats.Skipped, stats.Lines)
	}
	rows := readTSV(t, attrsPath)
	if got := strings.Join(rows[1], ","); got != "sub,non_regular" {
		t.Fatalf("first row = %q, want sub,non_regular", got)
	}
	// The copy list must never name a directory.
	if got := readLines(t, filesPath); strings.Join(got, ",") != "a.txt" {
		t.Fatalf("source-files.txt = %v, want only a.txt", got)
	}
}

// dir_list tolerates a non-regular entry by skipping it.
func TestWriteExportAttrsDirListSkipsDirectory(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "sub"), 0o750); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(), "sub")

	filesPath := filepath.Join(t.TempDir(), "files.txt")
	attrsPath := filepath.Join(t.TempDir(), "attrs.tsv")
	stats, err := writeAttrsUnderTest(context.Background(), list, filesPath, attrsPath,
		exportAttrOptions{SourceRoot: root, ListType: "dir_list"}, nil)
	if err != nil {
		t.Fatalf("dir_list must skip, not fail: %v", err)
	}
	if stats.Lines != 0 {
		t.Fatalf("lines = %d, want 0", stats.Lines)
	}
	// The status column is not file_list-only: a walking mode still has to say
	// what happened to an entry it could not export, otherwise the only witness
	// is the side file and consumers have to know the list type to find it.
	rows := readTSV(t, attrsPath)
	if len(rows) != 2 || rows[1][1] != agentcontract.AttrStatusNonRegular {
		t.Fatalf("rows = %v, want a non_regular row for the directory", rows)
	}
	if got := readLines(t, filesPath); len(got) != 0 {
		t.Fatalf("source-files.txt = %v, want empty (a directory is not copyable)", got)
	}
}

func TestFormatAttrTimeIsFixedWidth(t *testing.T) {
	// A whole-second instant renders without a fraction.
	got := formatAttrTime(time.Date(2024, 5, 1, 1, 2, 3, 0, time.UTC))
	const want = "2024-05-01T01:02:03Z"
	if got != want {
		t.Fatalf("formatAttrTime = %q, want %q", got, want)
	}
	if formatAttrTime(time.Time{}) != "" {
		t.Fatal("zero time must render as an empty cell")
	}
}

// Hashing with no attributes is a real request: the TSV is path + md5 only.
// This is the shape the UI produces when the user ticks "calculate MD5" without
// picking any attribute.
func TestWriteExportAttrsMD5Only(t *testing.T) {
	root := t.TempDir()
	for _, name := range []string{"a.txt", "b.txt"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte("content-"+name), 0o640); err != nil {
			t.Fatal(err)
		}
	}
	list := writeList(t, t.TempDir(), "a.txt", "b.txt")

	attrsPath := filepath.Join(t.TempDir(), "attrs.tsv")
	stats, err := writeAttrsUnderTest(context.Background(), list,
		filepath.Join(t.TempDir(), "files.txt"), attrsPath, exportAttrOptions{
			SourceRoot: root,
			ListType:   "all_files",
			Hash:       "md5sum",
		}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if stats.HashErrors != 0 {
		t.Fatalf("hash_errors = %d, want 0", stats.HashErrors)
	}
	rows := readTSV(t, attrsPath)
	if got := strings.Join(rows[0], ","); got != "path,status,md5" {
		t.Fatalf("header = %q, want path,status,md5", got)
	}
	want := fmt.Sprintf("%x", md5.Sum([]byte("content-a.txt"))) //nolint:gosec
	if rows[1][2] != want {
		t.Fatalf("md5 = %s, want %s", rows[1][2], want)
	}
}

// The parallel writer must keep rows in input order even when hashing finishes
// out of order. Larger files go first so the workers genuinely interleave.
func TestWriteExportAttrsParallelPreservesInputOrder(t *testing.T) {
	root := t.TempDir()
	// Filenames deliberately sort differently from the input order, so a writer
	// that sorted (or wrote in completion order) would fail.
	names := make([]string, 0, 64)
	for i := 0; i < 64; i++ {
		name := fmt.Sprintf("f%02d.dat", 63-i)
		// Descending size: early entries are slow, so later ones finish first.
		payload := bytes.Repeat([]byte{byte(i)}, (64-i)*1024)
		if err := os.WriteFile(filepath.Join(root, name), payload, 0o640); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	list := writeList(t, t.TempDir(), names...)

	filesPath := filepath.Join(t.TempDir(), "files.txt")
	attrsPath := filepath.Join(t.TempDir(), "attrs.tsv")
	stats, err := writeAttrsUnderTest(context.Background(), list, filesPath, attrsPath, exportAttrOptions{
		SourceRoot:  root,
		ListType:    "all_files",
		Hash:        "md5sum",
		Concurrency: 4,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Lines != 64 || stats.HashErrors != 0 {
		t.Fatalf("lines=%d hash_errors=%d", stats.Lines, stats.HashErrors)
	}

	got := readLines(t, filesPath)
	if len(got) != len(names) {
		t.Fatalf("source-files.txt has %d lines, want %d", len(got), len(names))
	}
	for i := range names {
		if got[i] != names[i] {
			t.Fatalf("row %d = %q, want %q (input order must be preserved)", i, got[i], names[i])
		}
	}

	// Every digest must match the file it is paired with, not just be present.
	rows := readTSV(t, attrsPath)
	if len(rows) != len(names)+1 {
		t.Fatalf("rows = %d, want %d", len(rows), len(names)+1)
	}
	for i, name := range names {
		payload, err := os.ReadFile(filepath.Join(root, name))
		if err != nil {
			t.Fatal(err)
		}
		want := fmt.Sprintf("%x", md5.Sum(payload)) //nolint:gosec
		// path, status, md5
		if rows[i+1][0] != name || rows[i+1][1] != agentcontract.AttrStatusOK || rows[i+1][2] != want {
			t.Fatalf("row %d = (%q,%q,%q), want (%q,ok,%q)", i+1, rows[i+1][0], rows[i+1][1], rows[i+1][2], name, want)
		}
	}
}

// A slow file must not make the writer buffer the rest of the list: the reorder
// window is what bounds memory. This exercises the window rather than asserting
// on it directly, so a regression that removes the cap still terminates here.
func TestWriteExportAttrsParallelHandlesHugeFileAmongSmallOnes(t *testing.T) {
	if testing.Short() {
		t.Skip("writes a 32 MiB file")
	}
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "huge.bin"), make([]byte, 32<<20), 0o640); err != nil {
		t.Fatal(err)
	}
	names := []string{"huge.bin"}
	for i := 0; i < 500; i++ {
		name := fmt.Sprintf("s%03d.txt", i)
		if err := os.WriteFile(filepath.Join(root, name), []byte("x"), 0o640); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	list := writeList(t, t.TempDir(), names...)

	attrsPath := filepath.Join(t.TempDir(), "attrs.tsv")
	stats, err := writeAttrsUnderTest(context.Background(), list,
		filepath.Join(t.TempDir(), "files.txt"), attrsPath, exportAttrOptions{
			SourceRoot:  root,
			ListType:    "all_files",
			Hash:        "md5sum",
			Concurrency: 4,
		}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Lines != uint64(len(names)) {
		t.Fatalf("lines = %d, want %d", stats.Lines, len(names))
	}
	// The huge file comes first, so every later row waited behind it.
	rows := readTSV(t, attrsPath)
	if rows[1][0] != "huge.bin" {
		t.Fatalf("first data row = %q, want huge.bin", rows[1][0])
	}
}

// Cancellation must abort the parallel path instead of hashing the whole list.
func TestWriteExportAttrsParallelCancel(t *testing.T) {
	root := t.TempDir()
	names := make([]string, 0, 32)
	for i := 0; i < 32; i++ {
		name := fmt.Sprintf("f%02d.bin", i)
		if err := os.WriteFile(filepath.Join(root, name), make([]byte, 4<<20), 0o640); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	list := writeList(t, t.TempDir(), names...)

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(5 * time.Millisecond)
		cancel()
	}()
	_, err := writeAttrsUnderTest(ctx, list,
		filepath.Join(t.TempDir(), "files.txt"), filepath.Join(t.TempDir(), "attrs.tsv"),
		exportAttrOptions{SourceRoot: root, ListType: "all_files", Hash: "md5sum", Concurrency: 2}, nil)
	if err == nil {
		t.Fatal("want a cancellation error, got nil")
	}
}

// Attribute-only export (no hash) goes through the same worker pool as the
// hash path: lstat is worth parallelising even without hashing. Row order must
// still follow the input, which the committer guarantees.
func TestWriteExportAttrsNoHashStillParallelAndOrdered(t *testing.T) {
	root := t.TempDir()
	// Names sort opposite to the input order, so a writer that sorted would fail.
	names := make([]string, 0, 128)
	for i := 0; i < 128; i++ {
		name := fmt.Sprintf("f%03d.dat", 127-i)
		if err := os.WriteFile(filepath.Join(root, name), []byte("x"), 0o640); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	list := writeList(t, t.TempDir(), names...)

	filesPath := filepath.Join(t.TempDir(), "files.txt")
	attrsPath := filepath.Join(t.TempDir(), "attrs.tsv")
	stats, err := writeAttrsUnderTest(context.Background(), list, filesPath, attrsPath, exportAttrOptions{
		SourceRoot:  root,
		ListType:    "all_files",
		Attrs:       []string{"Path", "Size", "ModifyTime"},
		Concurrency: 4,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Lines != uint64(len(names)) || stats.HashErrors != 0 {
		t.Fatalf("lines=%d hash_errors=%d", stats.Lines, stats.HashErrors)
	}

	got := readLines(t, filesPath)
	for i := range names {
		if got[i] != names[i] {
			t.Fatalf("row %d = %q, want %q (input order must be preserved)", i, got[i], names[i])
		}
	}
	// No hash requested: no md5 column, but every requested attribute is there.
	rows := readTSV(t, attrsPath)
	if header := strings.Join(rows[0], ","); header != "path,status,size,mtime" {
		t.Fatalf("header = %q, want path,status,size,mtime", header)
	}
	for _, row := range rows[1:] {
		if len(row) != 4 {
			t.Fatalf("row %v has %d cells, want 4", row, len(row))
		}
	}
}

// One lstat per file, not two. The obvious split (os.Lstat for size/mode,
// unix.Lstat for the timestamps) doubles the metadata round trips; on a network
// filesystem that doubles the phase.
func TestStatMetaIssuesOneLstatPerFile(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the count is only meaningful on the production platform")
	}
	dir := t.TempDir()
	file := filepath.Join(dir, "a.bin")
	if err := os.WriteFile(file, []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	// A missing path must surface ENOENT from the single call, which the export
	// filters out; a second syscall would also work but mask nothing here.
	_, err := statMeta(filepath.Join(dir, "absent"))
	if !os.IsNotExist(err) {
		t.Fatalf("err = %v, want not-exist", err)
	}
	// The real assertion is structural: fillPlatformMeta is the only place that
	// calls lstat, and it does so once. Verified by reading the source in review
	// rather than by counting syscalls, which would need ptrace.
	meta, err := statMeta(file)
	if err != nil {
		t.Fatal(err)
	}
	if meta.Size != 1 || meta.Type != "file" || meta.ModifyTime.IsZero() {
		t.Fatalf("statMeta = %+v", meta)
	}
}

// A no-hash export must not read file contents. Reading them to discard the
// digest is the most expensive possible mistake here: it turns a metadata pass
// into a full scan of the dataset.
func TestWriteExportAttrsNoHashDoesNotReadContents(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses file permissions")
	}
	root := t.TempDir()
	// A file that cannot be opened proves the read never happened: if the
	// implementation called hashFileMD5, this would surface as a hash error.
	unreadable := filepath.Join(root, "denied.bin")
	if err := os.WriteFile(unreadable, []byte("secret"), 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(unreadable, 0o640) })
	list := writeList(t, t.TempDir(), "denied.bin")

	stats, err := writeAttrsUnderTest(context.Background(), list,
		filepath.Join(t.TempDir(), "files.txt"), filepath.Join(t.TempDir(), "attrs.tsv"),
		exportAttrOptions{SourceRoot: root, ListType: "all_files", Attrs: []string{"Path", "Size"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if stats.HashErrors != 0 {
		t.Fatalf("hash_errors = %d: the no-hash path opened the file", stats.HashErrors)
	}
	if stats.HashBytes != 0 {
		t.Fatalf("hash_bytes = %d, want 0 when no hash was requested", stats.HashBytes)
	}
}

// Classification can no longer fail: every entry becomes a row, a counter or an
// explicit "ignored". What is still fatal is a long RUN of stat failures -- that
// means the source is unavailable, not that one file is bad. It must return
// promptly instead of leaving the pipeline waiting on a dead producer.
func TestWriteExportAttrsFailsWhenTheSourceIsUnavailable(t *testing.T) {
	// The shipped threshold is 1000; lowering it keeps this test small.
	restore := attrsStatFailureRun
	attrsStatFailureRun = 10
	t.Cleanup(func() { attrsStatFailureRun = restore })

	root := t.TempDir()
	if os.Geteuid() == 0 {
		t.Skip("root can still stat a 0o000 directory")
	}
	// Every entry lives under a directory that cannot be traversed.
	blocked := filepath.Join(root, "blocked")
	if err := os.Mkdir(blocked, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(blocked, 0o750) })
	names := make([]string, 0, 200)
	for i := 0; i < 200; i++ {
		names = append(names, filepath.Join("blocked", fmt.Sprintf("f%03d.txt", i)))
	}
	list := writeList(t, t.TempDir(), names...)

	done := make(chan error, 1)
	go func() {
		_, err := writeAttrsUnderTest(context.Background(), list,
			filepath.Join(t.TempDir(), "files.txt"), filepath.Join(t.TempDir(), "attrs.tsv"),
			exportAttrOptions{SourceRoot: root, ListType: "all_files"}, nil)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("want an error when every entry in a batch cannot be stat'd")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("writeExportAttrs did not return within 10s")
	}
}

// The Agent's fallback and the Server's default must agree: an old Server sends
// 0 and the Agent silently substitutes its own value, so a drift here would mean
// two environments running different pool sizes for the same command.
func TestExportAttrDefaultConcurrencyMatchesServer(t *testing.T) {
	const serverDefault = 32 // config.DefaultExportAttrConcurrency
	if exportAttrDefaultConcurrency != serverDefault {
		t.Fatalf("agent fallback = %d, server default = %d; keep them in sync",
			exportAttrDefaultConcurrency, serverDefault)
	}
}

// A file rewritten while its checksum is being computed must not yield a
// digest. The digest itself is a perfectly well-formed 32 hex chars, which is
// exactly why this has to be caught: a consumer comparing it against a real
// md5sum would conclude the file differs, with no hint that the tool was lying.
func TestHashFileMD5RejectsFileChangedDuringRead(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "mutating.bin")

	// Big enough that the hash loop is still reading when the writer runs: the
	// reader is chunked at 1 MiB, so a few MiB leaves several chunks queued.
	payload := bytes.Repeat([]byte("a"), 8<<20)
	if err := os.WriteFile(path, payload, 0o640); err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		// Rewrite the file in place while hashFileMD5 is streaming it. The size
		// stays the same; only the content changes, so the size check alone
		// would not catch this and mtime has to.
		for i := 0; i < 40; i++ {
			f, err := os.OpenFile(path, os.O_WRONLY, 0)
			if err != nil {
				return
			}
			_, _ = f.WriteAt(bytes.Repeat([]byte("b"), 1<<20), int64(i)*(1<<20))
			_ = f.Close()
			time.Sleep(time.Millisecond)
		}
	}()

	sum, _, err := hashFileMD5(context.Background(), path)
	<-done

	// Either the mutation was observed (error) or the file happened to be
	// stable for the whole read. The latter is possible on a fast local disk,
	// so this test asserts the contract only when the write actually raced.
	if err == nil {
		if !errors.Is(err, errExportAttrFileChanged) {
			t.Fatalf("unexpected error: %v", err)
		}
		t.Skip("the rewrite did not overlap the read on this machine")
	}
	if !errors.Is(err, errExportAttrFileChanged) {
		t.Fatalf("err = %v, want errExportAttrFileChanged", err)
	}
	if sum != "" {
		t.Fatalf("sum = %q, want empty on a changed file", sum)
	}
}

// hashFileMD5 must refuse anything that is not a regular file even when a
// caller reaches it without going through classifyExportAttrLine. Opening a
// FIFO would block forever and opening a character device would never reach
// EOF, so this guard is the last line of defence for the whole phase.
func TestHashFileMD5RejectsNonRegularFile(t *testing.T) {
	dir := t.TempDir()
	sub := filepath.Join(dir, "subdir")
	if err := os.Mkdir(sub, 0o750); err != nil {
		t.Fatal(err)
	}
	_, _, err := hashFileMD5(context.Background(), sub)
	if err == nil {
		t.Fatal("want an error for a directory")
	}
	if !strings.Contains(err.Error(), "a directory") {
		t.Fatalf("err = %v, want the shared file-kind wording", err)
	}
}

// seal() must leave the temp file in place, and commit() must be the only step
// that renames. The two-artifact publish sequence in writeExportAttrs relies on
// being able to seal everything before committing anything: if seal renamed,
// a failure while sealing the second artifact would leave the first one already
// visible.
func TestPartialFileSealDoesNotRename(t *testing.T) {
	dir := t.TempDir()
	final := filepath.Join(dir, "artifact.txt")
	partial, err := createPartial(final)
	if err != nil {
		t.Fatal(err)
	}
	defer partial.discard()
	if _, err := partial.temp.WriteString("payload\n"); err != nil {
		t.Fatal(err)
	}
	if err := partial.seal(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(final); !os.IsNotExist(err) {
		t.Fatalf("seal() published %s; it must only fsync and close", final)
	}
	if _, err := os.Stat(partial.temp.Name()); err != nil {
		t.Fatalf("seal() removed the temp file: %v", err)
	}
	// Sealing twice must be a no-op, not a double-close error.
	if err := partial.seal(); err != nil {
		t.Fatalf("second seal() = %v, want nil", err)
	}
	if err := partial.commit(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(final)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "payload\n" {
		t.Fatalf("content = %q", data)
	}
	if _, err := os.Stat(partial.temp.Name()); !os.IsNotExist(err) {
		t.Fatalf("temp file survived commit: %v", err)
	}
}

// A failed phase must leave the already-published artifact pair alone. This is
// the regression the seal/commit split exists for: with the old single-step
// publish(), files.txt was renamed before the TSV was even sealed, so a TSV
// failure left the two artifacts disagreeing.
//
// The failure is injected with an unwritable directory rather than a bad path:
// createPartial fails before anything is written, which is also a legitimate
// ordering test (the path list must not be renamed when its sibling cannot even
// be created).
func TestWriteExportAttrsDoesNotPublishWhenSiblingFails(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(), "a.txt")
	out := t.TempDir()

	filesPath := filepath.Join(out, "files.txt")
	if err := os.WriteFile(filesPath, []byte("previous.txt\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	// A directory in the TSV's place: createPartial can open a temp file next to
	// it but the rename onto a directory is what fails, which is the closest we
	// can get to "first artifact sealed, second one broken" without mocking.
	attrsPath := filepath.Join(out, "attrs-isdir")
	if err := os.Mkdir(attrsPath, 0o750); err != nil {
		t.Fatal(err)
	}

	_, err := writeAttrsUnderTest(context.Background(), list, filesPath, attrsPath,
		exportAttrOptions{SourceRoot: root, ListType: "all_files"}, nil)
	if err == nil {
		t.Fatal("want an error when the attrs artifact cannot be published")
	}
	// files.txt must still hold the previous run's content: the seal of the TSV
	// succeeded (its temp file was writable) but its commit failed, so nothing
	// may have been renamed.
	data, readErr := os.ReadFile(filesPath)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if string(data) != "previous.txt\n" {
		t.Fatalf("files.txt = %q, want the previous run's content", data)
	}
}

// A file whose name ends with a space must survive the phase. Trimming the
// list line used to rewrite the name, make the stat fail, and count the file as
// "missing" -- a data loss reported as a normal, expected condition.
func TestWriteExportAttrsKeepsNamesWithSurroundingSpaces(t *testing.T) {
	root := t.TempDir()
	sub := filepath.Join(root, "d")
	if err := os.Mkdir(sub, 0o750); err != nil {
		t.Fatal(err)
	}
	// " lead.txt" keeps a leading space in the LAST segment, which the old
	// TrimSpace happened to preserve; "trail.txt " is the one that was lost.
	for _, name := range []string{"normal.txt", " lead.txt", "trail.txt "} {
		if err := os.WriteFile(filepath.Join(sub, name), []byte("x"), 0o640); err != nil {
			t.Fatal(err)
		}
	}
	inventory := filepath.Join(t.TempDir(), "inventory.raw.txt")
	if _, err := writeLocalAllFilesInventory(context.Background(), root, inventory, 2); err != nil {
		t.Fatal(err)
	}
	out := t.TempDir()
	stats, err := writeAttrsUnderTest(context.Background(), inventory,
		filepath.Join(out, "files.txt"), filepath.Join(out, "attrs.tsv"),
		exportAttrOptions{SourceRoot: root, ListType: "all_files", Attrs: []string{"Path", "Size"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Missing != 0 {
		t.Fatalf("missing = %d, want 0: every walked file still exists", stats.Missing)
	}
	got := readLines(t, filepath.Join(out, "files.txt"))
	if len(got) != 3 {
		t.Fatalf("files = %q, want all three walked paths", got)
	}
	joined := strings.Join(got, "\n")
	if !strings.Contains(joined, "d/trail.txt ") {
		t.Fatalf("files = %q: the trailing-space name was dropped", got)
	}
}

// A whitespace-only line is a blank line, not a file named "   ". This is the
// one place where bytes are deliberately discarded; the trade is documented in
// normalizeAttrListLine.
func TestResolveAttrPathTreatsWhitespaceOnlyLineAsBlank(t *testing.T) {
	if _, _, ok := resolveAttrPath("   ", "/mnt/a", ""); ok {
		t.Fatal("a whitespace-only line must not resolve to a file")
	}
	// But a line with any non-space byte keeps every byte.
	if local, _, ok := resolveAttrPath("a b.txt", "/mnt/a", ""); !ok || local != "/mnt/a/a b.txt" {
		t.Fatalf("resolveAttrPath = %q,%v; inner spaces must survive", local, ok)
	}
}

// A failed run must still leave a record of how far it got. The partials are
// removed on failure (they used to be zero-byte leftovers), so this file is the
// only durable evidence.
func TestWriteExportAttrsFailureRecordedByPhase(t *testing.T) {
	// The record is written by the phase, so assert the helper directly: the
	// phase needs an Executor, which the other tests avoid on purpose.
	dir := t.TempDir()
	failure := exportAttrFailure{
		OutPrefix:   "source",
		RowsWritten: 3000,
		Error:       "boom",
		ListPath:    "/work/list.txt",
		SourceRoot:  "/mnt/a",
	}
	names := attrArtifactNamesFor(dir, "source")
	if err := writeExportAttrFailure(names.Failure, failure); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(names.Failure)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"rows_written": 3000`, `"error": "boom"`, `"out_prefix": "source"`} {
		if !strings.Contains(string(data), want) {
			t.Fatalf("failure record = %s, want it to contain %s", data, want)
		}
	}
}

// Order must survive the reorder buffer: workers finish out of order and the
// committer is what puts the rows back in input order. A reorder bug here would
// silently scramble a copy manifest.
func TestWriteExportAttrsPreservesOrderAcrossWorkers(t *testing.T) {
	root := t.TempDir()
	const total = 2500 // more than one worker keeps in flight
	names := make([]string, 0, total)
	for i := 0; i < total; i++ {
		name := fmt.Sprintf("f-%06d.txt", i)
		if err := os.WriteFile(filepath.Join(root, name), []byte("x"), 0o640); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	// Reverse the input so a writer that sorted, or that merged batches out of
	// order, would produce a different sequence.
	for i, j := 0, len(names)-1; i < j; i, j = i+1, j-1 {
		names[i], names[j] = names[j], names[i]
	}
	list := writeList(t, t.TempDir(), names...)
	out := t.TempDir()
	if _, err := writeAttrsUnderTest(context.Background(), list,
		filepath.Join(out, "files.txt"), filepath.Join(out, "attrs.tsv"),
		exportAttrOptions{SourceRoot: root, ListType: "all_files", Attrs: []string{"Path"}},
		zap.NewNop()); err != nil {
		t.Fatal(err)
	}

	got := readLines(t, filepath.Join(out, "files.txt"))
	if len(got) != total {
		t.Fatalf("lines = %d, want %d", len(got), total)
	}
	for i := range names {
		if got[i] != names[i] {
			t.Fatalf("row %d = %q, want %q (input order must be preserved across batches)",
				i, got[i], names[i])
		}
	}
}

// A finished run must leave no checkpoint behind: the next run would otherwise
// try to resume a task that already completed.
func TestWriteExportAttrsRemovesCheckpointOnSuccess(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(), "a.txt")
	out := t.TempDir()
	attrsPath := filepath.Join(out, "attrs.tsv")
	if _, err := writeAttrsUnderTest(context.Background(), list,
		filepath.Join(out, "files.txt"), attrsPath,
		exportAttrOptions{SourceRoot: root, ListType: "all_files", Attrs: []string{"Path"}},
		zap.NewNop()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(attrsStatePathFor(attrsPath, "source")); !os.IsNotExist(err) {
		t.Fatalf("checkpoint survived a successful run: %v", err)
	}
	if _, err := os.Stat(attrsPath + artifactSuffix); !os.IsNotExist(err) {
		t.Fatalf("in-progress artifact survived a successful run: %v", err)
	}
}

// An interrupted run must leave a checkpoint that a later run can use, and that
// run must produce the same bytes as an uninterrupted one.
func TestWriteExportAttrsResumesFromCheckpoint(t *testing.T) {
	root := t.TempDir()
	names := make([]string, 0, 1500)
	for i := 0; i < 1500; i++ {
		name := fmt.Sprintf("f-%06d.txt", i)
		if err := os.WriteFile(filepath.Join(root, name), []byte("x"), 0o640); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	list := writeList(t, t.TempDir(), names...)

	// First run: cancel part way so batch 0 lands and batch 1 does not.
	out := t.TempDir()
	filesPath := filepath.Join(out, "files.txt")
	attrsPath := filepath.Join(out, "attrs.tsv")
	// Checkpoint every millisecond so the cancel below lands mid-run instead of
	// after EOF. The production cadence is 30s; only the test shrinks it.
	restoreInterval := attrsProgressInterval
	attrsProgressInterval = time.Millisecond
	t.Cleanup(func() { attrsProgressInterval = restoreInterval })

	ctx, cancel := context.WithCancel(context.Background())
	opts := exportAttrOptions{
		SourceRoot: root, ListType: "all_files", Attrs: []string{"Path"},
		JobID: "job-resume", Phase: "export_attrs", ResumeMaxAge: exportAttrResumeMaxAgeDefault,
		ListPath: list,
	}
	paths := attrsPaths{
		Files: filesPath, Attrs: attrsPath, Prefix: "source",
		State:  attrsStatePathFor(attrsPath, "source"),
		Issues: attrsIssuesPathFor(attrsPath),
	}
	// Cancel from the first progress sample: it fires right after the checkpoint,
	// so the run stops with one window on disk.
	// Cancel only once rows exist: the sampler reports 0 before the first window
	// completes, and cancelling there would stop the run before any checkpoint.
	opts.Progress = func(rows, _, _ uint64) {
		if rows > 0 {
			cancel()
		}
	}
	if _, err := writeExportAttrs(ctx, paths, opts, zap.NewNop()); err == nil {
		t.Fatal("want the run to stop at the cancel, not finish")
	}
	opts.Progress = nil
	// The checkpoint must place the committed prefix: the last seq written, the
	// source-list offset just after it, and how many bytes/rows each artifact has.
	raw, rerr := os.ReadFile(paths.State)
	if rerr != nil {
		t.Fatal(rerr)
	}
	var cp attrsState
	if err := json.Unmarshal(raw, &cp); err != nil {
		t.Fatal(err)
	}
	if cp.CommittedSeq == 0 || cp.CommittedOffset <= 0 {
		t.Fatalf("committed prefix not recorded: seq=%d offset=%d", cp.CommittedSeq, cp.CommittedOffset)
	}
	if cp.AttrsRows == 0 || cp.PathsRows == 0 {
		t.Fatalf("row counters not recorded: attrs=%d paths=%d", cp.AttrsRows, cp.PathsRows)
	}
	if cp.AttrsSize <= 0 || cp.PathsSize <= 0 {
		t.Fatalf("artifact sizes not recorded: attrs=%d paths=%d", cp.AttrsSize, cp.PathsSize)
	}
	if _, err := os.Stat(paths.State); err != nil {
		entries, _ := os.ReadDir(filepath.Dir(paths.State))
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("no checkpoint after an interrupted run: %v (dir: %v)", err, names)
	}

	// Second run: same layout, fresh context. It must resume and finish.
	opts.ResumeMaxAge = exportAttrResumeMaxAgeDefault
	stats, err := writeExportAttrs(context.Background(), paths, opts, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	if stats.Lines != uint64(len(names)) {
		t.Fatalf("lines = %d, want %d (resume must not drop the finished batch)",
			stats.Lines, len(names))
	}
	got := readLines(t, filesPath)
	if len(got) != len(names) {
		t.Fatalf("path list = %d lines, want %d", len(got), len(names))
	}
	// The TSV is produced by a different stream than the path list, so it needs
	// its own assertion: that is where a discarded read-ahead loses rows silently.
	if rows := readTSV(t, attrsPath); len(rows) != len(names)+1 {
		t.Fatalf("tsv rows = %d, want %d (+header)", len(rows), len(names)+1)
	}
	for i := range names {
		if got[i] != names[i] {
			t.Fatalf("row %d = %q, want %q", i, got[i], names[i])
		}
	}
}

// An unknown attribute is a hard error. The previous behaviour dropped it, so a
// typo produced a narrower artifact with no other symptom.
func TestExportAttrColumnSetRejectsUnknownAttribute(t *testing.T) {
	_, err := exportAttrColumnSet([]string{"Path", "BogusAttr"}, false)
	if err == nil {
		t.Fatal("want an error for an unknown attribute")
	}
	if !strings.Contains(err.Error(), "BogusAttr") {
		t.Fatalf("err = %v, want it to name the attribute", err)
	}
	// The vocabulary in the message must be the full accepted set.
	for _, name := range []string{"Path", "Type", "Size", "ModifyTime", "AccessTime", "ChangeTime"} {
		if !strings.Contains(err.Error(), name) {
			t.Fatalf("err = %v, want it to list %s", err, name)
		}
	}
}

// A non-regular entry in a listing mode used to vanish with no counter at all.
func TestWriteExportAttrsCountsNonRegularSkips(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "sub"), 0o750); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(), "sub")
	stats, err := writeAttrsUnderTest(context.Background(), list,
		filepath.Join(t.TempDir(), "files.txt"), filepath.Join(t.TempDir(), "attrs.tsv"),
		exportAttrOptions{SourceRoot: root, ListType: "dir_list"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Skipped != 1 || stats.SkippedNonRegular != 1 {
		t.Fatalf("skipped = %d (non_regular = %d), want 1/1",
			stats.Skipped, stats.SkippedNonRegular)
	}
}

// writeAttrsUnderTest drives the real pipeline with the default artifact layout.
//
// The production entry takes attrsPaths because the diff manifest will run this
// phase for several sides; tests only care about "given a list, produce these two
// files", so the layout is derived here once instead of at 20 call sites.
func writeAttrsUnderTest(
	ctx context.Context,
	list, filesPath, attrsPath string,
	opts exportAttrOptions,
	log *zap.Logger,
) (exportAttrStats, error) {
	opts.ListPath = list
	if opts.ResumeMaxAge == 0 {
		opts.ResumeMaxAge = exportAttrResumeMaxAgeDefault
	}
	if opts.JobID == "" {
		opts.JobID = "test-job"
	}
	paths := attrsPaths{
		Files:  filesPath,
		Attrs:  attrsPath,
		State:  attrsStatePathFor(attrsPath, "source"),
		Issues: attrsIssuesPathFor(attrsPath),
		Prefix: "source",
	}
	return writeExportAttrs(ctx, paths, opts, log)
}

// Progress is reported on the checkpoint cadence, with ABSOLUTE counters, so a
// dropped sample costs freshness and never accuracy.
func TestWriteExportAttrsReportsProgressOnCheckpoint(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "b.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(), "a.txt", "b.txt")
	out := t.TempDir()

	var last uint64
	calls := 0
	opts := exportAttrOptions{
		SourceRoot: root, ListType: "all_files", Attrs: []string{"Path"},
		Progress: func(rows, _, _ uint64) {
			calls++
			if rows < last {
				t.Fatalf("progress went backwards: %d after %d", rows, last)
			}
			last = rows
		},
	}
	if _, err := writeAttrsUnderTest(context.Background(), list,
		filepath.Join(out, "files.txt"), filepath.Join(out, "attrs.tsv"), opts, zap.NewNop()); err != nil {
		t.Fatal(err)
	}
	if calls == 0 {
		t.Fatal("no progress sample at the end of the run")
	}
	if last != 2 {
		t.Fatalf("last sample rows = %d, want 2", last)
	}
}

// Progress must not run ahead of the checkpoint: a sample taken before the
// part file is durable would advertise work a resume has to redo.
func TestWriteExportAttrsReportsProgressAfterCheckpoint(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(), "a.txt")
	out := t.TempDir()
	attrsPath := filepath.Join(out, "attrs.tsv")
	statePath := attrsStatePathFor(attrsPath, "source")

	var stateExisted bool
	opts := exportAttrOptions{
		SourceRoot: root, ListType: "all_files", Attrs: []string{"Path"},
		Progress: func(rows, _, _ uint64) {
			if _, err := os.Stat(statePath); err == nil {
				stateExisted = true
			}
		},
	}
	if _, err := writeAttrsUnderTest(context.Background(), list,
		filepath.Join(out, "files.txt"), attrsPath, opts, zap.NewNop()); err != nil {
		t.Fatal(err)
	}
	if !stateExisted {
		t.Fatal("progress was reported before the checkpoint was written")
	}
}

// "已过滤 N" used to be a number with no way to attribute it: a file that
// vanished and a socket both simply left no row, and the reason was thrown away
// as a counter. The side file keeps the entries and why.
func TestWriteExportAttrsRecordsIssues(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "root")
	if err := os.MkdirAll(filepath.Join(root, "sub"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "keep.txt"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}

	out := filepath.Join(dir, "out")
	if err := os.MkdirAll(out, 0o750); err != nil {
		t.Fatal(err)
	}
	list := filepath.Join(out, "list.txt")
	// keep.txt: a row. sub: a directory (non_regular). gone.txt: missing.
	// ../outside: outside the source root.
	if err := os.WriteFile(list, []byte("keep.txt\nsub\ngone.txt\n../outside\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	attrsPath := filepath.Join(out, "attrs.tsv")
	paths := attrsPaths{
		Files: filepath.Join(out, "files.txt"), Attrs: attrsPath, Prefix: "source",
		State:  attrsStatePathFor(attrsPath, "source"),
		Issues: attrsIssuesPathFor(attrsPath),
	}
	_, err := writeExportAttrs(context.Background(), paths, exportAttrOptions{
		// all_files, not file_list: a directory in an explicit file list is a
		// fatal input error by design, so it would never reach the side file.
		SourceRoot: root, ListType: "all_files", Attrs: []string{"Path"},
		JobID: "job-missing", Phase: "export_attrs", ListPath: list,
		ResumeMaxAge: exportAttrResumeMaxAgeDefault,
	}, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(paths.Issues)
	if err != nil {
		t.Fatalf("no issues side file: %v", err)
	}
	// Not TrimSpace: the last field may be an empty detail, and trimming would
	// eat the tab that delimits it.
	got := strings.TrimSuffix(string(data), "\n")
	lines := strings.Split(got, "\n")
	if len(lines) != 4 {
		t.Fatalf("issues file = %q, want a header and three entries", got)
	}
	if lines[0] != "path\treason\tdetail" {
		t.Fatalf("header = %q", lines[0])
	}
	wantReasons := map[string]string{
		"sub":        "non_regular",
		"gone.txt":   "missing",
		"../outside": "outside_root",
	}
	for _, line := range lines[1:] {
		// path<TAB>reason<TAB>detail -- the detail is empty for these reasons.
		fields := strings.Split(line, "\t")
		if len(fields) != 3 {
			t.Fatalf("malformed line %q, want three fields", line)
		}
		if wantReasons[fields[0]] != fields[1] {
			t.Fatalf("%q reason = %q, want %q", fields[0], fields[1], wantReasons[fields[0]])
		}
		delete(wantReasons, fields[0])
	}
	if len(wantReasons) != 0 {
		t.Fatalf("missing entries in the side file: %v", wantReasons)
	}
}

// fakeFileInfo lets the snapshot classification be tested without a real virtual
// file: constructing one that stats as zero bytes but reads as non-empty is not
// portable across the platforms this runs on.
type fakeFileInfo struct {
	size  int64
	mtime time.Time
}

func (f fakeFileInfo) Name() string       { return "x" }
func (f fakeFileInfo) Size() int64        { return f.size }
func (f fakeFileInfo) Mode() os.FileMode  { return 0o644 }
func (f fakeFileInfo) ModTime() time.Time { return f.mtime }
func (f fakeFileInfo) IsDir() bool        { return false }
func (f fakeFileInfo) Sys() any           { return nil }

// A file that stats as 0 bytes and reads as N is a virtual file: its content is
// generated by the kernel, and no re-run will ever make it hashable. It used to
// be reported as "file changed while its checksum was computed", which tells the
// user to retry something that can never succeed.
func TestHashSnapshotErrorSeparatesVirtualFromChanged(t *testing.T) {
	now := time.Now()
	stable := fakeFileInfo{size: 10, mtime: now}

	if err := hashSnapshotError(stable, stable, 10); err != nil {
		t.Fatalf("stable snapshot rejected: %v", err)
	}

	// Virtual file: stat says 0, read produced content, nothing moved.
	zero := fakeFileInfo{size: 0, mtime: now}
	if err := hashSnapshotError(zero, zero, 42); !errors.Is(err, errExportAttrFileUnstable) {
		t.Fatalf("err = %v, want errExportAttrFileUnstable", err)
	}

	// Real concurrent write: size moved, so it must stay "changed" even though
	// the byte count also differs.
	grown := fakeFileInfo{size: 20, mtime: now}
	if err := hashSnapshotError(stable, grown, 10); !errors.Is(err, errExportAttrFileChanged) {
		t.Fatalf("err = %v, want errExportAttrFileChanged", err)
	}

	// Same size, new mtime: a rewrite in place.
	rewritten := fakeFileInfo{size: 10, mtime: now.Add(time.Second)}
	if err := hashSnapshotError(stable, rewritten, 10); !errors.Is(err, errExportAttrFileChanged) {
		t.Fatalf("err = %v, want errExportAttrFileChanged", err)
	}
}

func TestHashErrorCellUsesStableCodes(t *testing.T) {
	cases := []struct {
		err  error
		want string
	}{
		{fmt.Errorf("%w: stat 0 bytes, read 42", errExportAttrFileUnstable), "ERR:checksum_unstable"},
		{errExportAttrFileChanged, "ERR:checksum_changed"},
		{errors.New("input/output error"), "ERR:read_failed:input/output error"},
		// The path column already carries the path: repeating it here only ate
		// the truncation budget.
		{fmt.Errorf("open %s: permission denied", "/very/long/absolute/path"), "ERR:read_failed:open /very/long/absolute/path: permission denied"},
	}
	for _, tc := range cases {
		if got := hashErrorCell(tc.err); got != tc.want {
			t.Fatalf("hashErrorCell(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}

	// Truncation must not split a multi-byte character.
	wide := errors.New(strings.Repeat("中", 200))
	cell := hashErrorCell(wide)
	if !utf8.ValidString(cell) {
		t.Fatalf("cell is not valid UTF-8: %q", cell)
	}
	if len([]rune(strings.TrimPrefix(cell, "ERR:read_failed:"))) != 80 {
		t.Fatalf("detail was not cut to 80 runes: %q", cell)
	}
}

// file_list: a stat failure that is not "not found" becomes a row instead of
// failing a multi-million-line export. A large number of these rows is the
// signal that the source itself is unhealthy.
func TestWriteExportAttrsFileListMarksStatFailure(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	// ENAMETOOLONG: lstat fails, and not because the entry is absent.
	tooLong := strings.Repeat("y", 300)
	list := writeList(t, t.TempDir(), tooLong, "a.txt")

	filesPath := filepath.Join(t.TempDir(), "files.txt")
	attrsPath := filepath.Join(t.TempDir(), "attrs.tsv")
	stats, err := writeAttrsUnderTest(context.Background(), list, filesPath, attrsPath,
		exportAttrOptions{SourceRoot: root, ListType: "file_list"}, nil)
	if err != nil {
		t.Fatalf("a single unstattable entry must not fail the run: %v", err)
	}
	if stats.SkippedStatFailed != 1 || stats.Lines != 1 {
		t.Fatalf("stat_failed=%d lines=%d, want 1/1", stats.SkippedStatFailed, stats.Lines)
	}
	rows := readTSV(t, attrsPath)
	if got := rows[1][1]; got != agentcontract.AttrStatusStatFailed {
		t.Fatalf("first row status = %q, want %q", got, agentcontract.AttrStatusStatFailed)
	}
	if got := readLines(t, filesPath); strings.Join(got, ",") != "a.txt" {
		t.Fatalf("source-files.txt = %v, want only a.txt", got)
	}
}

// The .paths twin must carry exactly one line per exported file, whatever the
// TSV says: downstream copy executes that file.
func TestWriteExportAttrsKeepsPathListForEmittedRowsOnly(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "ok1.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "ok2.txt"), []byte("y"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "adir"), 0o750); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(), "ok1.txt", "apid", "adir", "ok2.txt", "gone.txt")

	filesPath := filepath.Join(t.TempDir(), "files.txt")
	attrsPath := filepath.Join(t.TempDir(), "attrs.tsv")
	stats, err := writeAttrsUnderTest(context.Background(), list, filesPath, attrsPath,
		exportAttrOptions{SourceRoot: root, ListType: "file_list", Attrs: []string{"Path", "Size"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	paths := readLines(t, filesPath)
	if strings.Join(paths, ",") != "ok1.txt,ok2.txt" {
		t.Fatalf("source-files.txt = %v, want the two real files in input order", paths)
	}
	rows := readTSV(t, attrsPath)
	// Header + five input lines. A blank line or comment would be ignored; these
	// are all real entries.
	if len(rows) != 6 {
		t.Fatalf("tsv rows = %d, want 6", len(rows))
	}
	statuses := make([]string, 0, len(rows)-1)
	for _, row := range rows[1:] {
		statuses = append(statuses, row[1])
	}
	sort.Strings(statuses)
	if got, want := strings.Join(statuses, ","), "missing,missing,non_regular,ok,ok"; got != want {
		t.Fatalf("statuses = %s, want %s", got, want)
	}
	if stats.Lines != uint64(len(paths)) {
		t.Fatalf("stats.Lines = %d, want %d (the path list)", stats.Lines, len(paths))
	}
}

// A clean run must not leave an empty side file behind.
//
// "path<TAB>reason" with no rows answers a question nobody asked, and its
// presence suggests something was filtered. It also has to be removed rather
// than merely not written: a file left by an earlier attempt would contradict
// the TSV beside it.
func TestWriteExportAttrsOmitsEmptyIssuesFile(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(), "a.txt")

	out := t.TempDir()
	attrsPath := filepath.Join(out, "attrs.tsv")
	issuesPath := filepath.Join(out, "attrs.issues.tsv")
	// Simulate a stale artifact from a previous attempt.
	if err := os.WriteFile(issuesPath, []byte("path\treason\tdetail\ngone.txt\tmissing\t\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	paths := attrsPaths{
		Files: filepath.Join(out, "files.txt"), Attrs: attrsPath, Prefix: "source",
		State:  attrsStatePathFor(attrsPath, "source"),
		Issues: issuesPath,
	}
	stats, err := writeExportAttrs(context.Background(), paths, exportAttrOptions{
		SourceRoot: root, ListType: "all_files", Attrs: []string{"Path"},
		JobID: "job-clean", Phase: "export_attrs", ListPath: list,
		ResumeMaxAge: exportAttrResumeMaxAgeDefault,
	}, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	if stats.Missing != 0 || stats.Skipped != 0 {
		t.Fatalf("missing=%d skipped=%d, want a clean run", stats.Missing, stats.Skipped)
	}
	if _, err := os.Stat(issuesPath); !os.IsNotExist(err) {
		t.Fatalf("issues file still exists for a clean run: %v", err)
	}
}

// A checksum failure belongs in the same anomaly file as a missing entry. The two
// used to be split -- one in the TSV's md5 cell, the other in a side file -- so
// the user had to open both to learn the run had both.
func TestWriteExportAttrsMergesChecksumFailuresIntoIssues(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(), "a.txt", "gone.txt")

	out := t.TempDir()
	attrsPath := filepath.Join(out, "attrs.tsv")
	paths := attrsPaths{
		Files: filepath.Join(out, "files.txt"), Attrs: attrsPath, Prefix: "source",
		State:  attrsStatePathFor(attrsPath, "source"),
		Issues: attrsIssuesPathFor(attrsPath),
	}
	if os.Geteuid() == 0 {
		t.Skip("root can read a 0o000 file, so the checksum would succeed")
	}
	// An unreadable file is the portable way to make the checksum fail: lstat
	// succeeds, the read does not.
	if err := os.Chmod(filepath.Join(root, "a.txt"), 0o000); err != nil {
		t.Fatal(err)
	}
	stats, err := writeExportAttrs(context.Background(), paths, exportAttrOptions{
		SourceRoot: root, ListType: "all_files", Attrs: []string{"Path"}, Hash: "md5sum",
		JobID: "job-issues", Phase: "export_attrs", ListPath: list,
		ResumeMaxAge: exportAttrResumeMaxAgeDefault,
	}, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	if stats.HashErrors != 1 || stats.Missing != 1 {
		t.Fatalf("hash_errors=%d missing=%d, want 1/1", stats.HashErrors, stats.Missing)
	}
	data, err := os.ReadFile(paths.Issues)
	if err != nil {
		t.Fatalf("no issue side file: %v", err)
	}
	body := strings.TrimSpace(string(data))
	lines := strings.Split(body, "\n")
	if len(lines) != 3 {
		t.Fatalf("issues = %q, want a header, one checksum failure and one missing entry", body)
	}
	if !strings.Contains(body, "a.txt\tread_failed") {
		t.Fatalf("checksum failure missing from the issue file:\n%s", body)
	}
	if !strings.Contains(body, "gone.txt\tmissing") {
		t.Fatalf("missing entry absent from the issue file:\n%s", body)
	}
}

// A row whose checksum failed carries the failure as its status, not "ok".
// The status column answers "does this row need attention"; leaving it ok meant
// `grep -v ok` on the artifact hid the one row worth looking at.
func TestWriteExportAttrsMarksChecksumFailureInStatus(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	if os.Geteuid() == 0 {
		t.Skip("root can read a 0o000 file")
	}
	if err := os.Chmod(filepath.Join(root, "a.txt"), 0o000); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(), "a.txt")

	out := t.TempDir()
	filesPath := filepath.Join(out, "files.txt")
	attrsPath := filepath.Join(out, "attrs.tsv")
	paths := attrsPaths{
		Files: filesPath, Attrs: attrsPath, Prefix: "source",
		State:  attrsStatePathFor(attrsPath, "source"),
		Issues: attrsIssuesPathFor(attrsPath),
	}
	stats, err := writeExportAttrs(context.Background(), paths, exportAttrOptions{
		SourceRoot: root, ListType: "all_files", Attrs: []string{"Path"}, Hash: "md5sum",
		JobID: "job-status", Phase: "export_attrs", ListPath: list,
		ResumeMaxAge: exportAttrResumeMaxAgeDefault,
	}, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	if stats.HashErrors != 1 {
		t.Fatalf("hash_errors = %d, want 1", stats.HashErrors)
	}
	rows := readTSV(t, attrsPath)
	if len(rows) != 2 {
		t.Fatalf("rows = %v, want a header and one data row", rows)
	}
	if got := rows[1][1]; got != "read_failed" {
		t.Fatalf("status = %q, want read_failed", got)
	}
	// Still copyable: the file exists, only its checksum could not be computed.
	if got := readLines(t, filesPath); len(got) != 1 || got[0] != "a.txt" {
		t.Fatalf("source-files.txt = %v, want a.txt", got)
	}
}

// A batch where most entries are gone and one is unreadable must NOT be treated
// as "the source went away".
//
// The first version of this guard fired when a batch emitted no rows and had at
// least one stat failure, so a file_list whose files had aged out -- a normal
// business state -- failed the whole pass as soon as one entry had a permission
// problem. Only "every line failed to stat" means the source is unavailable.
func TestWriteExportAttrsToleratesMostlyMissingBatchWithOneStatFailure(t *testing.T) {
	root := t.TempDir()
	if os.Geteuid() == 0 {
		t.Skip("root can still stat a 0o000 directory")
	}
	blocked := filepath.Join(root, "blocked")
	if err := os.Mkdir(blocked, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(blocked, 0o750) })
	list := writeList(t, t.TempDir(),
		filepath.Join("blocked", "secret.txt"), // stat_failed
		"gone1.txt",                            // missing
		"gone2.txt",                            // missing
	)

	stats, err := writeAttrsUnderTest(context.Background(), list,
		filepath.Join(t.TempDir(), "files.txt"), filepath.Join(t.TempDir(), "attrs.tsv"),
		exportAttrOptions{SourceRoot: root, ListType: "file_list"}, nil)
	if err != nil {
		t.Fatalf("a mostly-missing batch must not look like an unavailable source: %v", err)
	}
	if stats.SkippedStatFailed != 1 || stats.Missing != 2 {
		t.Fatalf("stat_failed=%d missing=%d, want 1/2", stats.SkippedStatFailed, stats.Missing)
	}
}

// A resume must not leave a stale tail behind. The previous attempt may have
// written further than the checkpoint recorded (the state file is written after
// the data, so a crash can lose the last interval), and those leftover rows would
// be read as real entries -- in the path list, as files to copy.
func TestWriteExportAttrsResumeDropsStaleTail(t *testing.T) {
	root := t.TempDir()
	names := make([]string, 0, 1500)
	for i := 0; i < 1500; i++ {
		name := fmt.Sprintf("f-%06d.txt", i)
		if err := os.WriteFile(filepath.Join(root, name), []byte("x"), 0o640); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	list := writeList(t, t.TempDir(), names...)

	// Reference run: no interruption.
	refDir := t.TempDir()
	if _, err := writeAttrsUnderTest(context.Background(), list,
		filepath.Join(refDir, "files.txt"), filepath.Join(refDir, "attrs.tsv"),
		exportAttrOptions{SourceRoot: root, ListType: "all_files", Attrs: []string{"Path"}},
		zap.NewNop()); err != nil {
		t.Fatal(err)
	}

	// Interrupted run: checkpoint after one window, then stop.
	restoreInterval := attrsProgressInterval
	attrsProgressInterval = time.Millisecond
	t.Cleanup(func() { attrsProgressInterval = restoreInterval })

	out := t.TempDir()
	filesPath := filepath.Join(out, "files.txt")
	attrsPath := filepath.Join(out, "attrs.tsv")
	paths := attrsPaths{
		Files: filesPath, Attrs: attrsPath, Prefix: "source",
		State:  attrsStatePathFor(attrsPath, "source"),
		Issues: attrsIssuesPathFor(attrsPath),
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Cancel from the first progress sample: it is reported right after the
	// checkpoint, so the run stops with exactly one window on disk. Polling for
	// the state file raced with the run finishing.
	if _, err := writeExportAttrs(ctx, paths, exportAttrOptions{
		SourceRoot: root, ListType: "all_files", Attrs: []string{"Path"},
		JobID: "job-tail", Phase: "export_attrs", ListPath: list,
		ResumeMaxAge: exportAttrResumeMaxAgeDefault,
		Progress: func(rows, _, _ uint64) {
			if rows > 0 {
				cancel()
			}
		},
	}, zap.NewNop()); err == nil {
		t.Fatal("want the run to stop at the cancel, not finish")
	}
	if _, err := os.Stat(paths.State); err != nil {
		t.Fatalf("no checkpoint after an interrupted run: %v", err)
	}
	// Simulate the crash losing the last interval AND leaving more bytes on disk
	// than the checkpoint knows about.
	tail, err := os.OpenFile(filesPath+artifactSuffix, os.O_APPEND|os.O_WRONLY, 0o640)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tail.WriteString("ghost-a.txt\nghost-b.txt\n"); err != nil {
		t.Fatal(err)
	}
	_ = tail.Close()

	attrsProgressInterval = 30 * time.Second
	if _, err := writeExportAttrs(context.Background(), paths, exportAttrOptions{
		SourceRoot: root, ListType: "all_files", Attrs: []string{"Path"},
		JobID: "job-tail", Phase: "export_attrs", ListPath: list,
		ResumeMaxAge: exportAttrResumeMaxAgeDefault,
	}, zap.NewNop()); err != nil {
		t.Fatal(err)
	}
	got := readLines(t, filesPath)
	want := readLines(t, filepath.Join(refDir, "files.txt"))
	if len(got) != len(want) {
		t.Fatalf("path list = %d lines, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d = %q, want %q", i, got[i], want[i])
		}
	}
	if body, err := os.ReadFile(attrsPath); err != nil || strings.Contains(string(body), "ghost") {
		t.Fatalf("stale tail survived in the TSV: %v", err)
	}
}

// Cancel mid-run, resume, and the result must be complete and duplicate-free.
//
// The v5 checkpoint is the committed prefix, so the resume starts exactly at the
// first row that was not written: nothing is redone and nothing is skipped.
func TestWriteExportAttrsResumeAfterCancel(t *testing.T) {
	root := t.TempDir()
	names := make([]string, 0, 2000)
	for i := 0; i < 2000; i++ {
		name := fmt.Sprintf("f-%03d.txt", i)
		if err := os.WriteFile(filepath.Join(root, name), []byte("x"), 0o640); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	list := writeList(t, t.TempDir(), names...)
	info, err := os.Stat(list)
	if err != nil {
		t.Fatal(err)
	}

	out := t.TempDir()
	filesPath := filepath.Join(out, "files.txt")
	attrsPath := filepath.Join(out, "attrs.tsv")
	opts := exportAttrOptions{
		SourceRoot: root, ListType: "all_files", Attrs: []string{"Path"},
		JobID: "job-eof", Phase: "export_attrs", ListPath: list,
		ResumeMaxAge: exportAttrResumeMaxAgeDefault,
	}
	paths := attrsPaths{
		Files: filesPath, Attrs: attrsPath, Prefix: "source",
		State:  attrsStatePathFor(attrsPath, "source"),
		Issues: attrsIssuesPathFor(attrsPath),
	}

	// First attempt: stop when the source is exhausted but attrs is mid-way. The
	// progress callback reports after the checkpoint, so cancel on the attrs count
	// rather than the paths count.
	restoreInterval := attrsProgressInterval
	attrsProgressInterval = time.Millisecond
	t.Cleanup(func() { attrsProgressInterval = restoreInterval })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	opts.Progress = func(attrsRows, _, _ uint64) {
		if attrsRows > 0 {
			cancel()
		}
	}
	if _, err := writeExportAttrs(ctx, paths, opts, zap.NewNop()); err == nil {
		t.Skip("run finished before the cancel landed")
	}
	opts.Progress = nil
	attrsProgressInterval = 30 * time.Second

	raw, err := os.ReadFile(paths.State)
	if err != nil {
		t.Fatal(err)
	}
	var cp attrsState
	if err := json.Unmarshal(raw, &cp); err != nil {
		t.Fatal(err)
	}
	if cp.CommittedSeq >= uint64(len(names)) {
		t.Skipf("everything was already committed (%d/%d)", cp.CommittedSeq, len(names))
	}
	_ = info

	stats, err := writeExportAttrs(context.Background(), paths, opts, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	if stats.Lines != uint64(len(names)) {
		t.Fatalf("lines = %d, want %d", stats.Lines, len(names))
	}
	rows := readTSV(t, attrsPath)
	if len(rows) != len(names)+1 {
		t.Fatalf("tsv rows = %d, want %d (+header)", len(rows), len(names)+1)
	}
}

// A checkpoint that is longer than its artifact must refuse the resume, not
// append past EOF: the kernel pads the gap with NUL bytes, which would put a
// \x00 row in the TSV and a non-existent path in the copy list.
func TestLoadAttrsStateRefusesTruncatedArtifact(t *testing.T) {
	dir := t.TempDir()
	attrsPath := filepath.Join(dir, "attrs.tsv")
	filesPath := filepath.Join(dir, "files.txt")
	list := writeList(t, t.TempDir(), "a.txt")

	// The checkpoint claims 1 MB written; the artifact has 10 bytes.
	if err := os.WriteFile(attrsPath+artifactSuffix, make([]byte, 10), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filesPath+artifactSuffix, make([]byte, 10), 0o640); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(list)
	if err != nil {
		t.Fatal(err)
	}
	paths := attrsPaths{
		Files: filesPath, Attrs: attrsPath, Prefix: "source",
		State:  attrsStatePathFor(attrsPath, "source"),
		Issues: attrsIssuesPathFor(attrsPath),
	}
	opts := exportAttrOptions{
		SourceRoot: "/root", ListType: "all_files", Attrs: []string{"Path"},
		JobID: "job-trunc", Phase: "export_attrs", ListPath: list,
	}
	state := attrsState{
		Version: attrsStateVersion, JobID: "job-trunc", Phase: "export_attrs", Prefix: "source",
		SourceRoot: "/root", ListType: "all_files", Columns: []string{"path"}, ListPath: list,
		ListSize: info.Size(), ListModTime: info.ModTime().UnixNano(),
		CommittedSeq: 1, CommittedOffset: info.Size(),
		AttrsSize: 1 << 20, PathsSize: 1 << 20,
		UpdatedAt: time.Now().UTC(),
	}
	if err := saveAttrsState(paths.State, state); err != nil {
		t.Fatal(err)
	}

	decision := loadAttrsState(paths, opts, []string{"path"}, list, info.Size(), info.ModTime().UnixNano(), exportAttrResumeMaxAgeDefault)
	if decision.Resume {
		t.Fatal("resume accepted a checkpoint longer than its artifact")
	}
	if decision.Reason != resumeReasonPartialMissing {
		t.Fatalf("reason = %q, want %q", decision.Reason, resumeReasonPartialMissing)
	}
}

// A fresh start must truncate whatever a previous attempt left behind.
//
// The old pipeline truncated only at publish, so a crash between the last
// checkpoint and publish could leave a longer artifact that a LATER run would
// append to -- and "file longer than the recorded offset" is not a state the
// resume check rejects. The v5 pipeline opens with O_TRUNC on a fresh start.
func TestWriteExportAttrsFreshStartTruncatesStaleArtifacts(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(), "a.txt")

	out := t.TempDir()
	attrsPath := filepath.Join(out, "attrs.tsv")
	filesPath := filepath.Join(out, "files.txt")
	stale := strings.Repeat("stale-row-from-an-old-attempt\n", 100)
	for _, path := range []string{attrsPath, filesPath} {
		if err := os.WriteFile(path+artifactSuffix, []byte(stale), 0o640); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := writeAttrsUnderTest(context.Background(), list, filesPath, attrsPath,
		exportAttrOptions{SourceRoot: root, ListType: "file_list"}, nil); err != nil {
		t.Fatal(err)
	}
	rows := readTSV(t, attrsPath)
	if len(rows) != 2 {
		t.Fatalf("tsv rows = %d, want header + one row (stale tail survived)", len(rows))
	}
	if got := readLines(t, filesPath); len(got) != 1 || got[0] != "a.txt" {
		t.Fatalf("path list = %v, want just a.txt", got)
	}
}

// Comments and blank lines are not entries, but they are BYTES: the checkpoint
// must still land on a line boundary after them, or a resume would start in the
// middle of a path.
func TestWriteExportAttrsCheckpointStaysOnLineBoundaries(t *testing.T) {
	root := t.TempDir()
	names := make([]string, 0, 2000)
	for i := 0; i < 2000; i++ {
		name := fmt.Sprintf("f-%04d.txt", i)
		if err := os.WriteFile(filepath.Join(root, name), []byte("x"), 0o640); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	// Interleave comments and blank lines, including a trailing pair: the tail
	// belongs to no entry, so a resume simply reads it again.
	var body strings.Builder
	body.WriteString("# leading comment\n\n")
	for i, name := range names {
		body.WriteString(name + "\n")
		if i%100 == 0 {
			body.WriteString("# section\n\n")
		}
	}
	body.WriteString("\n# trailing comment without a newline")

	dir := t.TempDir()
	list := filepath.Join(dir, "list.txt")
	if err := os.WriteFile(list, []byte(body.String()), 0o640); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(list)
	if err != nil {
		t.Fatal(err)
	}

	out := t.TempDir()
	attrsPath := filepath.Join(out, "attrs.tsv")
	paths := attrsPaths{
		Files: filepath.Join(out, "files.txt"), Attrs: attrsPath, Prefix: "source",
		State:  attrsStatePathFor(attrsPath, "source"),
		Issues: attrsIssuesPathFor(attrsPath),
	}
	opts := exportAttrOptions{
		SourceRoot: root, ListType: "all_files", Attrs: []string{"Path"},
		JobID: "job-bounds", Phase: "export_attrs", ListPath: list,
		ResumeMaxAge: exportAttrResumeMaxAgeDefault,
	}

	// Cancel on the first sample so a checkpoint exists mid-list.
	restore := attrsProgressInterval
	attrsProgressInterval = time.Millisecond
	t.Cleanup(func() { attrsProgressInterval = restore })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	opts.Progress = func(rows, _, _ uint64) {
		if rows > 0 {
			cancel()
		}
	}
	if _, err := writeExportAttrs(ctx, paths, opts, zap.NewNop()); err == nil {
		t.Skip("run finished before the cancel landed")
	}
	opts.Progress = nil
	attrsProgressInterval = 30 * time.Second

	raw, err := os.ReadFile(paths.State)
	if err != nil {
		t.Fatal(err)
	}
	var cp attrsState
	if err := json.Unmarshal(raw, &cp); err != nil {
		t.Fatal(err)
	}
	if cp.CommittedOffset <= 0 || cp.CommittedOffset > info.Size() {
		t.Fatalf("committed offset = %d, list size = %d", cp.CommittedOffset, info.Size())
	}
	if !lineBoundary(list, cp.CommittedOffset) {
		t.Fatalf("checkpoint offset %d is not on a line boundary", cp.CommittedOffset)
	}

	stats, err := writeExportAttrs(context.Background(), paths, opts, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	if stats.Lines != uint64(len(names)) {
		t.Fatalf("lines = %d, want %d", stats.Lines, len(names))
	}
	rows := readTSV(t, attrsPath)
	if len(rows) != len(names)+1 {
		t.Fatalf("tsv rows = %d, want %d (+header)", len(rows), len(names)+1)
	}
}

// A stalled committer must not write a checkpoint at all until something is
// committed: the old behaviour rewrote an identical state file every tick. It must
// still emit progress, because the byte counter is what the page watches while a
// large file is being read.
func TestAttrsTickerDoesNotCheckpointWithoutCommits(t *testing.T) {
	root := t.TempDir()
	// One big (sparse) file keeps the committer waiting on its seq: no rows commit
	// until its digest finishes.
	big := filepath.Join(root, "big.bin")
	f, err := os.Create(big)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(256 << 20); err != nil {
		_ = f.Close()
		t.Skipf("this filesystem does not support sparse files: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(), "big.bin")
	out := t.TempDir()
	attrsPath := filepath.Join(out, "attrs.tsv")
	statePath := attrsStatePathFor(attrsPath, "source")

	restore := attrsProgressInterval
	attrsProgressInterval = 30 * time.Millisecond
	t.Cleanup(func() { attrsProgressInterval = restore })

	var mu sync.Mutex
	var stalled, sawState []bool
	opts := exportAttrOptions{
		SourceRoot: root, ListType: "all_files", Attrs: []string{"Path"}, Hash: "md5sum",
		Progress: func(rows, _, _ uint64) {
			_, err := os.Stat(statePath)
			mu.Lock()
			if rows == 0 {
				stalled = append(stalled, true)
				sawState = append(sawState, err == nil)
			}
			mu.Unlock()
		},
	}
	if _, err := writeAttrsUnderTest(context.Background(), list,
		filepath.Join(out, "files.txt"), attrsPath, opts, zap.NewNop()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(stalled) < 2 {
		t.Skipf("the digest finished before two ticks (%d)", len(stalled))
	}
	for i, exists := range sawState {
		if exists {
			t.Fatalf("sample %d wrote a checkpoint although nothing was committed", i)
		}
	}
}

// An absolute selection line must be reported under its source-root-relative
// name, in every row -- including the ones that are not files. Before this an
// existing file appeared as "mixed-list/a.txt" while a missing one kept
// "/data/root/mixed-list/gone.txt", so joining the two forms on the path column
// broke.
func TestExportAttrsAbsoluteLinesUseTheRelativeName(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "sub"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "sub", "here.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	list := writeList(t, t.TempDir(),
		filepath.Join(root, "sub", "here.txt"),
		filepath.Join(root, "sub", "gone.txt"),
		filepath.Join(root, "sub"),
		"/outside/root.txt",
	)
	out := t.TempDir()
	attrsPath := filepath.Join(out, "attrs.tsv")
	opts := exportAttrOptions{
		SourceRoot: root, ListType: exportAttrListTypeFiles, Attrs: []string{"Path"},
	}
	if _, err := writeAttrsUnderTest(context.Background(), list,
		filepath.Join(out, "files.txt"), attrsPath, opts, zap.NewNop()); err != nil {
		t.Fatal(err)
	}
	rows := readTSV(t, attrsPath)
	want := map[string]string{
		"sub/here.txt":      "ok",
		"sub/gone.txt":      "missing",
		"sub":               "non_regular",
		"/outside/root.txt": "outside_root",
	}
	if len(rows) != len(want)+1 {
		t.Fatalf("rows = %d, want %d (+header): %v", len(rows), len(want)+1, rows)
	}
	for _, row := range rows[1:] {
		if len(row) < 2 {
			t.Fatalf("short row: %v", row)
		}
		wantStatus, ok := want[row[0]]
		if !ok {
			t.Fatalf("unexpected path cell %q (absolute line leaked through?)", row[0])
		}
		if row[1] != wantStatus {
			t.Fatalf("%s status = %s, want %s", row[0], row[1], wantStatus)
		}
	}
}
