package agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Selecting both a directory and its descendant must traverse the descendant
// once. Before the ancestor filter, "a" and "a/b" both got seeded and every
// file under a/b was emitted twice -- harmless only while sort -u ran later,
// which export manifests deliberately dropped.
func TestSeedLocalDirectoryWalkDropsCoveredSelections(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "a", "b"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "a", "b", "f.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	selection := filepath.Join(t.TempDir(), "sel.txt")
	if err := os.WriteFile(selection, []byte("a\na/b\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	inventory := filepath.Join(t.TempDir(), "inv.txt")
	lines, err := walkSelectedDirectories(context.Background(), root, selection, inventory, 2)
	if err != nil {
		t.Fatal(err)
	}
	rows := readLines(t, inventory)
	if lines != 1 || len(rows) != 1 {
		t.Fatalf("lines = %d, rows = %q; want the shared file exactly once", lines, rows)
	}
	if rows[0] != "a/b/f.txt" {
		t.Fatalf("rows = %q", rows)
	}
}

// A segment boundary matters: "a/b" covers "a/b/c" but not "a/bc".
func TestCoversSeedUsesPathSegments(t *testing.T) {
	cases := []struct {
		ancestor, descendant string
		want                 bool
	}{
		{"a", "a/b", true},
		{"a", "a", false},
		{"", "anything/at/all", true},
		{"a/b", "a/bc", false},
		{"a/b", "a/b/c", true},
		{"a", "ab", false},
	}
	for _, tc := range cases {
		if got := coversSeed(tc.ancestor, tc.descendant); got != tc.want {
			t.Fatalf("coversSeed(%q, %q) = %v, want %v",
				tc.ancestor, tc.descendant, got, tc.want)
		}
	}
}

// The materialize phase must clean BEFORE sorting. sort -u only collapses
// byte-identical lines, so "./a.txt" and "a.txt" both survived it and only
// became one path later, inside the attrs phase -- leaving a source-files.txt
// with duplicate rows, which breaks the uniqueness the diff manifest's comm
// depends on.
func TestRewriteSelectionCleanedNormalisesEquivalentForms(t *testing.T) {
	dir := t.TempDir()
	input := filepath.Join(dir, "selection.txt")
	body := "a.txt\n./a.txt\nb/x.txt\n b with space.txt \n# comment\n\n"
	if err := os.WriteFile(input, []byte(body), 0o640); err != nil {
		t.Fatal(err)
	}
	output := filepath.Join(dir, "selection.clean")
	if err := rewriteSelectionCleaned(input, output); err != nil {
		t.Fatal(err)
	}
	got := readLines(t, output)

	// "./a.txt" must collapse onto "a.txt" so sort -u can finish the job.
	countA := 0
	for _, line := range got {
		if line == "a.txt" {
			countA++
		}
		if line == "./a.txt" {
			t.Fatalf("cleaned output still carries %q", line)
		}
		if strings.HasPrefix(line, "#") {
			t.Fatalf("comment survived cleaning: %q", line)
		}
	}
	if countA != 2 {
		// Two identical lines reach sort -u on purpose: cleaning normalises,
		// sorting de-duplicates. Asserting 2 keeps that split honest.
		t.Fatalf("cleaned = %q, want two normalised a.txt lines for sort -u to collapse", got)
	}
	// A relative name keeps its leading AND trailing spaces: cleaning must not
	// rewrite a valid file name. (An absolute line is trimmed, because there the
	// whitespace can only be paste noise.)
	found := false
	for _, line := range got {
		if line == " b with space.txt " {
			found = true
		}
	}
	if !found {
		t.Fatalf("cleaned = %q, want the space-bearing name preserved verbatim", got)
	}
}

// Artifact names are derived from a prefix so the diff manifest can run the
// same phase for "source", "destination" and "source.both" without any of them
// overwriting the others. A single-sided export keeps the historical names.
func TestAttrArtifactNamesForPrefixes(t *testing.T) {
	const dir = "/w"
	cases := []struct {
		prefix string
		paths  string
		attrs  string
	}{
		{"source", "/w/source-files.txt", "/w/source-files.attrs.tsv"},
		// plan §4.10.4: side + group + kind, three segments.
		{"source.both", "/w/source.both-files.txt", "/w/source.both-files.attrs.tsv"},
		{"destination", "/w/destination-files.txt", "/w/destination-files.attrs.tsv"},
		// A trailing dot would otherwise produce a doubled separator.
		{"source.", "/w/source-files.txt", "/w/source-files.attrs.tsv"},
	}
	for _, tc := range cases {
		names := attrArtifactNamesFor(dir, tc.prefix)
		if names.Paths != tc.paths || names.Attrs != tc.attrs {
			t.Fatalf("prefix %q -> %q / %q, want %q / %q",
				tc.prefix, names.Paths, names.Attrs, tc.paths, tc.attrs)
		}
		// Every artifact of one run shares the prefix, so a run cannot
		// accidentally write another run's sidecar.
		if !strings.Contains(names.Meta, strings.TrimSuffix(tc.prefix, ".")) {
			t.Fatalf("meta %q does not carry prefix %q", names.Meta, tc.prefix)
		}
	}
}

// Absolute lines must survive cleaning: the attrs phase resolves them against the
// source root, but stripping the leading "/" here turned every one of them into a
// relative path that does not exist (each showed up as "missing").
func TestRewriteSelectionCleanedKeepsAbsoluteLines(t *testing.T) {
	dir := t.TempDir()
	input := filepath.Join(dir, "selection.txt")
	body := "/data/root/a.txt\n/data/root/./b.txt\nrelative.txt\n"
	if err := os.WriteFile(input, []byte(body), 0o640); err != nil {
		t.Fatal(err)
	}
	output := filepath.Join(dir, "selection.clean")
	if err := rewriteSelectionCleaned(input, output); err != nil {
		t.Fatal(err)
	}
	got := readLines(t, output)
	want := []string{"/data/root/a.txt", "/data/root/b.txt", "relative.txt"}
	if len(got) != len(want) {
		t.Fatalf("lines = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("line %d = %q, want %q", i, got[i], want[i])
		}
	}
}
