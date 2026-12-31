package agent

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The Agent's temp suffix must not collide with rclone's --partial-suffix,
// which defaults to ".partial" and is not overridden in this repo.
//
// copyInventoryFile hands rclone a destination that already carries the Agent's
// suffix, so one transfer used to produce
//
//	inventory.raw.txt.<uuid>.partial.partial
//
// where neither half of the name says which layer owns it. If someone later
// "simplifies" the suffix back to ".partial", this test is the thing that
// explains why they cannot.
func TestArtifactSuffixDoesNotCollideWithRclone(t *testing.T) {
	const rclonePartialSuffix = ".partial" // rclone's default, unset in this repo
	if artifactSuffix == rclonePartialSuffix {
		t.Fatalf("artifactSuffix = %q collides with rclone's --partial-suffix; "+
			"a transfer would produce %q with no way to tell the layers apart",
			artifactSuffix, "X"+artifactSuffix+rclonePartialSuffix)
	}
	if !strings.HasPrefix(artifactSuffix, ".") {
		t.Fatalf("artifactSuffix = %q must start with a dot to stay a suffix", artifactSuffix)
	}
}

// The temp name must be deterministic: the resume path has to find "the file I
// was writing", not "whichever random file I made last time".
func TestCreatePartialUsesDeterministicName(t *testing.T) {
	dir := t.TempDir()
	final := filepath.Join(dir, "artifact.tsv")

	first, err := createPartial(final)
	if err != nil {
		t.Fatal(err)
	}
	firstName := first.temp.Name()
	first.discard()

	if want := final + artifactSuffix; firstName != want {
		t.Fatalf("temp = %q, want %q", firstName, want)
	}

	// A second run reuses the same path rather than accumulating new files.
	second, err := createPartial(final)
	if err != nil {
		t.Fatal(err)
	}
	defer second.discard()
	if second.temp.Name() != firstName {
		t.Fatalf("second temp = %q, want the same deterministic name %q",
			second.temp.Name(), firstName)
	}
}

// discard() must remove the temp file: a failed run used to leak one per
// attempt into a directory nothing cleans up.
func TestPartialDiscardRemovesFile(t *testing.T) {
	dir := t.TempDir()
	final := filepath.Join(dir, "artifact.tsv")
	partial, err := createPartial(final)
	if err != nil {
		t.Fatal(err)
	}
	tempName := partial.temp.Name()
	partial.discard()

	if _, err := os.Stat(tempName); !os.IsNotExist(err) {
		t.Fatalf("temp file %s survived discard: %v", tempName, err)
	}
}

// os.CreateTemp's pattern and the deterministic suffix must agree, so a glob
// looking for "leftover temp files" finds both shapes.
func TestArtifactTmpGlobMatchesCreateTempOutput(t *testing.T) {
	dir := t.TempDir()
	f, err := os.CreateTemp(dir, "artifact"+artifactTmpGlob)
	if err != nil {
		t.Fatal(err)
	}
	name := f.Name()
	_ = f.Close()
	t.Cleanup(func() { _ = os.Remove(name) })

	if !strings.HasPrefix(filepath.Base(name), "artifact"+artifactSuffix) {
		t.Fatalf("CreateTemp produced %q, which does not start with %q",
			filepath.Base(name), "artifact"+artifactSuffix)
	}
}
