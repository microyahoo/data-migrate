package agent

import (
	"path/filepath"
	"strings"

	"github.com/microyahoo/dataflux/internal/agentcontract"
)

// This file owns the artifact NAMES of the export_attrs phase.
//
// They used to be literals spread across three places -- the phase, the Server's
// archive handler, and the object key -- and the diff manifest needs a third
// dimension the literals cannot express: the same phase runs for the source
// side, the destination side, and the both-sides set, and each run must land on
// its own files. plan §4.10.4 names them "source.both.attrs.tsv", i.e.
// {side}.{group}.{kind}.
//
// So the caller supplies a PREFIX ("source", "destination", "source.both") and
// the names are derived from it. There is deliberately no Side enum: an enum
// would need a second dimension for "both", and a third for whatever comes
// next, while a prefix absorbs all of them with no code change.

// attrArtifactNames are the four files one attrs run produces.
type attrArtifactNames struct {
	// Paths is one existing relative path per line -- the artifact every
	// downstream consumer reads.
	Paths string
	// Attrs is the TSV.
	Attrs string
	// Meta is the reproducibility sidecar.
	Meta string
	// Failure is written only when the run fails, and replaces the partials
	// (which are deleted, see partialFile.discard).
	Failure string
}

// attrArtifactNamesFor derives the artifact names from a prefix.
//
// prefix must already be sanitised by the caller (it becomes part of a path).
// The current callers pass compile-time constants, so the only validation here
// is a guard against an empty prefix silently producing "-files.txt".
func attrArtifactNamesFor(workDir, prefix string) attrArtifactNames {
	prefix = strings.TrimSuffix(strings.TrimSpace(prefix), ".")
	if prefix == "" {
		// Callers are expected to pass a constant; falling back to "source"
		// keeps a programming mistake from producing files with no owner, and
		// is visible in the artifact names rather than hidden.
		prefix = "source"
	}
	return attrArtifactNames{
		Paths:   filepath.Join(workDir, prefix+"-files.txt"),
		Attrs:   filepath.Join(workDir, prefix+"-files.attrs.tsv"),
		Meta:    filepath.Join(workDir, prefix+"-files.attrs.meta.json"),
		Failure: filepath.Join(workDir, prefix+"-attrs.failed.json"),
	}
}

// defaultAttrArtifactPrefix is what a single-sided export uses.
//
// A single-sided export keeps the historical file names ("source-files.txt")
// because they are an existing contract with the archive handler, the download
// endpoint and the frontend. Only the diff manifest, which does not exist yet,
// gets the prefixed names.
const defaultAttrArtifactPrefix = agentcontract.OutPrefixSource
