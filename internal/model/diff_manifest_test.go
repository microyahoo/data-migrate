package model

import "testing"

// NeedsAttrsPhase decides whether the export pipeline runs the attribute pass
// or publishes the raw inventory untouched. It is the only place that rule
// lives, so every row below is a behavioural contract, not an implementation
// detail.
func TestNeedsAttrsPhase(t *testing.T) {
	cases := []struct {
		name     string
		listType string
		attrs    []string
		hash     string
		want     bool
	}{
		// file_list always needs the pass: the candidate list has to be filtered
		// down to entries that still exist, even when nothing is asked for.
		{"file_list without attrs", DiffManifestListTypeFiles, nil, "", true},
		{"file_list with attrs", DiffManifestListTypeFiles, []string{"Size"}, "", true},
		{"file_list with hash", DiffManifestListTypeFiles, nil, "md5sum", true},

		// all_files and dir_list already are "relative to source root, existing
		// files only", so with nothing requested the lstat pass is pure cost.
		{"all_files passthrough", DiffManifestListTypeAll, nil, "", false},
		{"dir_list passthrough", DiffManifestListTypeDirs, nil, "", false},
		{"all_files with attrs", DiffManifestListTypeAll, []string{"Size"}, "", true},
		{"dir_list with attrs", DiffManifestListTypeDirs, []string{"Type"}, "", true},
		{"all_files with hash only", DiffManifestListTypeAll, nil, "md5sum", true},
		{"dir_list with hash only", DiffManifestListTypeDirs, nil, "md5sum", true},

		// An explicit Path-only request is a request: it produces a one-column
		// TSV instead of the passthrough artifact. The UI never sends this (it
		// drops the implicit Path), but the API allows it.
		{"all_files explicit path only", DiffManifestListTypeAll, []string{"Path"}, "", true},

		// Whitespace-only hash is not a request.
		{"blank hash is off", DiffManifestListTypeAll, nil, "   ", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := NeedsAttrsPhase(tc.listType, tc.attrs, tc.hash); got != tc.want {
				t.Fatalf("NeedsAttrsPhase(%q, %v, %q) = %v, want %v",
					tc.listType, tc.attrs, tc.hash, got, tc.want)
			}
		})
	}
}

// The method form must agree with the package form; the runner uses the method
// while creation-time validation uses the package function.
func TestDiffManifestTaskNeedsAttrsPhaseMatchesPackageFunction(t *testing.T) {
	task := &DiffManifestTask{
		ListType:    DiffManifestListTypeAll,
		ExportAttrs: []string{"Size"},
		ExportHash:  "md5sum",
	}
	if !task.NeedsAttrsPhase() {
		t.Fatal("method = false, want true")
	}
	if task.NeedsAttrsPhase() != NeedsAttrsPhase(task.ListType, task.ExportAttrs, task.ExportHash) {
		t.Fatal("method and package function disagree")
	}
}
