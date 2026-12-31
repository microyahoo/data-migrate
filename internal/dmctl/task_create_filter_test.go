package dmctl

import (
	"net/http"
	"strings"
	"testing"
)

func TestCreateRejectsLongNameBeforeRequest(t *testing.T) {
	args := []string{"task", "create", "--name", strings.Repeat("名", 65), "--source", "src:data", "--destination", "dst:data", "--yes"}
	_, err, calls := runBusiness(t, args, func(http.ResponseWriter, *http.Request) {})
	if err == nil || code(err) != 2 || !strings.Contains(err.Error(), "任务名称最多") || calls != 0 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}

func TestCreateRejectsUnknownFilterTypeBeforeRequest(t *testing.T) {
	args := []string{"task", "create", "--name", "demo", "--source", "src:data", "--destination", "dst:backup", "--filter-type", "file", "--yes"}
	_, err, calls := runBusiness(t, args, func(http.ResponseWriter, *http.Request) {})
	if err == nil || code(err) != 2 || err.Error() != "invalid_filter_type" || calls != 0 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}

// A task's filter_type decides what gets copied, and the server falls back to a
// whole-tree scan in ways that can contradict the request. These cases pin the
// combinations the CLI refuses so that a full sync is never produced (or
// silently narrowed) by a request that reads as something else.
func TestValidateTaskCreationFilterScope(testContext *testing.T) {
	base := func() record {
		return record{"name": "demo", "source_fs": "src:data/", "destination_fs": "dst:backup/"}
	}
	for _, scenario := range []struct {
		name     string
		mutate   func(record)
		wantCode string
	}{
		{"all without paths", func(body record) { body["filter_type"] = "all" }, ""},
		{"all with paths", func(body record) {
			body["filter_type"] = "all"
			body["filter_paths"] = []string{"a.txt"}
		}, "filter_type_all_cannot_include_paths"},
		{"file_list with paths", func(body record) {
			body["filter_type"] = "file_list"
			body["filter_paths"] = []string{"a.txt", "b.txt"}
		}, ""},
		{"file_list without paths", func(body record) { body["filter_type"] = "file_list" }, "file_list_requires_paths"},
		{"file_list with blank paths", func(body record) {
			body["filter_type"] = "file_list"
			body["filter_paths"] = []string{"  ", ""}
		}, "file_list_requires_paths"},
		{"dir_list without paths", func(body record) { body["filter_type"] = "dir_list" }, ""},
		{"paths without filter type", func(body record) { body["filter_paths"] = []string{"a.txt"} }, "filter_type_required_with_paths"},
		{"decoded paths without filter type", func(body record) {
			body["filter_paths"] = []any{"a.txt"}
		}, "filter_type_required_with_paths"},
		{"no filter fields", func(record) {}, ""},
		{"manifest mode keeps its own rules", func(body record) {
			body["manifest_mode"] = true
			body["filter_type"] = "file_list"
		}, ""},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			body := base()
			scenario.mutate(body)
			err := validateTaskCreation("sync", body)
			if scenario.wantCode == "" {
				if err != nil {
					testContext.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || err.Error() != scenario.wantCode {
				testContext.Fatalf("error = %v, want %q", err, scenario.wantCode)
			}
			if code(err) != 2 {
				testContext.Fatalf("exit code = %d, want 2", code(err))
			}
			if humanError(scenario.wantCode) == scenario.wantCode {
				testContext.Fatalf("no human-readable message for %q", scenario.wantCode)
			}
		})
	}
}

// The manifest pair is legitimate: prepareTaskManifest sets filter_type from
// --list-type before validation, and that combination must not trip the inline
// path rules.
func TestValidateTaskCreationManifestPrecededByFilterType(testContext *testing.T) {
	body := record{
		"name": "demo", "source_fs": "src:data/", "destination_fs": "dst:backup/",
		"filter_type": "file_list", "manifest_mode": true,
	}
	if err := validateTaskCreation("sync", body); err != nil {
		testContext.Fatalf("manifest task rejected: %v", err)
	}
}
