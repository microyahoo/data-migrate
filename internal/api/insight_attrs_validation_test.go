package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/config"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestNormalizeExportAttrs(t *testing.T) {
	cases := []struct {
		name string
		in   []string
		want string
	}{
		// 空请求保持为空：下游据此走直通分支（不产 attrs.tsv）。
		{"empty stays empty", nil, ""},
		{"explicit path only", []string{"Path"}, "Path"},
		{"canonical order", []string{"Size", "Path", "Type"}, "Path,Type,Size"},
		{"case insensitive", []string{"size", "MODIFYTIME"}, "Path,Size,ModifyTime"},
		{"dedup", []string{"Size", "size", "SIZE"}, "Path,Size"},
		{"blank ignored", []string{"", "  ", "Size"}, "Path,Size"},
		{"all six", []string{"ChangeTime", "AccessTime", "ModifyTime", "Size", "Type", "Path"},
			"Path,Type,Size,ModifyTime,AccessTime,ChangeTime"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := normalizeExportAttrs(tc.in)
			if err != nil {
				t.Fatal(err)
			}
			if joined := strings.Join(got, ","); joined != tc.want {
				t.Fatalf("got %q, want %q", joined, tc.want)
			}
		})
	}
}

func TestNormalizeExportAttrsRejectsUnknown(t *testing.T) {
	// Name and CreationTime are rejected exactly like any other non-whitelisted
	// value: no special-cased message.
	for _, attr := range []string{"Name", "CreationTime", "Inode", "Mode", "NLink", "Extension", "bogus"} {
		if _, err := normalizeExportAttrs([]string{attr}); err == nil {
			t.Errorf("normalizeExportAttrs(%q) = nil error, want rejection", attr)
		}
	}
}

func newExportAttrsTestServer(t *testing.T) *Server {
	t.Helper()
	st := store.NewMemory()
	if err := st.CreateRemote(&model.Remote{
		ID: "r1", Name: "localfs", Type: "local",
		Params: map[string]string{dmRegionParamKey: "cn"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRemote(&model.Remote{
		ID: "r2", Name: "s3fs", Type: "s3",
		Params: map[string]string{dmRegionParamKey: "cn"},
	}); err != nil {
		t.Fatal(err)
	}
	return &Server{Store: st}
}

func TestValidateExportAttrsRequestRejectsS3Source(t *testing.T) {
	s := newExportAttrsTestServer(t)
	req := &buildDiffManifestRequest{
		Mode: "export", SourceFS: "s3fs:bucket/", ListType: "all_files",
		ExportAttrs: []string{"Size"},
	}
	aerr := s.validateExportAttrsRequest(req, &listWorkerSelection{LocalPath: true})
	if aerr == nil || !strings.Contains(aerr.Message, "local 类型远端") {
		t.Fatalf("err = %v, want a local-only rejection", aerr)
	}
}

func TestValidateExportAttrsRequestRejectsNonLocalMount(t *testing.T) {
	s := newExportAttrsTestServer(t)
	req := &buildDiffManifestRequest{
		Mode: "export", SourceFS: "localfs:demo/", ListType: "all_files",
		ExportAttrs: []string{"Size"},
	}
	aerr := s.validateExportAttrsRequest(req, &listWorkerSelection{LocalPath: false})
	if aerr == nil || !strings.Contains(aerr.Message, "同地域工作节点本地挂载") {
		t.Fatalf("err = %v, want a local-mount rejection", aerr)
	}
}

func TestValidateExportAttrsRequestRejectsAttrsInDiffMode(t *testing.T) {
	s := newExportAttrsTestServer(t)
	req := &buildDiffManifestRequest{
		Mode: "diff", SourceFS: "localfs:demo/", ListType: "all_files",
		ExportAttrs: []string{"Size"},
	}
	aerr := s.validateExportAttrsRequest(req, &listWorkerSelection{LocalPath: true})
	if aerr == nil || !strings.Contains(aerr.Message, "only supported for mode=export") {
		t.Fatalf("err = %v, want a mode rejection", aerr)
	}
}

func TestValidateExportAttrsRequestRejectsUnknownHash(t *testing.T) {
	s := newExportAttrsTestServer(t)
	req := &buildDiffManifestRequest{
		Mode: "export", SourceFS: "localfs:demo/", ListType: "all_files",
		ExportHash: "sha256",
	}
	aerr := s.validateExportAttrsRequest(req, &listWorkerSelection{LocalPath: true})
	if aerr == nil || !strings.Contains(aerr.Message, "unsupported export_hash") {
		t.Fatalf("err = %v, want a hash rejection", aerr)
	}
}

// file_list needs the export_attrs phase even with no attributes, so the
// capability gate must cover it. An old Agent would otherwise fail at dispatch
// time instead of at creation.
func TestValidateExportAttrsRequestGatesFileListWithoutAttrs(t *testing.T) {
	s := newExportAttrsTestServer(t)
	req := &buildDiffManifestRequest{
		Mode: "export", SourceFS: "localfs:demo/", ListType: "file_list",
	}
	worker := &model.Worker{ID: "w1", Region: "cn"} // no export_attrs capability
	aerr := s.validateExportAttrsRequest(req, &listWorkerSelection{LocalPath: true, Worker: worker})
	if aerr == nil || aerr.status != 503 {
		t.Fatalf("err = %v (status %v), want 503 for a file_list without the capability", aerr, statusOf(aerr))
	}
}

// all_files with no attributes and no hash takes the passthrough branch, which
// never runs the export_attrs phase, so an old Agent must be accepted.
func TestValidateExportAttrsRequestAllowsPassthroughOnOldAgent(t *testing.T) {
	s := newExportAttrsTestServer(t)
	req := &buildDiffManifestRequest{
		Mode: "export", SourceFS: "localfs:demo/", ListType: "all_files",
	}
	worker := &model.Worker{ID: "w1", Region: "cn"}
	if aerr := s.validateExportAttrsRequest(req, &listWorkerSelection{LocalPath: true, Worker: worker}); aerr != nil {
		t.Fatalf("err = %v, want nil for the passthrough branch", aerr)
	}
}

func TestValidateExportAttrsRequestAcceptsCapableWorker(t *testing.T) {
	s := newExportAttrsTestServer(t)
	req := &buildDiffManifestRequest{
		Mode: "export", SourceFS: "localfs:demo/", ListType: "all_files",
		ExportAttrs: []string{"Size"}, ExportHash: "md5sum",
	}
	worker := &model.Worker{ID: "w1", Region: "cn", AgentCapabilities: []string{"export_attrs"}}
	if aerr := s.validateExportAttrsRequest(req, &listWorkerSelection{LocalPath: true, Worker: worker}); aerr != nil {
		t.Fatalf("err = %v, want nil", aerr)
	}
	if got := strings.Join(req.ExportAttrs, ","); got != "Path,Size" {
		t.Fatalf("attrs = %q, want Path,Size", got)
	}
}

func statusOf(aerr *apiError) int {
	if aerr == nil {
		return 0
	}
	return aerr.status
}

// The archive is a post-completion side effect: a failure must not change the
// task's terminal status.
func TestArchiveInsightAttrsSkipsWithoutStore(t *testing.T) {
	s := &Server{Store: store.NewMemory()}
	task := &model.DiffManifestTask{ID: "m1", AttrsPath: "/work/attrs.tsv", Status: model.DiffManifestCompleted}
	s.archiveInsightAttrs(context.Background(), task, &model.Worker{ID: "w1"})
	if task.AttrsDownloadStatus != "" {
		t.Fatalf("status = %q, want empty (feature disabled)", task.AttrsDownloadStatus)
	}
	if task.Status != model.DiffManifestCompleted {
		t.Fatalf("task status = %q, want completed", task.Status)
	}
}

func TestNormalizeSelectionPaths(t *testing.T) {
	got, aerr := normalizeSelectionPaths([]string{"  a.txt  ", "", "  ", "# comment", "b/c.txt"})
	if aerr != nil {
		t.Fatal(aerr)
	}
	if joined := strings.Join(got, ","); joined != "a.txt,b/c.txt" {
		t.Fatalf("paths = %q, want a.txt,b/c.txt", joined)
	}
}

func TestNormalizeSelectionPathsRejectsOversizedPayload(t *testing.T) {
	// One path just over the byte cap.
	huge := strings.Repeat("x", maxInlineSelectionBytes+1)
	_, aerr := normalizeSelectionPaths([]string{huge})
	if aerr == nil || aerr.status != http.StatusRequestEntityTooLarge {
		t.Fatalf("err = %v, want 413", aerr)
	}
	// Reported in KiB: the cap is 4 MiB minus 64 KiB of envelope headroom, so
	// rounding to MiB would name a limit the caller cannot actually reach.
	if !strings.Contains(aerr.Message, "4032 KiB") {
		t.Fatalf("message = %q, want the exact 4032 KiB cap", aerr.Message)
	}
}

func TestNormalizeSelectionPathsRejectsTooManyLines(t *testing.T) {
	paths := make([]string, maxInlineSelectionPaths+1)
	for i := range paths {
		paths[i] = "a"
	}
	_, aerr := normalizeSelectionPaths(paths)
	if aerr == nil || aerr.status != http.StatusRequestEntityTooLarge {
		t.Fatalf("err = %v, want 413", aerr)
	}
	if !strings.Contains(aerr.Message, "行上限") {
		t.Fatalf("message = %q, want it to mention the line cap", aerr.Message)
	}
}

// all_files has no candidate list, so selection_paths is a caller mistake.
func TestCreateDiffManifestRejectsSelectionForAllFiles(t *testing.T) {
	s := newExportAttrsTestServer(t)
	s.AgentCommands = &fakeAgentCommandExecutor{}
	body := `{"mode":"export","source_fs":"localfs:demo/","list_type":"all_files","selection_paths":["a.txt"]}`
	req := httptest.NewRequest(http.MethodPost, "/api/insight/manifests", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	rec := httptest.NewRecorder()
	s.createDiffManifestTask(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; body = %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "only valid for file_list and dir_list") {
		t.Fatalf("body = %s", rec.Body.String())
	}
}

// manifest_fs and selection_paths are two ways to name the same thing.
func TestCreateDiffManifestRejectsBothSelectionSources(t *testing.T) {
	s := newExportAttrsTestServer(t)
	s.AgentCommands = &fakeAgentCommandExecutor{}
	body := `{"mode":"export","source_fs":"localfs:demo/","list_type":"file_list","manifest_fs":"localfs:/tmp/a.txt","selection_paths":["a.txt"]}`
	req := httptest.NewRequest(http.MethodPost, "/api/insight/manifests", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	rec := httptest.NewRecorder()
	s.createDiffManifestTask(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; body = %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "mutually exclusive") {
		t.Fatalf("body = %s", rec.Body.String())
	}
}

// The task record is what runExportManifestTask reads. If the request's
// attributes are not copied onto it, the attrs phase silently runs with an
// empty list: file_list gets a path-only TSV, and every other list_type takes
// the passthrough branch and produces no TSV at all.
func TestCreateDiffManifestPersistsExportAttrs(t *testing.T) {
	s := newExportAttrsTestServer(t)
	s.AgentCommands = &fakeAgentCommandExecutor{}
	// The create path picks a schedulable Worker before it builds the task,
	// so the test needs one that is online, enabled and connected.
	if err := s.Store.RegisterWorker(&model.Worker{
		ID: "w1", Region: "cn",
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
		AgentCapabilities: []string{"export_attrs"},
	}); err != nil {
		t.Fatal(err)
	}
	body := `{"mode":"export","name":"attrs","source_fs":"localfs:demo/","list_type":"file_list","selection_paths":["a.txt"],"export_attrs":["Size","ModifyTime"],"export_hash":"md5sum"}`
	req := httptest.NewRequest(http.MethodPost, "/api/insight/manifests", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	rec := httptest.NewRecorder()
	s.createDiffManifestTask(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202; body = %s", rec.Code, rec.Body.String())
	}

	tasks := s.Store.ListDiffManifestTasks()
	if len(tasks) != 1 {
		t.Fatalf("tasks = %d, want 1", len(tasks))
	}
	// Path is always forced in by normalizeExportAttrs.
	if got := strings.Join(tasks[0].ExportAttrs, ","); got != "Path,Size,ModifyTime" {
		t.Fatalf("export_attrs = %q, want Path,Size,ModifyTime", got)
	}
	if tasks[0].ExportHash != "md5sum" {
		t.Fatalf("export_hash = %q, want md5sum", tasks[0].ExportHash)
	}
}

// The attribute contract is a mode=export contract. A diff task that happens to
// use list_type=file_list must not be forced onto a local remote or onto an
// Agent that advertises export_attrs: diff+file_list worked before these checks
// existed and still runs its own list phase.
func TestValidateExportAttrsRequestLeavesDiffModeAlone(t *testing.T) {
	s := newExportAttrsTestServer(t)
	worker := &model.Worker{ID: "w1", Region: "cn"} // no export_attrs capability
	for _, sourceFS := range []string{"s3fs:bucket/", "localfs:demo/"} {
		req := &buildDiffManifestRequest{
			Mode: "diff", SourceFS: sourceFS, DestinationFS: "localfs:demo/",
			ListType: model.DiffManifestListTypeFiles,
		}
		if aerr := s.validateExportAttrsRequest(req, &listWorkerSelection{LocalPath: false, Worker: worker}); aerr != nil {
			t.Fatalf("source_fs=%q: err = %v, want nil for diff mode", sourceFS, aerr)
		}
	}
}

// The phase concurrency comes from server.export_attr_concurrency; unset falls
// back to the documented default rather than zero (which would mean "no
// workers" if it ever reached the Agent unguarded).
func TestExportAttrConcurrencyResolution(t *testing.T) {
	if got := (&Server{}).exportAttrConcurrency(); got != config.DefaultExportAttrConcurrency {
		t.Fatalf("unset = %d, want %d", got, config.DefaultExportAttrConcurrency)
	}
	if got := (&Server{ExportAttrConcurrency: 8}).exportAttrConcurrency(); got != 8 {
		t.Fatalf("configured = %d, want 8", got)
	}
}

// The side file's object key is derived from the attrs key's directory, not
// stored: the Server chooses the name, so a second column would be redundant.
// This pins the derivation -- if it ever drifts, the download would 404 for a
// run whose upload succeeded.
func TestIssuesObjectKeySharesTheAttrsDirectory(t *testing.T) {
	attrsKey := "insight-attrs/diff_123/token/manifest.tsv"
	got := issuesObjectKeyFor(attrsKey)
	if want := "insight-attrs/diff_123/token/manifest-issues.tsv"; got != want {
		t.Fatalf("issues key = %q, want %q", got, want)
	}
	if issuesObjectKeyFor("") != "" {
		t.Fatal("empty attrs key must derive an empty key, not a relative path")
	}
}

// The anomaly file is only worth archiving when the run actually had one;
// otherwise the Agent never wrote it and the task would sit in "uploading" until
// the copy failed.
func TestArchiveInsightIssuesSkipsCleanRuns(t *testing.T) {
	s := &Server{}
	task := &model.DiffManifestTask{ID: "diff_1", AttrsPath: "/w/source-files.attrs.tsv"}
	s.archiveInsightIssues(context.Background(), task, &model.Worker{ID: "w1"}, "prefix/id/token/manifest.tsv")
	if task.AttrsIssuesStatus != "" {
		t.Fatalf("status = %q, want untouched for a run with nothing filtered", task.AttrsIssuesStatus)
	}
}

// An ordinary user must be able to read and download their own export manifest,
// and must not touch anyone else's. The routes are task-scoped (the IAM guard
// steps aside) so the handlers themselves are the only thing enforcing this.
func TestNonAdminCanReadOnlyTheirOwnManifest(t *testing.T) {
	task := &model.DiffManifestTask{
		ID: "diff_owner", Name: "mine", Owner: "alice", OwnerDisplayName: "alice",
		Status: model.DiffManifestCompleted, ListType: model.DiffManifestListTypeAll,
		AttrsPath: "/w/source-files.attrs.tsv",
	}
	s := &Server{Store: func() store.Store {
		st := store.NewMemory()
		_ = st.CreateDiffManifestTask(task)
		return st
	}()}

	alice := &auth.User{Username: "alice"}
	bob := &auth.User{Username: "bob"}
	admin := &auth.User{Username: "root", IsAdmin: true}

	for _, tc := range []struct {
		name  string
		user  *auth.User
		allow bool
	}{
		{"owner", alice, true},
		{"someone else", bob, false},
		{"admin", admin, true},
	} {
		got, err := s.canReadDiffManifest(context.Background(), tc.user, task)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got != tc.allow {
			t.Fatalf("%s: canRead = %v, want %v", tc.name, got, tc.allow)
		}
	}
}
