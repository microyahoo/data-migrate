package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/config"
	"github.com/microyahoo/dataflux/internal/manifeststore"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestExportPipelineDispatchesRequestedAttrs(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRemote(&model.Remote{
		ID: "r1", Name: "localfs", Type: "local",
		Params: map[string]string{dmRegionParamKey: "cn"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.RegisterWorker(&model.Worker{
		ID: "w1", Region: "cn",
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
		AgentCapabilities: []string{"export_attrs"},
	}); err != nil {
		t.Fatal(err)
	}
	exec := &fakeAgentCommandExecutor{result: &agentv1.DiffManifestResult{
		AttrsPath: "/work/attrs.tsv", AttrsLines: 3, FilesPath: "/work/files.txt",
	}}
	s := &Server{Store: st, AgentCommands: exec}

	body := `{"mode":"export","name":"e2e","source_fs":"localfs:demo/","list_type":"file_list","selection_paths":["a.txt"],"export_attrs":["Size","ModifyTime"],"export_hash":"md5sum"}`
	req := httptest.NewRequest(http.MethodPost, "/api/insight/manifests", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	rec := httptest.NewRecorder()
	s.createDiffManifestTask(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d; body = %s", rec.Code, rec.Body.String())
	}

	// The runner is asynchronous; wait for the attrs command to be dispatched.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		exec.mu.Lock()
		cmd := exec.command
		exec.mu.Unlock()
		if cmd != nil && cmd.GetBuildDiffManifest() != nil {
			action := cmd.GetBuildDiffManifest()
			if action.GetPhase() != "export_attrs" {
				t.Fatalf("phase = %q, want export_attrs", action.GetPhase())
			}
			if got := strings.Join(action.GetExportAttrs(), ","); got != "Path,Size,ModifyTime" {
				t.Fatalf("export_attrs = %q, want Path,Size,ModifyTime", got)
			}
			if action.GetExportHash() != "md5sum" {
				t.Fatalf("export_hash = %q, want md5sum", action.GetExportHash())
			}
			// aliasFSFieldsIn resolves the remote spec to its actual path
			// before the task is built, so source_root is the bare mount.
			if action.GetSourceRoot() != "/demo/" {
				t.Fatalf("source_root = %q, want /demo/", action.GetSourceRoot())
			}
			// 并发来自 server.export_attr_concurrency，未配置时是默认值。
			if action.GetHashConcurrency() != config.DefaultExportAttrConcurrency {
				t.Fatalf("hash_concurrency = %d, want %d",
					action.GetHashConcurrency(), config.DefaultExportAttrConcurrency)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("export_attrs command was never dispatched")
}

// A pasted candidate list must reach the diff listing too. Before the fix the
// handler validated the inline list (so manifest_fs was not required) and then
// dispatched the diff runner with nil, leaving the listing step with no
// manifest at all and failing the task at runtime.
func TestDiffPipelineCarriesPastedSelectionIntoListing(t *testing.T) {
	st := store.NewMemory()
	for _, remote := range []*model.Remote{
		{ID: "r1", Name: "srcfs", Type: "local", Params: map[string]string{dmRegionParamKey: "cn"}},
		{ID: "r2", Name: "dstfs", Type: "local", Params: map[string]string{dmRegionParamKey: "cn"}},
	} {
		if err := st.CreateRemote(remote); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.RegisterWorker(&model.Worker{
		ID: "w1", Region: "cn",
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}); err != nil {
		t.Fatal(err)
	}
	// The pipeline walks prepare -> list -> stage -> sort -> compare, and every
	// step after prepare decodes a DiffManifestResult; one fake result satisfies
	// all of them.
	exec := &fakeAgentCommandExecutor{result: &agentv1.DiffManifestResult{
		LocalPath: "/work/inventory.raw.txt", OutputPath: "/work/out.txt",
		SourceRawPath: "/work/source.raw.txt", DestinationRawPath: "/work/destination.raw.txt",
		SourceSortedPath: "/work/source.sorted.txt", DestinationSortedPath: "/work/destination.sorted.txt",
	}}
	s := &Server{Store: st, AgentCommands: exec}

	body := `{"mode":"diff","name":"d1","source_fs":"srcfs:demo/","destination_fs":"dstfs:demo/","list_type":"file_list","selection_paths":["a.txt","b.txt"]}`
	req := httptest.NewRequest(http.MethodPost, "/api/insight/manifests", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	rec := httptest.NewRecorder()
	s.createDiffManifestTask(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d; body = %s", rec.Code, rec.Body.String())
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		exec.mu.Lock()
		dispatched := append([]*agentv1.Command(nil), exec.commands...)
		exec.mu.Unlock()
		for _, cmd := range dispatched {
			action := cmd.GetBuildDiffInventory()
			if action == nil || action.GetPhase() != "list" {
				// prepare probes and the stage sequence dispatch inventory
				// commands too; only the list phase carries the selection.
				continue
			}
			if got := strings.Join(action.GetSelectionPaths(), ","); got != "a.txt,b.txt" {
				t.Fatalf("phase=%q list_type=%q staging=%q selection_paths = %q, want a.txt,b.txt", action.GetPhase(), action.GetListType(), action.GetStagingPath(), got)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("build_diff_inventory was never dispatched")
}

// An export task must record the line counts the insight list and the detail
// cards read, and must expose the attribute state the detail page renders.
// manifestView uses DifferenceLines as the export file count, so leaving it at
// zero made a finished 7-file export show "0 个文件".
func TestExportPipelineRecordsLineCountsAndExposesAttrs(t *testing.T) {
	cases := []struct {
		name       string
		listType   string
		bodyExtra  string
		hashBytes  uint64
		wantCounts uint64
		// attrs artifact present?
		wantAttrs bool
	}{
		{
			// file_list has no listing phase: only the attrs pass knows how many
			// candidate entries actually exist.
			name: "file_list with attrs", listType: model.DiffManifestListTypeFiles,
			bodyExtra:  `,"selection_paths":["a.txt"],"export_attrs":["Path","Size"],"export_hash":"md5sum"`,
			hashBytes:  4096,
			wantCounts: 7,
			wantAttrs:  true,
		},
		{
			// Nothing requested: the pipeline publishes the raw inventory and
			// never writes a TSV, so the attribute fields must not appear at all.
			name: "all_files passthrough", listType: model.DiffManifestListTypeAll,
			bodyExtra:  ``,
			wantCounts: 0,
			wantAttrs:  false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := store.NewMemory()
			if err := st.CreateRemote(&model.Remote{
				ID: "r1", Name: "localfs", Type: "local",
				Params: map[string]string{dmRegionParamKey: "cn"},
			}); err != nil {
				t.Fatal(err)
			}
			if err := st.RegisterWorker(&model.Worker{
				ID: "w1", Region: "cn",
				ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
				AgentCapabilities: []string{"export_attrs"},
			}); err != nil {
				t.Fatal(err)
			}
			attrsPath, attrsLines := "", uint64(0)
			if tc.wantAttrs {
				attrsPath, attrsLines = "/work/attrs.tsv", 7
			}
			exec := &fakeAgentCommandExecutor{result: &agentv1.DiffManifestResult{
				LocalPath: "/work/inventory.raw.txt", AttrsPath: attrsPath,
				AttrsLines: attrsLines, FilesPath: "/work/source-files.txt",
				HashBytes: tc.hashBytes,
			}}
			s := &Server{Store: st, AgentCommands: exec}

			body := `{"mode":"export","name":"counts","source_fs":"localfs:demo/","list_type":"` + tc.listType + `"` + tc.bodyExtra + `}`
			req := httptest.NewRequest(http.MethodPost, "/api/insight/manifests", strings.NewReader(body))
			req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
			rec := httptest.NewRecorder()
			s.createDiffManifestTask(rec, req)
			if rec.Code != http.StatusAccepted {
				t.Fatalf("status = %d; body = %s", rec.Code, rec.Body.String())
			}

			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				tasks := st.ListDiffManifestTasks()
				if len(tasks) == 1 && tasks[0].Status == model.DiffManifestCompleted {
					got := tasks[0]
					if got.DifferenceLines != tc.wantCounts {
						t.Fatalf("difference_lines = %d, want %d", got.DifferenceLines, tc.wantCounts)
					}
					if got.SourceLines != tc.wantCounts {
						t.Fatalf("source_lines = %d, want %d", got.SourceLines, tc.wantCounts)
					}

					// 端到端：前端拿到的 JSON 必须带上指标字段，否则详情页的
					// 指标区和 MD5 一栏永远不会渲染。
					encoded, err := json.Marshal(s.manifestView(got))
					if err != nil {
						t.Fatal(err)
					}
					present := []string{}
					absent := []string{`"attrs_path"`, `"attrs_lines"`, `"hash_bytes"`}
					if tc.wantAttrs {
						present = []string{`"export_attrs"`, `"export_hash"`, `"attrs_path"`, `"attrs_lines"`, `"hash_bytes"`}
						absent = nil
					}
					for _, key := range present {
						if !strings.Contains(string(encoded), key) {
							t.Fatalf("response missing %s: %s", key, encoded)
						}
					}
					for _, key := range absent {
						if strings.Contains(string(encoded), key) {
							t.Fatalf("passthrough response must omit %s: %s", key, encoded)
						}
					}
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
			t.Fatal("export task did not complete")
		})
	}
}

// The detail page cannot explain a missing download link -- or tell the user
// which machine holds the path -- without these two fields on the view.
func TestManifestViewReportsArchiveCapabilityAndWorkerRegion(t *testing.T) {
	st := store.NewMemory()
	if err := st.RegisterWorker(&model.Worker{
		ID: "node-02", Region: "cn-shanghai",
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if err := st.CreateDiffManifestTask(&model.DiffManifestTask{
		ID: "diff-view", Name: "export", Owner: "alice",
		SourceFS: "localfs:demo/", ListType: model.DiffManifestListTypeAll,
		Status: model.DiffManifestCompleted, SourceStatus: model.DiffManifestSideCompleted,
		ProcessorWorkerID: "node-02",
		AttrsPath:         "/work/a.tsv", AttrsLines: 3,
		CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	task, _ := st.GetDiffManifestTask("diff-view")

	// No object storage configured: the flag must be false so the UI says so.
	view := (&Server{Store: st}).manifestView(task)
	if view.ManifestArchiveEnabled {
		t.Fatal("manifest_archive_enabled = true with a nil ManifestStore")
	}
	if view.ProcessorWorkerRegion != "cn-shanghai" {
		t.Fatalf("processor_worker_region = %q, want cn-shanghai", view.ProcessorWorkerRegion)
	}

	// With storage configured the same task flips to enabled.
	withStore := (&Server{Store: st, ManifestStore: stubManifestStore{}}).manifestView(task)
	if !withStore.ManifestArchiveEnabled {
		t.Fatal("manifest_archive_enabled = false with a configured store")
	}

	// An unknown Worker yields an empty region rather than a fabricated one.
	orphan := &model.DiffManifestTask{ID: "x", ProcessorWorkerID: "gone", CreatedAt: now, UpdatedAt: now}
	if got := (&Server{Store: st}).manifestView(orphan).ProcessorWorkerRegion; got != "" {
		t.Fatalf("region for an unknown worker = %q, want empty", got)
	}
}

// stubManifestStore exists only so a test can make ManifestStore non-nil; the
// view test never uploads anything.
type stubManifestStore struct{}

func (stubManifestStore) Upload(context.Context, string, io.ReaderAt, int64, manifeststore.UploadOptions) error {
	return nil
}

func (stubManifestStore) Delete(context.Context, string) error { return nil }
