package e2e

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
)

// Phase 1 of the file_list manifest redesign:
//   - an uploaded file_list is copied with --files-from-raw (KnownFiles), so it
//     cannot express links/min_age and rejects enabling either;
//   - the scan-time single-file rewrite may still carry min_age;
//   - inline paste keeps IncludeRule and is capped per shard.

// TestManifestUploadFileListRejectsLinksAndMinAge creates manifest_mode
// file_list tasks with links / min_age and expects a 400: the Agent would
// otherwise fall back to IncludeRule and bring the 2N-rule incident back.
func (s *E2ETestSuite) TestManifestUploadFileListRejectsLinksAndMinAge() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "upload-fl-reject-src")
	dstDir := filepath.Join(s.mountA2, "upload-fl-reject-dst")
	s.writeTree(srcDir, map[string]string{"a.txt": "a\n"})

	base := clients.CreateTaskRequest{
		Name:          "e2e-upload-fl-reject",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    "file_list",
		ManifestMode:  true,
	}
	for _, tc := range []struct {
		name   string
		mutate func(*clients.CreateTaskRequest)
	}{
		{"links", func(req *clients.CreateTaskRequest) { req.Links = true }},
		{"min_age_days", func(req *clients.CreateTaskRequest) { req.MinAgeDays = 30 }},
		{"min_age_date", func(req *clients.CreateTaskRequest) { req.MinAgeDate = "2025-01-01T00:00:00Z" }},
	} {
		req := base
		req.Name = "e2e-upload-fl-reject-" + tc.name
		tc.mutate(&req)
		status, body := s.serverClient.CreateTaskExpectError(ctx, req)
		s.Assert().Equal(http.StatusBadRequest, status, "%s: body=%s", tc.name, body)
		s.Assert().Contains(body, "file_list does not support", "%s: body=%s", tc.name, body)
	}

	// Inline paste keeps IncludeRule, so the same options stay allowed there.
	inline := base
	inline.Name = "e2e-upload-fl-reject-inline-ok"
	inline.ManifestMode = false
	inline.FilterPaths = []string{"a.txt"}
	inline.MinAgeDays = 30
	task, err := s.serverClient.CreateTask(ctx, inline)
	s.Require().NoError(err, "inline file_list may keep min_age")
	s.waitCompleted(task.ID, 2*time.Minute)
}

// TestUploadFileListMinAgeSingleDirection covers the update half of the rule:
// enabling min_age on an uploaded file_list is rejected, but a task that
// already carries a legacy value may keep or clear it.
func (s *E2ETestSuite) TestUploadFileListMinAgeSingleDirection() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "upload-fl-update-src")
	dstDir := filepath.Join(s.mountA2, "upload-fl-update-dst")
	s.writeTree(srcDir, map[string]string{"a.txt": "a\n"})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-upload-fl-update",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    "file_list",
		ManifestMode:  true,
	})
	s.Require().NoError(err, "create manifest_mode file_list task")
	s.Require().Equal(model.TaskStatusImporting, task.Status)

	// off -> on is rejected.
	code, body, err := s.serverClient.PatchTask(ctx, task.ID, map[string]any{"min_age_days": 30})
	s.Require().NoError(err, "patch min_age_days=30")
	s.Assert().Equal(http.StatusBadRequest, code, "body=%s", body)
	s.Assert().Contains(body, "file_list does not support min_age")
	after, err := s.serverClient.GetTask(ctx, task.ID)
	s.Require().NoError(err)
	s.Assert().Equal(0, after.MinAgeDays, "rejected patch must not persist a value")

	// The task is still importing, so clearing 0 remains a no-op success.
	code, body, err = s.serverClient.PatchTask(ctx, task.ID, map[string]any{"min_age_days": 0})
	s.Require().NoError(err)
	s.Assert().Equal(http.StatusOK, code, "body=%s", body)

	// Simulate a task created before Phase 1: seed the legacy value directly.
	// Keeping it must pass, and clearing it must pass; only off -> on is 400.
	_, err = s.dbClient.Exec(ctx, `UPDATE tasks SET min_age_days = $1 WHERE id = $2`, 30, task.ID)
	s.Require().NoError(err, "seed legacy min_age_days")

	code, body, err = s.serverClient.PatchTask(ctx, task.ID, map[string]any{"min_age_days": 30})
	s.Require().NoError(err)
	s.Assert().Equal(http.StatusOK, code, "keeping the legacy min_age must pass, body=%s", body)

	code, body, err = s.serverClient.PatchTask(ctx, task.ID, map[string]any{"min_age_days": 0})
	s.Require().NoError(err)
	s.Assert().Equal(http.StatusOK, code, "clearing min_age must pass, body=%s", body)
	after, err = s.serverClient.GetTask(ctx, task.ID)
	s.Require().NoError(err)
	s.Assert().Equal(0, after.MinAgeDays)

	code, body, err = s.serverClient.PatchTask(ctx, task.ID, map[string]any{"min_age_days": 30})
	s.Require().NoError(err)
	s.Assert().Equal(http.StatusBadRequest, code, "re-enabling after a clear must be rejected, body=%s", body)

	// Same single-direction rule for the deprecated date form.
	_, err = s.dbClient.Exec(ctx, `UPDATE tasks SET min_age_date = now() - interval '1 day' WHERE id = $1`, task.ID)
	s.Require().NoError(err, "seed legacy min_age_date")
	code, body, err = s.serverClient.PatchTask(ctx, task.ID, map[string]any{"min_age_date": "2025-01-01T00:00:00Z"})
	s.Require().NoError(err)
	s.Assert().Equal(http.StatusOK, code, "keeping the legacy min_age_date must pass, body=%s", body)
	code, body, err = s.serverClient.PatchTask(ctx, task.ID, map[string]any{"min_age_date": ""})
	s.Require().NoError(err)
	s.Assert().Equal(http.StatusOK, code, "clearing min_age_date must pass, body=%s", body)
	code, body, err = s.serverClient.PatchTask(ctx, task.ID, map[string]any{"min_age_date": "2025-01-01T00:00:00Z"})
	s.Require().NoError(err)
	s.Assert().Equal(http.StatusBadRequest, code, "re-enabling min_age_date after a clear must be rejected, body=%s", body)
}

// TestSingleFileDirListMinAgeRuns pins the scan-time single-file exception:
// planSingleFileSource rewrites the task to file_list and intentionally keeps
// min_age. One path costs two IncludeRules, not the incident shape, so the task
// must run — not be rejected by the uploaded-file_list validation.
func (s *E2ETestSuite) TestSingleFileDirListMinAgeRuns() {
	ctx := context.Background()

	srcFile := filepath.Join(s.mountA1, "single-file-minage.jsonl")
	dstDir := filepath.Join(s.mountA2, "single-file-minage-dst")
	s.Require().NoError(os.WriteFile(srcFile, []byte("one line\n"), 0o644))
	// min_age only copies files older than N days; age the file so it is copied
	// instead of filtered out.
	s.setMtime(srcFile, time.Now(), 3*24*time.Hour)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-single-file-minage",
		SourceFS:      remoteA + ":" + srcFile,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    string(model.FilterDirList),
		MinAgeDays:    1,
	})
	s.Require().NoError(err, "create single-file dir_list task with min_age")

	final := s.waitCompleted(task.ID, 2*time.Minute)
	s.Assert().Equal(model.FilterFileList, final.FilterType, "scan must rewrite the single file to file_list")
	s.Assert().Equal(1, final.MinAgeDays, "the rewrite must keep min_age")
	s.assertShardsConsistent(task.ID)
	s.assertSingleFilePlan(task.ID, remoteA+":"+srcFile)
	for _, shard := range s.listShardsDB(task.ID) {
		s.Assert().False(shard.KnownFiles,
			"a min_age single-file shard keeps IncludeRule; only two rules are at stake")
	}
	s.Assert().False(s.taskAgentLogsContain(task.ID, "files-from spill"),
		"min_age cannot be expressed through files-from; the single file must stay inline")
	s.assertCopied(task.ID, dstDir, map[string]string{filepath.Base(srcFile): "one line\n"})
}

// TestInlineFileListCapPerShard verifies the 5,000-path cap end to end. The
// suite starts the Server with a 4 KiB inline budget, which splits the list
// long before the cap can bind, so this case is opt-in:
//
//	RUN_E2E=true E2E_INLINE_BATCH_BYTES=1048576 \
//	go test ./test/e2e -run 'TestE2ESuite/TestInlineFileListCapPerShard' -v
func (s *E2ETestSuite) TestInlineFileListCapPerShard() {
	if e2eInlineBatchBytes < 1<<20 {
		s.T().Skip("set E2E_INLINE_BATCH_BYTES=1048576 so the byte budget does not split a 5,001-path list first")
	}
	ctx := context.Background()

	const paths = maxInlineFileListPathsE2E + 1
	srcDir := filepath.Join(s.mountA1, "inline-cap-src")
	dstDir := filepath.Join(s.mountA2, "inline-cap-dst")
	tree := make(map[string]string, paths)
	listed := make([]string, 0, paths)
	for i := 0; i < paths; i++ {
		name := fmt.Sprintf("f%04d", i)
		tree[name] = "x"
		listed = append(listed, name)
	}
	s.writeTree(srcDir, tree)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-inline-cap",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    string(model.FilterFileList),
		FilterPaths:   listed,
	})
	s.Require().NoError(err, "create inline file_list task")

	final := s.waitCompleted(task.ID, 5*time.Minute)
	s.Assert().Equal(2, final.ShardsTotal, "%d paths must split at the %d-path cap", paths, maxInlineFileListPathsE2E)
	shards := s.listShardsDB(task.ID)
	s.Require().Len(shards, 2)
	lens := []int{len(shards[0].Paths), len(shards[1].Paths)}
	s.Assert().ElementsMatch([]int{maxInlineFileListPathsE2E, 1}, lens,
		"the cap must split %d paths into 5000 + 1", paths)
	for _, shard := range shards {
		s.Assert().False(shard.KnownFiles, "inline paste must keep IncludeRule")
	}
	s.assertCopied(task.ID, dstDir, tree)
}

// maxInlineFileListPathsE2E mirrors internal/api.maxInlineFileListPathsPerShard,
// which is unexported. Keep the two in sync; the unit tests pin the server side.
const maxInlineFileListPathsE2E = 5000
