package api

import (
	"bytes"
	"context"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/config"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// Inline file_list keeps IncludeRule, so it is capped per shard: 5,000 paths
// is 10,000 rules, below the 26,806-rule incident. The cap must win over the
// capacity planner (which returns a bigger files_per_shard for small files).
func TestDoScanFileListCapsShardSize(t *testing.T) {
	const paths = maxInlineFileListPathsPerShard*2 + 1
	entries := make([]string, paths)
	for i := range entries {
		entries[i] = "a"
	}
	task := &model.Task{
		ID: "task-inline-cap", Status: model.TaskStatusRunning,
		FilterType: model.FilterFileList, FilterPaths: entries,
	}
	st := store.NewMemory()
	require.NoError(t, st.CreateTask(task))
	srv := &Server{Store: st, Hub: NewEventHub(nil, "")}

	_, err := srv.doScanFileList(context.Background(), task)
	require.NoError(t, err)
	shards := st.ListShardsByTask(task.ID)
	require.NotEmpty(t, shards)
	for _, shard := range shards {
		require.LessOrEqual(t, len(shard.Paths), maxInlineFileListPathsPerShard, "shard %s", shard.ID)
	}
}

// The cap must also win over the capacity planner, which raises batchSize when
// it returns >0 (small files would otherwise pack tens of thousands per shard).
func TestDoScanFileListCapWinsOverCapacityPlanner(t *testing.T) {
	const paths = maxInlineFileListPathsPerShard*2 + 1
	entries := make([]string, paths)
	for i := range entries {
		entries[i] = "a"
	}
	task := &model.Task{
		ID: "task-inline-cap-planner", Status: model.TaskStatusRunning,
		FilterType: model.FilterFileList, CapacitySharding: true, FilterPaths: entries,
		SourceFS: "srcs3:dataset",
	}
	srv := newSmartShardTestServer(t, task, hundredBytesPerFile)
	// 100 bytes/file and an 800 KB target make the planner want ~5,001 paths per
	// shard; without the cap this would produce two shards, not three.
	srv.SetSmartShardSettings(config.SmartShardSettings{
		Enabled: true, MinFiles: 2, TargetBytesPerShard: 800_000,
		MaxShards: 100, SampleSize: 2048, MeasureTimeout: 5_000_000_000,
	})

	_, err := srv.doScanFileList(context.Background(), task)
	require.NoError(t, err)
	shards := srv.Store.ListShardsByTask(task.ID)
	require.Len(t, shards, 3, "cap must split 10,001 paths into 5000/5000/1")
	for _, shard := range shards {
		require.LessOrEqual(t, len(shard.Paths), maxInlineFileListPathsPerShard, "shard %s", shard.ID)
	}
}

// Uploaded file_list rejects links/min_age at creation: KnownFiles would fall
// back to IncludeRule on the Agent and bring the 2N-rule incident back.
func TestCreateRejectsLinksAndMinAgeForUploadedFileList(t *testing.T) {
	cases := []struct {
		name string
		body map[string]any
	}{
		{"links", map[string]any{"links": true}},
		{"min_age_days", map[string]any{"min_age_days": 30}},
		{"min_age_date", map[string]any{"min_age_date": "2025-01-01T00:00:00Z"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := store.NewMemory()
			createSplitRemote(t, st)
			registerSplitWorker(t, st, "worker-a", "region-a")
			server := NewServer(st, scheduler.New(st), nil, nil, nil)
			body := map[string]any{
				"name": "uploaded-filelist", "source_fs": "localbox-sftp:input",
				"destination_fs": "localbox-sftp:output", "filter_type": "file_list",
				"manifest_mode": true,
			}
			for k, v := range tc.body {
				body[k] = v
			}
			raw, err := json.Marshal(body)
			require.NoError(t, err)
			request := httptest.NewRequest(http.MethodPost, "/api/tasks/sync", bytes.NewReader(raw))
			request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
			recorder := httptest.NewRecorder()
			server.Routes().ServeHTTP(recorder, request)
			require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
			require.Contains(t, recorder.Body.String(), "file_list does not support")
		})
	}
}

// Inline paste keeps IncludeRule and may still combine file_list with min_age.
func TestCreateAllowsMinAgeForInlineFileList(t *testing.T) {
	st := store.NewMemory()
	createSplitRemote(t, st)
	registerSplitWorker(t, st, "worker-a", "region-a")
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	raw, err := json.Marshal(map[string]any{
		"name": "inline-filelist", "source_fs": "localbox-sftp:input",
		"destination_fs": "localbox-sftp:output", "filter_type": "file_list",
		"filter_paths": []string{"a.txt"}, "min_age_days": 30,
	})
	require.NoError(t, err)
	request := httptest.NewRequest(http.MethodPost, "/api/tasks/sync", bytes.NewReader(raw))
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()
	server.Routes().ServeHTTP(recorder, request)
	require.Equal(t, http.StatusCreated, recorder.Code, recorder.Body.String())
}

// The upload validates the type the manifest actually carries, which can
// differ from the filter_type declared at creation. A task created as dir_list
// may legally carry min_age, but uploading a file_list for it must still be
// rejected: that shard would be marked KnownFiles and the Agent would fall back
// to IncludeRule because of min_age. Create-time validation cannot see this.
func TestUploadFileListRejectsMinAgeDeclaredAsDirList(t *testing.T) {
	st := store.NewMemory()
	createSplitRemote(t, st)
	registerSplitWorker(t, st, "worker-a", "region-a")
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.UploadTempDir = t.TempDir()

	body, err := json.Marshal(map[string]any{
		"name":           "declared-dirlist",
		"source_fs":      "localbox-sftp:input",
		"destination_fs": "localbox-sftp:output",
		"filter_type":    "dir_list",
		"manifest_mode":  true,
		"min_age_days":   30,
	})
	require.NoError(t, err)
	request := httptest.NewRequest(http.MethodPost, "/api/tasks/sync", bytes.NewReader(body))
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()
	server.Routes().ServeHTTP(recorder, request)
	require.Equal(t, http.StatusCreated, recorder.Code, recorder.Body.String())
	var task model.Task
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &task))

	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	require.NoError(t, writer.WriteField("list_type", "file_list"))
	part, err := writer.CreateFormFile("file", "paths.txt")
	require.NoError(t, err)
	_, err = part.Write([]byte("a.txt\n"))
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	upload := httptest.NewRequest(http.MethodPost, "/api/tasks/"+task.ID+"/paths-file", &buf)
	upload.SetPathValue("id", task.ID)
	upload.Header.Set("Content-Type", writer.FormDataContentType())
	upload = upload.WithContext(auth.WithUser(upload.Context(), &auth.User{Username: "alice"}))
	uploadRecorder := httptest.NewRecorder()
	server.handleUploadPathsFile(uploadRecorder, upload)
	require.Equal(t, http.StatusBadRequest, uploadRecorder.Code, uploadRecorder.Body.String())
	require.Contains(t, uploadRecorder.Body.String(), "file_list does not support min_age")
}

// planSingleFileSource rewrites an all/dir_list task whose source is actually
// one file into file_list. It bypasses creation-time validation by design: a
// single path costs two rules even when min_age keeps IncludeRule, so the task
// must keep running instead of being rejected.
func TestPlanSingleFileSourceKeepsMinAge(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-single-file", Status: model.TaskStatusPending,
		FilterType: model.FilterDirList, FilterPaths: []string{"dir"},
		SourceFS: "mob:/data/one.txt", DestinationFS: "dst:/out/one.txt",
		MinAgeDays: 30,
	}
	require.NoError(t, st.CreateTask(task))
	srv := &Server{Store: st}

	require.NoError(t, srv.planSingleFileSource(context.Background(), task))
	require.Equal(t, model.FilterFileList, task.FilterType)
	require.Equal(t, []string{"mob:/data/one.txt"}, task.FilterPaths)
	require.Equal(t, 30, task.MinAgeDays, "single-file exception must not be rejected")
}

// The destination-parent rewrite for a single-file source must leave the S3
// directory explicit. If that parent shares its name with an object, an
// unslashed destination makes rclone resolve the object and reject the copy.
func TestPlanSingleFileSourceMarksS3DestinationDirectory(t *testing.T) {
	st := store.NewMemory()
	require.NoError(t, st.CreateRemote(&model.Remote{ID: "remote-dst", Name: "dst", Type: "s3"}))
	task := &model.Task{
		ID: "task-s3-destination", Status: model.TaskStatusPending,
		FilterType: model.FilterAll,
		SourceFS:   "srcs3:bucket/input/a.pkl", DestinationFS: "dst:bucket/usertmp/a.pkl",
	}
	require.NoError(t, st.CreateTask(task))
	srv := &Server{Store: st}
	require.NoError(t, srv.planSingleFileSource(context.Background(), task))
	require.Equal(t, "dst:bucket/usertmp/", task.DestinationFS)
}
