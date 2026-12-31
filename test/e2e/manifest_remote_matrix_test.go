package e2e

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
)

const (
	plainManifestRemote = "e2e_fs_plain_manifest"
	s3ManifestRemote    = "e2e_s3_manifest"
)

// e2eManifestS3Config 是 S3 用例的 MinIO/S3 连接参数。未设置
// E2E_S3_ENDPOINT 时整个 S3 子集跳过，其他 e2e 用例不受影响；CI/本机要跑
// S3 时给 e2e 容器注入这些环境变量即可。
type e2eManifestS3Config struct {
	Endpoint  string
	AccessKey string
	SecretKey string
	Region    string
	Bucket    string
}

func e2eManifestS3ConfigFromEnv() (e2eManifestS3Config, bool) {
	endpoint := strings.TrimSpace(os.Getenv("E2E_S3_ENDPOINT"))
	if endpoint == "" {
		return e2eManifestS3Config{}, false
	}
	return e2eManifestS3Config{
		Endpoint:  endpoint,
		AccessKey: envOr("E2E_S3_ACCESS_KEY", "minioadmin"),
		SecretKey: envOr("E2E_S3_SECRET_KEY", "minioadmin"),
		Region:    envOr("E2E_S3_REGION", "us-east-1"),
		Bucket:    envOr("E2E_S3_BUCKET", "dataflux-e2e-manifests"),
	}, true
}

func (s *E2ETestSuite) newManifestS3Client(ctx context.Context, cfg e2eManifestS3Config) *s3.Client {
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion(cfg.Region),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, "")),
	)
	s.Require().NoError(err, "load S3 config")
	return s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(cfg.Endpoint)
		o.UsePathStyle = true
		// MinIO/Ceph 对 SDK 默认的 flexible checksum 支持不一致；只在必需时带。
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
}

func (s *E2ETestSuite) ensureManifestS3Bucket(ctx context.Context, client *s3.Client, bucket string) {
	_, headErr := client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(bucket)})
	if headErr == nil {
		return
	}
	_, createErr := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	if createErr != nil {
		msg := createErr.Error()
		if strings.Contains(msg, "BucketAlreadyOwnedByYou") || strings.Contains(msg, "BucketAlreadyExists") {
			return
		}
	}
	s.Require().NoError(createErr, "create S3 bucket %s (HeadBucket error: %v)", bucket, headErr)
}

func (s *E2ETestSuite) putManifestS3Object(ctx context.Context, client *s3.Client, bucket, key string, content []byte) {
	_, err := client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
		Body:   bytes.NewReader(content),
	})
	s.Require().NoError(err, "put S3 object %s/%s", bucket, key)
}

// createRemoteAndWaitConfig creates an rclone-backed remote and waits until
// both suite Workers have actually applied the new config. A pure local remote
// has no rclone config push and must use CreateRemote directly instead.
func (s *E2ETestSuite) createRemoteAndWaitConfig(ctx context.Context, req clients.CreateRemoteRequest) *model.Remote {
	before := map[string]string{}
	for _, id := range []string{s.workerA, s.workerB} {
		worker, err := s.serverClient.GetWorker(ctx, id)
		s.Require().NoError(err, "get worker %s before remote creation", id)
		before[id] = worker.EffectiveConfigVersion
	}
	remote, err := s.serverClient.CreateRemote(ctx, req)
	s.Require().NoError(err, "create remote %s", req.Name)
	s.Require().Eventually(func() bool {
		for _, id := range []string{s.workerA, s.workerB} {
			worker, err := s.serverClient.GetWorker(ctx, id)
			if err != nil {
				return false
			}
			if worker.Status != model.WorkerStatusOnline || worker.HealthState != "healthy" ||
				worker.SchedulingDisabled || worker.PendingConfigVersion != "" ||
				worker.EffectiveConfigVersion == before[id] {
				return false
			}
		}
		return true
	}, 60*time.Second, 200*time.Millisecond, "both Workers should apply the new remote config")
	return remote
}

func (s *E2ETestSuite) createPlainManifestRemote(ctx context.Context) *model.Remote {
	remote, err := s.serverClient.CreateRemote(ctx, clients.CreateRemoteRequest{
		Name:        plainManifestRemote,
		Type:        "local",
		MountPoints: []string{s.mountA1},
		Params:      map[string]string{"dm_region": regionACode},
	})
	s.Require().NoError(err, "create plain local manifest remote")
	return remote
}

func (s *E2ETestSuite) prepareManifestS3(ctx context.Context) (*s3.Client, e2eManifestS3Config, bool) {
	cfg, ok := e2eManifestS3ConfigFromEnv()
	if !ok {
		return nil, cfg, false
	}
	client := s.newManifestS3Client(ctx, cfg)
	s.ensureManifestS3Bucket(ctx, client, cfg.Bucket)
	s.createRemoteAndWaitConfig(ctx, clients.CreateRemoteRequest{
		Name: s3ManifestRemote,
		Type: "s3",
		Params: map[string]string{
			"dm_region":         regionACode,
			"provider":          "Minio",
			"env_auth":          "false",
			"access_key_id":     cfg.AccessKey,
			"secret_access_key": cfg.SecretKey,
			"region":            cfg.Region,
			"endpoint":          cfg.Endpoint,
			"force_path_style":  "true",
			"no_check_bucket":   "true",
			"disable_checksum":  "true",
		},
	})
	return client, cfg, true
}

type manifestRemoteDataset struct {
	name          string
	files         map[string]string
	listed        []string
	filesPerShard int
}

func manifestRemoteDatasets() []manifestRemoteDataset {
	singleFiles := map[string]string{
		"only.txt":     "only file\n",
		"unlisted.txt": "must not copy\n",
	}

	nestedFiles := map[string]string{
		"top.txt":           "top\n",
		"d1/a.txt":          "d1 a\n",
		"d1/deep/b.bin":     strings.Repeat("b", 8<<10),
		"d2/c.txt":          "d2 c\n",
		"d2/sub/d.txt":      "d2 sub d\n",
		"d3/e.txt":          "d3 e\n",
		"skip/unlisted.txt": "must not copy\n",
	}
	nestedListed := []string{
		"top.txt", "d1/a.txt", "d1/deep/b.bin", "d2/c.txt", "d2/sub/d.txt", "d3/e.txt",
	}

	wideFiles := map[string]string{}
	wideListed := make([]string, 0, 32)
	for i := 0; i < 32; i++ {
		rel := fmt.Sprintf("batch-%02d/file-%02d.bin", i%8, i)
		content := fmt.Sprintf("payload-%02d\n", i)
		if i == 31 {
			content = strings.Repeat("L", 64<<10)
		}
		wideFiles[rel] = content
		wideListed = append(wideListed, rel)
	}
	wideFiles["batch-unlisted/ignored.txt"] = "must not copy\n"

	return []manifestRemoteDataset{
		{name: "single", files: singleFiles, listed: []string{"only.txt"}, filesPerShard: 1},
		{name: "nested", files: nestedFiles, listed: nestedListed, filesPerShard: 2},
		{name: "wide", files: wideFiles, listed: wideListed, filesPerShard: 5},
	}
}

func manifestExpectedFiles(ds manifestRemoteDataset) map[string]string {
	expected := make(map[string]string, len(ds.listed))
	for _, rel := range ds.listed {
		expected[rel] = ds.files[rel]
	}
	return expected
}

func (s *E2ETestSuite) writeLocalManifestFile(mountDir, rel string, content []byte) string {
	p := filepath.Join(mountDir, rel)
	s.Require().NoError(os.MkdirAll(filepath.Dir(p), 0o755))
	s.Require().NoError(os.WriteFile(p, content, 0o644))
	return p
}

// manifestFSForBackend writes the manifest into the requested backend and
// returns the DataFlux fs spec the upload endpoint receives.
func (s *E2ETestSuite) manifestFSForBackend(ctx context.Context, backend, caseName, runID string, content []byte, s3Client *s3.Client, s3Cfg e2eManifestS3Config) string {
	switch backend {
	case "local-no-sftp":
		p := s.writeLocalManifestFile(s.mountA1, filepath.Join("manifest-remote-matrix", caseName+".txt"), content)
		return plainManifestRemote + ":" + p
	case "local-sftp":
		p := s.writeLocalManifestFile(s.mountA1, filepath.Join("manifest-remote-matrix", caseName+".txt"), content)
		return remoteA + ":" + p
	case "s3":
		key := fmt.Sprintf("manifest-remote-matrix/%s/%s.txt", runID, caseName)
		s.putManifestS3Object(ctx, s3Client, s3Cfg.Bucket, key, content)
		return s3ManifestRemote + ":" + s3Cfg.Bucket + "/" + key
	default:
		s.Failf("unknown manifest backend", "%s", backend)
		return ""
	}
}

// TestManifestFileRemoteMatrix exercises a remote manifest file stored on
// (1) a local remote without SFTP, (2) a local remote with SFTP, and
// (3) an S3 remote. Each backend runs both the ordinary manifest_mode split
// path and the list-first selection-manifest path, over several datasets.
func (s *E2ETestSuite) TestManifestFileRemoteMatrix() {
	ctx := context.Background()
	plain := s.createPlainManifestRemote(ctx)
	s.T().Logf("plain local manifest remote created: %s", plain.Name)

	s3Client, s3Cfg, s3OK := s.prepareManifestS3(ctx)
	if !s3OK {
		s.T().Log("E2E_S3_ENDPOINT is not set; skipping S3 manifest-file cases")
	}

	backends := []string{"local-no-sftp", "local-sftp"}
	if s3OK {
		backends = append(backends, "s3")
	}
	runID := fmt.Sprintf("%d", time.Now().UnixNano())

	for _, backend := range backends {
		for _, mode := range []string{"manifest_mode", "list_first"} {
			for _, ds := range manifestRemoteDatasets() {
				backend, mode, ds := backend, mode, ds
				s.Run(backend+"/"+mode+"/"+ds.name, func() {
					caseName := fmt.Sprintf("matrix-%s-%s-%s", backend, mode, ds.name)
					srcDir := filepath.Join(s.mountA1, caseName+"-src")
					dstDir := filepath.Join(s.mountA2, caseName+"-dst")
					s.writeTree(srcDir, ds.files)

					manifest := []byte(strings.Join(ds.listed, "\n") + "\n")
					manifestFS := s.manifestFSForBackend(ctx, backend, caseName, runID, manifest, s3Client, s3Cfg)

					req := clients.CreateTaskRequest{
						Name:          "e2e-" + caseName,
						SourceFS:      remoteA + ":" + srcDir,
						DestinationFS: remoteA + ":" + dstDir,
						FilterType:    "file_list",
						ManifestMode:  true,
						FilesPerShard: ds.filesPerShard,
					}
					if mode == "list_first" {
						req.ListFirstCopy = true
					}
					task, err := s.serverClient.CreateTask(ctx, req)
					s.Require().NoError(err, "create %s task", caseName)
					s.Require().Equal(model.TaskStatusImporting, task.Status,
						"%s: manifest task must wait for upload", caseName)

					status, body := s.serverClient.UploadPathsFileFromRemote(ctx, task.ID, "file_list", manifestFS)
					s.Require().Equal(http.StatusAccepted, status,
						"%s: upload remote manifest (%s), body=%s", caseName, manifestFS, body)

					done := s.waitCompleted(task.ID, 2*time.Minute)
					prefix := strings.TrimRight(s.manifestDirA, "/") + "/"
					for _, shard := range s.listShardsDB(task.ID) {
						s.Assert().True(strings.HasPrefix(shard.ManifestPath, prefix),
							"%s: manifest shard %s path %q must be under %q", caseName, shard.ID, shard.ManifestPath, s.manifestDirA)
					}
					s.Assert().Equal(s.workerA, done.ManifestProducerWorkerID, "%s: producer", caseName)
					s.Assert().Equal(len(ds.listed), done.ManifestLines,
						"%s: manifest line count", caseName)
					s.Assert().Equal(mode == "list_first", done.ListFirstCopy,
						"%s: list_first_copy flag", caseName)
					s.assertCopied(task.ID, dstDir, manifestExpectedFiles(ds))
					s.assertShardsConsistent(task.ID)
					s.assertAllShardsLocal(task.ID)
				})
			}
		}
	}
}

// agentLogEntryForTask returns the last Agent log line for message/taskID.
// Used for worker-side routing assertions that the Server log alone cannot
// prove (for example the SFTP manifest source actually handed to the Agent).
func (s *E2ETestSuite) agentLogEntryForTask(taskID, message string) (structuredLogEntry, bool) {
	var found structuredLogEntry
	for _, handle := range s.agentHandles {
		logs, err := handle.GetLogs()
		if err != nil {
			continue
		}
		for _, entry := range parseStructuredLogs(logs) {
			if entry.message() == message && entry.stringField("task_id") == taskID {
				found = entry
			}
		}
	}
	return found, found != nil
}

// serverLogEntryWhere finds the last Server log entry for message whose fields
// satisfy match. Some manifest-transport logs are emitted with a detached
// context (no task_id), so the unique source path is the correlation key.
func (s *E2ETestSuite) serverLogEntryWhere(message string, match func(structuredLogEntry) bool) (structuredLogEntry, bool) {
	logs, err := s.serverHandle.GetLogs()
	if err != nil {
		return nil, false
	}
	var found structuredLogEntry
	for _, entry := range parseStructuredLogs(logs) {
		if entry.message() == message && match(entry) {
			found = entry
		}
	}
	return found, found != nil
}

// agentLogEntryForManifestCopy finds the Worker's RC copyfile log for a
// specific manifest filename and remote, proving the manifest actually
// travelled over the network instead of being read as a shared local path.
func (s *E2ETestSuite) agentLogEntryForManifestCopy(remoteName, fileBase string) (structuredLogEntry, bool) {
	for _, handle := range s.agentHandles {
		logs, err := handle.GetLogs()
		if err != nil {
			continue
		}
		for _, entry := range parseStructuredLogs(logs) {
			if entry.message() != "inventory RC copyfile start" {
				continue
			}
			if entry.stringField("src_remote") == fileBase &&
				strings.HasPrefix(entry.stringField("src_fs"), remoteName+":") {
				return entry, true
			}
		}
	}
	return nil, false
}

// TestManifestFileSFTPFallback is the regression test for problem A: a
// manifest stored on an SFTP-enabled local remote must be consumed over its
// SFTP transport when the remote's region has no schedulable Worker. The two
// suite Workers share the host filesystem, so task success alone would not
// catch the old cross-region local-path bug; assert the Server routing log and
// the Agent's network manifest source as well.
func (s *E2ETestSuite) TestManifestFileSFTPFallback() {
	ctx := context.Background()
	worker, err := s.serverClient.SetWorkerSchedulingDisabled(ctx, s.workerB, true)
	s.Require().NoError(err, "disable worker-b scheduling")
	s.Require().True(worker.SchedulingDisabled)
	s.T().Cleanup(func() {
		// Assert, not Require: Cleanup must not call FailNow.
		_, err := s.serverClient.SetWorkerSchedulingDisabled(context.Background(), s.workerB, false)
		s.Assert().NoError(err, "re-enable worker-b scheduling")
		s.Assert().NoError(
			s.serverClient.WaitForWorkerSchedulable(context.Background(), s.workerB, 30*time.Second),
			"worker-b should become schedulable again",
		)
	})

	for _, mode := range []string{"manifest_mode", "list_first"} {
		for _, ds := range manifestRemoteDatasets() {
			mode, ds := mode, ds
			s.Run(mode+"/"+ds.name, func() {
				caseName := fmt.Sprintf("sftp-fallback-%s-%s", mode, ds.name)
				srcDir := filepath.Join(s.mountA1, caseName+"-src")
				dstDir := filepath.Join(s.mountA2, caseName+"-dst")
				s.writeTree(srcDir, ds.files)

				manifest := []byte(strings.Join(ds.listed, "\n") + "\n")
				manifestFile := caseName + ".txt"
				manifestPath := s.writeLocalManifestFile(s.mountB, filepath.Join("manifest-remote-sftp-fallback", manifestFile), manifest)
				manifestFS := remoteB + ":" + manifestPath

				req := clients.CreateTaskRequest{
					Name:          "e2e-" + caseName,
					SourceFS:      remoteA + ":" + srcDir,
					DestinationFS: remoteA + ":" + dstDir,
					FilterType:    "file_list",
					ManifestMode:  true,
					FilesPerShard: ds.filesPerShard,
				}
				if mode == "list_first" {
					req.ListFirstCopy = true
				}
				task, err := s.serverClient.CreateTask(ctx, req)
				s.Require().NoError(err, "create %s task", caseName)
				s.Require().Equal(model.TaskStatusImporting, task.Status)

				status, body := s.serverClient.UploadPathsFileFromRemote(ctx, task.ID, "file_list", manifestFS)
				s.Require().Equal(http.StatusAccepted, status,
					"%s: upload remote manifest, body=%s", caseName, body)

				done := s.waitCompleted(task.ID, 2*time.Minute)
				s.Assert().Equal(len(ds.listed), done.ManifestLines)
				s.assertCopied(task.ID, dstDir, manifestExpectedFiles(ds))
				s.assertShardsConsistent(task.ID)
				s.assertAllShardsLocal(task.ID)

				if mode == "manifest_mode" {
					entry, ok := s.serverLogEntry(task.ID, "manifest split: no worker in the manifest region; using SFTP transport")
					s.Require().True(ok, "manifest split must record SFTP fallback for %s", task.ID)
					s.Assert().Equal(regionBCode, entry.stringField("manifest_region"))
					s.Assert().False(s.serverLogHasMessage(task.ID, "manifest split: using local path"),
						"cross-region manifest split must not use the local path")

					splitEntry, ok := s.agentLogEntryForTask(task.ID, "manifest split materialize start")
					s.Require().True(ok, "Agent log should show the manifest split materialize")
					s.Assert().True(strings.HasPrefix(splitEntry.stringField("source"), remoteB+":"),
						"split source should be the SFTP spec, got %q", splitEntry.stringField("source"))
				} else {
					entry, ok := s.serverLogEntryWhere("manifest transport: local source converted",
						func(entry structuredLogEntry) bool {
							return entry.stringField("region") == regionBCode &&
								strings.Contains(entry.stringField("source"), manifestFile)
						})
					s.Require().True(ok, "list-first selection manifest must be converted to SFTP transport")
					s.Assert().Contains(entry.stringField("source"), remoteB+":",
						"converted source should name the SFTP remote")
				}

				_, ok := s.agentLogEntryForManifestCopy(remoteB, manifestFile)
				s.Require().True(ok,
					"Agent must materialize %s over %s SFTP, not read a bare local path", manifestFile, remoteB)
			})
		}
	}
}

// TestManifestFilePinnedWorkerSFTPFallback mirrors the production incident:
// the manifest lives on a local+sftp remote in region-b, but the task pins
// its workers to region-a. With no pinned worker in region-b, the split must
// fall back to the manifest remote's SFTP transport instead of handing the
// region-b mount path to a region-a worker. The unpinned control in the same
// test shows the previous same-region local fast path still works.
func (s *E2ETestSuite) TestManifestFilePinnedWorkerSFTPFallback() {
	ctx := context.Background()
	// The unpinned control can be scheduled destination-local in region-a,
	// which makes the region-b shard manifest cross the region boundary. The
	// real production worker_dir already lives below the SFTP remote's mount;
	// the e2e workdir does not, so expose worker-b's sync workdir to workers
	// through an SFTP-enabled local remote to reproduce that topology.
	stageDir := filepath.Join(s.env.WorkDir(), "agents", s.workerB)
	sftp := sftpConfigFromEnv()
	s.createRemoteAndWaitConfig(ctx, clients.CreateRemoteRequest{
		Name:        "e2e_manifest_stage_b",
		Type:        "local",
		MountPoints: []string{stageDir},
		Params: map[string]string{
			"dm_region":    regionBCode,
			"sftp_enabled": "true",
			"host":         sftp.host,
			"user":         sftp.user,
			"port":         sftp.port,
			"key_file":     sftp.keyFile,
		},
	})

	ds := manifestRemoteDatasets()[1] // nested: 6 files, 3 shards
	for _, tc := range []struct {
		name         string
		pinned       []string
		producer     string
		wantFallback bool
	}{
		{name: "pinned-to-region-a-worker", pinned: []string{s.workerA}, producer: s.workerA, wantFallback: true},
		{name: "unpinned-region-b-local", producer: s.workerB, wantFallback: false},
	} {
		tc := tc
		s.Run(tc.name, func() {
			caseName := "pinned-manifest-" + tc.name
			srcDir := filepath.Join(s.mountB, caseName+"-src")
			dstDir := filepath.Join(s.mountA2, caseName+"-dst")
			s.writeTree(srcDir, ds.files)

			manifest := []byte(strings.Join(ds.listed, "\n") + "\n")
			manifestPath := s.writeLocalManifestFile(s.mountB, filepath.Join("manifest-pinned-sftp-fallback", caseName+".txt"), manifest)
			manifestFS := remoteB + ":" + manifestPath

			task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
				Name:          "e2e-" + caseName,
				SourceFS:      remoteB + ":" + srcDir,
				DestinationFS: remoteA + ":" + dstDir,
				FilterType:    "file_list",
				ManifestMode:  true,
				FilesPerShard: ds.filesPerShard,
				PinnedWorkers: tc.pinned,
			})
			s.Require().NoError(err, "create %s task", caseName)
			s.Require().Equal(model.TaskStatusImporting, task.Status)

			status, body := s.serverClient.UploadPathsFileFromRemote(ctx, task.ID, "file_list", manifestFS)
			s.Require().Equal(http.StatusAccepted, status,
				"%s: upload remote manifest, body=%s", caseName, body)

			done := s.waitCompleted(task.ID, 2*time.Minute)
			s.Assert().Equal(len(ds.listed), done.ManifestLines)
			s.Assert().Equal(tc.producer, done.ManifestProducerWorkerID,
				"%s: manifest producer Worker", caseName)
			s.assertCopied(task.ID, dstDir, manifestExpectedFiles(ds))

			if tc.wantFallback {
				entry, ok := s.serverLogEntry(task.ID, "manifest split: no worker in the manifest region; using SFTP transport")
				s.Require().True(ok, "pinned cross-region split must record SFTP fallback")
				s.Assert().Equal(regionBCode, entry.stringField("manifest_region"))
				s.Assert().False(s.serverLogHasMessage(task.ID, "manifest split: using local path"),
					"pinned cross-region split must not use the local path")
				splitEntry, ok := s.agentLogEntryForTask(task.ID, "manifest split materialize start")
				s.Require().True(ok, "Agent log should show the manifest split materialize")
				s.Assert().True(strings.HasPrefix(splitEntry.stringField("source"), remoteB+":"),
					"split source should be the SFTP spec, got %q", splitEntry.stringField("source"))
				s.assertAllShardsPinnedTo(task.ID, s.workerA)
				s.assertAllShardsSFTP(task.ID)
			} else {
				entry, ok := s.serverLogEntry(task.ID, "manifest split: using local path")
				s.Require().True(ok, "unpinned same-region split should use the local path")
				s.Assert().Equal(regionBCode, entry.stringField("region"))
				s.Assert().False(s.serverLogHasMessage(task.ID, "manifest split: no worker in the manifest region; using SFTP transport"))
			}
		})
	}
}
