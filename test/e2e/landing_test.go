package e2e

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
)

const landingS3Remote = "e2e_s3_landing"

func priorityPtr(value int) *int { return &value }

// landingS3RemoteParams 返回 landing 目标端 S3 remote 的参数。与
// manifest_remote_matrix_test.go 的 S3 用例保持一致；未配置 E2E_S3_ENDPOINT
// 时给一个不会真正访问的默认端点，建 remote / 建任务都不需要连通性。
func landingS3RemoteParams(cfg e2eManifestS3Config) map[string]string {
	endpoint := cfg.Endpoint
	if endpoint == "" {
		endpoint = "http://127.0.0.1:9000"
	}
	accessKey := cfg.AccessKey
	if accessKey == "" {
		accessKey = "minioadmin"
	}
	secretKey := cfg.SecretKey
	if secretKey == "" {
		secretKey = "minioadmin"
	}
	region := cfg.Region
	if region == "" {
		region = "us-east-1"
	}
	return map[string]string{
		"dm_region":         regionACode,
		"provider":          "Minio",
		"env_auth":          "false",
		"access_key_id":     accessKey,
		"secret_access_key": secretKey,
		"region":            region,
		"endpoint":          endpoint,
		"force_path_style":  "true",
		"no_check_bucket":   "true",
		"disable_checksum":  "true",
	}
}

// prepareLandingS3Remote 建 landing 目标端 S3 remote，并在用例结束时删除。
// 建/推 S3 remote 不访问端点，因此不依赖 MinIO 是否运行。
func (s *E2ETestSuite) prepareLandingS3Remote(ctx context.Context, cfg e2eManifestS3Config) *model.Remote {
	before := map[string]string{}
	for _, id := range []string{s.workerA, s.workerB} {
		worker, err := s.serverClient.GetWorker(ctx, id)
		s.Require().NoError(err, "get worker %s before remote creation", id)
		before[id] = worker.EffectiveConfigVersion
	}
	remote, err := s.serverClient.CreateRemote(ctx, clients.CreateRemoteRequest{
		Name:   landingS3Remote,
		Type:   "s3",
		Params: landingS3RemoteParams(cfg),
	})
	s.Require().NoError(err, "create landing S3 remote")
	// CreateRemote 一旦成功就必须注册清理：如果下面等待两个工作节点应用配置失败，
	// createRemoteAndWaitConfig 会直接中止用例，固定名的 e2e_s3_landing 会残留，
	// 让下一次运行 409。
	s.T().Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		s.Eventually(func() bool {
			code, body := s.serverClient.DeleteRemote(cleanupCtx, remote.ID)
			if code == http.StatusNoContent || code == http.StatusNotFound {
				return true
			}
			s.T().Logf("delete landing S3 remote retry: status=%d body=%s", code, body)
			return false
		}, 30*time.Second, time.Second, "landing S3 remote should be deleted")
	})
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
	}, 60*time.Second, 200*time.Millisecond, "both Workers should apply the landing S3 remote config")
	return remote
}

// deleteTaskOnCleanup 删除用例创建的任务，避免 importing 任务残留影响后续用例。
// 删除是异步的，必须等任务真的消失再让 remote 清理继续，否则 remote 会因仍被
// 任务引用而 409，留下 e2e_s3_landing 影响下一次运行。
func (s *E2ETestSuite) deleteTaskOnCleanup(taskID string) {
	s.T().Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if code, err := s.serverClient.DeleteTask(cleanupCtx, taskID); err != nil {
			s.T().Logf("delete task %s on cleanup: status=%d err=%v", taskID, code, err)
			s.Require().NoError(err, "delete task %s on cleanup", taskID)
		}
		s.Eventually(func() bool {
			_, err := s.serverClient.GetTask(cleanupCtx, taskID)
			return err != nil
		}, 20*time.Second, 500*time.Millisecond, "task %s should be gone before remote cleanup", taskID)
	})
}

// landingS3Tree 校验 S3 目标端恰好是期望的文件树，且内容逐字节一致。
func (s *E2ETestSuite) landingS3Tree(ctx context.Context, client *s3.Client, bucket, keyPrefix string, files map[string]string) {
	got := map[string]string{}
	paginator := s3.NewListObjectsV2Paginator(client, &s3.ListObjectsV2Input{
		Bucket: aws.String(bucket),
		Prefix: aws.String(keyPrefix),
	})
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		s.Require().NoError(err, "list S3 objects under %s/%s", bucket, keyPrefix)
		for _, obj := range page.Contents {
			key := strings.TrimPrefix(*obj.Key, keyPrefix)
			if key == "" || strings.HasSuffix(key, "/") {
				continue // 目录占位对象
			}
			out, err := client.GetObject(ctx, &s3.GetObjectInput{
				Bucket: aws.String(bucket),
				Key:    aws.String(*obj.Key),
			})
			s.Require().NoError(err, "get S3 object %s", *obj.Key)
			data, err := io.ReadAll(out.Body)
			out.Body.Close()
			s.Require().NoError(err, "read S3 object %s", *obj.Key)
			got[key] = string(data)
		}
	}
	s.Assert().Len(got, len(files), "S3 destination file count")
	for rel, want := range files {
		s.Assert().Equal(want, got[rel], "S3 object content for %s", rel)
	}
}

// TestLandingTaskDefaultPriorityAndS3Copy 覆盖 landing 任务的新建默认优先级，
// 并在提供 E2E_S3_ENDPOINT 时跑一次真实的 本地 → S3 搬运。
//
//  1. 省略 priority 创建 landing 任务 → 默认 -1（低），显式 0 原样保留；sync 省略
//     仍是 0。用 manifest_mode 让任务停在 importing，不派发、不访问 S3。
//  2. 有 E2E_S3_ENDPOINT：建桶，跑真实 landing 拷贝，断言 completed、默认 priority
//     为 -1、分片全部 source_local、任务统计与 S3 对象内容一致。
func (s *E2ETestSuite) TestLandingTaskDefaultPriorityAndS3Copy() {
	ctx := context.Background()
	cfg, s3Available := e2eManifestS3ConfigFromEnv()
	s.prepareLandingS3Remote(ctx, cfg)

	srcDir := filepath.Join(s.mountA1, "landing-priority-src")
	s.writeTree(srcDir, map[string]string{
		"a.txt":          "landing a\n",
		"sub/b.txt":      "landing b\n",
		"sub/deep/c.bin": "landing c\n",
	})

	// 1. 省略 priority：landing 默认低，manifest_mode 让任务停在 importing。
	defaulted, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		TaskType:      "landing",
		Name:          "e2e-landing-default-priority",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: landingS3Remote + ":dataflux-e2e-landing/priority-default",
		FilterType:    string(model.FilterFileList),
		ManifestMode:  true,
	})
	s.Require().NoError(err, "create landing task without priority")
	s.deleteTaskOnCleanup(defaulted.ID)
	s.Assert().Equal(model.TaskTypeLanding, defaulted.TaskType)
	s.Assert().Equal(model.TaskStatusImporting, defaulted.Status)
	s.Assert().Equal(model.PriorityLow, defaulted.Priority,
		"landing must default to the low priority so it cannot starve sync")

	// 显式 0（普通）必须原样保留，不能被类型默认值覆盖。
	explicit, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		TaskType:      "landing",
		Name:          "e2e-landing-explicit-normal-priority",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: landingS3Remote + ":dataflux-e2e-landing/priority-explicit",
		FilterType:    string(model.FilterFileList),
		ManifestMode:  true,
		Priority:      priorityPtr(0),
	})
	s.Require().NoError(err, "create landing task with explicit priority 0")
	s.deleteTaskOnCleanup(explicit.ID)
	s.Assert().Equal(model.PriorityDefault, explicit.Priority, "explicit 0 must be kept")

	// 对照：sync 省略 priority 仍是 0。
	syncTask, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-sync-default-priority",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + filepath.Join(s.mountA2, "sync-default-priority-dst"),
		FilterType:    string(model.FilterFileList),
		ManifestMode:  true,
	})
	s.Require().NoError(err, "create sync task without priority")
	s.deleteTaskOnCleanup(syncTask.ID)
	s.Assert().Equal(model.PriorityDefault, syncTask.Priority, "sync keeps the default priority 0")

	if !s3Available {
		s.T().Log("E2E_S3_ENDPOINT is not set; skipping the real landing copy case")
		return
	}

	// 2. 真实搬运：本地文件系统 → S3。bucket 与 manifest 用例隔离。
	client := s.newManifestS3Client(ctx, cfg)
	bucket := cfg.Bucket + "-landing"
	s.ensureManifestS3Bucket(ctx, client, bucket)
	keyPrefix := fmt.Sprintf("landing-copy/%d/", time.Now().UnixNano())

	copyTask, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		TaskType:      "landing",
		Name:          "e2e-landing-local-to-s3",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: landingS3Remote + ":" + bucket + "/" + strings.TrimSuffix(keyPrefix, "/"),
	})
	s.Require().NoError(err, "create landing copy task")
	s.deleteTaskOnCleanup(copyTask.ID)

	s.waitCompleted(copyTask.ID, 2*time.Minute)
	final, err := s.serverClient.GetTask(ctx, copyTask.ID)
	s.Require().NoError(err, "get landing copy task")
	s.Assert().Equal(model.TaskTypeLanding, final.TaskType)
	s.Assert().Equal(model.PriorityLow, final.Priority, "real landing copy keeps the low default priority")

	s.assertShardsConsistent(copyTask.ID)
	s.assertAllShardsSourceLocal(copyTask.ID)
	s.assertTransferStats(copyTask.ID, map[string]string{
		"a.txt":          "landing a\n",
		"sub/b.txt":      "landing b\n",
		"sub/deep/c.bin": "landing c\n",
	})
	s.landingS3Tree(ctx, client, bucket, keyPrefix, map[string]string{
		"a.txt":          "landing a\n",
		"sub/b.txt":      "landing b\n",
		"sub/deep/c.bin": "landing c\n",
	})
}
