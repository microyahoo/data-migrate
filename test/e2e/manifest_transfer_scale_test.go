package e2e

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
)

func (s *E2ETestSuite) TestManifestTransferScale() {
	s.checkManifestTransferScale("local", remoteA, s.mountA2, false, false)
}

func (s *E2ETestSuite) TestManifestTransferScaleCrossRegion() {
	s.checkManifestTransferScale("sftp", remoteB, s.mountB, false, false)
}

func (s *E2ETestSuite) TestManifestTransferScaleRemoteList() {
	s.checkManifestTransferScale("remote-list", remoteA, s.mountA2, true, false)
}

func (s *E2ETestSuite) TestManifestTransferScaleRemoteListCrossRegion() {
	s.checkManifestTransferScale("remote-list-sftp", remoteB, s.mountB, true, false)
}

func (s *E2ETestSuite) TestManifestTransferScaleRestart() {
	if os.Getenv("E2E_INDEPENDENT_RCD") != "true" {
		s.T().Skip("requires an independently running rcd")
	}
	s.checkManifestTransferScale("restart-sftp", remoteB, s.mountB, true, true)
}

func (s *E2ETestSuite) checkManifestTransferScale(label, dstRemote, dstMount string, remoteList, restart bool) {
	if os.Getenv("RUN_MANIFEST_TRANSFER_SCALE") != "true" {
		s.T().Skip("set RUN_MANIFEST_TRANSFER_SCALE=true to transfer 100,000 nonempty files")
	}
	ctx := context.Background()
	const count, perShard = 100_000, 5_000
	src := filepath.Join(s.mountA1, "manifest-scale-src-"+label)
	dst := filepath.Join(dstMount, "manifest-scale-dst-"+label)
	files := make(map[string]string, count)
	var manifest bytes.Buffer
	for i := 0; i < count; i++ {
		rel := fmt.Sprintf("batch-%03d/camera-front-left-sequence-frame-%06d.bin", i%100, i)
		files[rel] = fmt.Sprintf("frame %06d\n", i)
		fmt.Fprintln(&manifest, rel)
	}
	s.Require().Greater(manifest.Len(), 4<<20)
	s.writeTree(src, files)
	s.Require().NoError(os.WriteFile(filepath.Join(src, "unlisted"), []byte("excluded"), 0644))
	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name: "e2e-manifest-scale-" + label, SourceFS: remoteA + ":" + src, DestinationFS: dstRemote + ":" + dst,
		FilterType: "file_list", ManifestMode: true, FilesPerShard: perShard, OmitShardLimit: restart,
	})
	s.Require().NoError(err)
	s.Require().Equal(model.TaskStatusImporting, task.Status)
	start := time.Now()
	var status int
	var body string
	if remoteList {
		listPath := filepath.Join(s.mountA1, "frames.txt")
		s.Require().NoError(os.WriteFile(listPath, manifest.Bytes(), 0644))
		status, body = s.serverClient.UploadPathsFileFromRemote(ctx, task.ID, "file_list", remoteA+":"+listPath)
	} else {
		status, body = s.serverClient.UploadPathsFile(ctx, task.ID, "file_list", "frames.txt", manifest.Bytes())
	}
	s.Require().Equal(http.StatusAccepted, status, "%s", body)
	var verifyRecovery func()
	if restart {
		verifyRecovery = s.crashManifestWorker(ctx, task.ID)
	}
	done := s.waitCompleted(task.ID, 30*time.Minute)
	s.T().Logf("task=%s manifest_bytes=%d upload_to_completion=%s", task.ID, manifest.Len(), time.Since(start))
	s.Require().Equal(count, done.ManifestLines)
	// All generated path lines have equal length. Uploaded paths also observe
	// the inline byte budget, while Worker-side split manifests use line counts.
	shardSize := perShard
	if !remoteList {
		shardSize = min(perShard, max(1, e2eInlineBatchBytes/(manifest.Len()/count)))
	}
	s.Require().Equal((count+shardSize-1)/shardSize, done.ShardsTotal)
	s.assertShardsConsistent(task.ID)
	for _, shard := range s.listShardsDB(task.ID) {
		s.Require().Positive(shard.FilesDone)
		s.Require().LessOrEqual(shard.FilesDone, int64(shardSize))
		if remoteList {
			s.Require().NotEmpty(shard.ManifestPath)
		}
	}
	if dstRemote == remoteA {
		s.assertAllShardsLocal(task.ID)
	} else {
		s.assertAllShardsSFTP(task.ID)
	}
	actual, others, err := scanTree(dst)
	s.Require().NoError(err)
	s.Require().Empty(others)
	s.Require().Len(actual, count)
	for rel, want := range files {
		got, err := os.ReadFile(filepath.Join(dst, rel))
		if err != nil || string(got) != want {
			s.T().Fatalf("file %s: got %q, want %q, error %v", rel, got, want, err)
		}
	}
	s.assertAbsent(dst, "unlisted")
	if verifyRecovery != nil {
		verifyRecovery()
	}
	s.assertTransferStats(task.ID, files)
	for _, workerID := range []string{s.workerA, s.workerB} {
		worker, err := s.serverClient.GetWorker(ctx, workerID)
		s.Require().NoError(err)
		s.Require().Zero(worker.ActiveShards)
		if os.Getenv("E2E_INDEPENDENT_RCD") == "true" {
			s.Require().Contains(worker.AgentCapabilities, agentcontract.IndependentRCDCapability)
		}
	}
}

// Capture the running assignment before killing only its Agent. At completion,
// compare the persisted terminal receipt to the original daemon and job.
func (s *E2ETestSuite) crashManifestWorker(ctx context.Context, taskID string) func() {
	db, err := sql.Open("pgx", s.env.GetDatabaseURL())
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = db.Close() })
	var shard, attempt, worker, generation string
	var job, version int64
	query := `SELECT s.id, h.attempt_id, h.worker_id, h.execute_id, h.job_id, s.assignment_version
		FROM independent_rcd_assignments h JOIN shards s ON s.id=h.shard_id
		WHERE s.task_id=$1 AND s.status='running' AND h.job_id>0 LIMIT 1`
	var queryErr error
	deadline := time.Now().Add(2 * time.Minute)
	for time.Now().Before(deadline) {
		queryErr = db.QueryRowContext(ctx, query, taskID).Scan(&shard, &attempt, &worker, &generation, &job, &version)
		if queryErr != sql.ErrNoRows {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	s.Require().NoError(queryErr, "waiting for a confirmed running rcd job")
	for _, handle := range s.agentHandles {
		if handle.GetWorkerID() != worker {
			continue
		}
		oldPID := handle.GetPID()
		s.Require().NoError(handle.Restart(ctx))
		s.Require().NotEqual(oldPID, handle.GetPID())
		s.T().Logf("killed Agent %d, restarted %d, worker=%s shard=%s attempt=%s generation=%s job=%d", oldPID, handle.GetPID(), worker, shard, attempt, generation, job)
		return func() {
			var finalAttempt, finalGeneration, status string
			var finalVersion, finalJob, retries int64
			var held bool
			err := db.QueryRowContext(ctx, `SELECT s.attempt_id,s.assignment_version,s.status,s.retries,
				COALESCE(a.rcd_outcome #>> '{rclone_execution,execute_id}', ''),
				COALESCE((a.rcd_outcome #>> '{rclone_execution,job_id}')::bigint,0),
				EXISTS (SELECT 1 FROM independent_rcd_assignments h WHERE h.shard_id=s.id)
				FROM shards s JOIN shard_attempts a ON a.attempt_id=s.attempt_id WHERE s.id=$1`, shard).
				Scan(&finalAttempt, &finalVersion, &status, &retries, &finalGeneration, &finalJob, &held)
			s.Require().NoError(err)
			s.Require().Equal(attempt, finalAttempt)
			s.Require().Equal(version, finalVersion)
			s.Require().Equal(generation, finalGeneration)
			s.Require().Equal(job, finalJob)
			s.Require().Equal("succeeded", status)
			s.Require().Zero(retries)
			s.Require().False(held)
		}
	}
	s.T().Fatalf("missing Agent handle for Worker %s", worker)
	return nil
}
