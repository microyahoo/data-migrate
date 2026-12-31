package e2e

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
)

// TestS3RemoteChunkSize covers the S3 chunk_size parameter end to end:
//
//   - a newly created S3 remote gets the built-in 64Mi default stored in params
//     and written into every Worker's rclone.conf;
//   - adjusting the value (in Mi) is persisted canonically and the Worker config
//     is updated;
//   - invalid or out-of-range values are rejected with 400 and leave the stored
//     remote untouched (both on create and on update);
//   - declining the default removes the key from params and from rclone.conf,
//     and turning it back on with a custom value restores it.
//
// Creating and pushing an S3 remote does not contact the S3 endpoint, so the
// case runs regardless of E2E_S3_ENDPOINT. What it proves is that the value the
// operator edits in Mi is the value rclone actually receives.
func (s *E2ETestSuite) TestS3RemoteChunkSize() {
	ctx := context.Background()
	const remoteName = "e2e_s3_chunk_size"
	baseParams := map[string]string{
		"dm_region":         regionACode,
		"provider":          "Minio",
		"env_auth":          "false",
		"access_key_id":     "minioadmin",
		"secret_access_key": "minioadmin",
		"region":            "us-east-1",
		"endpoint":          "http://127.0.0.1:9000",
		"force_path_style":  "true",
	}
	paramsWithChunk := func(value string) map[string]string {
		out := make(map[string]string, len(baseParams)+1)
		for k, v := range baseParams {
			out[k] = v
		}
		if value != "" {
			out["chunk_size"] = value
		}
		return out
	}
	workers := []string{s.workerA, s.workerB}

	remote, err := s.serverClient.CreateRemote(ctx, clients.CreateRemoteRequest{
		Name:   remoteName,
		Type:   "s3",
		Params: paramsWithChunk(""),
	})
	s.Require().NoError(err, "create S3 remote without chunk_size")
	s.T().Cleanup(func() {
		// Deletion is refused while a sync is still running, so retry until the
		// in-flight push (if any) has finished.
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		s.Eventually(func() bool {
			code, body := s.serverClient.DeleteRemote(cleanupCtx, remote.ID)
			if code == http.StatusNoContent || code == http.StatusNotFound {
				return true
			}
			s.T().Logf("delete remote %s retry: status=%d body=%s", remote.ID, code, body)
			return false
		}, 30*time.Second, 500*time.Millisecond, "delete e2e S3 chunk_size remote")
	})

	// 1. Default on create: 64Mi in the stored remote and in every Worker conf.
	created := s.waitRemoteSyncApplied(ctx, remote.ID, "create with defaults")
	s.Require().Equal("64Mi", created.Params["chunk_size"],
		"new S3 remote must carry the built-in chunk_size=64Mi")
	s.requireRcloneConfParam(workers, remoteName, "chunk_size", "64Mi", "after create")

	// 2. Tune it: 200M is accepted as 200 Mi and persisted/forwarded canonically
	//    as 200Mi. Workers must receive the updated value.
	tuned, err := s.serverClient.UpdateRemote(ctx, remote.ID, clients.CreateRemoteRequest{
		Params:           paramsWithChunk("200M"),
		DefaultsDisabled: []string{},
	})
	s.Require().NoError(err, "update chunk_size=200M")
	tunedApplied := s.waitRemoteSyncApplied(ctx, remote.ID, "update to 200M")
	s.Require().Equal("200Mi", tunedApplied.Params["chunk_size"],
		"rclone spelling 200M must be canonicalized to 200Mi (update response was %#v)", tuned)
	s.Assert().Equal("200Mi", tuned.Params["chunk_size"])
	s.requireRcloneConfParam(workers, remoteName, "chunk_size", "200Mi", "after tuning to 200M")

	// 3. Invalid updates are rejected before anything is stored or pushed.
	for _, invalid := range []string{"0", "4Mi", "5121Mi", "64", "64Gi", "12.5Mi", "abc", ""} {
		badParams := paramsWithChunk("")
		badParams["chunk_size"] = invalid // explicit empty value must be rejected too
		code, body := s.serverClient.UpdateRemoteExpectError(ctx, remote.ID, clients.CreateRemoteRequest{
			Params:           badParams,
			DefaultsDisabled: []string{},
		})
		s.Assert().Equal(http.StatusBadRequest, code,
			"chunk_size=%q must be rejected on update, body=%s", invalid, body)
		s.Assert().Contains(body, "chunk_size", "error for chunk_size=%q should name the field: %s", invalid, body)
	}
	// None of the rejected updates changed the stored value or the Worker config.
	afterRejected, err := s.serverClient.GetRemote(ctx, remote.ID)
	s.Require().NoError(err, "get remote after rejected updates")
	s.Assert().Equal("200Mi", afterRejected.Params["chunk_size"],
		"a rejected update must not change the stored chunk_size")
	s.requireRcloneConfParam(workers, remoteName, "chunk_size", "200Mi", "after rejected updates")

	// 4. Invalid creates are rejected and nothing is stored under that name.
	for _, invalid := range []string{"4Mi", "5121Mi", "abc"} {
		code, body := s.serverClient.CreateRemoteExpectError(ctx, clients.CreateRemoteRequest{
			Name:   remoteName + "_invalid",
			Type:   "s3",
			Params: paramsWithChunk(invalid),
		})
		s.Assert().Equal(http.StatusBadRequest, code,
			"create with chunk_size=%q must be rejected, body=%s", invalid, body)
		s.Assert().Contains(body, "chunk_size")
	}
	remotes, err := s.serverClient.ListRemotes(ctx)
	s.Require().NoError(err, "list remotes")
	for _, r := range remotes {
		s.Assert().NotEqual(remoteName+"_invalid", r.Name, "an invalid S3 remote must not be stored")
	}

	// 5. Turn it off: the key leaves params and every Worker's rclone.conf, and
	//    the refusal is recorded so the push fallback does not add 64Mi back.
	_, err = s.serverClient.UpdateRemote(ctx, remote.ID, clients.CreateRemoteRequest{
		Params:           paramsWithChunk(""),
		DefaultsDisabled: []string{"chunk_size"},
	})
	s.Require().NoError(err, "turn chunk_size off")
	off := s.waitRemoteSyncApplied(ctx, remote.ID, "turn chunk_size off")
	_, present := off.Params["chunk_size"]
	s.Assert().False(present, "turned-off chunk_size must not remain in params: %#v", off.Params)
	s.Assert().True(strings.Contains(off.Params[model.DefaultsDisabledParamKey], "chunk_size"),
		"turning chunk_size off must be recorded in %s: %#v", model.DefaultsDisabledParamKey, off.Params)
	s.requireRcloneConfParamAbsent(workers, remoteName, "chunk_size", "after turning off")

	// 6. Turn it back on with a custom value: the value is applied again and the
	//    refusal record is cleared.
	_, err = s.serverClient.UpdateRemote(ctx, remote.ID, clients.CreateRemoteRequest{
		Params:           paramsWithChunk("128Mi"),
		DefaultsDisabled: []string{},
	})
	s.Require().NoError(err, "turn chunk_size back on with 128Mi")
	on := s.waitRemoteSyncApplied(ctx, remote.ID, "turn chunk_size back on")
	s.Assert().Equal("128Mi", on.Params["chunk_size"], "re-enabled chunk_size must be stored")
	s.Assert().Empty(on.Params[model.DefaultsDisabledParamKey],
		"re-enabling chunk_size must clear its refusal record: %#v", on.Params)
	s.requireRcloneConfParam(workers, remoteName, "chunk_size", "128Mi", "after turning back on")
}

// waitRemoteSyncApplied polls GET /api/remotes/{id} until the latest push is no
// longer running, then requires that the batch and every Worker reported success.
func (s *E2ETestSuite) waitRemoteSyncApplied(ctx context.Context, remoteID, label string) *model.Remote {
	var last *model.Remote
	s.Require().Eventually(func() bool {
		remote, err := s.serverClient.GetRemote(ctx, remoteID)
		if err != nil {
			return false
		}
		last = remote
		if remote.Sync == nil {
			return false
		}
		return !(remote.Sync.Status == model.RemoteSyncRunning && time.Now().Before(remote.Sync.Deadline))
	}, 30*time.Second, 200*time.Millisecond, "%s: remote config push should finish", label)
	s.Require().NotNil(last)
	s.Require().NotNil(last.Sync, "%s: remote sync state", label)
	s.Require().Equal(model.RemoteSyncSucceeded, last.Sync.Status,
		"%s: remote config push status, workers=%+v", label, last.Sync.Workers)
	for _, worker := range last.Sync.Workers {
		s.Require().Equal(model.RemoteSyncSucceeded, worker.Status,
			"%s: worker %s should apply the remote config, error=%q", label, worker.WorkerID, worker.Error)
	}
	return last
}

// rcloneConfRemoteParam returns one key from a Worker's rclone.conf section for
// remoteName. The conf is written by the real rclone rcd that the Agent
// supervises, so reading it proves the pushed value actually reached rclone.
func (s *E2ETestSuite) rcloneConfRemoteParam(workerID, remoteName, key string) (string, bool) {
	path := filepath.Join(s.env.WorkDir(), "agents", workerID, "rclone.conf")
	data, err := os.ReadFile(path)
	if err != nil {
		return "", false
	}
	inSection := false
	for _, line := range strings.Split(string(data), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "[") && strings.HasSuffix(trimmed, "]") {
			inSection = strings.TrimSpace(trimmed[1:len(trimmed)-1]) == remoteName
			continue
		}
		if !inSection {
			continue
		}
		k, v, ok := strings.Cut(trimmed, "=")
		if ok && strings.TrimSpace(k) == key {
			return strings.TrimSpace(v), true
		}
	}
	return "", false
}

func (s *E2ETestSuite) requireRcloneConfParam(workerIDs []string, remoteName, key, want, label string) {
	for _, workerID := range workerIDs {
		workerID := workerID
		s.Require().Eventually(func() bool {
			got, ok := s.rcloneConfRemoteParam(workerID, remoteName, key)
			return ok && got == want
		}, 30*time.Second, 200*time.Millisecond,
			"%s: worker %s rclone.conf should have %s = %s", label, workerID, key, want)
	}
}

func (s *E2ETestSuite) requireRcloneConfParamAbsent(workerIDs []string, remoteName, key, label string) {
	for _, workerID := range workerIDs {
		workerID := workerID
		s.Require().Eventually(func() bool {
			_, ok := s.rcloneConfRemoteParam(workerID, remoteName, key)
			return !ok
		}, 30*time.Second, 200*time.Millisecond,
			"%s: worker %s rclone.conf should not contain %s", label, workerID, key)
	}
}
