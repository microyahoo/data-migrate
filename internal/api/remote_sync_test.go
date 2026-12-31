package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

func waitRemoteSync(t *testing.T, s *Server, id string) *model.RemoteSync {
	t.Helper()
	deadline := time.After(3 * time.Second)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		r, _ := s.Store.GetRemote(id)
		if r != nil && r.Sync != nil && r.Sync.Status != model.RemoteSyncRunning {
			return r.Sync
		}
		select {
		case <-deadline:
			t.Fatal("background sync did not finish")
		case <-tick.C:
		}
	}
}

func TestCreateRemoteReturnsBeforeWorkerSyncAndLocksMutations(t *testing.T) {
	s := remotePushServer(t, "online", "offline")
	if _, err := s.Store.MarkWorkerDisconnected("offline", time.Now()); err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	s.AgentCommands = remotePushExecutorFunc(func(ctx context.Context, id string) error {
		if id != "online" {
			t.Errorf("offline worker was contacted: %s", id)
			return errors.New("offline")
		}
		close(started)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	rec := httptest.NewRecorder()
	req := adminRegionRequest(http.MethodPost, "/api/remotes", []byte(`{"name":"async-s3","type":"s3","params":{"dm_region":"aliyun"}}`))
	requestCtx, cancelRequest := context.WithCancel(req.Context())
	defer cancelRequest()
	req = req.WithContext(requestCtx)
	done := make(chan struct{})
	go func() { s.handleCreateRemote(rec, req); close(done) }()
	var remoteID string
	defer func() {
		close(release)
		if remoteID != "" {
			waitRemoteSync(t, s, remoteID)
		}
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("save blocked on worker sync")
	}
	if rec.Code != http.StatusCreated {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var response struct {
		Remote *model.Remote `json:"remote"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	remoteID = response.Remote.ID
	if response.Remote.Sync.Status != model.RemoteSyncRunning {
		t.Fatalf("response=%s", rec.Body.String())
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("sync did not start")
	}
	// Canceling the HTTP request does not own the background delivery lifetime.
	cancelRequest()
	for _, method := range []string{http.MethodPut, http.MethodDelete} {
		r := adminRegionRequest(method, "/api/remotes/"+response.Remote.ID, []byte(`{}`))
		r.SetPathValue("id", response.Remote.ID)
		out := httptest.NewRecorder()
		if method == http.MethodPut {
			s.handleUpdateRemote(out, r)
		} else {
			s.handleDeleteRemote(out, r)
		}
		if out.Code != http.StatusConflict {
			t.Fatalf("%s status=%d body=%s", method, out.Code, out.Body.String())
		}
	}
}

func TestRemoteNeedsRCloneConfig(t *testing.T) {
	cases := []struct {
		name   string
		remote *model.Remote
		want   bool
	}{
		{"s3", &model.Remote{Type: "s3"}, true},
		{"legacy sftp", &model.Remote{Type: "sftp"}, true},
		{"pure filesystem", &model.Remote{Type: "local", MountPoints: []string{"/mnt/a"}}, false},
		{"filesystem with sftp", &model.Remote{Type: "local", MountPoints: []string{"/mnt/a"}, Params: map[string]string{model.SFTPEnabledParamKey: "true"}}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := remoteNeedsRCloneConfig(tc.remote); got != tc.want {
				t.Fatalf("remoteNeedsRCloneConfig(%s) = %v, want %v", tc.name, got, tc.want)
			}
		})
	}
}

// A filesystem remote that enables SFTP must actually push its rclone sftp
// backend to Workers. A pure-local remote short-circuits newRemoteSync to
// "succeeded" with no worker entries; enabling SFTP must instead contact
// Workers. This locks the local->local+sftp edit path (regression: the
// Type=="local" short-circuit in newRemoteSync/startRemoteSync skipped the push).
func TestFileSystemRemoteWithSFTPPushesToWorkers(t *testing.T) {
	s := remotePushServer(t, "online")
	if err := s.Store.CreateRemote(&model.Remote{
		ID: "fs", Name: "fs", Type: "local",
		Params:      map[string]string{dmRegionParamKey: "test", "root": "/mnt/fs", sftpEnabledParamKey: "true", "host": "h", "user": "root"},
		MountPoints: []string{"/mnt/fs"},
	}); err != nil {
		t.Fatal(err)
	}
	var pushed int32
	s.AgentCommands = remotePushExecutorFunc(func(_ context.Context, id string) error {
		atomic.AddInt32(&pushed, 1)
		return nil
	})
	r, _ := s.Store.GetRemote("fs")
	r.Sync = s.newRemoteSync(r)
	// newRemoteSync must build a worker entry (not short-circuit to succeeded):
	// an sftp-enabled filesystem remote needs its rclone sftp backend pushed.
	if r.Sync.Status != model.RemoteSyncRunning || len(r.Sync.Workers) != 1 {
		t.Fatalf("sync=%+v, want running with one worker (sftp-enabled fs needs a push)", r.Sync)
	}
	if err := s.Store.UpdateRemote(r); err != nil {
		t.Fatal(err)
	}
	s.startRemoteSync(r)
	// Reaching Succeeded is only possible via runRemoteSync ->
	// applyRemoteSnapshotToAgent, i.e. the config push actually ran for the
	// worker (the mount probe is a separate fire-and-forget path).
	status := waitRemoteSync(t, s, r.ID)
	if status.Status != model.RemoteSyncSucceeded {
		t.Fatalf("status=%+v, want succeeded", status)
	}
	if status.Workers[0].Status != model.RemoteSyncSucceeded {
		t.Fatalf("worker status=%+v, want succeeded (config pushed)", status.Workers)
	}
	if atomic.LoadInt32(&pushed) == 0 {
		t.Fatal("worker was never contacted; sftp config was not pushed")
	}
}

func TestRemoteSyncPersistsWorkerOutcomes(t *testing.T) {
	for _, outcome := range []struct {
		name string
		err  error
		want model.RemoteSyncStatus
	}{
		{"success", nil, model.RemoteSyncSucceeded},
		{"failure", errors.New("rclone rejected configuration"), model.RemoteSyncFailed},
		{"timeout", context.DeadlineExceeded, model.RemoteSyncTimedOut},
	} {
		t.Run(outcome.name, func(t *testing.T) {
			s := remotePushServer(t, "online", "offline")
			if _, err := s.Store.MarkWorkerDisconnected("offline", time.Now()); err != nil {
				t.Fatal(err)
			}
			s.AgentCommands = remotePushExecutorFunc(func(_ context.Context, id string) error {
				if id == "offline" {
					t.Error("offline worker contacted")
				}
				return outcome.err
			})
			r, _ := s.Store.GetRemote("s3")
			r.Sync = s.newRemoteSync(r)
			if err := s.Store.UpdateRemote(r); err != nil {
				t.Fatal(err)
			}
			s.startRemoteSync(r)
			status := waitRemoteSync(t, s, r.ID)
			if status.Status != outcome.want || status.FinishedAt == nil {
				t.Fatalf("status=%+v", status)
			}
			if status.Workers[0].Status != model.RemoteSyncSkipped || status.Workers[1].Status != outcome.want {
				t.Fatalf("workers=%+v", status.Workers)
			}
			if err := s.Store.UpdateRemote(r); err != nil {
				t.Fatalf("completed sync did not unlock remote: %v", err)
			}
		})
	}
}

func TestRemoteSyncDeadlineRecoversAfterServerRestart(t *testing.T) {
	s := remotePushServer(t)
	r, _ := s.Store.GetRemote("s3")
	r.Sync = s.newRemoteSync(r)
	r.Sync.Deadline = time.Now().Add(-time.Second)
	r.Sync.Workers = []model.RemoteSyncWorker{{WorkerID: "missing", Status: model.RemoteSyncRunning}}
	if err := s.Store.UpdateRemote(r); err != nil {
		t.Fatal(err)
	}
	public := remoteForResponse(r)
	if public.Sync.Status != model.RemoteSyncTimedOut || public.Sync.Workers[0].Status != model.RemoteSyncTimedOut {
		t.Fatalf("sync=%+v", public.Sync)
	}
	if r.Sync.Status != model.RemoteSyncRunning {
		t.Fatal("response mutated stored sync")
	}
	old := r.Sync
	r.Sync = s.newRemoteSync(r)
	if err := s.Store.UpdateRemote(r); err != nil {
		t.Fatalf("expired lock: %v", err)
	}
	old.Status = model.RemoteSyncSucceeded
	if applied, err := s.Store.UpdateRemoteSync(r.ID, old); err != nil || applied {
		t.Fatalf("stale operation applied=%t err=%v", applied, err)
	}
}

func TestBackgroundRemoteSyncConcurrencyLimit(t *testing.T) {
	s := remotePushServer(t, "a", "b", "c", "d", "e", "f", "g", "h", "i", "j")
	started := make(chan struct{}, 10)
	release := make(chan struct{})
	var active atomic.Int32
	s.AgentCommands = remotePushExecutorFunc(func(ctx context.Context, _ string) error {
		if active.Add(1) > remoteConfigPushConcurrency {
			t.Error("too many concurrent deliveries")
		}
		defer active.Add(-1)
		started <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	r, _ := s.Store.GetRemote("s3")
	r.Sync = s.newRemoteSync(r)
	if err := s.Store.UpdateRemote(r); err != nil {
		t.Fatal(err)
	}
	s.startRemoteSync(r)
	defer func() { close(release); waitRemoteSync(t, s, r.ID) }()
	for i := 0; i < remoteConfigPushConcurrency; i++ {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("expected parallel deliveries")
		}
	}
	select {
	case <-started:
		t.Fatal("queue exceeded concurrency limit")
	default:
	}
}
