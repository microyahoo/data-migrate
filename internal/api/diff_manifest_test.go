package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestBuildDiffManifestRequiresAdmin(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	req := httptest.NewRequest(http.MethodPost, "/api/admin/diff-manifests", strings.NewReader(`{}`))
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "regular-user"}))
	recorder := httptest.NewRecorder()
	server.handleBuildDiffManifest(recorder, req)
	if recorder.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d; body=%s", recorder.Code, http.StatusForbidden, recorder.Body.String())
	}
}

// The handler itself has no role gate: authorization is the IAM action
// (dataflux_insight:Create), checked before the handler runs. Calling it directly
// with an ordinary user therefore reaches the request validation; this server has no
// Agent gateway, so it fails there instead of returning 403.
func TestCreateInsightManifestHasNoHandlerRoleGate(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	request := httptest.NewRequest(http.MethodPost, "/api/insight/manifests", strings.NewReader(`{"name":"exp","mode":"export","source_fs":"local:/data"}`))
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "regular-user"}))
	recorder := httptest.NewRecorder()
	server.handleCreateInsightManifest(recorder, request)
	if recorder.Code == http.StatusForbidden || recorder.Code == http.StatusUnauthorized {
		t.Fatalf("status = %d; an ordinary user must reach the handler, body=%s", recorder.Code, recorder.Body.String())
	}
}

func TestSplitDiffManifestFSPathPreservesSFTPAbsolutePath(t *testing.T) {
	fs, manifestPath := splitDiffManifestFSPath("sftp-data:/mnt/sharedfs/selection.txt")
	if fs != "sftp-data:" || manifestPath != "/mnt/sharedfs/selection.txt" {
		t.Fatalf("split = fs %q path %q", fs, manifestPath)
	}
}

func TestDiffManifestFailureRetryability(t *testing.T) {
	if isRetryableDiffManifestFailure(errors.New("specified file list line 2 is a directory")) {
		t.Fatal("invalid file list should not be retryable")
	}
	if !isRetryableDiffManifestFailure(errors.New("Agent command build_diff_inventory failed: connection reset")) {
		t.Fatal("transient Agent failure should be retryable")
	}
}

// TestResolveDiffSelectionForWorkersSameRegion verifies that when the manifest
// local remote, src worker, and dst worker all share the same region, SFTP
// conversion is skipped and the absolute local path is returned directly.
func TestResolveDiffSelectionForWorkersSameRegion(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	createLocalRemote(t, st, "sharedfs", "idc", "/mnt/sharedfs")

	srcWorker := &model.Worker{ID: "w-src", Region: "idc", Status: model.WorkerStatusOnline}
	dstWorker := &model.Worker{ID: "w-dst", Region: "idc", Status: model.WorkerStatusOnline}
	dst := &listWorkerSelection{Worker: dstWorker}

	fs, path, err := server.resolveDiffSelectionForWorkers(context.Background(), "sharedfs:/mnt/sharedfs/public-data/user/test-data/1", srcWorker, dst)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if fs != "" {
		t.Fatalf("fs = %q, want empty (local path, no SFTP)", fs)
	}
	if path != "/mnt/sharedfs/public-data/user/test-data/1" {
		t.Fatalf("path = %q, want absolute local path", path)
	}
}

// TestResolveDiffSelectionForWorkersCrossRegion verifies that when workers are
// in a different region from the manifest remote, SFTP conversion is required.
func TestResolveDiffSelectionForWorkersCrossRegion(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	createLocalRemote(t, st, "sharedfs", "region-a", "/mnt/sharedfs")
	// No SFTP mapping configured → resolveDiffSelection should return an error.

	srcWorker := &model.Worker{ID: "w-src", Region: "region-b", Status: model.WorkerStatusOnline}
	dst := &listWorkerSelection{Worker: &model.Worker{ID: "w-dst", Region: "region-b"}}

	_, _, err := server.resolveDiffSelectionForWorkers(context.Background(), "sharedfs:/mnt/sharedfs/list.txt", srcWorker, dst)
	if err == nil {
		t.Fatal("expected SFTP mapping error for cross-region manifest, got nil")
	}
	if !strings.Contains(err.Error(), "no same-region SFTP path mapping") && !strings.Contains(err.Error(), "SFTP") {
		t.Fatalf("error = %q, want SFTP mapping error", err)
	}
}
