package api

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

// addUploadSplitWorker registers an online Agent that advertises the uploaded
// manifest fetch capability, so upload requests pass the pre-body gate.
func addUploadSplitWorker(t *testing.T, st store.Store, region string) *model.Worker {
	t.Helper()
	worker := &model.Worker{
		ID: "upload-split-worker-" + region, Region: region, LastSeen: time.Now().UTC(),
		SchedulingState: "enabled", HealthState: "healthy",
		ConnectionState: "connected", ConnectionID: "upload-test-conn",
		AgentCapabilities: []string{agentcontract.ManifestUploadFetchCapability},
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	return worker
}

// uploadSplitAgent stands in for the Agent's SplitManifest: it fetches the
// upload from the Server through the same registry FetchManifest uses and
// returns one shard with the manifest's line count.
type uploadSplitAgent struct {
	unavailableWorkerOperations

	srv      *Server
	workerID string
	dir      string

	mu       sync.Mutex
	requests []*agentv1.SplitManifest
	err      error
}

func (a *uploadSplitAgent) SplitManifest(_ context.Context, request *agentv1.SplitManifest) (*agentv1.ManifestSplitResult, error) {
	a.mu.Lock()
	a.requests = append(a.requests, request)
	a.mu.Unlock()
	if a.err != nil {
		return nil, a.err
	}
	reader, size, done, err := a.srv.OpenUploadedManifest(a.workerID, request.GetTaskId(), request.GetUploadId())
	if err != nil {
		return nil, err
	}
	select {
	case <-done:
		return nil, fmt.Errorf("upload ended before fetch completed")
	default:
	}
	data, err := io.ReadAll(io.NewSectionReader(reader, 0, size))
	if err != nil {
		return nil, err
	}
	var lines int
	for _, raw := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if request.GetListType() == string(model.FilterFileList) && strings.HasSuffix(line, "/") {
			continue
		}
		lines++
	}
	path := filepath.Join(a.dir, "part-000001.txt")
	if err := os.WriteFile(path, data, 0o640); err != nil {
		return nil, err
	}
	return &agentv1.ManifestSplitResult{
		ManifestVersion: request.GetManifestVersion(),
		TotalLines:      uint64(lines),
		TotalBytes:      uint64(len(data)),
		CommitMarker:    "fake-agent-marker",
		Shards: []*agentv1.ManifestShard{{
			Path: path, Lines: uint64(lines), Bytes: uint64(len(data)),
		}},
	}, nil
}

// installUploadSplitAgent registers a capable Worker and wires the fake above.
func installUploadSplitAgent(t *testing.T, srv *Server, st store.Store, region string) *uploadSplitAgent {
	t.Helper()
	worker := addUploadSplitWorker(t, st, region)
	agent := &uploadSplitAgent{srv: srv, workerID: worker.ID, dir: t.TempDir()}
	srv.workerOperationsFactory = func(*model.Worker) workerOperations { return agent }
	return agent
}
