package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

// ManifestFetcher streams the bytes of an uploaded manifest from the Server.
// The Server holds the upload's open descriptor, so this never reopens a path.
type ManifestFetcher interface {
	FetchManifest(ctx context.Context, taskID, uploadID string, w io.Writer) (int64, error)
}

// SetManifestFetcher wires the Server session used to pull uploaded manifests.
func (e *Executor) SetManifestFetcher(f ManifestFetcher) { e.manifestFetcher = f }

func (c *Client) setStub(stub agentv1.AgentControlServiceClient) {
	c.stubMu.Lock()
	c.stub = stub
	c.stubMu.Unlock()
}

// FetchManifest implements ManifestFetcher against the current control session.
func (c *Client) FetchManifest(ctx context.Context, taskID, uploadID string, w io.Writer) (int64, error) {
	c.stubMu.RLock()
	stub := c.stub
	c.stubMu.RUnlock()
	if stub == nil {
		return 0, fmt.Errorf("manifest fetch requires an active Server session")
	}
	stream, err := stub.FetchManifest(ctx, &agentv1.FetchManifestRequest{
		WorkerId:   c.cfg.WorkerID,
		AgentEpoch: c.cfg.AgentEpoch,
		TaskId:     taskID,
		UploadId:   uploadID,
	})
	if err != nil {
		return 0, err
	}
	var total int64
	for {
		chunk, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return total, nil
		}
		if err != nil {
			return total, err
		}
		data := chunk.GetData()
		if len(data) == 0 {
			continue
		}
		n, werr := w.Write(data)
		total += int64(n)
		if werr != nil {
			return total, werr
		}
	}
}

// fetchUploadedManifest writes the uploaded manifest to path and verifies the
// byte count. A failed fetch never leaves a partial file behind.
func (e *Executor) fetchUploadedManifest(ctx context.Context, taskID, uploadID, path string, expected uint64) error {
	if e.manifestFetcher == nil {
		return fmt.Errorf("uploaded manifest %s cannot be fetched: the Agent is not connected to the Server", uploadID)
	}
	out, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o640)
	if err != nil {
		return fmt.Errorf("create uploaded manifest %s: %w", path, err)
	}
	written, fetchErr := e.manifestFetcher.FetchManifest(ctx, taskID, uploadID, out)
	if fetchErr == nil {
		fetchErr = out.Sync()
	}
	if closeErr := out.Close(); fetchErr == nil && closeErr != nil {
		fetchErr = closeErr
	}
	if fetchErr != nil {
		_ = os.Remove(path)
		return fmt.Errorf("fetch uploaded manifest %s: %w", uploadID, fetchErr)
	}
	if expected > 0 && uint64(written) != expected {
		_ = os.Remove(path)
		return fmt.Errorf("uploaded manifest %s is %d bytes, expected %d", uploadID, written, expected)
	}
	return nil
}
