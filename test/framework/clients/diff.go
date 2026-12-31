package clients

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

// CreateDiffManifest starts an insight/diff manifest build.
func (c *ServerClient) CreateDiffManifest(ctx context.Context, req map[string]any) (*model.DiffManifestTask, error) {
	data, _ := json.Marshal(req)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/admin/diff-manifests", bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("create diff manifest failed: status=%d body=%s", resp.StatusCode, b)
	}
	var task model.DiffManifestTask
	if err := json.NewDecoder(resp.Body).Decode(&task); err != nil {
		return nil, err
	}
	return &task, nil
}

func (c *ServerClient) GetDiffManifest(ctx context.Context, id string) (*model.DiffManifestTask, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/api/admin/diff-manifests/"+id, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("get diff manifest %s failed: status=%d body=%s", id, resp.StatusCode, b)
	}
	var task model.DiffManifestTask
	if err := json.NewDecoder(resp.Body).Decode(&task); err != nil {
		return nil, err
	}
	return &task, nil
}

// WaitForDiffManifest waits until the build reaches status, returning its last
// observation (including LastError) on timeout.
func (c *ServerClient) WaitForDiffManifest(ctx context.Context, id string, status model.DiffManifestStatus, timeout time.Duration) (*model.DiffManifestTask, error) {
	deadline := time.Now().Add(timeout)
	var last *model.DiffManifestTask
	for time.Now().Before(deadline) {
		task, err := c.GetDiffManifest(ctx, id)
		if err != nil {
			return nil, err
		}
		last = task
		if task.Status == status || task.Status == model.DiffManifestFailed || task.Status == model.DiffManifestCanceled {
			return task, nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	if last != nil {
		return last, fmt.Errorf("diff manifest %s stuck at %s (last_error=%q)", id, last.Status, last.LastError)
	}
	return nil, fmt.Errorf("diff manifest %s never became readable", id)
}
