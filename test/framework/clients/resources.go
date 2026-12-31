package clients

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

// CreateRegion 创建自定义 region（POST /api/regions）。code 必须符合
// ^[a-z0-9][a-z0-9._-]{0,63}$ 且不能是内置 region。
func (c *ServerClient) CreateRegion(ctx context.Context, code, name string) (*model.Region, error) {
	data, _ := json.Marshal(map[string]string{"code": code, "name": name})
	req, err := http.NewRequestWithContext(ctx, "POST", c.baseURL+"/api/regions", bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("create region %q failed: status=%d, body=%s", code, resp.StatusCode, b)
	}

	var region model.Region
	if err := json.NewDecoder(resp.Body).Decode(&region); err != nil {
		return nil, fmt.Errorf("decode region: %w", err)
	}
	return &region, nil
}

// CreateRemoteRequest 对应 server 的 remoteRequest（internal/api/api.go）。
type CreateRemoteRequest struct {
	Name        string
	Type        string            // 通常 "local"
	Params      map[string]string // 必含 dm_region；SFTP 还需 sftp_enabled/host/user/key_file 等
	MountPoints []string
	// DefaultsDisabled lists server-default keys the caller explicitly declines.
	// nil omits the field (create applies defaults; update keeps the stored
	// decision); a non-nil slice, including an empty one, is sent verbatim so an
	// update can explicitly clear the stored decision.
	DefaultsDisabled []string
}

// CreateRemote 创建 remote（POST /api/remotes）。注意：当 params 含 key_file 时，
// server 会向该 region 的在线 worker 发 RPC 读取 key，因此需先有对应 region 的
// healthy worker。返回创建后的 Remote。
func (c *ServerClient) CreateRemote(ctx context.Context, in CreateRemoteRequest) (*model.Remote, error) {
	body := map[string]any{
		"name":   in.Name,
		"type":   in.Type,
		"params": in.Params,
	}
	if len(in.MountPoints) > 0 {
		body["mount_points"] = in.MountPoints
	}
	if in.DefaultsDisabled != nil {
		body["defaults_disabled"] = in.DefaultsDisabled
	}

	data, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", c.baseURL+"/api/remotes", bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("create remote %q failed: status=%d, body=%s", in.Name, resp.StatusCode, b)
	}

	// 响应形如 {"remote": {...}}
	var wrapper struct {
		Remote model.Remote `json:"remote"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&wrapper); err != nil {
		return nil, fmt.Errorf("decode remote: %w", err)
	}
	return &wrapper.Remote, nil
}

// UpdateRemote 更新一个 remote（PUT /api/remotes/{id}）。只填的字段才会覆盖；
// 这里主要用于改 mount_points。注意：更新会触发 remote 配置重新下发，若上一次
// sync 仍在进行会返回 409，调用方可重试。
func (c *ServerClient) UpdateRemote(ctx context.Context, id string, in CreateRemoteRequest) (*model.Remote, error) {
	body := map[string]any{}
	if in.Name != "" {
		body["name"] = in.Name
	}
	if in.Type != "" {
		body["type"] = in.Type
	}
	if in.Params != nil {
		body["params"] = in.Params
	}
	if in.MountPoints != nil {
		body["mount_points"] = in.MountPoints
	}
	if in.DefaultsDisabled != nil {
		body["defaults_disabled"] = in.DefaultsDisabled
	}

	data, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, "PUT", c.baseURL+"/api/remotes/"+id, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("update remote %q failed: status=%d, body=%s", id, resp.StatusCode, b)
	}
	var wrapper struct {
		Remote model.Remote `json:"remote"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&wrapper); err != nil {
		return nil, fmt.Errorf("decode remote: %w", err)
	}
	return &wrapper.Remote, nil
}

// CreateRemoteExpectError creates a remote expecting rejection, returning the
// HTTP status and raw body. Used by validation tests that assert a 400 and that
// nothing was stored.
func (c *ServerClient) CreateRemoteExpectError(ctx context.Context, in CreateRemoteRequest) (int, string) {
	body := map[string]any{"name": in.Name, "type": in.Type, "params": in.Params}
	if len(in.MountPoints) > 0 {
		body["mount_points"] = in.MountPoints
	}
	if in.DefaultsDisabled != nil {
		body["defaults_disabled"] = in.DefaultsDisabled
	}
	data, err := json.Marshal(body)
	if err != nil {
		return 0, err.Error()
	}
	req, err := http.NewRequestWithContext(ctx, "POST", c.baseURL+"/api/remotes", bytes.NewReader(data))
	if err != nil {
		return 0, err.Error()
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// UpdateRemoteExpectError updates a remote expecting rejection, returning the
// HTTP status and raw body.
func (c *ServerClient) UpdateRemoteExpectError(ctx context.Context, id string, in CreateRemoteRequest) (int, string) {
	body := map[string]any{}
	if in.Name != "" {
		body["name"] = in.Name
	}
	if in.Type != "" {
		body["type"] = in.Type
	}
	if in.Params != nil {
		body["params"] = in.Params
	}
	if in.MountPoints != nil {
		body["mount_points"] = in.MountPoints
	}
	if in.DefaultsDisabled != nil {
		body["defaults_disabled"] = in.DefaultsDisabled
	}
	data, err := json.Marshal(body)
	if err != nil {
		return 0, err.Error()
	}
	req, err := http.NewRequestWithContext(ctx, "PUT", c.baseURL+"/api/remotes/"+id, bytes.NewReader(data))
	if err != nil {
		return 0, err.Error()
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// GetRemote reads one remote (GET /api/remotes/{id}), including its stored
// params and latest sync status.
func (c *ServerClient) GetRemote(ctx context.Context, id string) (*model.Remote, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", c.baseURL+"/api/remotes/"+id, nil)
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
		return nil, fmt.Errorf("get remote %q failed: status=%d, body=%s", id, resp.StatusCode, b)
	}
	var remote model.Remote
	if err := json.NewDecoder(resp.Body).Decode(&remote); err != nil {
		return nil, fmt.Errorf("decode remote: %w", err)
	}
	return &remote, nil
}

// ListRemotes lists all remotes (GET /api/remotes?size=100) and returns the
// items, for existence/absence assertions by name.
func (c *ServerClient) ListRemotes(ctx context.Context) ([]*model.Remote, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", c.baseURL+"/api/remotes?size=100", nil)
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
		return nil, fmt.Errorf("list remotes failed: status=%d, body=%s", resp.StatusCode, b)
	}
	var wrapper struct {
		Items []*model.Remote `json:"items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&wrapper); err != nil {
		return nil, fmt.Errorf("decode remotes: %w", err)
	}
	return wrapper.Items, nil
}

// DeleteRemote removes a remote (DELETE /api/remotes/{id}). Returns the status
// so callers can treat 404 as already-deleted in cleanup.
func (c *ServerClient) DeleteRemote(ctx context.Context, id string) (int, string) {
	req, err := http.NewRequestWithContext(ctx, "DELETE", c.baseURL+"/api/remotes/"+id, nil)
	if err != nil {
		return 0, err.Error()
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// GetFilterPaths 读取任务归一化后的内联清单（GET /api/tasks/{id}/filter-paths?all=1），
// 返回 server 实际存下的路径（相对化、去空白、去重后，保持首次出现顺序）。
func (c *ServerClient) GetFilterPaths(ctx context.Context, taskID string) ([]string, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", c.baseURL+"/api/tasks/"+taskID+"/filter-paths?all=1", nil)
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
		return nil, fmt.Errorf("get filter paths failed: status=%d, body=%s", resp.StatusCode, b)
	}
	var wrapper struct {
		Items []string `json:"items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&wrapper); err != nil {
		return nil, fmt.Errorf("decode filter paths: %w", err)
	}
	return wrapper.Items, nil
}

// CreateTaskExpectError 尝试创建任务并期望失败，返回 (statusCode, body)。
// 用于断言校验类拒绝（如路径不在挂载点内返回 400）。
func (c *ServerClient) CreateTaskExpectError(ctx context.Context, req CreateTaskRequest) (int, string) {
	taskType, body := taskBody(req)
	data, _ := json.Marshal(body)
	httpReq, err := http.NewRequestWithContext(ctx, "POST", c.baseURL+"/api/tasks/"+taskType, bytes.NewReader(data))
	if err != nil {
		return 0, err.Error()
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// UploadPathsFile 给 manifest_mode 任务上传本地清单（POST /api/tasks/{id}/paths-file，
// multipart：list_type + file）。listType 必须与任务的 filter_type 一致
// （file_list / dir_list）。返回 (statusCode, body)；成功时为 202，导入在后台继续，
// 调用方需等任务离开 importing。
func (c *ServerClient) UploadPathsFile(ctx context.Context, taskID, listType, fileName string, content []byte) (int, string) {
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	// list_type 必须在 file part 之前：server 流式读表单，遇到 file 即开始落盘。
	if err := mw.WriteField("list_type", listType); err != nil {
		return 0, err.Error()
	}
	fw, err := mw.CreateFormFile("file", fileName)
	if err != nil {
		return 0, err.Error()
	}
	if _, err := fw.Write(content); err != nil {
		return 0, err.Error()
	}
	if err := mw.Close(); err != nil {
		return 0, err.Error()
	}

	httpReq, err := http.NewRequestWithContext(ctx, "POST", c.baseURL+"/api/tasks/"+taskID+"/paths-file", &buf)
	if err != nil {
		return 0, err.Error()
	}
	httpReq.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// UploadPathsFileFromRemote asks the server to read a manifest from a remote
// path (POST /api/tasks/{id}/paths-file, urlencoded: list_type + source_fs).
// The split then runs on a Worker that can see source_fs.
func (c *ServerClient) UploadPathsFileFromRemote(ctx context.Context, taskID, listType, sourceFS string) (int, string) {
	form := url.Values{"list_type": {listType}, "source_fs": {sourceFS}}
	httpReq, err := http.NewRequestWithContext(ctx, "POST", c.baseURL+"/api/tasks/"+taskID+"/paths-file",
		strings.NewReader(form.Encode()))
	if err != nil {
		return 0, err.Error()
	}
	httpReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// WaitForWorkerSchedulable 等待 worker 变为 online 且未被 scheduling-disabled。
// 建带 key_file 的 SFTP remote 时，server 要挑一个 schedulable worker 去读 key
// （pickSchedulableWorker 要求 not scheduling-disabled）。worker 刚上线、或刚被
// 推送 remote 配置期间会短暂处于 scheduling-disabled（remote_config_pending），
// 因此建 remote 前须先等它恢复 schedulable。
func (c *ServerClient) WaitForWorkerSchedulable(ctx context.Context, workerID string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	var last string
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if time.Now().After(deadline) {
				return fmt.Errorf("timeout waiting for worker %s schedulable (last scheduling_reason=%q)", workerID, last)
			}
			worker, err := c.GetWorker(ctx, workerID)
			if err != nil {
				continue
			}
			last = worker.SchedulingReason
			if worker.Status == model.WorkerStatusOnline && !worker.SchedulingDisabled {
				return nil
			}
		}
	}
}

// WaitForWorkerHealthy 等待 worker 变为 online 且 health_state=healthy。
// region 未知时 server 会把 worker 标记为 unhealthy，用它确认 region 接线正确。
func (c *ServerClient) WaitForWorkerHealthy(ctx context.Context, workerID string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	var last string
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if time.Now().After(deadline) {
				return fmt.Errorf("timeout waiting for worker %s healthy (last health_state=%q)", workerID, last)
			}
			worker, err := c.GetWorker(ctx, workerID)
			if err != nil {
				continue
			}
			last = worker.HealthState
			if worker.Status == model.WorkerStatusOnline && worker.HealthState == "healthy" {
				return nil
			}
		}
	}
}

// InsightRun 对应 server 返回的一次 insight 运行汇总（文件数/字节数）。
type InsightRun struct {
	RunAt         time.Time `json:"run_at"`
	SnapshotCount int       `json:"snapshot_count"`
	BytesDone     int64     `json:"bytes_done"`
	FilesDone     int64     `json:"files_done"`
}

// GetInsightRuns 读取某个 insight 任务的运行历史（GET /api/tasks/{id}/insight/history）。
// insight 任务不搬数据，统计结果（文件数/总字节）落在这里。
func (c *ServerClient) GetInsightRuns(ctx context.Context, taskID string) ([]InsightRun, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", c.baseURL+"/api/tasks/"+taskID+"/insight/history", nil)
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
		return nil, fmt.Errorf("get insight history failed: status=%d, body=%s", resp.StatusCode, b)
	}
	var wrapper struct {
		Runs []InsightRun `json:"runs"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&wrapper); err != nil {
		return nil, err
	}
	return wrapper.Runs, nil
}

// RetryShard 重试一个处于 failed / interrupted 的分片（POST /api/shards/{id}/retry）。
// 成功返回 200 与回退到 pending 的 shard；分片状态不允许时 server 返回 409，
// 任务已取消/删除时同样 409。返回 (statusCode, shard, body)。
func (c *ServerClient) RetryShard(ctx context.Context, shardID string) (int, *model.Shard, string) {
	req, err := http.NewRequestWithContext(ctx, "POST", c.baseURL+"/api/shards/"+shardID+"/retry", nil)
	if err != nil {
		return 0, nil, err.Error()
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, nil, err.Error()
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, nil, string(body)
	}
	var shard model.Shard
	if err := json.Unmarshal(body, &shard); err != nil {
		return resp.StatusCode, nil, string(body)
	}
	return resp.StatusCode, &shard, string(body)
}

// RetryFailedShards retries every failed or interrupted shard of a task
// (POST /api/tasks/{id}/retry-failed-shards). Returns (statusCode, retried
// count, body).
func (c *ServerClient) RetryFailedShards(ctx context.Context, taskID string) (int, int, string) {
	req, err := http.NewRequestWithContext(ctx, "POST", c.baseURL+"/api/tasks/"+taskID+"/retry-failed-shards", nil)
	if err != nil {
		return 0, 0, err.Error()
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, 0, err.Error()
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, 0, string(body)
	}
	var out struct {
		RetriedShards int `json:"retried_shards"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return resp.StatusCode, 0, string(body)
	}
	return resp.StatusCode, out.RetriedShards, string(body)
}

// UpdateRegionManifestDir configures the per-region shared manifest directory.
// It resolves the region's API ID (built-in or custom) before updating.
func (c *ServerClient) UpdateRegionManifestDir(ctx context.Context, code, dir string) error {
	listReq, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/api/regions", nil)
	if err != nil {
		return err
	}
	listResp, err := c.httpClient.Do(listReq)
	if err != nil {
		return err
	}
	var listed struct {
		Items []struct {
			ID   string `json:"id"`
			Code string `json:"code"`
			Name string `json:"name"`
		} `json:"items"`
	}
	err = json.NewDecoder(listResp.Body).Decode(&listed)
	listResp.Body.Close()
	if err != nil {
		return err
	}
	id, name := "", ""
	for _, item := range listed.Items {
		if item.Code == code {
			id, name = item.ID, item.Name
			break
		}
	}
	if id == "" {
		return fmt.Errorf("region %q not found", code)
	}
	data, _ := json.Marshal(map[string]string{"code": code, "name": name, "manifest_dir": dir})
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.baseURL+"/api/regions/"+id, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("update region %q manifest_dir failed: status=%d body=%s", code, resp.StatusCode, b)
	}
	return nil
}
