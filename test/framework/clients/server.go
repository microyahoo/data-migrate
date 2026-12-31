package clients

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

// ServerClient 封装与 dataflux server 的交互
type ServerClient struct {
	baseURL    string
	httpClient *http.Client
}

// NewServerClient 创建 server 客户端
func NewServerClient(baseURL string) *ServerClient {
	return &ServerClient{
		baseURL: baseURL,
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
		},
	}
}

// uncappedShardLimit stands in for "no per-task shard limit" on the create path.
// Create treats 0 and an omitted field alike, both meaning the server default, so
// the only way to ask for no task-level cap is a value large enough never to bind.
// It is also the API's hard ceiling. Only an administrator may set it; the e2e
// server runs with auth disabled, so every request is an administrator's.
const uncappedShardLimit = 100000

// CreateTaskRequest 是创建任务的请求参数。字段对应 server 的 create*TaskRequest
// （见 internal/api/openapi.go）。TaskType 为空时默认 sync。source_fs/destination_fs
// 用 "remotename:path" 格式，region 由对应 remote 的 dm_region 间接决定。
type CreateTaskRequest struct {
	TaskType       string // sync / landing / warmup / insight，空=sync
	Name           string
	SourceFS       string
	DestinationFS  string
	ConflictPolicy string   // sync/landing/warmup 用，默认 overwrite；可选 skip/newest/checksum
	PinnedWorkers  []string // 可选：固定分配到指定 worker
	DryRun         bool     // 可选：只模拟不真正搬数据
	Links          bool     // 可选：rclone --links，拷贝符号链接（本地直搬还原为链接，跨 SFTP 存为 .rclonelink）
	MinAgeDays     int      // 可选：只拷贝 mtime 早于 N 天的文件（rclone --min-age）
	MinAgeDate     string   // 可选：只拷贝修改时间早于该 RFC3339 时间的文件
	BWLimit        string   // 可选：每个分片作业的带宽上限（rclone --bwlimit，如 "1M"）
	// Priority, when non-nil, sends an explicit dispatch priority, including 0.
	// nil omits the field so the server applies its per-type default (sync 0,
	// landing/warmup -1).
	Priority *int

	// 指定清单相关字段。
	FilterType    string   // all / file_list / dir_list，空=all
	FilterPaths   []string // 内联清单（相对源目录，或源目录下的绝对路径）
	FilesPerShard int      // file_list 每个分片的文件数，0=server 默认
	DirsPerShard  int      // dir_list 每个分片的目录数，0=server 默认
	ManifestMode  bool     // 清单经 /paths-file 另行上传，创建后停在 importing
	ListFirstCopy bool     // 先列举源端再生成 file_list 分片（list-first copy）
	// CapacitySharding opts a sync file_list task into sampling-based sharding.
	// It conflicts with FilesPerShard, dir_list, list_first_copy and diff_precheck.
	CapacitySharding bool

	// 以下是校验用例需要的字段，对应 server 的 create*TaskRequest。
	Schedule           string // 5 段 cron，Asia/Shanghai 时区
	DelayHours         int    // 延迟启动小时数，上限 168
	Transfers          int    // 并行传输数，1-64
	Checkers           int    // 并行校验数，1-256
	MaxShardsPerWorker int    // 每 worker 分片上限，0-100000
	// OmitShardLimit sends the create request without max_shards_per_worker, which
	// the server resolves to its default. Every other request pins an uncapped
	// value, so a test that wants to observe the default has to say so explicitly.
	OmitShardLimit bool
	DiffPrecheck   bool // 传输前 diff，要求 conflict_policy=skip 且 sync
}

// taskBody 把 CreateTaskRequest 转成 POST /api/tasks/{type} 的 JSON body，
// CreateTask 与 CreateTaskExpectError 共用，保证两者发的请求一致。
func taskBody(req CreateTaskRequest) (string, map[string]any) {
	taskType := req.TaskType
	if taskType == "" {
		taskType = "sync"
	}

	body := map[string]any{
		"name":      req.Name,
		"source_fs": req.SourceFS,
	}
	// insight 没有目标端，也没有 conflict_policy / dry_run。
	if taskType != "insight" {
		body["destination_fs"] = req.DestinationFS
		conflict := req.ConflictPolicy
		if conflict == "" {
			conflict = "overwrite"
		}
		body["conflict_policy"] = conflict
		if req.DryRun {
			body["dry_run"] = true
		}
		if req.MinAgeDays > 0 {
			body["min_age_days"] = req.MinAgeDays
		}
		if req.MinAgeDate != "" {
			body["min_age_date"] = req.MinAgeDate
		}
	}
	// links 与任务类型无关地照常发送：insight 不支持它，由 server 显式拒绝，
	// 用例需要能构造这种请求来验证校验。
	if req.Links {
		body["links"] = true
	}
	if len(req.PinnedWorkers) > 0 {
		body["pinned_workers"] = req.PinnedWorkers
	}
	if req.FilterType != "" {
		body["filter_type"] = req.FilterType
	}
	if len(req.FilterPaths) > 0 {
		body["filter_paths"] = req.FilterPaths
	}
	if req.FilesPerShard > 0 {
		body["files_per_shard"] = req.FilesPerShard
	}
	if req.CapacitySharding {
		body["capacity_sharding"] = true
	}
	if req.DirsPerShard > 0 {
		body["dirs_per_shard"] = req.DirsPerShard
	}
	if req.Schedule != "" {
		body["schedule"] = req.Schedule
	}
	if req.DelayHours > 0 {
		body["delay_hours"] = req.DelayHours
	}
	if req.Transfers != 0 {
		body["transfers"] = req.Transfers
	}
	if req.BWLimit != "" {
		body["bw_limit"] = req.BWLimit
	}
	if req.Checkers != 0 {
		body["checkers"] = req.Checkers
	}
	if req.Priority != nil {
		body["priority"] = *req.Priority
	}
	// Send a shard limit unless the test asks to omit it. A create request that
	// omits the field resolves to the server default of 1, which holds a task to one
	// concurrent shard per worker; the transfer tests exercise behaviour with many
	// shards in flight, so they pin the older uncapped behaviour explicitly.
	// MaxShardsPerWorker still wins when a test sets it, and OmitShardLimit exists
	// for the one test that checks what the default actually is.
	if !req.OmitShardLimit {
		limit := req.MaxShardsPerWorker
		if limit == 0 {
			limit = uncappedShardLimit
		}
		body["max_shards_per_worker"] = limit
	}
	if req.DiffPrecheck {
		body["diff_precheck"] = true
	}
	if req.ManifestMode {
		body["manifest_mode"] = true
	}
	if req.ListFirstCopy {
		body["list_first_copy"] = true
	}
	return taskType, body
}

// CreateTask 按真实 API 创建任务，返回创建后的 Task（含 server 分配的 ID）。
func (c *ServerClient) CreateTask(ctx context.Context, req CreateTaskRequest) (*model.Task, error) {
	taskType, body := taskBody(req)

	data, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}

	endpoint := c.baseURL + "/api/tasks/" + taskType
	httpReq, err := http.NewRequestWithContext(ctx, "POST", endpoint, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("create %s task failed: status=%d, body=%s", taskType, resp.StatusCode, b)
	}

	var task model.Task
	if err := json.NewDecoder(resp.Body).Decode(&task); err != nil {
		return nil, fmt.Errorf("decode response: %w", err)
	}
	return &task, nil
}

// GetTask 获取任务详情
func (c *ServerClient) GetTask(ctx context.Context, taskID string) (*model.Task, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", c.baseURL+"/api/tasks/"+taskID, nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("get task failed: status=%d", resp.StatusCode)
	}

	var task model.Task
	if err := json.NewDecoder(resp.Body).Decode(&task); err != nil {
		return nil, err
	}

	return &task, nil
}

// ListTasks 列出所有任务
func (c *ServerClient) ListTasks(ctx context.Context, filters map[string]string) ([]*model.Task, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", c.baseURL+"/api/tasks", nil)
	if err != nil {
		return nil, err
	}

	// TODO: 添加查询参数支持
	if len(filters) > 0 {
		q := req.URL.Query()
		for k, v := range filters {
			q.Add(k, v)
		}
		req.URL.RawQuery = q.Encode()
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("list tasks failed: status=%d", resp.StatusCode)
	}

	// GET /api/tasks 返回 {items:[...], total, page, size, facets}，不是裸数组。
	var wrapper struct {
		Items []*model.Task `json:"items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&wrapper); err != nil {
		return nil, err
	}
	return wrapper.Items, nil
}

// CancelTask 停止/取消任务。真实端点是 POST /api/tasks/{id}/stop，取消后 task
// 先进入 canceling，最终到 canceled。
func (c *ServerClient) CancelTask(ctx context.Context, taskID string) error {
	req, err := http.NewRequestWithContext(ctx, "POST", c.baseURL+"/api/tasks/"+taskID+"/stop", nil)
	if err != nil {
		return err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("stop task failed: status=%d, body=%s", resp.StatusCode, body)
	}

	return nil
}

// ScanTask 重跑/重新扫描一个已有任务（POST /api/tasks/{id}/scan）。
func (c *ServerClient) ScanTask(ctx context.Context, taskID string) error {
	status, body := c.scan(ctx, taskID)
	if status != http.StatusOK {
		return fmt.Errorf("scan task failed: status=%d, body=%s", status, body)
	}
	return nil
}

// ScanTaskExpectError 尝试重跑并期望失败，返回 (statusCode, body)。
func (c *ServerClient) ScanTaskExpectError(ctx context.Context, taskID string) (int, string) {
	return c.scan(ctx, taskID)
}

func (c *ServerClient) scan(ctx context.Context, taskID string) (int, string) {
	req, err := http.NewRequestWithContext(ctx, "POST", c.baseURL+"/api/tasks/"+taskID+"/scan", nil)
	if err != nil {
		return 0, err.Error()
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}

// ListWorkers 列出所有 worker
func (c *ServerClient) ListWorkers(ctx context.Context) ([]*model.Worker, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", c.baseURL+"/api/workers", nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("list workers failed: status=%d", resp.StatusCode)
	}

	var workers []*model.Worker
	if err := json.NewDecoder(resp.Body).Decode(&workers); err != nil {
		return nil, err
	}

	return workers, nil
}

// GetWorker 获取 worker 详情
func (c *ServerClient) GetWorker(ctx context.Context, workerID string) (*model.Worker, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", c.baseURL+"/api/workers/"+workerID, nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("get worker failed: status=%d", resp.StatusCode)
	}

	var worker model.Worker
	if err := json.NewDecoder(resp.Body).Decode(&worker); err != nil {
		return nil, err
	}

	return &worker, nil
}

// SetWorkerSchedulingDisabled toggles whether the scheduler may assign new
// shards to a worker. The Agent stays connected and in-flight attempts keep
// running; only new placements stop. Used to simulate "no schedulable Worker
// in this region" without killing the process.
func (c *ServerClient) SetWorkerSchedulingDisabled(ctx context.Context, workerID string, disabled bool) (*model.Worker, error) {
	data, err := json.Marshal(map[string]any{"disabled": disabled})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", c.baseURL+"/api/workers/"+workerID+"/scheduling", bytes.NewReader(data))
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
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("set worker scheduling failed: status=%d body=%s", resp.StatusCode, body)
	}

	var worker model.Worker
	if err := json.NewDecoder(resp.Body).Decode(&worker); err != nil {
		return nil, err
	}
	return &worker, nil
}

// DeleteWorker removes an offline worker registration. A connected Agent can
// register the same Worker ID again when it reconnects.
func (c *ServerClient) DeleteWorker(ctx context.Context, workerID string) error {
	req, err := http.NewRequestWithContext(ctx, "DELETE", c.baseURL+"/api/workers/"+workerID, nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("delete worker failed: status=%d body=%s", resp.StatusCode, body)
	}
	return nil
}

// FsStatResponse is the payload of GET /api/fs/stat.
type FsStatResponse struct {
	Exists bool  `json:"exists"`
	IsDir  *bool `json:"is_dir,omitempty"`
}

// StatFsPath probes one remote path through GET /api/fs/stat. It also returns
// the raw status and body so callers can assert rejections such as a path
// outside the remote's mount points.
func (c *ServerClient) StatFsPath(ctx context.Context, fs, remote, region string) (FsStatResponse, int, string, error) {
	query := url.Values{}
	query.Set("fs", fs)
	query.Set("remote", remote)
	query.Set("region", region)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/api/fs/stat?"+query.Encode(), nil)
	if err != nil {
		return FsStatResponse{}, 0, "", err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return FsStatResponse{}, 0, "", err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return FsStatResponse{}, resp.StatusCode, string(body), nil
	}
	var out FsStatResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return FsStatResponse{}, resp.StatusCode, string(body), err
	}
	return out, resp.StatusCode, string(body), nil
}

// FsListDirsResponse is the payload of GET /api/fs/list-dirs.
type FsListDirsResponse struct {
	Dirs      []string `json:"dirs"`
	Truncated bool     `json:"truncated"`
}

// ListFsDirs lists the immediate children of fs+remote. The status and raw
// body are returned so callers can assert the directory-not-found contract.
func (c *ServerClient) ListFsDirs(ctx context.Context, fs, remote, region string) (FsListDirsResponse, int, string, error) {
	query := url.Values{}
	query.Set("fs", fs)
	query.Set("remote", remote)
	query.Set("region", region)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/api/fs/list-dirs?"+query.Encode(), nil)
	if err != nil {
		return FsListDirsResponse{}, 0, "", err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return FsListDirsResponse{}, 0, "", err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return FsListDirsResponse{}, resp.StatusCode, string(body), nil
	}
	var out FsListDirsResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return FsListDirsResponse{}, resp.StatusCode, string(body), err
	}
	return out, resp.StatusCode, string(body), nil
}

// WaitForTaskStatus 等待任务达到指定状态
func (c *ServerClient) WaitForTaskStatus(ctx context.Context, taskID string, status model.TaskStatus, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if time.Now().After(deadline) {
				return fmt.Errorf("timeout waiting for task %s to reach status %s", taskID, status)
			}

			task, err := c.GetTask(ctx, taskID)
			if err != nil {
				continue
			}

			if task.Status == status {
				return nil
			}
		}
	}
}

// WaitForWorkerOnline 等待 worker 上线
func (c *ServerClient) WaitForWorkerOnline(ctx context.Context, workerID string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if time.Now().After(deadline) {
				return fmt.Errorf("timeout waiting for worker %s to come online", workerID)
			}

			worker, err := c.GetWorker(ctx, workerID)
			if err != nil {
				continue
			}

			if worker.Status == model.WorkerStatusOnline {
				return nil
			}
		}
	}
}

// StopTask 取消任务并返回 (statusCode, body)。与 CancelTask 的区别是它不把
// 非 200 当作错误，方便校验用例断言 409。
func (c *ServerClient) StopTask(ctx context.Context, taskID string) (int, string) {
	req, err := http.NewRequestWithContext(ctx, "POST", c.baseURL+"/api/tasks/"+taskID+"/stop", nil)
	if err != nil {
		return 0, err.Error()
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}

// DeleteTask 删除任务（DELETE /api/tasks/{id}）。删除是异步的：handler 先写
// deleting tombstone 并请求 Agent 停掉在途 attempt，等所有 shard 到达终态后
// 才真正删行。因此这里返回 (statusCode, nil) 由调用方轮询 GetTask 直到 404。
// 已删除的任务再删一次返回 404。
func (c *ServerClient) DeleteTask(ctx context.Context, taskID string) (int, error) {
	req, err := http.NewRequestWithContext(ctx, "DELETE", c.baseURL+"/api/tasks/"+taskID, nil)
	if err != nil {
		return 0, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusNotFound {
		return resp.StatusCode, fmt.Errorf("delete task failed: status=%d, body=%s", resp.StatusCode, body)
	}
	return resp.StatusCode, nil
}

// ShareTask 为任务签发新的只读分享 token（POST /api/tasks/{id}/share）。
// 每次调用都会轮换 token，旧 token 立即失效。
func (c *ServerClient) ShareTask(ctx context.Context, taskID string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, "POST", c.baseURL+"/api/tasks/"+taskID+"/share", nil)
	if err != nil {
		return "", err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("share task failed: status=%d, body=%s", resp.StatusCode, body)
	}
	var out struct {
		ShareToken string `json:"share_token"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return "", fmt.Errorf("decode share token: %w", err)
	}
	return out.ShareToken, nil
}

// SetTaskVisibility 设置任务是否公开（PUT /api/tasks/{id}/visibility）。
// is_public 必须显式给出，server 把缺失/null 当作 400 处理。
// 返回 (statusCode, body, error)。
func (c *ServerClient) SetTaskVisibility(ctx context.Context, taskID string, isPublic bool) (int, string, error) {
	data, _ := json.Marshal(map[string]any{"is_public": isPublic})
	req, err := http.NewRequestWithContext(ctx, "PUT", c.baseURL+"/api/tasks/"+taskID+"/visibility", bytes.NewReader(data))
	if err != nil {
		return 0, err.Error(), err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err.Error(), err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, string(body), fmt.Errorf("set visibility failed: status=%d, body=%s", resp.StatusCode, body)
	}
	return resp.StatusCode, string(body), nil
}

// PatchTask 局部更新任务（PATCH /api/tasks/{id}）。patch 直接作为 JSON body。
// 返回 (statusCode, body) —— 校验用例需要读 400/409 的具体文案，因此非 2xx
// 不转成 error。
func (c *ServerClient) PatchTask(ctx context.Context, taskID string, patch map[string]any) (int, string, error) {
	data, err := json.Marshal(patch)
	if err != nil {
		return 0, "", err
	}
	req, err := http.NewRequestWithContext(ctx, "PATCH", c.baseURL+"/api/tasks/"+taskID, bytes.NewReader(data))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body), nil
}

// GetTaskWithShare 用分享 token 读取任务详情（GET /api/tasks/{id}?share=...）。
// 注意：auth 关闭时调用者是 admin，即使 token 错误也会 200 —— 因此本方法只能
// 验证"能读"，不能验证"token 被拒绝"。
func (c *ServerClient) GetTaskWithShare(ctx context.Context, taskID, share string) (*model.Task, int, error) {
	u := c.baseURL + "/api/tasks/" + taskID
	if share != "" {
		u += "?share=" + url.QueryEscape(share)
	}
	req, err := http.NewRequestWithContext(ctx, "GET", u, nil)
	if err != nil {
		return nil, 0, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, resp.StatusCode, fmt.Errorf("get task with share failed: status=%d, body=%s", resp.StatusCode, body)
	}
	var task model.Task
	if err := json.Unmarshal(body, &task); err != nil {
		return nil, resp.StatusCode, err
	}
	return &task, resp.StatusCode, nil
}

// TaskStats 读取任务汇总（GET /api/tasks/stats），返回 total / active / by_type。
func (c *ServerClient) TaskStats(ctx context.Context) (total, active int, byType map[string]int, err error) {
	req, err := http.NewRequestWithContext(ctx, "GET", c.baseURL+"/api/tasks/stats", nil)
	if err != nil {
		return 0, 0, nil, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, 0, nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return 0, 0, nil, fmt.Errorf("task stats failed: status=%d, body=%s", resp.StatusCode, body)
	}
	var out struct {
		Total  int            `json:"total"`
		Active int            `json:"active"`
		ByType map[string]int `json:"by_type"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return 0, 0, nil, err
	}
	return out.Total, out.Active, out.ByType, nil
}

// ListTaskShards 分页读取任务的分片（GET /api/tasks/{id}/shards）。响应是
// {items,total,page,size,has_live,workers} 包装对象，不是裸数组。
func (c *ServerClient) ListTaskShards(ctx context.Context, taskID string, query map[string]string) ([]*model.Shard, int, error) {
	u := c.baseURL + "/api/tasks/" + taskID + "/shards"
	if len(query) > 0 {
		q := url.Values{}
		for k, v := range query {
			q.Set(k, v)
		}
		u += "?" + q.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, "GET", u, nil)
	if err != nil {
		return nil, 0, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, 0, fmt.Errorf("list shards failed: status=%d, body=%s", resp.StatusCode, body)
	}
	var out struct {
		Items []*model.Shard `json:"items"`
		Total int            `json:"total"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, 0, fmt.Errorf("decode shards: %w", err)
	}
	return out.Items, out.Total, nil
}
