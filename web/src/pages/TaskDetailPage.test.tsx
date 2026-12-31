import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest'
import { act, render, screen, waitFor, fireEvent, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { MemoryRouter, Routes, Route } from 'react-router-dom'
import { ApiError } from '@/api/client'
import { TaskDetailPage, manifestProgressDetail } from './TaskDetailPage'
import { ToastViewport, useToastStore } from '@/components/shared/Toast'
import { useAuthStore } from '@/stores/auth'
import { useProgressStore } from '@/stores/progress'
import type { FilterPathsResponse, Shard, ShardLogsResponse, Task, TaskErrorHistoryItem, TaskRunsResponse } from '@/api/types'

const api = vi.hoisted(() => ({
  getTask: vi.fn(),
  listTaskFilterPaths: vi.fn(),
  listTaskRuns: vi.fn(),
  listShards: vi.fn(),
  listShardLogs: vi.fn(),
  listTaskErrors: vi.fn(),
  listInsightHistory: vi.fn(),
  retryShard: vi.fn(),
  retryFailedShards: vi.fn(),
  resolveRCDAssignment: vi.fn(),
  scanTask: vi.fn(),
  stopTask: vi.fn(),
  deleteTask: vi.fn(),
  updateTask: vi.fn(),
  shareTask: vi.fn(),
  setTaskPublic: vi.fn(),
}))
const insightApi = vi.hoisted(() => ({
  getInsightTask: vi.fn(),
  // 属性清单的下载入口。真实实现是纯函数，这里镜像同一形状。
  insightAttrsFileURL: (id: string, shareToken?: string) =>
    `/api/insight/manifests/${encodeURIComponent(id)}/attrs-file${
      shareToken ? `?share=${encodeURIComponent(shareToken)}` : ''
    }`,
}))
// Mirror the real taskDetailQuery: share one cache entry, fall back to the
// insight endpoint. It delegates to the mocked getTask/getInsightTask so the
// existing call-count assertions still observe the underlying fetchers.
const taskDetailQuery = vi.hoisted(() => (id: string, shareToken?: string) => ({
  queryKey: ['task', id, shareToken || ''],
  queryFn: async () => {
    try {
      return await api.getTask(id, shareToken || undefined)
    } catch {
      return await insightApi.getInsightTask(id)
    }
  },
  enabled: !!id,
}))

const dialogs = vi.hoisted(() => ({
  confirmDialog: vi.fn(),
  alertDialog: vi.fn(),
}))

vi.mock('@/api/tasks', () => ({ ...api, taskDetailQuery }))
vi.mock('@/api/manifests', () => insightApi)
vi.mock('@/components/shared/ConfirmDialog', () => dialogs)

function makeTask(overrides: Partial<Task>): Task {
  return {
    id: 't1',
    name: 'sync-prod-daily',
    task_type: 'sync',
    owner: 'alice',
    source_fs: 's3box:/data/a',
    destination_fs: 's3box:/data/b',
    priority: 0,
    status: 'running',
    shards_total: 10,
    shards_done: 6,
    shards_running: 1,
    shards_failed: 1,
    progress_pct: 60,
    shard_bytes_done: 2048,
    shard_files_done: 100,
    avg_speed: 1024 * 1024,
    bw_limit: '10M',
    transfers: 8,
    conflict_policy: 'newest',
    created_at: '2026-09-04T00:00:00Z',
    updated_at: '2026-09-04T00:00:00Z',
    ...overrides,
  }
}

function makeShard(overrides: Partial<Shard>): Shard {
  return {
    id: 'shard-ok-1',
    task_id: 't1',
    path_prefix: '/data/a/report.csv',
    status: 'succeeded',
    retries: 0,
    bytes_done: 1024,
    files_done: 1,
    worker_id: 'w1',
    attempt_id: 'attempt-current',
    created_at: '2026-09-04T00:00:00Z',
    updated_at: '2026-09-04T00:00:00Z',
    ...overrides,
  }
}

function makeError(): TaskErrorHistoryItem {
  return {
    event_id: 'evt1',
    event_type: 'job_failed',
    task_id: 't1',
    shard_id: 'shard-bad-1',
    attempt_id: 'att1',
    worker_id: 'w1',
    stage: 'transfer',
    status: 'failed',
    error: { user_message: 'source read timeout', retryable: true },
    occurred_at: '2026-09-04T00:00:00Z',
  }
}

const shardList = {
  items: [
    makeShard({}),
    makeShard({
      id: 'shard-bad-1',
      path_prefix: '/data/b/other.csv',
      status: 'failed',
      last_error: 'raw boom detail',
      error_detail: { user_message: 'boom', retryable: true, stage: 'transfer' },
    }),
  ],
  total: 2,
  page: 1,
  size: 10,
  has_live: false,
  workers: [{ id: 'w1', region: 'idc', ip_address: '10.0.0.11' }],
}

function renderDetail(
  taskOverrides: Partial<Task> = {},
  route = '/task/t1',
  filterPathsResponse: FilterPathsResponse = { items: [], total: 0, page: 1, size: 100 },
  runs: TaskRunsResponse = { items: [], total: 0, page: 1, size: 10 },
) {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  api.getTask.mockResolvedValue(makeTask(taskOverrides))
  // The detail response no longer carries run_count/latest_run, so the page
  // fetches history from the runs endpoint instead. Tests describe it here.
  api.listTaskRuns.mockResolvedValue(runs)
  api.listTaskFilterPaths.mockResolvedValue(filterPathsResponse)
  api.listShards.mockResolvedValue(shardList)
  api.listTaskErrors.mockResolvedValue({ items: [makeError()], total: 1, page: 1, size: 10 })
  api.listInsightHistory.mockResolvedValue({ runs: [], run_at: '', items: [], total: 0, page: 1, size: 50 })
  const utils = render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter initialEntries={[route]}>
        <Routes>
          <Route path="/task/:id" element={<TaskDetailPage />} />
          <Route path="/tasks" element={<div>任务列表页</div>} />
        </Routes>
        <ToastViewport />
      </MemoryRouter>
    </QueryClientProvider>,
  )
  return { ...utils, queryClient }
}

/**
 * StatBox 的结构是「值 div + 标签 div」包在一个外壳里，所以按标签取父节点
 * 才能同时看到值和标签。
 */
function statBoxText(label: string): string {
  return screen.getByText(label).parentElement?.textContent ?? ''
}

/**
 * 执行详情卡是 dl/dt/dd 结构：标签在 dt，值在兄弟 dd，所以要取父节点。
 */
function rowText(label: string): string {
  const dt = screen.getByText(label)
  return dt.parentElement?.textContent ?? ''
}

beforeEach(() => {
  vi.clearAllMocks()
  useToastStore.setState({ toasts: [] })
  useProgressStore.getState().clearProgress('t1')
  insightApi.getInsightTask.mockRejectedValue(new Error('not an insight task'))
  dialogs.confirmDialog.mockResolvedValue(true)
  dialogs.alertDialog.mockResolvedValue(undefined)
  useAuthStore.setState({
    user: {
      username: 'alice',
      console_max_shards_per_worker: 2,
      capabilities: { 'task.execute': true, 'task.delete': true, 'task.update': true, 'task.create': true, 'shard.retry': true },
    },
    capabilities: { 'task.execute': true, 'task.delete': true, 'task.update': true, 'task.create': true, 'shard.retry': true },
    loading: false,
  })
})

describe('TaskDetailPage', () => {
  it('does not add fixed polling to a public task detail', async () => {
    vi.useFakeTimers()
    const { unmount } = renderDetail({ is_public: true, status: 'completed' })
    try {
      await act(async () => { await vi.advanceTimersByTimeAsync(100) })
      expect(screen.getByText('sync-prod-daily')).toBeInTheDocument()
      const requests = api.getTask.mock.calls.length

      await act(async () => { await vi.advanceTimersByTimeAsync(30000) })

      expect(api.getTask.mock.calls.length).toBe(requests)
    } finally {
      unmount()
      vi.useRealTimers()
    }
  })
  it('links the uploaded manifest when the archive is ready', async () => {
    renderDetail({
      manifest_mode: true,
      manifest_file_name: 'paths.txt',
      manifest_download_status: 'ready',
    })
    const link = await screen.findByRole('link', { name: /paths\.txt/ })
    expect(link).toHaveAttribute('href', '/api/tasks/t1/manifest-file')
  })

  it('keeps the share token on the manifest download link', async () => {
    renderDetail(
      {
        read_only: true,
        manifest_mode: true,
        manifest_file_name: 'paths.txt',
        manifest_download_status: 'ready',
      },
      '/task/t1?share=share-123',
    )
    const link = await screen.findByRole('link', { name: /paths\.txt/ })
    expect(link).toHaveAttribute('href', '/api/tasks/t1/manifest-file?share=share-123')
  })

  it('shows the manifest upload state', async () => {
    renderDetail({
      manifest_mode: true,
      manifest_file_name: 'paths.txt',
      manifest_download_status: 'uploading',
    })
    expect(await screen.findByText(/清单文件上传中/)).toBeInTheDocument()
  })

  it('asks for a re-upload when the manifest archive failed', async () => {
    renderDetail({
      manifest_mode: true,
      manifest_file_name: 'paths.txt',
      manifest_download_status: 'failed',
      manifest_download_error: '清单文件上传失败，请重新上传清单',
    })
    expect(await screen.findByText(/paths\.txt（归档失败：清单文件上传失败，请重新上传清单）/)).toBeInTheDocument()
    // The retry endpoint is gone; the detail page must offer the re-upload it
    // tells the user about, or the failed archive is unrecoverable.
    expect(screen.getByRole('button', { name: '重新上传清单' })).toBeInTheDocument()
  })

  it('offers landing manifest re-upload with landing.update rather than landing.create', async () => {
    useAuthStore.setState({
      user: { username: 'alice', capabilities: { 'landing.create': true, 'landing.update': true } },
      capabilities: { 'landing.create': true, 'landing.update': true },
      loading: false,
    })
    renderDetail({
      task_type: 'landing',
      manifest_mode: true,
      manifest_file_name: 'paths.txt',
      manifest_download_status: 'failed',
    })
    expect(await screen.findByText(/paths\.txt（归档失败）/)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: '重新上传清单' })).toBeInTheDocument()
  })

  it('hides landing manifest re-upload without landing.update even with landing.create', async () => {
    useAuthStore.setState({
      user: { username: 'alice', capabilities: { 'landing.create': true, 'landing.update': false } },
      capabilities: { 'landing.create': true, 'landing.update': false },
      loading: false,
    })
    renderDetail({
      task_type: 'landing',
      manifest_mode: true,
      manifest_file_name: 'paths.txt',
      manifest_download_status: 'failed',
    })
    expect(await screen.findByText(/paths\.txt（归档失败）/)).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: '重新上传清单' })).not.toBeInTheDocument()
  })

  it('renders task header, progress stats and shard rows', async () => {
    renderDetail()
    expect(await screen.findByText('sync-prod-daily')).toBeInTheDocument()
    expect(screen.getByText('传输进度')).toBeInTheDocument()
    // Progress counts completed shards only: 6 done of 10 -> 60%
    expect(screen.getByText('60%')).toBeInTheDocument()
    expect(screen.getByText('shard-ok-1')).toBeInTheDocument()
    expect(screen.getByText('shard-bad-1')).toBeInTheDocument()
    expect(screen.getByText('成功')).toBeInTheDocument()
    expect(screen.getAllByText('失败').length).toBeGreaterThan(0)
  })

  it('reports a failed shard read instead of rendering an empty table', async () => {
    // The shard list now fails as a whole when the liveness probe fails; an
    // initial load error must not read as "this task has no shards".
    api.listShards.mockRejectedValueOnce(new ApiError('database unavailable', 500))
    renderDetail()
    expect(await screen.findByText('分片加载失败，请稍后重试')).toBeInTheDocument()
    expect(screen.queryByText('暂无分片数据')).not.toBeInTheDocument()
  })

  it('shows the cron strategy and next run for a scheduled sync task', async () => {
    renderDetail({
      schedule: '0 2 * * *',
      next_run_at: '2026-09-05T02:00:00Z',
    })
    expect(await screen.findByText('执行策略')).toBeInTheDocument()
    // The expression is interpreted in the server's zone, so the detail view
    // says which one instead of leaving it implicit.
    expect(screen.getAllByText(/Asia\/Shanghai/).length).toBeGreaterThan(0)
    expect(screen.getByText(/每天 02:00/)).toBeInTheDocument()
    expect(screen.getByText('下次执行')).toBeInTheDocument()
  })

  it('hides the schedule card entirely for a plain manual task', async () => {
    // No schedule and at most one run: nothing about scheduling applies, so the
    // card is not rendered at all rather than showing a lone 手动 badge.
    renderDetail({ run_count: 1 })
    expect(await screen.findByText('sync-prod-daily')).toBeInTheDocument()
    expect(screen.queryByText('执行策略')).not.toBeInTheDocument()
    expect(screen.queryByText('执行频率')).not.toBeInTheDocument()
  })

  it('keeps history and offers 开启定时 after the schedule is switched off', async () => {
    // Disabling a schedule clears it but leaves the executions behind, so the
    // card stays, with its history, and the schedule can be armed again.
    renderDetail(
      { schedule: '', last_run_at: '2026-09-04T03:00:00Z' },
      '/task/t1',
      { items: [], total: 0, page: 1, size: 100 },
      { items: [{ run_number: 1, status: 'success', started_at: '2026-09-04T03:00:00Z', finished_at: '2026-09-04T03:02:00Z', duration_ms: 120000 }], total: 3, page: 1, size: 10 },
    )
    expect(await screen.findByText('执行策略')).toBeInTheDocument()
    expect(screen.getByText('手动')).toBeInTheDocument()
    expect(screen.queryByText('执行频率')).not.toBeInTheDocument()
    expect(screen.getByText('执行记录')).toBeInTheDocument()
    expect(screen.getByText('共 3 次')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: '开启定时' })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: '关闭定时' })).not.toBeInTheDocument()
  })

  it('collapses the history to the newest run', async () => {
    renderDetail(
      { schedule: '*/2 * * * *' },
      '/task/t1',
      { items: [], total: 0, page: 1, size: 100 },
      { items: [{ run_number: 1, status: 'success', started_at: '2026-09-04T03:00:00Z', finished_at: '2026-09-04T03:02:00Z', duration_ms: 120000 }], total: 3, page: 1, size: 10 },
    )
    expect(await screen.findByText('执行策略')).toBeInTheDocument()
    // The history query resolves independently of the card. Wait for the
    // collapsed row itself: the "执行记录" heading (and 暂无执行记录) is already
    // rendered before the request lands, so waiting for it proves nothing.
    expect(await screen.findByText('最新一次')).toBeInTheDocument()
    const card = screen.getByText('执行策略').closest('div')?.parentElement?.parentElement as HTMLElement
    expect(within(card).getByText('已完成')).toBeInTheDocument()
    expect(within(card).getByText('最新一次')).toBeInTheDocument()
    expect(within(card).getByText('耗时 2 分')).toBeInTheDocument()
    // Page 1 is fetched to render the collapsed row; older pages are not
    // requested until the user expands.
    await waitFor(() => expect(api.listTaskRuns).toHaveBeenCalledTimes(1))
    expect(api.listTaskRuns).toHaveBeenCalledWith('t1', 1, 10, undefined)
    expect(within(card).getByRole('button', { name: '查看全部' })).toBeInTheDocument()
  })

  it('expands the history into a paged list', async () => {
    const user = userEvent.setup()
    renderDetail(
      { schedule: '*/2 * * * *' },
      '/task/t1',
      { items: [], total: 0, page: 1, size: 100 },
      {
        items: [
          { run_number: 1, status: 'success', started_at: '2026-09-04T03:00:00Z', duration_ms: 120000 },
          { run_number: 2, status: 'failed', started_at: '2026-09-04T02:58:00Z', duration_ms: 60000 },
          { run_number: 3, status: 'canceled', started_at: '2026-09-04T02:56:00Z' },
        ],
        total: 3, page: 1, size: 10,
      },
    )
    expect(await screen.findByText('执行策略')).toBeInTheDocument()
    const card = screen.getByText('执行策略').closest('div')?.parentElement?.parentElement as HTMLElement
    // The expand button only exists once the first runs page has loaded.
    await user.click(await within(card).findByRole('button', { name: '查看全部' }))

    await waitFor(() => expect(api.listTaskRuns).toHaveBeenCalledWith('t1', 1, 10, undefined))
    // run_number counts from the newest, so the oldest of the three is 第 1 次.
    expect(await within(card).findByText('第 2 次执行')).toBeInTheDocument()
    expect(within(card).getByText('失败')).toBeInTheDocument()
    expect(within(card).getByText('第 1 次执行')).toBeInTheDocument()
    expect(within(card).getByText('已取消')).toBeInTheDocument()
    expect(within(card).getByRole('button', { name: '收起' })).toBeInTheDocument()
  })

  it('pages through a long execution history', async () => {
    const user = userEvent.setup()
    renderDetail(
      { schedule: '*/2 * * * *' },
      '/task/t1',
      { items: [], total: 0, page: 1, size: 100 },
      { items: [{ run_number: 1, status: 'success', started_at: '2026-09-04T03:00:00Z', duration_ms: 1000 }], total: 25, page: 1, size: 10 },
    )
    expect(await screen.findByText('执行策略')).toBeInTheDocument()
    const card = screen.getByText('执行策略').closest('div')?.parentElement?.parentElement as HTMLElement
    // The expand button only exists once the first runs page has loaded.
    await user.click(await within(card).findByRole('button', { name: '查看全部' }))
    // 25 executions at 10 per page needs a pager.
    expect(await within(card).findByText('第 1 / 3 页')).toBeInTheDocument()
    await user.click(within(card).getByRole('button', { name: '下一页' }))
    await waitFor(() => expect(api.listTaskRuns).toHaveBeenLastCalledWith('t1', 2, 10, undefined))
  })

  it('shows an empty state when a scheduled task has not run yet', async () => {
    renderDetail({ schedule: '0 2 * * *', run_count: 0 })
    expect(await screen.findByText('执行记录')).toBeInTheDocument()
    expect(screen.getByText('暂无执行记录')).toBeInTheDocument()
  })

  it('renders inline filter paths through the paginated endpoint', async () => {
    renderDetail({ filter_type: 'file_list', filter_paths_count: 102 }, '/task/t1', { items: ['a.txt', 'b.txt'], total: 102, page: 1, size: 100 })
    expect(await screen.findByText('a.txt')).toBeInTheDocument()
    expect(screen.getAllByText(/共 102 条/).length).toBeGreaterThan(0)
    expect(api.listTaskFilterPaths).toHaveBeenCalledWith('t1', 1, 100, undefined)
  })

  it('shows one copyable destination path per pasted file', async () => {
    renderDetail({
      filter_type: 'file_list',
      filter_paths_count: 2,
      source_fs: 'test-vepfs:/tmp',
      destination_fs: 'test-vepfs:/tmp/11/',
    }, '/task/t1', { items: ['1', '2'], total: 2, page: 1, size: 100 })
    expect(await screen.findByText('/tmp/11/1')).toBeInTheDocument()
    expect(screen.getByText('/tmp/11/2')).toBeInTheDocument()
    expect(screen.getByText('复制全部')).toBeInTheDocument()
  })

  it('shows the destination path of a single-file source rewritten to file_list at scan time', async () => {
    renderDetail({
      filter_type: 'file_list',
      filter_paths_count: 0,
      list_first_type: 'all',
      source_fs: 'tesrtadadada-copy:/tmp/1.sh',
      destination_fs: 'store:test/usertmp/test/',
      shards_total: 1,
    })
    expect(await screen.findByText('test/usertmp/test/1.sh')).toBeInTheDocument()
    expect(screen.getByText('源端为单个文件 · 点击下方路径复制')).toBeInTheDocument()
    expect(api.listTaskFilterPaths).not.toHaveBeenCalled()
  })

  it('shows the pasted directories of a list-first task instead of the big-manifest notice', async () => {
    renderDetail({
      filter_type: 'file_list', list_first_copy: true, list_first_type: 'dir_list',
      manifest_mode: true, manifest_source: 'source listing', filter_paths_count: 2,
    }, '/task/t1', { items: ['dir-a', 'dir-b'], total: 2, page: 1, size: 100 })
    expect(await screen.findByText('dir-a')).toBeInTheDocument()
    expect(screen.getByText('dir-b')).toBeInTheDocument()
    expect(screen.getByText('指定目录列表')).toBeInTheDocument()
    expect(screen.queryByText(/大清单模式/)).not.toBeInTheDocument()
    expect(screen.queryByText('source listing')).not.toBeInTheDocument()
  })

  it('groups list-first manifest info into a single concise card', async () => {
    renderDetail({
      filter_type: 'file_list', list_first_copy: true, list_first_type: 'dir_list',
      manifest_mode: true, manifest_source: 'source listing', filter_paths_count: 2,
      manifest_state: 'canceled',
    }, '/task/t1', { items: ['dir-a', 'dir-b'], total: 2, page: 1, size: 100 })
    expect(await screen.findByText('清单信息')).toBeInTheDocument()
    expect(screen.getByText('清单策略')).toBeInTheDocument()
    expect(screen.getByText('源端列举并流式同步')).toBeInTheDocument()
    expect(screen.getByText('高级选项 · 筛选路径（指定目录）')).toBeInTheDocument()
    expect(screen.getByText('已取消')).toBeInTheDocument()
    expect(screen.getByText('生成中…')).toBeInTheDocument()
  })

  it('keeps the big-manifest notice for a task fed by a user manifest', async () => {
    renderDetail({
      filter_type: 'file_list', manifest_mode: true, manifest_source: 's3box:/lists/a.txt',
    })
    expect(await screen.findByText(/大清单模式/)).toBeInTheDocument()
    expect(api.listTaskFilterPaths).not.toHaveBeenCalled()
  })

  it('shows a completed task as 100% despite a stale live percentage', async () => {
    useProgressStore.getState().setProgress({
      task_id: 't1', pct: 40, transferred: 400, total: 1000, files: 4, total_files: 10,
      speed: 0, errors: 0, shards_done: 4, shards_total: 10, shards_running: 0, shards_failed: 0,
    })
    renderDetail({ status: 'completed', shards_done: 4, shards_total: 10 })
    await screen.findByText('sync-prod-daily')
    expect(screen.getAllByText('100%').length).toBeGreaterThan(0)
    expect(screen.queryByText('40%')).not.toBeInTheDocument()
  })

  it('refreshes only the shard list and keeps its filters', async () => {
    const user = userEvent.setup()
    renderDetail()
    await screen.findByText('sync-prod-daily')
    const search = screen.getByPlaceholderText('搜索 Shard ID / 路径...')
    fireEvent.change(search, { target: { value: 'other.csv' } })
    await waitFor(() => expect(api.listShards).toHaveBeenLastCalledWith('t1', 1, 10, undefined, 'other.csv', undefined, undefined))
    const getTaskCalls = api.getTask.mock.calls.length
    const listShardCalls = api.listShards.mock.calls.length

    await user.click(screen.getAllByRole('button', { name: '↻ 刷新' })[1])
    await waitFor(() => expect(api.listShards).toHaveBeenCalledTimes(listShardCalls + 1))
    expect(search).toHaveValue('other.csv')
    expect(api.listShards).toHaveBeenLastCalledWith('t1', 1, 10, undefined, 'other.csv', undefined, undefined)
    expect(api.getTask).toHaveBeenCalledTimes(getTaskCalls)
  })

  it('shows region and IP metadata for each Worker in the Shard filter', async () => {
    const user = userEvent.setup()
    renderDetail()
    await screen.findByText('sync-prod-daily')
    await user.click(screen.getByRole('button', { name: '工作节点' }))
    expect(screen.getAllByText('w1').length).toBeGreaterThan(0)
    expect(screen.getByText('区域 idc · IP 10.0.0.11')).toBeInTheDocument()
  })

  it('renders failure banner with reason for failed task', async () => {
    renderDetail({
      status: 'failed',
      error_detail: { user_message: 'network unreachable' },
      last_error: 'fallback',
    })
    expect(await screen.findByText(/最近错误：network unreachable/)).toBeInTheDocument()
  })

  it('shows the technical cause when the Worker summary is generic', async () => {
    renderDetail({
      status: 'failed',
      error_detail: {
        user_message: '工作节点操作失败。',
        technical_message: 'lstat /dst/xxx: not a directory',
      },
      last_error: '工作节点操作失败。',
    })
    expect(await screen.findByText(/最近错误：lstat \/dst\/xxx: not a directory/)).toBeInTheDocument()
  })

  it('stops a running task after confirm', async () => {
    const user = userEvent.setup()
    api.stopTask.mockResolvedValue({})
    renderDetail()
    await screen.findByText('sync-prod-daily')
    await user.click(screen.getByRole('button', { name: '停止任务' }))
    await waitFor(() => expect(api.stopTask).toHaveBeenCalledWith('t1'))
    expect(await screen.findByText('已请求停止任务')).toBeInTheDocument()
  })

  it('scans a terminal task from detail page', async () => {
    const user = userEvent.setup()
    api.scanTask.mockResolvedValue({ status: 'running' })
    renderDetail({ status: 'completed' })
    await screen.findByText('sync-prod-daily')
    await user.click(screen.getByRole('button', { name: '重跑' }))
    await waitFor(() => expect(api.scanTask).toHaveBeenCalledWith('t1'))
    expect(await screen.findByText('任务已启动')).toBeInTheDocument()
  })

  it('deletes task and navigates back to list', async () => {
    const user = userEvent.setup()
    api.deleteTask.mockResolvedValue({})
    renderDetail()
    await screen.findByText('sync-prod-daily')
    await user.click(screen.getByRole('button', { name: '删除' }))
    await waitFor(() => expect(api.deleteTask).toHaveBeenCalledWith('t1'))
    expect(await screen.findByText('任务列表页')).toBeInTheDocument()
  })

  it('retries a failed shard', async () => {
    const user = userEvent.setup()
    api.retryShard.mockResolvedValue({})
    renderDetail()
    await screen.findByText('sync-prod-daily')
    const retryBtn = screen.getAllByRole('button', { name: '重试' })[0]
    await user.click(retryBtn)
    await waitFor(() => expect(api.retryShard).toHaveBeenCalledWith('shard-bad-1'))
    expect(await screen.findByText('已请求重试分片')).toBeInTheDocument()
  })

  it('retries every failed shard in one request instead of only the visible page', async () => {
    const user = userEvent.setup()
    api.retryFailedShards.mockResolvedValue({ retried_shards: 7, skipped_shards: 2 })
    renderDetail({ status: 'failed' })
    await screen.findByText('sync-prod-daily')
    await user.click(screen.getByRole('button', { name: '重试失败分片' }))
    await waitFor(() => expect(api.retryFailedShards).toHaveBeenCalledWith('t1'))
    // The old implementation looped over the page's shards. One request must
    // replace that loop, otherwise failures on other pages are silently missed.
    expect(api.retryShard).not.toHaveBeenCalled()
    expect(await screen.findByText('已请求重试 7 个分片，跳过 2 个受保护分片')).toBeInTheDocument()
  })

  it('offers retry-all when a running task already has failed shards', async () => {
    renderDetail({ status: 'running', shards_failed: 1 })
    await screen.findByText('sync-prod-daily')
    // The backend retries failed shards of a running task too; the old button
    // was gated on status=failed, so this row had no entry point at all.
    expect(screen.getByRole('button', { name: '重试失败分片' })).toBeInTheDocument()
  })

  it('keeps failed-shard actions ordered with the red error control before the rightmost retry', async () => {
    renderDetail()
    await screen.findByText('sync-prod-daily')

    expect(screen.getByRole('columnheader', { name: '操作' })).toBeInTheDocument()
    const errorButton = screen.getByRole('button', { name: '错误' })
    const actionCell = errorButton.closest('td')
    expect(actionCell).not.toBeNull()
    expect(Array.from(actionCell!.querySelectorAll('button')).map((button) => button.textContent)).toEqual(['错误', '日志', '重试'])
    expect(errorButton).toHaveClass('border-danger-border', 'bg-danger-bg', 'text-failed', 'h-7', 'w-[52px]')
  })

  it('expands failed shard to show inline error detail', async () => {
    renderDetail()
    await screen.findByText('sync-prod-daily')
    fireEvent.click(screen.getByText('shard-bad-1'))
    expect(await screen.findByText(/source read timeout/)).toBeInTheDocument()
    expect(screen.getAllByText('可重试').length).toBeGreaterThan(0)
  })

  it('loads error history per shard with pagination params', async () => {
    renderDetail()
    await screen.findByText('sync-prod-daily')
    fireEvent.click(screen.getByText('shard-bad-1'))
    await waitFor(() => expect(api.listTaskErrors).toHaveBeenCalledWith('t1', 1, 3, 'shard-bad-1', undefined))
  })

  it('updates priority via select', async () => {
    const user = userEvent.setup()
    api.updateTask.mockResolvedValue({})
    renderDetail()
    await screen.findByText('sync-prod-daily')
    // priority select has no label association; locate by option text
    const highOption = screen.getByRole('option', { name: '高' })
    const prioritySelect = highOption.closest('select') as HTMLSelectElement
    await user.selectOptions(prioritySelect, '1')
    await waitFor(() => expect(api.updateTask).toHaveBeenCalledWith('t1', { priority: 1 }))
    expect(await screen.findByText('优先级已更新')).toBeInTheDocument()
  })

  it('labels explicit priority 0 as 普通 on a landing task, matching the create page', async () => {
    useAuthStore.setState({
      user: { username: 'alice', console_max_shards_per_worker: 2, capabilities: { 'landing.update': true } },
      capabilities: { 'landing.update': true },
      loading: false,
    })
    renderDetail({ task_type: 'landing', priority: 0 })
    await screen.findByText('sync-prod-daily')
    expect(screen.getByRole('option', { name: '普通' })).toBeInTheDocument()
    expect(screen.queryByRole('option', { name: '默认' })).not.toBeInTheDocument()
    expect(screen.getByText(/数据归档 · 普通 · alice/)).toBeInTheDocument()
  })

  it.each(['insight', 'warmup'] as const)('updates the %s shard limit independently of transfers', async (task_type) => {
    const user = userEvent.setup()
    api.updateTask.mockResolvedValue({})
    renderDetail({ task_type, max_shards_per_worker: 1, status: 'running' })
    const select = await screen.findByRole('combobox', { name: '每工作节点分片上限' })
    expect(select).toHaveValue('1')
    expect(screen.queryByRole('spinbutton', { name: '并发传输数' })).not.toBeInTheDocument()
    await user.selectOptions(select, '2')
    await user.click(screen.getByRole('button', { name: '保存分片上限' }))
    await waitFor(() => expect(api.updateTask).toHaveBeenCalledWith('t1', { max_shards_per_worker: 2 }))
    expect(await screen.findByText('每工作节点分片上限已调整为 2')).toBeInTheDocument()
  })

  it('dynamically updates the per-Worker shard limit', async () => {
    const user = userEvent.setup()
    api.updateTask.mockResolvedValue({})
    renderDetail({ max_shards_per_worker: 4 })
    await screen.findByText('sync-prod-daily')

    // The task's current value (4) exceeds this account's ceiling. It stays
    // visible as "4（当前）" but disabled, so the real state is readable and
    // cannot be re-selected by accident.
    const select = screen.getByRole('combobox', { name: '每工作节点分片上限' })
    const current = within(select).getByRole('option', { name: '4（当前）' })
    expect(current).toBeDisabled()
    await user.selectOptions(select, '2')
    await user.click(screen.getByRole('button', { name: '保存分片上限' }))

    await waitFor(() => expect(api.updateTask).toHaveBeenCalledWith('t1', { max_shards_per_worker: 2 }))
    expect(await screen.findByText('每工作节点分片上限已调整为 2')).toBeInTheDocument()
  })

  it('shows capacity sharding as read-only', async () => {
    api.updateTask.mockClear()
    renderDetail({ filter_type: 'file_list', capacity_sharding: true })
    await screen.findByText('sync-prod-daily')

    const row = screen.getByText('按容量智能分片').parentElement as HTMLElement
    expect(within(row).getByText('已开启')).toBeInTheDocument()
    expect(screen.queryByRole('checkbox', { name: '按容量智能分片' })).not.toBeInTheDocument()
    expect(api.updateTask).not.toHaveBeenCalled()
  })

  it('hides capacity sharding for tasks that could not enable it', async () => {
    renderDetail({ filter_type: 'file_list', files_per_shard: 1000 })
    await screen.findByText('sync-prod-daily')
    expect(screen.queryByText('按容量智能分片')).not.toBeInTheDocument()
  })

  it('hides capacity sharding for list-first tasks', async () => {
    renderDetail({ filter_type: 'file_list', list_first_copy: true })
    await screen.findByText('sync-prod-daily')
    expect(screen.queryByText('按容量智能分片')).not.toBeInTheDocument()
  })

  it('does not show a standalone failure event stream card', async () => {
    renderDetail()
    await screen.findByText('sync-prod-daily')
    expect(screen.queryByText('失败事件流水')).not.toBeInTheDocument()
  })

  it('shows the scheduled retry and completed retry count in the shard list', async () => {
    api.listShards.mockResolvedValueOnce({
      ...shardList,
      items: [
        makeShard({ status: 'pending', retries: 2, next_retry_at: '2026-11-26T07:32:00Z' }),
        makeShard({ id: 'shard-2', status: 'succeeded', retries: 1 }),
      ],
    })
    renderDetail()
    expect(await screen.findByText(/第 2 次自动重试 · 最早/)).toBeInTheDocument()
    expect(screen.getByText('已自动重试 1 次')).toBeInTheDocument()
  })

  it('submits the original held assignment with matching evidence', async () => {
    useAuthStore.getState().setUser({ username: 'admin', is_admin: true })
    const shard = makeShard({ status: 'unknown', assignment_version: 2, scheduler_epoch: 9, rcd_assignment_held: true, rcd_resolution_eligible: true })
    api.listShards.mockResolvedValueOnce({ ...shardList, items: [shard] })
    renderDetail()
    fireEvent.click(await screen.findByText(shard.id))
    expect(screen.getByText('原分配仍占用工作节点配额')).toBeInTheDocument()
    fireEvent.click(screen.getByText('核验并处置'))
    fireEvent.change(screen.getByLabelText('核验依据'), { target: { value: 'checked source and destination' } })
    fireEvent.change(screen.getByLabelText('执行隔离证据'), { target: { value: 'original daemon stopped and start fenced' } })
    fireEvent.click(screen.getByText('确认处置并释放配额'))
    await waitFor(() => expect(api.resolveRCDAssignment).toHaveBeenCalledWith(shard.id, {
      task_id: 't1', attempt_id: shard.attempt_id, assignment_version: 2, scheduler_epoch: 9, disposition: 'failed',
      evidence: 'checked source and destination', execution_fence: 'original daemon stopped and start fenced',
    }))
  })

  it('reloads a changed assignment after 409 and requires fresh verification', async () => {
    useAuthStore.getState().setUser({ username: 'admin', is_admin: true })
    const original = makeShard({ status: 'unknown', assignment_version: 2, scheduler_epoch: 9, rcd_assignment_held: true, rcd_resolution_eligible: true })
    api.listShards.mockResolvedValueOnce({ ...shardList, items: [original] })
    api.resolveRCDAssignment.mockRejectedValueOnce(new ApiError('stale', 409))
    renderDetail()
    fireEvent.click(await screen.findByText(original.id))
    fireEvent.click(screen.getByText('核验并处置'))
    fireEvent.change(screen.getByLabelText('核验依据'), { target: { value: 'checked previous assignment' } })
    fireEvent.change(screen.getByLabelText('执行隔离证据'), { target: { value: 'original daemon stopped' } })
    api.listShards.mockResolvedValueOnce({ ...shardList, items: [{ ...original, attempt_id: 'replacement', assignment_version: 3 }] })
    fireEvent.click(screen.getByText('确认处置并释放配额'))
    await screen.findByText('replacement')
    expect(screen.queryByLabelText('核验依据')).not.toBeInTheDocument()
    fireEvent.click(screen.getByText('核验并处置'))
    expect(screen.getByLabelText('核验依据')).toHaveValue('')
    expect(api.resolveRCDAssignment).toHaveBeenCalledTimes(1)
  })

  it('keeps a healthy running assignment held without offering admin resolution', async () => {
    useAuthStore.getState().setUser({ username: 'admin', is_admin: true })
    const shard = makeShard({ status: 'running', rcd_assignment_held: true })
    api.listShards.mockResolvedValueOnce({ ...shardList, items: [shard] })
    renderDetail()
    fireEvent.click(await screen.findByText(shard.id))
    expect(screen.getByText('原分配仍占用工作节点配额')).toBeInTheDocument()
    expect(screen.queryByText('核验并处置')).not.toBeInTheDocument()
  })

  it('shows an ordinary owner the reservation without the admin action', async () => {
    const shard = makeShard({ status: 'unknown', assignment_version: 2, scheduler_epoch: 9, rcd_assignment_held: true, rcd_resolution_eligible: true })
    api.listShards.mockResolvedValueOnce({ ...shardList, items: [shard] })
    renderDetail()
    fireEvent.click(await screen.findByText(shard.id))
    expect(screen.getByText('原分配仍占用工作节点配额')).toBeInTheDocument()
    expect(screen.queryByText('核验并处置')).not.toBeInTheDocument()
  })

  it('expands a succeeded shard to show per-shard detail', async () => {
    renderDetail()
    await screen.findByText('sync-prod-daily')
    fireEvent.click(screen.getByText('shard-ok-1'))
    expect(screen.getByText('分片详情')).toBeInTheDocument()
    expect(screen.getAllByText(/1\.0 KiB/).length).toBeGreaterThan(0)
  })

  it.each(['rate_limited', 'timeout', 'retryable_error', 'worker_offline', 'agent_error'])('retries %s log reads for a terminal attempt and then stops polling', async (state) => {
    vi.useFakeTimers()
    const attempt = {
      attempt_id: 'attempt-current', attempt_number: 1, worker_id: 'w1', status: 'succeeded',
      created_at: '2026-09-04T00:00:00Z', updated_at: '2026-09-04T00:00:00Z',
    }
    const response: ShardLogsResponse = {
      attempts: [attempt], attempt_id: attempt.attempt_id, items: [], has_more: false, truncated: false, expired: false,
    }
    api.listShardLogs.mockResolvedValueOnce({ ...response, state }).mockResolvedValue({
      ...response, next_cursor: '42',
      items: [{ occurred_at: '2026-09-04T00:00:01Z', level: 'info', message: 'terminal recovered log' }],
    })
    const { unmount } = renderDetail({ status: 'completed' })
    try {
      await act(async () => { await vi.advanceTimersByTimeAsync(100) })
      await act(async () => { fireEvent.click(screen.getAllByRole('button', { name: '日志' })[0]); await vi.advanceTimersByTimeAsync(100) })
      expect(api.listShardLogs).toHaveBeenCalledTimes(1)
      await act(async () => { await vi.advanceTimersByTimeAsync(2100) })
      expect(screen.getByText('terminal recovered log')).toBeInTheDocument()
      expect(api.listShardLogs).toHaveBeenCalledTimes(2)
      await act(async () => { await vi.advanceTimersByTimeAsync(6000) })
      expect(api.listShardLogs).toHaveBeenCalledTimes(2)
    } finally {
      unmount()
      vi.useRealTimers()
    }
  })

  it('loads shard logs once initially and appends the next cursor page on refresh', async () => {
    const user = userEvent.setup()
    const attempt = {
      attempt_id: 'attempt-current',
      attempt_number: 1,
      worker_id: 'w1',
      status: 'running',
      created_at: '2026-09-04T00:00:00Z',
      updated_at: '2026-09-04T00:00:00Z',
    }
    const first: ShardLogsResponse = {
      attempts: [attempt],
      attempt_id: attempt.attempt_id,
      items: [{ occurred_at: '2026-09-04T00:00:01Z', level: 'info', stage: 'transfer', message: 'first log line' }],
      next_cursor: '42',
      has_more: false,
      truncated: false,
      expired: false,
    }
    const second: ShardLogsResponse = {
      ...first,
      items: [{ occurred_at: '2026-09-04T00:00:02Z', level: 'info', stage: 'transfer', message: 'second log line' }],
      next_cursor: '84',
    }
    api.listShardLogs.mockResolvedValueOnce(first).mockResolvedValueOnce(second)

    renderDetail()
    await screen.findByText('sync-prod-daily')
    await user.click(screen.getAllByRole('button', { name: '日志' })[0])

    expect(await screen.findByText('first log line')).toBeInTheDocument()
    await new Promise((resolve) => setTimeout(resolve, 0))
    expect(screen.getAllByText('first log line')).toHaveLength(1)
    expect(api.listShardLogs).toHaveBeenCalledTimes(1)
    expect(api.listShardLogs).toHaveBeenLastCalledWith('shard-ok-1', 'attempt-current', undefined, undefined)

    await user.click(screen.getByRole('button', { name: '刷新' }))
    expect(await screen.findByText('second log line')).toBeInTheDocument()
    expect(screen.getAllByText('second log line')).toHaveLength(1)
    expect(api.listShardLogs).toHaveBeenLastCalledWith('shard-ok-1', 'attempt-current', '42', undefined)
  })

  it('warns when older log lines are hidden by the display window', async () => {
    const attempt = {
      attempt_id: 'attempt-current',
      attempt_number: 1,
      worker_id: 'w1',
      status: 'running',
      created_at: '2026-09-04T00:00:00Z',
      updated_at: '2026-09-04T00:00:00Z',
    }
    api.listShardLogs.mockResolvedValue({
      attempts: [attempt],
      attempt_id: attempt.attempt_id,
      items: Array.from({ length: 1001 }, (_, index) => ({
        occurred_at: `2026-09-04T00:00:${String(index % 60).padStart(2, '0')}Z`,
        level: 'info',
        message: `log line ${index}`,
      })),
      has_more: false,
      truncated: false,
      expired: false,
    })

    renderDetail()
    await screen.findByText('sync-prod-daily')
    await userEvent.setup().click(screen.getAllByRole('button', { name: '日志' })[0])

    expect(await screen.findByText('仅展示最近 1000 行，较早日志已隐藏。')).toBeInTheDocument()
    expect(screen.queryByText('log line 0')).not.toBeInTheDocument()
    expect(screen.getByText('log line 1000')).toBeInTheDocument()
  })

  it('shows CSV download link for insight task', async () => {
    renderDetail({ task_type: 'insight', status: 'completed', shards_failed: 0 })
    await screen.findByText('sync-prod-daily')
    const link = screen.getByRole('link', { name: '下载 CSV' })
    expect(link).toHaveAttribute('href', '/api/tasks/t1/insight/export.csv')
  })

  it('uses scan progress labels for insight task without transfer metrics', async () => {
    renderDetail({ task_type: 'insight', status: 'completed', shards_failed: 0 })
    expect(await screen.findByText('扫描进度')).toBeInTheDocument()
    expect(screen.getByText('扫描中')).toBeInTheDocument()
    expect(screen.queryByText('传输进度')).not.toBeInTheDocument()
    expect(screen.queryByText('已传输')).not.toBeInTheDocument()
    expect(screen.queryByText('平均速度')).not.toBeInTheDocument()
  })

  it('shows the directory list of a capacity insight task', async () => {
    renderDetail(
      { task_type: 'insight', insight_kind: 'capacity', status: 'completed', filter_type: 'dir_list', filter_paths_count: 2 },
      '/task/t1',
      { items: ['data/users/', 'logs/2024/'], total: 2, page: 1, size: 100 },
    )
    expect(await screen.findByText('data/users/')).toBeInTheDocument()
    expect(screen.getByText('logs/2024/')).toBeInTheDocument()
    expect(screen.getByText('筛选范围')).toBeInTheDocument()
    expect(screen.getByText('指定目录列表')).toBeInTheDocument()
    expect(api.listTaskFilterPaths).toHaveBeenCalledWith('t1', 1, 100, undefined)
  })

  it('shows loading state while task pending', () => {
    api.getTask.mockReturnValue(new Promise(() => {}))
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    render(
      <QueryClientProvider client={queryClient}>
        <MemoryRouter initialEntries={['/task/t1']}>
          <Routes>
            <Route path="/task/:id" element={<TaskDetailPage />} />
          </Routes>
        </MemoryRouter>
      </QueryClientProvider>,
    )
    expect(screen.getByText('加载中…')).toBeInTheDocument()
  })

  it('shows not-found state when task request fails', async () => {
    api.getTask.mockRejectedValue(new Error('404'))
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    render(
      <QueryClientProvider client={queryClient}>
        <MemoryRouter initialEntries={['/task/t1']}>
          <Routes>
            <Route path="/task/:id" element={<TaskDetailPage />} />
            <Route path="/tasks" element={<div>任务列表页</div>} />
          </Routes>
        </MemoryRouter>
        <ToastViewport />
      </QueryClientProvider>,
    )
    expect(await screen.findByText('任务加载失败或不存在')).toBeInTheDocument()
  })

  describe('landing adjustments and retry gating', () => {
    it('lets a landing owner with landing.update adjust transfers and the per-Worker shard limit', async () => {
      const user = userEvent.setup()
      api.updateTask.mockResolvedValue({})
      useAuthStore.setState({
        user: { username: 'alice', console_max_shards_per_worker: 2, capabilities: { 'landing.update': true } },
        capabilities: { 'landing.update': true },
        loading: false,
      })
      renderDetail({ task_type: 'landing', max_shards_per_worker: 1, transfers: 4 })
      await screen.findByText('sync-prod-daily')
      expect(screen.getByText('每工作节点分片上限')).toBeInTheDocument()
      const shardSelect = screen.getByRole('combobox', { name: '每工作节点分片上限' })
      await user.selectOptions(shardSelect, '2')
      await user.click(screen.getByRole('button', { name: '保存分片上限' }))
      await waitFor(() => expect(api.updateTask).toHaveBeenCalledWith('t1', { max_shards_per_worker: 2 }))
      const transfers = screen.getByRole('spinbutton', { name: '并发传输数' })
      fireEvent.change(transfers, { target: { value: '12' } })
      await user.click(screen.getByRole('button', { name: '保存并发传输数' }))
      await waitFor(() => expect(api.updateTask).toHaveBeenCalledWith('t1', { transfers: 12 }))
    })

    it('hides landing transfers/shard-limit editing without landing.update', async () => {
      useAuthStore.setState({
        user: { username: 'alice', console_max_shards_per_worker: 2, capabilities: { 'landing.create': true, 'landing.execute': true } },
        capabilities: { 'landing.create': true, 'landing.execute': true },
        loading: false,
      })
      renderDetail({ task_type: 'landing', max_shards_per_worker: 1, transfers: 4 })
      await screen.findByText('sync-prod-daily')
      expect(screen.getByText('每工作节点分片上限')).toBeInTheDocument()
      expect(screen.queryByRole('combobox', { name: '每工作节点分片上限' })).not.toBeInTheDocument()
      expect(screen.queryByRole('button', { name: '保存分片上限' })).not.toBeInTheDocument()
      expect(screen.queryByRole('button', { name: '保存并发传输数' })).not.toBeInTheDocument()
    })

    it('requires both shard.retry and the parent task create capability to show single-shard retry', async () => {
      useAuthStore.setState({
        user: { username: 'alice', capabilities: { 'shard.retry': true, 'landing.create': false, 'landing.execute': true } },
        capabilities: { 'shard.retry': true, 'landing.create': false, 'landing.execute': true },
        loading: false,
      })
      renderDetail({ task_type: 'landing', status: 'failed', shards_failed: 1 })
      await screen.findByText('sync-prod-daily')
      // Bulk retry stays an Execute action; single-shard retry needs Create.
      expect(screen.queryByRole('button', { name: '重试' })).not.toBeInTheDocument()
      expect(screen.getByRole('button', { name: '重试失败分片' })).toBeInTheDocument()
    })

    it('shows single-shard retry when shard.retry and the parent create capability are both present', async () => {
      useAuthStore.setState({
        user: { username: 'alice', capabilities: { 'shard.retry': true, 'landing.create': true, 'landing.execute': true } },
        capabilities: { 'shard.retry': true, 'landing.create': true, 'landing.execute': true },
        loading: false,
      })
      renderDetail({ task_type: 'landing', status: 'failed', shards_failed: 1 })
      await screen.findByText('sync-prod-daily')
      expect(screen.getByRole('button', { name: '重试' })).toBeInTheDocument()
    })
  })

  describe('default landing destination', () => {
    it('hides a server-resolved default destination until revealed', async () => {
      const user = userEvent.setup()
      const destination = 'archive-s3:archive-bucket/idc/task_123'
      const { container } = renderDetail({
        task_type: 'landing',
        destination_fs: destination,
        destination_from_default: true,
      })
      await screen.findByText('sync-prod-daily')
      // The destination remote/bucket/path must not appear anywhere in the DOM
      // before the user asks to see it (including title/hint attributes).
      expect(container.innerHTML).not.toContain('archive-bucket')
      expect(container.innerHTML).not.toContain('archive-s3')
      // Masked state shows only the 查看 button — no descriptive placeholder text.
      expect(screen.queryByText('区域默认归档目标端（已隐藏）')).not.toBeInTheDocument()
      expect(screen.getByRole('button', { name: '查看目标端' })).toBeInTheDocument()
      await user.click(screen.getByRole('button', { name: '查看目标端' }))
      expect(await screen.findByText(destination)).toBeInTheDocument()
      expect(screen.queryByRole('button', { name: '查看目标端' })).not.toBeInTheDocument()
      await user.click(screen.getByRole('button', { name: '隐藏目标端' }))
      expect(screen.queryByText(destination)).not.toBeInTheDocument()
      expect(screen.getByRole('button', { name: '查看目标端' })).toBeInTheDocument()
    })

    it('keeps an explicit destination visible even when its value looks like a default path', async () => {
      const destination = 'archive-s3:archive-bucket/idc/task_123'
      renderDetail({ task_type: 'landing', destination_fs: destination, destination_from_default: false })
      await screen.findByText('sync-prod-daily')
      expect(screen.getByText(destination)).toBeInTheDocument()
      expect(screen.queryByRole('button', { name: '查看目标端' })).not.toBeInTheDocument()
    })

    it('hides derived destination file paths for a masked default destination', async () => {
      const destination = 'archive-s3:archive-bucket/idc/task_123'
      renderDetail({
        task_type: 'landing',
        destination_fs: destination,
        destination_from_default: true,
        filter_type: 'file_list',
        filter_paths: [],
        filter_paths_count: 0,
        shards_total: 1,
      })
      await screen.findByText('sync-prod-daily')
      expect(screen.queryByText('目标端文件路径')).not.toBeInTheDocument()
      await fireEvent.click(screen.getByRole('button', { name: '查看目标端' }))
      // Once revealed, the derived destination list becomes visible as well.
      expect(await screen.findByText('目标端文件路径')).toBeInTheDocument()
    })
  })

  describe('sharing', () => {
    it('owner sees 分享 button and copies a share link', async () => {
      const user = userEvent.setup()
      api.shareTask.mockResolvedValue({ share_token: 'tok-123' })
      const writeText = vi.fn().mockResolvedValue(undefined)
      Object.defineProperty(navigator, 'clipboard', { value: { writeText }, configurable: true })
      renderDetail()
      await screen.findByText('sync-prod-daily')
      await user.click(screen.getByRole('button', { name: '分享' }))
      await waitFor(() => expect(api.shareTask).toHaveBeenCalledWith('t1'))
      await waitFor(() => expect(writeText).toHaveBeenCalled())
      expect(writeText.mock.calls[0][0]).toContain('share=tok-123')
      expect(await screen.findByText('只读分享链接已复制到剪贴板')).toBeInTheDocument()
    })

    it('readonly visitor sees no write actions and threads the token', async () => {
      // Visitor is a different user; the task is owned by alice.
      useAuthStore.setState({
        user: { username: 'bob', capabilities: { 'task.update': true } },
        capabilities: { 'task.update': true },
        loading: false,
      })
      renderDetail({ owner: 'alice' }, '/task/t1?share=tok-xyz')
      await screen.findByText('sync-prod-daily')
      // Read requests must carry the share token.
      await waitFor(() => expect(api.getTask).toHaveBeenCalledWith('t1', 'tok-xyz'))
      expect(api.listShards).toHaveBeenCalledWith('t1', 1, 10, undefined, undefined, undefined, 'tok-xyz')
      // Every write action is hidden.
      expect(screen.queryByRole('button', { name: '分享' })).not.toBeInTheDocument()
      expect(screen.queryByRole('button', { name: '停止任务' })).not.toBeInTheDocument()
      expect(screen.queryByRole('button', { name: '删除' })).not.toBeInTheDocument()
      expect(screen.queryByRole('button', { name: '重试' })).not.toBeInTheDocument()
      expect(screen.queryByRole('button', { name: '重跑' })).not.toBeInTheDocument()
      expect(screen.queryByRole('option', { name: '高' })).not.toBeInTheDocument()
      expect(screen.queryByRole('spinbutton', { name: '每工作节点分片上限' })).not.toBeInTheDocument()
    })

    it('does not enter readonly mode for the owner even with a share param', async () => {
      renderDetail({ owner: 'alice' }, '/task/t1?share=tok-xyz')
      await screen.findByText('sync-prod-daily')
      // Owner keeps write actions despite the share param in the URL.
      expect(screen.getByRole('button', { name: '删除' })).toBeInTheDocument()
      expect(screen.getByRole('button', { name: '分享' })).toBeInTheDocument()
    })

    it('lets the owner publish a task independently from sharing', async () => {
      const user = userEvent.setup()
      api.setTaskPublic.mockResolvedValue({ is_public: true })
      renderDetail()
      await screen.findByText('sync-prod-daily')
      await user.click(screen.getByRole('button', { name: '公开任务' }))
      await waitFor(() => expect(api.setTaskPublic).toHaveBeenCalledWith('t1', true))
      expect(api.shareTask).not.toHaveBeenCalled()
    })

    it('keeps a public task read-only for a logged-in non-owner without a share token', async () => {
      useAuthStore.setState({
        user: { username: 'bob', capabilities: { 'task.execute': true, 'task.update': true, 'task.delete': true, 'shard.retry': true } },
        capabilities: { 'task.execute': true, 'task.update': true, 'task.delete': true, 'shard.retry': true },
        loading: false,
      })
      renderDetail({ owner: 'alice', is_public: true })
      await screen.findByText('sync-prod-daily')
      // The badge says only 公开: read-only is a consequence of not owning the
      // task, which the absent action buttons already convey.
      expect(screen.getByText('公开')).toBeInTheDocument()
      expect(screen.queryByText('公开 · 只读')).not.toBeInTheDocument()
      expect(screen.queryByRole('button', { name: '取消公开' })).not.toBeInTheDocument()
      expect(screen.queryByRole('button', { name: '停止任务' })).not.toBeInTheDocument()
      expect(screen.queryByRole('button', { name: '删除' })).not.toBeInTheDocument()
      expect(api.getTask).toHaveBeenCalledWith('t1', undefined)
    })

    it('lets the owner revoke publication without changing the share link', async () => {
      const user = userEvent.setup()
      api.setTaskPublic.mockResolvedValue({ is_public: false })
      renderDetail({ is_public: true })
      await screen.findByText('sync-prod-daily')
      await user.click(screen.getByRole('button', { name: '取消公开' }))
      await waitFor(() => expect(api.setTaskPublic).toHaveBeenCalledWith('t1', false))
      expect(api.shareTask).not.toHaveBeenCalled()
    })

    it('lets a landing task owner publish and revoke publication', async () => {
      const user = userEvent.setup()
      api.setTaskPublic.mockResolvedValue({ is_public: true })
      useAuthStore.setState({
        user: {
          username: 'alice',
          console_max_shards_per_worker: 2,
          capabilities: { 'landing.update': true, 'landing.execute': true, 'landing.delete': true, 'shard.retry': true },
        },
        capabilities: { 'landing.update': true, 'landing.execute': true, 'landing.delete': true, 'shard.retry': true },
        loading: false,
      })
      renderDetail({ task_type: 'landing' })
      await screen.findByText('sync-prod-daily')
      await user.click(screen.getByRole('button', { name: '公开任务' }))
      await waitFor(() => expect(api.setTaskPublic).toHaveBeenCalledWith('t1', true))
    })

    it('keeps landing visibility owner-controlled but hides other landing writes without landing.update', async () => {
      useAuthStore.setState({
        user: { username: 'alice', capabilities: { 'landing.execute': true, 'landing.delete': true } },
        capabilities: { 'landing.execute': true, 'landing.delete': true },
        loading: false,
      })
      renderDetail({ task_type: 'landing' })
      await screen.findByText('sync-prod-daily')
      // Visibility is owner-controlled for landing exactly like sync: it needs
      // no landing.update, while sharing and other edits do.
      expect(screen.getByRole('button', { name: '公开任务' })).toBeInTheDocument()
      expect(screen.queryByRole('button', { name: '分享' })).not.toBeInTheDocument()
      expect(screen.getByRole('button', { name: '删除' })).toBeInTheDocument()
    })

    it('shows the public badge read-only for a landing task owned by someone else', async () => {
      useAuthStore.setState({
        user: { username: 'bob', capabilities: { 'landing.list': true, 'landing.read': true } },
        capabilities: { 'landing.list': true, 'landing.read': true },
        loading: false,
      })
      renderDetail({ task_type: 'landing', owner: 'alice', is_public: true })
      await screen.findByText('sync-prod-daily')
      expect(screen.getByText('公开')).toBeInTheDocument()
      expect(screen.queryByRole('button', { name: '取消公开' })).not.toBeInTheDocument()
      expect(screen.queryByRole('button', { name: '分享' })).not.toBeInTheDocument()
      expect(screen.queryByRole('button', { name: '删除' })).not.toBeInTheDocument()
    })
  })
	it('shows the attributing stage and links the attrs download when ready', async () => {
		renderDetail({
			task_type: 'insight',
			insight_kind: 'export',
			insight_stage: 'attributing',
			status: 'running',
			attrs_path: '/work/insight-tasks/t1/processor/source-files.attrs.tsv',
			attrs_lines: 42,
			attrs_missing: 1,
			attrs_skipped: 2,
			export_hash: 'md5sum',
			hash_bytes: 1024,
			hash_errors: 0,
			attrs_download_status: 'ready',
		})

		// 阶段文案在状态徽标和进度说明里各出现一次，两者现在共用同一份文案。
		expect((await screen.findAllByText('生成属性中')).length).toBeGreaterThan(0)
		// PathText 默认折叠成末段文件名，全路径在 title 里。
		const link = await screen.findByRole('link', { name: '下载' })
		expect(link).toHaveAttribute('href', '/api/insight/manifests/t1/attrs-file')
		expect(await screen.findByText('42')).toBeInTheDocument()
	})

	it('shows the archive error without hiding the attrs path', async () => {
		renderDetail({
			task_type: 'insight',
			insight_kind: 'export',
			insight_stage: 'completed',
			status: 'completed',
			attrs_path: '/work/insight-tasks/t1/processor/source-files.attrs.tsv',
			attrs_download_status: 'failed',
			attrs_download_error: '对象存储桶未配置',
		})

		// 路径仍然展示（折叠成文件名），只是没有下载链接。
		expect(await screen.findByText('source-files.attrs.tsv')).toBeInTheDocument()
		expect(screen.queryByRole('link', { name: '下载' })).not.toBeInTheDocument()
		expect(await screen.findByText('对象存储桶未配置')).toBeInTheDocument()
	})

	it('renders export results in their own cards, not in the base grid', async () => {
		renderDetail({
			task_type: 'insight',
			insight_kind: 'export',
			insight_stage: 'completed',
			status: 'completed',
			list_type: 'file_list',
			source_lines: 120,
			attrs_lines: 118,
			attrs_path: '/work/insight-tasks/t1/processor/source-files.attrs.tsv',
			attrs_missing: 2,
			export_attrs: ['Path', 'Size', 'ModifyTime'],
			export_hash: 'md5sum',
			hash_bytes: 4 * 1024 * 1024,
			hash_errors: 1,
			output_path: '/work/insight-tasks/t1/processor/source-files.txt',
			attrs_download_status: 'ready',
		})

		// 结果卡片与同步任务同版式：标题 + 指标块。
		expect(await screen.findByText('导出结果')).toBeInTheDocument()
		expect(screen.getByText('产物与下载')).toBeInTheDocument()
		expect(screen.getByText('执行详情')).toBeInTheDocument()

		// 指标块里的数字与字段对应。
		expect(statBoxText('导出文件数')).toContain('118')
		expect(statBoxText('属性列')).toContain('3') // 选中的指标列数
		// MD5 数据量与失败数合并成一块，失败时标题直接说出来。
		expect(statBoxText('MD5 数据量 · 1 个失败')).toContain('MiB')
		// 「已过滤」→「异常条目」，数字 = 消失 2 + 过滤 0 + 校验失败 1，与异常清单一致。
		expect(statBoxText('异常条目')).toContain('3')

		// 产出文件卡里有下载链接。
		expect(screen.getByRole('link', { name: '下载' })).toHaveAttribute(
			'href',
			'/api/insight/manifests/t1/attrs-file',
		)
	})

	it('renders diff results with both side counts', async () => {
		renderDetail({
			task_type: 'insight',
			insight_kind: 'diff',
			insight_stage: 'completed',
			status: 'completed',
			list_type: 'all_files',
			source_lines: 500,
			destination_lines: 480,
			difference_lines: 20,
			output_path: '/work/insight-tasks/t1/processor/source-minus-destination.txt',
		})

		expect(await screen.findByText('差异结果')).toBeInTheDocument()
		expect(statBoxText('源端文件数')).toContain('500')
		expect(statBoxText('目标端文件数')).toContain('480')
		expect(statBoxText('需拷贝文件数')).toContain('20')

		// 差异清单没有属性产物，不该出现导出指标卡。
		expect(screen.queryByText('导出指标')).not.toBeInTheDocument()
	})

	it('marks the export indicator as passthrough when no attrs were requested', async () => {
		renderDetail({
			task_type: 'insight',
			insight_kind: 'export',
			insight_stage: 'completed',
			status: 'completed',
			list_type: 'all_files',
			source_lines: 10,
			output_path: '/work/insight-tasks/t1/processor/inventory.raw.txt',
		})

		expect(await screen.findByText('导出结果')).toBeInTheDocument()
		// 直通：说明文字替代了原先塞进指标块的状态词。
		expect(screen.getByText(/未生成属性清单/)).toBeInTheDocument()
		expect(screen.queryByText('属性清单')).not.toBeInTheDocument()
		expect(screen.queryByText('MD5 已计算')).not.toBeInTheDocument()
	})

	it('hides listing and sorting rows for an all_files export', async () => {
		// all_files 导出只跑列举 + 采集指标，从不跑 sort_export。记录里的
		// sort_parallel=32 只是创建请求的默认值，不是真的排过序。
		renderDetail({
			task_type: 'insight',
			insight_kind: 'export',
			insight_stage: 'completed',
			status: 'completed',
			list_type: 'all_files',
			sort_parallel: 32,
			sort_memory: '4G',
			source_lines: 81,
			output_path: '/work/insight-tasks/t1/processor/source-files.txt',
			attrs_path: '/work/insight-tasks/t1/processor/source-files.attrs.tsv',
			export_attrs: ['Path', 'Size'],
			export_hash: 'md5sum',
		})

		expect(await screen.findByText('执行详情')).toBeInTheDocument()
		// 列举仍然发生，保留。
		expect(screen.getByText('源端列举状态')).toBeInTheDocument()
		// 排序从未发生：参数与时间都不该出现。
		expect(screen.queryByText('排序参数')).not.toBeInTheDocument()
		expect(screen.queryByText('排序时间')).not.toBeInTheDocument()
	})

	it('labels the sort knobs as dedup for a file_list export', async () => {
		// file_list 走 materialize 的 sort -u 去重，排序旋钮确实被用到，
		// 但语义是去重不是排序，且没有列举阶段。
		renderDetail({
			task_type: 'insight',
			insight_kind: 'export',
			insight_stage: 'completed',
			status: 'completed',
			list_type: 'file_list',
			sort_parallel: 16,
			sort_memory: '2G',
			source_lines: 7,
			attrs_lines: 7,
			output_path: '/work/insight-tasks/t1/processor/source-files.txt',
			attrs_path: '/work/insight-tasks/t1/processor/source-files.attrs.tsv',
		})

		expect(await screen.findByText('执行详情')).toBeInTheDocument()
		expect(rowText('去重排序参数')).toContain('16 并发 / 2G')
		expect(screen.queryByText('排序参数')).not.toBeInTheDocument()
		// 没有列举阶段，所以没有列举状态与列举速度。
		expect(screen.queryByText('源端列举状态')).not.toBeInTheDocument()
		expect(screen.queryByText('源端列举时间')).not.toBeInTheDocument()
		expect(screen.queryByText('平均列举速度')).not.toBeInTheDocument()
	})

	it('keeps sorting rows for a diff manifest', async () => {
		renderDetail({
			task_type: 'insight',
			insight_kind: 'diff',
			insight_stage: 'completed',
			status: 'completed',
			list_type: 'all_files',
			sort_parallel: 32,
			sort_memory: '4G',
			source_lines: 500,
			destination_lines: 480,
			difference_lines: 20,
			output_path: '/work/insight-tasks/t1/processor/source-minus-destination.txt',
		})

		expect(await screen.findByText('执行详情')).toBeInTheDocument()
		// 差异比对必须排序：comm 要求两侧有序。
		expect(rowText('排序参数')).toContain('32 并发 / 4G')
		expect(screen.getByText('源端列举状态')).toBeInTheDocument()
		expect(screen.getByText('目标端列举状态')).toBeInTheDocument()
	})

	it('labels each artifact with the worker and region that holds it', async () => {
		renderDetail({
			task_type: 'insight',
			insight_kind: 'export',
			insight_stage: 'completed',
			status: 'completed',
			list_type: 'all_files',
			source_lines: 10,
			output_path: '/work/insight-tasks/t1/processor/source-files.txt',
			attrs_path: '/work/insight-tasks/t1/processor/source-files.attrs.tsv',
			attrs_lines: 10,
			processor_worker_id: 'node-02',
			processor_worker_region: 'cn-shanghai',
			manifest_archive_enabled: true,
			attrs_download_status: 'ready',
		})

		expect(await screen.findByText('产物与下载')).toBeInTheDocument()
		// 节点必须可见并可跳转：工作节点本地路径从浏览器无法直达。
		expect(screen.getAllByRole('link', { name: 'node-02' }).length).toBeGreaterThan(0)
		expect(screen.getAllByText(/cn-shanghai/).length).toBeGreaterThan(0)
	})

	it('explains why there is no download link when object storage is off', async () => {
		renderDetail({
			task_type: 'insight',
			insight_kind: 'export',
			insight_stage: 'completed',
			status: 'completed',
			list_type: 'all_files',
			source_lines: 10,
			output_path: '/work/insight-tasks/t1/processor/source-files.txt',
			attrs_path: '/work/insight-tasks/t1/processor/source-files.attrs.tsv',
			attrs_lines: 10,
			processor_worker_id: 'node-02',
			manifest_archive_enabled: false,
			attrs_download_status: '',
		})

		expect(await screen.findByText(/未配置对象存储/)).toBeInTheDocument()
		// 没有链接，但有明确说明；不能是空白让用户以为没加载完。
		expect(screen.queryByRole('link', { name: '下载' })).not.toBeInTheDocument()
	})

})

  it('updates the transfer concurrency for future shards', async () => {
    const user = userEvent.setup()
    api.updateTask.mockResolvedValue({})
    renderDetail({ transfers: 4 })
    await screen.findByText('sync-prod-daily')

    const input = screen.getByRole('spinbutton', { name: '并发传输数' })
    await user.clear(input)
    await user.type(input, '16')
    // The row has its own 保存 button next to the input.
    const row = input.closest('div') as HTMLElement
    await user.click(within(row).getByRole('button', { name: '保存并发传输数' }))

    await waitFor(() => expect(api.updateTask).toHaveBeenCalledWith('t1', { transfers: 16 }))
    expect(await screen.findByText('并发传输数已调整为 16')).toBeInTheDocument()
  })

  it('rejects an out-of-range transfer concurrency before calling the API', async () => {
    const user = userEvent.setup()
    renderDetail({ transfers: 4 })
    await screen.findByText('sync-prod-daily')

    const input = screen.getByRole('spinbutton', { name: '并发传输数' })
    await user.clear(input)
    await user.type(input, '65')
    const row = input.closest('div') as HTMLElement
    await user.click(within(row).getByRole('button', { name: '保存并发传输数' }))

    await waitFor(() => expect(api.updateTask).not.toHaveBeenCalled())
    expect(await screen.findByText('并发传输数必须是 1 到 64 之间的整数')).toBeInTheDocument()
  })

  it('shows an uncapped task as 无限制 and keeps it uncapped on save', async () => {
    const user = userEvent.setup()
    api.updateTask.mockResolvedValue({})
    // Admin: "无限制" is a real option, so a stored 0 must select it rather than
    // falling back to the first number.
    useAuthStore.setState({
      user: { username: 'alice', is_admin: true, console_max_shards_per_worker: 8, capabilities: { 'task.update': true } },
      capabilities: { 'task.update': true },
      loading: false,
    })
    renderDetail({ max_shards_per_worker: 0 })
    await screen.findByText('sync-prod-daily')

    const select = screen.getByRole('combobox', { name: '每工作节点分片上限' }) as HTMLSelectElement
    // A stored 0 selects the "无限制" option rather than falling back to "1".
    expect(select.value).toBe('0')
    expect(within(select).getByRole('option', { name: '无限制' })).toBeInTheDocument()
    // Saving without changing anything would repeat the stored value, so the
    // button stays disabled until the draft differs.
    expect(screen.getByRole('button', { name: '保存分片上限' })).toBeDisabled()

    await user.selectOptions(select, '2')
    await user.click(screen.getByRole('button', { name: '保存分片上限' }))
    await waitFor(() => expect(api.updateTask).toHaveBeenCalledWith('t1', { max_shards_per_worker: 2 }))
  })

  it('does not offer 无限制 to a non-admin but still shows an uncapped task', async () => {
    renderDetail({ max_shards_per_worker: 0 })
    await screen.findByText('sync-prod-daily')

    const select = screen.getByRole('combobox', { name: '每工作节点分片上限' }) as HTMLSelectElement
    const options = within(select).getAllByRole('option').map((o) => o.textContent)
    expect(options).toContain('无限制（当前）')
    expect(options).not.toContain('无限制')
    expect(select.value).toBe('0')
    expect(within(select).getByRole('option', { name: '无限制（当前）' })).toBeDisabled()
  })

  it('disables save while a non-admin task still holds an out-of-range value', async () => {
    // Current value 4 is above this account's ceiling of 2. Re-sending it would be
    // rejected, so the button must stay disabled until the user picks a new value.
    renderDetail({ max_shards_per_worker: 4 })
    await screen.findByText('sync-prod-daily')

    const save = screen.getByRole('button', { name: '保存分片上限' })
    expect(save).toBeDisabled()

    await userEvent.setup().selectOptions(
      screen.getByRole('combobox', { name: '每工作节点分片上限' }), '2')
    expect(save).toBeEnabled()
  })

  it('shows the valid transfer range next to the input', async () => {
    renderDetail({ transfers: 4 })
    await screen.findByText('sync-prod-daily')

    const input = screen.getByRole('spinbutton', { name: '并发传输数' })
    expect(input).toHaveAttribute('min', '1')
    expect(input).toHaveAttribute('max', '64')
    // The range is visible without hovering, so a user does not have to guess.
    expect(screen.getByText('1–64')).toBeInTheDocument()
  })

  describe('manifest upload', () => {
    const failedManifest = {
      manifest_mode: true,
      status: 'failed' as const,
      manifest_file_name: 'paths.txt',
      manifest_download_status: 'failed' as const,
    }

    it('polls the task detail while the manifest is uploading', async () => {
      vi.useFakeTimers()
      const { unmount } = renderDetail({
        manifest_mode: true,
        manifest_file_name: 'paths.txt',
        manifest_download_status: 'uploading',
      })
      try {
        await act(async () => { await vi.advanceTimersByTimeAsync(100) })
        expect(screen.getByText(/清单文件上传中/)).toBeInTheDocument()
        const requests = api.getTask.mock.calls.length

        await act(async () => { await vi.advanceTimersByTimeAsync(3000) })

        expect(api.getTask.mock.calls.length).toBeGreaterThan(requests)
      } finally {
        unmount()
        vi.useRealTimers()
      }
    })

    it('surfaces the upload error next to the file name', async () => {
      renderDetail({ ...failedManifest, manifest_download_error: '原始清单文件已不在服务器上' })
      expect(await screen.findByText(/paths\.txt（归档失败：原始清单文件已不在服务器上）/)).toBeInTheDocument()
      expect(screen.getByText(/paths\.txt（归档失败/)).toHaveAttribute('title', '原始清单文件已不在服务器上')
    })

    it('falls back to a plain failure note without an error', async () => {
      renderDetail(failedManifest)
      expect(await screen.findByText('paths.txt（归档失败）')).toBeInTheDocument()
    })

    it('does not offer an archive retry button on failure', async () => {
      renderDetail(failedManifest)
      expect(await screen.findByText(/paths\.txt（归档失败/)).toBeInTheDocument()
      expect(screen.queryByRole('button', { name: '重试清单上传' })).not.toBeInTheDocument()
    })
  })

describe('manifestProgressDetail', () => {
  const base = (over: Partial<Task>): Task => ({
    id: 'diff_1', name: 'export', status: 'running', task_type: 'insight',
    insight_kind: 'export', created_at: '2026-12-02T10:00:00Z',
    ...over,
  }) as Task

  beforeEach(() => {
    // Elapsed text is derived from the clock, so pin it.
    vi.useFakeTimers()
    vi.setSystemTime(new Date('2026-12-02T10:01:30Z'))
  })
  afterEach(() => vi.useRealTimers())

  it('names the listing stage and how long it has been running', () => {
    const text = manifestProgressDetail(base({
      insight_stage: 'listing',
      source_started_at: '2026-12-02T10:00:00Z',
    }))
    expect(text).toBe('扫描数据中 · 已用 1 分 30 秒')
  })

  it('names the attribute stage and states how many files it covers', () => {
    // This is the case that used to read "扫描数据中…" for the whole 12.8-minute
    // pass over 9.18M files.
    const text = manifestProgressDetail(base({
      insight_stage: 'attributing',
      source_lines: 9180000,
      attrs_started_at: '2026-12-02T10:00:00Z',
    }))
    // 两行：第一行是工作量，第二行是阶段与时钟。
    expect(text).toBe('共 9,180,000 个文件\n生成属性中 · 已用 1 分 30 秒')
  })

  it('omits the total when it is not known yet', () => {
    // file_list selections never go through listing, so source_lines stays 0 until
    // the pass finishes.
    const text = manifestProgressDetail(base({
      insight_stage: 'attributing',
      attrs_started_at: '2026-12-02T10:00:00Z',
    }))
    expect(text).toBe('生成属性中 · 已用 1 分 30 秒')
  })

  it('falls back to the stage name when no timestamp is available', () => {
    expect(manifestProgressDetail(base({ insight_stage: 'attributing' }))).toBe('生成属性中')
  })

  it('shows how many rows are already written once the Agent reports them', () => {
    const text = manifestProgressDetail(base({
      insight_stage: 'attributing',
      source_lines: 1000,
      attrs_rows_done: 250,
      attrs_started_at: '2026-12-02T10:00:00Z',
    }))
    expect(text).toBe('已处理 250 / 1,000\n生成属性中 · 已用 1 分 30 秒')
  })

  it('never claims a percentage', () => {
    const text = manifestProgressDetail(base({
      insight_stage: 'attributing',
      source_lines: 100,
      attrs_started_at: '2026-12-02T10:00:00Z',
    }))
    expect(text).not.toMatch(/\d+%/)
  })
})


describe('archive state and execution details', () => {
  it('shows only the three first-screen fields until 更多 is expanded', async () => {
    renderDetail({
      task_type: 'insight', insight_kind: 'export', insight_stage: 'completed', status: 'completed',
      source_lines: 10, attrs_lines: 10, attrs_path: '/work/x.attrs.tsv',
      processor_worker_id: 'w-1', list_type: 'all_files',
      started_at: '2026-12-02T10:00:00Z', completed_at: '2026-12-02T10:02:00Z',
    })
    await screen.findByText('执行详情')
    expect(screen.getByText('处理工作节点')).toBeInTheDocument()
    expect(screen.getByText('总耗时')).toBeInTheDocument()
    // 次要字段先收起。
    expect(screen.queryByText('平均采集速度')).not.toBeInTheDocument()
    expect(screen.getByText(/更多 \d+ 项/)).toBeInTheDocument()
  })

  it('uses the indeterminate bar while a task is canceling', async () => {
    renderDetail({
      task_type: 'insight', insight_kind: 'export', insight_stage: 'attributing',
      status: 'canceling', source_lines: 1000, attrs_rows_done: 500, progress_pct: 50,
    })
    const bar = await screen.findByText('属性采集进度')
    const container = bar.closest('div')?.parentElement?.parentElement
    expect(container?.querySelector('.animate-pulse')).toBeTruthy()
  })
})
