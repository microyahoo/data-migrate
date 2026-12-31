import { describe, it, expect, vi, beforeEach } from 'vitest'
import { act, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { App } from './App'
import { useAuthStore } from '@/stores/auth'
import { useProgressStore } from '@/stores/progress'
import type { ListTasksParams } from '@/api/tasks'
import type { Task, Worker } from '@/api/types'

const api = vi.hoisted(() => ({
  me: vi.fn(),
  logout: vi.fn(),
  listTaskPage: vi.fn(),
  getTaskFacets: vi.fn(),
  listWorkers: vi.fn(),
  getWorker: vi.fn(),
  getWorkerResources: vi.fn(),
  listRegions: vi.fn(),
  createEventSource: vi.fn(),
  getMonitoring: vi.fn(),
}))

vi.mock('@/api/auth', () => ({ me: api.me, logout: api.logout }))
vi.mock('@/api/events', () => ({ createEventSource: api.createEventSource }))
vi.mock('@/api/monitoring', () => ({ monitoringQuery: { queryKey: ['admin', 'monitoring'], queryFn: api.getMonitoring, staleTime: Infinity } }))
vi.mock('@/api/tasks', () => ({
  listTaskPage: api.listTaskPage,
  getTaskFacets: api.getTaskFacets,
  taskDetailQuery: (id: string) => ({ queryKey: ['task', id, ''], queryFn: async () => undefined, enabled: false }),
}))
vi.mock('@/api/workers', () => ({ listWorkers: api.listWorkers, getWorker: api.getWorker, getWorkerResources: api.getWorkerResources }))
vi.mock('@/api/regions', () => ({ listRegions: api.listRegions }))

const task: Task = {
  id: 't1',
  name: 'sync-prod-daily',
  task_type: 'sync',
  owner: 'alice',
  source_fs: 's3box:/a',
  destination_fs: 's3box:/b',
  priority: 0,
  status: 'running',
  shards_total: 2,
  shards_done: 1,
  created_at: '2026-09-04T00:00:00Z',
  updated_at: '2026-09-04T00:00:00Z',
}

const worker: Worker = {
  id: 'w1',
  rc_addr: 'rc',
  status: 'online',
  active_shards: 0,
  last_seen: '2026-09-04T00:00:00Z',
  scheduling_disabled: false,
  max_shards: 8,
  node_uid: 'node-1',
  connection_state: 'connected',
  health_state: 'healthy',
}

let sourceOnMessage: ((event: { data: string }) => void) | null = null
let sourceClosed = false

beforeEach(() => {
  vi.clearAllMocks()
  sourceOnMessage = null
  sourceClosed = false
  useAuthStore.setState({ user: null, capabilities: {}, loading: true })
  window.history.replaceState(null, '', '#/')
  api.me.mockResolvedValue({
    username: 'alice',
    display_name: 'Alice',
    capabilities: {
      'task.create': true,
      'task.list': true,
      'landing.list': true,
      'warmup.list': true,
      'insight.list': true,
      'worker.manage': true,
      'worker.read': true,
      'remote.manage': true,
      'remote.read': true,
    },
  })
  api.listTaskPage.mockResolvedValue({
    items: [task],
    total: 1,
    page: 1,
    size: 10,
    facets: { all: 1, status: {}, priority: {}, owners: [], source_region: {}, dest_region: {}, scope: {} },
  })
  api.getTaskFacets.mockResolvedValue({ all: 1, status: {}, priority: {}, owners: [], source_region: {}, dest_region: {}, scope: {} })
  api.listWorkers.mockResolvedValue([worker])
  api.getWorker.mockResolvedValue(worker)
  api.getWorkerResources.mockResolvedValue({ resource_summary: { connected: true, collection_error_count: 0, window_valid_duration_seconds: 0 }, snapshot: {} })
  api.listRegions.mockResolvedValue({ items: [] })
  api.getMonitoring.mockResolvedValue({ enabled: false, environment: '', dashboards: [] })
  api.createEventSource.mockImplementation(() => {
    const source = {
      onmessage: null as ((event: { data: string }) => void) | null,
      onerror: null,
      close: () => { sourceClosed = true },
    }
    Object.defineProperty(source, 'onmessage', {
      set(handler) { sourceOnMessage = handler },
      get() { return sourceOnMessage },
    })
    return source as unknown as EventSource
  })
})

function renderApp() {
  return render(<App />)
}

describe('App integration', () => {
  it('shows monitoring navigation to admins when enabled', async () => {
    api.me.mockResolvedValue({ username: 'admin', is_admin: true })
    api.getMonitoring.mockResolvedValue({ enabled: true, environment: 'east', dashboards: [
      { id: 'business', title: '业务监控', embed_url: 'https://grafana.example/d/business', external_url: 'https://grafana.example/d/business' },
    ] })
    renderApp()
    fireEvent.click(await screen.findByRole('link', { name: '监控' }))
    expect(await screen.findByTitle('业务监控')).toBeInTheDocument()
  })

  it('does not expose monitoring navigation or config requests to ordinary users', async () => {
    window.history.replaceState(null, '', '#/monitoring/server')
    renderApp()
    expect(await screen.findByRole('alert')).toHaveTextContent('仅管理员')
    expect(screen.queryByRole('link', { name: '监控' })).not.toBeInTheDocument()
    expect(api.getMonitoring).not.toHaveBeenCalled()
  })

  it('renders default sync tasks route with nav', async () => {
    renderApp()
    expect(await screen.findByText('数据同步任务')).toBeInTheDocument()
    expect(await screen.findByText('sync-prod-daily')).toBeInTheDocument()
    expect(screen.queryByRole('link', { name: '运行总览' })).not.toBeInTheDocument()
    expect(screen.getAllByText('Alice').length).toBeGreaterThan(0)
    // SideNav section labels
    expect(screen.getByText('数据管理')).toBeInTheDocument()
    expect(screen.getByText('基础设施')).toBeInTheDocument()
  })

  it('routes to workers page via hash change', async () => {
    renderApp()
    expect(await screen.findByText('数据同步任务')).toBeInTheDocument()
    window.location.hash = '#/workers'
    expect(await screen.findByText('工作节点管理')).toBeInTheDocument()
    expect(await screen.findByText('node-1')).toBeInTheDocument()
  })

  it('keeps current user in top bar after auth resolves', async () => {
    renderApp()
    expect(await screen.findAllByText('Alice')).not.toHaveLength(0)
  })

  it('shows no user when auth request fails', async () => {
    api.me.mockRejectedValue(new Error('unauthorized'))
    renderApp()
    expect(await screen.findByText('暂无访问权限')).toBeInTheDocument()
    expect(screen.queryByText('数据管理')).not.toBeInTheDocument()
    expect(screen.queryByText('基础设施')).not.toBeInTheDocument()
    expect(api.listTaskPage).not.toHaveBeenCalled()
    expect(screen.queryByText('Alice')).not.toBeInTheDocument()
  })

  it('denies a logged-in user without task capabilities', async () => {
    api.me.mockResolvedValue({
      username: 'alice',
      display_name: 'Alice',
      is_admin: false,
      capabilities: {},
    })
    renderApp()
    expect(await screen.findByText('暂无访问权限')).toBeInTheDocument()
    expect(screen.queryByRole('link', { name: /数据归档|数据预热|数据洞察/ })).not.toBeInTheDocument()
    expect(api.listTaskPage).not.toHaveBeenCalled()
  })

  it('shows only sync tasks to a user with only sync list capability', async () => {
    api.me.mockResolvedValue({
      username: 'alice',
      display_name: 'Alice',
      is_admin: false,
      capabilities: { 'task.list': true },
    })
    renderApp()
    expect(await screen.findByText('数据同步任务')).toBeInTheDocument()
    expect(screen.getByRole('link', { name: /数据同步/ })).toBeInTheDocument()
    for (const label of ['数据归档', '数据预热', '数据洞察']) {
      expect(screen.queryByRole('link', { name: new RegExp(label) })).not.toBeInTheDocument()
    }
    window.location.hash = '#/landing'
    await waitFor(() => expect(screen.getByText('数据同步任务')).toBeInTheDocument())
    expect(screen.queryByText('数据归档任务')).not.toBeInTheDocument()
  })

  it('hides landing, warmup, and insight navigation without their list capabilities', async () => {
    api.me.mockResolvedValue({
      username: 'alice',
      display_name: 'Alice',
      is_admin: false,
      capabilities: { 'task.list': true },
    })
    renderApp()
    expect(await screen.findByRole('link', { name: /数据同步/ })).toBeInTheDocument()
    expect(screen.queryByRole('link', { name: /数据归档/ })).not.toBeInTheDocument()
    expect(screen.queryByRole('link', { name: /数据预热/ })).not.toBeInTheDocument()
    expect(screen.queryByRole('link', { name: /数据洞察/ })).not.toBeInTheDocument()
  })

  it('opens 数据洞察 to ordinary users who have the list capability', async () => {
    api.me.mockResolvedValue({
      username: 'alice',
      display_name: 'Alice',
      is_admin: false,
      capabilities: { 'task.list': true, 'insight.list': true, 'insight.create': true },
    })
    window.history.replaceState(null, '', '#/insight')

    renderApp()

    // The page renders for a non-admin: the list is scoped to their own tasks,
    // so there is nothing operator-only about it.
    expect(await screen.findByRole('link', { name: /数据洞察/ })).toBeInTheDocument()
    await waitFor(() => expect(screen.getByText('数据洞察任务')).toBeInTheDocument())
    expect(screen.queryByText('数据同步任务')).not.toBeInTheDocument()
    // Still capability-gated: without insight.list it falls back.
    expect(screen.queryByText('没有权限访问该页面')).not.toBeInTheDocument()
  })

  it('keeps warmup task pages admin-only even when ordinary users have list capabilities', async () => {
    api.me.mockResolvedValue({
      username: 'alice',
      display_name: 'Alice',
      is_admin: false,
      capabilities: {
        'task.list': true,
        'warmup.list': true,
        'insight.list': true,
      },
    })
    window.history.replaceState(null, '', '#/warmup')

    renderApp()

    expect(await screen.findByText('数据同步任务')).toBeInTheDocument()
    expect(screen.queryByText('数据预热任务')).not.toBeInTheDocument()
    expect(screen.queryByRole('link', { name: /数据预热/ })).not.toBeInTheDocument()
    window.location.hash = '#/warmup/new'
    await waitFor(() => expect(screen.getByText('数据同步任务')).toBeInTheDocument())
    expect(screen.queryByText('没有创建该类型任务的权限')).not.toBeInTheDocument()
  })

  it('opens landing lists to ordinary users with landing.list', async () => {
    api.me.mockResolvedValue({
      username: 'alice',
      display_name: 'Alice',
      is_admin: false,
      capabilities: { 'task.list': true, 'landing.list': true, 'landing.read': true },
    })
    window.history.replaceState(null, '', '#/landing')

    renderApp()

    expect(await screen.findByRole('link', { name: /数据归档/ })).toBeInTheDocument()
    await waitFor(() => expect(screen.getByText('数据归档任务')).toBeInTheDocument())
    expect(screen.queryByText('没有权限访问该页面')).not.toBeInTheDocument()
  })

  it('lets an ordinary user with landing.create open the landing create page but not without it', async () => {
    api.me.mockResolvedValue({
      username: 'alice',
      display_name: 'Alice',
      is_admin: false,
      capabilities: { 'task.list': true, 'landing.list': true, 'landing.read': true, 'landing.create': true },
    })
    window.history.replaceState(null, '', '#/landing/new')

    const { unmount } = renderApp()
    await waitFor(() => expect(screen.getAllByText('新建归档任务').length).toBeGreaterThan(0))
    expect(screen.queryByText('没有创建该类型任务的权限')).not.toBeInTheDocument()
    unmount()

    api.me.mockResolvedValue({
      username: 'alice',
      display_name: 'Alice',
      is_admin: false,
      capabilities: { 'task.list': true, 'landing.list': true, 'landing.read': true },
    })
    useAuthStore.setState({ user: null, capabilities: {}, loading: true })
    window.history.replaceState(null, '', '#/landing/new')
    renderApp()
    await screen.findByText('数据同步任务')
    expect(screen.queryByText('本地文件或 S3 对象 → S3 归档')).not.toBeInTheDocument()
    expect(screen.queryByText('没有创建该类型任务的权限')).not.toBeInTheDocument()
  })

  it('invalidates queries when SSE task_updated fires', async () => {
    renderApp()
    await screen.findByText('sync-prod-daily')
    const before = api.listTaskPage.mock.calls.length
    // initial task is running; simulate an update event -> refetch
    await waitFor(() => expect(sourceOnMessage).toBeTruthy())
    act(() => {
      sourceOnMessage?.({ data: JSON.stringify({ type: 'task_updated', payload: task }) })
    })
    await waitFor(() => expect(api.listTaskPage.mock.calls.length).toBeGreaterThan(before))
  })

  it('refetches task pages on activity transitions, not every progress sample', async () => {
    useProgressStore.setState({ progress: {} })
    renderApp()
    await screen.findByText(task.name)
    await waitFor(() => expect(sourceOnMessage).toBeTruthy())
    const before = api.listTaskPage.mock.calls.length
    const payload = { task_id: task.id, shards_total: 2, shards_running: 1, shards_done: 0, shards_failed: 0 }
    act(() => sourceOnMessage?.({ data: JSON.stringify({ type: 'task_progress', payload }) }))
    await waitFor(() => expect(api.listTaskPage.mock.calls.length).toBeGreaterThan(before))
    const after = api.listTaskPage.mock.calls.length
    act(() => sourceOnMessage?.({ data: JSON.stringify({ type: 'task_progress', payload: { ...payload, speed: 1024 } }) }))
    await act(async () => { await new Promise((resolve) => setTimeout(resolve, 20)) })
    expect(api.listTaskPage.mock.calls.length).toBe(after)
  })

  it('refreshes waiting pages and facets on activity and requeue boundaries', async () => {
    useProgressStore.setState({ progress: {} })
    let currentTask = { ...task, shards_total: 2, shards_done: 0, shards_running: 0, shards_failed: 0 }
    api.listTaskPage.mockImplementation((params: ListTasksParams = {}) => {
      const waiting = currentTask.shards_running === 0
      const matched = !params.status?.includes('waiting') || waiting
      return Promise.resolve({
        items: matched ? [{ ...currentTask }] : [], total: matched ? 1 : 0,
        // The status tabs describe the status-ignoring range: the one task
        // keeps its current phase count regardless of the selected status.
        status_counts: params.includeStatusCounts ? { [waiting ? 'waiting' : 'running']: 1 } : undefined,
        status_total: params.includeStatusCounts ? 1 : undefined,
        page: params.page || 1, size: params.size || 10,
      })
    })
    api.getTaskFacets.mockImplementation(async () => ({
      all: 1, status: { waiting: currentTask.shards_running === 0 ? 1 : 0, running: currentTask.shards_running > 0 ? 1 : 0 },
      priority: {}, owners: [], scope: {}, source_region: {}, dest_region: {},
    }))
    async function sendProgress(running: number) {
      currentTask = { ...currentTask, shards_running: running }
      vi.useFakeTimers()
      try {
        await act(async () => {
          const payload = { task_id: task.id, shards_total: 2, shards_running: running, shards_done: 0, shards_failed: 0 }
          sourceOnMessage?.({ data: JSON.stringify({ type: 'task_progress', payload }) })
          await vi.advanceTimersByTimeAsync(30_001)
        })
      } finally {
        vi.useRealTimers()
      }
    }
    renderApp()
    await screen.findByText(task.name)
    fireEvent.click(screen.getByRole('button', { name: /等待中/ }))
    await waitFor(() => expect(api.listTaskPage).toHaveBeenLastCalledWith(expect.objectContaining({ status: ['waiting'] })))
    await waitFor(() => expect(sourceOnMessage).toBeTruthy())
    await sendProgress(1)
    await waitFor(() => {
      // The selected status still hides the row (it is now running), but the
      // status tabs stay populated from the latest range distribution.
      expect(screen.queryByText(task.name)).not.toBeInTheDocument()
      expect(screen.getByRole('button', { name: /运行中/ })).toHaveTextContent('运行中1')
      expect(screen.getByRole('button', { name: /等待中/ })).toHaveTextContent('等待中0')
    })
    await sendProgress(0)
    await screen.findByText(task.name)
    await waitFor(() => {
      expect(screen.getByRole('button', { name: /运行中/ })).toHaveTextContent('运行中0')
      expect(screen.getByRole('button', { name: /等待中/ })).toHaveTextContent('等待中1')
    })
  })

  it('does not fetch workers on task pages when worker events arrive', async () => {
    renderApp()
    await screen.findByText('sync-prod-daily')
    const tasksBefore = api.listTaskPage.mock.calls.length
    expect(api.listWorkers).not.toHaveBeenCalled()
    await waitFor(() => expect(sourceOnMessage).toBeTruthy())
    act(() => {
      sourceOnMessage?.({ data: JSON.stringify({ type: 'worker_updated', payload: worker }) })
    })
    expect(api.listWorkers).not.toHaveBeenCalled()
    expect(api.listTaskPage.mock.calls.length).toBe(tasksBefore)
  })

  it('applies revisioned worker events to the workers page without refetching', async () => {
    const revisioned: Worker = { ...worker, id: 'w-rev', node_uid: 'node-rev-1', revision: 1 }
    api.listWorkers.mockResolvedValue([revisioned])
    window.location.hash = '#/workers'
    renderApp()
    expect(await screen.findByText('node-rev-1')).toBeInTheDocument()
    await waitFor(() => expect(sourceOnMessage).toBeTruthy())
    const workersBefore = api.listWorkers.mock.calls.length

    act(() => {
      sourceOnMessage?.({ data: JSON.stringify({ type: 'worker_updated', payload: { ...revisioned, node_uid: 'node-rev-2', active_shards: 3, revision: 2 } }) })
    })
    expect(await screen.findByText('node-rev-2')).toBeInTheDocument()
    expect(screen.getByText('3 / 8')).toBeInTheDocument()

    act(() => {
      sourceOnMessage?.({ data: JSON.stringify({ type: 'worker_deleted', payload: { id: 'w-rev', revision: 2 } }) })
    })
    await waitFor(() => expect(screen.queryByText('node-rev-2')).not.toBeInTheDocument())
    expect(api.listWorkers.mock.calls.length).toBe(workersBefore)
  })

  it('invalidates worker resource queries when SSE worker_updated fires', async () => {
    window.location.hash = '#/workers/w1'
    renderApp()
    expect(await screen.findByText('w1')).toBeInTheDocument()
    const resourcesBefore = api.getWorkerResources.mock.calls.length
    await waitFor(() => expect(sourceOnMessage).toBeTruthy())
    act(() => {
      sourceOnMessage?.({ data: JSON.stringify({ type: 'worker_updated', payload: worker }) })
    })
    await waitFor(() => expect(api.getWorkerResources.mock.calls.length).toBeGreaterThan(resourcesBefore))
  })

  it('closes EventSource on unmount', async () => {
    const { unmount } = renderApp()
    await screen.findByText('数据同步任务')
    unmount()
    await waitFor(() => expect(sourceClosed).toBe(true))
  })
})
