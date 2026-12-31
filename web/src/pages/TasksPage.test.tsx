import { describe, it, expect, vi, beforeEach } from 'vitest'
import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { MemoryRouter } from 'react-router-dom'
import { TasksPage } from './TasksPage'
import { SideNav } from '@/components/layout/SideNav'
import { useAuthStore } from '@/stores/auth'
import type { Task } from '@/api/types'

const api = vi.hoisted(() => ({
  listTaskPage: vi.fn(),
  getTaskFacets: vi.fn(),
  scanTask: vi.fn(),
  stopTask: vi.fn(),
  deleteTask: vi.fn(),
  getTask: vi.fn(),
  listInsightTasks: vi.fn(),
  getInsightTask: vi.fn(),
  cancelInsightManifest: vi.fn(),
}))
const dialogs = vi.hoisted(() => ({
  confirmDialog: vi.fn(),
  alertDialog: vi.fn(),
}))

vi.mock('@/api/tasks', () => api)
vi.mock('@/api/manifests', () => api)
vi.mock('@/components/shared/ConfirmDialog', () => dialogs)

import type { ListTasksParams } from '@/api/tasks'
import type { InsightListResponse, TaskListFacets, TaskListResponse } from '@/api/types'

function usesListScope(t: Task) {
  return !!t.manifest_mode || t.filter_type === 'file_list' || t.filter_type === 'dir_list'
}
function isWaitingSnap(t: Task) {
  const queued = t.status === 'running' && (t.shards_total ?? 0) > 0 && !t.shards_done && !t.shards_running && !t.shards_failed
  const scanning = t.status === 'running' && !(t.shards_total ?? 0)
  if (scanning) return false
  return t.status === 'pending' || t.status === 'importing' || queued
}
function isRunningSnap(t: Task) {
  const queued = t.status === 'running' && (t.shards_total ?? 0) > 0 && !t.shards_done && !t.shards_running && !t.shards_failed
  return t.status === 'running' && !queued
}

function statusCountsFor(matched: Task[]) {
  const matchedStatus: Record<string, number> = {}
  for (const task of matched) {
    const phase = task.insight_kind && insightScanning(task) ? 'scanning'
      : isWaitingSnap(task) ? 'waiting' : task.status === 'canceled' ? 'failed' : task.status
    matchedStatus[phase] = (matchedStatus[phase] ?? 0) + 1
  }
  return matchedStatus
}

// serveTasks emulates the server-side /api/tasks list endpoint for the mocked
// client: filter → facet (over the full set) → paginate → envelope. The page
// relies on the server for all filtering now, so the mock must honor params.
function serveTasks(all: Task[]) {
  return (params: ListTasksParams = {}): Promise<TaskListResponse> => {
    const inSet = (xs: string[] | undefined, v: string) => !xs || xs.length === 0 || xs.includes(v)
    // Server semantics: total/items follow every filter, while status_counts
    // and status_total drop only the status filter.
    const matching = (statuses: string[] | undefined) => all.filter((t) => {
      if (statuses && statuses.length) {
        const ok = statuses.some((s) => {
          if (s === 'waiting') return isWaitingSnap(t)
          if (s === 'running') return isRunningSnap(t)
          if (s === 'failed') return t.status === 'failed' || t.status === 'canceled'
          return t.status === s
        })
        if (!ok) return false
      }
      if (params.mine && t.owner !== 'alice' && t.owner !== 'iam:44841') return false
      if (!inSet(params.owner, t.owner || '')) return false
      if (!inSet(params.priority, String(t.priority))) return false
      if (params.scope && params.scope.length) {
        const scope = usesListScope(t) ? 'manifest' : 'all'
        if (!params.scope.includes(scope)) return false
      }
      if (params.q) {
        const needle = params.q.toLowerCase()
        if (!(t.name || '').toLowerCase().includes(needle) && !(t.id || '').toLowerCase().includes(needle)) return false
      }
      return true
    })
    const matched = matching(params.status)
    const range = matching(undefined)
    const status: Record<string, number> = {}
    const priority: Record<string, number> = {}
    const scope: Record<string, number> = {}
    const ownerMap = new Map<string, { label: string; count: number }>()
    for (const t of all) {
      if (isRunningSnap(t)) status.running = (status.running || 0) + 1
      if (isWaitingSnap(t)) status.waiting = (status.waiting || 0) + 1
      if (t.status === 'completed') status.completed = (status.completed || 0) + 1
      if (t.status === 'failed' || t.status === 'canceled') status.failed = (status.failed || 0) + 1
      priority[String(t.priority)] = (priority[String(t.priority)] || 0) + 1
      scope[usesListScope(t) ? 'manifest' : 'all'] = (scope[usesListScope(t) ? 'manifest' : 'all'] || 0) + 1
      if (t.owner) {
        const e = ownerMap.get(t.owner) || { label: t.owner_display_name || t.owner, count: 0 }
        e.count++
        ownerMap.set(t.owner, e)
      }
    }
    const page = params.page || 1
    const size = params.size || 10
    const start = (page - 1) * size
    return Promise.resolve({
      items: matched.slice(start, start + size),
      total: matched.length,
      status_counts: params.includeStatusCounts ? statusCountsFor(range) : undefined,
      status_total: params.includeStatusCounts ? range.length : undefined,
      page,
      size,
      facets: {
        all: all.length,
        status,
        priority,
        owners: [...ownerMap.entries()].map(([value, e]) => ({ value, label: e.label, count: e.count })),
        source_region: {},
        dest_region: {},
        scope,
      },
    })
  }
}

// serveInsight emulates /api/insight/tasks: like serveTasks but scope is the
// insight_kind (capacity/export/diff) and "scanning" is its own status bucket
// (capacity: running with no shards; manifest: insight_stage === 'listing').
function insightScanning(t: Task) {
  const kind = t.insight_kind || 'capacity'
  if (kind === 'capacity') return t.status === 'running' && !(t.shards_total ?? 0)
  return t.insight_stage === 'listing'
}
function serveInsight(all: Task[]) {
  return (params: ListTasksParams = {}): Promise<InsightListResponse> => {
    const inSet = (xs: string[] | undefined, v: string) => !xs || xs.length === 0 || xs.includes(v)
    const matching = (statuses: string[] | undefined) => all.filter((t) => {
      if (statuses && statuses.length) {
        const ok = statuses.some((s) => {
          if (s === 'scanning') return insightScanning(t)
          if (s === 'waiting') return !insightScanning(t) && isWaitingSnap(t)
          if (s === 'running') return !insightScanning(t) && isRunningSnap(t)
          if (s === 'failed') return t.status === 'failed' || t.status === 'canceled'
          return t.status === s
        })
        if (!ok) return false
      }
      if (!inSet(params.scope, t.insight_kind || 'capacity')) return false
      if (params.q) {
        const needle = params.q.toLowerCase()
        if (!(t.name || '').toLowerCase().includes(needle) && !(t.id || '').toLowerCase().includes(needle)) return false
      }
      return true
    })
    const matched = matching(params.status)
    const range = matching(undefined)
    const status: Record<string, number> = {}
    const scope: Record<string, number> = {}
    for (const t of all) {
      if (insightScanning(t)) status.scanning = (status.scanning || 0) + 1
      else if (isRunningSnap(t)) status.running = (status.running || 0) + 1
      if (!insightScanning(t) && isWaitingSnap(t)) status.waiting = (status.waiting || 0) + 1
      if (t.status === 'completed') status.completed = (status.completed || 0) + 1
      if (t.status === 'failed' || t.status === 'canceled') status.failed = (status.failed || 0) + 1
      const kind = t.insight_kind || 'capacity'
      scope[kind] = (scope[kind] || 0) + 1
    }
    const page = params.page || 1
    const size = params.size || 10
    const start = (page - 1) * size
    return Promise.resolve({
      items: matched.slice(start, start + size) as InsightListResponse['items'],
      total: matched.length,
      status_counts: params.includeStatusCounts ? statusCountsFor(range) : undefined,
      status_total: params.includeStatusCounts ? range.length : undefined,
      page,
      size,
      facets: { all: all.length, status, priority: {}, owners: [], source_region: {}, dest_region: {}, scope },
    })
  }
}

function makeTask(overrides: Partial<Task>): Task {
  return {
    id: 't1',
    name: 'sync-prod-daily',
    source_fs: 's3:prod-a',
    destination_fs: 's3:prod-b',
    priority: 0,
    status: 'running',
    shards_total: 10,
    shards_done: 4,
    shards_running: 2,
    shards_failed: 0,
    progress_pct: 40,
    avg_speed: 2048,
    created_at: '2026-09-04T00:00:00Z',
    updated_at: '2026-09-04T00:00:00Z',
    owner: 'alice',
    owner_display_name: 'Alice',
    ...overrides,
  }
}

const tasks: Task[] = [
  makeTask({ id: 't1', name: 'sync-prod-daily', status: 'running' }),
  makeTask({ id: 't2', name: 'sync-log-archive', status: 'completed', shards_total: 5, shards_done: 5 }),
  makeTask({ id: 't3', name: 'sync-model-wts', status: 'failed', last_error: 'boom', owner: 'bob', owner_display_name: 'Bob', shards_total: 10, shards_done: 0 }),
  makeTask({ id: 't4', name: 'sync-backup-nightly', status: 'pending', shards_total: 0, shards_done: 0 }),
]

function renderPage(taskType: 'sync' | 'landing' | 'warmup' | 'insight' = 'sync', includeSideNav = false) {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  const utils = render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter initialEntries={['/tasks']}>
        {includeSideNav && <SideNav />}
        <TasksPage taskType={taskType} />
      </MemoryRouter>
    </QueryClientProvider>,
  )
  return { ...utils, queryClient }
}

beforeEach(() => {
  vi.clearAllMocks()
  useAuthStore.setState({
    user: {
      username: 'alice',
      display_name: 'Alice',
      capabilities: { 'task.create': true, 'task.execute': true, 'task.delete': true },
    },
    capabilities: { 'task.create': true, 'task.execute': true, 'task.delete': true },
    loading: false,
  })
  api.listTaskPage.mockImplementation(serveTasks(tasks))
  api.getTaskFacets.mockImplementation(async () => (await serveTasks(tasks)()).facets)
  dialogs.confirmDialog.mockResolvedValue(true)
  dialogs.alertDialog.mockResolvedValue(undefined)
})

describe('TasksPage', () => {
  it.each([
    ['created', '起始日期', 'timeFrom'],
    ['finished', '结束日期', 'timeTo'],
  ])('only requests %s counts once a date bound is set', async (field, label, bound) => {
    const user = userEvent.setup()
    renderPage()
    await screen.findByText('sync-prod-daily')
    const initialRequests = api.listTaskPage.mock.calls.length
    await user.selectOptions(screen.getByLabelText('时间筛选维度'), field)
    const input = screen.getByLabelText(label)
    expect(api.listTaskPage).toHaveBeenCalledTimes(initialRequests)

    fireEvent.change(input, { target: { value: '2026-12-01' } })
    await waitFor(() => expect(api.listTaskPage).toHaveBeenLastCalledWith(expect.objectContaining({
      timeField: field, [bound]: '2026-12-01', includeStatusCounts: true,
    })))
    fireEvent.change(input, { target: { value: '' } })
    await waitFor(() => expect(api.listTaskPage).toHaveBeenLastCalledWith(expect.objectContaining({
      timeField: undefined, [bound]: undefined, includeStatusCounts: undefined,
    })))
  })

  it.each(['sync', 'landing', 'warmup', 'insight'] as const)('counts all filtered pages on the %s list', async (type) => {
    const matched = Array.from({ length: 12 }, (_, i) => makeTask({
      id: `matched-${i}`, name: `daily-${i}`, status: i === 11 ? 'canceled' : 'completed',
    }))
    const all = [...matched, makeTask({ id: 'other', name: 'unrelated', status: 'running' })]
    api.listTaskPage.mockImplementation(serveTasks(all))
    api.getTaskFacets.mockResolvedValue((await serveTasks(all)()).facets)
    api.listInsightTasks.mockImplementation(serveInsight(all))
    const user = userEvent.setup()
    renderPage(type)
    const search = screen.getByPlaceholderText('搜索名称 / ID')
    const pill = (label: string) => screen.getAllByText(label, { selector: 'button > span' })[0].closest('button')!
    await user.type(search, 'daily')
    await waitFor(() => expect(pill('全部')).toHaveTextContent('全部12'))
    expect(pill('已完成')).toHaveTextContent('已完成11')
    expect(pill('失败')).toHaveTextContent('失败1')
    expect(pill('运行中')).toHaveTextContent('运行中0')
    await user.click(screen.getByRole('button', { name: '2' }))
    await screen.findByText('daily-11')
    expect(pill('全部')).toHaveTextContent('全部12')
    await user.click(pill('失败'))
    // Selecting a status narrows the table total (and pages) only; the
    // status navigation keeps the distribution of the other filters' range.
    await waitFor(() => expect(pill('全部')).toHaveTextContent('全部12'))
    expect(pill('已完成')).toHaveTextContent('已完成11')
    expect(pill('失败')).toHaveTextContent('失败1')
    await waitFor(() => expect(screen.getByText('显示 1-1 / 共 1 条')).toBeInTheDocument())
    expect(screen.getByText('daily-11')).toBeInTheDocument()
    expect(screen.queryByText('daily-0')).not.toBeInTheDocument()
    await user.type(search, '-absent')
    await waitFor(() => expect(pill('全部')).toHaveTextContent('全部0'))
    expect(pill('失败')).toHaveTextContent('失败0')
    expect(pill('已完成')).toHaveTextContent('已完成0')
  })

  it.each(['sync', 'insight'] as const)('keeps the %s top counts while searching within a selected status', async (type) => {
    const all = [
      ...Array.from({ length: 3 }, (_, i) => makeTask({ id: `hit-${i}`, name: `daily-hit-${i}`, status: 'completed' })),
      ...Array.from({ length: 2 }, (_, i) => makeTask({ id: `miss-${i}`, name: `monthly-${i}`, status: 'failed' })),
    ]
    api.listTaskPage.mockImplementation(serveTasks(all))
    api.getTaskFacets.mockResolvedValue((await serveTasks(all)()).facets)
    api.listInsightTasks.mockImplementation(serveInsight(all))
    const user = userEvent.setup()
    renderPage(type)
    const search = screen.getByPlaceholderText('搜索名称 / ID')
    const pill = (label: string) => screen.getAllByText(label, { selector: 'button > span' })[0].closest('button')!
    await screen.findByText('daily-hit-0')
    await user.click(pill('已完成'))
    await waitFor(() => expect(pill('全部')).toHaveTextContent('全部5'))
    expect(pill('失败')).toHaveTextContent('失败2')
    await user.type(search, 'daily')
    // Search narrows the range itself, and the selected status only narrows
    // the page: both totals are explicit and different.
    await waitFor(() => expect(pill('全部')).toHaveTextContent('全部3'))
    expect(pill('已完成')).toHaveTextContent('已完成3')
    expect(pill('失败')).toHaveTextContent('失败0')
    await waitFor(() => expect(screen.getByText('显示 1-3 / 共 3 条')).toBeInTheDocument())
  })

  it.each(['sync', 'insight'] as const)('keeps status-only %s navigation on server facets without asking for range counts', async (type) => {
    const all = [
      ...Array.from({ length: 3 }, (_, i) => makeTask({ id: `done-${i}`, name: `done-${i}`, status: 'completed' })),
      ...Array.from({ length: 2 }, (_, i) => makeTask({ id: `fail-${i}`, name: `fail-${i}`, status: 'failed' })),
    ]
    api.listTaskPage.mockImplementation(serveTasks(all))
    api.getTaskFacets.mockResolvedValue((await serveTasks(all)()).facets)
    api.listInsightTasks.mockImplementation(serveInsight(all))
    const user = userEvent.setup()
    renderPage(type)
    const pill = (label: string) => screen.getAllByText(label, { selector: 'button > span' })[0].closest('button')!
    await screen.findAllByText('done-0')
    const request = type === 'insight' ? api.listInsightTasks : api.listTaskPage
    const before = request.mock.calls.length
    await user.click(pill('已完成'))
    await waitFor(() => expect(request.mock.calls.length).toBeGreaterThan(before))
    const statusOnly = request.mock.calls.at(-1)![0]
    expect(statusOnly.status).toEqual(['completed'])
    expect(statusOnly.includeStatusCounts).toBeUndefined()
    // The top counts come straight from the global facets; no pending ellipsis.
    expect(pill('全部')).toHaveTextContent('全部5')
    expect(pill('失败')).toHaveTextContent('失败2')
    expect(pill('已完成')).toHaveTextContent('已完成3')
    expect(screen.queryByText('…')).not.toBeInTheDocument()
    expect(await screen.findByText('显示 1-3 / 共 3 条')).toBeInTheDocument()
    // A non-status narrowing filter opts into the new range fields.
    await user.type(screen.getByPlaceholderText('搜索名称 / ID'), 'done')
    await waitFor(() => {
      const last = request.mock.calls.at(-1)![0]
      expect(last.includeStatusCounts).toBe(true)
      expect(last.status).toEqual(['completed'])
    })
  })

  it('shows pending counts until the global facets load on a status-only view', async () => {
    const all = [makeTask({ id: 'done', name: 'done', status: 'completed' })]
    let resolveFacets: (value: TaskListFacets) => void = () => {}
    api.listTaskPage.mockImplementation(serveTasks(all))
    api.getTaskFacets.mockImplementation(() => new Promise<TaskListFacets>((resolve) => { resolveFacets = resolve }))
    // A persisted status filter means the first render is already status-only.
    sessionStorage.setItem('dataflux.tasks.alice.sync.filters', JSON.stringify({ statuses: ['completed'] }))
    renderPage()
    const pill = (label: string) => screen.getAllByText(label, { selector: 'button > span' })[0].closest('button')!
    await waitFor(() => expect(pill('全部')).toHaveTextContent('全部…'))
    resolveFacets((await serveTasks(all)()).facets)
    await waitFor(() => expect(pill('全部')).toHaveTextContent('全部1'))
  })

  it('hides a server-resolved default landing destination in the list until revealed', async () => {
    const user = userEvent.setup()
    const hidden = makeTask({
      id: 'default-target', name: 'landing-default-target', task_type: 'landing',
      destination_fs: 'archive-s3:archive-bucket/volcengine/task_9', destination_from_default: true,
    })
    const explicit = makeTask({
      id: 'explicit-target', name: 'landing-explicit-target', task_type: 'landing',
      destination_fs: 'archive-s3:explicit-bucket/volcengine/task_10', destination_from_default: false,
    })
    api.listTaskPage.mockImplementation(serveTasks([hidden, explicit]))
    api.getTaskFacets.mockImplementation(async () => (await serveTasks([hidden, explicit])()).facets)
    const { container } = renderPage('landing')
    await screen.findByText('landing-default-target')
    // The masked row (including title/hint attributes) must not carry the
    // archive remote, bucket, or generated path anywhere in the DOM.
    expect(container.innerHTML).not.toContain('archive-bucket/volcengine/task_9')
    // The explicitly chosen destination on the other row stays visible.
    expect(screen.getByText('explicit-bucket/volcengine/task_10')).toBeInTheDocument()
    const hiddenRow = screen.getByText('landing-default-target').closest('tr')!
    expect(within(hiddenRow).getByText('区域默认目标端')).toBeInTheDocument()
    expect(hiddenRow.innerHTML).not.toContain('archive-s3')
    await user.click(within(hiddenRow).getByRole('button', { name: '查看目标端' }))
    expect(await within(hiddenRow).findByText('archive-bucket/volcengine/task_9')).toBeInTheDocument()
    expect(within(hiddenRow).getByTitle('archive-s3:archive-bucket/volcengine/task_9')).toBeInTheDocument()
    expect(within(hiddenRow).queryByText('区域默认目标端')).not.toBeInTheDocument()
  })

  it('requests only the selected server page and retains global facet counts', async () => {
    api.listTaskPage.mockImplementation(serveTasks(Array.from({ length: 25 }, (_, index) => makeTask({
      id: `page-task-${index}`, name: `分页任务 ${index}`,
    }))))
    const user = userEvent.setup()
    renderPage()
    await screen.findByText('page-task-0')
    expect(screen.queryByText('page-task-10')).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: '2' }))
    await screen.findByText('page-task-10')
    expect(screen.queryByText('page-task-0')).not.toBeInTheDocument()
    expect(api.listTaskPage).toHaveBeenLastCalledWith(expect.objectContaining({ page: 2, size: 10 }))
    await user.type(screen.getByPlaceholderText('搜索名称 / ID'), 'page-task-24')
    await waitFor(() => expect(api.listTaskPage).toHaveBeenLastCalledWith(expect.objectContaining({ page: 1, q: 'page-task-24' })))
    expect(await screen.findByText('page-task-24')).toBeInTheDocument()
    expect(api.getTaskFacets).toHaveBeenCalledTimes(1)
  })

  it('keeps previous rows during paging without showing stale row actions', async () => {
    const facets = (await serveTasks([])()).facets
    const first = { facets, items: [makeTask({ id: 'first', name: 'first-page-task' })], total: 11, page: 1, size: 10 }
    let finishPage!: (value: typeof first) => void
    api.listTaskPage.mockResolvedValueOnce(first).mockImplementationOnce(() => new Promise((resolve) => { finishPage = resolve }))
    const user = userEvent.setup()
    renderPage()
    await screen.findByText('first-page-task')
    await user.click(screen.getByRole('button', { name: '2' }))
    expect(screen.getByText('first-page-task')).toBeInTheDocument()
    expect(screen.getByRole('table')).toHaveAttribute('aria-busy', 'true')
    expect(screen.getByText('更新中…')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /^删除$/ })).not.toBeInTheDocument()
    await act(async () => finishPage({ ...first, page: 2, items: [makeTask({ id: 'second', name: 'second-page-task' })] }))
    expect(await screen.findByText('second-page-task')).toBeInTheDocument()
    expect(screen.queryByText('first-page-task')).not.toBeInTheDocument()
    expect(screen.getByRole('table')).toHaveAttribute('aria-busy', 'false')
  })

  it('does not keep a different viewer\'s rows as placeholders', async () => {
    api.listTaskPage.mockResolvedValueOnce({ facets: (await serveTasks([])()).facets, items: [makeTask({ name: 'private-alice-task' })], total: 1, page: 1, size: 10 })
    renderPage()
    await screen.findByText('private-alice-task')
    api.listTaskPage.mockImplementation(() => new Promise(() => {}))
    await act(async () => useAuthStore.setState({ user: { username: 'bob', ownership_id: 'iam:bob' } }))
    expect(screen.queryByText('private-alice-task')).not.toBeInTheDocument()
  })

  it('shows a query error rather than an empty list on failure', async () => {
    api.listTaskPage.mockRejectedValue(new Error('query task page failed'))
    renderPage()
    expect(await screen.findByText('任务列表加载失败：query task page failed')).toBeInTheDocument()
  })


  it('does not poll task lists from either the sidebar or the sync page', async () => {
    vi.useFakeTimers()
    useAuthStore.setState({ capabilities: { 'task.list': true } })
    const { unmount } = renderPage('sync', true)
    try {
      await act(async () => { await vi.advanceTimersByTimeAsync(100) })
      expect(screen.getByText('sync-prod-daily')).toBeInTheDocument()
      expect(api.listTaskPage).toHaveBeenCalledWith(expect.objectContaining({ taskType: 'sync' }))
      const requests = api.listTaskPage.mock.calls.length

      await act(async () => { await vi.advanceTimersByTimeAsync(30000) })

      expect(api.listTaskPage.mock.calls.length).toBe(requests)
    } finally {
      unmount()
      vi.useRealTimers()
    }
  })
  it('shows manifest result count, completion and listing speed with copy/cancel actions', async () => {
    useAuthStore.setState({ capabilities: { 'insight.create': true, 'insight.execute': true } })
    const completed = makeTask({ id: 'diff-done', name: 'export-result', task_type: 'insight', insight_kind: 'export', insight_stage: 'completed', status: 'completed', shard_files_done: 0, source_lines: 34809998, difference_lines: 34809998, total_files: 34809998, source_started_at: '2026-09-16T00:00:00Z', source_completed_at: '2026-09-16T00:01:00Z' })
    const listing = makeTask({ id: 'diff-listing', name: 'export-listing', task_type: 'insight', insight_kind: 'export', insight_stage: 'listing' })
    api.listInsightTasks.mockImplementation(serveInsight([completed, listing]))
    api.getInsightTask.mockResolvedValue(completed)
    api.cancelInsightManifest.mockResolvedValue({ status: 'canceling' })
    const user = userEvent.setup()
    renderPage('insight')
    await screen.findByText('export-result')
    expect(screen.getByText('100%')).toBeInTheDocument()
    expect(screen.getByText('34,809,998')).toBeInTheDocument()
    expect(screen.queryByText('0 / 34,809,998')).not.toBeInTheDocument()
    expect(screen.getByText('平均')).toBeInTheDocument()
    expect(screen.getAllByRole('button', { name: '复制' })).toHaveLength(2)
    await user.click(screen.getAllByRole('button', { name: '复制' })[0])
    await waitFor(() => expect(window.location.hash).toBe('#/insight/new?copy=diff-done'))
    await user.click(screen.getByRole('button', { name: '取消' }))
    await waitFor(() => expect(api.cancelInsightManifest).toHaveBeenCalledWith('diff-listing'))
    expect(api.stopTask).not.toHaveBeenCalled()
  })
  it('drives insight list server-side: pagination, scope filter, scanning facet', async () => {
    useAuthStore.setState({ capabilities: { 'insight.create': true, 'insight.execute': true } })
    const all = [
      makeTask({ id: 'cap-run', name: 'cap-scanning', task_type: 'insight', insight_kind: 'capacity', status: 'running', shards_total: 0, shards_done: 0 }),
      makeTask({ id: 'exp-list', name: 'export-listing', task_type: 'insight', insight_kind: 'export', insight_stage: 'listing', status: 'running' }),
      makeTask({ id: 'exp-done', name: 'export-done', task_type: 'insight', insight_kind: 'export', insight_stage: 'completed', status: 'completed' }),
      makeTask({ id: 'diff-done', name: 'diff-done', task_type: 'insight', insight_kind: 'diff', insight_stage: 'completed', status: 'completed' }),
    ]
    api.listInsightTasks.mockImplementation(serveInsight(all))
    const user = userEvent.setup()
    renderPage('insight')

    // First render requests page 1 with a size, from the insight endpoint.
    await screen.findByText('cap-scanning')
    await waitFor(() => expect(api.listInsightTasks).toHaveBeenCalled())
    const firstCall = api.listInsightTasks.mock.calls[0][0] as ListTasksParams
    expect(firstCall.taskType).toBe('insight')
    expect(firstCall.page).toBe(1)
    expect(firstCall.size).toBeGreaterThan(0)

    // The "扫描中" status pill count comes from the server scanning facet (2:
    // the capacity scan + the manifest listing stage).
    const scanningPill = screen.getAllByRole('button', { name: /扫描中/ })[0]
    expect(within(scanningPill).getByText('2')).toBeInTheDocument()

    // Clicking the scanning pill drives filtering through the server: it sends
    // status=scanning and the rendered rows are only what the server returns.
    await user.click(scanningPill)
    await waitFor(() => {
      const last = api.listInsightTasks.mock.calls.at(-1)![0] as ListTasksParams
      expect(last.status).toContain('scanning')
    })
    await waitFor(() => expect(screen.queryByText('export-done')).not.toBeInTheDocument())
    expect(screen.getByText('cap-scanning')).toBeInTheDocument()
    expect(screen.getByText('export-listing')).toBeInTheDocument()
    expect(api.getTaskFacets).not.toHaveBeenCalled()
  })
  it('polls for an off-page canceling task until it appears in the failed results', async () => {
    sessionStorage.setItem('dataflux.tasks.alice.insight.filters', JSON.stringify({ statuses: ['failed'] }))
    const task = makeTask({ name: 'canceling-export', task_type: 'insight', insight_kind: 'export', status: 'canceling' })
    const serve = serveInsight([task])
    api.listInsightTasks.mockImplementation(serve)
    vi.useFakeTimers()
    const { unmount } = renderPage('insight')
    try {
      await act(async () => { await vi.advanceTimersByTimeAsync(100) })
      expect(screen.queryByText(task.name)).not.toBeInTheDocument()
      task.status = 'canceled'
      await act(async () => { await vi.advanceTimersByTimeAsync(30_100) })
      expect(screen.getByText(task.name)).toBeInTheDocument()
      await act(async () => { await vi.advanceTimersByTimeAsync(30_100) })
      expect(api.listInsightTasks).toHaveBeenCalledTimes(2)
      expect(api.getTaskFacets).not.toHaveBeenCalled()
    } finally {
      unmount()
      vi.useRealTimers()
    }
  })

  it('renders task list with status badges and stat pills', async () => {
    renderPage()
    expect(await screen.findByText('sync-prod-daily')).toBeInTheDocument()
    expect(screen.getByText('sync-log-archive')).toBeInTheDocument()
    expect(screen.getAllByText('运行中').length).toBeGreaterThan(0)
    expect(screen.getAllByText('已完成').length).toBeGreaterThan(0)
    expect(screen.getAllByText('失败').length).toBeGreaterThan(0)
    // stat pill counts
    expect(screen.getAllByText('4')).not.toHaveLength(0)
  })

  it('disables destructive selection and operations for public tasks owned by others', async () => {
    api.listTaskPage.mockImplementation(serveTasks([
      makeTask({ id: 'public-task', owner: 'bob', is_public: true }),
      makeTask({ id: 'my-task', owner: 'alice' }),
    ]))
    const user = userEvent.setup()
    renderPage()
    await screen.findByText('public-task')
    const publicRow = screen.getByText('公开').closest('tr')
    expect(publicRow).not.toBeNull()
    const publicCheckbox = publicRow?.querySelector('input[type="checkbox"]')
    expect(publicCheckbox).toBeDisabled()
    expect(within(publicRow as HTMLElement).queryByRole('button', { name: '停止' })).not.toBeInTheDocument()
    const ownRow = screen.getByText('my-task').closest('tr')
    expect(ownRow?.querySelector('input[type="checkbox"]')).not.toBeDisabled()
    await user.click(ownRow?.querySelector('input[type="checkbox"]') as HTMLInputElement)
    expect(await screen.findByRole('button', { name: /批量删除/ })).toBeInTheDocument()
  })

  it('filters by stat pill (运行中)', async () => {
    const user = userEvent.setup()
    renderPage()
    await screen.findByText('sync-prod-daily')
    // 运行中 pill has count 1, click it
    const runningPill = screen.getAllByRole('button', { name: /运行中/ })[0]
    await user.click(runningPill)
    expect(screen.queryByText('sync-log-archive')).not.toBeInTheDocument()
    expect(screen.getByText('sync-prod-daily')).toBeInTheDocument()
  })

  it('searches by task name', async () => {
    const user = userEvent.setup()
    renderPage()
    await screen.findByText('sync-prod-daily')
    await user.type(screen.getByPlaceholderText('搜索名称 / ID'), 'log-archive')
    // search is debounced + served server-side, so wait for the refiltered page
    await waitFor(() => expect(screen.queryByText('sync-prod-daily')).not.toBeInTheDocument())
    expect(screen.getByText('sync-log-archive')).toBeInTheDocument()
  })

  it('searches by task id and clears the query', async () => {
    const user = userEvent.setup()
    renderPage()
    await screen.findByText('sync-prod-daily')
    await user.type(screen.getByPlaceholderText('搜索名称 / ID'), 't2')
    await waitFor(() => expect(screen.queryByText('sync-prod-daily')).not.toBeInTheDocument())
    expect(screen.getByText('sync-log-archive')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: '清除搜索' }))
    await screen.findByText('sync-prod-daily')
    expect(screen.getByText('sync-log-archive')).toBeInTheDocument()
  })

  it('refreshes data without resetting the current filters', async () => {
    const user = userEvent.setup()
    renderPage()
    await screen.findByText('sync-prod-daily')
    const search = screen.getByPlaceholderText('搜索名称 / ID')
    await user.type(search, 'log-archive')
    await waitFor(() => expect(screen.queryByText('sync-prod-daily')).not.toBeInTheDocument())
    const before = api.listTaskPage.mock.calls.length

    await user.click(screen.getByRole('button', { name: '↻ 刷新' }))
    await waitFor(() => expect(api.listTaskPage.mock.calls.length).toBeGreaterThan(before))
    expect(search).toHaveValue('log-archive')
    expect(screen.getByText('sync-log-archive')).toBeInTheDocument()
    expect(screen.queryByText('sync-prod-daily')).not.toBeInTheDocument()
  })

  it('clears filters when switching task categories', async () => {
    const user = userEvent.setup()
    const insightTask = makeTask({ id: 'insight-1', name: 'insight-daily', status: 'completed' })
    api.listTaskPage.mockImplementation(serveTasks(tasks))
    api.listInsightTasks.mockImplementation(serveInsight([insightTask]))
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const view = render(
      <QueryClientProvider client={queryClient}>
        <MemoryRouter initialEntries={['/tasks']}>
          <TasksPage taskType="sync" />
        </MemoryRouter>
      </QueryClientProvider>,
    )
    await screen.findByText('sync-prod-daily')
    await user.click(screen.getAllByRole('button', { name: /运行中/ })[0])
    expect(screen.queryByText('sync-log-archive')).not.toBeInTheDocument()

    view.rerender(
      <QueryClientProvider client={queryClient}>
        <MemoryRouter initialEntries={['/insight']}>
          <TasksPage taskType="insight" />
        </MemoryRouter>
      </QueryClientProvider>,
    )
    expect(await screen.findByText('insight-daily')).toBeInTheDocument()
  })

  it('labels pasted file lists as list scope', async () => {
    api.listTaskPage.mockImplementation(serveTasks([
      makeTask({ id: 'all', name: 'all-files', filter_type: 'all' }),
      makeTask({ id: 'list', name: 'selected-files', filter_type: 'file_list', manifest_mode: false }),
    ]))
    renderPage()
    await screen.findByText('selected-files')
    const rows = screen.getAllByText(/全部文件|清单模式/)
    expect(rows.some((node) => node.textContent === '全部文件')).toBe(true)
    expect(rows.some((node) => node.textContent === '清单模式')).toBe(true)
  })

  it('isolates saved filters when IAM accounts switch in place', async () => {
    const user = userEvent.setup()
    renderPage()
    await user.click(await screen.findByRole('button', { name: '我创建的' }))
    expect(screen.getByRole('button', { name: '我创建的' })).toHaveAttribute('aria-pressed', 'true')
    await act(async () => useAuthStore.setState({ user: { username: 'alice', ownership_id: 'iam:other' } }))
    expect(screen.getByRole('button', { name: '我创建的' })).toHaveAttribute('aria-pressed', 'false')
    expect(sessionStorage.getItem('dataflux.tasks.alice.sync.filters')).toContain('"mineOnly":true')
    expect(sessionStorage.getItem('dataflux.tasks.iam%3Aother.sync.filters')).toContain('"mineOnly":false')
  })

  it('loads owner counts on demand excluding only the owner selection', async () => {
    const user = userEvent.setup()
    useAuthStore.setState({ user: { username: 'alice', is_admin: true } })
    sessionStorage.setItem('dataflux.tasks.alice.sync.filters', JSON.stringify({ ownerSel: ['alice'], statuses: ['failed'] }))
    renderPage()
    const owner = await screen.findByRole('button', { name: /创建者/ })
    expect(api.getTaskFacets).toHaveBeenCalledTimes(1)
    api.getTaskFacets.mockResolvedValueOnce((await serveTasks([tasks[2]])()).facets)
    await user.click(owner)
    await waitFor(() => expect(api.getTaskFacets).toHaveBeenLastCalledWith('sync', expect.objectContaining({ status: ['failed'] })))
    expect(api.getTaskFacets.mock.calls.at(-1)?.[1]).not.toHaveProperty('owner')
    expect(await screen.findByRole('button', { name: /Bob.*1/ })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /Alice.*0/ })).toBeInTheDocument()
  })

  it('toggles 我创建的 to only show own tasks', async () => {
    const user = userEvent.setup()
    renderPage()
    await screen.findByText('sync-prod-daily')
    await user.click(screen.getByRole('button', { name: /我创建的/ }))
    expect(screen.getByText('sync-prod-daily')).toBeInTheDocument()
    expect(screen.queryByText('sync-model-wts')).not.toBeInTheDocument()
  })

  it('matches IAM ownership_id in the 我创建的 filter', async () => {
    const user = userEvent.setup()
    useAuthStore.setState({
      user: { username: 'hairui', display_name: 'Hairui', ownership_id: 'iam:44841' },
      capabilities: {},
      loading: false,
    })
    api.listTaskPage.mockImplementation(serveTasks([
      makeTask({ id: 't-iam', name: 'iam-task', owner: 'iam:44841', owner_display_name: 'Hairui' }),
      makeTask({ id: 't-other', name: 'other-task', owner: 'bob', owner_display_name: 'Bob' }),
    ]))
    renderPage()
    await screen.findByText('iam-task')
    await user.click(screen.getByRole('button', { name: /我创建的/ }))
    expect(screen.getByText('iam-task')).toBeInTheDocument()
    expect(screen.queryByText('other-task')).not.toBeInTheDocument()
  })

  it('calls stopTask after confirm on running task', async () => {
    const user = userEvent.setup()
    api.stopTask.mockResolvedValue({})
    renderPage()
    await screen.findByText('sync-prod-daily')
    await user.click(screen.getAllByRole('button', { name: '停止' })[0])
    await waitFor(() => expect(api.stopTask).toHaveBeenCalledWith('t1'))
  })

  it('calls deleteTask after confirm', async () => {
    const user = userEvent.setup()
    api.deleteTask.mockResolvedValue({})
    renderPage()
    await screen.findByText('sync-prod-daily')
    await user.click(screen.getAllByRole('button', { name: '删除' })[0])
    await waitFor(() => expect(api.deleteTask).toHaveBeenCalledWith('t1'))
  })

  it('skips stop/delete when confirm is cancelled', async () => {
    const user = userEvent.setup()
    dialogs.confirmDialog.mockResolvedValue(false)
    renderPage()
    await screen.findByText('sync-prod-daily')
    await user.click(screen.getAllByRole('button', { name: '停止' })[0])
    await user.click(screen.getAllByRole('button', { name: '删除' })[0])
    expect(api.stopTask).not.toHaveBeenCalled()
    expect(api.deleteTask).not.toHaveBeenCalled()
  })

  it('bulk selects and deletes', async () => {
    const user = userEvent.setup()
    api.deleteTask.mockResolvedValue({})
    renderPage()
    await screen.findByText('sync-prod-daily')
    const checkboxes = screen.getAllByRole('checkbox')
    await user.click(checkboxes[1])
    await user.click(checkboxes[2])
    await user.click(screen.getByRole('button', { name: /批量删除/ }))
    await waitFor(() => {
      expect(api.deleteTask).toHaveBeenCalledWith('t1')
      expect(api.deleteTask).toHaveBeenCalledWith('t2')
    })
  })

  it('clears a search with no matches and restores the list', async () => {
    const user = userEvent.setup()
    renderPage()
    await screen.findByText('sync-prod-daily')
    const search = screen.getByPlaceholderText('搜索名称 / ID')
    await user.type(search, 'no-match-999')
    await screen.findByText('没有符合条件的任务')
    await user.click(screen.getByRole('button', { name: '清除搜索和筛选' }))
    expect(search).toHaveValue('')
    expect(await screen.findByText('sync-prod-daily')).toBeInTheDocument()
  })

  it('shows empty state', async () => {
    api.listTaskPage.mockImplementation(serveTasks([]))
    renderPage()
    expect(await screen.findByText('暂无同步任务')).toBeInTheDocument()
  })

  it('renders progress percent for running task', async () => {
    renderPage()
    await screen.findByText('sync-prod-daily')
    // 4/10 done -> 40%
    expect(screen.getAllByText('40%').length).toBeGreaterThan(0)
  })

  it('shows completed tasks as 100% even when the last persisted sample is partial', async () => {
    api.listTaskPage.mockImplementation(serveTasks([
      makeTask({ id: 'completed-partial', name: 'completed-partial', status: 'completed', shards_total: 10, shards_done: 4, total_files: 100, shard_files_done: 40 }),
    ]))
    renderPage()
    await screen.findAllByText('completed-partial')
    expect(screen.getByText('100%')).toBeInTheDocument()
    expect(screen.queryByText('40%')).not.toBeInTheDocument()
  })

  it('renders 创建者 column only for admin', async () => {
    useAuthStore.setState({
      user: { username: 'root', display_name: 'Root', is_admin: true },
      capabilities: {},
      loading: false,
    })
    renderPage()
    await screen.findByText('sync-prod-daily')
    expect(screen.getByRole('columnheader', { name: '创建者' })).toBeInTheDocument()
    expect(screen.getAllByText('Alice').length).toBeGreaterThan(0)
  })
})

describe('TasksPage extra filters', () => {
  it('filters by priority from the 优先级 popover', async () => {
    const user = userEvent.setup()
    api.listTaskPage.mockImplementation(serveTasks([
      makeTask({ id: 't1', name: 'sync-prod-daily' }),
      makeTask({ id: 't3', name: 'sync-model-wts', priority: 1 }),
    ]))
    renderPage()
    await screen.findByText('sync-prod-daily')
    await user.click(screen.getByRole('button', { name: /优先级/ }))
    await user.click(screen.getByRole('button', { name: /^高/ }))
    await user.click(screen.getByRole('button', { name: '完成' }))
    expect(screen.getByText('sync-model-wts')).toBeInTheDocument()
    expect(screen.queryByText('sync-prod-daily')).not.toBeInTheDocument()
    expect(screen.getAllByText('高').length).toBeGreaterThan(0)
  })

  it('no longer renders a sync-direction column', async () => {
    renderPage()
    await screen.findByText('sync-prod-daily')
    expect(screen.queryByText('方向')).not.toBeInTheDocument()
  })

  it('filters by creator from the 创建者 popover', async () => {
    const user = userEvent.setup()
    useAuthStore.setState({
      user: { username: 'root', display_name: 'Root', is_admin: true },
      capabilities: {},
      loading: false,
    })
    renderPage()
    await screen.findByText('sync-prod-daily')
    await user.click(screen.getByRole('button', { name: /创建者/ }))
    const bobOptions = screen.getAllByRole('button', { name: /^Bob/ })
    await user.click(bobOptions[bobOptions.length - 1])
    await user.click(screen.getByRole('button', { name: '完成' }))
    expect(screen.getByText('sync-model-wts')).toBeInTheDocument()
    expect(screen.queryByText('sync-prod-daily')).not.toBeInTheDocument()
    expect(screen.getByText('👤 Bob')).toBeInTheDocument()
  })
})

describe('TasksPage creator filter', () => {
  it('filters by creator when clicking owner and shows chip', async () => {
    const user = userEvent.setup()
    useAuthStore.setState({
      user: { username: 'root', display_name: 'Root', is_admin: true },
      capabilities: {},
      loading: false,
    })
    renderPage()
    await screen.findByText('sync-prod-daily')
    // t3 is owned by Bob (display Bob)
    await user.click(screen.getByRole('button', { name: 'Bob' }))
    expect(screen.getByText('sync-model-wts')).toBeInTheDocument()
    expect(screen.queryByText('sync-prod-daily')).not.toBeInTheDocument()
    expect(screen.getByText('👤 Bob')).toBeInTheDocument()
  })

  it('clears creator filter via chip removal', async () => {
    const user = userEvent.setup()
    useAuthStore.setState({
      user: { username: 'root', display_name: 'Root', is_admin: true },
      capabilities: {},
      loading: false,
    })
    renderPage()
    await screen.findByText('sync-prod-daily')
    await user.click(screen.getByRole('button', { name: 'Bob' }))
    await user.click(screen.getByRole('button', { name: '✕' }))
    expect(screen.getByText('sync-prod-daily')).toBeInTheDocument()
    expect(screen.queryByText('👤 Bob')).not.toBeInTheDocument()
  })

  it('clicking 我创建的 clears a specific creator filter', async () => {
    const user = userEvent.setup()
    useAuthStore.setState({
      user: { username: 'root', display_name: 'Root', is_admin: true },
      capabilities: {},
      loading: false,
    })
    renderPage()
    await screen.findByText('sync-prod-daily')
    await user.click(screen.getByRole('button', { name: 'Bob' }))
    await user.click(screen.getByRole('button', { name: /我创建的/ }))
    expect(screen.queryByText('👤 Bob')).not.toBeInTheDocument()
    expect(screen.getByText('👤 Root')).toBeInTheDocument()
  })
})

// Opening a task detail unmounts the list, so its filter state is gone when the
// user comes back. The filters are persisted per category, which is what makes
// 返回 restore them instead of showing an unfiltered list again.
describe('filter persistence across a detail visit', () => {
  it('restores the 我创建的 toggle after the page remounts', async () => {
    const user = userEvent.setup()
    const first = renderPage()
    await screen.findByText('sync-prod-daily')
    await user.click(screen.getByRole('button', { name: '我创建的' }))
    await waitFor(() => {
      expect(sessionStorage.getItem('dataflux.tasks.alice.sync.filters')).toContain('"mineOnly":true')
    })
    first.unmount()

    renderPage()
    await screen.findByText('sync-prod-daily')
    // The toggle comes back highlighted, which is what the user left behind.
    expect(screen.getByRole('button', { name: '我创建的' })).toHaveAttribute('aria-pressed', 'true')
  })

  it('restores the flag filter selection after the page remounts', async () => {
    const user = userEvent.setup()
    const first = renderPage()
    await screen.findByText('sync-prod-daily')
    await user.click(screen.getByRole('button', { name: '其他' }))
    await user.click(await screen.findByRole('button', { name: /试运行/ }))
    await user.click(screen.getByRole('button', { name: '完成' }))
    await waitFor(() => {
      expect(sessionStorage.getItem('dataflux.tasks.alice.sync.filters')).toContain('dry_run')
    })
    first.unmount()

    renderPage()
    await screen.findByText('sync-prod-daily')
    // The popover shows its active count, and the chip row names the filter, so
    // both are evidence the selection survived rather than being reset.
    expect(await screen.findByRole('button', { name: /其他\s*1/ })).toBeInTheDocument()
  })

  it('does not leak filters between task categories', async () => {
    const user = userEvent.setup()
    const first = renderPage()
    await screen.findByText('sync-prod-daily')
    await user.click(screen.getByRole('button', { name: '我创建的' }))
    first.unmount()

    // A different category starts clean rather than inheriting sync's filters.
    renderPage('insight')
    await waitFor(() => expect(sessionStorage.getItem('dataflux.tasks.alice.insight.filters')).not.toContain('"mineOnly":true'))
  })
})

// A published task may point at a remote the viewer is not allowed to USE, so
// the remotes endpoint never returns it. The task view carries its own
// endpoint description, which must survive that: the row has to name the
// remote instead of rendering a dash.
describe('published task endpoints', () => {
  it('shows the remote of a task whose remote is not in the viewer\'s remote list', async () => {
    api.listTaskPage.mockResolvedValue({
      items: [
        makeTask({
          id: 'restricted-src',
          name: 'restricted-task',
          owner: 'bob',
          is_public: true,
          source_fs: 'prod-s3:data/',
          destination_fs: 'prod-s3:backup/',
          source_remote: { name: 'prod-s3', type: 's3', region: 'aliyun' },
          destination_remote: { name: 'prod-s3', type: 's3', region: 'aliyun' },
        }),
      ],
      total: 1,
      page: 1,
      size: 10,
      facets: { all: 1, status: {}, priority: {}, owners: [], scope: {}, source_region: {}, dest_region: {}, flags: {} },
    })
    renderPage()
    const row = (await screen.findByText('restricted-task')).closest('tr') as HTMLElement
    // The remote name region is rendered from the task's own ref, not from the
    // (empty, filtered) remotes query.
    // Each endpoint cell names the remote's region and type from the task ref.
    expect(within(row).getAllByText('aliyun')).toHaveLength(2)
    expect(within(row).getAllByText('S3')).toHaveLength(2)
  })
})

it('draws a bar for a running manifest instead of repeating the status text', async () => {
  const attributed = makeTask({
    id: 'diff-run', name: 'export-running', task_type: 'insight', insight_kind: 'export',
    insight_stage: 'attributing', status: 'running', source_lines: 1000, progress_pct: 42,
  })
  // file_list 在跑完之前没有分母：只能画不确定态。
  const fromList = makeTask({
    id: 'diff-list', name: 'export-file-list', task_type: 'insight', insight_kind: 'export',
    insight_stage: 'attributing', status: 'running', list_type: 'file_list', source_lines: 0,
  })
  api.listInsightTasks.mockImplementation(serveInsight([attributed, fromList]))
  renderPage('insight')
  await screen.findByText('export-running')

  // 有分母：实心进度条 + 百分比。
  expect(screen.getByText('42%')).toBeInTheDocument()
  // 没分母：不确定态（脉冲条），且不再把状态文字重复到进度列里。
  const rows = screen.getAllByRole('row')
  const listRow = rows.find((row) => row.textContent?.includes('export-file-list'))
  expect(listRow).toBeTruthy()
  const progressIndex = screen.getByRole("columnheader", { name: "进度" }).closest("th")!.cellIndex
  const progressCell = listRow!.querySelectorAll("td")[progressIndex]
  expect(progressCell.querySelector('.animate-pulse')).toBeTruthy()
  expect(progressCell.textContent).not.toContain('生成属性中')
})
