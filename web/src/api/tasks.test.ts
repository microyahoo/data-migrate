import { beforeEach, describe, expect, it, vi } from 'vitest'
import { getJSON } from './client'
import {
  getTaskFacets,
  getTaskStats,
  isManifestTaskID,
  listTaskPage,
  listTasks,
  taskDetailQuery,
  type ListTasksParams,
} from './tasks'
import { listInsightTasks } from './manifests'

vi.mock('./client', async (importOriginal) => ({
  ...await importOriginal<typeof import('./client')>(),
  getJSON: vi.fn(),
}))

beforeEach(() => vi.mocked(getJSON).mockReset())

describe('target branch list API contract', () => {
  const params: ListTasksParams = {
    taskType: 'sync', page: 2, size: 20, status: ['waiting', 'failed'],
    priority: ['1', '2'], owner: ['alice'], scope: ['manifest'],
    sourceRegion: ['east'], destRegion: ['west'], timeField: 'created',
    timeFrom: '2026-10-10', timeTo: '2026-10-15', q: 'daily sync', mine: true,
  }
  const query = 'page=2&size=20&status=waiting&status=failed&priority=1&priority=2&owner=alice&scope=manifest&source_region=east&dest_region=west&time_field=created&time_from=2026-10-10&time_to=2026-10-15&q=daily+sync&mine=1'

  it('uses /api/tasks with the original repeated filters and response envelope', async () => {
    const response = { items: [], total: 0, page: 2, size: 20, facets: {} }
    vi.mocked(getJSON).mockResolvedValue(response)
    expect(await listTasks(params)).toBe(response)
    expect(getJSON).toHaveBeenCalledWith(`/api/tasks?task_type=sync&${query}`)
  })

  it('requests page rows and global facets separately', async () => {
    await listTaskPage(params)
    await getTaskFacets('sync')
    expect(getJSON).toHaveBeenNthCalledWith(1, `/api/tasks/list/page?task_type=sync&${query}`)
    expect(getJSON).toHaveBeenNthCalledWith(2, '/api/tasks/list/facets?task_type=sync')
  })

  it('keeps insight pagination and filters on /api/insight/tasks', async () => {
    await listInsightTasks({ ...params, taskType: 'insight' })
    expect(getJSON).toHaveBeenCalledWith(`/api/insight/tasks?${query}`)
  })

  it('opts into filtered status counts on both page endpoints', async () => {
    await listTaskPage({ ...params, includeStatusCounts: true })
    await listInsightTasks({ ...params, includeStatusCounts: true })
    expect(getJSON).toHaveBeenNthCalledWith(1, `/api/tasks/list/page?task_type=sync&${query}&include_status_counts=true`)
    expect(getJSON).toHaveBeenNthCalledWith(2, `/api/insight/tasks?${query}&include_status_counts=true`)
  })

  it('uses the lightweight /api/tasks/stats endpoint', async () => {
    const response = { total: 3, active: 1, by_type: { sync: 3 } }
    vi.mocked(getJSON).mockResolvedValue(response)
    expect(await getTaskStats()).toBe(response)
    expect(getJSON).toHaveBeenCalledWith('/api/tasks/stats')
  })

  it('preserves default list URLs', async () => {
    await listTasks()
    await listInsightTasks()
    expect(getJSON).toHaveBeenNthCalledWith(1, '/api/tasks')
    expect(getJSON).toHaveBeenNthCalledWith(2, '/api/insight/tasks')
  })
})

describe('task detail endpoint routing', () => {
  // Manifest tasks live in their own table: asking /api/tasks/{id} about one is a
  // guaranteed 404, which is what the page used to do on every load before
  // falling back. The id prefix is the same discriminator the server uses.
  it('routes a manifest id to the insight endpoint in one request', async () => {
    vi.mocked(getJSON).mockResolvedValue({ id: 'diff_1' } as never)
    await taskDetailQuery('diff_1').queryFn()
    expect(getJSON).toHaveBeenCalledTimes(1)
    expect(getJSON).toHaveBeenCalledWith('/api/insight/tasks/diff_1')
  })

  it('routes a sync id to the task endpoint', async () => {
    vi.mocked(getJSON).mockResolvedValue({ id: 'task_1' } as never)
    await taskDetailQuery('task_1').queryFn()
    expect(getJSON).toHaveBeenCalledTimes(1)
    expect(getJSON).toHaveBeenCalledWith('/api/tasks/task_1')
  })

  it('forwards a share token for sync tasks', async () => {
    vi.mocked(getJSON).mockResolvedValue({ id: 'task_1' } as never)
    await taskDetailQuery('task_1', 'tok').queryFn()
    expect(String(vi.mocked(getJSON).mock.calls[0][0])).toContain('share=tok')
  })

  it('does not mistake a longer word for the manifest prefix', () => {
    expect(isManifestTaskID('diff_1')).toBe(true)
    expect(isManifestTaskID('task_1')).toBe(false)
    expect(isManifestTaskID('difficult_1')).toBe(false)
  })
})
