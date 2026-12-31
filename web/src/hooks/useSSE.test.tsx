import { beforeEach, describe, expect, it, vi } from 'vitest'
import { act, waitFor } from '@testing-library/react'
import { useQuery } from '@tanstack/react-query'
import { makeQueryClient, renderWithProviders } from '@/test/test-utils'
import { useProgressStore } from '@/stores/progress'
import { registerWorkerQueryDefaults, useSSE, WORKER_FALLBACK_REFETCH_MS } from './useSSE'

const events = vi.hoisted(() => ({ createEventSource: vi.fn() }))
vi.mock('@/api/events', () => ({ createEventSource: events.createEventSource }))

function Subscriber() {
  useSSE()
  return null
}

describe('task visibility SSE invalidation', () => {
  let source: EventSource

  beforeEach(() => {
    source = { onmessage: null, onerror: null, close: vi.fn() } as unknown as EventSource
    events.createEventSource.mockReturnValue(source)
    useProgressStore.setState({ progress: {} })
  })

  function sendVisibility(payload: { id?: string; is_public: boolean }) {
    act(() => {
      source.onmessage?.call(source, new MessageEvent('message', {
        data: JSON.stringify({ type: 'task_visibility_changed', payload }),
      }))
    })
  }

  it('clears cached task details and shard logs when revocation hides the task id', async () => {
    const { queryClient } = renderWithProviders(<Subscriber />)
    const taskKeys = [
      ['task', 'public-task'], ['shards', 'public-task'], ['task-errors', 'public-task'],
      ['shard-errors', 'public-task', 'shard'], ['task-filter-paths', 'public-task'],
      ['insight-history', 'public-task'], ['task-copy', 'public-task'],
      ['task-copy-filter-paths', 'public-task'], ['shard-logs', 'shard'],
    ]
    taskKeys.forEach((key) => queryClient.setQueryData(key, { private: 'old-data' }))
    queryClient.setQueryData(['workers'], ['worker'])
    queryClient.setQueryData(['remotes', 'all'], ['remote'])
    queryClient.setQueryData(['regions'], ['region'])
    queryClient.setQueryData(['tasks', 'all'], ['public-task'])
    useProgressStore.getState().setProgress({
      task_id: 'public-task', speed: 1, transferred: 1, total: 2, pct: 50,
      files: 1, total_files: 2, errors: 0, shards_done: 0, shards_total: 1,
      shards_running: 1, shards_failed: 0,
    })

    sendVisibility({ is_public: false })

    await waitFor(() => {
      taskKeys.forEach((key) => expect(queryClient.getQueryData(key)).toBeUndefined())
    })
    expect(useProgressStore.getState().progress).toEqual({})
    expect(queryClient.getQueryData(['workers'])).toEqual(['worker'])
    expect(queryClient.getQueryState(['workers'])?.isInvalidated).toBe(false)
    expect(queryClient.getQueryState(['remotes', 'all'])?.isInvalidated).toBe(false)
    expect(queryClient.getQueryState(['regions'])?.isInvalidated).toBe(false)
    expect(queryClient.getQueryState(['tasks', 'all'])?.isInvalidated).toBe(true)
  })

  it('resets the announced task without discarding another task detail', async () => {
    const { queryClient } = renderWithProviders(<Subscriber />)
    queryClient.setQueryData(['task', 'published'], { is_public: false })
    queryClient.setQueryData(['task', 'other'], { id: 'other' })
    queryClient.setQueryData(['task-copy', 'other'], { name: 'draft source' })

    sendVisibility({ id: 'published', is_public: true })

    await waitFor(() => expect(queryClient.getQueryData(['task', 'published'])).toBeUndefined())
    expect(queryClient.getQueryData(['task', 'other'])).toEqual({ id: 'other' })
    expect(queryClient.getQueryState(['task', 'other'])?.isInvalidated).toBe(false)
    expect(queryClient.getQueryState(['task-copy', 'other'])?.isInvalidated).toBe(false)
  })

  it('refreshes task reads on connection without refreshing form selectors or copy drafts', () => {
    const { queryClient } = renderWithProviders(<Subscriber />)
    const taskKeys = [['tasks', 'all'], ['tasks', 'sync'], ['task', 'public-task'], ['shard-logs', 'shard']]
    const unrelatedKeys = [['workers'], ['remotes', 'all'], ['regions'], ['task-copy', 'draft']]
    taskKeys.concat(unrelatedKeys).forEach((key) => queryClient.setQueryData(key, { cached: true }))

    act(() => {
      source.onmessage?.call(source, new MessageEvent('message', {
        data: JSON.stringify({ type: 'connected' }),
      }))
    })

    taskKeys.forEach((key) => expect(queryClient.getQueryState(key)?.isInvalidated).toBe(true))
    unrelatedKeys.forEach((key) => expect(queryClient.getQueryState(key)?.isInvalidated).toBe(false))
  })

  it('invalidates only lists and reads for the updated task', () => {
    const { queryClient } = renderWithProviders(<Subscriber />)
    const updatedKeys = [['tasks', 'all'], ['tasks', 'sync'], ['task', 'updated'], ['shards', 'updated']]
    const unrelatedKeys = [['workers'], ['remotes', 'all'], ['regions'], ['task', 'other'], ['task-copy', 'updated']]
    updatedKeys.concat(unrelatedKeys).forEach((key) => queryClient.setQueryData(key, { cached: true }))

    act(() => {
      source.onmessage?.call(source, new MessageEvent('message', {
        data: JSON.stringify({ type: 'task_updated', payload: { id: 'updated' } }),
      }))
    })

    updatedKeys.forEach((key) => expect(queryClient.getQueryState(key)?.isInvalidated).toBe(true))
    unrelatedKeys.forEach((key) => expect(queryClient.getQueryState(key)?.isInvalidated).toBe(false))
  })

  it('updates continuing public progress without invalidating task details or lists', () => {
    const { queryClient } = renderWithProviders(<Subscriber />)
    const keys = [['tasks', 'all'], ['task', 'public-task'], ['shards', 'public-task']]
    keys.forEach((key) => queryClient.setQueryData(key, { cached: true }))
    const progress = {
      task_id: 'public-task', speed: 1024, transferred: 2048, total: 4096, pct: 50,
      files: 1, total_files: 2, errors: 0, shards_done: 1, shards_total: 2,
      shards_running: 1, shards_failed: 0,
    }
    useProgressStore.getState().setProgress({ ...progress, speed: 512 })

    act(() => {
      source.onmessage?.call(source, new MessageEvent('message', {
        data: JSON.stringify({ type: 'task_progress', payload: progress }),
      }))
    })

    expect(useProgressStore.getState().progress['public-task']).toEqual(progress)
    keys.forEach((key) => expect(queryClient.getQueryState(key)?.isInvalidated).toBe(false))
  })

  it.each([false, true])('catches up after an in-flight list request (cached=%s)', async (cached) => {
    const queryClient = makeQueryClient()
    const queryKey = ['tasks', 'sync', 'page']
    if (cached) queryClient.setQueryData(queryKey, ['cached'])
    let finishRequest!: (data: string[]) => void
    const pendingRequest = new Promise<string[]>((resolve) => { finishRequest = resolve })
    const queryFn = vi.fn().mockImplementationOnce(() => pendingRequest).mockResolvedValue(['current'])
    function TaskSubscriber() {
      useQuery({ queryKey, queryFn })
      useSSE()
      return null
    }
    renderWithProviders(<TaskSubscriber />, { queryClient })
    await waitFor(() => expect(queryFn).toHaveBeenCalledTimes(1))
    const progress = {
      task_id: 'task', speed: 0, transferred: 0, total: 0, pct: 0,
      files: 0, total_files: 0, errors: 0, shards_total: 1,
      shards_done: 0, shards_running: 1, shards_failed: 0,
    }
    for (const shardsRunning of [1, 0]) {
      act(() => source.onmessage?.call(source, new MessageEvent('message', {
        data: JSON.stringify({ type: 'task_progress', payload: { ...progress, shards_running: shardsRunning } }),
      })))
    }
    expect(queryFn).toHaveBeenCalledTimes(1)
    await act(async () => { finishRequest(['stale']); await pendingRequest })
    await waitFor(() => expect(queryClient.getQueryData(queryKey)).toEqual(['current']))
    expect(queryFn).toHaveBeenCalledTimes(2)
    act(() => source.onmessage?.call(source, new MessageEvent('message', {
      data: JSON.stringify({ type: 'task_progress', payload: { ...progress, shards_running: 0, speed: 1024 } }),
    })))
    await act(async () => { await new Promise((resolve) => setTimeout(resolve, 20)) })
    expect(queryFn).toHaveBeenCalledTimes(2)
  })

  it('refreshes facets once after a first fetch overlapping two SSE refresh windows', async () => {
    vi.useFakeTimers()
    try {
      const queryKey = ['task-facets', 'sync', 'alice']
      let finishRequest!: (counts: { running: number }) => void
      const firstRequest = new Promise<{ running: number }>((resolve) => { finishRequest = resolve })
      const queryFn = vi.fn().mockReturnValueOnce(firstRequest).mockResolvedValue({ running: 0 })
      function FacetSubscriber() {
        useQuery({ queryKey, queryFn })
        useSSE()
        return null
      }
      const { queryClient } = renderWithProviders(<FacetSubscriber />)
      for (const id of ['first', 'second']) {
        sendEvent('task_updated', { id, status: 'completed' })
        await act(() => vi.advanceTimersByTimeAsync(750))
        expect(queryFn).toHaveBeenCalledTimes(1)
      }
      await act(async () => { finishRequest({ running: 2 }); await firstRequest })
      expect(queryClient.getQueryData(queryKey)).toEqual({ running: 0 })
      expect(queryFn).toHaveBeenCalledTimes(2)
    } finally {
      vi.useRealTimers()
    }
  })

  describe.each(['page', 'summary'])('in-flight task %s queries', (queryKind) => {
    describe.each([false, true])('cached=%s', (cached) => {
      it.each([
        { type: 'connected', payload: null },
        { type: 'task_updated', payload: { id: 'task' } },
        { type: 'task_visibility_changed', payload: { id: 'task', is_public: true } },
        { type: 'task_visibility_changed', payload: { is_public: false } },
        { type: 'task_deleted', payload: { id: 'task' } },
        { type: 'task_deleted', payload: null },
      ])('coalesces $type events and catches up after the current request', async (event) => {
        const queryClient = makeQueryClient()
        const queryKey = ['tasks', 'sync', queryKind, 'alice']
        if (cached) queryClient.setQueryData(queryKey, { total: 2 })
        let finishRequest!: (data: { total: number }) => void
        const pendingRequest = new Promise<{ total: number }>((resolve) => { finishRequest = resolve })
        const queryFn = vi.fn().mockImplementationOnce(() => pendingRequest).mockResolvedValue({ total: 0 })
        function TaskSubscriber() {
          useQuery({ queryKey, queryFn })
          useSSE()
          return null
        }
        renderWithProviders(<TaskSubscriber />, { queryClient })
        await waitFor(() => expect(queryFn).toHaveBeenCalledTimes(1))
        for (let index = 0; index < 2; index++) {
          act(() => source.onmessage?.call(source, new MessageEvent('message', {
            data: JSON.stringify(event),
          })))
        }
        expect(queryFn).toHaveBeenCalledTimes(1)
        await act(async () => { finishRequest({ total: 1 }); await pendingRequest })
        await waitFor(() => expect(queryClient.getQueryData(queryKey)).toEqual({ total: 0 }))
        expect(queryFn).toHaveBeenCalledTimes(2)
      })
    })
  })

  function sendEvent(type: string, payload: unknown) {
    act(() => {
      source.onmessage?.call(source, new MessageEvent('message', { data: JSON.stringify({ type, payload }) }))
    })
  }
  const baseWorker = {
    rc_addr: 'rc', status: 'online', last_seen: '', scheduling_disabled: false, max_shards: 4,
    resource_summary: { sample_state: 'fresh' }, warnings: [],
  }

  it('writes revisioned worker events into caches without refetching', () => {
    const { queryClient } = renderWithProviders(<Subscriber />)
    queryClient.setQueryData(['workers'], [
      { ...baseWorker, id: 'w1', active_shards: 0, revision: 3 },
      { ...baseWorker, id: 'w3', active_shards: 0, revision: 1 },
    ])
    queryClient.setQueryData(['worker', 'w1'], { ...baseWorker, id: 'w1', active_shards: 0, revision: 3 })
    const spy = vi.spyOn(queryClient, 'invalidateQueries')

    sendEvent('worker_updated', { ...baseWorker, id: 'w1', active_shards: 2, revision: 5 })
    sendEvent('worker_updated', { ...baseWorker, id: 'w1', active_shards: 1, revision: 4 })
    sendEvent('worker_updated', { ...baseWorker, id: 'w2', active_shards: 0, revision: 1 })

    const list = queryClient.getQueryData<{ id: string; active_shards: number }[]>(['workers'])
    expect(list?.map((w) => w.id)).toEqual(['w1', 'w2', 'w3'])
    expect(list?.[0].active_shards).toBe(2)
    expect(queryClient.getQueryData<{ active_shards: number }>(['worker', 'w1'])?.active_shards).toBe(2)
    expect(queryClient.getQueryData(['worker', 'w2'])).toBeUndefined()
    expect(spy).not.toHaveBeenCalled()
    expect(queryClient.getQueryState(['workers'])?.isInvalidated).toBe(false)
  })

  it('leaves an empty worker list cache untouched', () => {
    const { queryClient } = renderWithProviders(<Subscriber />)
    sendEvent('worker_updated', { ...baseWorker, id: 'w1', active_shards: 1, revision: 1 })
    expect(queryClient.getQueryData(['workers'])).toBeUndefined()
  })

  it('falls back to invalidation for worker events without a revision', () => {
    const { queryClient } = renderWithProviders(<Subscriber />)
    const cached = [{ ...baseWorker, id: 'w1', active_shards: 0, revision: 2 }]
    queryClient.setQueryData(['workers'], cached)
    queryClient.setQueryData(['worker-resources', 'w1'], {})
    sendEvent('worker_updated', { id: 'w1', active_shards: 9 })
    expect(queryClient.getQueryData(['workers'])).toBe(cached)
    expect(queryClient.getQueryState(['workers'])?.isInvalidated).toBe(true)
    expect(queryClient.getQueryState(['worker-resources', 'w1'])?.isInvalidated).toBe(true)
  })

  it('removes deleted workers from caches', () => {
    const { queryClient } = renderWithProviders(<Subscriber />)
    queryClient.setQueryData(['workers'], [{ ...baseWorker, id: 'w1', revision: 1 }, { ...baseWorker, id: 'w2', revision: 1 }])
    queryClient.setQueryData(['worker', 'w1'], { id: 'w1' })
    queryClient.setQueryData(['worker-resources', 'w1'], {})
    sendEvent('worker_deleted', { id: 'w1' })
    expect(queryClient.getQueryData<{ id: string }[]>(['workers'])?.map((w) => w.id)).toEqual(['w2'])
    expect(queryClient.getQueryData(['worker', 'w1'])).toBeUndefined()
    expect(queryClient.getQueryData(['worker-resources', 'w1'])).toBeUndefined()
  })

  function renderWorkerList(initial: unknown[]) {
    const queryClient = makeQueryClient()
    registerWorkerQueryDefaults(queryClient)
    queryClient.setQueryData(['workers'], initial)
    const responses: ((data: unknown[]) => void)[] = []
    const queryFn = vi.fn(() => new Promise<unknown[]>((resolve) => { responses.push(resolve) }))
    function WorkerSubscriber() {
      useQuery({ queryKey: ['workers'], queryFn })
      useSSE()
      return null
    }
    renderWithProviders(<WorkerSubscriber />, { queryClient })
    const list = () => queryClient.getQueryData<{ id: string; revision: number; active_shards: number }[]>(['workers'])
    const resolve = async (index: number, data: unknown[]) => {
      await act(async () => { responses[index](data) })
    }
    return { queryClient, queryFn, list, resolve }
  }

  it('keeps worker events newer than a list fetch that resolves after them', async () => {
    const { queryClient, queryFn, list, resolve } = renderWorkerList([
      { ...baseWorker, id: 'w1', active_shards: 0, revision: 3 },
      { ...baseWorker, id: 'w2', active_shards: 0, revision: 1 },
    ])
    await waitFor(() => expect(queryFn).toHaveBeenCalledTimes(1))

    sendEvent('worker_updated', { ...baseWorker, id: 'w1', active_shards: 2, revision: 5 })
    sendEvent('worker_deleted', { id: 'w2', revision: 2 })
    sendEvent('worker_updated', { ...baseWorker, id: 'w3', active_shards: 0, revision: 1 })
    await resolve(0, [
      { ...baseWorker, id: 'w1', active_shards: 0, revision: 3 },
      { ...baseWorker, id: 'w2', active_shards: 0, revision: 1 },
    ])

    await waitFor(() => expect(queryClient.getQueryState(['workers'])?.fetchStatus).toBe('idle'))
    expect(list()?.map((w) => [w.id, w.revision, w.active_shards])).toEqual([['w1', 5, 2], ['w3', 1, 0]])

    // A later fetch that includes the inserted worker confirms it; once
    // confirmed, a fetch that omits it is authoritative.
    void queryClient.refetchQueries({ queryKey: ['workers'] })
    await waitFor(() => expect(queryFn).toHaveBeenCalledTimes(2))
    await resolve(1, [{ ...baseWorker, id: 'w1', active_shards: 2, revision: 5 }, { ...baseWorker, id: 'w3', active_shards: 0, revision: 1 }])
    void queryClient.refetchQueries({ queryKey: ['workers'] })
    await waitFor(() => expect(queryFn).toHaveBeenCalledTimes(3))
    await resolve(2, [{ ...baseWorker, id: 'w1', active_shards: 2, revision: 5 }])
    await waitFor(() => expect(list()?.map((w) => w.id)).toEqual(['w1']))
  })

  it('drops worker updates at or below the deletion revision and accepts re-registration', () => {
    const queryClient = makeQueryClient()
    registerWorkerQueryDefaults(queryClient)
    renderWithProviders(<Subscriber />, { queryClient })
    queryClient.setQueryData(['workers'], [{ ...baseWorker, id: 'w1', active_shards: 0, revision: 3 }])

    sendEvent('worker_deleted', { id: 'w1', revision: 1 })
    sendEvent('worker_updated', { ...baseWorker, id: 'w1', active_shards: 1, revision: 3 })
    expect(queryClient.getQueryData(['workers'])).toEqual([])
    queryClient.setQueryData(['workers'], [{ ...baseWorker, id: 'w1', active_shards: 1, revision: 3 }])
    expect(queryClient.getQueryData(['workers'])).toEqual([])

    sendEvent('worker_updated', { ...baseWorker, id: 'w1', active_shards: 0, revision: 5 })
    expect(queryClient.getQueryData<{ revision: number }[]>(['workers'])?.map((w) => w.revision)).toEqual([5])
  })

  it('keeps unchanged worker objects across refetches and ignores stale detail fetches', () => {
    const queryClient = makeQueryClient()
    registerWorkerQueryDefaults(queryClient)
    const w1 = { ...baseWorker, id: 'w1', active_shards: 0, revision: 3 }
    queryClient.setQueryData(['workers'], [w1, { ...baseWorker, id: 'w2', active_shards: 0, revision: 1 }])
    queryClient.setQueryData(['workers'], [{ ...w1 }, { ...baseWorker, id: 'w2', active_shards: 1, revision: 2 }])
    const list = queryClient.getQueryData<unknown[]>(['workers'])
    expect(list?.[0]).toBe(w1)

    queryClient.setQueryData(['worker', 'w1'], { ...w1, revision: 6 })
    queryClient.setQueryData(['worker', 'w1'], { ...w1, revision: 4 })
    expect(queryClient.getQueryData<{ revision: number }>(['worker', 'w1'])?.revision).toBe(6)
  })

  it('registers a fallback refetch interval for the worker list', () => {
    const queryClient = makeQueryClient()
    registerWorkerQueryDefaults(queryClient)
    expect(queryClient.getQueryDefaults(['workers']).refetchInterval).toBe(WORKER_FALLBACK_REFETCH_MS)
  })

  it('applies same-revision worker events so derived resource fields refresh', () => {
    const { queryClient } = renderWithProviders(<Subscriber />)
    queryClient.setQueryData(['workers'], [{ ...baseWorker, id: 'w1', revision: 4, resource_summary: { sample_state: 'fresh' } }])
    sendEvent('worker_updated', { ...baseWorker, id: 'w1', revision: 4, resource_summary: { sample_state: 'stale' } })
    const list = queryClient.getQueryData<{ resource_summary: { sample_state: string } }[]>(['workers'])
    expect(list?.[0].resource_summary.sample_state).toBe('stale')
  })

  it('removes deleted task reads and invalidates task lists', async () => {
    const { queryClient } = renderWithProviders(<Subscriber />)
    queryClient.setQueryData(['tasks', 'all'], [{ id: 'deleted' }])
    queryClient.setQueryData(['task', 'deleted'], { id: 'deleted' })
    useProgressStore.getState().setProgress({
      task_id: 'deleted', speed: 1, transferred: 1, total: 2, pct: 50,
      files: 1, total_files: 2, errors: 0, shards_done: 0, shards_total: 1,
      shards_running: 1, shards_failed: 0,
    })

    act(() => {
      source.onmessage?.call(source, new MessageEvent('message', {
        data: JSON.stringify({ type: 'task_deleted', payload: { id: 'deleted' } }),
      }))
    })

    await waitFor(() => expect(queryClient.getQueryData(['task', 'deleted'])).toBeUndefined())
    expect(queryClient.getQueryState(['tasks', 'all'])?.isInvalidated).toBe(true)
    expect(useProgressStore.getState().progress).toEqual({})
  })
})
