import { useEffect, useRef } from 'react'
import { replaceEqualDeep, useQueryClient, type QueryClient } from '@tanstack/react-query'
import { createEventSource, type SSEEvent, type TaskProgress } from '@/api/events'
import type { Worker } from '@/api/types'
import { useProgressStore } from '@/stores/progress'

// Missed SSE events (dropped by a slow subscriber, a write path that does not
// publish, or a reconnect gap) would otherwise leave cached workers wrong.
// Reconnect deliberately does not refetch workers so form selectors stay put.
// Must be registered right after the QueryClient is created, before any
// component subscribes to ['workers'].
export const WORKER_FALLBACK_REFETCH_MS = 60_000

// How long a delete/insert seen over SSE outranks list fetches that may have
// been read before it. Longer than any realistic in-flight list request.
export const WORKER_EVENT_GUARD_MS = 30_000

type WorkerCacheState = {
  // Deleted ids: drop fetched rows at or below this revision.
  tombstones: Map<string, { revision: number; expiresAt: number }>
  // Ids inserted by events: keep them when a fetch read before the insert omits them.
  births: Map<string, { revision: number; expiresAt: number }>
  // True while useSSE writes event data, so its own write does not confirm births.
  applyingEvent: boolean
}

const workerCacheStates = new WeakMap<QueryClient, WorkerCacheState>()

function workerCacheState(queryClient: QueryClient): WorkerCacheState {
  let state = workerCacheStates.get(queryClient)
  if (!state) {
    state = { tombstones: new Map(), births: new Map(), applyingEvent: false }
    workerCacheStates.set(queryClient, state)
  }
  return state
}

function pruneExpired(state: WorkerCacheState, now: number) {
  for (const entries of [state.tombstones, state.births]) {
    for (const [id, entry] of entries) {
      if (entry.expiresAt <= now) entries.delete(id)
    }
  }
}

const hasRevision = (worker: unknown): worker is Worker & { revision: number } =>
  !!worker && typeof (worker as Worker).revision === 'number'

const isWorkerList = (data: unknown): data is Worker[] =>
  Array.isArray(data) && data.every((item) => !!item && typeof (item as Worker).id === 'string')

// Revisions are per-row and monotonic, so a list fetched before an SSE event
// must not roll that event back.
function mergeWorkerList(state: WorkerCacheState, oldData: unknown, newData: unknown): unknown {
  if (!isWorkerList(newData)) return replaceEqualDeep(oldData, newData)
  pruneExpired(state, Date.now())
  const cached = new Map(isWorkerList(oldData) ? oldData.map((worker) => [worker.id, worker]) : [])
  const merged: Worker[] = []
  const seen = new Set<string>()
  for (const fetched of newData) {
    const tombstone = state.tombstones.get(fetched.id)
    if (tombstone && (!hasRevision(fetched) || fetched.revision <= tombstone.revision)) continue
    seen.add(fetched.id)
    const birth = state.births.get(fetched.id)
    if (birth && !state.applyingEvent && hasRevision(fetched) && fetched.revision >= birth.revision) {
      state.births.delete(fetched.id)
    }
    const previous = cached.get(fetched.id)
    merged.push(hasRevision(previous) && hasRevision(fetched) && previous.revision > fetched.revision ? previous : fetched)
  }
  let appended = false
  for (const id of state.births.keys()) {
    const previous = cached.get(id)
    if (!seen.has(id) && previous) {
      merged.push(previous)
      appended = true
    }
  }
  if (appended) merged.sort((a, b) => a.id.localeCompare(b.id))
  return replaceEqualDeep(oldData, merged)
}

function mergeWorkerDetail(oldData: unknown, newData: unknown): unknown {
  if (hasRevision(oldData) && hasRevision(newData) && oldData.id === newData.id && oldData.revision > newData.revision) {
    return oldData
  }
  return replaceEqualDeep(oldData, newData)
}

export function registerWorkerQueryDefaults(queryClient: QueryClient) {
  const state = workerCacheState(queryClient)
  queryClient.setQueryDefaults(['workers'], {
    refetchInterval: WORKER_FALLBACK_REFETCH_MS,
    structuralSharing: (oldData: unknown, newData: unknown) => mergeWorkerList(state, oldData, newData),
  })
  queryClient.setQueryDefaults(['worker'], { structuralSharing: mergeWorkerDetail })
}

// Subscribe to the server's SSE stream. The server writes `data:` frames whose
// JSON body carries the event type, so we use the single `onmessage` channel
// and dispatch on `evt.type` (mirroring the legacy frontend). `task_updated` /
// `worker_updated` refetch server state; `task_progress` updates the live
// progress store consumed by task list and detail pages. EventSource
// automatically reconnects; a 401 redirect is handled by the API client on the
// next authenticated fetch.
export function useSSE() {
  const queryClient = useQueryClient()
  const setProgress = useProgressStore((state) => state.setProgress)
  const clearProgress = useProgressStore((state) => state.clearProgress)
  const ref = useRef<EventSource | null>(null)

  useEffect(() => {
    const source = createEventSource()
    ref.current = source
    const taskReadKeys = ['tasks', 'task', 'shards', 'task-errors', 'shard-errors', 'task-filter-paths', 'insight-history', 'shard-logs']
    const pendingListRefreshes = new Set<string>()
    const terminalTasks = new Set<string>()
    // Coalesce facet refreshes across bursts of list updates. Idle pages need
    // no polling, and changing pages or search terms only fetches rows.
    let facetRefreshTimer: ReturnType<typeof setTimeout> | undefined
    const refreshQueries = (key: 'tasks' | 'task-facets') => {
      const queryKey = [key]
      const queries = queryClient.getQueryCache().findAll({ queryKey })
      const inFlight = new Set(queries.filter((query) => query.state.fetchStatus === 'fetching').map((query) => query.queryHash))
      void queryClient.invalidateQueries({ queryKey, predicate: (query) => !inFlight.has(query.queryHash) }, { cancelRefetch: false })
      for (const query of queries) {
        if (!inFlight.has(query.queryHash) || pendingListRefreshes.has(query.queryHash)) continue
        pendingListRefreshes.add(query.queryHash)
        void queryClient.refetchQueries({ queryKey: query.queryKey, exact: true, type: 'active' }, { cancelRefetch: false }).then(() => {
          pendingListRefreshes.delete(query.queryHash)
          if (ref.current === source) {
            return queryClient.invalidateQueries({ queryKey: query.queryKey, exact: true }, { cancelRefetch: false })
          }
        })
      }
    }

    const refreshTaskLists = () => {
      if (facetRefreshTimer === undefined) {
        facetRefreshTimer = setTimeout(() => {
          facetRefreshTimer = undefined
          refreshQueries('task-facets')
        }, 750)
      }
      refreshQueries('tasks')
    }

    const workerState = workerCacheState(queryClient)
    const writeWorkerEvent = (write: () => void) => {
      workerState.applyingEvent = true
      try {
        write()
      } finally {
        workerState.applyingEvent = false
      }
    }

    const applyWorker = (worker: Worker & { revision: number }) => {
      const now = Date.now()
      pruneExpired(workerState, now)
      const tombstone = workerState.tombstones.get(worker.id)
      // A coalesced update read before the delete must not resurrect the row.
      if (tombstone && worker.revision <= tombstone.revision) return
      workerState.tombstones.delete(worker.id)
      // Equal revisions are the same row with fresher derived fields
      // (resource_summary, warnings), so the later event wins.
      const isNewer = (cached?: Worker) => !cached || worker.revision >= (cached.revision ?? 0)
      writeWorkerEvent(() => {
        queryClient.setQueryData<Worker[]>(['workers'], (old) => {
          if (!old) return old
          const index = old.findIndex((item) => item.id === worker.id)
          if (index < 0) {
            workerState.births.set(worker.id, { revision: worker.revision, expiresAt: now + WORKER_EVENT_GUARD_MS })
            return [...old, worker].sort((a, b) => a.id.localeCompare(b.id))
          }
          if (!isNewer(old[index])) return old
          const next = old.slice()
          next[index] = worker
          return next
        })
        queryClient.setQueryData<Worker>(['worker', worker.id], (old) => (old && isNewer(old) ? worker : old))
      })
    }

    const removeWorker = (id: string, payloadRevision?: number) => {
      const now = Date.now()
      pruneExpired(workerState, now)
      const listed = queryClient.getQueryData<Worker[]>(['workers'])?.find((item) => item.id === id)
      const detail = queryClient.getQueryData<Worker>(['worker', id])
      const revisions = [payloadRevision, listed?.revision, detail?.revision].filter((value): value is number => typeof value === 'number')
      workerState.births.delete(id)
      // Without any revision (older servers) fetched rows cannot be ranked
      // against the delete, so the next fetch is trusted as-is.
      if (revisions.length > 0) {
        const previous = workerState.tombstones.get(id)?.revision ?? 0
        workerState.tombstones.set(id, { revision: Math.max(previous, ...revisions), expiresAt: now + WORKER_EVENT_GUARD_MS })
      }
      writeWorkerEvent(() => {
        queryClient.setQueryData<Worker[]>(['workers'], (old) => old?.filter((item) => item.id !== id))
      })
      queryClient.removeQueries({ queryKey: ['worker', id] })
      queryClient.removeQueries({ queryKey: ['worker-resources', id] })
    }

    source.onmessage = (event) => {
      let parsed: SSEEvent
      try {
        parsed = JSON.parse(event.data)
      } catch {
        return
      }
      switch (parsed.type) {
        case 'connected':
          refreshTaskLists()
          void queryClient.invalidateQueries({ predicate: (query) => query.queryKey[0] !== 'tasks' && taskReadKeys.includes(String(query.queryKey[0])) })
          break
        case 'task_visibility_changed': {
          void queryClient.resetQueries({ queryKey: ['task-facets'] })
          const payload = parsed.payload as { id?: string; is_public?: boolean } | null
          const taskId = payload && typeof payload.id === 'string' ? payload.id : undefined
          if (taskId) {
            clearProgress(taskId)
          } else {
            Object.keys(useProgressStore.getState().progress).forEach(clearProgress)
          }
          const keys = ['task', 'shards', 'task-errors', 'shard-errors', 'task-filter-paths', 'insight-history', 'task-copy', 'task-copy-filter-paths']
          const filters = { predicate: (query: { queryKey: readonly unknown[] }) => query.queryKey[0] === 'shard-logs' || (keys.includes(String(query.queryKey[0])) && (!taskId || query.queryKey[1] === taskId)) }
          void queryClient.cancelQueries(filters).then(() => queryClient.resetQueries(filters))
          refreshTaskLists()
          break
        }
        case 'task_progress':
          if (parsed.payload && typeof (parsed.payload as TaskProgress).task_id === 'string') {
            const progress = parsed.payload as TaskProgress
            const previous = useProgressStore.getState().progress[progress.task_id]
            const hasActivity = (sample?: TaskProgress) => !!sample && (sample.shards_running > 0 || sample.shards_done > 0 || sample.shards_failed > 0)
            setProgress(progress)
            if (hasActivity(previous) !== hasActivity(progress)) {
              refreshTaskLists()
            }
          }
          break
        case 'task_updated': {
          // A retry republishes task_updated after reconciling the task's
          // counters. Drop the task's stale live progress so the UI falls
          // back to the reconciled persisted counters (zeroed done, kept
          // denominator) instead of the previous attempt's live values until
          // the next task_progress broadcast re-seeds the store.
          const t = parsed.payload as { id?: string; status?: string } | null
          if (t && typeof t.id === 'string') {
            clearProgress(t.id)
          }
          const isTerminal = t?.status === 'completed' || t?.status === 'failed' || t?.status === 'canceled'
          const alreadyTerminal = !!t?.id && isTerminal && terminalTasks.has(t.id)
          if (t?.id) {
            if (isTerminal) terminalTasks.add(t.id)
            else terminalTasks.delete(t.id)
          }
          if (!alreadyTerminal) refreshTaskLists()
          void queryClient.invalidateQueries({
            predicate: (query) => query.queryKey[0] !== 'tasks' && taskReadKeys.includes(String(query.queryKey[0])) && query.queryKey[1] === t?.id,
          })
          break
        }
        case 'task_deleted': {
          const task = parsed.payload as { id?: string } | null
          if (task && typeof task.id === 'string') {
            clearProgress(task.id)
            const filters = { predicate: (query: { queryKey: readonly unknown[] }) => taskReadKeys.includes(String(query.queryKey[0])) && query.queryKey[1] === task.id }
            void queryClient.cancelQueries(filters).then(() => queryClient.resetQueries(filters))
          }
          refreshTaskLists()
          break
        }
        case 'worker_updated': {
          const worker = parsed.payload as Worker | null
          if (!worker || typeof worker.id !== 'string') break
          // Servers older than the revisioned list view publish bare model
          // snapshots; writing those would drop resource_summary/warnings.
          if (!hasRevision(worker)) {
            void queryClient.invalidateQueries({ queryKey: ['workers'] })
            void queryClient.invalidateQueries({ queryKey: ['worker', worker.id] })
            void queryClient.invalidateQueries({ queryKey: ['worker-resources', worker.id] })
            break
          }
          applyWorker(worker)
          break
        }
        case 'worker_deleted': {
          const worker = parsed.payload as { id?: string; revision?: number } | null
          if (!worker || typeof worker.id !== 'string') break
          removeWorker(worker.id, typeof worker.revision === 'number' ? worker.revision : undefined)
          break
        }
      }
    }
    source.onerror = () => {
      // EventSource reconnects on its own; nothing to do here.
    }

    return () => {
      clearTimeout(facetRefreshTimer)
      source.close()
      ref.current = null
    }
  }, [queryClient, setProgress, clearProgress])
}
