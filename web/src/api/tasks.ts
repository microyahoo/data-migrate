import { getJSON, postJSON, putJSON, patchJSON, del } from './client'
import { getInsightTask } from './manifests'
import type { FilterPathsResponse, InsightHistoryResponse, ShardListResponse, ShardLogsResponse, Task, TaskErrorHistoryResponse, TaskListFacets, TaskListResponse, TaskPage, TaskRunsResponse } from './types'

export interface ListTasksParams {
  includeStatusCounts?: boolean
  taskType?: string
  page?: number
  size?: number
  status?: string[]
  priority?: string[]
  owner?: string[]
  scope?: string[]
  flag?: string[]
  sourceRegion?: string[]
  destRegion?: string[]
  timeField?: string
  timeFrom?: string
  timeTo?: string
  q?: string
  mine?: boolean
}

// taskListQuery builds the shared query string used by both the generic task
// list (/api/tasks) and the insight list (/api/insight/tasks). task_type is
// omitted for insight since that endpoint is already type-scoped.
export function taskListQuery(params: ListTasksParams, includeTaskType = true): string {
  const query = new URLSearchParams()
  if (includeTaskType && params.taskType) query.set('task_type', params.taskType)
  if (params.page) query.set('page', String(params.page))
  if (params.size) query.set('size', String(params.size))
  params.status?.forEach((v) => query.append('status', v))
  params.priority?.forEach((v) => query.append('priority', v))
  params.owner?.forEach((v) => query.append('owner', v))
  params.scope?.forEach((v) => query.append('scope', v))
  params.flag?.forEach((v) => query.append('flag', v))
  params.sourceRegion?.forEach((v) => query.append('source_region', v))
  params.destRegion?.forEach((v) => query.append('dest_region', v))
  if (params.timeField) query.set('time_field', params.timeField)
  if (params.timeFrom) query.set('time_from', params.timeFrom)
  if (params.timeTo) query.set('time_to', params.timeTo)
  if (params.q) query.set('q', params.q)
  if (params.mine) query.set('mine', '1')
  if (params.includeStatusCounts) query.set('include_status_counts', 'true')
  return query.toString()
}

export function listTasks(params: ListTasksParams = {}) {
  const qs = taskListQuery(params)
  return getJSON<TaskListResponse>(`/api/tasks${qs ? `?${qs}` : ''}`)
}

export function listTaskPage(params: ListTasksParams = {}) {
  const qs = taskListQuery(params)
  return getJSON<TaskPage<Task>>(`/api/tasks/list/page${qs ? `?${qs}` : ''}`)
}

export function getTaskFacets(taskType: string, filters?: ListTasksParams) {
  if (taskType === 'insight' && filters) {
    return getJSON<TaskListFacets>(`/api/insight/tasks?facets_only=true&${taskListQuery(filters, false)}`)
  }
  const path = `/api/tasks/list/facets?${taskListQuery({ ...filters, taskType })}`
  return getJSON<TaskListFacets>(path)
}

export interface TaskStats {
  total: number
  active: number
  by_type: Record<string, number>
}

// getTaskStats returns lightweight aggregate counts (total/active/by-type) so
// nav badges and the top-bar summary don't download the full task set.
export function getTaskStats() {
  return getJSON<TaskStats>('/api/tasks/stats')
}

export function getTask(id: string, shareToken?: string) {
  const query = shareToken ? `?share=${encodeURIComponent(shareToken)}` : ''
  return getJSON<Task>(`/api/tasks/${id}${query}`)
}

// Insight (diff-manifest) tasks live in their own table and their own endpoint.
// The id prefix is the discriminator the server itself uses: every manifest id is
// `diff_<nanos>` (newID("diff")), every sync/landing/warmup id is `task_<nanos>`.
export const isManifestTaskID = (id: string) => id.startsWith('diff_')

// Shared query definition so every consumer of a task's detail (the detail
// page and the top-bar breadcrumb) hits the same React Query cache entry and
// the task is fetched once.
//
// It used to try /api/tasks/{id} first and fall back on any error. That produced
// a 404 in the network panel on every manifest page load -- and worse, the bare
// `catch` also retried 5xx and auth failures against the other endpoint, turning
// a real error into a confusing second request. Pick by id prefix instead: one
// request, and failures surface as themselves.
export function taskDetailQuery(id: string, shareToken?: string) {
  return {
    queryKey: ['task', id, shareToken || ''] as const,
    queryFn: () =>
      isManifestTaskID(id) ? getInsightTask(id) : getTask(id, shareToken || undefined),
    enabled: !!id,
  }
}

// listTaskRuns pages through a task's execution history, newest first. The
// detail response only carries latest_run/run_count so it stays small.
export function listTaskRuns(id: string, page = 1, size = 10, shareToken?: string) {
  const query = new URLSearchParams({ page: String(page), size: String(size) })
  if (shareToken) query.set('share', shareToken)
  return getJSON<TaskRunsResponse>(`/api/tasks/${id}/runs?${query.toString()}`)
}

export function listTaskFilterPaths(id: string, page = 1, size = 100, shareToken?: string, all = false) {
  const query = new URLSearchParams({ page: String(page), size: String(size) })
  if (shareToken) query.set('share', shareToken)
  if (all) query.set('all', '1')
  return getJSON<FilterPathsResponse>(`/api/tasks/${id}/filter-paths?${query.toString()}`)
}

const TASK_CREATE_TYPES = new Set(['sync', 'landing', 'warmup', 'insight'])

export function createTask(body: Record<string, unknown>) {
  const taskType = String(body.task_type ?? '')
  if (!TASK_CREATE_TYPES.has(taskType)) {
    throw new Error(`unsupported task_type: ${taskType || '(empty)'}`)
  }
  return postJSON<Task>(`/api/tasks/${taskType}`, body)
}

export function updateTask(id: string, body: Record<string, unknown>) {
  return patchJSON<Task>(`/api/tasks/${id}`, body)
}

export function deleteTask(id: string) {
  return del(`/api/tasks/${id}`)
}

export function scanTask(id: string) {
  return postJSON<Task>(`/api/tasks/${id}/scan`)
}

export function stopTask(id: string) {
  return postJSON(`/api/tasks/${id}/stop`)
}

// shareTask mints (or rotates) the read-only share token for a task. Only the
// owner/admin may call it; rotating invalidates any previously shared link.
export function shareTask(id: string) {
  return postJSON<{ share_token: string }>(`/api/tasks/${id}/share`)
}

export function setTaskPublic(id: string, isPublic: boolean) {
  return putJSON<{ is_public: boolean }>(`/api/tasks/${id}/visibility`, { is_public: isPublic })
}

export function listShards(
  id: string,
  page = 1,
  size = 10,
  statuses?: string[],
  path?: string,
  worker?: string,
  shareToken?: string,
) {
  const query = new URLSearchParams({ page: String(page), size: String(size) })
  if (statuses && statuses.length > 0) {
    statuses.forEach((status) => query.append('status', status))
  }
  if (path) query.set('path', path)
  if (worker) query.set('worker', worker)
  if (shareToken) query.set('share', shareToken)
  return getJSON<ShardListResponse>(
    `/api/tasks/${id}/shards?${query.toString()}`,
  )
}

export function uploadPathsFile(id: string, formData: FormData) {
  return fetch(`/api/tasks/${id}/paths-file`, {
    method: 'POST',
    credentials: 'same-origin',
    body: formData,
  }).then(async (res) => {
    if (res.status === 401) {
      window.location.replace('/login')
      throw new Error('登录已过期')
    }
    if (!res.ok) {
      const data = await res.json().catch(() => ({}))
      throw new Error(data.error || `HTTP ${res.status}`)
    }
    return res.json() as Promise<{ shards?: number; lines?: number }>
  })
}

export interface RCDResolution {
  task_id: string
  attempt_id: string
  assignment_version: number
  scheduler_epoch: number
  disposition: 'succeeded' | 'failed' | 'canceled'
  evidence: string
  execution_fence?: string
  state_store_lost?: boolean
  verified_files?: number
  verified_bytes?: number
}

export function resolveRCDAssignment(shardId: string, resolution: RCDResolution) {
  return postJSON<void>(`/api/shards/${encodeURIComponent(shardId)}/resolve-rcd-assignment`, resolution)
}

export function retryShard(shardId: string) {
  return postJSON(`/api/shards/${shardId}/retry`)
}

/**
 * Retries every failed or interrupted shard of a task in one request. The
 * per-shard endpoint above only covers the shards the caller has a page of.
 */
export function retryFailedShards(taskId: string) {
  return postJSON<{ retried_shards: number; skipped_shards: number }>(`/api/tasks/${encodeURIComponent(taskId)}/retry-failed-shards`)
}

export function listShardLogs(shardId: string, attemptId?: string, cursor?: string, shareToken?: string) {
  const query = new URLSearchParams()
  if (attemptId) query.set('attempt_id', attemptId)
  if (cursor) query.set('cursor', cursor)
  if (shareToken) query.set('share', shareToken)
  return getJSON<ShardLogsResponse>(`/api/shards/${shardId}/logs?${query.toString()}`)
}

export function listTaskErrors(id: string, page = 1, size = 10, shardId?: string, shareToken?: string) {
  const query = new URLSearchParams({ page: String(page), size: String(size) })
  if (shardId) query.set('shard_id', shardId)
  if (shareToken) query.set('share', shareToken)
  return getJSON<TaskErrorHistoryResponse>(`/api/tasks/${id}/errors?${query.toString()}`)
}

export function listInsightHistory(id: string, page = 1, size = 10, runAt?: string, shareToken?: string) {
  const query = new URLSearchParams({ page: String(page), size: String(size) })
  if (runAt) query.set('run', runAt)
  if (shareToken) query.set('share', shareToken)
  return getJSON<InsightHistoryResponse>(`/api/tasks/${id}/insight/history?${query.toString()}`)
}
