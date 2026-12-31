export type SSEEventType = 'connected' | 'task_updated' | 'task_deleted' | 'worker_updated' | 'worker_deleted' | 'task_progress' | 'task_visibility_changed'

export interface TaskProgress {
  task_id: string
  speed: number
  transferred: number
  total: number
  pct: number
  files: number
  total_files: number
  errors: number
  shards_done: number
  shards_total: number
  shards_running: number
  shards_failed: number
}

export interface SSEEvent<T = unknown> {
  type: SSEEventType
  payload: T
}

export function createEventSource(): EventSource {
  return new EventSource('/api/events')
}
