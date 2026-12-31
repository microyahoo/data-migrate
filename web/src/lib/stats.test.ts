import { describe, it, expect } from 'vitest'
import type { Task, Worker } from '@/api/types'
import { countActiveTasks, countByType, usableWorker, countUsableWorkers } from './stats'

const task = (overrides: Partial<Task>): Task => ({
  id: 't',
  name: 't',
  source_fs: 'a',
  destination_fs: 'b',
  priority: 0,
  status: 'running',
  created_at: '2026-09-04T00:00:00Z',
  updated_at: '2026-09-04T00:00:00Z',
  ...overrides,
})

const worker = (overrides: Partial<Worker>): Worker => ({
  id: 'w',
  rc_addr: 'rc',
  status: 'online',
  active_shards: 0,
  last_seen: '2026-09-04T00:00:00Z',
  scheduling_disabled: false,
  max_shards: 8,
  connection_state: 'connected',
  health_state: 'healthy',
  ...overrides,
})

describe('countActiveTasks', () => {
  it('counts importing/running/canceling/deleting', () => {
    const tasks = [
      task({ status: 'running' }),
      task({ status: 'importing' }),
      task({ status: 'completed' }),
      task({ status: 'canceling' }),
      task({ status: 'failed' }),
    ]
    expect(countActiveTasks(tasks)).toBe(3)
  })
})

describe('countByType', () => {
  it('groups tasks by task_type, defaulting to sync', () => {
    const tasks = [
      task({ task_type: 'sync' }),
      task({ task_type: 'landing' }),
      task({ task_type: 'landing' }),
      task({ task_type: undefined }),
    ]
    expect(countByType(tasks)).toEqual({ sync: 2, landing: 2 })
  })
})

describe('usableWorker', () => {
  it('requires connected, healthy and scheduling enabled', () => {
    expect(usableWorker(worker({}))).toBe(true)
    expect(usableWorker(worker({ connection_state: 'disconnected' }))).toBe(false)
    expect(usableWorker(worker({ health_state: 'unhealthy' }))).toBe(false)
    expect(usableWorker(worker({ scheduling_disabled: true }))).toBe(false)
  })
  it('falls back to status when connection_state is missing', () => {
    // status fallback only matches the literal 'connected' value
    expect(usableWorker(worker({ connection_state: undefined, status: 'online' }))).toBe(false)
    expect(usableWorker(worker({ connection_state: undefined, status: 'offline' }))).toBe(false)
  })
})

describe('countUsableWorkers', () => {
  it('counts only usable workers', () => {
    const workers = [
      worker({}),
      worker({ connection_state: 'disconnected' }),
      worker({ scheduling_disabled: true }),
    ]
    expect(countUsableWorkers(workers)).toBe(1)
  })
})
