import type { Task, Worker } from '@/api/types'

export function countActiveTasks(tasks: Task[]) {
  return tasks.filter((t) => ['importing', 'running', 'canceling', 'deleting'].includes(t.status)).length
}

export function countByType(tasks: Task[]) {
  return tasks.reduce<Record<string, number>>((acc, t) => {
    const key = t.task_type || 'sync'
    acc[key] = (acc[key] || 0) + 1
    return acc
  }, {})
}

export function usableWorker(w: Worker) {
  const connection = w.connection_state || w.status
  const health = w.health_state || 'unknown'
  return connection === 'connected' && health === 'healthy' && !w.scheduling_disabled
}

export function countUsableWorkers(workers: Worker[]) {
  return workers.filter(usableWorker).length
}
