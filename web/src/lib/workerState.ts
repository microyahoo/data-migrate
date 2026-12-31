import type { Worker } from '@/api/types'
import type { WorkerUpgrade } from '@/api/workers'
import { upgradeProgressLabel } from './workerUpgrade'

export function connected(worker: Worker) {
  return worker.status !== 'offline' && worker.connection_state === 'connected'
}

export function connectionOf(worker: Worker) {
  return connected(worker) ? 'connected' : 'disconnected'
}

// A transient disconnect is not sufficient for deleting a registration.
export function isDeletableOfflineWorker(worker: Worker) {
  return worker.status === 'offline'
}

export function schedulingBlock(worker: Worker, upgrade?: WorkerUpgrade | null) {
  if (!connected(worker)) return '工作节点已断连，无法操作'
  if (worker.health_state !== 'healthy') return worker.health_reason || '工作节点不健康，无法操作'
  if (!worker.scheduling_disabled) return
  if (worker.scheduling_reason && worker.scheduling_reason !== 'operator_disabled') return worker.scheduling_reason
  if (upgrade?.include_rclone && (upgradeProgressLabel(upgrade) || upgrade.awaiting_receipt)) return '请等待 Agent 和 rclone 升级结果返回后再恢复调度。'
}

export async function runWorkerBatch(workers: Worker[], action: (id: string) => Promise<unknown>) {
  const failures = new Map<string, string>()
  const queue = workers.values()
  async function consume() {
    for (const worker of queue) {
      try {
        await action(worker.id)
      } catch (error) {
        failures.set(worker.id, error instanceof Error ? error.message : String(error))
      }
    }
  }
  await Promise.all(Array.from({ length: Math.min(5, workers.length) }, consume))
  return failures
}
