import { getJSON, postJSON, del } from './client'
import type { ResourceDetailsResponse, Worker } from './types'

export function listWorkers() {
  return getJSON<Worker[]>('/api/workers')
}

export function getWorker(id: string) {
  return getJSON<Worker>(`/api/workers/${encodeURIComponent(id)}`)
}

export function getWorkerResources(id: string) {
  return getJSON<ResourceDetailsResponse>(`/api/workers/${encodeURIComponent(id)}/resources`)
}

export function deleteWorker(id: string) {
  return del(`/api/workers/${id}`)
}

export function setWorkerScheduling(
  id: string,
  schedulingDisabled: boolean,
  extra?: { max_shards?: number; region?: string; pool?: string },
) {
  return postJSON(`/api/workers/${id}/scheduling`, {
    disabled: schedulingDisabled,
    ...(extra ?? {}),
  })
}

export interface WorkerUpgrade {
  awaiting_receipt?: boolean
  include_rclone?: boolean
  batch_id?: string
  command_id: string
  target_version: string
  status: string
  detail?: string
}

export function getWorkerUpgrade(id: string) {
  return getJSON<{ upgrade: WorkerUpgrade | null }>(`/api/workers/${encodeURIComponent(id)}/upgrade`)
}

export function upgradeWorkerAgent(id: string, target: string, includeRclone?: boolean) {
  return postJSON<{ upgrade: WorkerUpgrade }>(`/api/workers/${encodeURIComponent(id)}/upgrade`, { target_version: target, ...(includeRclone ? { include_rclone: true } : {}) })
}

export interface WorkerUpgradeTarget {
  worker_id: string
  target_version: string
}

export interface WorkerUpgradeBatch {
  batch_id: string
  max_concurrent: number
  items: (WorkerUpgradeTarget & { status: string; command_id?: string; detail?: string; slot_released?: boolean })[]
}

export function createWorkerUpgradeBatch(batchID: string, maxConcurrent: number, targets: WorkerUpgradeTarget[]) {
  return postJSON<WorkerUpgradeBatch>('/api/workers/upgrade', {
    batch_id: batchID,
    max_concurrent: maxConcurrent,
    targets,
  })
}

export function getWorkerUpgradeBatch(id: string) {
  return getJSON<WorkerUpgradeBatch>(`/api/worker-upgrade-batches/${encodeURIComponent(id)}`)
}

export function withdrawWaitingWorkerUpgrades(id: string) {
  return postJSON<WorkerUpgradeBatch>(`/api/worker-upgrade-batches/${encodeURIComponent(id)}/withdraw`, {})
}

export function releaseWorkerUpgradeSlot(id: string, commandID: string) {
  return postJSON<WorkerUpgradeBatch>(`/api/worker-upgrade-batches/${encodeURIComponent(id)}/release-slot`, { command_id: commandID })
}
