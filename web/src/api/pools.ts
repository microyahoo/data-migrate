import { getJSON, postJSON, putJSON, del } from './client'
import type { PoolItem } from './types'

export const DEFAULT_POOL = 'default'

export function listPools() {
  return getJSON<{ items: PoolItem[] }>('/api/pools')
}

export function createPool(body: { code: string; name: string }) {
  return postJSON<PoolItem>('/api/pools', body)
}

export function updatePool(id: string, body: { name: string }) {
  return putJSON<PoolItem>(`/api/pools/${encodeURIComponent(id)}`, body)
}

export function deletePool(id: string) {
  return del(`/api/pools/${encodeURIComponent(id)}`)
}

export function setPoolMembers(id: string, usernames: string[]) {
  return putJSON<PoolItem>(`/api/pools/${encodeURIComponent(id)}/members`, { usernames })
}

export function setPoolWorkers(id: string, workerIds: string[]) {
  return putJSON<PoolItem>(`/api/pools/${encodeURIComponent(id)}/workers`, { worker_ids: workerIds })
}
