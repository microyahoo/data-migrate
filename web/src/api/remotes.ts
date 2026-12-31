import { getJSON, postJSON, putJSON, del } from './client'
import type { Remote, RemoteDefaultsResponse } from './types'

export function listRemotes(page = 1, size = 10) {
  return getJSON<{ items: Remote[]; total: number; page: number; size: number }>(
    `/api/remotes?page=${page}&size=${size}`,
  )
}

export async function listAllRemotes() {
  const pageSize = 100
  const firstPage = await listRemotes(1, pageSize)
  const totalPages = Math.max(1, Math.ceil(firstPage.total / pageSize))
  if (totalPages === 1) return firstPage.items

  const remainingPages = await Promise.all(
    Array.from({ length: totalPages - 1 }, (_, index) => listRemotes(index + 2, pageSize)),
  )
  return [firstPage.items, ...remainingPages.map((page) => page.items)].flat()
}

export interface RemoteBody {
  name: string
  type: string
  params: Record<string, string>
  mount_points?: string[]
  allowed_users?: string[]
  /** Offered default keys the operator declined for this remote. */
  defaults_disabled?: string[]
}

/** Server-provided rclone parameter defaults, offered per backend type. */
export function getRemoteDefaults() {
  return getJSON<RemoteDefaultsResponse>('/api/remote-defaults')
}

export function createRemote(body: RemoteBody) {
  return postJSON<{ remote: Remote }>('/api/remotes', body)
}

export function updateRemote(id: string, body: RemoteBody) {
  return putJSON<{ remote: Remote }>(`/api/remotes/${id}`, body)
}

export function deleteRemote(id: string) {
  return del(`/api/remotes/${id}`)
}
