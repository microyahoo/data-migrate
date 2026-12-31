import { getJSON, postJSON, putJSON, del } from './client'
import type { RegionItem } from './types'

export function listRegions() {
  return getJSON<{ items: RegionItem[] }>('/api/regions')
}

export function createRegion(body: { code: string; name: string; manifest_dir?: string }) {
  return postJSON<RegionItem>('/api/regions', body)
}

export function updateRegion(id: string, body: { code: string; name: string; manifest_dir?: string }) {
  return putJSON<RegionItem>(`/api/regions/${id}`, body)
}

export function deleteRegion(id: string) {
  return del(`/api/regions/${id}`)
}

export function setRegionLandingTarget(code: string, body: { remote_id: string; bucket?: string }) {
  return putJSON<void>(`/api/regions/${encodeURIComponent(code)}/landing-target`, body)
}

export function clearRegionLandingTarget(code: string) {
  return del(`/api/regions/${encodeURIComponent(code)}/landing-target`)
}
