import { getJSON, postJSON, del } from './client'
import { taskListQuery, type ListTasksParams } from './tasks'
import type { DiffManifestTask, ExportAttr, ExportHash, InsightListResponse, InsightTask } from './types'

export type InsightManifestMode = 'export' | 'diff'

export interface CreateInsightManifestRequest {
  mode: InsightManifestMode
  name: string
  source_fs: string
  source_region?: string
  destination_fs?: string
  destination_region?: string
  manifest_fs?: string
  list_type: 'all_files' | 'file_list' | 'dir_list'
  source_list_mode?: string
  destination_list_mode?: string
  list_concurrency?: number
  sort_parallel?: number
  sort_memory?: string
  /**
   * 属性列（canonical 序）。Path 恒选。
   *
   * 空/缺省 = 不要属性清单（非 file_list 走直通，不产 attrs.tsv）。
   * 前端把「只勾了 Path」折成缺省，因为那和直通交付的路径清单等价。
   */
  export_attrs?: ExportAttr[]
  /** 哈希枚举。'' 或不传 = 关闭。 */
  export_hash?: ExportHash
  /**
   * 内联的候选清单（每行一个路径）。与 manifest_fs 二选一。
   *
   * 只有 file_list / dir_list 有意义；all_files 没有候选清单，传了会 400。
   * 去重在工作节点上做（sort -u），因为 30M 条路径放不进 Server 内存。
   */
  selection_paths?: string[]
}

export function createInsightManifest(body: CreateInsightManifestRequest) {
  return postJSON<DiffManifestTask>('/api/insight/manifests', body)
}

export function cancelInsightManifest(id: string) {
  return postJSON<DiffManifestTask>(`/api/insight/manifests/${encodeURIComponent(id)}/cancel`, {})
}

export function deleteInsightManifest(id: string) {
  return del(`/api/insight/manifests/${encodeURIComponent(id)}`)
}

/** 属性清单的下载入口。鉴权后 302 到对象存储的公开 URL。 */
export function insightAttrsFileURL(id: string, shareToken?: string) {
  const qs = shareToken ? `?share=${encodeURIComponent(shareToken)}` : ''
  return `/api/insight/manifests/${encodeURIComponent(id)}/attrs-file${qs}`
}

// insightIssuesFileURL is the archived side file: one line per candidate that
// produced no row, with the reason.
export function insightIssuesFileURL(id: string, shareToken?: string) {
  const qs = shareToken ? `?share=${encodeURIComponent(shareToken)}` : ''
  return `/api/insight/manifests/${encodeURIComponent(id)}/issues-file${qs}`
}

export function listInsightTasks(params: ListTasksParams = {}) {
  const qs = taskListQuery(params, false)
  return getJSON<InsightListResponse>(`/api/insight/tasks${qs ? `?${qs}` : ''}`)
}

export function getInsightTask(id: string) {
  return getJSON<InsightTask>(`/api/insight/tasks/${encodeURIComponent(id)}`)
}

// getInsightSelection pages through the pasted candidate list. The list is never
// inlined in the task payload: a 200k-line paste would dwarf everything else.
export function getInsightSelection(id: string, page = 1, size = 200, shareToken?: string) {
  const query = new URLSearchParams({ page: String(page), size: String(size) })
  if (shareToken) query.set('share', shareToken)
  return getJSON<{ total: number; page: number; size: number; items: string[] }>(
    `/api/insight/tasks/${encodeURIComponent(id)}/selection?${query.toString()}`,
  )
}
