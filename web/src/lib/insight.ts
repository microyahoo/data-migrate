import type { Task } from '@/api/types'

export function isManifestInsight(task: Task) {
  return task.insight_kind === 'export' || task.insight_kind === 'diff'
}

// Inventories have no known total during listing. Rates are completed-side
// averages, not live throughput or copy speed, and exclude sort/compare time.
// 采集速度 is the attribute pass: it stats every surviving path and, when a
// checksum was requested, reads it too. Reported as files/second.
export function manifestAttrsSpeed(task: Task) {
  const start = task.attrs_started_at
  const end = task.attrs_completed_at
  if (!start || !end) return 0
  const elapsed = (Date.parse(String(end)) - Date.parse(String(start))) / 1000
  const files = Number(task.attrs_lines || 0)
  return elapsed > 0 && files > 0 ? files / elapsed : 0
}

// 校验速度 is the same window against the bytes actually read for checksums.
// Zero means no checksum was requested, so the page omits the row instead of
// printing "0 MiB/s".
export function manifestChecksumSpeed(task: Task) {
  const start = task.attrs_started_at
  const end = task.attrs_completed_at
  const bytes = Number(task.hash_bytes || 0)
  if (!start || !end || bytes <= 0) return 0
  const elapsed = (Date.parse(String(end)) - Date.parse(String(start))) / 1000
  return elapsed > 0 ? bytes / elapsed : 0
}

export function manifestListingSpeed(task: Task) {
  // file_list 由用户给清单，走 materialize + 去重，没有列举阶段：
  // source_*_at 记录的是物化耗时，拿它算「列举速度」会给出一个不存在的指标。
  if (task.insight_kind === 'export' && task.list_type === 'file_list') return 0
  let files = 0
  let seconds = 0
  const sides = [[task.source_lines, task.source_started_at, task.source_completed_at]]
  if (task.insight_kind === 'diff') sides.push([task.destination_lines, task.destination_started_at, task.destination_completed_at])
  for (const [count, start, end] of sides) {
    if (!start || !end) continue
    const elapsed = (Date.parse(String(end)) - Date.parse(String(start))) / 1000
    if (elapsed > 0 && Number(count) >= 0) {
      files += Number(count)
      seconds += elapsed
    }
  }
  return seconds > 0 ? files / seconds : 0
}

/**
 * 清单任务的阶段文案。列表和详情必须共用这一份：以前两张表各写一份，同一阶段
 * 在列表叫「生成属性中」、详情叫「采集指标」，加一个阶段就再漂一次。
 */
export const INSIGHT_STAGE_LABEL: Record<string, string> = {
  pending: '等待中',
  listing: '列举中',
  sorting: '排序中',
  attributing: '生成属性中',
  comparing: '对比中',
  completed: '已完成',
  failed: '失败',
  canceling: '取消中',
  canceled: '已取消',
}

/** 清单任务的阶段：insight_stage 优先，回落到 status。 */
export function insightStageLabel(task: Task): string {
  const key = task.insight_stage || task.status
  return INSIGHT_STAGE_LABEL[key] || key
}
