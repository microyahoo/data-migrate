import { fmtBytes } from './format'
import type { WorkerResourceSummary } from '@/api/types'

export function sampleNotice(summary: WorkerResourceSummary | undefined, offline: boolean) {
  if (!summary || summary.sample_state === 'missing') return '暂无采样'
  if (offline || !summary.connected) return '离线前采样'
  if (summary.sample_state === 'stale') return '采样已过期'
  if (summary.sample_state === 'aging') return '采样延迟'
  return ''
}

const resourceLabels: Record<string, string> = {
  cpu: 'CPU 使用率', cpu_throttled: 'CPU 限流比例', memory: '内存使用率',
  filesystem_used: '文件系统最高使用率', host_memory: '宿主机内存使用率',
  disk_busy: '磁盘繁忙度', network: '网络使用率',
}

export function pressureMessages(summary?: WorkerResourceSummary) {
  const percent = (ratio: number) => (ratio * 100).toFixed(1) + '%'
  return (summary?.pressure_reasons ?? []).map(reason => {
    if (reason.resource === 'oom') return '检测到内存不足事件（OOM）'
    if (reason.resource === 'filesystem_available') {
      const available = reason.available_bytes === 0 ? '0 B' : fmtBytes(reason.available_bytes)
      return (reason.mount_point || '文件系统') + ' 可用 ' + available + '，低于 ' + fmtBytes(reason.threshold_bytes)
    }
    const label = resourceLabels[reason.resource] || reason.resource
    if (reason.ratio == null || reason.threshold_ratio == null) return label
    return label + '均值 ' + percent(reason.ratio) + '，阈值 ' + percent(reason.threshold_ratio)
  })
}
