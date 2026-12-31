export function fmtTime(value?: string | null) {
  if (!value || value.startsWith('0001-01-01')) return '—'
  const date = new Date(value)
  if (Number.isNaN(date.getTime())) return '—'
  return date.toLocaleString('zh-CN', { hour12: false })
}

export function fmtBytes(n?: number | null) {
  const value = Number(n)
  if (!value) return '—'
  if (value < 1024) return `${value} B`
  if (value < 1048576) return `${(value / 1024).toFixed(1)} KiB`
  if (value < 1073741824) return `${(value / 1048576).toFixed(1)} MiB`
  if (value < 1099511627776) return `${(value / 1073741824).toFixed(2)} GiB`
  if (value < 1125899906842624) return `${(value / 1099511627776).toFixed(2)} TiB`
  return `${(value / 1125899906842624).toFixed(2)} PiB`
}

export function fmtSpeed(bps?: number | null) {
  const value = Number(bps)
  if (!value || value < 1) return ''
  if (value < 1024) return `${value.toFixed(0)} B/s`
  if (value < 1048576) return `${(value / 1024).toFixed(1)} KiB/s`
  if (value < 1073741824) return `${(value / 1048576).toFixed(1)} MiB/s`
  if (value < 1099511627776) return `${(value / 1073741824).toFixed(2)} GiB/s`
  return `${(value / 1099511627776).toFixed(2)} TiB/s`
}

export function fmtFileSpeed(filesPerSec?: number | null) {
  const value = Number(filesPerSec)
  if (!value || value <= 0) return ''
  if (value < 10) return `${value.toFixed(1)} 文件/秒`
  return `${Math.round(value).toLocaleString('zh-CN')} 文件/秒`
}

export function fmtCount(n?: number | null) {
  const value = Number(n || 0)
  return value.toLocaleString('zh-CN')
}

/**
 * fmtDuration renders a millisecond duration compactly: 45 秒 / 12 分 30 秒 /
 * 2 小时 5 分. Shared so the detail page and the summary cannot disagree about how
 * long a run took.
 */
export function fmtDuration(ms: number): string {
  if (!Number.isFinite(ms) || ms < 0) return '—'
  const seconds = Math.round(ms / 1000)
  if (seconds < 60) return `${seconds} 秒`
  const minutes = Math.floor(seconds / 60)
  const remainSeconds = seconds % 60
  if (minutes < 60) return remainSeconds ? `${minutes} 分 ${remainSeconds} 秒` : `${minutes} 分`
  const hours = Math.floor(minutes / 60)
  const remainMinutes = minutes % 60
  return remainMinutes ? `${hours} 小时 ${remainMinutes} 分` : `${hours} 小时`
}
