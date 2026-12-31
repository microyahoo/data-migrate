// Client-side cron validation.
//
// This is a deliberate mirror of the server's parseCron in
// internal/api/api.go. The two must agree on what is accepted: the server is
// authoritative and rejects bad expressions with a 400, while this copy exists
// so the form can show the problem before the user submits.
//
// Supported, matching the server exactly:
//   "*"   any value
//   "N"   an exact value
//   "*/N" every Nth value
//   "N-M" an inclusive range
//   comma-separated lists combining the forms above
//
// Deliberately unsupported (the server rejects them, so we must too):
//   names ("MON"), seconds, "@daily"-style macros, and step/range combos such
//   as "1-5/2".

const FIELD_RANGES = [
  { name: '分钟', min: 0, max: 59 },
  { name: '小时', min: 0, max: 23 },
  { name: '日', min: 1, max: 31 },
  { name: '月', min: 1, max: 12 },
  // Day of week accepts 0-7 with both 0 and 7 meaning Sunday.
  { name: '星期', min: 0, max: 7 },
] as const

export interface CronValidation {
  ok: boolean
  /** Human-readable reason, shown under the input. Empty when ok. */
  error: string
}

function validateField(raw: string, name: string, min: number, max: number): string {
  for (const part of raw.split(',')) {
    if (part === '') return `${name}字段存在空的列表项`
    if (part === '*') continue

    if (part.startsWith('*/')) {
      const n = part.slice(2)
      if (!/^\d+$/.test(n) || Number(n) <= 0) return `${name}字段的步长 "${part}" 无效，应为 */N 且 N > 0`
      continue
    }

    if (part.includes('-')) {
      const [lo, hi, ...rest] = part.split('-')
      if (rest.length > 0) return `${name}字段的区间 "${part}" 无效`
      if (!/^\d+$/.test(lo) || !/^\d+$/.test(hi)) return `${name}字段的区间 "${part}" 无效`
      const low = Number(lo)
      const high = Number(hi)
      if (low < min || high > max) return `${name}字段的区间 "${part}" 超出 ${min}-${max}`
      if (low > high) return `${name}字段的区间 "${part}" 起始值大于结束值`
      continue
    }

    if (!/^\d+$/.test(part)) {
      return `${name}字段的 "${part}" 无效，仅支持 *、数字、*/N、N-M 和逗号列表（不支持 @daily 或 MON 等写法）`
    }
    const value = Number(part)
    if (value < min || value > max) return `${name}字段的 ${value} 超出 ${min}-${max}`
  }
  return ''
}

/**
 * validateCron checks a 5-field expression and returns the first problem found.
 * An empty expression is treated as invalid: callers decide whether "no cron"
 * is allowed before calling this.
 */
export function validateCron(expr: string): CronValidation {
  const trimmed = expr.trim()
  if (!trimmed) return { ok: false, error: '请填写 Cron 表达式' }

  const fields = trimmed.split(/\s+/)
  if (fields.length !== 5) {
    return { ok: false, error: `需要 5 个字段（分 时 日 月 周），当前 ${fields.length} 个` }
  }

  for (let i = 0; i < fields.length; i++) {
    const { name, min, max } = FIELD_RANGES[i]
    const error = validateField(fields[i], name, min, max)
    if (error) return { ok: false, error }
  }

  return { ok: true, error: '' }
}

/** Convenience predicate for render conditions. */
export function isCronValid(expr: string): boolean {
  return validateCron(expr).ok
}

export { FIELD_RANGES }