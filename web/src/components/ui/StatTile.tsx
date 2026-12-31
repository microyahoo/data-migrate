import type { ReactNode } from 'react'
import { cn } from '@/lib/utils'

export type StatTone = 'default' | 'info' | 'success' | 'warn' | 'danger'

const TONE_TEXT: Record<StatTone, string> = {
  default: 'text-text',
  info: 'text-brand',
  success: 'text-success',
  warn: 'text-warn',
  danger: 'text-failed',
}

const TONE_BAR: Record<StatTone, string> = {
  default: 'bg-text-hint',
  info: 'bg-brand',
  success: 'bg-success',
  warn: 'bg-queued',
  danger: 'bg-failed',
}

interface StatTileProps {
  /** 只放数值或数量短语。状态词（「直通」）请用 Badge，不要塞进这里。 */
  value: ReactNode
  label: string
  tone?: StatTone
  /** 悬停补充说明：数字类指标用它带出明细（比如属性列数 → 列名）。 */
  hint?: string
}

/**
 * 指标块。纸面质感 + 顶部细强调色 + 衬线数字，横向扫读更稳。
 */
export function StatTile({ value, label, tone = 'default', hint }: StatTileProps) {
  return (
    <div
      className="relative overflow-hidden rounded-[2px] border border-border bg-surface-sub px-3 py-3"
      title={hint}
    >
      <span className={cn('absolute inset-x-0 top-0 h-[2px]', TONE_BAR[tone])} aria-hidden />
      <div
        className={cn(
          'font-serif text-[22px] font-semibold leading-7 tabular-nums',
          TONE_TEXT[tone],
        )}
      >
        {value}
      </div>
      <div className="mt-1 font-mono text-[10px] font-medium uppercase tracking-[0.12em] leading-4 text-text-muted">{label}</div>
    </div>
  )
}
