import type { ReactNode } from 'react'
import { cn } from '@/lib/utils'

export type BadgeTone = 'default' | 'info' | 'success' | 'warn' | 'danger'

const TONE: Record<BadgeTone, string> = {
  default: 'border border-border-strong bg-surface-sub text-text-muted',
  info: 'border border-brand-border bg-info-bg text-brand-hover',
  success: 'border border-teal-border bg-success-bg text-success-text',
  warn: 'border border-warn-border bg-warn-bg text-warn',
  danger: 'border border-danger-border bg-danger-bg text-failed',
}

interface BadgeProps {
  children: ReactNode
  tone?: BadgeTone
  className?: string
}

/**
 * 状态词徽章。状态词归 Badge，数值归 StatTile。
 */
export function Badge({ children, tone = 'default', className }: BadgeProps) {
  return (
    <span
      className={cn(
        'inline-flex items-center rounded-[2px] px-1.5 py-0.5 font-mono text-[11px] font-medium uppercase tracking-wide leading-4',
        TONE[tone],
        className,
      )}
    >
      {children}
    </span>
  )
}
