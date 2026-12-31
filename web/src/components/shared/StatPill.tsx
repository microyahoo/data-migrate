import { cn } from '@/lib/utils'

export type StatPillTone = 'gray' | 'blue' | 'green' | 'amber' | 'red' | 'violet'

const dotClass: Record<StatPillTone, string> = {
  gray: 'bg-text-hint',
  blue: 'bg-brand',
  green: 'bg-success',
  amber: 'bg-queued',
  red: 'bg-failed',
  violet: 'bg-violet',
}

export function StatPill({
  tone = 'gray',
  count,
  label,
  active = false,
  onClick,
}: {
  tone?: StatPillTone
  count?: number | string
  label: string
  active?: boolean
  onClick?: () => void
}) {
  const Tag = onClick ? 'button' : 'span'
  return (
    <Tag
      type={onClick ? 'button' : undefined}
      aria-pressed={onClick ? active : undefined}
      onClick={onClick}
      className={cn(
        'inline-flex h-8 items-center gap-1.5 rounded-[var(--radius-control)] border px-3 text-[13px] font-medium transition-colors',
        active
          ? 'border-brand bg-info-bg text-brand'
          : 'border-border-strong bg-card text-text-sub hover:border-text-hint',
      )}
    >
      <span className={cn('h-1.5 w-1.5 rounded-full', dotClass[tone])} />
      <span>{label}</span>
      {typeof count === 'number' || typeof count === 'string' ? (
        <span className={cn('font-semibold tabular-nums', active ? 'text-brand' : 'text-text')}>{count}</span>
      ) : null}
    </Tag>
  )
}
