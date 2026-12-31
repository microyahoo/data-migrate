import { cn } from '@/lib/utils'

type Tone = 'green' | 'red' | 'amber' | 'blue' | 'gray' | 'unknown'

const toneClass: Record<Tone, string> = {
  green: 'bg-success-bg text-success-text',
  red: 'bg-danger-bg text-danger-text',
  amber: 'bg-warn-bg text-warn',
  blue: 'bg-info-bg text-brand-hover',
  gray: 'bg-surface-sub text-text-sub',
  unknown: 'bg-warn-bg text-warn',
}

export function StatusBadge({
  tone,
  children,
  title,
  pulsing = false,
}: {
  tone: Tone
  children: React.ReactNode
  title?: string
  pulsing?: boolean
}) {
  return (
    <span
      title={title}
      className={cn(
        'inline-flex items-center gap-1 whitespace-nowrap rounded-control border border-current/15 px-2 py-0.5 text-[12px] font-medium',
        toneClass[tone],
      )}
    >
      {pulsing && <span className="h-1.5 w-1.5 animate-pulse rounded-full bg-success" />}
      {children}
    </span>
  )
}
