import { cn } from '@/lib/utils'

const SLOTS = 7

type Slot =
  | { kind: 'page'; value: number }
  | { kind: 'ellipsis'; side: 'l' | 'r' }

const range = (from: number, to: number): Slot[] =>
  Array.from({ length: to - from + 1 }, (_, i) => ({ kind: 'page', value: from + i }))

// Always exactly SLOTS cells once collapsed, so switching pages only changes the
// digits and never re-lays-out the row.
export function pageSlots(page: number, totalPages: number): Slot[] {
  if (totalPages <= SLOTS) return range(1, totalPages)
  const last = totalPages
  if (page <= 4) {
    return [...range(1, 5), { kind: 'ellipsis', side: 'r' }, { kind: 'page', value: last }]
  }
  if (page >= last - 3) {
    return [{ kind: 'page', value: 1 }, { kind: 'ellipsis', side: 'l' }, ...range(last - 4, last)]
  }
  return [
    { kind: 'page', value: 1 },
    { kind: 'ellipsis', side: 'l' },
    ...range(page - 1, page + 1),
    { kind: 'ellipsis', side: 'r' },
    { kind: 'page', value: last },
  ]
}

export function Pager({
  page,
  totalPages,
  start,
  end,
  total,
  onPage,
  trailing,
}: {
  page: number
  totalPages: number
  start: number
  end: number
  total: number
  onPage: (page: number) => void
  trailing?: React.ReactNode
}) {
  if (total === 0) {
    return (
      <div className="flex flex-wrap gap-2 items-center justify-between border-t border-border px-4 py-2.5 text-[14px] text-text-muted">
        <span>共 0 条</span>
      </div>
    )
  }

  const slots = pageSlots(page, totalPages)

  return (
    <div className="flex flex-wrap gap-2 items-center justify-between border-t border-border px-4 py-2.5 text-[14px] text-text-muted">
      <span className="whitespace-nowrap">显示 {start}-{end} / 共 {total} 条</span>
      <div className="flex flex-wrap items-center gap-1">
        <button
          type="button"
          disabled={page <= 1}
          onClick={() => onPage(page - 1)}
          className="flex h-[26px] w-[26px] items-center justify-center rounded-[var(--radius-control)] border border-border-strong bg-card text-[13px] text-text-sub transition-colors hover:border-brand hover:text-brand disabled:opacity-40"
        >
          ‹
        </button>
        {slots.map((slot, idx) =>
          slot.kind === 'ellipsis' ? (
            <span key={idx} className="flex h-[26px] w-[26px] items-center justify-center text-text-muted">…</span>
          ) : (
            <button
              key={idx}
              type="button"
              onClick={() => onPage(slot.value)}
              className={cn(
                'flex h-[26px] w-[26px] items-center justify-center rounded-[var(--radius-control)] border text-[13px] transition-colors',
                slot.value === page
                  ? 'border-brand bg-brand text-card'
                  : 'border-border-strong bg-card text-text-sub hover:border-brand hover:text-brand',
              )}
            >
              {slot.value}
            </button>
          ),
        )}
        <button
          type="button"
          disabled={page >= totalPages}
          onClick={() => onPage(page + 1)}
          className="flex h-[26px] w-[26px] items-center justify-center rounded-[var(--radius-control)] border border-border-strong bg-card text-[13px] text-text-sub transition-colors hover:border-brand hover:text-brand disabled:opacity-40"
        >
          ›
        </button>
        {trailing}
      </div>
    </div>
  )
}
