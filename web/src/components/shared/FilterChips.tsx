export interface FilterChipItem {
  key: string
  label: string
  dot?: string
}

export function FilterChips({
  items,
  onRemove,
  onClear,
}: {
  items: FilterChipItem[]
  onRemove: (key: string) => void
  onClear?: () => void
}) {
  if (!items.length) return null
  return (
    <div className="mb-3 flex flex-wrap items-center gap-1.5">
      {items.map((item) => (
        <span key={item.key} className="inline-flex items-center gap-1.5 rounded-[var(--radius-control)] border border-brand-border bg-info-bg px-2.5 py-1 text-[13px] font-medium text-brand">
          {item.dot && <span className="h-1.5 w-1.5 rounded-full" style={{ background: item.dot }} />}
          <span>{item.label}</span>
          <button type="button" onClick={() => onRemove(item.key)} className="ml-0.5 text-[14px] text-brand/60 hover:text-brand">✕</button>
        </span>
      ))}
      {onClear && (
        <button type="button" onClick={onClear} className="text-[13px] text-text-muted hover:text-text-sub">清除全部</button>
      )}
    </div>
  )
}
