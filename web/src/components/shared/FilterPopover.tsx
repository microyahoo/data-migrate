import { useEffect, useLayoutEffect, useRef, useState } from 'react'
import { createPortal } from 'react-dom'
import { cn } from '@/lib/utils'

export interface FilterOption {
  value: string
  label: string
  meta?: string
  count?: number
  dot?: string
}

export function FilterPopover({
  label,
  options,
  activeValues,
  onChange,
  single = false,
  variant = 'button',
  searchable = false,
  onOpenChange,
}: {
  label: string
  options: FilterOption[]
  activeValues: string[]
  onChange: (values: string[]) => void
  single?: boolean
  variant?: 'button' | 'header'
  searchable?: boolean
  onOpenChange?: (open: boolean) => void
}) {
  const [open, setOpen] = useState(false)
  const notify = useRef(onOpenChange)
  notify.current = onOpenChange
  useEffect(() => {
    if (!open) return
    notify.current?.(true)
    return () => notify.current?.(false)
  }, [open])
  const [position, setPosition] = useState({ left: 0, top: 0 })
  const [draft, setDraft] = useState<string[]>(activeValues)
  const [search, setSearch] = useState('')
  // activeValues 在列表页轮询（shards 3s / SSE 无差别 invalidate）触发 rerender 时
  // 每次都是新数组引用；若按引用重跑同步，会把弹层打开期间用户正在编辑的
  // draft 重置回 props。改用内容 key：值未变（仅引用变化）时不得重置 draft。
  const activeKey = activeValues.join('\u0000')
  const searchRef = useRef<HTMLInputElement>(null)
  const ref = useRef<HTMLDivElement>(null)
  const panelRef = useRef<HTMLDivElement>(null)

  useLayoutEffect(() => {
    if (open) {
      setDraft(activeValues)
      setSearch('')
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps -- 以内容 key 追踪 activeValues
  }, [open, activeKey])

  useLayoutEffect(() => {
    if (!open) return
    const button = ref.current
    const panel = panelRef.current
    if (!button || !panel) return

    const buttonRect = button.getBoundingClientRect()
    const panelRect = panel.getBoundingClientRect()
    const panelWidth = panelRect.width || 220
    const panelHeight = panelRect.height || 240
    const viewportWidth = window.innerWidth || 1280
    const viewportHeight = window.innerHeight || 800
    const gap = 6
    const pad = 8

    let left = buttonRect.left
    if (left + panelWidth > viewportWidth - pad) {
      left = Math.max(pad, buttonRect.right - panelWidth)
    }

    let top = buttonRect.bottom + gap
    if (top + panelHeight > viewportHeight - pad) {
      top = buttonRect.top - panelHeight - gap
    }
    if (top < pad) {
      top = pad
    }

    setPosition({ left, top })
  }, [open, activeValues, search])

  useEffect(() => {
    const onClick = (e: MouseEvent) => {
      const target = e.target as Node
      const insideTrigger = ref.current?.contains(target)
      const insidePanel = panelRef.current?.contains(target)
      if (!insideTrigger && !insidePanel) setOpen(false)
    }
    document.addEventListener('mousedown', onClick)
    return () => document.removeEventListener('mousedown', onClick)
  }, [])

  useEffect(() => {
    if (!open) return
    const onScroll = () => setOpen(false)
    window.addEventListener('scroll', onScroll)
    window.addEventListener('resize', onScroll)
    return () => {
      window.removeEventListener('scroll', onScroll)
      window.removeEventListener('resize', onScroll)
    }
  }, [open])

  function toggle(value: string) {
    if (single) {
      setDraft([value])
      return
    }
    setDraft((prev) => (prev.includes(value) ? prev.filter((v) => v !== value) : [...prev, value]))
  }

  function clear() {
    setDraft([])
  }

  function apply() {
    onChange(draft)
    setOpen(false)
  }

  return (
    <div ref={ref} className={cn('relative', variant === 'header' ? 'inline-flex' : 'inline-block')}>
      <button
        type="button"
        onClick={() => setOpen((v) => !v)}
        className={
          variant === 'header'
            ? cn(
                'inline-flex items-center gap-1 whitespace-nowrap text-[12px] font-semibold uppercase tracking-wide transition-colors',
                activeValues.length ? 'text-brand' : 'text-text-muted hover:text-text-body',
              )
            : cn(
                'inline-flex h-8 items-center gap-1.5 rounded-[var(--radius-control)] border px-2.5 text-[13px] font-medium transition-colors',
                activeValues.length
                  ? 'border-brand bg-info-bg text-brand'
                  : 'border-border-strong bg-card text-text-sub hover:border-text-hint hover:bg-surface-sub',
              )
        }
      >
        <span>{label}</span>
        <svg
          width="12"
          height="12"
          viewBox="0 0 24 24"
          fill={activeValues.length ? 'currentColor' : 'none'}
          stroke="currentColor"
          strokeWidth="2"
          strokeLinecap="round"
          strokeLinejoin="round"
          aria-hidden="true"
          className={activeValues.length ? 'text-brand' : 'text-text-hint'}
        >
          <polygon points="22 3 2 3 10 12.46 10 19 14 21 14 12.46 22 3" />
        </svg>
        {activeValues.length > 0 && (
          <span className="rounded-full bg-brand px-1.5 text-[12px] leading-4 text-card">{activeValues.length}</span>
        )}
      </button>
      {open && createPortal(
        <div
          ref={panelRef}
          className="fixed z-50 min-w-[220px] rounded-[var(--radius-card)] border border-border-strong bg-card p-2 shadow-[0_8px_24px_rgba(23,43,77,0.14)]"
          style={{ left: position.left, top: position.top }}
        >
          <div className="px-2 pb-2 text-[13px] font-semibold uppercase tracking-wide text-text-muted">筛选 {label}</div>
          {searchable && (
            <div className="mb-1.5 flex items-center gap-1.5 rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-1 focus-within:border-brand">
              <input
                ref={searchRef}
                value={search}
                onChange={(e) => setSearch(e.target.value)}
                placeholder={`搜索${label}…`}
                aria-label={`搜索${label}`}
                className="w-full border-none bg-transparent text-[14px] text-text outline-none placeholder:text-text-muted"
              />
              {search && (
                <button type="button" aria-label="清除搜索" onClick={() => { setSearch(''); searchRef.current?.focus() }} className="text-[14px] text-text-muted hover:text-text-sub">✕</button>
              )}
            </div>
          )}
          <div className="max-h-[240px] overflow-y-auto">
          {options.filter((opt) => !search.trim() || `${opt.label} ${opt.meta || ''}`.toLowerCase().includes(search.trim().toLowerCase())).map((opt) => {
            const checked = draft.includes(opt.value)
            return (
              <button
                key={opt.value}
                type="button"
                onClick={() => toggle(opt.value)}
                className="flex w-full items-center gap-2 rounded-[var(--radius-control)] px-2 py-1.5 text-left text-[14px] text-text-body hover:bg-surface-sub"
              >
                <span
                  className={cn(
                    'flex h-4 w-4 items-center justify-center rounded-[var(--radius-control)] border',
                    checked ? 'border-brand bg-brand text-card' : 'border-text-hint bg-card',
                  )}
                >
                  {checked && <span className="text-[12px] leading-none">✓</span>}
                </span>
                <span className="h-1.5 w-1.5 rounded-full" style={{ background: opt.dot || 'var(--color-text-muted)' }} />
                <span className="min-w-0 flex-1">
                  <span className="block truncate">{opt.label}</span>
                  {opt.meta && <span className="block truncate text-[12px] text-text-muted">{opt.meta}</span>}
                </span>
                {typeof opt.count === 'number' && <span className="text-[13px] text-text-muted">{opt.count}</span>}
              </button>
            )
          })}
          </div>
          <div className="mt-2 flex justify-end gap-1.5 border-t border-surface-sub pt-2">
            <button type="button" onClick={clear} className="rounded-[var(--radius-control)] px-2.5 py-1 text-[14px] text-text-sub hover:bg-surface-sub">清除</button>
            <button type="button" onClick={apply} className="rounded-[var(--radius-control)] bg-brand px-2.5 py-1 text-[14px] text-card hover:bg-brand-hover">完成</button>
          </div>
        </div>,
        document.body,
      )}
    </div>
  )
}
