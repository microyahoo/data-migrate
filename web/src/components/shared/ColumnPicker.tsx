import { useEffect, useRef, useState } from 'react'

export function useColumns(scope: string, options: Record<string, string>) {
  const key = 'dataflux.columns.' + scope
  function read() {
    try {
      const data: unknown = JSON.parse(localStorage.getItem(key) ?? '[]')
      if (Array.isArray(data)) return data.filter((id): id is string => typeof id === 'string')
    } catch { /* Storage is optional. */ }
    return []
  }
  const [saved, setSaved] = useState(() => ({ key, hidden: read() }))
  const hidden = saved.key === key ? saved.hidden : read()
  const visible = (id: string) => !hidden.includes(id)
  function save(ids: string[]) {
    setSaved({ key, hidden: ids })
    try { localStorage.setItem(key, JSON.stringify(ids)) } catch { /* Keep this tab's settings. */ }
  }
  return {
    visible,
    hiddenCount: Object.keys(options).filter(id => !visible(id)).length,
    picker: <ColumnPicker options={options} hidden={hidden} save={save} />,
  }
}

function ColumnPicker({ options, hidden, save }: { options: Record<string, string>; hidden: string[]; save: (ids: string[]) => void }) {
  const ref = useRef<HTMLDivElement>(null)
  const [open, setOpen] = useState(false)
  useEffect(() => {
    if (!open) return
    function close(event: PointerEvent) {
      if (!ref.current?.contains(event.target as Node)) setOpen(false)
    }
    document.addEventListener('pointerdown', close)
    return () => document.removeEventListener('pointerdown', close)
  }, [open])
  return (
    <div ref={ref} className="relative" onKeyDown={e => {
      if (e.key === 'Escape') {
        setOpen(false)
        ref.current?.querySelector('button')?.focus()
      }
    }} onBlur={e => { if (e.relatedTarget && !e.currentTarget.contains(e.relatedTarget)) setOpen(false) }}>
      <button type="button" className="inline-flex h-8 items-center gap-2 rounded-control border border-border-strong bg-card px-3 text-[13px] text-text-sub hover:border-brand aria-expanded:text-brand"
        aria-expanded={open} onClick={() => setOpen(!open)}>
        <svg width="15" height="15" viewBox="0 0 16 16" fill="none" stroke="currentColor" aria-hidden="true">
          <rect x="1.5" y="2" width="13" height="12" rx="2" /><path d="M6 2v12m4-12v12" />
        </svg>
        列设置
      </button>
      {open && <div role="group" aria-label="显示列" className="absolute right-0 top-full z-30 mt-2 w-44 rounded-card border border-border bg-card p-2 text-sm shadow-lg">
        {Object.entries(options).map(([id, name]) => (
          <label key={id} className="flex cursor-pointer items-center gap-2 rounded-control px-2 py-1.5 hover:bg-surface-sub">
            <input type="checkbox" checked={!hidden.includes(id)} onChange={e => save(e.target.checked ? hidden.filter(v => v !== id) : [...hidden, id])} />
            {name}
          </label>
        ))}
        <button type="button" className="mt-1 w-full border-t border-border px-2 pt-2 text-left text-[13px] text-brand" onClick={() => save([])}>恢复默认列</button>
      </div>}
    </div>
  )
}
