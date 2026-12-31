import { useRef, useState, type ReactNode } from 'react'

import type { ChartDialog, ChartWindow } from './ChartTimeControls'

export function CloseChartButton({onClick}: {onClick: () => void}) {
  return <button type="button" aria-label="关闭" title="关闭" onClick={onClick}>
    <svg aria-hidden="true" width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round">
      <path d="M5 5L19 19M19 5L5 19"/>
    </svg>
  </button>
}

export function Expandable({title, subtitle, window, children}: {
  title: string; subtitle?: string; window: ChartWindow
  children: (dialog: ChartDialog | null) => ReactNode
}) {
  const modal = useRef<HTMLDialogElement>(null)
  const [bounds,setBounds] = useState<ChartWindow | null>(null)
  const open = bounds !== null
  function expand() {
    const el = modal.current
    if (!el) return
    el.removeAttribute('open')
    el.showModal()
    setBounds({from:window.from,to:window.to})
  }
  const button = <button type="button" aria-label={'放大'+title} title={'放大'+title} onClick={expand}>
    <svg aria-hidden="true" width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2"><path d="M9 3H3v6m12-6h6v6M3 15v6h6m12-6v6h-6"/></svg>
  </button>
  return <dialog ref={modal} open role={open?'dialog':'group'}
    className={open?'dm-history-dialog':'dm-service-inline'} aria-label={title}
    onClose={()=>{
      setBounds(null)
      modal.current?.show()
    }}>
    <header><div><h3>{title}</h3><small>{subtitle}</small></div>
      {open ? <CloseChartButton onClick={()=>modal.current?.close()}/> : button}</header>
    {children(bounds ? {window:bounds,change:setBounds} : null)}
  </dialog>
}
