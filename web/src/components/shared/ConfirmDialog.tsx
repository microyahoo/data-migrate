import { useEffect } from 'react'
import { create } from 'zustand'
import { cn } from '@/lib/utils'

export type DialogTone = 'danger' | 'warning' | 'info'

export interface DialogOptions {
  title?: string
  message?: React.ReactNode
  tone?: DialogTone
  confirmText?: string
  cancelText?: string
  durationMs?: number
}

interface DialogRequest extends DialogOptions {
  id: number
  kind: 'confirm' | 'alert'
  resolve: (value: boolean) => void
}

interface ConfirmState {
  queue: DialogRequest[]
  open: (kind: 'confirm' | 'alert', options: DialogOptions) => Promise<boolean>
  close: (result: boolean) => void
}

let nextId = 1

export const useConfirmStore = create<ConfirmState>((set, get) => ({
  queue: [],
  open(kind, options) {
    return new Promise<boolean>((resolve) => {
      const id = nextId++
      set((s) => ({ queue: [...s.queue, { id, kind, resolve, ...options }] }))
    })
  },
  close(result) {
    const current = get().queue[0]
    if (!current) return
    current.resolve(result)
    set((s) => ({ queue: s.queue.slice(1) }))
  },
}))

export function confirmDialog(options: DialogOptions = {}) {
  return useConfirmStore.getState().open('confirm', options)
}

export function alertDialog(options: DialogOptions = {}) {
  return useConfirmStore.getState().open('alert', options).then(() => undefined)
}

const toneClass: Record<DialogTone, { icon: string; button: string }> = {
  danger: {
    icon: 'border-danger-border bg-danger-bg text-failed',
    button: 'bg-failed hover:bg-danger-text',
  },
  warning: {
    icon: 'border-warn-border bg-warn-bg text-queued',
    button: 'bg-brand hover:bg-brand-hover',
  },
  info: {
    icon: 'border-brand-border bg-info-bg text-brand',
    button: 'bg-brand hover:bg-brand-hover',
  },
}

export function ConfirmDialogViewport() {
  const current = useConfirmStore((s) => s.queue[0])
  const close = useConfirmStore((s) => s.close)

  useEffect(() => {
    if (!current) return
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') close(false)
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [current, close])

  if (!current) return null
  const tone = current.tone || 'info'
  const styles = toneClass[tone]
  const isAlert = current.kind === 'alert'

  return (
    <div
      className="fixed inset-0 z-[120] flex items-start justify-center bg-text/55 p-4 pt-[22vh]"
      onMouseDown={(e) => { if (e.target === e.currentTarget) close(false) }}
    >
      <div
        role="alertdialog"
        aria-modal="true"
        aria-label={current.title || '确认操作'}
        className="relative w-full max-w-[420px] overflow-hidden rounded-[var(--radius-card)] border border-border bg-card shadow-2xl"
      >
        <DialogCountdown durationMs={current.durationMs} onExpire={() => close(false)} />
        <div className="flex items-start gap-3 p-5">
          <span className={cn('flex h-9 w-9 shrink-0 items-center justify-center rounded-full border text-[18px] font-semibold', styles.icon)}>
            {tone === 'danger' ? '!' : '?'}
          </span>
          <div className="min-w-0 flex-1 pt-0.5">
            <div className="text-[15px] font-semibold text-text">{current.title || '确认操作'}</div>
            {current.message != null && (
              <div className="mt-1.5 whitespace-pre-line break-words text-[14px] leading-6 text-text-sub">{current.message}</div>
            )}
          </div>
        </div>

        <div className="px-5 pb-5 flex justify-end gap-2">
          {!isAlert && (
            <button
              type="button"
              autoFocus
              onClick={() => close(false)}
              className="rounded-[var(--radius-control)] border border-border-strong bg-card px-3.5 py-1.5 text-[14px] font-medium text-text-sub transition-colors hover:bg-surface-sub"
            >
              {current.cancelText || '取消'}
            </button>
          )}
          <button
            type="button"
            onClick={() => close(true)}
            className={cn(
              'rounded-[var(--radius-control)] px-3.5 py-1.5 text-[14px] font-medium text-card shadow-sm transition-colors',
              styles.button,
            )}
          >
            {isAlert ? current.confirmText || '知道了' : current.confirmText || '确认'}
          </button>
        </div>
      </div>
    </div>
  )
}

function DialogCountdown({ durationMs, onExpire }: { durationMs?: number; onExpire: () => void }) {
  const duration = durationMs && durationMs > 0 ? durationMs : 10000

  useEffect(() => {
    const id = window.setTimeout(onExpire, duration)
    return () => window.clearTimeout(id)
  }, [duration, onExpire])

  return (
    <div className="pointer-events-none absolute inset-x-0 top-0 h-[3px] bg-border-strong">
      <div
        className="h-full bg-brand"
        style={{ animation: `dm-countdown ${duration}ms linear forwards` }}
      />
      <style>{`
        @keyframes dm-countdown {
          from { width: 100%; }
          to { width: 0%; }
        }
      `}</style>
    </div>
  )
}
