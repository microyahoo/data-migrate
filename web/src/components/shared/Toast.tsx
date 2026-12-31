import { create } from 'zustand'

interface ToastItem {
  id: number
  message: string
  tone: 'success' | 'error' | 'info' | 'warn'
}

interface ToastState {
  toasts: ToastItem[]
  push: (message: string, tone?: ToastItem['tone']) => void
  remove: (id: number) => void
}

let nextId = 1

export const useToastStore = create<ToastState>((set) => ({
  toasts: [],
  push(message, tone = 'info') {
    const id = nextId++
    set((s) => ({ toasts: [...s.toasts, { id, message, tone }] }))
    // Errors carry a reason and a next step, so they need longer than a status
    // blip: 3s is not enough to read a two-clause sentence and act on it.
    const ttl = tone === 'error' ? 8000 : 3000
    setTimeout(() => {
      set((s) => ({ toasts: s.toasts.filter((t) => t.id !== id) }))
    }, ttl)
  },
  remove(id) {
    set((s) => ({ toasts: s.toasts.filter((t) => t.id !== id) }))
  },
}))

export function toast(message: string, tone: ToastItem['tone'] = 'info') {
  useToastStore.getState().push(message, tone)
}

export function ToastViewport() {
  const toasts = useToastStore((s) => s.toasts)
  const toneClass: Record<string, string> = {
    success: 'bg-success-bg text-success-text',
    error: 'bg-danger-bg text-danger-text',
    info: 'bg-info-bg text-brand-hover',
    warn: 'bg-warn-bg text-warn',
  }
  return (
    <div className="fixed bottom-4 right-4 z-[100] flex flex-col gap-2">
      {toasts.map((t) => (
        <div key={t.id} className={`rounded-control border border-border-strong px-3 py-2 text-[13px] shadow-[0_12px_30px_-18px_rgba(23,43,77,0.5)] ${toneClass[t.tone]}`}>
          {t.message}
        </div>
      ))}
    </div>
  )
}
