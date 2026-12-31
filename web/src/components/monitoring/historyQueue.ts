import { ApiError } from '@/api/client'

export const historyPolicy = {
  retry: (attempt: number, error: Error) => error instanceof ApiError && error.status === 429 && (error.retryAfterMs ?? 0) <= 2147483647 && attempt < 2,
  retryDelay: (_attempt: number, error: Error) => error instanceof ApiError ? error.retryAfterMs ?? 2000 : 2000,
  staleTime: 30000,
  refetchOnWindowFocus: false,
  gcTime: 120000,
}

// Visible charts and their shared interface directory use the same page budget.
// Reserve the next slot before waking its waiter so refreshes cannot jump the queue.
export function createHistoryQueue(limit = 3) {
  let active = 0
  const pending = new Set<() => void>()

  async function acquire(signal: AbortSignal) {
    signal.throwIfAborted()
    if (active < limit) {
      active++
      return
    }
    await new Promise<void>((resolve, reject) => {
      const start = () => {
        signal.removeEventListener('abort', cancel)
        resolve()
      }
      const cancel = () => {
        pending.delete(start)
        reject(signal.reason)
      }
      pending.add(start)
      signal.addEventListener('abort', cancel, { once: true })
    })
  }

  return async function run<T>(signal: AbortSignal, fetch: () => Promise<T>): Promise<T> {
    await acquire(signal)
    try {
      signal.throwIfAborted()
      return await fetch()
    } finally {
      const next = pending.values().next().value
      if (next) {
        pending.delete(next)
        next()
      } else {
        active--
      }
    }
  }
}
