import { useState } from 'react'

type RefreshButtonProps = {
  onClick?: () => void | Promise<void>
}

export function RefreshButton({ onClick }: RefreshButtonProps) {
  const [refreshing, setRefreshing] = useState(false)

  async function refresh() {
    if (refreshing) return
    setRefreshing(true)
    try {
      if (onClick) await onClick()
      else window.location.reload()
    } finally {
      setRefreshing(false)
    }
  }

  return (
    <button
      type="button"
      onClick={refresh}
      disabled={refreshing}
      className="inline-flex h-8 items-center gap-1.5 rounded-[var(--radius-control)] border border-border-strong bg-card px-3 text-[13px] font-medium text-text-sub hover:border-text-hint hover:bg-surface-sub disabled:cursor-wait disabled:opacity-60"
      title="刷新页面并重新加载数据"
    >
      {refreshing ? '↻ 刷新中…' : '↻ 刷新'}
    </button>
  )
}
