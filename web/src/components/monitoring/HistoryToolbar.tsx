import type { ReactNode } from 'react'
import { useQueryClient, type QueryKey } from '@tanstack/react-query'
import { RefreshButton } from '@/components/shared/RefreshButton'

type Props = {
  children: ReactNode
  queryKey: QueryKey
  refreshWindow?: boolean
}

export function HistoryToolbar({ children, queryKey, refreshWindow }: Props) {
  const client = useQueryClient()
  async function refresh() {
    if (refreshWindow) await client.refetchQueries({ queryKey: ['worker-history-window'], type: 'active' })
    await client.refetchQueries({ queryKey, type: 'active' })
  }

  return <div className="dm-history-controls">
    <div className="dm-history-filters">{children}</div>
    <RefreshButton onClick={refresh} />
  </div>
}
