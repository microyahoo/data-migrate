import { useEffect, useRef, useState } from 'react'
import { useSearchParams } from 'react-router-dom'
import { workerHistoryWindow } from '@/api/monitoring'

export type ChartWindow = { from: number; to: number }
export type ChartDialog = { window: ChartWindow; change: (window: ChartWindow) => void }

const inputTime = (seconds: number) => new Date((seconds + 8*3600)*1000).toISOString().slice(0,19)
type ResolveRange = (range: string, signal: AbortSignal) => Promise<ChartWindow>

export function ChartTimeControls({dialog, refresh, fetching, taskRange}: {
  dialog: ChartDialog
  refresh: () => Promise<unknown>
  fetching: boolean
  taskRange?: ResolveRange
}) {
  const [params] = useSearchParams()
  const [range, setRange] = useState(params.get('range') || (taskRange ? 'execution' : '1h'))
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const pending = useRef<AbortController | null>(null)
  useEffect(() => () => pending.current?.abort(), [])

  async function apply(choice: string, custom?: ChartWindow) {
    pending.current?.abort()
    const request = new AbortController()
    pending.current = request
    setBusy(true)
    setError('')
    try {
      const next = choice === 'custom' ? custom ?? dialog.window
        : await (taskRange ?? workerHistoryWindow)(choice, request.signal)
      if (request.signal.aborted) return
      if (!Number.isSafeInteger(next.from) || !Number.isSafeInteger(next.to) || next.from <= 0 || next.to <= next.from || next.to-next.from > 30*86400) {
        setError('请选择有交集且跨度不超过 30 天的时间范围。')
        return
      }
      if (next.from === dialog.window.from && next.to === dialog.window.to) await refresh()
      else dialog.change(next)
    } catch (err) {
      if (!request.signal.aborted) setError(err instanceof Error ? err.message : '读取时间范围失败')
    } finally {
      if (!request.signal.aborted) setBusy(false)
    }
  }

  return <div className="dm-history-controls dm-chart-time">
    <div className="dm-history-filters">
      <label>时间范围 <select value={range} disabled={busy} onChange={e => {
        const choice = e.target.value
        setRange(choice)
        setError('')
        if (choice !== 'custom') void apply(choice)
      }}>
        {taskRange && <option value="execution">本次执行</option>}
        {(taskRange ? ['1h','6h','24h','7d','30d'] : ['1h','6h','24h','7d']).map(key =>
          <option key={key} value={key}>近 {key}</option>)}
        <option value="custom">自定义</option>
      </select></label>
      {range === 'custom' && <form key={dialog.window.from+'/'+dialog.window.to} onSubmit={e => {
        e.preventDefault()
        const fields = new FormData(e.currentTarget)
        const read = (key: string) => Date.parse(fields.get(key)+'+08:00') / 1000
        void apply('custom', {from:read('from'), to:read('to')})
      }}>
        <input aria-label="开始时间" required type="datetime-local" step="1" name="from" defaultValue={inputTime(dialog.window.from)}/>
        <input aria-label="结束时间" required type="datetime-local" step="1" name="to" defaultValue={inputTime(dialog.window.to)}/>
        <button disabled={busy}>应用（北京时间）</button>
      </form>}
      {error && <span role="alert">{error}</span>}
    </div>
    <button type="button" disabled={busy || fetching} onClick={() => void apply(range)}>{busy || fetching ? '刷新中…' : '↻ 刷新'}</button>
  </div>
}
