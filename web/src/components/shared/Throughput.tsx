import { useEffect, useState } from 'react'
import { useProgressStore } from '@/stores/progress'
import { fmtDuration, fmtSpeed } from '@/lib/format'

type Sample = { time: number; speed: number | null; count: number }

// Only count new reports from the tasks shown on screen, once per interval.
// Gaps are unknown samples, not zero throughput.
export function Throughput({ taskIds, remaining }: { taskIds: string[]; remaining?: number | null }) {
  // The parent keys this chart by task membership. Progress-only refetches
  // must not restart the sampling timer or clear an unfinished interval.
  const [ids] = useState(taskIds)
  const [samples, setSamples] = useState<Sample[]>([])
  useEffect(() => {
    if (!ids.length) return
    const speeds = new Map<string, number>()
    const unsubscribe = useProgressStore.subscribe((next, prev) => {
      for (const id of ids) {
        const update = next.progress[id]
        if (update === prev.progress[id]) continue
        if (update && Number.isFinite(update.speed) && update.speed >= 0) speeds.set(id, update.speed)
        else speeds.delete(id)
      }
    })
    const timer = window.setInterval(() => {
      const time = Date.now()
      const speed = speeds.size ? [...speeds.values()].reduce((a, b) => a + b, 0) : null
      const sample = { time, speed, count: speeds.size }
      speeds.clear()
      setSamples(old => [...old.filter(item => time - item.time < 300_000), sample])
    }, 5000)
    return () => { unsubscribe(); window.clearInterval(timer) }
  }, [ids])

  const latest = samples.at(-1)
  const values = samples.flatMap(item => item.speed === null ? [] : [item.speed])
  const peak = Math.max(0, ...values)
  const average = values.length ? values.reduce((a, b) => a + b, 0) / values.length : null
  const speedLabel = (value: number) => fmtSpeed(value) || '0 B/s'
  if (remaining !== undefined) {
    const eta = remaining != null && latest?.speed ? fmtDuration(remaining * 1000 / latest.speed) : '—'
    const points = samples.map(item => item.speed == null ? null : {
      x: 299 - (latest!.time - item.time) / 1000,
      y: 57 - item.speed / Math.max(1, peak) * 54,
    })
    return (
      <section aria-label="传输速率趋势" className="mt-4 rounded-lg bg-surface-sub p-3">
        <div className="flex justify-between text-xs text-text-muted">
          <span>近 5 分钟 · 每 5 秒采样</span>
          <span>预计剩余 {eta}</span>
        </div>
        {values.length > 0 && (
          <svg className="my-2 h-16 w-full border-b border-border" viewBox="0 0 300 60" preserveAspectRatio="none" aria-hidden="true">
            {points.map((point, i) => {
              if (!point) return null
              const prev = points[i - 1]
              return <g key={samples[i].time} className="text-brand">
                <title>{new Date(samples[i].time).toLocaleTimeString()} · {speedLabel(samples[i].speed!)}</title>
                {prev && <line x1={prev.x} y1={prev.y} x2={point.x} y2={point.y} stroke="currentColor" strokeWidth="2" vectorEffect="non-scaling-stroke" />}
                <circle cx={point.x} cy={point.y} r="1.5" fill="currentColor" />
              </g>
            })}
          </svg>
        )}
        <div className="mt-2 flex flex-wrap justify-between gap-2 text-xs tabular-nums">
          <strong className="text-brand">当前 {latest?.speed == null ? '等待上报' : speedLabel(latest.speed)}</strong>
          <span>平均 {average == null ? '—' : speedLabel(average)}</span>
          <span>峰值 {values.length ? speedLabel(peak) : '—'}</span>
        </div>
      </section>
    )
  }
  return (
    <div className="mt-3 rounded-lg bg-surface-sub p-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <span className="text-sm font-medium">同步速率合计</span>
        <strong className="text-lg text-brand">{latest?.speed == null ? '等待上报' : speedLabel(latest.speed)}</strong>
      </div>
      {latest && samples.some(sample => sample.speed !== null) && (
        <div className="relative my-3 h-20 border-b border-border-strong" aria-label="同步速率趋势">
          {samples.map(sample => sample.speed !== null && (
            <div key={sample.time} className="absolute bottom-0 w-[1.35%] rounded-t-sm bg-brand/75 hover:bg-brand"
              title={new Date(sample.time).toLocaleTimeString() + ' · ' + speedLabel(sample.speed) + ' · ' + sample.count + ' 个任务'}
              style={{ right: (latest.time - sample.time) / 3000 + '%', height: Math.max(2, sample.speed / Math.max(1, peak) * 100) + '%' }} />
          ))}
        </div>
      )}
      <p className="mt-1 text-xs text-text-muted">仅统计上方任务 · 每 5 秒采样 · 保留最近 5 分钟 · 本次上报 {latest?.count ?? 0}/{ids.length}</p>
    </div>
  )
}
