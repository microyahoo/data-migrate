import { useMemo, useState } from 'react'
import type { InsightRun } from '@/api/types'
import { ChevronDownIcon } from '@/components/shared/icons'
import { fmtBytes, fmtTime } from '@/lib/format'
import { cn } from '@/lib/utils'

type Range = 7 | 15 | 30 | 0 | 'custom'

const CHART_WIDTH = 960
const CHART_HEIGHT = 236
const PAD_LEFT = 68
const PAD_RIGHT = 68
const PAD_TOP = 16
const PAD_BOTTOM = 38
const TICKS = [0, 0.25, 0.5, 0.75, 1]

function axisBytes(value: number) {
  return value === 0 ? '0 B' : fmtBytes(value)
}

function shortTime(value: string) {
  const date = new Date(value)
  if (Number.isNaN(date.getTime())) return '—'
  return `${date.getMonth() + 1}/${date.getDate()} ${String(date.getHours()).padStart(2, '0')}:${String(date.getMinutes()).padStart(2, '0')}`
}

function dateStart(value: string) {
  const date = new Date(`${value}T00:00:00`)
  return date.getTime()
}

function dateEnd(value: string) {
  return dateStart(value) + 24 * 60 * 60 * 1000 - 1
}

export function InsightTrendChart({ runs, loading = false }: { runs?: InsightRun[]; loading?: boolean }) {
  const [expanded, setExpanded] = useState(false)
  const [range, setRange] = useState<Range>(7)
  const [from, setFrom] = useState('')
  const [to, setTo] = useState('')

  const allPoints = useMemo(() => {
    return (runs ?? [])
      .map((run) => ({
        runAt: run.run_at,
        bytes: Number(run.bytes_done ?? 0),
        files: Number(run.files_done ?? 0),
      }))
      .filter((point) => Number.isFinite(new Date(point.runAt).getTime()) && point.bytes >= 0 && point.files >= 0)
      .sort((left, right) => new Date(left.runAt).getTime() - new Date(right.runAt).getTime())
  }, [runs])

  const points = useMemo(() => {
    if (range === 0) return allPoints
    if (range === 'custom') {
      if (!from || !to) return []
      const start = dateStart(from)
      const end = dateEnd(to)
      if (!Number.isFinite(start) || !Number.isFinite(end) || start > end) return []
      return allPoints.filter((point) => {
        const timestamp = new Date(point.runAt).getTime()
        return timestamp >= start && timestamp <= end
      })
    }
    const cutoff = Date.now() - range * 24 * 60 * 60 * 1000
    return allPoints.filter((point) => new Date(point.runAt).getTime() >= cutoff)
  }, [allPoints, from, range, to])

  const maxBytes = Math.max(1, ...points.map((point) => point.bytes))
  const maxFiles = Math.max(1, ...points.map((point) => point.files))
  const innerWidth = CHART_WIDTH - PAD_LEFT - PAD_RIGHT
  const innerHeight = CHART_HEIGHT - PAD_TOP - PAD_BOTTOM
  const xOf = (index: number) => PAD_LEFT + (points.length <= 1 ? innerWidth / 2 : (index / (points.length - 1)) * innerWidth)
  const yOfBytes = (value: number) => PAD_TOP + innerHeight - (value / maxBytes) * innerHeight
  const yOfFiles = (value: number) => PAD_TOP + innerHeight - (value / maxFiles) * innerHeight
  const pathFor = (yOf: (point: { bytes: number; files: number }) => number) => points.map((point, index) => `${index === 0 ? 'M' : 'L'}${xOf(index)},${yOf(point)}`).join(' ')
  const bytePath = pathFor((point) => yOfBytes(point.bytes))
  const filePath = pathFor((point) => yOfFiles(point.files))
  const labelStep = Math.max(1, Math.ceil(points.length / 8))

  function selectRange(next: Range) {
    setRange(next)
    if (next !== 'custom') return
    if (!from && allPoints[0]) setFrom(allPoints[0].runAt.slice(0, 10))
    if (!to && allPoints.at(-1)) setTo(allPoints.at(-1)!.runAt.slice(0, 10))
  }

  return (
    <section className="overflow-hidden rounded-[var(--radius-card)] border border-border bg-card shadow-[var(--shadow-card)]">
      <button
        type="button"
        aria-expanded={expanded}
        onClick={() => setExpanded((value) => !value)}
        className="flex w-full items-center gap-2 px-4 py-3 text-left hover:bg-surface-sub"
      >
        <ChevronDownIcon size={15} className={cn('shrink-0 text-text-muted transition-transform', expanded && 'rotate-180')} />
        <span className="text-[14px] font-semibold text-text">历史趋势</span>
        <span className="ml-auto text-[11px] text-text-muted">{expanded ? '收起' : '查看趋势'}</span>
      </button>

      {expanded && <div className="border-t border-surface-sub p-3.5">
        <div className="flex flex-wrap items-center justify-between gap-2.5">
          <div className="flex items-center gap-3 text-[11px] text-text-muted">
            <span className="inline-flex items-center gap-1.5"><i className="h-0.5 w-3.5 rounded-full bg-brand" />容量</span>
            <span className="inline-flex items-center gap-1.5"><i className="h-0.5 w-3.5 rounded-full bg-teal" />文件数</span>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <div className="inline-flex overflow-hidden rounded-[var(--radius-control)] border border-border-strong text-[11px]">
              {([['7天', 7], ['15天', 15], ['30天', 30], ['全部', 0], ['自定义', 'custom']] as const).map(([label, value]) => (
                <button
                  key={label}
                  type="button"
                  onClick={() => selectRange(value)}
                  className={cn('border-r border-border-strong px-2 py-1.5 text-text-muted last:border-r-0 hover:bg-surface-sub', range === value && 'bg-info-bg font-semibold text-brand')}
                >
                  {label}
                </button>
              ))}
            </div>
            {range === 'custom' && (
              <div className="flex flex-wrap items-center gap-1.5 text-[11px] text-text-muted">
                <input aria-label="趋势开始日期" type="date" value={from} onChange={(event) => setFrom(event.target.value)} className="h-7 rounded-[var(--radius-control)] border border-border-strong px-1.5 text-[11px] text-text-sub" />
                <span>至</span>
                <input aria-label="趋势结束日期" type="date" value={to} onChange={(event) => setTo(event.target.value)} className="h-7 rounded-[var(--radius-control)] border border-border-strong px-1.5 text-[11px] text-text-sub" />
              </div>
            )}
          </div>
        </div>

        {loading ? (
          <div className="py-10 text-center text-[12px] text-text-muted">加载趋势数据…</div>
        ) : points.length === 0 ? (
          <div className="py-10 text-center text-[12px] text-text-muted">暂无历史趋势，完成一次洞察任务后将生成趋势</div>
        ) : (
          <div className="mt-2.5 w-full overflow-hidden rounded-[var(--radius-card)] border border-surface-sub bg-surface-sub p-1.5">
            <div className="relative w-full">
            <svg viewBox={`0 0 ${CHART_WIDTH} ${CHART_HEIGHT}`} preserveAspectRatio="none" className="block h-[236px] w-full" role="img" aria-label="洞察历史趋势图">
            {TICKS.map((ratio) => {
              const y = PAD_TOP + innerHeight - ratio * innerHeight
              return <line key={ratio} x1={PAD_LEFT} y1={y} x2={CHART_WIDTH - PAD_RIGHT} y2={y} stroke="var(--color-border)" strokeWidth="1" strokeDasharray={ratio === 0 ? undefined : '3 4'} />
            })}
            <line x1={PAD_LEFT} y1={PAD_TOP} x2={PAD_LEFT} y2={PAD_TOP + innerHeight} stroke="var(--color-border-strong)" strokeWidth="1" />
            <line x1={CHART_WIDTH - PAD_RIGHT} y1={PAD_TOP} x2={CHART_WIDTH - PAD_RIGHT} y2={PAD_TOP + innerHeight} stroke="var(--color-border-strong)" strokeWidth="1" />
            <path d={bytePath} fill="none" stroke="var(--color-brand)" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" />
            <path d={filePath} fill="none" stroke="var(--color-teal)" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" />
            {points.map((point, index) => (
              <g key={`${point.runAt}-${index}`}>
                <circle cx={xOf(index)} cy={yOfBytes(point.bytes)} r="3.25" fill="var(--color-brand)">
                  <title>{`${fmtBytes(point.bytes)} · ${fmtTime(point.runAt)} · 容量`}</title>
                </circle>
                <circle cx={xOf(index)} cy={yOfFiles(point.files)} r="3.25" fill="var(--color-teal)">
                  <title>{`${point.files.toLocaleString('zh-CN')} 文件 · ${fmtTime(point.runAt)} · 文件数`}</title>
                </circle>
              </g>
            ))}
            </svg>
            <div className="pointer-events-none absolute inset-0" aria-hidden="true">
              {TICKS.map((ratio) => {
                const y = PAD_TOP + innerHeight - ratio * innerHeight
                return (
                  <span key={`axis-${ratio}`}>
                    <span
                      className="absolute whitespace-nowrap text-[10px] font-medium leading-none text-brand-hover"
                      style={{ left: `${((PAD_LEFT - 7) / CHART_WIDTH) * 100}%`, top: `${(y / CHART_HEIGHT) * 100}%`, transform: 'translate(-100%, -50%)' }}
                    >
                      {axisBytes(maxBytes * ratio)}
                    </span>
                    <span
                      className="absolute whitespace-nowrap text-[10px] font-medium leading-none text-teal"
                      style={{ left: `${((CHART_WIDTH - PAD_RIGHT + 7) / CHART_WIDTH) * 100}%`, top: `${(y / CHART_HEIGHT) * 100}%`, transform: 'translateY(-50%)' }}
                    >
                      {Math.round(maxFiles * ratio).toLocaleString('zh-CN')}
                    </span>
                  </span>
                )
              })}
              {points.map((point, index) => (
                (index % labelStep === 0 || index === points.length - 1) && (
                  <span
                    key={`${point.runAt}-${index}`}
                    className="absolute whitespace-nowrap text-[9.5px] leading-none text-text-muted"
                    style={{ left: `${(xOf(index) / CHART_WIDTH) * 100}%`, top: `${((CHART_HEIGHT - 11) / CHART_HEIGHT) * 100}%`, transform: 'translate(-50%, -50%)' }}
                  >
                    {shortTime(point.runAt)}
                  </span>
                )
              ))}
            </div>
            </div>
          </div>
        )}
      </div>}
    </section>
  )
}
