import { useEffect, useRef, useState } from 'react'
import type { HistorySeries, MetricHistory } from '@/api/monitoring'

const colors = ['var(--color-brand)', 'var(--color-warn)', 'var(--color-teal)', 'var(--color-violet)', 'var(--color-failed)', 'var(--color-text-sub)']
const number = new Intl.NumberFormat('zh-CN', { maximumFractionDigits: 3 })
const stamp = new Intl.DateTimeFormat('zh-CN', { timeZone: 'Asia/Shanghai', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hourCycle: 'h23' })
const readingTime = new Intl.DateTimeFormat('zh-CN', { timeZone: 'Asia/Shanghai', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23' })
const hourMinute = new Intl.DateTimeFormat('zh-CN', { timeZone: 'Asia/Shanghai', hour: '2-digit', minute: '2-digit', hourCycle: 'h23' })
const display = (n: number | null) => n === null ? '' : number.format(n)

function continuousSegments(values:(number|null)[]) {
  const segments:[number,number][]=[]
  values.forEach((v,i)=>{
    if(v===null)return
    if(i===0||values[i-1]===null)segments.push([i,i])
    else segments[segments.length-1][1]=i
  })
  return segments
}

export function HistoryPlot({history, series, unit, title, selected, select, area=false, utilization=false}: {
  history: MetricHistory; series: HistorySeries[]; unit: string; title: string; area?: boolean; utilization?: boolean; selected: string | null; select: (name: string | null) => void
}) {
  const [hover, setHover] = useState<number | null>(null)
  const active = series.filter(line => !selected || line.name === selected)
  const valid = active.flatMap(line => line.values.filter(v => v !== null))
  const peak = utilization ? 100 : Math.max(0, ...valid) || 1
  const order = 10 ** Math.floor(Math.log10(peak / 3))
  const step = utilization ? 25 : ([1, 2, 5, 10].find(n => n * order >= peak / 3) ?? 10) * order
  const divisions = Math.ceil(peak / step)
  const max = divisions * step
  const hasSeries = series.length > 0
  const plot = useRef<SVGSVGElement>(null)
  const [{width, height}, setSize] = useState({width: 640, height: 218})
  useEffect(() => {
    const svg = plot.current
    if (!svg) return
    const observer = new ResizeObserver(([entry]) => {
      const {width, height} = entry.contentRect
      if (width && height) setSize({width, height})
    })
    observer.observe(svg)
    return () => observer.disconnect()
  }, [hasSeries])
  if (!hasSeries) return null
  const left = 44, right = width - 10, top = 12, bottom = height - 22
  const timestamp = (i: number) => Math.min(history.start + history.step * i, history.end)
  const duration = Math.max(1, history.end - history.start)
  const x = (i: number) => left + (right - left) * (timestamp(i) - history.start) / duration
  const y = (v: number) => bottom - (bottom - top) * Math.min(v, max) / max
  const tickCount = Math.min(history.points, width >= 460 ? 5 : 3)
  const tickFormat = duration < 86400 ? hourMinute : stamp
  const toggle = (name: string) => select(selected === name ? null : name)
  const point = hover === null ? null : Math.min(hover, history.points - 1)
  const errors = point === null ? undefined : history.error_routes?.[point]
  const readings = series.flatMap((line,index) => {
    const value = point === null ? null : line.values[point]
    if (value == null || (selected && line.name !== selected)) return []
    return [{name:line.name, value, color:colors[index % colors.length]}]
  })

  return <>
    <div className="dm-history-plot">
      <svg ref={plot} preserveAspectRatio="none" viewBox={`0 0 ${width} ${height}`} role="img" aria-label={title} tabIndex={0}
        onPointerMove={event => {
          const rect = event.currentTarget.getBoundingClientRect()
          const px = (event.clientX - rect.left) * width / rect.width
          const at = history.start + (px-left) / (right-left) * duration
          const last = history.points - 1
          setHover(last === 0 || at >= (timestamp(last-1) + history.end)/2
            ? last : Math.max(0, Math.round((at-history.start)/history.step)))
        }} onPointerLeave={() => setHover(null)} onBlur={() => setHover(null)}
        onKeyDown={event => {
          if (event.key === 'Escape') setHover(null)
          if (event.key === 'ArrowLeft' || event.key === 'ArrowRight') {
            event.preventDefault()
            setHover(Math.max(0, Math.min(history.points - 1, (point ?? 0) + (event.key === 'ArrowLeft' ? -1 : 1))))
          }
        }}>
        {Array.from({length:divisions+1}, (_, i) => {
          const value = i * step
          const label = value > 0 && (step < 0.001 || value >= 1e6) ? value.toExponential(0) : display(value)
          return <g key={i}>
            <line x1={left} x2={right} y1={y(value)} y2={y(value)} stroke="var(--color-border-strong)" strokeDasharray="3 4"/>
            <text textAnchor="end" x={left-5} y={y(value)+4}>{label}{utilization && '%'}</text>
          </g>
        })}
        {series.map((line, index) => {
          if (selected && selected !== line.name) return null
          const stroke = colors[index % colors.length]
          const path = line.values.map((v,i) => v === null ? '' : `${i && line.values[i-1] !== null ? 'L' : 'M'}${x(i)},${y(v)}`).join(' ')
          return <g key={line.name} onClick={() => toggle(line.name)}>
            {area && continuousSegments(line.values).map(([a,b])=><path key={a} fill={stroke} opacity={0.1}
              d={`M${x(a)},${bottom} `+line.values.slice(a,b+1).map((v,j)=>`L${x(a+j)},${y(v!)}`).join(' ')+` L${x(b)},${bottom}Z`}/>)}
            <path d={path} fill="none" stroke={stroke} strokeWidth="2" strokeDasharray={line.name === '容量' ? '5 3' : undefined}/>
            <path d={path} fill="none" stroke="transparent" strokeWidth="9" style={{cursor:'pointer'}}/>
            {line.values.map((v,i) => v !== null && line.values[i-1] == null && line.values[i+1] == null && <circle key={i} cx={x(i)} cy={y(v)} r="3" fill={stroke}/>)}
          </g>
        })}
        {Array.from({length:tickCount}, (_, tick) => {
          const i = Math.round(tick * (history.points-1) / Math.max(tickCount-1, 1))
          const anchor = tick === 0 ? 'start' : tick === tickCount-1 ? 'end' : 'middle'
          return <text key={i} x={x(i)} y={height-5} textAnchor={anchor}>{tickFormat.format(timestamp(i)*1000)}</text>
        })}
        {point !== null && readings.length > 0 && <g pointerEvents="none">
          <line x1={x(point)} x2={x(point)} y1={top} y2={bottom} stroke="var(--color-text-muted)" strokeDasharray="3 3"/>
          {readings.map(r=><circle key={r.name} cx={x(point)} cy={y(r.value)} r="4" fill={r.color} stroke="white" strokeWidth="1.5"/>)}
        </g>}
      </svg>
      {point !== null && readings.length > 0 && <output className={x(point)>Math.max(width/2,width-416) ? 'dm-reading-left' : undefined}>
        <span className="dm-reading-heading">{readingTime.format(timestamp(point)*1000)}
          {readings.length>1 && <span>{unit}</span>}
        </span>
        {readings.map(r=><span key={r.name} className="dm-reading-row">
          <span className="dm-reading-dot" style={{backgroundColor:r.color}}/>
          <span className="dm-reading-name">{r.name}</span>{' '}
          <strong>{display(r.value)}{readings.length===1 && unit && ' '+unit}</strong>
        </span>)}
        {errors && errors.items.length > 0 && readings[0].value > 0 && <span className="dm-reading-errors">
          <span className="dm-reading-heading">近 15 分钟 · 错误路由
            {errors.total > errors.items.length && <span>前 {errors.items.length} / 共 {errors.total} 条</span>}
          </span>
          {errors.items.map(item=><span key={item.route} className="dm-reading-row">
            <span>{item.route || '未知路由'}</span>
            <strong>{display(item.count)} 次</strong>
          </span>)}
        </span>}
      </output>}
    </div>
    {!!series.length && <table className="dm-history-legend" aria-label={title+'图例'}><thead><tr><th>序列{unit && ' · '+unit}</th><th>末点</th><th>采样点均值</th><th>采样点峰值</th></tr></thead>
      <tbody>{series.map((line,i) => {
        const values = line.values.filter(v => v !== null)
        return <tr key={line.name}><th><button type="button" aria-pressed={line.name === selected} onClick={()=>toggle(line.name)}>
          <i style={{background:colors[i % colors.length]}}/>{line.name}</button></th><td>{display(line.values.at(-1) ?? null)}</td>
          <td>{display(values.length ? values.reduce((a,b)=>a+b,0)/values.length : null)}</td><td>{display(values.length ? Math.max(...values) : null)}</td></tr>
      })}</tbody></table>}
  </>
}
