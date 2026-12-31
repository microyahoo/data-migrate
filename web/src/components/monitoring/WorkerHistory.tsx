import { useEffect, useRef, useState } from 'react'
import { keepPreviousData, useQuery } from '@tanstack/react-query'
import { useSearchParams } from 'react-router-dom'
import { sampledSeries, workerHistory, workerInterfaces, type MetricHistory, type WorkerPanel } from '@/api/monitoring'
import { ApiError } from '@/api/client'
import { useHistoryScope } from './useHistoryScope'
import { ChartTimeControls, type ChartWindow } from './ChartTimeControls'
import { CloseChartButton } from './Expandable'
import { HistoryPlot } from './HistoryPlot'
import { createHistoryQueue, historyPolicy } from './historyQueue'
import './history.css'

const backendHint = '时序查询失败，Server 启动时的 VictoriaMetrics 查询检查也未通过。请检查 monitoring.query_url、网络连通性和 MetricsQL 支持。'

const sampleTime = new Intl.DateTimeFormat('zh-CN', {
  timeZone: 'Asia/Shanghai', month: '2-digit', day: '2-digit', hour: '2-digit',
  minute: '2-digit', second: '2-digit', hourCycle: 'h23',
})

function WorkerChart({ panel, worker, from:pageFrom, to:pageTo, run, rangeWarning }: {
  panel: WorkerPanel; worker: string; from: number; to: number; run: ReturnType<typeof createHistoryQueue>; rangeWarning: string
}) {
  const host = useRef<HTMLElement>(null)
  const modal = useRef<HTMLDialogElement>(null)
  const [visible,setVisible] = useState(false)
  const [cardHeight, setCardHeight] = useState<number>()
  const [bounds,setBounds] = useState<ChartWindow | null>(null)
  const expanded = bounds !== null
  const {from,to} = bounds ?? {from:pageFrom,to:pageTo}
  const [params,setParams] = useSearchParams()
  const key = 'nic_'+panel.id
  const nic = panel.network ? params.get(key) || '' : ''
  const [selected,setSelected] = useState<string | null>(null)
  const [group,setGroup] = useState(0)

  useEffect(() => {
    if (!host.current) return
    const observer = new IntersectionObserver(([entry])=>setVisible(entry.isIntersecting), {rootMargin:'160px'})
    observer.observe(host.current)
    return () => observer.disconnect()
  }, [])
  const query = useQuery<MetricHistory>({
    ...historyPolicy,
    queryKey: ['worker-history', worker, panel.id, from, to, nic],
    enabled: visible || expanded,
    placeholderData: (data, previous) => previous?.queryKey[5] === nic ? data : undefined,
    queryFn: ({ signal }) => run(signal, () => workerHistory(worker, panel.id, from, to, nic, signal)),
  })
  const directory = useQuery({
    ...historyPolicy,
    queryKey: ['worker-history', worker, 'interfaces', from, to],
    placeholderData: keepPreviousData,
    enabled: panel.network && (visible || expanded),
    queryFn: ({ signal }) => run(signal, () => workerInterfaces(worker, from, to, signal)),
  })
  const chooseInterface = query.error instanceof ApiError && query.error.code === 'choose_worker_interface'
  const probeFailed = [query.error, directory.error].some(error => error instanceof ApiError && error.code === 'monitoring_probe_failed')
  const history = chooseInterface ? undefined : query.data
  const interfaces = Array.from(new Set([
    ...(nic ? [nic] : []), ...(directory.data?.interfaces ?? []),
    ...(history?.series.flatMap(line => line.interface ? [line.interface] : []) ?? []),
  ])).sort()
  const lines = sampledSeries(history)
  const page=Math.min(group,Math.max(0,Math.ceil(lines.length/6)-1))
  const shown=lines.slice(page*6,page*6+6)
  const content=<>
    {history?.last_sample != null && <p className="text-xs text-text-muted">
      本次查询所有序列的最近有效采样时间（北京时间） {sampleTime.format(history.last_sample * 1000)}
    </p>}
    {panel.network && <label>网卡 <select value={nic} onChange={event=>{
      const next=new URLSearchParams(params)
      if(event.target.value)next.set(key,event.target.value)
      else next.delete(key)
      setGroup(0);setSelected(null);setParams(next,{replace:true,preventScrollReset:true})
    }}><option value="">全部</option>{interfaces.map(id=><option key={id}>{id}</option>)}</select></label>}
    {panel.network && directory.isError && <p role="alert">网卡列表暂不可用 <button onClick={() => void directory.refetch()}>重试</button></p>}
    {panel.network && directory.data?.truncated && <small>网卡列表显示前 512 项</small>}
    {chooseInterface && <p className="dm-history-state">网卡数据量超限，请选择一张网卡查看。</p>}
    {query.isError && !chooseInterface && <p role="alert">指标暂不可用 <button onClick={()=>void query.refetch()}>重试</button></p>}
    {history ? <HistoryPlot history={history} series={shown} utilization={panel.id === 'cpu' || panel.id === 'memory' || panel.id === 'network-utilization'} unit={panel.unit} title={panel.title} selected={shown.some(s=>s.name===selected)?selected:null} select={setSelected}/> :
      !query.isError && <p className="dm-history-state">{visible?'正在读取采样…':'等待进入视口'}</p>}
    {lines.length>6 && <div className="dm-history-pager"><button disabled={!page} onClick={()=>setGroup(page-1)}>上一组</button>{page*6+1}–{page*6+shown.length} / {lines.length}<button disabled={page*6+6>=lines.length} onClick={()=>setGroup(page+1)}>下一组</button></div>}
  </>
  return <article ref={host} className="dm-history-card" data-probe-failed={probeFailed || undefined} style={{ minHeight: cardHeight }}>
    <header><div><h3>{panel.title}</h3><small>{panel.group}{panel.unit && ' · '+panel.unit}</small></div>
      <button aria-label={'放大'+panel.title} onClick={()=>{setBounds({from:pageFrom,to:pageTo});setCardHeight(host.current?.getBoundingClientRect().height);modal.current?.showModal()}}>
        <svg aria-hidden="true" width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2"><path d="M9 3H3v6m12-6h6v6M3 15v6h6m12-6v6h-6"/></svg>
      </button></header>
    {!expanded && content}
    <dialog className="dm-history-dialog" ref={modal} aria-label={panel.title} onClose={()=>{setBounds(null);setCardHeight(undefined)}}>
      {expanded && <><header><h3>{panel.title}{panel.unit && ' · '+panel.unit}</h3><CloseChartButton onClick={()=>modal.current?.close()}/></header>
        <ChartTimeControls dialog={{window:bounds,change:setBounds}} refresh={query.refetch} fetching={query.isFetching}/>
        {rangeWarning && <p role="alert">{rangeWarning}</p>}
        {probeFailed && <p role="alert">{backendHint}</p>}
        {content}</>}
    </dialog>
  </article>
}

export function WorkerHistory({worker, panels}: {worker: string; panels: WorkerPanel[]}) {
  const [run] = useState(() => createHistoryQueue())
  const { controls, ready, matching, groups, from, to, rangeWarning } = useHistoryScope(panels, ['worker-history', worker])
  return <section aria-label="工作节点监控" className="dm-history">{controls}
  <p role="alert" className="dm-history-backend-hint">{backendHint}</p>
  {ready && (!matching.length?<p>没有匹配的指标。</p>:groups.map(([id, label]) => {
    const items=matching.filter(p=>p.group_id===id)
    return !!items.length && <section key={id} aria-label={label}><h2>{label}</h2><div className="dm-history-grid">{items.map(p=><WorkerChart key={worker+'/'+p.id} worker={worker} panel={p} from={from} to={to} run={run} rangeWarning={rangeWarning}/>)}</div></section>
  }))}
  </section>
}
