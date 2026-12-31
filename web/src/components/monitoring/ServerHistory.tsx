import { ChartTimeControls, type ChartDialog, type ChartWindow } from './ChartTimeControls'
import { Expandable } from './Expandable'
import { useEffect, useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { useSearchParams } from 'react-router-dom'
import { ApiError } from '@/api/client'
import { sampledSeries, serverMetrics, type HTTPStats, type MetricHistory, type RouteField, type RoutePage, type ServerDimension, type ServerPanel, type ServiceAvailability } from '@/api/monitoring'
import { HistoryPlot } from './HistoryPlot'
import { createHistoryQueue, historyPolicy } from './historyQueue'
import { useHistoryScope } from './useHistoryScope'
import './history.css'

type Run = ReturnType<typeof createHistoryQueue>
type Scope = { from: number; to: number; run: Run; rangeKey: string; ready: boolean }
const number = new Intl.NumberFormat('zh-CN', { maximumFractionDigits: 3 })
const display = (value?: number | null, unit = '') => value == null ? '' : number.format(value) + unit
const dimensions: Record<ServerDimension,string> = {route:'HTTP 路由', request_kind:'请求类型', method:'gRPC 方法', operation:'数据库操作'}
const routePanel: ServerPanel = {id:'routes', title:'HTTP 路由统计', group:'HTTP 请求', group_id:'http', unit:'', filters:['route','request_kind']}
const windowParams = ({ from, to }: ChartWindow) => new URLSearchParams({ from:String(from), to:String(to) })

function filters(params: URLSearchParams) {
  const copy = new URLSearchParams(params)
  copy.delete('from')
  copy.delete('to')
  return copy.toString()
}

function useServiceData<T>(view: Parameters<typeof serverMetrics>[0], params: URLSearchParams, run: Run, {retainData=false, enabled=true}={}) {
  const selection = filters(params)
  return useQuery({
    queryKey: ['service-monitor', view, selection, params.get('from'), params.get('to')],
    queryFn: ({ signal }) => run(signal, () => serverMetrics<T>(view, params, signal)),
    ...historyPolicy, enabled,
    // A rolling window should not unmount the chart or show another filter's data.
    placeholderData: (data, previous) => retainData && previous?.queryKey[2] === selection ? data : undefined,
    refetchInterval: view === 'availability' ? 15000 : false,
  })
}

function Failure({error, retry}: {error: Error | null; retry: ()=>void}) {
  if (!error) return null
  const message = error instanceof ApiError && error.status===400 ? '时间范围或筛选值无效，请调整筛选。' : error.message
  return <p role="alert">{message} <button onClick={retry}>重试</button></p>
}

function Filter({panel, dimension, scope}: {panel: ServerPanel; dimension: ServerDimension; scope:Scope}) {
  const [params,setParams] = useSearchParams()
  const key = panel.id+'_'+dimension
  const value=params.get(key) || ''
  const q=windowParams(scope)
  q.set('dimension',dimension)
  if (dimension==='operation') q.set('database',panel.id.startsWith('postgres-')?'postgres':'redis')
  const options=useServiceData<string[]>('options',q,scope.run,{retainData:true})
  function update(value:string) {
    setParams(prev=>{
      const next=new URLSearchParams(prev)
      if (value) next.set(key,value); else next.delete(key)
      return next
    },{replace:true,preventScrollReset:true})
  }
  const choices = options.data ?? []
  return <label>{dimensions[dimension]} <select aria-label={dimensions[dimension]} value={value} onChange={e=>update(e.target.value)}>
    <option value="">全部</option>{value && !choices.includes(value) && <option>{value}</option>}
    {choices.map(choice=><option key={choice}>{choice}</option>)}</select>
    <Failure error={options.error} retry={()=>void options.refetch()}/>
  </label>
}

function Trend({panel, scope, query, dialog}: {panel:ServerPanel; scope:Scope; query:URLSearchParams; dialog:ChartDialog|null}) {
  query.set('panel',panel.id)
  const data=useServiceData<MetricHistory>('history',query,scope.run,{retainData:true})
  const [page,setPage]=useState(0)
  const [selected,select]=useState<string|null>(null)
  const lines=sampledSeries(data.data)
  const current=Math.min(page,Math.max(0,Math.ceil(lines.length/6)-1))
  const shown=lines.slice(current*6,current*6+6)
  return <>{dialog && <ChartTimeControls dialog={dialog} refresh={data.refetch} fetching={data.isFetching}/>}
    <Failure error={data.error} retry={()=>void data.refetch()}/>
    {data.data ? <HistoryPlot history={data.data} series={shown} utilization={panel.id === 'cpu' || panel.id === 'memory'} selected={shown.some(s=>s.name===selected)?selected:null} select={select} title={panel.title} unit={panel.unit}/> :
      data.isPending && <p className="dm-history-state">正在读取采样…</p>}
    {lines.length>6 && <div className="dm-history-pager"><button disabled={!current} onClick={()=>setPage(current-1)}>上一组</button>
      {current*6+1}–{current*6+shown.length} / {lines.length}<button disabled={(current+1)*6>=lines.length} onClick={()=>setPage(current+1)}>下一组</button></div>}
  </>
}

const routeFields: [RouteField,string][]=[['qps','QPS'],['p95','P95 (ms)'],['errors','5xx (%)']]
function RoutesTable({scope, query, dialog}: {scope:Scope;query:URLSearchParams;dialog:ChartDialog|null}) {
  const [params,setParams]=useSearchParams()
  const sort=routeFields.find(([key])=>key===params.get('routes_sort'))?.[0] ?? 'p95'
  const asc=params.get('routes_order')==='asc'
  const selection=scope.rangeKey+'/'+filters(query)+'/'+sort+'/'+asc
  const [position,setPosition]=useState({selection,page:1})
  const page=position.selection===selection?position.page:1
  const setPage=(page:number)=>setPosition({selection,page})
  function sortBy(field:RouteField) {
    const next=new URLSearchParams(params)
    next.set('routes_sort',field)
    next.set('routes_order',field===sort && !asc?'asc':'desc')
    setParams(next,{replace:true,preventScrollReset:true})
  }
  const request=new URLSearchParams(query)
  request.set('sort',sort)
  request.set('order',asc?'asc':'desc')
  request.set('page',String(page))
  const result=useServiceData<RoutePage>('routes',request,scope.run,{retainData:true})
  const total=result.data?.total ?? 0
  const pages=Math.max(1,Math.ceil(total/10))
  if (result.data && !result.isPlaceholderData && page>pages) setPage(pages)
  return <>{dialog && <ChartTimeControls dialog={dialog} refresh={result.refetch} fetching={result.isFetching}/>}
    <Failure error={result.error} retry={()=>void result.refetch()}/>
    {result.isPending && <p>正在读取路由统计…</p>}
    {result.data && <><table className="dm-service-routes" aria-label="HTTP 路由统计"><thead><tr><th>路由</th>
      {routeFields.map(([key,title])=><th key={key} aria-sort={sort===key?(asc?'ascending':'descending'):undefined}>
        {title} <button aria-label={'按 '+title+(sort===key && !asc?' 升序':' 降序')+'排列'} onClick={()=>sortBy(key)}>{sort===key?(asc?'↑':'↓'):'↕'}</button>
      </th>)}</tr></thead><tbody>{result.data.items.map(row=><tr key={row.route}><th>{row.route}</th>
        {routeFields.map(([field])=><td key={field}>{row[field]==null?'—':number.format(row[field]!)}</td>)}</tr>)}</tbody></table>
      {(total>10 || page>1) && <div className="dm-history-pager"><button disabled={page===1} onClick={()=>setPage(page-1)}>上一页</button>
        {page} / {pages}<button disabled={page*10>=total} onClick={()=>setPage(page+1)}>下一页</button></div>}</>}
  </>
}

function PanelContent({panel,scope,dialog}: {panel:ServerPanel;scope:Scope;dialog:ChartDialog|null}) {
  const [params]=useSearchParams()
  const query=windowParams(scope)
  for(const dim of panel.filters ?? []) {
    const value=params.get(panel.id+'_'+dim)
    if(value)query.set(dim,value)
  }
  return <>{!!panel.filters?.length && <div className="dm-service-filters">{panel.filters.map(dim=><Filter key={dim} panel={panel} dimension={dim} scope={scope}/>)}</div>}
    {panel.id==='routes'?<RoutesTable scope={scope} query={query} dialog={dialog}/>:<Trend panel={panel} scope={scope} query={query} dialog={dialog}/>}</>
}

function ServiceCard({panel,scope}: {panel:ServerPanel;scope:Scope}) {
  const host=useRef<HTMLElement>(null)
  const [visible,setVisible]=useState(false)
  useEffect(()=>{
    if(!host.current)return
    const observer=new IntersectionObserver(([entry])=>setVisible(entry.isIntersecting || !!host.current?.querySelector('dialog:modal')),{rootMargin:'160px'})
    observer.observe(host.current)
    return ()=>observer.disconnect()
  },[])
  return <article className="dm-history-card dm-service-card" ref={host}>
    <Expandable window={scope} title={panel.title} subtitle={[panel.group,panel.unit].filter(Boolean).join(' · ')}>
      {dialog => visible || dialog ? <PanelContent panel={panel} dialog={dialog} scope={dialog ? {...scope,...dialog.window} : scope}/> : <p className="dm-history-state">等待进入视口</p>}
    </Expandable>
  </article>
}

// Only label the primary as current while its observation is fresh.
function useFreshUntil(expiresAt: number | undefined, evaluatedAt: number | undefined, receivedAt: number) {
  const deadline = expiresAt == null || evaluatedAt == null ? 0 : receivedAt + 1000 * (expiresAt - evaluatedAt)
  const [,refresh] = useState(0)
  useEffect(() => {
    const remaining = deadline - Date.now()
    if (remaining <= 0) return
    const timer = window.setTimeout(() => refresh(n => n+1), remaining)
    return () => window.clearTimeout(timer)
  }, [deadline])
  return Date.now() < deadline
}

// Keep the value and its metadata from the same response across missed polls.
function useLastSample<T>(sample: T | undefined, source = '') {
  const [last, setLast] = useState({sample, source})
  if (last.source !== source || (sample !== undefined && sample !== last.sample)) {
    setLast({sample, source})
    return sample
  }
  return last.sample
}

function Summary({scope,processMode}: {scope:Scope; processMode:boolean}) {
  const {rangeKey}=scope
  const current=useServiceData<ServiceAvailability>('availability',new URLSearchParams(),scope.run)
  const http=useServiceData<HTTPStats>('http',windowParams(scope),scope.run,{enabled:scope.ready})
  const v=current.data?.values, h=http.data
  const evaluatedAt=current.data?.evaluated_at
  const primaryFresh=useFreshUntil(current.data?.primary_expires_at,evaluatedAt,current.dataUpdatedAt)
  const primary=useLastSample(current.data?.primary)
  const cpu=useLastSample(v?.cpu != null && v.cpu_time != null ? v : undefined,primary)
  const memory=useLastSample(v?.memory != null && v.memory_time != null ? v : undefined,primary)
  const cores=useLastSample(v?.cpu_cores,primary)
  const rss=useLastSample(v?.rss_mib,primary)
  const sse=useLastSample(v?.sse,primary)
  const qps=useLastSample(h?.qps != null ? h : undefined,rangeKey)
  const failures=useLastSample(h?.count===0 || h?.error_percent!=null ? h : undefined,rangeKey)
  const latency=useLastSample(h?.count===0 || h?.p95!=null ? h : undefined,rangeKey)
  const item=(label:string,value:string,detail?:string,hint?:string)=>(
    <div>
      <dt title={hint}>{label}</dt><dd title={value}>{value}</dd>{detail && <small>{detail}</small>}
    </div>
  )
  return <section aria-label="服务运行摘要">
    <dl className="dm-service-summary">
      {item('当前主副本',primaryFresh ? current.data?.primary ?? '' : primary ? '尚未确认' : '')}
      {processMode ? item('进程 CPU',display(cores,' 核')) : item('CPU 使用率',display(cpu?.cpu,'%'),undefined,'占 CPU Limit')}
      {processMode ? item('进程常驻内存',display(rss,' MiB')) : item('内存使用率',display(memory?.memory,'%'),undefined,'工作集占内存 Limit')}
      {item('平均 QPS',display(qps?.qps))}
      {item('HTTP 5xx',failures?.count===0?'无请求':display(failures?.error_percent,'%'),failures?.count ? display(failures.errors)+' 次 / '+display(failures.count)+' 次请求' : '')}
      {item('请求延迟 P95',latency?.count===0?'无请求':display(latency?.p95,' ms'))}
      {item('SSE 事件订阅连接数',display(sse,' 个'),undefined,'当前主副本的事件订阅连接数，同一用户可以建立多个连接')}
    </dl>
    <Failure error={current.error} retry={()=>void current.refetch()}/>
    <Failure error={http.error} retry={()=>void http.refetch()}/>
  </section>
}

export function ServerHistory({panels,processMode=false}: {panels:ServerPanel[]; processMode?:boolean}) {
  const [run]=useState(()=>createHistoryQueue())
  const {controls,ready,matching,groups,rangeKey,from,to}=useHistoryScope([...panels,routePanel], ['service-monitor'])
  const scope={from,to,run,ready,rangeKey}
  return <section aria-label="服务监控" className="dm-history dm-service">
    <h1 className="dm-service-heading">服务监控</h1>
    {controls}
    <Summary scope={scope} processMode={processMode}/>
    {ready && <>
      {!matching.length && <p>没有匹配的指标。</p>}
      {!!matching.length && <h2>指标趋势</h2>}
      {groups.map(([id,label])=>{
        const items=matching.filter(p=>p.group_id===id)
        return items.length>0 && <section key={id} aria-label={label}><h3 className="dm-service-group">{label}</h3>
          <div className="dm-history-grid">{items.map(p=><ServiceCard key={p.id} panel={p} scope={scope}/>)}</div></section>
      })}</>}
  </section>
}
