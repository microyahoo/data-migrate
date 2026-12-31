import { useState } from 'react'
import { keepPreviousData, useQuery } from '@tanstack/react-query'
import { useSearchParams } from 'react-router-dom'
import { sampledSeries, taskMonitorData, type MetricHistory } from '@/api/monitoring'
import type { Task } from '@/api/types'
import { fmtBytes, fmtDuration, fmtTime } from '@/lib/format'
import { createHistoryQueue, historyPolicy } from './historyQueue'
import { HistoryToolbar } from './HistoryToolbar'
import { HistoryPlot } from './HistoryPlot'
import { ChartTimeControls, type ChartDialog } from './ChartTimeControls'
import { Expandable } from './Expandable'
import './history.css'

type Run = { id:string; current:boolean; number:number; started?:string; finished?:string; queued?:string; observed?:string; final_bytes?:number }
type WindowData = {run:Run|null; from:number; to:number; now:number; refresh?:boolean}
type Attempt = {shard:string; attempt:string; worker:string}
type Directory = {items:Attempt[]; total:number}
type Event = Attempt & {at:string; kind:string}
type Scope = {id:string; subject:string; share:string; queue:ReturnType<typeof createHistoryQueue>}
type Query = Record<string,string>
const titles = {'task-speed':'任务传输速度','task-bytes':'任务累计传输','shard-speed':'分片传输速度','shard-bytes':'分片累计传输'}
const ranges = {'execution':'本次执行','1h':'近 1h','6h':'近 6h','24h':'近 24h','7d':'近 7d','30d':'近 30d','custom':'自定义'}
const eventNames:Record<string,string> = {assigned:'分配',started:'开始运行',succeeded:'成功',failed:'失败',canceled:'取消',interrupted:'中断'}
const localInput = (seconds:number) => new Date((seconds+8*3600)*1000).toJSON()?.slice(0,19) ?? ''
const stamp = (s:string) => Date.parse(s)/1000
const duration = (end:number,start?:string) => start && end>=stamp(start) ? fmtDuration((end-stamp(start))*1000) : '未知'

function useData<T>(scope:Scope,view:string,args:Query,attempts:string[]=[],enabled=true,retainData=false) {
  const params = new URLSearchParams({view,...args})
  if (scope.share) params.set('share',scope.share)
  attempts.forEach(id=>params.append('attempt',id))
  return useQuery({
    queryKey:['task-monitor',scope.subject,scope.id,view,params.toString()],
    queryFn:({signal})=>scope.queue(signal,()=>taskMonitorData<T>(scope.id,params,signal)),
    enabled,...historyPolicy,placeholderData:retainData ? keepPreviousData : undefined,
  })
}

function ErrorLine({error,retry}:{error:Error|null;retry:()=>void}) {
  return error && <p role="alert">{error.message} <button onClick={retry}>重试</button></p>
}

type TaskChartProps = {
  scope: Scope; window: Query; panel: keyof typeof titles
  attempts?: {ids:string[]; page:number; filter:Query}
}

function Chart(props: TaskChartProps) {
  const {panel, window} = props
  return <article className="dm-history-card"><Expandable title={titles[panel]} subtitle={panel.endsWith('bytes')?'GiB':'MiB/s'}
    window={{from:Number(window.from),to:Number(window.to)}}>
    {dialog => <TaskPlot key={props.scope.subject+"/"+props.scope.id+"/"+window.execution} {...props} dialog={dialog}/>}
  </Expandable></article>
}

function TaskPlot({scope, window, panel, attempts, dialog}: TaskChartProps & {dialog: ChartDialog|null}) {
  const bounds = dialog ? {...window,from:String(dialog.window.from),to:String(dialog.window.to)} : window
  // Follow the inline page until expanded, then keep the dialog's own window and page.
  const inlinePage = attempts?.page ?? 1
  const [page,setPage] = useState(inlinePage)
  if (!dialog && page !== inlinePage) setPage(inlinePage)
  const separateDirectory = !!dialog && !!attempts
  const directory = useData<Directory>(scope,'attempts',{...bounds,...attempts?.filter,page:String(page)},[],separateDirectory)
  const pages = Math.max(1,Math.ceil((directory.data?.total ?? 0)/6))
  if (separateDirectory && directory.data && page > pages) setPage(pages)
  const ids = separateDirectory ? directory.data?.items.map(item=>item.attempt) ?? [] : attempts?.ids
  const enabled = !ids || ids.length > 0
  const query = useData<MetricHistory>(scope,'history',{...bounds,panel},ids,enabled,!!dialog || !attempts)
  const [selected,select] = useState<string|null>(null)
  const loadingDirectory = separateDirectory && directory.isPending
  const data = enabled || loadingDirectory ? query.data : undefined
  const lines = sampledSeries(data)
  return <>
    {dialog && <ChartTimeControls dialog={dialog} fetching={loadingDirectory || query.isFetching}
      taskRange={(range,signal)=>taskMonitorData<WindowData>(scope.id,windowParams(range,window.execution,scope.share),signal)}
      refresh={async ()=>{ if (enabled) await query.refetch(); else if (separateDirectory) await directory.refetch() }}/>}
    {separateDirectory && <ErrorLine error={directory.error} retry={()=>void directory.refetch()}/>}
    {separateDirectory && directory.data && <PageButtons page={page} more={page<pages} set={setPage}/>}
    <ErrorLine error={enabled?query.error:null} retry={()=>void query.refetch()}/>
    {data ? <HistoryPlot history={data} series={lines} selected={lines.some(s=>s.name===selected)?selected:null}
      select={select} title={titles[panel]} unit={panel.endsWith('bytes')?'GiB':'MiB/s'} area={panel.endsWith('bytes')}/> :
      enabled && !query.error && <p className="dm-history-state">正在读取采样…</p>}
  </>
}

function PageButtons({page,more,set}:{page:number;more:boolean;set:(n:number)=>void}) {
  return (page>1 || more) && <div className="dm-history-pager"><button disabled={page===1} onClick={()=>set(page-1)}>上一页</button>
    第 {page} 页<button disabled={!more} onClick={()=>set(page+1)}>下一页</button></div>
}

function Dimension({scope,window,dimension,other,value,change}:{scope:Scope;window:Query;dimension:'shard'|'worker';other:string;value:string;change:(s:string)=>void}) {
  const [page,setPage]=useState(1)
  const key=dimension==='shard'?'worker':'shard'
  const query=useData<Directory>(scope,'attempts',{...window,dimension:dimension+'_id',[key]:other,page:String(page)})
  const label=dimension==='shard'?'分片':'工作节点'
  const options=(query.data?.items??[]).map(a=>a[dimension])
  return <div><label>{label} <select value={value} onChange={e=>change(e.target.value)}>
    <option value="">全部</option>{value && !options.includes(value) && <option>{value}</option>}
    {options.map(id=><option key={id}>{id}</option>)}</select></label>
    <PageButtons page={page} set={setPage} more={page*50<(query.data?.total??0)}/>
    <ErrorLine error={query.error} retry={()=>void query.refetch()}/></div>
}

function Shards({scope,window,shard,worker,change}:{scope:Scope;window:Query;shard:string;worker:string;change:(key:string,value:string)=>void}) {
  const [page,setPage]=useState(1)
  const query=useData<Directory>(scope,'attempts',{...window,shard,worker,page:String(page)})
  const ids=(query.data?.items??[]).map(a=>a.attempt)
  return <section><h2>分片传输趋势</h2><div className="dm-history-controls">
    <Dimension key={'shard'+worker} scope={scope} window={window} dimension="shard" other={worker} value={shard} change={v=>change('shard',v)}/>
    <Dimension key={'worker'+shard} scope={scope} window={window} dimension="worker" other={shard} value={worker} change={v=>change('worker',v)}/>
    {query.data && <small>{query.data.total? `显示 ${(page-1)*6+1}–${(page-1)*6+ids.length} / ${query.data.total} 条尝试`:'该时段无匹配尝试'}</small>}
    <PageButtons page={page} more={page*6<(query.data?.total??0)} set={setPage}/>
  </div><ErrorLine error={query.error} retry={()=>void query.refetch()}/>
    <div className="dm-history-grid">{(['shard-speed','shard-bytes'] as const).map(panel=>
      <Chart key={panel} panel={panel} scope={scope} window={window} attempts={{ids,page,filter:{shard,worker}}}/>)}</div></section>
}

function Events({scope,window}:{scope:Scope;window:Query}) {
  const [page,set]=useState(1)
  const query=useData<{items:Event[];more:boolean}>(scope,'events',{...window,page:String(page)})
  return <section><h2>传输事件</h2><ErrorLine error={query.error} retry={()=>void query.refetch()}/>
    {query.data && (query.data.items.length ? <table className="dm-task-events"><thead><tr>{['时间','事件','分片','尝试','工作节点'].map(x=><th key={x}>{x}</th>)}</tr></thead>
      <tbody>{query.data.items.map(e=><tr key={e.at+e.kind+e.attempt}><td>{fmtTime(e.at)}</td><td>{eventNames[e.kind]??e.kind}</td><td>{e.shard}</td><td>{e.attempt}</td><td>{e.worker}</td></tr>)}</tbody></table> : <p>该时段暂无已记录的传输事件。</p>)}
    <PageButtons page={page} more={!!query.data?.more} set={set}/></section>
}

function windowParams(range:string,execution:string,share:string) {
  const params=new URLSearchParams({view:'window',range})
  if(execution)params.set('execution',execution)
  if(share)params.set('share',share)
  return params
}

export function TaskHistory({task,subject}:{task:Task;subject:string}) {
  const [queue]=useState(()=>createHistoryQueue())
  const [params,setParams]=useSearchParams()
  const share=params.get('share')||''
  const scope={queue,id:task.id,subject,share}
  const execution=params.get('execution')||''
  const range=params.get('range')||'execution'
  const [page,setPage]=useState(1)
  const runs=useData<{items:Run[];more:boolean}>(scope,'runs',{page:String(page)})
  const config=windowParams(range,execution,share)
  if(range==='custom')for(const k of ['from','to'])config.set(k,String(Number(params.get(k))/1000))
  const windowKey=['task-monitor',subject,task.id,'window',execution,task.last_run_at,task.status]
  const win=useQuery<WindowData>({
    queryKey:[...windowKey,config.toString()],
    placeholderData:(data, previous)=>windowKey.every((v,i)=>previous?.queryKey[i]===v) ? data : undefined,
    queryFn:({signal})=>taskMonitorData<WindowData>(task.id,config,signal),
    ...historyPolicy,refetchInterval:q=>(q.state.data?.refresh ?? !q.state.data?.run?.finished) ? 60000 : false,
  })
  const w=win.data,run=w?.run
  const finalBytes=run?.final_bytes
  const [customFrom,customTo]=['from','to'].map((k,i)=>Number(params.get(k))/1000 || (i?w?.to:w?.from) || (i?Date.now()/1000:Date.now()/1000-3600))
  function update(key:string,value:string) {
    const next=new URLSearchParams(params)
    if(value)next.set(key,value);else next.delete(key)
    if(key==='range' && value==='custom'){
      next.set('from',String(Math.floor(customFrom)*1000));next.set('to',String(Math.floor(customTo)*1000))
    }
    if(key==='execution'){for(const k of ['from','to','range','shard','worker'])next.delete(k)}
    setParams(next,{replace:true,preventScrollReset:true})
  }
  const bounds=run&&w && w.to>w.from ? {execution:run.id,from:String(w.from),to:String(w.to)} : null
  const selectedRuns=runs.data?.items??[]
  return <section aria-label="任务监控" className="dm-history">
    <HistoryToolbar queryKey={['task-monitor',subject,task.id]}>
      <label>时间范围 <select value={range} onChange={e=>update('range',e.target.value)}>{Object.entries(ranges).map(([v,label])=><option key={v} value={v}>{label}</option>)}</select></label>
      {range==='custom'&&<form key={customFrom+'/'+customTo} onSubmit={e=>{
        e.preventDefault();const fields=new FormData(e.currentTarget),next=new URLSearchParams(params)
        for(const k of ['from','to'])next.set(k,String(Date.parse(fields.get(k)+'+08:00')))
        setParams(next,{replace:true})
      }}><input required aria-label="开始时间" type="datetime-local" step="1" name="from" defaultValue={localInput(customFrom)}/>
        <input required aria-label="结束时间" type="datetime-local" step="1" name="to" defaultValue={localInput(customTo)}/><button>应用（北京时间）</button></form>}
      <label>执行 <select value={execution} onChange={e=>update('execution',e.target.value)}><option value="">本次执行</option>
        {execution&&!selectedRuns.some(r=>r.id===execution)&&<option value={execution}>已选历史执行</option>}
        {selectedRuns.map(r=><option key={r.id} value={r.id}>{r.started?fmtTime(r.started):r.id}</option>)}</select></label>
      <PageButtons page={page} more={!!runs.data?.more} set={setPage}/>
    </HistoryToolbar>
    <ErrorLine error={runs.error} retry={()=>void runs.refetch()}/><ErrorLine error={win.error} retry={()=>void win.refetch()}/>
    {win.isPending && <p>正在读取执行记录…</p>}
    {w && <p className="dm-task-timing">{run?.number ? `第 ${run.number} 次执行 · ` : ''}
      调度耗时 {run?.queued && stamp(run.queued)>w.now?'等待预约时间':duration(run?.started?stamp(run.started):run?.observed?NaN:w.now,run?.queued)}
      {' · '}运行耗时 {duration(run?.finished?stamp(run.finished):w.now,run?.started)}
      {finalBytes!=null && <> · 最终传输量 {finalBytes===0?'0 B':fmtBytes(finalBytes)}</>}
      {bounds && range==='execution' && (run?.started || run?.observed) && w.from>Math.ceil(stamp((run.started || run.observed)!)) && ' · 显示最近 30 天'}
      {bounds && <> · {fmtTime(new Date(w.from*1000).toISOString())} 至 {fmtTime(new Date(w.to*1000).toISOString())}</>}</p>}
    {w && !bounds && <p>{w.to>0 && w.from===w.to ? '该时段尚无可绘制的采样区间。' : run?.observed?'所选时段与可观测执行时间没有交集。':'本次执行暂无观测记录。'}</p>}
    {bounds && <><section><h2>任务传输趋势</h2><div className="dm-history-grid">
      <Chart scope={scope} window={bounds} panel="task-speed"/><Chart scope={scope} window={bounds} panel="task-bytes"/>
    </div></section>
    <Shards key={[bounds.execution,range,params.get('from'),params.get('to'),params.get('shard'),params.get('worker')].join('/')}
      scope={scope} window={bounds} shard={params.get('shard')||''} worker={params.get('worker')||''} change={update}/>
    <Events key={[bounds.execution,range,params.get('from'),params.get('to')].join('/')} scope={scope} window={bounds}/></>}
  </section>
}
