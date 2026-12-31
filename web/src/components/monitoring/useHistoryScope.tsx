import { keepPreviousData, useQuery, type QueryKey } from '@tanstack/react-query'
import { useSearchParams } from 'react-router-dom'
import { workerHistoryWindow, type WorkerPanel } from '@/api/monitoring'
import { HistoryToolbar } from './HistoryToolbar'

const seconds: Record<string, number> = {'1h': 3600, '6h': 21600, '24h': 86400, '7d': 604800}
const minuteNow = () => Math.floor(Date.now()/60000)*60
const inputTime = (seconds: number) => new Date((seconds+8*3600)*1000).toJSON()?.slice(0,16) ?? ''

export function useHistoryScope<T extends Pick<WorkerPanel, 'group_id'|'group'|'title'>>(panels: T[], queryKey: QueryKey) {
  const [params,setParams]=useSearchParams()
  const requestedRange = params.get('range') || '1h'
  const range = requestedRange === 'custom' || Object.hasOwn(seconds, requestedRange) ? requestedRange : '1h'
  const requestedGroup = params.get('panel')
  const group = panels.find(p => p.group_id === requestedGroup || p.group === requestedGroup)?.group_id || ''
  const text=params.get('q') || ''
  const custom=range==='custom'
  const windowQuery = useQuery({
    queryKey: ['worker-history-window', range],
    queryFn: async ({ signal }) => ({...await workerHistoryWindow(range, signal), range}),
    placeholderData: keepPreviousData,
    enabled: !custom,
    refetchInterval: 60000,
  })
  const from = custom ? Number(params.get('from')) / 1000 : windowQuery.data?.from ?? 0
  const to = custom ? Number(params.get('to')) / 1000 : windowQuery.data?.to ?? 0
  const rangeWarning = !custom && windowQuery.isRefetchError ? '时间范围刷新失败，仍显示上次加载的时间范围。' : ''
  const valid = Number.isSafeInteger(from) && Number.isSafeInteger(to) && from > 0 && to > from &&
    to - from <= 30 * 86400
  const groups=Array.from(new Map(panels.map(p => [p.group_id, p.group])))
  function update(key:string,value:string){
    const next=new URLSearchParams(params)
    if(value)next.set(key,value)
    else next.delete(key)
    if(key==='range'){
      if(value==='custom'){next.set('from',String((from || minuteNow()-3600)*1000));next.set('to',String((to || minuteNow())*1000))}
      else {next.delete('from');next.delete('to')}
    }
    setParams(next,{replace:true,preventScrollReset:true})
  }
  const matching=panels.filter(p=>(!group||group===p.group_id)&&(p.group+p.title).toLowerCase().includes(text.trim().toLowerCase()))
  const ready = valid && (custom || !!windowQuery.data)
  const controls = <><HistoryToolbar queryKey={queryKey} refreshWindow>
    <label>时间范围 <select value={range} onChange={e=>update('range',e.target.value)}>{Object.keys(seconds).map(k=><option key={k} value={k}>近 {k}</option>)}<option value="custom">自定义</option></select></label>
    {custom && <form key={from+'/'+to} onSubmit={e=>{
      e.preventDefault()
      const data=new FormData(e.currentTarget),next=new URLSearchParams(params)
      for(const k of ['from','to'])next.set(k,String(Date.parse(String(data.get(k))+':00+08:00')))
      setParams(next,{replace:true})
    }}>
      <input aria-label="开始时间" type="datetime-local" required name="from" defaultValue={inputTime(valid?from:minuteNow()-3600)}/>
      <input aria-label="结束时间" type="datetime-local" required name="to" defaultValue={inputTime(valid?to:minuteNow())}/>
      <button>应用（北京时间）</button>
    </form>}
    <label>监控类型 <select value={group} onChange={e=>update('panel',e.target.value)}><option value="">全部</option>{groups.map(([id, label]) => <option key={id} value={id}>{label}</option>)}</select></label>
    <label>查找指标 <input type="search" value={text} onChange={e=>update('q',e.target.value)}/></label>
  </HistoryToolbar>
  {!custom && windowQuery.isError && <p role="alert">{rangeWarning || '无法读取服务端时间范围。'} <button onClick={() => void windowQuery.refetch()}>重试</button></p>}
  {!custom && !windowQuery.data ? windowQuery.isPending && <p>正在读取时间范围…</p>
    : !valid && <p role="alert">请选择最近采样时刻以前、跨度 30 天以内的有效起止时间。</p>}
  </>
  const rangeKey = custom ? from+'/'+to : windowQuery.data?.range ?? range
  return { controls, ready, matching, groups, group, text, rangeKey, from, to, rangeWarning }
}
