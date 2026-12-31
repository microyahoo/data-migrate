import { useState } from 'react'
import { useQueries, useQuery } from '@tanstack/react-query'
import { Link } from 'react-router-dom'
import { getTaskFacets, listTaskPage } from '@/api/tasks'
import { listInsightTasks } from '@/api/manifests'
import { listWorkers } from '@/api/workers'
import { connected } from '@/lib/workerState'
import type { Task } from '@/api/types'
import { SyncIcon, WorkerIcon } from '@/components/layout/icons'
import { Card } from '@/components/ui/Card'
import { RefreshButton } from '@/components/shared/RefreshButton'
import { Throughput } from '@/components/shared/Throughput'
import { fmtTime } from '@/lib/format'
import { useProgressStore } from '@/stores/progress'
import { useAuthStore } from '@/stores/auth'

const categories = [
  { type: 'sync', name: '数据同步', path: '/tasks' },
  { type: 'landing', name: '数据归档', path: '/landing' },
  { type: 'warmup', name: '数据预热', path: '/warmup' },
  { type: 'insight', name: '数据洞察', path: '/insight' },
]

const phases = [
  ['running', '运行中', 'bg-brand'],
  ['scanning', '扫描中', 'bg-violet-500'],
  ['waiting', '等待中', 'bg-amber-500'],
  ['completed', '已完成', 'bg-emerald-500'],
  ['failed', '失败或取消', 'bg-rose-500'],
] as const

function OverviewEmpty({ kind }: { kind: 'sync' | 'worker' }) {
  const sync = kind === 'sync'
  return (
    <div className="flex h-full min-h-32 flex-col items-center justify-center gap-2 text-center">
      <span className="mb-1 grid size-10 place-items-center rounded-full bg-surface-sub text-brand">
        {sync ? <SyncIcon /> : <WorkerIcon />}
      </span>
      <p className="text-sm font-medium text-text-sub">{sync ? '暂无运行中的同步任务' : '暂无工作节点'}</p>
      <p className="text-xs text-text-muted">{sync ? '任务开始后，可在这里查看进度和同步速率' : '节点接入后，可在这里查看健康状态'}</p>
    </div>
  )
}

function RunningTask({ task }: { task: Task }) {
  const live = useProgressStore(state => state.progress[task.id])
  const pct = Math.min(100, Math.max(0, live?.pct ?? task.progress_pct ?? 0))
  return (
    <Link to={'/task/' + encodeURIComponent(task.id)} className="grid grid-cols-[minmax(0,1fr)_30%_4rem] items-center gap-3 border-b border-border py-3 text-sm last:border-0 hover:text-brand">
      <span className="truncate font-medium" title={task.name}>{task.name}</span>
      <span className="h-2 overflow-hidden rounded-full bg-surface-sub">
        <span className="block h-full rounded-full bg-brand" style={{ width: pct + '%' }} />
      </span>
      <span className="text-right text-text-sub">{pct}%</span>
    </Link>
  )
}

export function OverviewPage() {
  const subject = useAuthStore(state => state.user?.ownership_id || state.user?.username)
  const groups = useQueries({
    queries: categories.map(({ type }) => ({
      queryKey: ['task-facets', type, 'overview', subject],
      queryFn: async () => type === 'insight'
        ? (await listInsightTasks({ page: 1, size: 1 })).facets
        : getTaskFacets(type),
      refetchInterval: 30_000,
    })),
  })
  const workers = useQuery({ queryKey: ['workers'], queryFn: listWorkers })
  const running = useQuery({
    queryKey: ['tasks', 'sync', 'overview', subject],
    queryFn: () => listTaskPage({ taskType: 'sync', status: ['running'], page: 1, size: 8 }),
    refetchInterval: 30_000,
  })
  const [selected, setSelected] = useState('')
  const failures = useQueries({
    queries: categories.map(({ type }, index) => ({
      queryKey: ['tasks', type, 'overview-failed', subject],
      enabled: selected === 'failed' && !!groups[index].data?.status.failed,
      queryFn: async () => {
        const params = { status: ['failed'], page: 1, size: 5 }
        const result = type === 'insight' ? await listInsightTasks(params) : await listTaskPage({ ...params, taskType: type })
        return result.items
      },
      refetchInterval: 30_000,
    })),
  })
  const recent = failures.flatMap((query, i) => groups[i].data?.status.failed ? query.data ?? [] : [])
    .sort((a, b) => Date.parse(b.created_at) - Date.parse(a.created_at)).slice(0, 5)
  const ready = groups.every(group => group.isSuccess)
  const count = (field: string) => ready
    ? groups.reduce((sum, group) => sum + (field === 'all' ? group.data!.all : group.data!.status[field] ?? 0), 0).toLocaleString()
    : '—'
  const nodes = workers.data ?? []
  const online = nodes.filter(connected)
  const tasks = running.data?.items ?? []
  const ids = tasks.map(task => task.id).sort()
  const attention = nodes.filter(node => !connected(node) || node.health_state !== 'healthy')
  const metrics = [
    ['all', '任务总数', count('all'), 'text-text'],
    ['running', '运行中', count('running'), 'text-brand'],
    ['waiting', '等待中', count('waiting'), 'text-amber-700'],
    ['failed', '失败或取消', count('failed'), 'text-failed'],
    ['online', '在线节点', workers.isSuccess ? online.length + ' / ' + nodes.length : '—', 'text-success'],
  ]
  return (
    <div className="space-y-5">
      <div className="flex items-center justify-between">
        <h1 className="text-2xl">运行总览</h1>
        <div className="flex items-center gap-2">
          <RefreshButton onClick={async () => { await Promise.all([...groups, workers, running, ...failures.filter(q => q.isEnabled)].map(query => query.refetch())) }} />
          <Link className="rounded-control bg-brand px-4 py-2 text-sm font-medium text-white hover:bg-brand-hover" to="/tasks/new">+ 新建同步任务</Link>
        </div>
      </div>
      <div className="grid grid-cols-5 gap-3">
        {metrics.map(([key, label, value, color]) => {
          const content = <>
            <div className="text-sm text-text-muted">{label} ›</div>
            <div className={'mt-1 text-3xl font-semibold ' + color}>{value}</div>
          </>
          const style = 'rounded-card border border-border bg-card px-5 py-4 text-left shadow-card hover:border-brand aria-expanded:border-brand'
          return key === 'online'
            ? <Link key={key} to="/workers?connection=connected" className={style}>{content}</Link>
            : <button key={key} className={style} aria-expanded={selected === key}
                onClick={() => setSelected(selected === key ? '' : key)}>{content}</button>
        })}
      </div>
      {selected && <div className="rounded-card border border-border bg-card p-4 shadow-card">
        <div className="grid grid-cols-4 gap-3">
          {categories.map(({ path, name }, index) => {
            const data = groups[index].data
            return <Link key={path} className="flex justify-between rounded-lg bg-surface-sub px-4 py-2 text-sm hover:text-brand" to={path + '?status=' + selected}>
              {name}<strong>{!data ? '—' : selected === 'all' ? data.all : data.status[selected] ?? 0} ›</strong>
            </Link>
          })}
        </div>
        {selected === 'failed' && <>
          <h3 className="mt-4 text-sm font-medium">失败或取消的任务 · 按创建时间取最近 5 项</h3>
          {failures.some(q => q.isEnabled && q.isError) && <p role="alert">部分任务加载失败</p>}
          {failures.some(q => q.isLoading) ? <p>加载中…</p> : recent.map(task => (
            <Link key={task.id} to={'/task/' + encodeURIComponent(task.id)} className="flex items-center gap-4 border-b border-border py-2 text-sm last:border-0 hover:text-brand">
              <span className="flex-1 truncate">{task.name}</span>
              <span className="text-failed">{task.status === 'canceled' ? '已取消' : '失败'}</span>
              <span className="text-text-muted">{fmtTime(task.created_at)}</span>
            </Link>
          ))}
          {ready && count('failed') === '0' && <p className="mt-2 text-sm text-text-muted">暂无失败或取消的任务</p>}
        </>}
      </div>}
      <Card title="任务分布" action={phases.map(([key, label, color]) => (
        <span key={key} className="inline-flex items-center gap-1.5 text-xs text-text-muted"><span className={'size-2 rounded-full ' + color} />{label}</span>
      ))}>
        {groups.map((group, index) => {
          const { path, name } = categories[index]
          const data = group.data
          return (
            <Link key={path} to={path + '?status=all'} className="grid grid-cols-[7rem_1fr_6rem_7rem] items-center gap-4 rounded-lg px-2 py-3 text-sm hover:bg-surface-sub">
              <span className="font-medium text-brand">{name}　›</span>
              {group.isError ? <span role="alert">统计加载失败</span> : !data ? <span>加载中…</span> : <>
                <span className="flex h-3 overflow-hidden rounded-full bg-surface-sub">
                  {phases.map(([key, label, color]) => {
                    const n = data.status[key] ?? 0
                    return n > 0 && data.all > 0 && <span key={key} title={label + ' ' + n} aria-label={label + ' ' + n} className={color} style={{ width: n / data.all * 100 + '%' }} />
                  })}
                </span>
                <span className="text-right">{data.all} 项</span>
                <span className="text-right text-text-muted">运行中 {data.status.running ?? 0}</span>
              </>}
            </Link>
          )
        })}
      </Card>
      <div className="grid items-stretch gap-4 lg:grid-cols-[1.45fr_1fr]">
        <Card className="grid min-w-0 grid-rows-[auto_1fr]" title="运行中的同步任务" action={<Link className="text-sm text-brand" to="/tasks?status=running">查看列表 ›</Link>}>
          {running.isError ? <p role="alert">任务加载失败</p> : running.isPending ? '加载中…' : !tasks.length
            ? <OverviewEmpty kind="sync" />
            : <>
              {running.data.total > tasks.length && <p className="text-xs text-text-muted">共 {running.data.total} 项，展示前 {tasks.length} 项</p>}
              {tasks.map(task => <RunningTask key={task.id} task={task} />)}
              <Throughput key={JSON.stringify(ids)} taskIds={ids} />
            </>}
        </Card>
        <Card className="grid min-w-0 grid-rows-[auto_1fr]" title="节点健康" action={<Link className="text-sm text-brand" to="/workers">管理节点 ›</Link>}>
          {workers.isError ? <p role="alert">节点加载失败</p> : workers.isPending ? '加载中…' : !nodes.length
            ? <OverviewEmpty kind="worker" />
            : [
              ['健康', online.filter(node => node.health_state === 'healthy').length, 'bg-emerald-500', 'connected&health=healthy'],
              ['异常或健康状态未知', online.filter(node => node.health_state !== 'healthy').length, 'bg-amber-500', 'connected&health=attention'],
              ['离线', nodes.length - online.length, 'bg-slate-400', 'disconnected'],
            ].map(([label, n, color, query]) => (
              <Link key={label} to={'/workers?connection=' + query} className="flex items-center gap-3 border-b border-border py-3 text-sm last:border-0 hover:text-brand">
                <span className={'size-2 rounded-full ' + color} />{label}<strong className="ml-auto">{n}</strong>
              </Link>
            ))}
          {workers.isSuccess && attention.length > 0 && (
            <div className="mt-3 rounded-lg bg-surface-sub p-3">
              <h3 className="mb-1 text-xs font-semibold text-text-muted">需关注的节点{attention.length > 5 && '（前 5 个）'}</h3>
              {attention.slice(0, 5).map(node => (
                <Link key={node.id} to={'/workers/' + encodeURIComponent(node.id)}
                  className="flex items-center justify-between gap-3 py-1.5 text-sm hover:underline">
                  <span className="truncate text-brand" title={node.id}>{node.node_uid || node.id}</span>
                  <span className="shrink-0 text-xs text-text-sub">{!connected(node) ? '离线' : node.health_state && node.health_state !== 'unknown' ? '健康异常' : '健康状态未知'} ›</span>
                </Link>
              ))}
            </div>
          )}
        </Card>
      </div>
    </div>
  )
}
