import { useEffect, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Navigate, NavLink, useParams, useSearchParams } from 'react-router-dom'
import { ServerHistory } from '@/components/monitoring/ServerHistory'
import { monitoringQuery } from '@/api/monitoring'
import { useAuthStore } from '@/stores/auth'
import { cn } from '@/lib/utils'

function MonitoringFrame({ url, title }: { url: string; title: string }) {
  const [loading, setLoading] = useState(true)
  const [waiting, setWaiting] = useState(false)
  useEffect(() => {
    const timeout = window.setTimeout(() => setWaiting(true), 15000)
    return () => window.clearTimeout(timeout)
  }, [])
  return <>
    {loading && <p role="status" className="text-xs text-text-muted">
      {waiting ? 'Grafana 页面加载时间较长；如仍为空白，请在新窗口检查登录或网络后重新加载。' : '正在加载 Grafana 页面…'}
    </p>}
    <iframe title={title} src={url} onLoad={() => setLoading(false)} onError={() => setWaiting(true)}
      sandbox="allow-scripts allow-same-origin allow-forms allow-popups allow-popups-to-escape-sandbox allow-downloads"
      referrerPolicy="strict-origin-when-cross-origin"
      className="min-h-[500px] w-full flex-1 rounded-[var(--radius-card)] border border-border-strong bg-card shadow-[var(--shadow-card)]" />
  </>
}

export function MonitoringPage() {
  const isAdmin = useAuthStore((state) => state.isAdmin())
  const { dashboard } = useParams()
  const selected = dashboard || 'business'
  const [params] = useSearchParams()
  const { data, isPending, isError, refetch } = useQuery({ ...monitoringQuery, enabled: isAdmin })
  const [reload, setReload] = useState(0)

  if (!isAdmin) {
    return <div role="alert" className="p-6 text-sm text-text-muted">仅管理员可查看监控。</div>
  }
  if (isPending) return <div role="status" className="p-6 text-sm text-text-muted">正在读取监控配置…</div>
  if (isError) {
    return <div role="alert" className="p-6 text-sm text-text-muted">
      无法读取监控配置。<button className="ml-2 text-brand" onClick={() => void refetch()}>重试</button>
    </div>
  }
  if (data.task_enabled && dashboard === 'business') {
    const next = new URLSearchParams(params)
    const id = next.get('task_id')
    next.delete('task_id')
    if (id) next.set('tab', 'monitoring')
    return <Navigate replace to={{pathname:id?'/task/'+encodeURIComponent(id):'/tasks',search:next.toString()}}/>
  }
  if (data.server_panels?.length) {
    if (dashboard === 'server') return <ServerHistory panels={data.server_panels} processMode={data.process_mode}/>
    if (dashboard === 'workers') {
      const next = new URLSearchParams(params)
      const id = next.get('worker_id')
      next.delete('worker_id')
      if (id) next.set('tab','monitoring')
      return <Navigate replace to={{pathname:id?'/workers/'+encodeURIComponent(id):'/workers',search:next.toString()}}/>
    }
    if (dashboard !== 'business') return <Navigate replace to={{pathname:'/monitoring/server',search:params.toString()}}/>
    // Business bookmarks still open the configured Grafana dashboard until task history is available.
  }
  if (!data.enabled) return <div role="status" className="p-6 text-sm text-text-muted">当前环境尚未启用监控页面，请联系管理员配置。</div>
  const active = data.dashboards.find((dashboard) => dashboard.id === selected)
  if (!active) return <Navigate to="/monitoring/business" replace />

  return (
    <section className="flex h-full min-h-[600px] flex-col gap-3" aria-label="监控">
      <div className="flex shrink-0 flex-wrap items-center justify-between gap-3">
        <nav className="flex gap-1 rounded-[var(--radius-card)] border border-border-strong bg-card p-1" aria-label="监控分类">
          {data.dashboards.map((dashboard) => (
            <NavLink key={dashboard.id} to={`/monitoring/${dashboard.id}`} className={cn(
              'rounded-[var(--radius-control)] px-4 py-2 text-sm',
              dashboard.id === active.id ? 'bg-info-bg font-medium text-brand' : 'text-text-muted hover:bg-surface-sub',
            )}>{dashboard.title}</NavLink>
          ))}
        </nav>
        <div className="flex items-center gap-3 text-sm">
          <span className="rounded-[var(--radius-control)] bg-teal-bg px-2 py-1 text-teal">{data.environment.toUpperCase()}</span>
          <button className="text-brand" onClick={() => setReload((value) => value + 1)}>重新加载</button>
          <a className="text-brand" href={active.external_url} target="_blank" rel="noopener noreferrer">在 Grafana 中打开</a>
        </div>
      </div>
      <p className="shrink-0 text-xs text-text-muted">
        如图表未显示或提示登录，请先在新窗口打开 Grafana 完成登录，再点击“重新加载”。页面默认不自动刷新。
      </p>
      <MonitoringFrame key={`${active.id}-${active.embed_url}-${reload}`} title={active.title} url={active.embed_url} />
    </section>
  )
}
