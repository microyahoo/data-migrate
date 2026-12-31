import { useQuery } from '@tanstack/react-query'
import { useLocation, Link, useSearchParams } from 'react-router-dom'
import { useUIStore } from '@/stores/ui'
import { useAuthStore } from '@/stores/auth'
import { logout } from '@/api/auth'
import { taskDetailQuery } from '@/api/tasks'
import { TASK_TYPE_LABEL } from '@/lib/task'
import { MenuIcon } from './icons'

// 任务详情面包屑跳转到真实的任务列表路由（sync 列表是 /tasks，不存在 /sync）
const TASK_TYPE_ROUTE: Record<string, string> = {
  sync: '/tasks',
  landing: '/landing',
  warmup: '/warmup',
  insight: '/insight',
}

const titles: Record<string, string> = {
  '/tasks': '数据同步',
  '/landing': '数据归档',
  '/warmup': '数据预热',
  '/insight': '数据洞察',
  '/tasks/new': '新建任务',
  '/landing/new': '新建归档任务',
  '/warmup/new': '新建预热任务',
  '/insight/new': '新建洞察任务',
  '/sync/new': '新建任务',
  '/workers': '工作节点',
  '/remotes': '远端',
  '/pools': '资源池',
  '/regions': '区域',
  '/monitoring': '监控',
  '/monitoring/business': '业务监控',
  '/monitoring/server': '基础设施 / 服务监控',
  '/monitoring/workers': '工作节点监控',
}

function initialOf(name?: string) {
  const value = name || 'D'
  return value.charAt(0).toUpperCase()
}

export function TopBar() {
  const location = useLocation()
  const collapsed = useUIStore((s) => s.sidebarCollapsed)
  const toggleSidebar = useUIStore((s) => s.toggleSidebar)
  const user = useAuthStore((s) => s.user)

  const isDetail = location.pathname.startsWith('/task/')
  const taskId = isDetail ? location.pathname.slice('/task/'.length) : null
  const [searchParams] = useSearchParams()
  const shareParam = searchParams.get('share') || ''
  const { data: detailTask } = useQuery({
    ...taskDetailQuery(taskId || '', shareParam),
    enabled: !!taskId,
  })

  let crumb: React.ReactNode
  if (isDetail) {
    const type = detailTask?.task_type || 'sync'
    crumb = (
      <div className="flex min-w-0 items-center gap-1.5 whitespace-nowrap text-[13px] text-text-muted">
        <Link to="/" className="max-sm:hidden shrink-0 hover:text-brand">首页</Link>
        <span className="max-sm:hidden text-text-hint">/</span>
        <Link to={TASK_TYPE_ROUTE[type] ?? '/tasks'} className="shrink-0 hover:text-brand">{TASK_TYPE_LABEL[type] || '数据同步'}</Link>
        <span className="text-text-hint">/</span>
        <span title={detailTask?.name} className="truncate font-semibold text-text">{detailTask?.name || '任务详情'}</span>
      </div>
    )
  } else {
    const parent = '/' + location.pathname.split('/')[1]
    const title = location.pathname === '/' && user?.is_admin
      ? '运行总览'
      : titles[location.pathname] ?? titles[parent] ?? 'DataFlux'
    crumb = <span className="truncate font-serif text-[16px] font-semibold tracking-tight text-text">{title}</span>
  }

  return (
    <header className="shrink-0 border-b border-border-strong bg-card backdrop-blur-sm">
      <div className="flex h-[60px] items-center gap-2 px-3 sm:gap-3 sm:px-5 lg:px-8">
        <button
          type="button"
          onClick={toggleSidebar}
          className="flex h-8 w-8 shrink-0 items-center justify-center rounded-[var(--radius-control)] border border-transparent text-text-sub transition-colors hover:border-border-strong hover:bg-card"
          title={collapsed ? '展开侧栏' : '折叠侧栏'}
          aria-expanded={!collapsed}
          aria-controls="main-sidebar"
          data-sidebar-toggle
        >
          <span className={collapsed ? "rotate-180" : undefined}><MenuIcon /></span>
        </button>
        <span className="hidden text-sm text-text-muted lg:inline">控制台　/</span>
        {crumb}

        <div className="ml-auto flex shrink-0 items-center gap-2 sm:gap-2.5">
          <div className="flex shrink-0 items-center gap-2 h-8 max-md:border-none max-md:bg-transparent max-md:px-0 rounded-[var(--radius-control)] border border-border-strong bg-card px-2.5">
            <div title={user?.display_name || user?.username} aria-hidden="true" className="flex h-7 w-7 items-center justify-center rounded-full bg-brand font-serif text-[12px] font-semibold text-card">
              {initialOf(user?.display_name || user?.username)}
            </div>
            <span className="max-md:sr-only max-w-36 truncate text-[13px] font-medium text-text-body">{user?.display_name || user?.username || ''}</span>
          </div>
          <button
            type="button"
            onClick={async () => {
              try {
                await logout()
              } catch {
                window.location.assign('/login')
              }
            }}
            className="shrink-0 h-8 rounded-[var(--radius-control)] border border-border-strong bg-card px-2 sm:px-3 text-[13px] font-medium text-text-sub transition-colors hover:border-danger-border hover:bg-danger-bg hover:text-failed"
          >
            退出
          </button>
        </div>
      </div>
    </header>
  )
}
