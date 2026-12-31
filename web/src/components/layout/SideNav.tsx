import { useEffect, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { NavLink } from 'react-router-dom'
import { useUIStore } from '@/stores/ui'
import { useAuthStore } from '@/stores/auth'
import { monitoringQuery } from '@/api/monitoring'
import { cn } from '@/lib/utils'
import {
  BrandMark,
  OverviewIcon,
  SyncIcon,
  LandingIcon,
  WarmupIcon,
  InsightIcon,
  WorkerIcon,
  RemoteIcon,
  RegionIcon,
  PoolIcon,
  MonitoringIcon,
} from './icons'

interface NavItem {
  to: string
  label: string
  icon: () => React.ReactNode
  capability?: string
  adminOnly?: boolean
}

interface NavSection {
  title: string
  items: NavItem[]
}

export function SideNav() {
  const collapsed = useUIStore((s) => s.sidebarCollapsed)
  const can = useAuthStore((s) => s.can)
  const isAdmin = useAuthStore((s) => s.isAdmin)
  const [version, setVersion] = useState('dev')
  const { data: monitoring } = useQuery({ ...monitoringQuery, enabled: isAdmin() })

  useEffect(() => {
    const el = document.getElementById('dm-version')
    const raw = el?.textContent?.trim() || ''
    if (!raw.startsWith('{{')) setVersion(raw || 'dev')
  }, [])

  const sections: NavSection[] = [
    {
      title: '数据管理',
      items: [
        { to: '/', label: '运行总览', icon: OverviewIcon, adminOnly: true },
        { to: '/tasks', label: '数据同步', icon: SyncIcon, capability: 'task.list' },
        { to: '/landing', label: '数据归档', icon: LandingIcon, capability: 'landing.list' },
        { to: '/warmup', label: '数据预热', icon: WarmupIcon, capability: 'warmup.list', adminOnly: true },
        // Ordinary users reach this page too: it only ever shows tasks they own.
        { to: '/insight', label: '数据洞察', icon: InsightIcon, capability: 'insight.list' },
      ],
    },
    {
      title: '基础设施',
      items: [
        { to: '/workers', label: '工作节点', icon: WorkerIcon, capability: 'worker.manage' },
        { to: '/remotes', label: '远端', icon: RemoteIcon, capability: 'remote.manage' },
        { to: '/regions', label: '区域', icon: RegionIcon, capability: 'remote.manage' },
        { to: '/pools', label: '资源池', icon: PoolIcon, adminOnly: true },
        ...(monitoring?.server_panels?.length ? [{ to: '/monitoring/server', label: '服务监控', icon: MonitoringIcon, adminOnly: true }] :
          monitoring?.enabled ? [{ to: '/monitoring', label: '监控', icon: MonitoringIcon, adminOnly: true }] : []),
      ],
    },
  ]
  const visibleSections = sections
    .map((section) => ({ ...section, items: section.items.filter((item) => (!item.adminOnly || isAdmin()) && can(item.capability || '')) }))
    .filter((section) => section.items.length > 0)

  return (
    <aside
      id="main-sidebar"
      className={cn(
        'dm-side-nav flex shrink-0 flex-col border-r border-border bg-card text-text transition-all duration-200',
        collapsed ? 'w-14' : 'w-[208px]',
      )}
    >
      <div className={cn('dm-side-brand flex h-[60px] items-center gap-2.5 border-b border-border', collapsed ? 'justify-center px-2' : 'px-4')}>
        <BrandMark />
        {!collapsed && (
          <span className="dm-side-wordmark flex min-w-0 flex-col leading-none">
            <span className="truncate text-[17px] font-semibold tracking-wide text-text">DataFlux</span>
            <span className="mt-1 text-[11px] uppercase tracking-[0.2em] text-text-muted">迁移控制台</span>
          </span>
        )}
      </div>

      <nav className="flex-1 overflow-y-auto px-2 py-2.5">
        {visibleSections.map((section) => (
          <div key={section.title} className="mb-2">
            {!collapsed && (
              <div className="dm-side-section flex items-center gap-2 px-3 pb-1.5 pt-4 font-mono text-[10px] font-medium uppercase tracking-[0.18em] text-text-muted">
                <span className="h-px w-3 bg-brand" aria-hidden="true" />
                {section.title}
              </div>
            )}
            {section.items.map((item) => (
              <NavLink
                key={item.to}
                to={item.to}
                aria-label={item.label}
                title={item.label}
                className={({ isActive }) =>
                  cn(
                    'mb-1 flex items-center gap-2.5 rounded-lg px-3 py-2.5 text-sm text-text-sub transition-colors',
                    'hover:bg-surface-sub hover:text-brand',
                    isActive && 'bg-info-bg font-semibold text-brand',
                    collapsed && 'justify-center border-l-0 px-0',
                  )
                }
              >
                {({ isActive }) => (
                  <>
                    <span className={cn('shrink-0', isActive ? 'text-brand' : 'text-current')}>{item.icon()}</span>
                    {!collapsed && (
                      <span className="dm-side-label flex-1 truncate">{item.label}</span>
                    )}
                  </>
                )}
              </NavLink>
            ))}
          </div>
        ))}
      </nav>

      <div className={cn('dm-side-version truncate border-t border-border px-4 py-3 font-mono text-[11px] tracking-wide text-text-muted', collapsed && 'text-center text-[10px]')}>{version}</div>
    </aside>
  )
}
