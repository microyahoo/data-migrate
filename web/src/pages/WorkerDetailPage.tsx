import { connectionOf, isDeletableOfflineWorker, schedulingBlock } from '@/lib/workerState'
import { sampleNotice, pressureMessages } from '@/lib/workerObservation'
import { ApiError } from '@/api/client'
import { WorkerHistory } from '@/components/monitoring/WorkerHistory'
import { monitoringQuery } from '@/api/monitoring'
import { useState, type ReactNode } from 'react'
import { Link, useNavigate, useParams, useSearchParams } from 'react-router-dom'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { deleteWorker, getWorker, getWorkerResources, getWorkerUpgrade, upgradeWorkerAgent, setWorkerScheduling } from '@/api/workers'
import { listRegions } from '@/api/regions'
import { listPools, DEFAULT_POOL } from '@/api/pools'
import type { FilesystemMetrics, NetworkInterfaceMetrics, NetworkInterfaceRate, NetworkPacketLossRate, PressureMetrics, ResourceScopeMetrics, RcloneInfoMetrics } from '@/api/types'
import { useAuthStore } from '@/stores/auth'
import { Pager } from '@/components/shared/Pager'
import { StatusBadge } from '@/components/shared/StatusBadge'
import { RefreshButton } from '@/components/shared/RefreshButton'
import { alertDialog, confirmDialog } from '@/components/shared/ConfirmDialog'
import { ArrowLeftIcon, WarningIcon } from '@/components/shared/icons'
import { fmtBytes, fmtSpeed, fmtTime } from '@/lib/format'
import { cn } from '@/lib/utils'

import { confirmWorkerUpgrade, upgradeProgressLabel, upgradeStatus } from '@/lib/workerUpgrade'


function fmtNumber(value?: number | null, digits = 2) {
  return value == null || !Number.isFinite(value) ? '—' : value.toFixed(digits)
}

function fmtCpuTime(value?: number | null) {
  if (value == null || !Number.isFinite(value) || value < 0) return '—'
  if (value < 1_000) return `${value.toFixed(0)} ns`
  if (value < 1_000_000) return `${(value / 1_000).toFixed(1)} μs`
  if (value < 1_000_000_000) return `${(value / 1_000_000).toFixed(1)} ms`
  const seconds = value / 1_000_000_000
  if (seconds < 60) return `${seconds.toFixed(1)} s`
  const minutes = Math.floor(seconds / 60)
  const remainingSeconds = seconds - minutes * 60
  if (minutes < 60) return `${minutes} min ${remainingSeconds.toFixed(1)} s`
  const hours = Math.floor(minutes / 60)
  const remainingMinutes = minutes - hours * 60
  return `${hours} h ${remainingMinutes} min ${remainingSeconds.toFixed(0)} s`
}

function fmtCpuUsage(value?: number | null) {
  if (value == null || !Number.isFinite(value) || value < 0) return '—'
  if (value < 1) {
    const millicores = value * 1000
    return `${millicores < 10 ? millicores.toFixed(1) : Math.round(millicores)}m`
  }
  return `${value.toFixed(2)} cores`
}

function fmtMicroseconds(value?: number | null) {
  if (value == null || !Number.isFinite(value) || value < 0) return '—'
  return fmtCpuTime(value * 1_000)
}

function fmtPercent(value?: number | null) {
  return value == null || !Number.isFinite(value) ? '—' : `${(value * 100).toFixed(1)}%`
}

function envLabel(value?: string) {
  const labels: Record<string, string> = {
    RESOURCE_ENVIRONMENT_CONTAINER: '容器',
    RESOURCE_ENVIRONMENT_BARE_METAL: '裸金属',
    RESOURCE_ENVIRONMENT_UNKNOWN: '未知',
  }
  return labels[value || ''] || value || '未知'
}

function cgroupLabel(value?: string) {
  const labels: Record<string, string> = {
    CGROUP_MODE_V1: 'cgroup v1',
    CGROUP_MODE_V2: 'cgroup v2',
    CGROUP_MODE_HYBRID: 'cgroup hybrid',
    CGROUP_MODE_NONE: '无 cgroup',
    CGROUP_MODE_UNKNOWN: '未知',
  }
  return labels[value || ''] || value || '未知'
}

function resourceDegradationMessage(reason?: string) {
  if (!reason) return ''
  const messages: Record<string, string> = {
    resource_metrics_v2_not_negotiated: 'resource_metrics_v2 未协商',
    unsupported_schema: '资源数据协议版本不支持',
  }
  return messages[reason] || reason
}

function pressureRows(label: string, pressure?: PressureMetrics) {
  if (!pressure) return null
  const rows: [string, string][] = [
    [`${label} some avg10`, `${fmtNumber(pressure.some_avg10)}%`],
    [`${label} full avg10`, `${fmtNumber(pressure.full_avg10)}%`],
    [`${label} some stall`, fmtMicroseconds(pressure.some_stall_microseconds_total)],
    [`${label} full stall`, fmtMicroseconds(pressure.full_stall_microseconds_total)],
  ]
  return (
    <dl key={label} className="grid grid-cols-2 gap-x-6 gap-y-1.5">
      {rows.map(([k, v]) => (
        <div key={k} className="flex gap-2 text-[14px]">
          <dt className="shrink-0 text-text-muted">{k}</dt>
          <dd className="min-w-0 flex-1 text-right font-medium tabular-nums text-text-body sm:text-left">{v}</dd>
        </div>
      ))}
    </dl>
  )
}

function ResourceCard({ title, children }: { title: string; children: ReactNode }) {
  return <section className="rounded-[var(--radius-card)] border border-border bg-card p-[18px] shadow-[var(--shadow-card)]"><h2 className="mb-3 text-[14px] font-semibold text-text">{title}</h2><div className="dm-card-scroll">{children}</div></section>
}

function InfoRow({ label, value, full, hint }: { label: string; value: ReactNode; full?: boolean; hint?: string }) {
  return (
    <div className={cn('min-w-0', full && 'sm:col-span-2 lg:col-span-4')} title={hint}>
      <div className="text-[11px] font-medium tracking-wide text-text-muted">{label}</div>
      <div className="mt-0.5 break-all text-[14px] font-semibold text-text">{value}</div>
    </div>
  )
}

function StatBox({ value, label, color, valueClass, ratio }: { value: ReactNode; label: string; color?: string; valueClass?: string; ratio?: number }) {
  return (
    <div className="flex flex-col justify-center rounded-[var(--radius-card)] bg-surface-sub px-2 py-2.5 text-center">
      <div className={cn('text-[18px] font-bold tabular-nums text-text', valueClass)} style={color ? { color } : undefined}>{value}</div>
      <div className="mt-1 text-[11px] font-medium uppercase tracking-wide text-text-muted">{label}</div>
      {ratio != null && Number.isFinite(ratio) && ratio >= 0 && (
        <div aria-hidden="true" className="mt-2 h-1 overflow-hidden rounded-full bg-border">
          <div className="h-full rounded-full" style={{ width: `${Math.min(ratio, 1) * 100}%`, backgroundColor: color ?? 'var(--color-brand)' }} />
        </div>
      )}
    </div>
  )
}

const TABLE_PAGE_SIZE = 8

function usePagedRows<T>(items: T[] | undefined) {
  const [page, setPage] = useState(1)
  const total = items?.length || 0
  const totalPages = Math.max(1, Math.ceil(total / TABLE_PAGE_SIZE))
  const safePage = Math.min(page, totalPages)
  return { page: safePage, setPage, total, totalPages, rows: (items || []).slice((safePage - 1) * TABLE_PAGE_SIZE, safePage * TABLE_PAGE_SIZE) }
}

function ScopeCard({ title, scope, scopeType, cpuUsageCores, cpuCapacityCores, cpuUtilizationRatio }: {
  title: string
  scope?: ResourceScopeMetrics
  scopeType?: 'service' | 'host'
  cpuUsageCores?: number
  cpuCapacityCores?: number
  cpuUtilizationRatio?: number
}) {
  if (!scope) return null
  const cpu = scope.cpu
  const memory = scope.memory
  const process = scope.process
  const entries: [string, string][] = []
  if (cpu) {
    entries.push(
      ['CPU 当前使用', cpuUsageCores == null ? '—' : `${fmtNumber(cpuUsageCores)} cores`],
      ['CPU 总量', `${fmtNumber(cpuCapacityCores ?? cpu.capacity_cores)} cores`],
      ['CPU 使用率', fmtPercent(cpuUtilizationRatio)],
    )
  }
  if (memory) {
    if (scopeType === 'host') {
      entries.push(
        ['内存当前使用', fmtBytes(memory.current_bytes)],
        ['内存可用', fmtBytes(memory.available_bytes)],
        ['内存缓存', fmtBytes(memory.cache_bytes)],
        ['内存总量', fmtBytes(memory.total_bytes)],
      )
    } else {
      entries.push(['内存当前使用', fmtBytes(memory.current_bytes)], ['内存工作集', fmtBytes(memory.working_set_bytes)])
      if (memory.limit_bytes != null) entries.push(['内存上限', fmtBytes(memory.limit_bytes)])
      entries.push(['OOM 次数', fmtCounter(memory.oom_total)])
    }
  }
  if (process) {
    entries.push(
      ['PID', process.pid == null ? '—' : String(process.pid)],
      ['CPU time', fmtCpuTime(process.cpu_usage_nanoseconds_total)],
      ['RSS', fmtBytes(process.resident_memory_bytes)],
      ['读字节', fmtBytes(process.read_bytes_total)],
      ['写字节', fmtBytes(process.write_bytes_total)],
      ['线程数', process.threads == null ? '—' : String(process.threads)],
    )
  }
  return (
    <ResourceCard title={title}>
      <dl className="grid min-w-[560px] grid-cols-3 gap-x-6 gap-y-1.5">
        {entries.map(([label, value]) => (
          <div key={label} className="flex gap-2 text-[14px]">
            <dt className="shrink-0 text-text-muted">{label}</dt>
            <dd className="min-w-0 flex-1 break-all text-right font-medium tabular-nums text-text-body sm:text-left">{value}</dd>
          </div>
        ))}
      </dl>
      {(cpu?.pressure || memory?.pressure) ? <div className="mt-4 space-y-2 border-t border-surface-sub pt-3">{pressureRows('CPU PSI', cpu?.pressure)}{pressureRows('Memory PSI', memory?.pressure)}</div> : null}
    </ResourceCard>
  )
}

function filesystemUsage(item?: FilesystemMetrics) {
  if (!item) return
  const { total_bytes: total, available_bytes: available, status } = item
  // The snapshot encodes protobuf COLLECTION_STATE_AVAILABLE as 1.
  if (status?.state != null && status.state !== 1 && status.state !== 'COLLECTION_STATE_AVAILABLE') return
  if (total == null || available == null || total <= 0 || available < 0 || available > total) return
  const used = total - available
  return { used, ratio: used / total }
}

function fmtFilesystemUsage(item: FilesystemMetrics) {
  const usage = filesystemUsage(item)
  return usage ? `${fmtBytes(usage.used)} (${fmtPercent(usage.ratio)})` : '—'
}

function FilesystemTable({ items }: { items?: FilesystemMetrics[] }) {
  const { page, setPage, total, totalPages, rows } = usePagedRows(items)
  if (!items?.length) return null
  return (
    <ResourceCard title={`文件系统 · ${total} 项`}>
      <div className="dm-table-scroll">
        <table className="dm-data-table min-w-[1820px] table-fixed text-left">
          <colgroup>
            <col className="w-[180px]" />
            <col className="w-[120px]" />
            <col className="w-[220px]" />
            <col className="w-[200px]" />
            <col className="w-[220px]" />
            <col className="w-[110px]" />
            <col className="w-[110px]" />
            <col className="w-[140px]" />
            <col className="w-[110px]" />
            <col className="w-[110px]" />
            <col className="w-[110px]" />
            <col className="w-[120px]" />
            <col className="w-[70px]" />
          </colgroup>
          <thead>
            <tr className="bg-surface-sub text-[12px] font-semibold tracking-wide text-text-muted">
              <th className="whitespace-nowrap px-3.5 py-2.5">路径</th>
              <th className="whitespace-nowrap px-3.5 py-2.5">文件系统类型</th>
              <th className="whitespace-nowrap px-3.5 py-2.5">挂载源</th>
              <th className="whitespace-nowrap px-3.5 py-2.5">挂载点</th>
              <th className="whitespace-nowrap px-3.5 py-2.5">挂载选项</th>
              <th className="whitespace-nowrap px-3.5 py-2.5">总容量</th>
              <th className="whitespace-nowrap px-3.5 py-2.5">可用空间</th>
              <th className="whitespace-nowrap px-3.5 py-2.5">已用空间</th>
              <th className="whitespace-nowrap px-3.5 py-2.5">inode 总量</th>
              <th className="whitespace-nowrap px-3.5 py-2.5">inode 可用</th>
              <th className="whitespace-nowrap px-3.5 py-2.5">inode 已用</th>
              <th className="whitespace-nowrap px-3.5 py-2.5">inode 使用率</th>
              <th className="whitespace-nowrap px-3.5 py-2.5">只读</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((item, index) => (
              <tr key={`${item.path}-${index}`} className="border-b border-border text-[13px] text-text-body">
                <td className="min-w-0 px-3.5 py-2.5" title={item.path}>
                  <span className="block truncate font-mono text-[12.5px]">{item.path || '—'}</span>
                </td>
                <td className="whitespace-nowrap px-3.5 py-2.5">{item.filesystem_type || '—'}</td>
                <td className="min-w-0 px-3.5 py-2.5" title={item.mount_source}>
                  <span className="block truncate font-mono text-[12.5px]">{item.mount_source || '—'}</span>
                </td>
                <td className="min-w-0 px-3.5 py-2.5" title={item.mount_point}>
                  <span className="block truncate font-mono text-[12.5px]">{item.mount_point || '—'}</span>
                </td>
                <td className="min-w-0 px-3.5 py-2.5" title={item.mount_options}>
                  <span className="block truncate font-mono text-[12.5px]">{item.mount_options || '—'}</span>
                </td>
                <td className="whitespace-nowrap px-3.5 py-2.5">{fmtBytes(item.total_bytes)}</td>
                <td className="whitespace-nowrap px-3.5 py-2.5">{fmtBytes(item.available_bytes)}</td>
                <td className="whitespace-nowrap px-3.5 py-2.5">{fmtFilesystemUsage(item)}</td>
                <td className="whitespace-nowrap px-3.5 py-2.5">{fmtCounter(item.inodes_total)}</td>
                <td className="whitespace-nowrap px-3.5 py-2.5">{fmtCounter(item.inodes_available)}</td>
                <td className="whitespace-nowrap px-3.5 py-2.5">{item.inodes_total == null || item.inodes_available == null ? '—' : fmtCounter(Math.max(0, item.inodes_total - item.inodes_available))}</td>
                <td className="whitespace-nowrap px-3.5 py-2.5">{item.inodes_total ? fmtPercent(1 - (item.inodes_available || 0) / item.inodes_total) : '—'}</td>
                <td className="whitespace-nowrap px-3.5 py-2.5">{item.read_only == null ? '—' : item.read_only ? '是' : '否'}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {totalPages > 1 ? <Pager page={page} totalPages={totalPages} start={(page - 1) * TABLE_PAGE_SIZE + 1} end={Math.min(page * TABLE_PAGE_SIZE, total)} total={total} onPage={setPage} /> : null}
    </ResourceCard>
  )
}

function fmtCounter(value?: number | null) {
  return value == null || !Number.isFinite(value) ? '—' : value.toLocaleString('zh-CN')
}

function fmtByteRate(value?: number | null) {
  if (value == null || !Number.isFinite(value) || value < 0) return '—'
  return value === 0 ? '0 B/s' : fmtSpeed(value) || '—'
}

function fmtPacketRate(value?: number | null) {
  return value == null || !Number.isFinite(value) || value < 0 ? '—' : `${fmtNumber(value)} 包/s`
}

function NetworkTable({ items, rates, lossRates }: { items?: NetworkInterfaceMetrics[]; rates?: Record<string, NetworkInterfaceRate>; lossRates?: Record<string, NetworkPacketLossRate> }) {
  const { page, setPage, total, totalPages, rows } = usePagedRows(items)
  if (!items?.length) return null
  return (
    <ResourceCard title={`网络接口 · ${total} 项`}>
      <div className="dm-table-scroll">
        <table className="dm-data-table min-w-[1640px] text-left">
          <thead>
            <tr className="bg-surface-sub text-[12px] font-semibold tracking-wide text-text-muted">
              <th className="px-3.5 py-2.5">接口</th>
              <th className="px-3.5 py-2.5">链路速率</th>
              <th className="px-3.5 py-2.5">总接收字节</th>
              <th className="px-3.5 py-2.5">总发送字节</th>
              <th className="px-3.5 py-2.5">接收速率</th>
              <th className="px-3.5 py-2.5">发送速率</th>
              <th className="px-3.5 py-2.5">总接收包数</th>
              <th className="px-3.5 py-2.5">总发送包数</th>
              <th className="px-3.5 py-2.5">接收包速率</th>
              <th className="px-3.5 py-2.5">发送包速率</th>
              <th className="px-3.5 py-2.5">总接收错误数</th>
              <th className="px-3.5 py-2.5">总发送错误数</th>
              <th className="px-3.5 py-2.5">总接收丢包数</th>
              <th className="px-3.5 py-2.5">总发送丢包数</th>
              <th className="px-3.5 py-2.5">接收丢包率</th>
              <th className="px-3.5 py-2.5">发送丢包率</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((item, index) => {
              const rate = rates?.[item.interface_id || '']
              const loss = lossRates?.[item.interface_id || '']
              return (
                <tr key={`${item.interface_id}-${index}`} className="border-b border-border text-[13px] text-text-body">
                  <td className="px-3.5 py-2.5 font-mono text-[12.5px] font-medium">{item.interface_id || '—'}</td>
                  <td className="whitespace-nowrap px-3.5 py-2.5">{item.link_speed_bits_per_second ? `${fmtNumber(item.link_speed_bits_per_second / 1e9)} Gb/s` : '—'}</td>
                  <td className="whitespace-nowrap px-3.5 py-2.5">{fmtBytes(item.receive_bytes_total)}</td>
                  <td className="whitespace-nowrap px-3.5 py-2.5">{fmtBytes(item.transmit_bytes_total)}</td>
                  <td className="whitespace-nowrap px-3.5 py-2.5">{fmtByteRate(rate?.receive_bytes_per_second)}</td>
                  <td className="whitespace-nowrap px-3.5 py-2.5">{fmtByteRate(rate?.transmit_bytes_per_second)}</td>
                  <td className="whitespace-nowrap px-3.5 py-2.5">{fmtCounter(item.receive_packets_total)}</td>
                  <td className="whitespace-nowrap px-3.5 py-2.5">{fmtCounter(item.transmit_packets_total)}</td>
                  <td className="whitespace-nowrap px-3.5 py-2.5">{fmtPacketRate(rate?.receive_packets_per_second)}</td>
                  <td className="whitespace-nowrap px-3.5 py-2.5">{fmtPacketRate(rate?.transmit_packets_per_second)}</td>
                  <td className="whitespace-nowrap px-3.5 py-2.5">{fmtCounter(item.receive_errors_total)}</td>
                  <td className="whitespace-nowrap px-3.5 py-2.5">{fmtCounter(item.transmit_errors_total)}</td>
                  <td className="whitespace-nowrap px-3.5 py-2.5">{fmtCounter(item.receive_drops_total)}</td>
                  <td className="whitespace-nowrap px-3.5 py-2.5">{fmtCounter(item.transmit_drops_total)}</td>
                  <td className="whitespace-nowrap px-3.5 py-2.5">{fmtPercent(loss?.receive)}</td>
                  <td className="whitespace-nowrap px-3.5 py-2.5">{fmtPercent(loss?.transmit)}</td>
                </tr>
              )
            })}
          </tbody>
        </table>
      </div>
      {totalPages > 1 ? <Pager page={page} totalPages={totalPages} start={(page - 1) * TABLE_PAGE_SIZE + 1} end={page * TABLE_PAGE_SIZE} total={total} onPage={setPage} /> : null}
    </ResourceCard>
  )
}

function RcloneInfoCard({ info }: { info?: RcloneInfoMetrics }) {
  if (!info) return null
  const configRows: [string, string][] = []
  if (info.rc_address) configRows.push(['RC 地址', info.rc_address])
  if (info.binary) configRows.push(['可执行文件', info.binary])
  if (info.config_file) configRows.push(['配置文件', info.config_file])
  if (info.log_file) configRows.push(['日志路径', info.log_file])
  if (info.log_level) configRows.push(['日志级别', info.log_level])
  configRows.push(['进程守护', info.supervise ? '启用（崩溃自动拉起）' : '关闭'])
  const hasDynamic = info.transfer_speed_bytes_per_second != null || info.bytes_transferred_total != null || info.transfers_completed_total != null || info.transfers_in_progress != null || info.transfers_pending != null || info.retry_errors != null
  return (
    <ResourceCard title="rclone 运行信息">
      <dl className="grid min-w-[720px] grid-cols-3 gap-x-6 gap-y-1.5">
        {configRows.map(([label, value]) => (
          <div key={label} className="flex min-w-0 gap-2 text-[14px]">
            <dt className="shrink-0 text-text-muted">{label}</dt>
            <dd className="min-w-0 flex-1 truncate text-right font-medium text-text-body sm:text-left" title={value}>{value}</dd>
          </div>
        ))}
      </dl>
      {hasDynamic ? <div className="mt-4 grid min-w-[720px] grid-cols-6 gap-3 border-t border-surface-sub pt-3"><StatBox value={fmtSpeed(info.transfer_speed_bytes_per_second) || '—'} label="传输速率" color="var(--color-teal)" /><StatBox value={fmtBytes(info.bytes_transferred_total)} label="累计传输" /><StatBox value={info.transfers_completed_total ?? '—'} label="已完成" /><StatBox value={info.transfers_in_progress ?? '—'} label="进行中" /><StatBox value={info.transfers_pending ?? '—'} label="排队中" /><StatBox value={info.retry_errors ?? '—'} label="重试错误" /></div> : null}
      {info.last_error ? <div className="mt-3 flex items-center gap-2 rounded-[var(--radius-card)] border border-warn-border bg-warn-bg px-3 py-2 text-[13px] text-warn"><span className="shrink-0"><WarningIcon size={14} /></span><span className="min-w-0 flex-1 break-all">最近错误：{info.last_error}</span></div> : null}
    </ResourceCard>
  )
}

export function WorkerDetailPage() {
  const { id = '' } = useParams()
  const navigate = useNavigate()
  const queryClient = useQueryClient()
  const can = useAuthStore((s) => s.can)
  const [submittingUpgrade, setSubmittingUpgrade] = useState(false)
  const [showRcloneUpgrade, setShowRcloneUpgrade] = useState(false)
  const [editing, setEditing] = useState(false)
  const [maxShards, setMaxShards] = useState('')
  const [configRegion, setConfigRegion] = useState('')
  const [configPool, setConfigPool] = useState(DEFAULT_POOL)
  const isAdmin = useAuthStore((s) => Boolean(s.user?.is_admin))
  const [params] = useSearchParams()
  function tabLink(monitor: boolean) {
    const search = new URLSearchParams(params)
    if (monitor) search.set('tab', 'monitoring')
    else search.delete('tab')
    return { pathname: '/workers/' + encodeURIComponent(id), search: search.toString() }
  }
  const config = useQuery({ ...monitoringQuery, enabled: isAdmin })
  const panels = isAdmin ? config.data?.worker_panels : undefined
  const monitoring = Boolean(panels?.length && params.get('tab') === 'monitoring')
  const poolsQuery = useQuery({ queryKey: ['pools'], queryFn: listPools, enabled: isAdmin && !monitoring })
  const pools = poolsQuery.data?.items ?? []
  const poolOptions = pools.length ? pools : [{ id: 'builtin:default', code: DEFAULT_POOL, name: '默认资源池' }]

  const workerQuery = useQuery({ queryKey: ['worker', id], queryFn: () => getWorker(id), refetchInterval: 10_000, enabled: Boolean(id) })
  const resourcesQuery = useQuery({ queryKey: ['worker-resources', id], queryFn: () => getWorkerResources(id), refetchInterval: 10_000, enabled: Boolean(id) && !monitoring })
  const regionsQuery = useQuery({ queryKey: ['regions'], queryFn: listRegions, enabled: !monitoring })
  const worker = workerQuery.data
  const supportsUpgrade = Boolean(worker?.agent_capabilities?.includes('agent_upgrade_v1'))
  const supportsRcloneUpgrade = supportsUpgrade && worker?.agent_capabilities?.includes('rclone_upgrade_v1')
  const operatorDisabled = worker?.scheduling_disabled && worker.scheduling_reason === 'operator_disabled'
  const upgradeQuery = useQuery({ queryKey: ['worker-upgrade', id], queryFn: () => getWorkerUpgrade(id), enabled: isAdmin && Boolean(worker) && !monitoring, refetchInterval: 10_000 })
  const upgrade = upgradeQuery.data?.upgrade
  const progressLabel = upgradeProgressLabel(upgrade)
  const upgradeInProgress = Boolean(progressLabel)
  const awaitingReceipt = upgrade?.awaiting_receipt
  const retryRclone = Boolean(upgrade?.include_rclone && upgrade.target_version === worker?.available_agent_version &&
    ['failed', 'interrupted', 'rolled_back'].includes(upgrade.status))
  async function submitUpgrade(includeRclone: boolean) {
    const target = worker?.available_agent_version
    if (!target || (includeRclone && (!operatorDisabled || awaitingReceipt))) return
    if (!worker || !(await confirmWorkerUpgrade(worker, target, includeRclone))) return
    setSubmittingUpgrade(true)
    try {
      const response = includeRclone ? await upgradeWorkerAgent(id, target, true) : await upgradeWorkerAgent(id, target)
      setShowRcloneUpgrade(false)
      queryClient.setQueryData(['worker-upgrade', id], response)
      await upgradeQuery.refetch()
    } catch (error) {
      await alertDialog({ title: '升级请求失败', message: error instanceof Error ? error.message : String(error), tone: 'warning' })
    } finally {
      setSubmittingUpgrade(false)
    }
  }
  const snapshot = resourcesQuery.data?.snapshot
  const summary = resourcesQuery.data?.resource_summary || worker?.resource_summary
  const connection = worker ? connectionOf(worker) : ''
  const waitingToResume = operatorDisabled && upgrade?.include_rclone && (upgradeInProgress || awaitingReceipt)
  const actionDisabled = !can('worker.update') || !worker || Boolean(schedulingBlock(worker, upgrade))

  async function refresh() {
    await Promise.all(['worker', 'worker-resources'].map(key =>
      queryClient.invalidateQueries({ queryKey: [key, id] })))
  }

  async function toggleScheduling() {
    if (!worker) return
    const disabled = !worker.scheduling_disabled
    if (disabled && !(await confirmDialog({ title: '禁止调度', message: '禁止调度后，该工作节点不再接收新分片（在途分片将继续完成）。', tone: 'warning', confirmText: '禁止调度' }))) return
    try {
      await setWorkerScheduling(id, disabled)
      await refresh()
    } catch (error) {
      await alertDialog({ title: disabled ? '禁止调度失败' : '恢复调度失败', message: error instanceof Error ? error.message : String(error), tone: 'warning' })
    }
  }

  function openEdit() {
    if (!worker) return
    setMaxShards(String(worker.max_shards || 8))
    setConfigRegion(worker.region || '')
    setConfigPool(worker.pool || DEFAULT_POOL)
    setEditing(true)
  }

  async function saveEdit() {
    const max = Number(maxShards)
    if (!Number.isFinite(max) || max <= 0 || !configRegion) {
      await alertDialog({ title: '参数无效', message: '请检查分片上限和区域配置。', tone: 'warning' })
      return
    }
    await setWorkerScheduling(id, worker?.scheduling_disabled || false, {
      max_shards: max,
      region: configRegion,
      ...(isAdmin ? { pool: configPool } : {}),
    })
    if (isAdmin) await queryClient.invalidateQueries({ queryKey: ['pools'] })
    setEditing(false)
    refresh()
  }

  async function remove() {
    if (!(await confirmDialog({ title: '删除工作节点', message: `确认删除工作节点 ${id}？`, tone: 'danger', confirmText: '删除' }))) return
    await deleteWorker(id)
    navigate('/workers')
  }

  if (workerQuery.isLoading) return <div className="rounded-[var(--radius-card)] border border-border bg-card p-8 text-center text-[14px] text-text-muted">加载中…</div>
  const unavailable = workerQuery.error instanceof ApiError && [401, 403, 404].includes(workerQuery.error.status)
  if (!worker || unavailable) return (
    <div role="alert" className="rounded-card border border-border bg-card p-8 text-center text-sm text-failed">
      {unavailable ? '工作节点不存在或无权访问' : '工作节点加载失败'}
      <div className="mt-3 flex justify-center gap-4 text-brand">
        {!unavailable && <button type="button" onClick={() => void workerQuery.refetch()}>重试</button>}
        <Link to="/workers">返回工作节点列表</Link>
      </div>
    </div>
  )

  const notice = sampleNotice(summary, connection !== 'connected')
  const reasons = notice || resourcesQuery.isError ? [] : pressureMessages(summary)
  const resourceErrors = summary?.resource_errors?.filter(error => error.domain !== 'RESOURCE_DOMAIN_BLOCK_DEVICE') ?? []
  const degradationMessage = resourceDegradationMessage(summary?.resource_observation_degradation_reason)
  const connectionTone = connection === 'connected' ? 'green' as const : 'red' as const
  const cpuValue = summary?.cpu_utilization_ratio == null ? '—' : fmtPercent(summary.cpu_utilization_ratio)
  const memoryValue = summary?.memory_utilization_ratio == null ? '—' : fmtPercent(summary.memory_utilization_ratio)
  const filesystems = snapshot?.filesystems
  const root = filesystems?.find(fs => fs.path === '/' || fs.role === 'root')
    ?? filesystems?.find(fs => fs.mount_point === '/')
  const diskRatio = filesystemUsage(root)?.ratio
  const diskValue = fmtPercent(diskRatio)
  const networkValue = summary?.network_utilization_ratio == null ? '—' : fmtPercent(summary.network_utilization_ratio)
  const hostLoad = snapshot?.host_load
  const loadValue = hostLoad && (hostLoad.load1 != null || hostLoad.load5 != null || hostLoad.load15 != null)
    ? `${fmtNumber(hostLoad.load1)} / ${fmtNumber(hostLoad.load5)} / ${fmtNumber(hostLoad.load15)}`
    : summary?.host_load1 == null ? '—' : fmtNumber(summary.host_load1)
  const cpuCapacityValue = summary?.cpu_capacity_cores == null ? '—' : `${summary.cpu_capacity_cores} cores`
  const memoryScope = summary?.environment === 'RESOURCE_ENVIRONMENT_CONTAINER' ? snapshot?.service_cgroup?.memory : snapshot?.host?.memory
  const memoryTotalValue = memoryScope == null || (memoryScope.limit_bytes == null && memoryScope.total_bytes == null) ? '—' : fmtBytes(memoryScope.limit_bytes ?? memoryScope.total_bytes)
  const rcloneProcess = snapshot?.rclone_process?.process
  const isContainer = summary?.environment === 'RESOURCE_ENVIRONMENT_CONTAINER'
  const isBareMetal = summary?.environment === 'RESOURCE_ENVIRONMENT_BARE_METAL'

  return <div className="space-y-4">
    {workerQuery.isRefetchError && <div role="alert" className="flex gap-3 text-sm text-warn">
      节点刷新失败，当前显示上次获取的数据
      <button type="button" className="text-brand hover:underline" onClick={() => void workerQuery.refetch()}>重试</button>
    </div>}
    <div className="flex flex-wrap items-center gap-3 rounded-[var(--radius-card)] border border-border bg-card px-4 py-3 shadow-[var(--shadow-card)]">
      <Link to="/workers" aria-label="返回" className="flex h-8 w-8 shrink-0 items-center justify-center rounded-[var(--radius-control)] border border-border-strong bg-card text-text-sub transition-colors hover:border-text-hint hover:bg-surface-sub hover:text-brand"><ArrowLeftIcon /></Link>
      <div className="min-w-[240px] flex-1">
        <div className="flex items-center gap-2">
          <div className="truncate font-mono text-[19px] font-bold tracking-tight text-text">{worker.id}</div>
          {!monitoring && progressLabel && <StatusBadge tone="amber" pulsing={upgrade?.status === 'running'}>{progressLabel}</StatusBadge>}
        </div>
        <div className="mt-0.5 text-[14px] text-text-muted">工作节点 · {worker.region || '未上报区域'} · {worker.node_uid || '节点信息未上报'}</div>
      </div>
      {!monitoring && <div className="flex flex-wrap items-center gap-2">
        <RefreshButton onClick={refresh} />
        {isAdmin && supportsUpgrade && worker.upgrade_available && <button type="button" disabled={submittingUpgrade || upgradeInProgress} onClick={() => submitUpgrade(false)} className="h-8 rounded-[var(--radius-control)] border border-brand-border bg-card px-3 text-[13px] text-brand-hover disabled:opacity-50">升级 Agent</button>}
        {isAdmin && supportsRcloneUpgrade && worker.available_agent_version && <button type="button" disabled={connection !== 'connected' || submittingUpgrade || upgradeInProgress || awaitingReceipt} aria-describedby={awaitingReceipt ? 'rclone-upgrade-blocked' : undefined} onClick={() => setShowRcloneUpgrade(!showRcloneUpgrade)} aria-expanded={showRcloneUpgrade} className="h-8 rounded-[var(--radius-control)] border border-warn-border bg-card px-3 text-[13px] text-warn disabled:opacity-50">{retryRclone ? '继续升级 Agent 和 rclone' : '升级 Agent 和 rclone'}</button>}
        {can('worker.update') ? <button type="button" disabled={actionDisabled} aria-describedby={waitingToResume ? 'resume-scheduling-blocked' : undefined} onClick={toggleScheduling} className={cn('h-8 rounded-[var(--radius-control)] border border-border-strong bg-card px-3 text-[13px] font-medium text-text-sub hover:border-text-hint hover:bg-surface-sub', actionDisabled && 'cursor-not-allowed opacity-50')}>{worker.scheduling_disabled ? '恢复调度' : '禁止调度'}</button> : null}
        {can('worker.update') ? <button type="button" disabled={connection !== 'connected'} onClick={openEdit} className={cn('h-8 rounded-[var(--radius-control)] border border-border-strong bg-card px-3 text-[13px] font-medium text-text-sub hover:border-text-hint hover:bg-surface-sub', connection !== 'connected' && 'cursor-not-allowed opacity-50')}>修改配置</button> : null}
        {can('worker.delete') && isDeletableOfflineWorker(worker) ? <button type="button" onClick={remove} className="h-8 rounded-[var(--radius-control)] border border-danger-border bg-card px-3 text-[13px] font-medium text-failed hover:border-danger-border hover:bg-danger-bg">删除</button> : null}
      </div>}
    </div>

    {panels?.length ? <nav className="dm-detail-tabs" aria-label="工作节点详情分页">
      <Link aria-current={!monitoring ? 'page' : undefined} to={tabLink(false)}>概览</Link>
      <Link aria-current={monitoring ? 'page' : undefined} to={tabLink(true)}>监控</Link>
    </nav> : null}
    {monitoring && panels ? <WorkerHistory worker={id} panels={panels}/> : <>
    {waitingToResume && <p id="resume-scheduling-blocked" className="text-sm text-warn">请等待 Agent 和 rclone 升级结果返回后再恢复调度。</p>}
    {showRcloneUpgrade && isAdmin && supportsRcloneUpgrade && <div className="flex flex-wrap items-center gap-3 rounded-[var(--radius-card)] border border-warn-border p-3 text-sm">
      <span>正在执行的分片将失败，升级完成后可手动重试。</span>
      <button disabled={!operatorDisabled || connection !== 'connected' || submittingUpgrade || upgradeInProgress || awaitingReceipt} onClick={() => submitUpgrade(true)} className="rounded-[var(--radius-control)] border px-3 py-1 disabled:opacity-50">确认升级</button>
      {!operatorDisabled && <span>请先点击「禁止调度」。</span>}
    </div>}
    {degradationMessage ? <div className="flex items-start gap-2.5 rounded-[var(--radius-card)] border border-warn-border bg-warn-bg p-3"><span className="mt-0.5 flex h-6 w-6 shrink-0 items-center justify-center rounded-full bg-queued text-card"><WarningIcon size={14} /></span><div className="min-w-0 flex-1"><div className="text-[14px] font-semibold text-warn">资源观测不可用</div><div className="mt-1 break-all text-[14px] text-warn">{degradationMessage}</div></div></div> : null}
    {resourceErrors.length > 0 ? <div className="flex items-start gap-2.5 rounded-[var(--radius-card)] border border-warn-border bg-warn-bg p-3"><span className="mt-0.5 flex h-6 w-6 shrink-0 items-center justify-center rounded-full bg-queued text-card"><WarningIcon size={14} /></span><div className="min-w-0 flex-1"><div className="text-[14px] font-semibold text-warn">资源采集异常 — {resourceErrors.length} 项</div><div className="mt-1 text-[14px] text-warn">部分资源暂时无法读取，详细错误见下方。</div></div></div> : null}

    <div className="rounded-[var(--radius-card)] border border-border bg-card px-[18px] py-[16px] shadow-[var(--shadow-card)]">
      <div className="dm-card-scroll">
      <div className="grid min-w-[760px] grid-cols-4 gap-x-5 gap-y-4">
        <InfoRow label="连接状态" value={<span className="inline-flex items-center gap-1.5"><StatusBadge tone={connectionTone}>{connection === 'connected' ? '已连接' : '已断开'}</StatusBadge>{connection === 'connected' ? <span className="breath-dot" aria-hidden="true" /> : null}</span>} />
        <InfoRow label="调度状态" value={<StatusBadge tone={worker.scheduling_disabled ? 'amber' : 'green'}>{worker.scheduling_disabled ? '已禁止' : '可调度'}</StatusBadge>} hint={worker.scheduling_reason || undefined} />
        <InfoRow label="部署环境" value={<div className="flex flex-wrap gap-1.5"><StatusBadge tone="blue">{envLabel(summary?.environment)}</StatusBadge><StatusBadge tone="gray">{cgroupLabel(summary?.cgroup_mode)}</StatusBadge></div>} />
        <InfoRow label="区域" value={worker.region || '未上报区域'} />
        {isAdmin ? <InfoRow label="资源池" value={pools.find((p) => p.code === (worker.pool || DEFAULT_POOL))?.name ?? (worker.pool || DEFAULT_POOL)} /> : null}
        <InfoRow label="节点 UID" value={<span className="font-mono text-[12.5px]">{worker.node_uid || '—'}</span>} />
        <InfoRow label="IP 地址" value={<span className="font-mono text-[12.5px]">{worker.ip_address || '—'}</span>} />
        <InfoRow label="活跃分片" value={`${worker.active_shards ?? 0} / ${worker.max_shards || '—'}`} />
        <InfoRow label="Agent 版本" value={worker.agent_version || '—'} />
        <InfoRow label="Agent 发布版本" value={worker.available_agent_version
          ? `${worker.available_agent_version}${worker.upgrade_available ? '（版本不同）' : ''}`
          : '未获取'} />
        {isAdmin && upgrade && <InfoRow label="最近 Agent 升级" value={<>
          <div>{upgrade.include_rclone ? 'Agent 和 rclone · ' : ''}{upgrade.target_version} · {upgradeStatus[upgrade.status] ?? upgrade.status}</div>
          {supportsRcloneUpgrade && awaitingReceipt && <div id="rclone-upgrade-blocked">正在等待当前 Agent 回报上次升级结果，暂时无法发起新的 rclone 升级。</div>}
          {upgrade.batch_id && <Link className="text-brand-hover" to={`/workers?upgrade_batch=${upgrade.batch_id}`}>查看升级批次</Link>}
          {upgrade.command_id && <div className="break-all font-mono text-xs text-text-muted">请求 {upgrade.command_id}</div>}
          {upgrade.detail && <div className="break-words">{upgrade.detail}</div>}
        </>} />}
        {isAdmin && worker.upgrade_available && !supportsUpgrade && <InfoRow label="升级方式" value="在节点运行一键安装命令" />}
        <InfoRow label="rclone 版本" value={worker.rclone_version || '—'} />
        <InfoRow label="rclone PID" value={rcloneProcess?.pid == null ? '—' : String(rcloneProcess.pid)} />
        <InfoRow label="rclone CPU 使用量" value={fmtCpuUsage(summary?.rclone_cpu_usage_cores)} />
        <InfoRow label="rclone 内存" value={fmtBytes(rcloneProcess?.resident_memory_bytes)} />
        <InfoRow label="rclone 读字节" value={fmtBytes(rcloneProcess?.read_bytes_total)} />
        <InfoRow label="rclone 写字节" value={fmtBytes(rcloneProcess?.write_bytes_total)} />
        <InfoRow label="rclone 线程" value={rcloneProcess?.threads == null ? '—' : String(rcloneProcess.threads)} />
        <InfoRow label="最近通信" value={fmtTime(worker.last_seen)} />
        <InfoRow label="资源采样时间" value={fmtTime(summary?.sampled_at || worker.metrics_sampled_at)} />
      </div>
      </div>
    </div>

    <ResourceCard title="资源概览">
      {reasons.length > 0 && <div className="mb-3 break-all rounded-control bg-surface-sub p-3 text-sm">
        <strong className={summary?.pressure_state === 'critical' ? 'text-failed' : 'text-warn'}>
          {summary?.pressure_state === 'recovering' ? '资源恢复中' : summary?.pressure_state === 'critical' ? '资源压力严重' : '资源压力高'} · 触发原因
        </strong>
        {reasons.map((reason, index) => <div key={index}>{reason}</div>)}
      </div>}
      {summary && (resourcesQuery.isError
        ? <button type="button" className="mb-3 text-sm text-warn hover:underline" onClick={() => void resourcesQuery.refetch()}>资源刷新失败，当前显示已有数据，点击重试</button>
        : notice && <p className="mb-3 text-sm text-text-muted">{notice}</p>)}
      {summary ? (
        <div className="grid min-w-[720px] grid-cols-[repeat(6,minmax(0,1fr))_1.65fr] gap-3">
          <StatBox ratio={summary.cpu_utilization_ratio} value={cpuValue} label="CPU 使用率" color="var(--color-brand)" />
          <StatBox value={cpuCapacityValue} label="CPU 总量" />
          <StatBox ratio={summary.memory_utilization_ratio} value={memoryValue} label="内存使用率" color="var(--color-violet)" />
          <StatBox value={memoryTotalValue} label="内存总量" />
          <StatBox ratio={diskRatio} value={diskValue} label="系统盘已用" />
          <StatBox ratio={summary.network_utilization_ratio} value={networkValue} label="网络使用率" color="var(--color-teal)" />
          <StatBox value={loadValue} label="负载（1/5/15 分钟平均值）" valueClass="text-[14px]" />
        </div>
      ) : <div className="py-6 text-center text-[13px] text-text-muted">
        {resourcesQuery.isLoading ? '正在读取资源数据…' : resourcesQuery.isError
          ? <button type="button" className="text-brand hover:underline" onClick={() => void resourcesQuery.refetch()}>资源数据加载失败，点击重试</button>
          : '暂无资源数据'}
      </div>}
    </ResourceCard>

    {resourceErrors.length > 0 ? <ResourceCard title="资源采集错误"><div className="dm-table-scroll"><table className="dm-data-table min-w-[520px] text-left"><thead><tr className="bg-surface-sub text-[12px] font-semibold tracking-wide text-text-muted"><th className="px-3.5 py-2.5">资源域</th><th className="px-3.5 py-2.5">范围</th><th className="px-3.5 py-2.5">错误码</th><th className="px-3.5 py-2.5">说明</th></tr></thead><tbody>{resourceErrors.map((error, index) => <tr key={`${error.domain}-${error.scope_id}-${index}`} className="border-b border-border text-[13px] text-warn"><td className="px-3.5 py-2.5">{error.domain}</td><td className="px-3.5 py-2.5 font-mono text-[12.5px]">{error.scope_id || '—'}</td><td className="px-3.5 py-2.5">{error.code}</td><td className="px-3.5 py-2.5 break-all">{error.message || '—'}</td></tr>)}</tbody></table></div></ResourceCard> : null}

    <RcloneInfoCard info={snapshot?.rclone_info} />

    <div className="grid gap-4 lg:grid-cols-2"><ScopeCard title="服务 cgroup" scope={snapshot?.service_cgroup} scopeType="service" cpuUsageCores={isContainer ? summary?.cpu_usage_cores : summary?.service_cpu_usage_cores} cpuCapacityCores={isContainer ? summary?.cpu_capacity_cores : summary?.service_cpu_capacity_cores} cpuUtilizationRatio={isContainer ? summary?.cpu_utilization_ratio : summary?.service_cpu_utilization_ratio} /><ScopeCard title="Host" scope={snapshot?.host} scopeType="host" cpuUsageCores={isBareMetal ? summary?.cpu_usage_cores : undefined} cpuCapacityCores={isBareMetal ? summary?.cpu_capacity_cores : undefined} cpuUtilizationRatio={isBareMetal ? summary?.cpu_utilization_ratio : undefined} /></div>
    <FilesystemTable items={filesystems} />
    <NetworkTable items={snapshot?.network_interfaces} rates={resourcesQuery.data?.network_interface_rates} lossRates={resourcesQuery.data?.network_packet_loss_rates} />

    {editing ? <div className="fixed inset-0 z-50 flex items-center justify-center bg-text/45 p-4" onClick={() => setEditing(false)}><div className="w-[min(420px,100%)] rounded-[var(--radius-card)] border border-border bg-card p-5 shadow-xl" onClick={(event) => event.stopPropagation()}><h3 className="mb-4 text-[15px] font-semibold text-text">修改工作节点配置</h3><label className="mb-2 block text-[13px] font-medium text-text-sub">分片上限</label><input value={maxShards} onChange={(event) => setMaxShards(event.target.value)} type="number" min={1} className="mb-3 w-full rounded-[var(--radius-card)] border border-border-strong px-2.5 py-1.5 text-[13px] outline-none focus:border-brand-border" /><label className="mb-2 block text-[13px] font-medium text-text-sub">区域</label><select value={configRegion} onChange={(event) => setConfigRegion(event.target.value)} className="mb-4 w-full rounded-[var(--radius-card)] border border-border-strong bg-card px-2.5 py-1.5 text-[13px] outline-none focus:border-brand-border">{(regionsQuery.data?.items || []).map((region) => <option key={region.id} value={region.code}>{region.name || region.code}</option>)}</select>{isAdmin ? <><label className="mb-2 block text-[13px] font-medium text-text-sub">资源池</label><select aria-label="资源池" value={configPool} onChange={(event) => setConfigPool(event.target.value)} className="mb-4 w-full rounded-[var(--radius-card)] border border-border-strong bg-card px-2.5 py-1.5 text-[13px] outline-none focus:border-brand-border">{poolOptions.map((pool) => <option key={pool.id} value={pool.code}>{pool.name || pool.code}</option>)}</select></> : null}<div className="flex justify-end gap-2"><button type="button" onClick={() => setEditing(false)} className="rounded-[var(--radius-card)] border border-border-strong bg-card px-3 py-1.5 text-[13px] text-text-sub hover:bg-surface-sub">取消</button><button type="button" onClick={saveEdit} className="rounded-[var(--radius-card)] bg-brand px-3 py-1.5 text-[13px] font-medium text-card hover:bg-brand-hover">保存</button></div></div></div> : null}
    </>}
  </div>
}
