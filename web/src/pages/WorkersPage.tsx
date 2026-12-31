import { connected, connectionOf, isDeletableOfflineWorker, runWorkerBatch, schedulingBlock } from '@/lib/workerState'
import { sampleNotice, pressureMessages } from '@/lib/workerObservation'
import { fmtTime } from '@/lib/format'
import { useColumns } from '@/components/shared/ColumnPicker'
import { WorkerIcon } from '@/components/layout/icons'
import { ListStateRow } from '@/components/shared/ListState'
import { useEffect, useMemo, useState } from 'react'
import { WorkerUpgradeBatchPanel } from './WorkerUpgradeBatchPanel'
import { Link, useSearchParams } from 'react-router-dom'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { listWorkers, deleteWorker, setWorkerScheduling, getWorkerUpgrade, upgradeWorkerAgent } from '@/api/workers'
import { listRegions } from '@/api/regions'
import { listPools, DEFAULT_POOL } from '@/api/pools'
import type { Worker } from '@/api/types'
import { useAuthStore } from '@/stores/auth'
import { StatusBadge } from '@/components/shared/StatusBadge'
import { StatPill } from '@/components/shared/StatPill'
import { FilterChips } from '@/components/shared/FilterChips'
import { FilterPopover, type FilterOption } from '@/components/shared/FilterPopover'
import { Pager } from '@/components/shared/Pager'
import { RefreshButton } from '@/components/shared/RefreshButton'
import { confirmDialog, alertDialog } from '@/components/shared/ConfirmDialog'
import { toast } from '@/components/shared/Toast'
import { confirmWorkerUpgrade, hasAgentUpgrade, upgradeProgressLabel, upgradeStatus } from '@/lib/workerUpgrade'
import { cn } from '@/lib/utils'

const reasonLabels: Record<string, string> = {
  missing_region: '区域缺失（Agent 未配置 region）',
  unknown_region: '区域未识别（Server 无此区域）',
  protocol_incompatible: '协议不兼容（Agent 能力缺失）',
  operator_disabled: '管理员手动禁用',
  remote_config_pending: 'S3/SFTP 远端配置下发中，完成后自动恢复',
  'Agent disconnected': 'Agent 已断连',
}

function reasonLabel(reason?: string) {
  if (!reason) return ''
  return reasonLabels[reason] ?? reason
}

function lastContact(value: string, now: number) {
  const exact = fmtTime(value)
  if (exact === '—') return exact
  const seconds = Math.floor((now - Date.parse(value)) / 1000)
  const relative = !now || seconds < -60 ? exact
    : seconds < 10 ? '刚刚'
    : seconds < 60 ? seconds + ' 秒前'
    : seconds < 3600 ? Math.floor(seconds / 60) + ' 分钟前'
    : seconds < 86400 ? Math.floor(seconds / 3600) + ' 小时前'
    : Math.floor(seconds / 86400) + ' 天前'
  return <time dateTime={value} title={exact} className="whitespace-nowrap tabular-nums">{relative}</time>
}

const PAGE_SIZE = 10
const CLEANUP_PAGE_SIZE = 5

function connectionLabel(connection: string) {
  if (connection === 'connected') return '连接中'
  if (connection === 'disconnected') return '断开连接'
  return connection
}

function healthOf(w: Worker) {
  return w.health_state === 'healthy' || w.health_state === 'unhealthy' ? w.health_state : 'unknown'
}

function deploymentEnvironmentOf(w: Worker) {
  const environment = w.resource_summary?.environment
  if (environment === 'RESOURCE_ENVIRONMENT_CONTAINER' || environment === 'container') return '容器'
  if (environment === 'RESOURCE_ENVIRONMENT_BARE_METAL' || environment === 'bare_metal' || environment === 'bare-metal') return '裸金属'
  return '未知'
}

export function WorkersPage() {
  const queryClient = useQueryClient()
  const can = useAuthStore((s) => s.can)
  const isAdmin = useAuthStore((s) => Boolean(s.user?.is_admin))

  const subject = useAuthStore(s => s.user?.ownership_id || s.user?.username)
  const { visible, hiddenCount, picker } = useColumns('workers.' + subject, {
    ip: 'IP 地址', version: 'Agent / rclone', deployment: '部署方式', region: '区域',
    resources: '资源', config: 'S3/SFTP 远端配置', shards: '活跃/上限', lastSeen: '最近通信',
  })

  const [search, setSearch] = useState('')
  const [upgradeOnly, setUpgradeOnly] = useState(false)
  const [params, setParams] = useSearchParams()
  const initialConnection = params.get('connection')
  const initialHealth = params.get('health')
  const [statusFilters, setStatusFilters] = useState<string[]>(() =>
    initialConnection === 'connected' || initialConnection === 'disconnected' ? [initialConnection] : [])
  useEffect(() => {
    if (!initialConnection && !initialHealth) return
    const next = new URLSearchParams(params)
    next.delete('connection')
    next.delete('health')
    setParams(next, { replace: true })
  }, [initialConnection, initialHealth, params, setParams])
  const regionFilters = useMemo(() => params.getAll('region'), [params])
  const workerID = params.get('worker_id') || ''
  const ipAddress = params.get('ip_address') || ''
  function updateLocator(key: string, values: string[]) {
    const next = new URLSearchParams(params)
    next.delete(key)
    for (const value of values) if (value) next.append(key, value)
    setParams(next, { replace: true, preventScrollReset: true })
    setPage(1)
  }
  function setRegionFilters(values: string[]) {
    updateLocator('region', values)
  }
  const [healthFilters, setHealthFilters] = useState<string[]>(() =>
    initialHealth === 'attention' ? ['unhealthy', 'unknown'] : initialHealth === 'healthy' ? ['healthy'] : [])
  const [page, setPage] = useState(1)
  const [submittedUpgrades, setSubmittedUpgrades] = useState<Record<string, string>>({})
  const [batchBusy, setBatchBusy] = useState(false)
  const [selected, setSelected] = useState<Set<string>>(new Set())
  const [editing, setEditing] = useState<Worker | null>(null)
  const [maxShards, setMaxShards] = useState('')
  const [configRegion, setConfigRegion] = useState('')
  const [configPool, setConfigPool] = useState(DEFAULT_POOL)

  const workersQuery = useQuery({
    queryKey: ['workers'],
    queryFn: listWorkers,
    refetchInterval: 10_000,
  })
  const regionsQuery = useQuery({
    queryKey: ['regions'],
    queryFn: listRegions,
  })

  const workers = workersQuery.data ?? []
  useEffect(() => {
    if (!workersQuery.data) return
    const ids = new Set(workersQuery.data.map(w => w.id))
    setSelected(prev => {
      const next = new Set([...prev].filter(id => ids.has(id)))
      return next.size === prev.size ? prev : next
    })
  }, [workersQuery.data])
  const regions = regionsQuery.data?.items ?? []
  const regionName = (code?: string) =>
    code ? regions.find((r) => r.code === code)?.name ?? code : '未上报区域'
  const poolsQuery = useQuery({
    queryKey: ['pools'],
    queryFn: listPools,
    enabled: isAdmin,
  })
  const pools = poolsQuery.data?.items ?? []
  const poolName = (code?: string) => {
    const value = code || DEFAULT_POOL
    return pools.find((p) => p.code === value)?.name ?? value
  }

  const counts = useMemo(() => ({
    all: workers.length,
    upgradable: workers.filter((w) => w.upgrade_available).length,
    connected: workers.filter(connected).length,
    disconnected: workers.filter(w => !connected(w)).length,
    deletableOffline: workers.filter(isDeletableOfflineWorker).length,
  }), [workers])

  const filtered = useMemo(() => {
    const q = search.trim().toLowerCase()
    return workers.filter((w) => {
      if (workerID && !w.id.toLowerCase().includes(workerID.trim().toLowerCase())) return false
      if (ipAddress && !w.ip_address?.includes(ipAddress.trim())) return false
      if (upgradeOnly && !w.upgrade_available) return false
      if (statusFilters.length && !statusFilters.includes(connectionOf(w))) return false
      if (regionFilters.length && !regionFilters.includes(w.region || '')) return false
      if (healthFilters.length && !healthFilters.includes(healthOf(w))) return false
      if (q) {
        const haystack = [w.id, w.node_uid, w.ip_address].filter(Boolean).join(' ').toLowerCase()
        if (!haystack.includes(q)) return false
      }
      return true
    })
  }, [workers, search, workerID, ipAddress, statusFilters, regionFilters, healthFilters, upgradeOnly])

  const totalPages = Math.max(1, Math.ceil(filtered.length / PAGE_SIZE))
  const safePage = Math.min(page, totalPages)
  const pageRows = filtered.slice((safePage - 1) * PAGE_SIZE, safePage * PAGE_SIZE)

  const allChecked = pageRows.length > 0 && pageRows.every((w) => selected.has(w.id))
  const someChecked = pageRows.some((w) => selected.has(w.id))

  function toggleAll() {
    setSelected((prev) => {
      const next = new Set(prev)
      if (allChecked) pageRows.forEach((w) => next.delete(w.id))
      else pageRows.forEach((w) => next.add(w.id))
      return next
    })
  }

  function toggleOne(id: string) {
    setSelected((prev) => {
      const next = new Set(prev)
      next.has(id) ? next.delete(id) : next.add(id)
      return next
    })
  }

  async function refresh() {
    await Promise.all(['workers', 'regions', 'worker-upgrade'].map(key =>
      queryClient.invalidateQueries({ queryKey: [key] })))
  }

  async function executeBatch(targets: Worker[], action: (id: string) => Promise<unknown>) {
    setBatchBusy(true)
    try {
      const failures = await runWorkerBatch(targets, action)
      const succeeded = new Set(targets.filter(w => !failures.has(w.id)).map(w => w.id))
      setSelected(prev => new Set([...prev].filter(id => !succeeded.has(id))))
      await refresh()
      if (failures.size) {
        await alertDialog({
          title: '部分工作节点操作失败',
          message: <><p>成功 {succeeded.size} 个，失败 {failures.size} 个</p>
            <ul className="max-h-64 overflow-auto">{Array.from(failures, ([id, reason]) => <li key={id}>{id}：{reason}</li>)}</ul></>,
          tone: 'warning',
        })
      }
      return failures.size === 0
    } finally {
      setBatchBusy(false)
    }
  }

  async function doBulk(action: 'disable' | 'enable' | 'delete') {
    const targets = workers.filter((w) => selected.has(w.id))
    const usable = targets.filter((w) => {
      if (action === 'delete') return isDeletableOfflineWorker(w)
      const cached = queryClient.getQueryData<Awaited<ReturnType<typeof getWorkerUpgrade>>>(['worker-upgrade', w.id])
      return !schedulingBlock(w, cached?.upgrade)
    })
    if (!usable.length) {
      await alertDialog({ title: '无法执行', message: action === 'delete' ? '请先选中已离线的工作节点' : '没有可操作的节点，请检查连接、健康和调度限制', tone: 'warning' })
      return
    }
    const skipped = targets.length - usable.length
    const ok = await confirmDialog({
      title: action === 'delete' ? '批量删除工作节点' : action === 'disable' ? '禁止工作节点调度' : '恢复工作节点调度',
      message: (action === 'delete'
        ? `确认删除选中的 ${usable.length} 个离线工作节点？`
        : `确认${action === 'disable' ? '禁止' : '恢复'}选中 ${usable.length} 个工作节点的调度？`) + (skipped ? ` 将跳过 ${skipped} 个不符合条件的节点。` : ''),
      tone: action === 'delete' ? 'danger' : 'warning',
      confirmText: action === 'delete' ? '删除' : '确认',
    })
    if (!ok) return

    await executeBatch(usable, action === 'delete' ? deleteWorker : id => setWorkerScheduling(id, action === 'disable'))
  }

  async function cleanupOfflineWorkers() {
    const offlineWorkers = workers.filter(isDeletableOfflineWorker)
    if (!offlineWorkers.length) {
      await alertDialog({ title: '无法执行', message: '当前没有可清理的离线工作节点', tone: 'warning' })
      return
    }
    if (!(await confirmDialog({
      title: '清理离线工作节点',
      message: <OfflineWorkerCleanupList workers={offlineWorkers} regionName={regionName} />,
      tone: 'danger',
      confirmText: '全部删除',
      durationMs: 60_000,
    }))) return

    if (await executeBatch(offlineWorkers, deleteWorker)) {
      toast(`已清理 ${offlineWorkers.length} 个离线工作节点`, 'success')
    }
  }

  async function toggleScheduling(w: Worker) {
    const disable = !w.scheduling_disabled
    if (disable && !(await confirmDialog({ title: '禁止调度', message: '禁止调度后，该工作节点不再接收新分片（在途分片将继续完成）。', tone: 'warning', confirmText: '禁止调度' }))) return
    try {
      await setWorkerScheduling(w.id, disable)
      await refresh()
    } catch (error) {
      toast(`${w.id} ${disable ? '禁止调度' : '恢复调度'}失败：${error instanceof Error ? error.message : String(error)}`, 'error')
    }
  }

  async function removeWorker(w: Worker) {
    if (!(await confirmDialog({ title: '删除工作节点', message: `确认删除工作节点 ${w.id}？`, tone: 'danger', confirmText: '删除' }))) return
    await deleteWorker(w.id)
    refresh()
  }

  function openEdit(w: Worker) {
    setEditing(w)
    setMaxShards(String(w.max_shards || 8))
    setConfigRegion(w.region || '')
    setConfigPool(w.pool || DEFAULT_POOL)
  }

  async function saveEdit() {
    if (!editing) return
    const max = Number(maxShards)
    if (!Number.isFinite(max) || max <= 0 || !configRegion) {
      await alertDialog({ title: '参数无效', message: '请检查分片上限和区域配置。', tone: 'warning' })
      return
    }
    await setWorkerScheduling(editing.id, editing.scheduling_disabled, {
      max_shards: max,
      region: configRegion,
      ...(isAdmin ? { pool: configPool } : {}),
    })
    setEditing(null)
    refresh()
    if (isAdmin) await queryClient.invalidateQueries({ queryKey: ['pools'] })
  }

  const statusOptions: FilterOption[] = useMemo(() => {
    const values = [...new Set(workers.map(connectionOf))]
    return values.map((v) => ({
      value: v,
      label: v === 'connected' ? '在线' : v === 'disconnected' ? '离线' : v,
      dot: v === 'connected' ? 'var(--color-success)' : v === 'disconnected' ? 'var(--color-failed)' : 'var(--color-queued)',
      count: workers.filter((w) => connectionOf(w) === v).length,
    }))
  }, [workers])

  const regionOptions: FilterOption[] = useMemo(() => {
    const values = [...new Set(workers.map((w) => w.region).filter((v): v is string => Boolean(v)))]
    return values.map((v) => ({
      value: v,
      label: regionName(v),
      dot: 'var(--color-brand)',
      count: workers.filter((w) => w.region === v).length,
    }))
  }, [workers, regions])

  const healthOptions: FilterOption[] = useMemo(() => {
    const values = [...new Set(workers.map((w) => healthOf(w)))]
    return values.map((v) => ({
      value: v,
      label: v === 'healthy' ? '健康' : v === 'unhealthy' ? '不健康' : '未知',
      dot: v === 'healthy' ? 'var(--color-success)' : v === 'unhealthy' ? 'var(--color-failed)' : 'var(--color-queued)',
      count: workers.filter((w) => healthOf(w) === v).length,
    }))
  }, [workers])

  const chips = [
    ...(workerID ? [{ key: 'worker_id', label: workerID, dot: 'var(--color-brand)' }] : []),
    ...(ipAddress ? [{ key: 'ip_address', label: ipAddress, dot: 'var(--color-brand)' }] : []),
    ...statusFilters.map((v) => ({ key: v, label: v === 'connected' ? '在线' : v === 'disconnected' ? '离线' : v, dot: v === 'connected' ? 'var(--color-success)' : 'var(--color-failed)' })),
    ...regionFilters.map((v) => ({ key: `region:${v}`, label: regionName(v), dot: 'var(--color-brand)' })),
    ...healthFilters.map((v) => ({ key: `health:${v}`, label: v === 'healthy' ? '健康' : v === 'unhealthy' ? '不健康' : '未知', dot: v === 'healthy' ? 'var(--color-success)' : 'var(--color-failed)' })),
  ]

  function removeChip(key: string) {
    if (key === 'worker_id' || key === 'ip_address') updateLocator(key, [])
    else if (key.startsWith('region:')) setRegionFilters(regionFilters.filter((v) => `region:${v}` !== key))
    else if (key.startsWith('health:')) setHealthFilters((prev) => prev.filter((v) => `health:${v}` !== key))
    else setStatusFilters((prev) => prev.filter((v) => v !== key))
  }

  const hasFilters = chips.length > 0 || upgradeOnly || !!search.trim()
  function clearChips() {
    setSearch('')
    setUpgradeOnly(false)
    setStatusFilters([])
    const next = new URLSearchParams(params)
    for (const key of ['worker_id', 'ip_address', 'region']) next.delete(key)
    setParams(next, { replace: true, preventScrollReset: true })
    setHealthFilters([])
    setPage(1)
  }

  return (
    <div>
      <div className="mb-4 flex flex-wrap items-center gap-3">
        <h1 className="font-serif text-[22px] font-semibold leading-7 tracking-tight text-text">工作节点管理</h1>
        <div className="ml-auto flex items-center gap-2">
          {picker}
          <RefreshButton onClick={refresh} />
          {can('worker.delete') ? (
            <button
              type="button"
              onClick={cleanupOfflineWorkers}
              disabled={batchBusy || counts.deletableOffline === 0}
              className="h-8 rounded-[var(--radius-control)] border border-danger-border bg-card px-3 text-[13px] font-medium text-failed hover:bg-danger-bg disabled:cursor-not-allowed disabled:opacity-50"
            >
              清理离线工作节点{counts.deletableOffline > 0 ? `（${counts.deletableOffline}）` : ''}
            </button>
          ) : null}
        </div>
      </div>

      {workersQuery.isRefetchError && <div role="alert" className="mb-3 flex items-center gap-3 rounded-control bg-surface-sub px-4 py-2 text-sm text-warn">
        节点刷新失败，当前显示 {fmtTime(workersQuery.dataUpdatedAt ? new Date(workersQuery.dataUpdatedAt).toISOString() : null)} 的数据
        <button type="button" className="text-brand hover:underline" onClick={() => void workersQuery.refetch()}>重试</button>
      </div>}
      <div role="group" aria-label="节点状态" className="dm-task-stats mb-4 grid grid-cols-4 gap-3">
        <StatPill tone="gray" count={counts.all} label="全部" active={!hasFilters} onClick={clearChips} />
        <StatPill tone="green" count={counts.connected} label="在线" active={statusFilters.length === 1 && statusFilters[0] === 'connected'} onClick={() => { setUpgradeOnly(false); setStatusFilters(['connected']); setPage(1) }} />
        <StatPill tone="red" count={counts.disconnected} label="离线" active={statusFilters.length === 1 && statusFilters[0] === 'disconnected'} onClick={() => { setUpgradeOnly(false); setStatusFilters(['disconnected']); setPage(1) }} />

        <StatPill tone="blue" count={counts.upgradable} label="可升级" active={upgradeOnly} onClick={() => { setUpgradeOnly(!upgradeOnly); setStatusFilters([]); setPage(1) }} />
      </div>

      <FilterChips items={chips} onRemove={removeChip} onClear={clearChips} />

      <div className="mb-3 flex flex-wrap items-center gap-3 rounded-card border border-border bg-card p-4 shadow-card">
        <FilterPopover label="区域" options={regionOptions} activeValues={regionFilters} onChange={setRegionFilters} />
        <label className="flex items-center gap-2 text-[13px] text-text-sub">工作节点 ID
          <input className="h-8 w-36 rounded-[var(--radius-control)] border border-border-strong bg-card px-2 text-[13px]" type="search" value={workerID} onChange={e => updateLocator('worker_id', [e.target.value])}/>
        </label>
        <label className="flex items-center gap-2 text-[13px] text-text-sub">IP 地址
          <input className="h-8 w-36 rounded-[var(--radius-control)] border border-border-strong bg-card px-2 text-[13px]" type="search" value={ipAddress} onChange={e => updateLocator('ip_address', [e.target.value])}/>
        </label>
        <div className="flex min-w-[240px] flex-1 items-center gap-2 rounded-[var(--radius-card)] border border-border-strong bg-card px-3 py-1.5 text-[13px] text-text-sub focus-within:border-brand-border focus-within:ring-[3px] focus-within:ring-brand/10">
          <input
            value={search}
            onChange={(e) => { setSearch(e.target.value); setPage(1) }}
            placeholder="搜索工作节点 ID / NODE NAME / IP..."
            className="w-full border-none bg-transparent text-[13px] text-text outline-none placeholder:text-text-muted"
          />
        </div>
      </div>

      {selected.size > 0 && (
        <div className="mb-3 flex items-center gap-2 rounded-[var(--radius-card)] border border-brand-border bg-info-bg px-3 py-2">
          <span className="mr-auto text-[13px] font-semibold text-brand-hover">已选 {selected.size} 个工作节点</span>
          {can('worker.update') && <>
            <button type="button" disabled={batchBusy} onClick={() => doBulk('disable')} className="rounded-[var(--radius-control)] border border-border-strong bg-card px-2.5 py-1 text-[13px] text-text-sub hover:bg-surface-sub">禁止调度</button>
            <button type="button" disabled={batchBusy} onClick={() => doBulk('enable')} className="rounded-[var(--radius-control)] border border-border-strong bg-card px-2.5 py-1 text-[13px] text-text-sub hover:bg-surface-sub">恢复调度</button>
          </>}
          {can('worker.delete') && <button type="button" disabled={batchBusy} onClick={() => doBulk('delete')} className="rounded-[var(--radius-control)] border border-danger-border bg-card px-2.5 py-1 text-[13px] text-failed hover:bg-danger-bg">删除</button>}
        </div>
      )}

      {isAdmin && <WorkerUpgradeBatchPanel selected={workers.filter(w => selected.has(w.id))} onQueued={() => setSelected(new Set())} />}

      <div className="overflow-hidden rounded-[var(--radius-card)] border border-border bg-card shadow-[var(--shadow-card)]">
        <div className="dm-table-scroll @container">
          <table style={hiddenCount ? { minWidth: Math.max(680, 1180 - hiddenCount * 100) } : undefined} className="dm-data-table dm-table-workers text-left">
            <thead>
              <tr className="bg-surface-sub text-[12px] font-semibold uppercase tracking-wide text-text-muted">
                <th className="dm-pin-1 w-9 px-3 py-2.5">
                  {can('worker.update') || can('worker.delete') ? (
                    <input
                      type="checkbox"
                      checked={allChecked}
                      ref={(el) => { if (el) el.indeterminate = someChecked && !allChecked }}
                      onChange={toggleAll}
                    />
                  ) : null}
                </th>
                <th className="dm-pin-2 px-3.5 py-2.5">工作节点 ID / NODE NAME</th>
                {visible('ip') && <th className="px-3.5 py-2.5">IP 地址</th>}
                {visible('version') && <th className="px-3.5 py-2.5">Agent / rclone</th>}
                {visible('deployment') && <th className="px-3.5 py-2.5">部署方式</th>}
                {visible('region') && <th className="px-3.5 py-2.5">区域</th>}
                {isAdmin && <th className="px-3.5 py-2.5">资源池</th>}
                <th className="px-3.5 py-2.5">
                  <FilterPopover variant="header" label="连接" options={statusOptions} activeValues={statusFilters} onChange={(v) => { setStatusFilters(v); setPage(1) }} />
                </th>
                <th className="px-3.5 py-2.5">
                  <span className="inline-flex items-center gap-2">
                    <FilterPopover variant="header" label="健康" options={healthOptions} activeValues={healthFilters} onChange={(v) => { setHealthFilters(v); setPage(1) }} />
                    <span>/ 调度</span>
                  </span>
                </th>
                {visible('resources') && <th className="px-3.5 py-2.5">资源</th>}
                {visible('config') && <th className="px-3.5 py-2.5">S3/SFTP 远端配置</th>}
                {visible('shards') && <th className="px-3.5 py-2.5">活跃/上限</th>}
                {visible('lastSeen') && <th title="Server 最近收到节点连接、心跳或任务消息的时间" className="px-3.5 py-2.5">最近通信</th>}
                <th className="px-3.5 py-2.5">操作</th>
              </tr>
            </thead>
            <tbody>
              {workersQuery.isLoading ? (
                <tr><td colSpan={(isAdmin ? 14 : 13) - hiddenCount} className="px-3 py-10 text-center text-[13px] text-text-muted">加载中…</td></tr>
              ) : workersQuery.isError && !workersQuery.data ? (
                <ListStateRow columns={(isAdmin ? 14 : 13) - hiddenCount} icon={<WorkerIcon />} error title="工作节点加载失败"
                  action={<button type="button" onClick={refresh}>重新加载</button>} />
              ) : pageRows.length === 0 && hasFilters ? (
                <ListStateRow columns={(isAdmin ? 14 : 13) - hiddenCount} icon={<WorkerIcon />} title="没有符合条件的工作节点"
                  action={<button type="button" onClick={clearChips}>清除搜索和筛选</button>} />
              ) : pageRows.length === 0 ? (
                <ListStateRow columns={(isAdmin ? 14 : 13) - hiddenCount} icon={<WorkerIcon />} title="暂无工作节点" hint="Agent 连接后，节点会自动显示在这里" />
              ) : (
                pageRows.map((w) => <WorkerRow now={workersQuery.isRefetchError ? 0 : workersQuery.dataUpdatedAt} visible={visible} key={w.id} worker={w} isAdmin={isAdmin}
                  submittedCommand={submittedUpgrades[w.id]}
                  onUpgradeSubmitted={command => setSubmittedUpgrades(previous => ({ ...previous, [w.id]: command }))}
                  regionName={regionName(w.region)} poolName={isAdmin ? poolName(w.pool) : undefined} can={can} selected={selected.has(w.id)} onToggle={() => toggleOne(w.id)} onEdit={() => openEdit(w)} onToggleScheduling={() => toggleScheduling(w)} onDelete={() => removeWorker(w)} />)
              )}
            </tbody>
          </table>
        </div>

        <Pager
          page={safePage}
          totalPages={totalPages}
          start={(safePage - 1) * PAGE_SIZE + 1}
          end={Math.min(safePage * PAGE_SIZE, filtered.length)}
          total={filtered.length}
          onPage={setPage}
        />
      </div>

      {editing && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-text/45" onClick={() => setEditing(null)}>
          <div className="w-96 rounded-[var(--radius-card)] bg-card p-5 shadow-xl" onClick={(e) => e.stopPropagation()}>
            <h3 className="mb-4 text-sm font-semibold text-text">修改工作节点配置</h3>
            <label className="mb-2 block text-[13px] font-medium text-text-sub">分片上限</label>
            <input value={maxShards} onChange={(e) => setMaxShards(e.target.value)} type="number" min={1} className="mb-3 w-full rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 text-[13px]" />
            <label className="mb-2 block text-[13px] font-medium text-text-sub">区域</label>
            <select value={configRegion} onChange={(e) => setConfigRegion(e.target.value)} className="mb-4 w-full rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-1.5 text-[13px]">
              {regions.map((r) => <option key={r.id} value={r.code}>{r.name || r.code}</option>)}
            </select>
            {isAdmin && (
              <>
                <label className="mb-2 block text-[13px] font-medium text-text-sub">资源池</label>
                <select aria-label="资源池" value={configPool} onChange={(e) => setConfigPool(e.target.value)} className="mb-4 w-full rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-1.5 text-[13px]">
                  {(pools.length ? pools : [{ id: 'builtin:default', code: DEFAULT_POOL, name: '默认资源池' }]).map((p) => <option key={p.id} value={p.code}>{p.name || p.code}</option>)}
                </select>
              </>
            )}
            <div className="flex justify-end gap-2">
              <button type="button" onClick={() => setEditing(null)} className="rounded-[var(--radius-control)] border border-border-strong px-3 py-1.5 text-[13px]">取消</button>
              <button type="button" onClick={saveEdit} className="rounded-[var(--radius-control)] bg-brand px-3 py-1.5 text-[13px] text-card">保存</button>
            </div>
          </div>
        </div>
      )}
    </div>
  )
}

function OfflineWorkerCleanupList({ workers, regionName }: { workers: Worker[]; regionName: (code?: string) => string }) {
  const [page, setPage] = useState(1)
  const totalPages = Math.max(1, Math.ceil(workers.length / CLEANUP_PAGE_SIZE))
  const safePage = Math.min(page, totalPages)
  const pageWorkers = workers.slice((safePage - 1) * CLEANUP_PAGE_SIZE, safePage * CLEANUP_PAGE_SIZE)

  return (
    <div className="space-y-2.5">
      <div>确认删除当前 {workers.length} 个离线工作节点？删除后，工作节点重新连接时会自动重新注册。</div>
      <div className="space-y-1.5">
        {pageWorkers.map((worker) => (
          <div key={worker.id} className="rounded-[var(--radius-control)] border border-border-strong bg-surface-sub px-2.5 py-2 text-[12px] leading-5 text-text-sub">
            <div className="flex gap-2">
              <span className="w-[58px] shrink-0 text-text-muted">工作节点 ID</span>
              <span className="min-w-0 break-all font-mono text-text">{worker.id}</span>
            </div>
            <div className="flex gap-2">
              <span className="w-[58px] shrink-0 text-text-muted">Node name</span>
              <span className="min-w-0 break-all font-mono text-text-body">{worker.node_uid || '—'}</span>
            </div>
            <div className="flex flex-wrap gap-x-4 gap-y-0.5">
              <span><span className="text-text-muted">IP </span><span className="font-mono text-text-body">{worker.ip_address || '—'}</span></span>
              <span><span className="text-text-muted">区域 </span><span className="text-text-body">{regionName(worker.region)}</span></span>
            </div>
          </div>
        ))}
      </div>
      {totalPages > 1 && (
        <Pager
          page={safePage}
          totalPages={totalPages}
          start={(safePage - 1) * CLEANUP_PAGE_SIZE + 1}
          end={Math.min(safePage * CLEANUP_PAGE_SIZE, workers.length)}
          total={workers.length}
          onPage={setPage}
        />
      )}
    </div>
  )
}

function WorkerRow({
  now,
  visible,
  worker: w,
  isAdmin,
  submittedCommand,
  onUpgradeSubmitted,
  regionName,
  poolName,
  can,
  selected,
  onToggle,
  onEdit,
  onToggleScheduling,
  onDelete,
}: {
  now: number
  visible: (id: string) => boolean
  worker: Worker
  isAdmin: boolean
  submittedCommand?: string
  onUpgradeSubmitted: (command: string) => void
  regionName: string
  poolName?: string
  can: (c: string) => boolean
  selected: boolean
  onToggle: () => void
  onEdit: () => void
  onToggleScheduling: () => void
  onDelete: () => void
}) {
  const queryClient = useQueryClient()
  const [submittingUpgrade, setSubmittingUpgrade] = useState(false)
  const remoteUpgrade = hasAgentUpgrade(w)
  const canStartUpgrade = isAdmin && remoteUpgrade
  const upgradeHintId = `worker-upgrade-hint-${encodeURIComponent(w.id)}`
  const upgradeHint = ['有可升级版本', w.available_agent_version, remoteUpgrade ? '可远程升级' : '需在节点执行安装命令'].filter(Boolean).join(' · ')
  const upgradeQuery = useQuery({
    queryKey: ['worker-upgrade', w.id],
    queryFn: () => getWorkerUpgrade(w.id),
    enabled: isAdmin,
    refetchInterval: ({ state }) => upgradeProgressLabel(state.data?.upgrade) ? 10_000 : false,
  })
  const upgrade = upgradeQuery.data?.upgrade
  const progressLabel = upgradeProgressLabel(upgrade)
  const failedSubmission = submittedCommand && upgrade?.command_id === submittedCommand &&
    ['failed', 'rolled_back', 'interrupted', 'expired'].includes(upgrade.status)
  const upgradeDisabled = !canStartUpgrade || submittingUpgrade || connectionOf(w) !== 'connected' || !upgradeQuery.data || Boolean(progressLabel)

  async function upgradeAgent() {
    const target = w.available_agent_version
    if (upgradeDisabled || !target || !(await confirmWorkerUpgrade(w, target))) return
    setSubmittingUpgrade(true)
    try {
      const result = await upgradeWorkerAgent(w.id, target)
      await queryClient.cancelQueries({ queryKey: ['worker-upgrade', w.id] })
      onUpgradeSubmitted(result.upgrade.command_id)
      queryClient.setQueryData(['worker-upgrade', w.id], result)
      toast(`${w.id} · ${upgradeStatus[result.upgrade.status] ?? result.upgrade.status}`)
      await queryClient.invalidateQueries({ queryKey: ['workers'] })
    } catch (error) {
      toast(`${w.id} 升级请求失败：${error instanceof Error ? error.message : String(error)}`, 'error')
      await upgradeQuery.refetch()
    } finally {
      setSubmittingUpgrade(false)
    }
  }

  const connection = connectionOf(w)
  const health = healthOf(w)
  const healthy = health === 'healthy'

  // 配置已生效但调度仍被「远端配置下发中」阻塞 = 状态矛盾（下发完成时工作节点
  // 短暂离线/不健康会跳过自动恢复窗口，遗留 remote_config_pending 标记）。
  // 此时调度按钮置灰而配置列不能伪装成「最新」，应显式归为状态异常。
  const configSyncBlocked = w.scheduling_reason === 'remote_config_pending'
  let configTone: 'green' | 'amber' | 'gray' | 'red' = 'gray'
  let configText = '未下发'
  let configTip = 'Agent 尚未同步 S3/SFTP 远端存储配置'
  if (w.pending_config_version) {
    configTone = 'amber'; configText = '应用中'
    configTip = `S3/SFTP 远端配置同步中（${w.pending_config_version.slice(0, 19)}）`
  } else if (w.effective_config_version) {
    if (configSyncBlocked) {
      configTone = 'red'; configText = '状态异常'
      configTip = '配置已同步，但调度仍被「远端配置下发中」阻塞，两者矛盾；通常由下发完成时工作节点短暂离线导致，可等待心跳自动修复或人工核查'
    } else {
      configTone = 'green'; configText = '最新'
      configTip = `已同步 S3/SFTP 远端存储配置 ${w.effective_config_version}`
    }
  }

  const healthTone = healthy ? 'green' : health === 'unhealthy' ? 'red' : 'amber'
  const healthTip = !healthy && w.health_reason ? reasonLabel(w.health_reason) : undefined

  const schedulingDisabled = w.scheduling_disabled
  const schedulingState = w.scheduling_state || (schedulingDisabled ? 'disabled' : 'unknown')
  const scheduling = healthy ? schedulingState : 'unknown'
  const schedulingTone = scheduling === 'enabled' ? 'green' : scheduling === 'disabled' ? 'amber' : 'amber'
  const schedulingLabel = scheduling === 'enabled' ? '可调度' : scheduling === 'disabled' ? '禁调度' : '未知'

  const schedulingActionTitle = reasonLabel(schedulingBlock(w, upgrade))
  const schedulingActionDisabled = Boolean(schedulingActionTitle)

  const isOffline = !connected(w)
  const canDelete = isDeletableOfflineWorker(w)

  return (
    <tr className={cn('group/row border-b border-border text-[13px] text-text transition-colors hover:bg-surface-sub', isOffline && 'text-text-sub opacity-70')}>
      <td className="dm-pin-1 px-3.5 py-2.5 text-center">
        {can('worker.update') || can('worker.delete') ? (
          <input type="checkbox" checked={selected} onChange={onToggle} />
        ) : null}
      </td>
      <td className="dm-pin-2 px-3.5 py-2.5">
        <span className="group relative inline-block">
          <Link to={`/workers/${encodeURIComponent(w.id)}`} aria-describedby={w.upgrade_available ? upgradeHintId : undefined}
            className="relative inline-block font-mono text-[13px] text-brand hover:underline">
            {w.upgrade_available && <span aria-hidden="true" className="absolute -left-2 -top-0.5 size-1.5 rounded-full bg-failed" />}
            {w.id}
          </Link>
          {w.upgrade_available && (
            <span id={upgradeHintId} role="tooltip" className="absolute left-0 top-full z-20 mt-1 hidden w-max max-w-[min(14rem,calc(100cqw-4rem))] whitespace-normal break-words rounded-[var(--radius-control)] bg-slate-800 px-2 py-1 text-xs text-card group-last/row:top-auto group-last/row:bottom-full group-last/row:mb-1 group-hover:block group-focus-within:block">
              {upgradeHint}
            </span>
          )}
        </span>
        <div title={w.node_uid} className="max-w-[200px] truncate font-mono text-[12px] text-text-muted">{w.node_uid || '—'}</div>
      </td>
      {visible('ip') && <td className="px-3.5 py-2.5 font-mono text-[13px]">{w.ip_address || '—'}</td>}
      {visible('version') && <td className="px-3.5 py-2.5">
        <div className="font-mono text-[13px]">{w.agent_version || '—'}</div>
        <div className="font-mono text-[13px] text-text-muted">{w.rclone_version || '—'}</div>
      </td>}
      {visible('deployment') && <td className="px-3.5 py-2.5">
        <StatusBadge tone={deploymentEnvironmentOf(w) === '未知' ? 'amber' : 'gray'}>
          {deploymentEnvironmentOf(w)}
        </StatusBadge>
      </td>}
      {visible('region') && <td className="px-3.5 py-2.5">
        <div>{regionName}</div>
        {w.warnings?.map((warning) => (
          <div key={warning} className="mt-1 flex items-start gap-1 text-[12px] leading-5 text-warn">
            <span aria-hidden="true" className="mt-[1px]">⚠</span>
            <span>{warning}</span>
          </div>
        ))}
      </td>}
      {poolName !== undefined && <td className="px-3.5 py-2.5">{poolName}</td>}
      <td className="px-3.5 py-2.5">
        <span className="inline-flex items-center">
          <StatusBadge tone={connection === 'connected' ? 'green' : connection === 'disconnected' ? 'red' : 'amber'}>
            {connectionLabel(connection)}
          </StatusBadge>
          {connection === 'connected' && <span className="breath-dot" aria-hidden="true" />}
        </span>
      </td>
      <td className="px-3.5 py-2.5">
        <span className="inline-flex items-center gap-1">
          <StatusBadge tone={healthTone} title={healthTip}>{health === 'healthy' ? '健康' : health === 'unhealthy' ? '不健康' : '未知'}</StatusBadge>
          {healthy && schedulingDisabled ? (
            <StatusBadge tone={schedulingTone} title={reasonLabel(w.scheduling_reason)}>{schedulingLabel}</StatusBadge>
          ) : null}
        </span>
        {healthTip && <div className="mt-1 max-w-40 whitespace-normal break-words text-xs leading-4 text-warn">{healthTip}</div>}
      </td>
      {visible('resources') && <td className="px-3.5 py-2.5">
        <WorkerResourceSummary summary={w.resource_summary} offline={isOffline} />
      </td>}
      {visible('config') && <td className="px-3.5 py-2.5">
        <StatusBadge tone={configTone} title={configTip}>{configText}</StatusBadge>
      </td>}
      {visible('shards') && <td className="px-3.5 py-2.5">{w.active_shards ?? 0} / {w.max_shards || 8}</td>}
      {visible('lastSeen') && <td className="px-3.5 py-2.5 text-[13px] text-text-sub">{lastContact(w.last_seen, now)}</td>}
      <td className="px-3.5 py-2.5">
        <div className="flex items-center gap-1 whitespace-nowrap">
          {can('worker.update') ? (
            <button
              type="button"
              disabled={schedulingActionDisabled}
              title={schedulingActionTitle}
              onClick={onToggleScheduling}
              className={cn('rounded-[var(--radius-control)] border border-border-strong px-2 py-1 text-[13px] text-text-sub hover:text-brand', schedulingActionDisabled && 'cursor-not-allowed opacity-50')}
            >
              {w.scheduling_disabled ? '恢复调度' : '禁止调度'}
            </button>
          ) : null}
          {can('worker.update') ? (
            <button
              type="button"
              disabled={connection !== 'connected'}
              title={connection !== 'connected' ? '工作节点已断连，无法操作' : undefined}
              onClick={onEdit}
              className={cn('rounded-[var(--radius-control)] border border-border-strong px-2 py-1 text-[13px] text-text-sub hover:text-brand', connection !== 'connected' && 'cursor-not-allowed opacity-50')}
            >
              修改配置
            </button>
          ) : null}
          {can('worker.delete') && canDelete ? (
            <button type="button" onClick={onDelete} className="rounded-[var(--radius-control)] border border-danger-border px-2 py-1 text-[13px] text-failed hover:bg-danger-bg">
              删除
            </button>
          ) : null}
          {isAdmin && upgradeQuery.isError && (
            <button type="button" onClick={() => upgradeQuery.refetch()} disabled={upgradeQuery.isFetching}
              title={upgradeQuery.error.message}
              className="rounded-[var(--radius-control)] border border-warn-border px-2 py-1 text-[13px] text-warn disabled:opacity-50">
              状态获取失败，重试
            </button>
          )}
          {isAdmin && !upgradeQuery.isError && (remoteUpgrade || progressLabel) && (
            <button type="button" onClick={upgradeAgent} disabled={upgradeDisabled}
              className="whitespace-nowrap rounded-[var(--radius-control)] border border-brand-border px-2 py-1 text-[13px] text-brand-hover hover:bg-info-bg disabled:opacity-50">
              {progressLabel ?? 'Agent升级'}
            </button>
          )}
        </div>
        {isAdmin && failedSubmission && (
          <div role="status" className="mt-1 text-xs text-danger-text">
            {upgradeStatus[upgrade.status]} · <Link to={`/workers/${encodeURIComponent(w.id)}`} className="underline">查看详情</Link>
          </div>
        )}
      </td>
    </tr>
  )
}

function ResourceUsage({ label, ratio, color }: { label: string; ratio?: number; color: string }) {
  const valid = ratio != null && Number.isFinite(ratio) && ratio >= 0
  const high = valid && ratio > 0.8
  const percent = valid ? (ratio * 100).toFixed(0) : null
  return (
    <div className="flex items-center gap-2">
      <span className="w-11 text-text-muted">{label}</span>
      <span aria-hidden="true" className="h-1.5 flex-1 overflow-hidden rounded-full bg-surface-sub">
        {valid && <span className={cn('block h-full rounded-full', high ? 'bg-failed' : color)} style={{ width: `${Math.min(1, ratio) * 100}%` }} />}
      </span>
      <span className={cn('min-w-10 text-right font-medium', high && 'text-failed')}>
        {high && percent === '80' && '>'}{percent == null ? '—' : `${percent}%`}
      </span>
    </div>
  )
}

function WorkerResourceSummary({ summary, offline }: { summary?: Worker['resource_summary']; offline: boolean }) {
  const notice = sampleNotice(summary, offline)
  const { cpu_utilization_ratio: cpu, memory_utilization_ratio: memory, host_load1: load, cpu_capacity_cores: cores } = summary ?? {}
  const hasLoad = load != null && Number.isFinite(load) && load >= 0 && cores != null && Number.isFinite(cores) && cores > 0
  const perCore = hasLoad ? load / cores : null
  const highLoad = perCore != null && perCore > 2
  const loadText = perCore?.toFixed(2) ?? '—'
  const disk = summary?.filesystem_max_used_ratio
  const pressure = notice ? undefined : summary?.pressure_state
  const reasons = pressureMessages(summary)
  const warning = pressure === 'critical' ? '资源压力严重' : pressure === 'high' ? '资源压力高' : pressure === 'recovering' ? '资源恢复中' : ''
  if (!warning && cpu == null && memory == null && disk == null && perCore == null) return <span className="text-[12px] text-text-muted">{notice || '—'}</span>
  return (
    <div className="min-w-[168px] space-y-0.5 text-[12px] leading-4 tabular-nums text-text-body">
      {notice && <div className="text-text-muted" title={fmtTime(summary?.sampled_at)}>{notice}</div>}
      {warning && <span title={reasons.join('\n')} className={cn('font-medium', pressure === 'critical' ? 'text-failed' : 'text-warn')}>{warning}</span>}
      {warning && reasons.length > 0 && <div title={reasons.join('\n')} className="max-w-52 truncate text-text-sub">{reasons[0]}</div>}
      <ResourceUsage label="CPU" ratio={cpu} color="bg-brand" />
      <ResourceUsage label="内存" ratio={memory} color="bg-teal" />
      {disk != null && <div title="已采集文件系统中的最高空间使用率"><ResourceUsage label="磁盘" ratio={disk} color="bg-violet-500" /></div>}
      <div className="flex items-center gap-2" title="宿主机 1 分钟平均负载 ÷ 工作节点可用 CPU 核数">
        <span className="w-11 text-text-muted">负载/核</span>
        <span className="flex-1 text-center text-[11px] text-text-muted">{hasLoad && `${load.toFixed(2)} / ${cores}`}</span>
        <span className={cn('min-w-10 text-right font-medium', highLoad && 'text-failed')}>
          {highLoad && loadText === '2.00' && '>'}{loadText}
        </span>
      </div>
    </div>
  )
}
