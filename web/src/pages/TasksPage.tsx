import { useColumns } from '@/components/shared/ColumnPicker'
import { SyncIcon, LandingIcon, WarmupIcon, InsightIcon } from '@/components/layout/icons'
import { ListStateRow } from '@/components/shared/ListState'
import { keepPreviousData, useQuery, useQueryClient } from '@tanstack/react-query'
import { useEffect, useMemo, useRef, useState } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import { getTaskFacets, listTaskPage, scanTask, stopTask, deleteTask, getTask } from '@/api/tasks'
import { listRemotes } from '@/api/remotes'
import { listRegions } from '@/api/regions'
import { listInsightTasks, getInsightTask, cancelInsightManifest, deleteInsightManifest } from '@/api/manifests'
import { insightStageLabel, isManifestInsight, manifestListingSpeed } from '@/lib/insight'
import type { Task, TaskType } from '@/api/types'
import type { TaskProgress } from '@/api/events'
import { useAuthStore } from '@/stores/auth'
import { useProgressStore } from '@/stores/progress'
import { toast } from '@/components/shared/Toast'
import { StatusBadge } from '@/components/shared/StatusBadge'
import { StatPill } from '@/components/shared/StatPill'
import { FilterChips } from '@/components/shared/FilterChips'
import { FilterPopover, type FilterOption } from '@/components/shared/FilterPopover'
import { Pager } from '@/components/shared/Pager'
import { fmtCount, fmtFileSpeed, fmtSpeed, fmtTime } from '@/lib/format'
import { TASK_STATUS_LABEL, taskIsActive, taskIsQueued, taskIsScanning, taskIsTerminal, taskUsesListScope } from '@/lib/task'
import { cn } from '@/lib/utils'
import { RefreshButton } from '@/components/shared/RefreshButton'
import { confirmDialog } from '@/components/shared/ConfirmDialog'

const PAGE_SIZES = [10, 20, 50, 100]

const TYPE_META: Record<TaskType, { title: string; empty: string; actionPrefix: string }> = {
  sync: { title: '数据同步任务', empty: '暂无同步任务', actionPrefix: 'task' },
  landing: { title: '数据归档任务', empty: '暂无归档任务', actionPrefix: 'landing' },
  warmup: { title: '数据预热任务', empty: '暂无预热任务', actionPrefix: 'warmup' },
  insight: { title: '数据洞察任务', empty: '暂无洞察任务', actionPrefix: 'insight' },
}

const STATUS_DOT: Record<string, string> = {
  pending: 'var(--color-queued)',
  importing: 'var(--color-queued)',
  running: 'var(--color-brand)',
  scanning: 'var(--color-violet)',
  canceling: 'var(--color-queued)',
  deleting: 'var(--color-text-muted)',
  completed: 'var(--color-success)',
  failed: 'var(--color-failed)',
  canceled: 'var(--color-failed)',
  waiting: 'var(--color-queued)',
}

// Badge flags the "其他" filter offers (定时 / 试运行 / 公开)。Values match
// the server's ?flag= vocabulary; the list is ORed so several can be selected
// at once.
const FLAG_META: Record<string, { label: string; dot: string }> = {
  scheduled: { label: '定时', dot: 'var(--color-queued)' },
  dry_run: { label: '试运行', dot: 'var(--color-teal)' },
  public: { label: '公开', dot: 'var(--color-success)' },
}

const PRIORITY_META: Record<string, { label: string; dot: string }> = {
  '2': { label: '紧急', dot: 'var(--color-failed)' },
  '1': { label: '高', dot: 'var(--color-queued)' },
  '0': { label: '默认', dot: 'var(--color-text-muted)' },
  '-1': { label: '低', dot: 'var(--color-text-muted)' },
}

const FILTER_STATUSES: FilterOption[] = [
  { value: 'running', label: '运行中', dot: STATUS_DOT.running },
  { value: 'scanning', label: '扫描中', dot: STATUS_DOT.scanning },
  { value: 'waiting', label: '等待中', dot: STATUS_DOT.waiting },
  { value: 'completed', label: '已完成', dot: STATUS_DOT.completed },
  { value: 'failed', label: '失败', dot: STATUS_DOT.failed },
  { value: 'canceled', label: '已取消', dot: STATUS_DOT.canceled },
]

function taskStatusTone(status: Task['status']) {
  switch (status) {
    case 'completed':
      return 'green' as const
    case 'failed':
    case 'canceled':
      return 'red' as const
    case 'running':
    case 'canceling':
    case 'importing':
      return 'blue' as const
    case 'pending':
    case 'deleting':
      return 'amber' as const
    default:
      return 'gray' as const
  }
}

function insightStatusLabel(task: Task) {
  if (!task.insight_kind || task.insight_kind === 'capacity') return taskIsScanning(task) ? '扫描中' : (TASK_STATUS_LABEL[task.status] || task.status)
  // 阶段文案来自 lib/insight.ts，和详情页共用一份（以前两张表各写一份，同一阶段
  // 列表叫「生成属性中」、详情叫「采集指标」）。
  return insightStageLabel(task)
}

// live.pct and task.progress_pct are the same server-side canonical snapshot.
// The task value is the durable fallback used after an SSE reconnect or page
// refresh; shard/file counters remain statistics, not another pct formula.
function taskPercent(t: Task, live?: TaskProgress) {
  // Manifest insight tasks report absolute counters from the Agent, and the Server
  // turns them into progress_pct only when the denominator is known. Fall back to
  // 0 (not 100) when it is not: a file_list pass has no row total until it ends.
  if (isManifestInsight(t)) return t.status === 'completed' ? 100 : Math.min(Math.max(t.progress_pct ?? 0, 0), 100)
  // A completed task is terminal and authoritative. Its last progress sample
  // may have been emitted before the final shard/result reconciliation, so it
  // must not leave the completed row showing a stale percentage.
  if (t.status === 'completed') return 100
  // Both sources are already canonical server-side percentages; do not
  // recompute from shard/file counters, whose semantics vary by task type.
  if (live && typeof live.pct === 'number') return Math.min(live.pct, 100)
  if (typeof t.progress_pct === 'number') return Math.min(Math.max(t.progress_pct, 0), 100)
  return 0
}

function taskFileDone(t: Task, live?: TaskProgress) {
  // 有效判据用分母：requeue 清零后 live 合法报告 files=0 而 total_files
  // 保留分母，以分子判有效性会让旧持久化计数遮住 live 的 0。
  if (live && live.total_files > 0) return live.files
  return Number(t.shard_files_done ?? t.files_done ?? 0)
}

function taskFileTotal(t: Task, live?: TaskProgress) {
  if (live && live.total_files > 0) return live.total_files
  return Number(t.total_files ?? 0)
}

// Insight tasks only read metadata, so bytes/sec is meaningless — derive the
// files/sec rate from processed file count over the run's elapsed time. Uses
// live progress while running, else the persisted start/finish timestamps.
function insightFileSpeed(t: Task, live?: TaskProgress) {
  if (isManifestInsight(t)) return manifestListingSpeed(t)
  const files = taskFileDone(t, live)
  if (files <= 0) return 0
  const start = t.last_run_at ? new Date(t.last_run_at).getTime() : NaN
  if (Number.isNaN(start)) return 0
  const endRaw = taskIsTerminal(t) ? (t.finished_at || t.updated_at) : undefined
  const end = endRaw ? new Date(endRaw).getTime() : Date.now()
  const elapsed = (end - start) / 1000
  if (elapsed < 1) return 0
  return files / elapsed
}

function remoteNameOf(raw?: string) {
  if (!raw) return ''
  const idx = raw.indexOf(':')
  return idx > 0 ? raw.slice(0, idx) : ''
}

// Debounce the search box so typing doesn't fire a server round-trip per
// keystroke — the list endpoint runs filtering server-side now.
function useDebouncedValue<T>(value: T, delay: number): T {
  const [debounced, setDebounced] = useState(value)
  useEffect(() => {
    const id = window.setTimeout(() => setDebounced(value), delay)
    return () => window.clearTimeout(id)
  }, [value, delay])
  return debounced
}

const REMOTE_TYPE_META: Record<string, string> = {
  local: 'bg-surface-sub text-text-sub',
  sftp: 'bg-teal-bg text-teal',
  s3: 'bg-warn-bg text-warn',
}

// 徽章反映“存储种类”而非传输方式：合并后 local/sftp 走哪种由调度按 region
// 逐分片决定，不再是任务级的固定选择。local 一律呈现「文件系统」，legacy sftp
// 记录仍标 SFTP 以便辨识。与远端管理列表页保持一致。
const REMOTE_TYPE_LABEL: Record<string, string> = {
  local: '文件系统',
  sftp: 'SFTP',
  s3: 'S3',
}

function RemotePathStack({ raw, region, type }: { raw?: string; region?: string; type?: string }) {
  if (!raw) return <span className="text-text-muted">—</span>
  const idx = raw.indexOf(':')
  const typeBadge = type ? (
    <span className={`inline-flex shrink-0 items-center rounded-[var(--radius-control)] px-1.5 py-0.5 text-[12px] font-semibold leading-4 tracking-wide ${REMOTE_TYPE_META[type.toLowerCase()] || 'bg-surface-sub text-text-sub'}`}>{REMOTE_TYPE_LABEL[type.toLowerCase()] || type.toUpperCase()}</span>
  ) : null
  const localBadge = (
      <span className="inline-flex shrink-0 items-center rounded-[var(--radius-control)] bg-surface-sub px-1.5 py-0.5 text-[12px] font-semibold leading-4 tracking-wide text-text-sub">文件系统</span>
    )
  if (idx <= 0) {
    return (
      <div title={raw} className="flex min-w-0 flex-col gap-0.5">
        <span className="flex min-w-0 items-center gap-1.5">
          <span className="min-w-0 truncate font-mono text-[13px] font-medium text-brand">{region || '本机绝对路径'}</span>
          {typeBadge || localBadge}
        </span>
        <span
          title={raw}
          className="line-clamp-2 min-h-[40px] whitespace-normal break-all font-mono text-[13px] leading-5 text-text-muted"
          style={{ display: '-webkit-box', WebkitBoxOrient: 'vertical', WebkitLineClamp: 2 }}
        >{raw}</span>
      </div>
    )
  }
  const path = raw.slice(idx + 1) || '/'
  return (
    <div title={raw} className="flex min-w-0 flex-col gap-0.5">
      <span className="flex min-w-0 items-center gap-1.5">
        <span className="min-w-0 truncate font-mono text-[13px] font-medium text-brand">{region || '—'}</span>
        {typeBadge}
      </span>
      <span
        title={path}
        className="line-clamp-2 min-h-[40px] whitespace-normal break-all font-mono text-[13px] leading-5 text-text-muted"
        style={{ display: '-webkit-box', WebkitBoxOrient: 'vertical', WebkitLineClamp: 2 }}
      >{path}</span>
    </div>
  )
}

// Filters survive a trip into a task detail and back. The list page unmounts
// while the detail page is open, so its useState values are gone by the time
// the user returns. They are kept per category in sessionStorage: per category
// so that sync filters cannot narrow the landing list, and in sessionStorage
// rather than localStorage so a filter never outlives the tab.
//
// Only the filters are stored. Selection and page size are not: restoring a
// stale checkbox selection would leave rows marked that the user cannot see,
// and a remembered page size is a display preference, not a filter.
type StoredFilters = {
  statuses?: string[]
  priorities?: string[]
  mineOnly?: boolean
  ownerSel?: string[]
  scopeFilters?: string[]
  flagFilters?: string[]
  sourceRegions?: string[]
  destRegions?: string[]
  timeField?: 'created' | 'finished' | ''
  timeFrom?: string
  timeTo?: string
  q?: string
  page?: number
}

function filterStorageKey(taskType: TaskType, viewer: string) {
  return `dataflux.tasks.${encodeURIComponent(viewer)}.${taskType}.filters`
}

function loadFilters(taskType: TaskType, viewer: string): StoredFilters {
  try {
    const raw = sessionStorage.getItem(filterStorageKey(taskType, viewer))
    return raw ? (JSON.parse(raw) as StoredFilters) : {}
  } catch {
    // A corrupt entry or a browser with storage disabled must not break the
    // page; the filters simply start empty.
    return {}
  }
}

function saveFilters(taskType: TaskType, viewer: string, filters: StoredFilters) {
  try {
    sessionStorage.setItem(filterStorageKey(taskType, viewer), JSON.stringify(filters))
  } catch {
    // Quota exceeded or storage disabled: the list still works, it just will
    // not remember the filters.
  }
}

export function TasksPage({ taskType }: { taskType: TaskType }) {
  const { user, isAdmin } = useAuthStore()
  const viewer = user?.ownership_id || user?.username || ''
  return <ViewerTasks key={JSON.stringify([viewer, isAdmin()])} taskType={taskType} />
}

function ViewerTasks({ taskType }: { taskType: TaskType }) {
  const queryClient = useQueryClient()
  const { can, isAdmin, user } = useAuthStore()
  const progressMap = useProgressStore((state) => state.progress)
  // IAM 开启后任务的 owner 是 "iam:<subject>"（后端 OwnershipID），username 只是
  // legacy 形态；两者都接受，与后端 User.Owns() 的判定语义保持一致。
  const ownershipId = user?.ownership_id || user?.username || ''
  const isMine = (owner?: string) => !!owner && (owner === ownershipId || owner === user?.username)
  const canManageRow = (task: Task) => !isPlaceholderData && task.read_only !== true && (isAdmin() || isMine(task.owner))
  const meta = TYPE_META[taskType]
  const prefix = meta.actionPrefix
  const canExecute = can(`${prefix}.execute`)
  const canDelete = can(`${prefix}.delete`)
  const canCreate = can(`${prefix}.create`)
  const [compact, setCompact] = useState(false)
  const { visible, hiddenCount, picker } = useColumns(taskType + '.' + ownershipId, {
    speed: '速度', files: '文件数', created: '创建时间', started: '开始时间', finished: '完成时间',
  })
  const columnCount = (canDelete ? 1 : 0) + (compact ? 6 : 11 - hiddenCount + (isAdmin() ? 1 : 0) + (taskType === 'sync' ? 1 : 0))
  const taskNamePinClass = canDelete ? 'dm-pin-2' : 'dm-pin-1'

  // Seeded from the persisted filters so returning from a task detail restores
  // what the user had chosen. Read once on mount: the page is mounted afresh
  // after the detail page closes, which is exactly when this matters.
  const [params, setParams] = useSearchParams()
  const status = params.get('status')
  const [stored] = useState<StoredFilters>(() => {
    if (status === 'all') return {}
    if (status && FILTER_STATUSES.some(option => option.value === status)) return { statuses: [status] }
    return loadFilters(taskType, ownershipId)
  })
  useEffect(() => {
    if (!status) return
    const next = new URLSearchParams(params)
    next.delete('status')
    setParams(next, { replace: true })
  }, [status, params, setParams])
  const [statuses, setStatuses] = useState<string[]>(stored.statuses ?? [])
  const [priorities, setPriorities] = useState<string[]>(stored.priorities ?? [])
  const [mineOnly, setMineOnly] = useState(stored.mineOnly ?? false)
  const [ownerSel, setOwnerSel] = useState<string[]>(stored.ownerSel ?? [])
  const [scopeFilters, setScopeFilters] = useState<string[]>(stored.scopeFilters ?? [])
  // Badge flags (scheduled / dry_run / public), ORed server-side. Kept separate
  // from scope filters because a task can wear several badges at once.
  const [flagFilters, setFlagFilters] = useState<string[]>(stored.flagFilters ?? [])
  const [sourceRegions, setSourceRegions] = useState<string[]>(stored.sourceRegions ?? [])
  const [destRegions, setDestRegions] = useState<string[]>(stored.destRegions ?? [])
  const [timeField, setTimeField] = useState<'created' | 'finished' | ''>(stored.timeField ?? '')
  const [timeFrom, setTimeFrom] = useState(stored.timeFrom ?? '')
  const [timeTo, setTimeTo] = useState(stored.timeTo ?? '')
  const [q, setQ] = useState(stored.q ?? '')
  const debouncedQ = useDebouncedValue(q, 300)
  const [page, setPage] = useState(stored.page ?? 1)
  const [size, setSize] = useState(10)
  const [selected, setSelected] = useState<Set<string>>(new Set())
  // 默认归档目标端来自管理员绑定而非用户选择，列表默认只显示占位；点开后
  // 才展示具体远端/桶/区域，避免把归档桶名暴露成选择目标端必须知道的信息。
  const [revealedDestinations, setRevealedDestinations] = useState<Set<string>>(new Set())

  // Filters belong to one task category. When navigating between sync,
  // landing, warmup, and insight, a status or search filter from the old
  // category must not silently narrow the new list.
  //
  // Skipped on the first render: the task type does not change when the page
  // mounts, and running the reset then would wipe the filters just restored
  // from storage.
  const categoryRef = useRef(taskType)
  useEffect(() => {
    if (categoryRef.current === taskType) return
    // Clear the filters of the category being left, not the one being entered:
    // the latter was seeded from its own storage above.
    sessionStorage.removeItem(filterStorageKey(categoryRef.current, ownershipId))
    categoryRef.current = taskType
    setStatuses([])
    setPriorities([])
    setMineOnly(false)
    setOwnerSel([])
    setScopeFilters([])
    setSourceRegions([])
    setDestRegions([])
    setTimeField('')
    setTimeFrom('')
    setTimeTo('')
    setQ('')
    setPage(1)
    setSelected(new Set())
  }, [taskType])

  // Persist the filters whenever they change so the next mount can restore them.
  useEffect(() => {
    saveFilters(taskType, ownershipId, {
      statuses, priorities, mineOnly, ownerSel, scopeFilters, flagFilters,
      sourceRegions, destRegions, timeField, timeFrom, timeTo, q, page,
    })
  }, [taskType, ownershipId, statuses, priorities, mineOnly, ownerSel, scopeFilters, flagFilters,
      sourceRegions, destRegions, timeField, timeFrom, timeTo, q, page])

  const isInsight = taskType === 'insight'

  const filters = {
    status: statuses.length ? statuses : undefined,
    priority: priorities.length ? priorities : undefined,
    owner: ownerSel.length ? ownerSel : undefined,
    scope: scopeFilters.length ? scopeFilters : undefined,
    flag: flagFilters.length ? flagFilters : undefined,
    sourceRegion: sourceRegions.length ? sourceRegions : undefined,
    destRegion: destRegions.length ? destRegions : undefined,
    timeField: timeField && (timeFrom || timeTo) ? timeField : undefined,
    timeFrom: timeField ? timeFrom || undefined : undefined,
    timeTo: timeField ? timeTo || undefined : undefined,
    q: debouncedQ.trim() || undefined,
    mine: mineOnly || undefined,
  }
  const TaskIcon = { sync: SyncIcon, landing: LandingIcon, warmup: WarmupIcon, insight: InsightIcon }[taskType]
  function clearFilters() {
    setStatuses([])
    setPriorities([])
    setMineOnly(false)
    setOwnerSel([])
    setScopeFilters([])
    setFlagFilters([])
    setSourceRegions([])
    setDestRegions([])
    setTimeField('')
    setTimeFrom('')
    setTimeTo('')
    setPage(1)
  }
  const hasStatusFilter = statuses.length > 0
  // Status is the navigation itself. Without any other narrowing filter the
  // whole visible facets already are the status-ignoring range, so selecting
  // a status needs no range aggregation from the list endpoint.
  const hasNarrowingFilters = Object.entries(filters).some(([key, value]) => key !== 'status' && value !== undefined)
  const listParams = { taskType, page, size, ...filters, includeStatusCounts: hasNarrowingFilters || undefined }
  const { data: listData, isLoading, isPlaceholderData, error } = useQuery({
    queryKey: ['tasks', taskType, 'page', ownershipId, listParams, isAdmin()],
    queryFn: async () => isInsight
      ? listInsightTasks(listParams)
      : { ...await listTaskPage(listParams), facets: undefined },
    placeholderData: (previous, query) => query?.queryKey[1] === taskType && query?.queryKey[3] === ownershipId
      ? keepPreviousData(previous)
      : undefined,
    refetchInterval: (query) => {
      const facets = query.state.data?.facets
      return facets && facets.all > (facets.status.completed ?? 0) + (facets.status.failed ?? 0) ? 30_000 : false
    },
  })

  const tasks = listData?.items ?? []
  const facetQuery = useQuery({
    queryKey: ['task-facets', taskType, ownershipId, user?.username, isAdmin()],
    queryFn: () => getTaskFacets(taskType),
    enabled: !isInsight,
    staleTime: 30_000,
  })
  const serverFacets = isInsight ? listData?.facets : facetQuery.data
  const serverTotal = listData?.total ?? 0

  useEffect(() => { setSelected(new Set()) }, [page, size, statuses, priorities, ownerSel, mineOnly, scopeFilters, flagFilters, sourceRegions, destRegions, debouncedQ, timeField, timeFrom, timeTo])

  const { data: remotesData } = useQuery({ queryKey: ['remotes', 1, 500], queryFn: () => listRemotes(1, 500) })
  const { data: regionsData } = useQuery({ queryKey: ['regions'], queryFn: listRegions })
  const remotes = remotesData?.items ?? []
  const regions = regionsData?.items ?? []
  const regionCodeByRemote = useMemo(() => {
    const m = new Map<string, string>()
    for (const r of remotes) m.set(r.name, String(r.params?.dm_region || ''))
    return m
  }, [remotes])
  const typeByRemote = useMemo(() => {
    const m = new Map<string, string>()
    for (const r of remotes) m.set(r.name, String(r.type || ''))
    return m
  }, [remotes])
  const regionNameByCode = useMemo(() => {
    const m = new Map<string, string>()
    for (const r of regions) m.set(r.code, r.name)
    return m
  }, [regions])
  function remoteTypeLabel(raw?: string) {
    const remote = remoteNameOf(raw)
    if (!remote) return ''
    return typeByRemote.get(remote) || ''
  }
  // Endpoint labels for one task row. The task view already carries the remote
  // name/type/region resolved server-side against the whole remote table, so a
  // published task stays legible even when the viewer may not use its remote
  // (the remotes query below only returns what this viewer is allowed to USE).
  // Only fall back to the local maps when the response lacks those fields,
  // e.g. rows cached before the server started sending them.
  function endpointLabels(task: Task, side: 'source' | 'destination') {
    const raw = side === 'source' ? task.source_fs : task.destination_fs
    const ref = side === 'source' ? task.source_remote : task.destination_remote
    const remote = ref?.name || remoteNameOf(raw)
    const code = ref?.region || regionCodeByRemote.get(remote) || ''
    const region = regionNameByCode.get(code) || code || ''
    // Never leave the endpoint blank: showing the remote name beats a dash, and
    // covers remotes that were deleted after the task was created.
    return {
      region: region || remote,
      type: ref?.type || remoteTypeLabel(raw),
    }
  }

  // With narrowing filters the counts ride on the list request; without them
  // they come from the global facets, which still has to load on first mount.
  const countsPending = hasNarrowingFilters
    ? isPlaceholderData || !listData
    : !serverFacets
  const statusCounts = hasNarrowingFilters ? listData?.status_counts : serverFacets?.status
  // The status tabs keep the range distribution while one status narrows the
  // table. With only a status selection that range is the whole visible set,
  // already present in serverFacets; only other filters ask the list endpoint
  // for status_counts/status_total. Older servers omit status_total, so fall
  // back to the filtered total until the bundle and server both update.
  const matchedTotal = hasNarrowingFilters ? listData?.status_total ?? serverTotal : serverFacets?.all ?? 0

  // Only the open popover needs a breakdown. Exclude its own selections
  // so additional values can still be selected within the other filters.
  type Dimension = 'owner' | 'priority' | 'scope' | 'flag' | 'sourceRegion' | 'destRegion'
  const [dimension, setDimension] = useState<Dimension>()
  const breakdown = { ...filters }
  if (dimension) delete breakdown[dimension]
  if (dimension === 'owner') breakdown.mine = undefined
  const scoped = !!dimension && Object.values(breakdown).some(v => v !== undefined)
  const scopedQuery = useQuery({
    queryKey: ['task-facets', taskType, ownershipId, user?.username, isAdmin(), 'filtered', breakdown],
    queryFn: () => getTaskFacets(taskType, breakdown),
    enabled: scoped,
    staleTime: 5_000,
  })
  function popover(field: Dimension, options: FilterOption[]) {
    const onOpenChange = (open: boolean) => setDimension(prev => open ? field : prev === field ? undefined : prev)
    if (!scoped || dimension !== field) return { options, onOpenChange }
    const facets = scopedQuery.data
    const counts = field === 'owner'
      ? new Map(facets?.owners?.map(o => [o.value, o.count] as const))
      : new Map(Object.entries(facets?.[field === 'sourceRegion' ? 'source_region'
        : field === 'destRegion' ? 'dest_region' : field === 'flag' ? 'flags' : field] ?? {}))
    return {
      onOpenChange,
      options: options.map(o => ({ ...o, count: facets ? counts.get(o.value) ?? 0 : undefined })),
    }
  }

  const priorityCounts = useMemo(() => serverFacets?.priority ?? {}, [serverFacets])

  const priorityOptions: FilterOption[] = useMemo(() => [
    { value: '2', label: '紧急', dot: 'var(--color-failed)', count: priorityCounts['2'] || 0 },
    { value: '1', label: '高', dot: 'var(--color-queued)', count: priorityCounts['1'] || 0 },
    { value: '0', label: '默认', dot: 'var(--color-text-muted)', count: priorityCounts['0'] || 0 },
    { value: '-1', label: '低', dot: 'var(--color-text-muted)', count: priorityCounts['-1'] || 0 },
  ], [priorityCounts])

  const ownerOptions: FilterOption[] = useMemo(() => {
    return (serverFacets?.owners ?? []).map((o) => ({ value: o.value, label: o.label, dot: 'var(--color-brand)', count: o.count }))
  }, [serverFacets])

  // owner value → display label, for rendering filter chips. In server mode the
  // current page may not contain a selected owner's tasks, so chips resolve
  // labels from the facets rather than the loaded rows.
  const ownerLabelOf = (value: string) =>
    ownerOptions.find((o) => o.value === value)?.label || tasks.find((t) => t.owner === value)?.owner_display_name || value

  const scopeOptions: FilterOption[] = useMemo(() => {
    const scope = serverFacets?.scope ?? {}
    if (taskType === 'insight') {
      return [
        { value: 'capacity', label: '容量查询', dot: 'var(--color-brand)', count: scope.capacity ?? 0 },
        { value: 'export', label: '导出清单', dot: 'var(--color-teal)', count: scope.export ?? 0 },
        { value: 'diff', label: '差异清单', dot: 'var(--color-violet)', count: scope.diff ?? 0 },
      ]
    }
    if (taskType !== 'sync') return []
    return [
      { value: 'all', label: '全部文件', dot: 'var(--color-brand)', count: scope.all ?? 0 },
      { value: 'manifest', label: '清单模式', dot: 'var(--color-violet)', count: scope.manifest ?? 0 },
    ]
  }, [serverFacets, taskType])

  // Counts come from the server facet so the popover can show how many tasks
  // hold each badge across everything the caller can see.
  const flagOptions: FilterOption[] = useMemo(() => {
    const flags = serverFacets?.flags ?? {}
    return Object.entries(FLAG_META).map(([value, meta]) => ({
      value, label: meta.label, dot: meta.dot, count: flags[value] ?? 0,
    }))
  }, [serverFacets])

  function buildRegionOptions(side: 'a' | 'b'): FilterOption[] {
    const counts = new Map(Object.entries((side === 'a' ? serverFacets?.source_region : serverFacets?.dest_region) ?? {}))
    return [...counts.entries()]
      .map(([code, count]) => ({ value: code, label: regionNameByCode.get(code) || code, meta: code, dot: 'var(--color-teal)', count }))
      .sort((x, y) => x.label.localeCompare(y.label))
  }
  const sourceRegionOptions = useMemo(() => buildRegionOptions('a'), [serverFacets, regionNameByCode])
  const destRegionOptions = useMemo(() => buildRegionOptions('b'), [serverFacets, regionNameByCode])

  // The fetched rows are already filtered + paginated by the server.
  const displayTotal = serverTotal
  const totalPages = Math.max(1, Math.ceil(displayTotal / size))
  const safePage = isPlaceholderData ? (listData?.page ?? page) : page
  const displayedSize = isPlaceholderData ? (listData?.size ?? size) : size
  useEffect(() => {
    if (listData && !isPlaceholderData && page > totalPages) setPage(totalPages)
  }, [listData, isPlaceholderData, page, totalPages])
  const rows = tasks
  const selectableRows = rows.filter(canManageRow)
  const allSelectedOnPage = selectableRows.length > 0 && selectableRows.every((t) => selected.has(t.id))
  const someSelectedOnPage = selectableRows.some((t) => selected.has(t.id))

  function toggleOne(id: string) {
    setSelected((prev) => {
      const next = new Set(prev)
      if (next.has(id)) next.delete(id)
      else next.add(id)
      return next
    })
  }

  function togglePage() {
    setSelected((prev) => {
      const next = new Set(prev)
      const all = allSelectedOnPage
      rows.filter(canManageRow).forEach((t) => (all ? next.delete(t.id) : next.add(t.id)))
      return next
    })
  }

  async function invalidate() {
    await Promise.all([
      queryClient.invalidateQueries({ queryKey: ['tasks'] }),
      queryClient.invalidateQueries({ queryKey: ['task-facets'] }),
    ])
  }

  function applyStatuses(values: string[]) {
    setStatuses(values)
    setPage(1)
  }

  function clickStat(value: string) {
    setStatuses(value ? [value] : [])
    setPage(1)
  }

  async function runScan(id: string) {
    try {
      const res = await scanTask(id)
      toast(res.status === 'pending' ? '任务已加入执行队列' : '任务已启动', 'info')
      await invalidate()
    } catch (e) {
      toast(`启动失败: ${(e as Error).message}`, 'error')
    }
  }

  async function runStop(id: string) {
    const manifest = tasks.some((t) => t.id === id && isManifestInsight(t))
    const action = manifest ? '取消' : '停止'
    if (!(await confirmDialog({ title: `${action}任务`, message: manifest ? '确认取消该清单任务？进行中的列举、排序和对比将被中止。' : '确认停止该任务？进行中的传输将被中止。', tone: 'warning', confirmText: action }))) return
    try {
      if (manifest) await cancelInsightManifest(id)
      else await stopTask(id)
      toast(`已请求${action}任务`, 'info')
      await invalidate()
    } catch (e) {
      toast(`${action}失败: ${(e as Error).message}`, 'error')
    }
  }

  async function runDelete(id: string) {
    if (!(await confirmDialog({ title: '删除任务', message: '确认删除该任务？此操作不可撤销。', tone: 'danger', confirmText: '删除' }))) return
    const manifest = tasks.some((t) => t.id === id && isManifestInsight(t))
    try {
      if (manifest) await deleteInsightManifest(id)
      else await deleteTask(id)
      toast('删除请求已提交', 'success')
      setSelected((prev) => { const next = new Set(prev); next.delete(id); return next })
      await invalidate()
    } catch (e) {
      toast(`删除失败: ${(e as Error).message}`, 'error')
    }
  }

  async function bulkDelete() {
    const ids = [...selected].filter((id) => {
      const task = tasks.find((item) => item.id === id)
      return !!task && canManageRow(task)
    })
    if (!ids.length) return
    if (!(await confirmDialog({ title: '批量删除任务', message: `确认删除选中的 ${ids.length} 个任务？此操作不可撤销。`, tone: 'danger', confirmText: '删除' }))) return
    let ok = 0
    let fail = 0
    await Promise.all(ids.map((id) =>
      deleteTask(id).then(() => { ok++ }).catch(() => { fail++ }),
    ))
    setSelected(new Set())
    if (ok) toast(`已提交 ${ok} 个任务的删除请求`, 'success')
    if (fail) toast(`${fail} 个任务删除失败`, 'error')
    await invalidate()
  }

  async function copyTask(id: string) {
    const task = await (taskType === 'insight' ? getInsightTask(id) : getTask(id)).catch(() => null)
    if (!task) { toast('加载任务失败', 'error'); return }
    queryClient.setQueryData(['task-copy', id], task)
    window.location.hash = `#/${taskType === 'insight' ? 'insight' : 'tasks'}/new?copy=${encodeURIComponent(id)}`
  }

  const filterOptions = useMemo(() => FILTER_STATUSES.map((opt) => ({
    ...opt,
    count: statusCounts?.[opt.value === 'canceled' ? 'failed' : opt.value] ?? 0,
  })), [statusCounts])

  const chips = statuses.map((value) => ({
    key: value,
    label: value === 'waiting' ? '等待中' : value === 'scanning' ? '扫描中' : (TASK_STATUS_LABEL[value as Task['status']] || value),
    dot: STATUS_DOT[value] || 'var(--color-text-muted)',
  }))

  if (mineOnly) {
    chips.push({ key: 'mine', label: `👤 ${user?.display_name || user?.username || '我'}`, dot: 'var(--color-brand)' })
  }
  for (const owner of ownerSel) {
    chips.push({ key: `owner:${owner}`, label: `👤 ${ownerLabelOf(owner)}`, dot: 'var(--color-brand)' })
  }
  for (const p of priorities) {
    const meta = PRIORITY_META[p] || { label: p, dot: 'var(--color-text-muted)' }
    chips.push({ key: `prio:${p}`, label: meta.label, dot: meta.dot })
  }
  for (const s of scopeFilters) {
    const label = taskType === 'insight'
      ? ({ capacity: '容量查询', export: '导出清单', diff: '差异清单' }[s] || s)
      : (s === 'manifest' ? '清单模式' : '全部文件')
    chips.push({ key: `scope:${s}`, label, dot: s === 'manifest' || s === 'diff' ? 'var(--color-violet)' : 'var(--color-brand)' })
  }
  for (const flag of flagFilters) {
    const meta = FLAG_META[flag]
    if (meta) chips.push({ key: `flag:${flag}`, label: meta.label, dot: meta.dot })
  }
  for (const code of sourceRegions) {
    chips.push({ key: `sregion:${code}`, label: `源 · ${regionNameByCode.get(code) || code}`, dot: 'var(--color-teal)' })
  }
  for (const code of destRegions) {
    chips.push({ key: `dregion:${code}`, label: `目标 · ${regionNameByCode.get(code) || code}`, dot: 'var(--color-teal)' })
  }
  if (timeField) {
    const label = `${timeField === 'created' ? '创建时间' : '完成时间'}${timeFrom ? ` ${timeFrom}` : ''}${timeTo ? ` ~ ${timeTo}` : ''}`
    chips.push({ key: 'time', label: `🕒 ${label}`, dot: 'var(--color-teal)' })
  }

  function clickOwner(owner: string | undefined) {
    if (!owner) return
    setOwnerSel((prev) => (prev.includes(owner) ? [] : [owner]))
    setMineOnly(false)
    setPage(1)
  }

  function clickMine() {
    setMineOnly(true)
    setOwnerSel([])
    setPage(1)
  }

  function clickAll() {
    setMineOnly(false)
    setOwnerSel([])
    setPage(1)
  }

  return (
    <div>
      <div className="mb-5 flex flex-wrap items-center gap-3">
        <h1 className="font-serif text-[22px] font-semibold leading-7 tracking-tight text-text">{meta.title}</h1>
        {isPlaceholderData && <span role="status" className="text-[13px] text-text-muted">更新中…</span>}
        <div className="ml-auto flex items-center gap-2">
          {!compact && picker}
          <RefreshButton onClick={invalidate} />
          {canCreate && (
            <Link to={`/${taskType}/new`} className="inline-flex h-8 items-center rounded-[var(--radius-control)] bg-brand px-4 text-[13px] font-medium text-card shadow-[0_1px_3px_rgba(49,84,214,0.22)] hover:bg-brand-hover">
              + 新建任务
            </Link>
          )}
        </div>
      </div>

      <div role="group" aria-label="任务状态" className="dm-task-stats mb-4 grid grid-cols-3 gap-2 lg:grid-cols-6">
        <StatPill tone="gray" count={countsPending ? '…' : matchedTotal} label="全部" active={!hasStatusFilter} onClick={() => clickStat('')} />
        <StatPill tone="blue" count={countsPending ? '…' : statusCounts?.running ?? 0} label="运行中" active={statuses.length === 1 && statuses[0] === 'running'} onClick={() => clickStat('running')} />
        <StatPill tone="violet" count={countsPending ? '…' : statusCounts?.scanning ?? 0} label="扫描中" active={statuses.length === 1 && statuses[0] === 'scanning'} onClick={() => clickStat('scanning')} />
        <StatPill tone="amber" count={countsPending ? '…' : statusCounts?.waiting ?? 0} label="等待中" active={statuses.length === 1 && statuses[0] === 'waiting'} onClick={() => clickStat('waiting')} />
        <StatPill tone="green" count={countsPending ? '…' : statusCounts?.completed ?? 0} label="已完成" active={statuses.length === 1 && statuses[0] === 'completed'} onClick={() => clickStat('completed')} />
        <StatPill tone="red" count={countsPending ? '…' : statusCounts?.failed ?? 0} label="失败" active={statuses.length === 1 && statuses[0] === 'failed'} onClick={() => clickStat('failed')} />
      </div>

      <FilterChips
        items={chips}
        onRemove={(key) => {
          if (key === 'mine') setMineOnly(false)
          else if (key.startsWith('owner:')) setOwnerSel((prev) => prev.filter((o) => `owner:${o}` !== key))
          else if (key.startsWith('prio:')) setPriorities((prev) => prev.filter((p) => `prio:${p}` !== key))
          else if (key.startsWith('scope:')) setScopeFilters((prev) => prev.filter((s) => `scope:${s}` !== key))
          else if (key.startsWith('flag:')) setFlagFilters((prev) => prev.filter((f) => `flag:${f}` !== key))
          else if (key.startsWith('sregion:')) setSourceRegions((prev) => prev.filter((c) => `sregion:${c}` !== key))
          else if (key.startsWith('dregion:')) setDestRegions((prev) => prev.filter((c) => `dregion:${c}` !== key))
          else if (key === 'time') { setTimeField(''); setTimeFrom(''); setTimeTo('') }
          else setStatuses((prev) => prev.filter((v) => v !== key))
        }}
        onClear={clearFilters}
      />

      <div className="rounded-t-xl border border-b-0 border-border bg-card p-4 flex flex-wrap items-center gap-2">
        <div className="inline-flex h-8 overflow-hidden rounded-[var(--radius-control)] border border-border-strong">
          <button
            type="button"
            aria-pressed={!mineOnly && ownerSel.length === 0}
            onClick={clickAll}
            className={`px-3.5 py-1.5 text-[13px] font-medium transition-colors ${!mineOnly && ownerSel.length === 0 ? 'bg-brand text-card' : 'bg-card text-text-sub'}`}
          >
            全部
          </button>
          <button
            type="button"
            aria-pressed={mineOnly}
            onClick={clickMine}
            className={`border-l border-border-strong px-3.5 py-1.5 text-[13px] font-medium transition-colors ${mineOnly ? 'bg-brand text-card' : 'bg-card text-text-sub'}`}
          >
            我创建的
          </button>
        </div>

        <div className="flex flex-wrap min-h-8 py-1 items-center gap-1.5 rounded-[var(--radius-control)] border border-border-strong bg-card px-2.5 text-[13px] text-text-sub">
          <select
            value={timeField}
            onChange={(e) => { setTimeField(e.target.value as 'created' | 'finished' | ''); setPage(1) }}
            className="bg-transparent text-[13px] text-text-sub outline-none"
            aria-label="时间筛选维度"
          >
            <option value="">时间筛选</option>
            <option value="created">创建时间</option>
            <option value="finished">完成时间</option>
          </select>
          {timeField && (
            <>
              <input type="date" value={timeFrom} onChange={(e) => { setTimeFrom(e.target.value); setPage(1) }} aria-label="起始日期" className="bg-transparent text-[13px] text-text-sub outline-none" />
              <span className="text-text-hint">至</span>
              <input type="date" value={timeTo} onChange={(e) => { setTimeTo(e.target.value); setPage(1) }} aria-label="结束日期" className="bg-transparent text-[13px] text-text-sub outline-none" />
            </>
          )}
        </div>

        <button
          type="button"
          aria-pressed={compact}
          onClick={() => setCompact(value => !value)}
          className="inline-flex h-8 items-center gap-1.5 rounded-control border border-border-strong px-3 text-[13px] text-text-sub hover:border-brand aria-pressed:border-brand aria-pressed:bg-info-bg aria-pressed:text-brand"
        >
          <svg width="15" height="15" viewBox="0 0 16 16" fill="none" stroke="currentColor" aria-hidden="true">
            <rect x="1.5" y="2" width="13" height="12" rx="2" /><path d="M6 2v12m4-12v12" />
          </svg>
          精简视图
        </button>
        <FilterPopover
          label="其他"
          {...popover('flag', flagOptions)}
          activeValues={flagFilters}
          onChange={(v) => { setFlagFilters(v); setPage(1) }}
        />

        {(facetQuery.isError || (scoped && scopedQuery.isError)) && <span role="status" className="text-xs text-failed">筛选统计加载失败</span>}

        <div className="sm:ml-auto flex min-w-0 flex-wrap items-center gap-2">
          <div className="flex h-8 w-[220px] max-w-full items-center gap-2 rounded-[var(--radius-control)] border border-border-strong bg-card px-3 text-[13px] text-text-sub focus-within:border-brand focus-within:ring-[3px] focus-within:ring-brand/10 sm:w-[260px]">
            <svg className="shrink-0 text-text-muted" width="16" height="16" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="1.5" aria-hidden="true">
              <circle cx="7" cy="7" r="5" /><path d="m11 11 3.5 3.5" />
            </svg>
            <input
              aria-label="搜索名称 / ID"
              value={q}
              onChange={(e) => { setQ(e.target.value); setPage(1) }}
              placeholder="搜索名称 / ID"
              className="min-w-0 w-full border-none bg-transparent text-[13px] text-text outline-none placeholder:text-text-muted"
            />
            {q && (
              <button type="button" aria-label="清除搜索" onClick={() => { setQ(''); setPage(1) }} className="shrink-0 rounded-[var(--radius-control)] px-0.5 text-text-muted hover:text-text-sub">✕</button>
            )}
          </div>

          {selected.size > 0 && canDelete && (
            <div className="flex h-8 items-center gap-2 rounded-[var(--radius-control)] border border-danger-border bg-danger-bg px-3 text-[13px]">
              <span className="font-semibold text-failed">已选 {selected.size} 项</span>
              <button type="button" onClick={bulkDelete} className="rounded-[var(--radius-control)] border border-danger-border bg-card px-2 py-0.5 text-failed hover:bg-danger-bg">
                批量删除
              </button>
            </div>
          )}
        </div>
      </div>

      <div className="overflow-hidden rounded-b-xl border border-border bg-card shadow-[var(--shadow-card)]">
        <div className={cn('dm-table-scroll @container transition-opacity duration-200', isPlaceholderData && 'opacity-60')}>
          <table style={!compact && hiddenCount ? { minWidth: 1280 - hiddenCount * 110 } : undefined} aria-busy={isPlaceholderData} className={cn("dm-data-table dm-table-tasks text-left", compact && 'dm-tasks-compact', !canDelete && "dm-tasks-readonly")}>
            <thead>
              <tr className="bg-surface-sub text-[12px] font-semibold uppercase tracking-wide text-text-muted">
                {canDelete && (
                  <th className="dm-pin-1 w-8 px-3 py-2.5">
                    <input type="checkbox" checked={allSelectedOnPage} ref={(el) => { if (el) el.indeterminate = someSelectedOnPage && !allSelectedOnPage }} onChange={togglePage} />
                  </th>
                )}
                <th className={`${taskNamePinClass} px-3.5 py-2.5`}>
                  <span className="inline-flex items-center gap-2">
                    <span>任务名称/任务ID</span>
                    <FilterPopover variant="header" label="优先级" {...popover('priority', priorityOptions)} activeValues={priorities} onChange={(v) => { setPriorities(v); setPage(1) }} />
                  </span>
                </th>
                <th className={cn(!canDelete && 'dm-pin-2', 'px-3.5 py-2.5')}>
                  <FilterPopover variant="header" label="状态" options={filterOptions} activeValues={statuses} onChange={applyStatuses} />
                </th>
                <th className="min-w-[150px] px-3.5 py-2.5">进度</th>
                {(compact || visible('speed')) && <th className="px-3.5 py-2.5">速度</th>}
                {!compact && (<>
                  {isAdmin() && (
                    <th className="px-3.5 py-2.5">
                      {ownerOptions.length > 0
                        ? <FilterPopover variant="header" label="创建者" searchable {...popover('owner', ownerOptions)} activeValues={ownerSel} onChange={(v) => { setOwnerSel(v); setMineOnly(false); setPage(1) }} />
                        : '创建者'}
                    </th>
                  )}
                  {taskType === 'sync' && (
                    <th className="whitespace-nowrap px-3.5 py-2.5">
                      {scopeOptions.length > 0
                        ? <FilterPopover variant="header" label="传输范围" {...popover('scope', scopeOptions)} activeValues={scopeFilters} onChange={(v) => { setScopeFilters(v); setPage(1) }} />
                        : '传输范围'}
                    </th>
                  )}
                  {taskType === 'insight' && (
                    <th className="whitespace-nowrap px-3.5 py-2.5">
                      {scopeOptions.length > 0
                        ? <FilterPopover variant="header" label="任务类型" {...popover('scope', scopeOptions)} activeValues={scopeFilters} onChange={(v) => { setScopeFilters(v); setPage(1) }} />
                        : '任务类型'}
                    </th>
                  )}
                  {taskType !== 'insight' ? (
                    <>
                      <th className="px-3.5 py-2.5">
                        {sourceRegionOptions.length > 0
                          ? <FilterPopover variant="header" label="源端" {...popover('sourceRegion', sourceRegionOptions)} activeValues={sourceRegions} onChange={(v) => { setSourceRegions(v); setPage(1) }} searchable />
                          : '源端'}
                      </th>
                      <th className="px-3.5 py-2.5">
                        {destRegionOptions.length > 0
                          ? <FilterPopover variant="header" label="目标端" {...popover('destRegion', destRegionOptions)} activeValues={destRegions} onChange={(v) => { setDestRegions(v); setPage(1) }} searchable />
                          : '目标端'}
                      </th>
                    </>
                  ) : (
                    <th className="px-3.5 py-2.5">
                      {sourceRegionOptions.length > 0
                        ? <FilterPopover variant="header" label="数据源" {...popover('sourceRegion', sourceRegionOptions)} activeValues={sourceRegions} onChange={(v) => { setSourceRegions(v); setPage(1) }} searchable />
                        : '数据源'}
                    </th>
                  )}
                </>)}
                {(compact || visible('files')) && <th className="px-3.5 py-2.5">文件数</th>}
                {!compact && (<>
                  {visible('created') && <th className="px-3.5 py-2.5">创建时间</th>}
                  {visible('started') && <th className="px-3.5 py-2.5">开始时间</th>}
                  {visible('finished') && <th className="px-3.5 py-2.5">完成时间</th>}
                </>)}
                <th className="dm-pin-right px-3.5 py-2.5">操作</th>
              </tr>
            </thead>
            <tbody>
              {isLoading ? (
                <tr><td colSpan={columnCount} className="px-3 py-10 text-center text-[13px] text-text-muted">加载中…</td></tr>
              ) : error ? (
                <ListStateRow columns={columnCount} icon={<TaskIcon />} error title={`任务列表加载失败：${error.message}`}
                  action={<button type="button" onClick={invalidate}>重新加载</button>} />
              ) : rows.length === 0 && (hasStatusFilter || hasNarrowingFilters) ? (
                <ListStateRow columns={columnCount} icon={<TaskIcon />} title="没有符合条件的任务"
                  hint="试试其他关键词，或清除筛选后查看全部任务"
                  action={<button type="button" onClick={() => { clearFilters(); setQ('') }}>清除搜索和筛选</button>} />
              ) : rows.length === 0 ? (
                <ListStateRow columns={columnCount} icon={<TaskIcon />} title={meta.empty}
                  action={canCreate && <Link to={`/${taskType}/new`}>创建第一个任务</Link>} />
              ) : rows.map((t) => {
                const active = taskIsActive(t)
                const terminal = taskIsTerminal(t)
                const live = active ? progressMap[t.id] : undefined
                const queued = taskIsQueued(t, live)
                const scanning = taskIsScanning(t)
                const statusLabel = taskType === 'insight' ? insightStatusLabel(t) : (scanning ? '扫描中' : queued ? '等待中' : (TASK_STATUS_LABEL[t.status] || t.status))
                const pct = taskPercent(t, live)
                const failed = ((live?.shards_failed ?? t.shards_failed) ?? 0) > 0
                const speedVal = live && live.speed > 0 ? live.speed : t.avg_speed
                const filesDone = taskFileDone(t, live)
                    const filesTotal = taskFileTotal(t, live)
                    return (
                      <tr key={t.id} className="border-b border-border text-[13px] text-text-body transition-colors hover:bg-surface-sub">
                        {canDelete && (
                      <td className="dm-pin-1 px-3 py-2.5"><input type="checkbox" disabled={!canManageRow(t)} checked={selected.has(t.id)} onChange={() => toggleOne(t.id)} /></td>
                    )}
                    <td className={`${taskNamePinClass} px-3.5 py-2.5`}>
                      <div className="flex max-w-[220px] flex-col gap-1">
                        <span className="flex flex-wrap min-w-0 items-center gap-1.5">
                          <Link to={`/task/${encodeURIComponent(t.id)}`} title={t.name} className="min-w-0 truncate text-sm font-semibold text-brand hover:underline">{t.name}</Link>
                          {t.priority > 0 && <span className={`shrink-0 rounded-[var(--radius-control)] px-1.5 py-0.5 text-[13px] font-semibold ${t.priority === 2 ? 'bg-danger-bg text-danger-text' : 'bg-warn-border text-danger-text'}`}>{t.priority === 2 ? '紧急' : '高'}</span>}
                          {t.priority < 0 && <span className="shrink-0 rounded-[var(--radius-control)] bg-surface-sub px-1.5 py-0.5 text-[13px] text-text-sub">低</span>}
                          {t.schedule && <span title={`定时执行：${t.schedule}（Asia/Shanghai${t.next_run_at ? `，下次 ${fmtTime(t.next_run_at)}` : ''}）`} className="shrink-0 rounded-[var(--radius-control)] bg-warn-bg px-1.5 py-0.5 text-[13px] font-semibold text-warn">定时</span>}
                          {t.dry_run && <span title="试运行：仅模拟不实际传输" className="shrink-0 rounded-[var(--radius-control)] bg-teal-bg px-1.5 py-0.5 text-[13px] font-semibold text-teal">试运行</span>}
                          {t.is_public && <span className="shrink-0 rounded-[var(--radius-control)] bg-success-bg px-1.5 py-0.5 text-[13px] font-semibold text-success-text">公开</span>}
                        </span>
                        <span className="max-w-[220px] truncate font-mono text-[12px] text-text-muted" title={t.id}>{t.id}</span>
                        {t.is_public && !isMine(t.owner) && !isAdmin() && <span className="truncate text-[12px] text-text-muted">所有者：{t.owner_display_name || t.owner || '—'}</span>}
                      </div>
                    </td>
                    <td className={cn(!canDelete && 'dm-pin-2', 'px-3.5 py-2.5')}>
                      <StatusBadge tone={taskType === 'insight' && ['listing', 'sorting', 'comparing'].includes(t.insight_stage || '') ? 'blue' : queued ? 'amber' : taskStatusTone(t.status)}>{statusLabel}</StatusBadge>
                    </td>
                    <td className="px-3.5 py-2.5">
                      {(() => {
                        // 清单任务也画进度条：状态文字左边那一列已经有一份，重复一遍
                        // 毫无信息量。有分母画百分比，没有分母（file_list 在跑之前
                        // 没有行数）或正在取消，画不确定态——后者看起来像快完成，
                        // 而实际在等工作节点确认。
                        const indeterminate = isManifestInsight(t) && (t.status === 'canceling' || Number(t.source_lines ?? 0) === 0)
                        if (indeterminate && t.status !== 'completed') {
                          // 只画条纹，不再重复左边那列的状态文字。
                          return (
                            <div className="flex items-center gap-2" title={statusLabel}>
                              <div className="h-1.5 min-w-[50px] flex-1 overflow-hidden rounded-full bg-info-bg">
                                <div className="h-full w-1/2 animate-pulse rounded-full bg-brand" />
                              </div>
                            </div>
                          )
                        }
                        return (
                          <div className="flex items-center gap-2">
                            <div className="h-1.5 min-w-[50px] flex-1 overflow-hidden rounded-full bg-border-strong">
                              <div className={`h-full rounded-full transition-all ${failed ? 'bg-failed' : pct >= 100 ? 'bg-success' : 'bg-brand'}`} style={{ width: `${pct}%` }} />
                            </div>
                            <span className={`min-w-[32px] text-right text-[13px] font-medium tabular-nums ${failed ? 'text-failed' : pct >= 100 ? 'text-success' : 'text-text-sub'}`}>{pct}%</span>
                          </div>
                        )
                      })()}
                    </td>
                    {(compact || visible('speed')) && <td className="px-3.5 py-2.5">
                      {taskType === 'insight' ? (() => {
                        const fileSpeed = insightFileSpeed(t, live)
                        return (
                          <span className={`inline-flex items-baseline gap-1 font-mono text-[13px] font-semibold ${fileSpeed > 0 ? 'text-teal' : 'text-text-hint'}`}>
                            {(terminal || isManifestInsight(t)) && fileSpeed > 0 && <span title="已完成列举的文件数 / 列举耗时，不含排序和对比" className="text-[11px] font-normal text-text-muted">平均</span>}
                            {fileSpeed > 0 ? fmtFileSpeed(fileSpeed) : '—'}
                          </span>
                        )
                      })() : (
                        <span className={`inline-flex items-baseline gap-1 font-mono text-[13px] font-semibold ${Number(speedVal) > 0 ? 'text-teal' : 'text-text-hint'}`}>
                          {terminal && Number(speedVal) > 0 && <span className="text-[11px] font-normal text-text-muted">平均</span>}
                          {Number(speedVal) > 0 ? fmtSpeed(speedVal) : '—'}
                        </span>
                      )}
                    </td>}
                    {!compact && (<>
                      {isAdmin() && (
                        <td className="px-3.5 py-2.5 text-[13px]">
                          {t.owner
                            ? <button
                                type="button"
                                onClick={() => clickOwner(t.owner)}
                                title="按创建者筛选"
                                className={cn(
                                  'rounded-[var(--radius-control)] px-1 py-0.5 font-medium transition-colors hover:bg-info-bg',
                                  ownerSel.includes(t.owner) ? 'bg-info-bg text-brand' : 'text-brand',
                                )}
                              >{t.owner_display_name || t.owner}</button>
                            : <span className="text-text-muted">—</span>}
                        </td>
                      )}
                      {taskType === 'sync' && (
                        <td className="whitespace-nowrap px-3.5 py-2.5">
                          <span className={`inline-block whitespace-nowrap rounded-[var(--radius-control)] px-1.5 py-0.5 text-[13px] font-medium ${taskUsesListScope(t) ? 'bg-violet-bg text-violet' : 'bg-info-bg text-brand'}`}>{taskUsesListScope(t) ? '清单模式' : '全部文件'}</span>
                        </td>
                      )}
                      {taskType === 'insight' && (
                        <td className="px-3.5 py-2.5">
                          <span className={`rounded-[var(--radius-control)] px-1.5 py-0.5 text-[13px] font-medium ${t.insight_kind === 'diff' ? 'bg-violet-bg text-violet' : t.insight_kind === 'export' ? 'bg-teal-bg text-teal' : 'bg-info-bg text-brand'}`}>
                            {{ capacity: '容量查询', export: '导出清单', diff: '差异清单' }[t.insight_kind || 'capacity'] || '容量查询'}
                          </span>
                        </td>
                      )}
                      {taskType !== 'insight' ? (
                        <>
                          <td className="min-w-[160px] max-w-[240px] overflow-hidden px-3.5 py-2.5"><RemotePathStack raw={t.source_fs} {...endpointLabels(t, 'source')} /></td>
                          <td className="min-w-[160px] max-w-[240px] overflow-hidden px-3.5 py-2.5">
                            {t.destination_from_default && t.destination_fs && !revealedDestinations.has(t.id) ? (
                              <div className="flex items-center gap-2 text-[13px] text-text-muted">
                                <span>区域默认目标端</span>
                                <button
                                  type="button"
                                  onClick={() => setRevealedDestinations((current) => new Set(current).add(t.id))}
                                  aria-label="查看目标端"
                                  className="rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-0.5 text-[12px] font-medium text-text-sub hover:border-text-hint hover:text-brand"
                                >
                                  查看
                                </button>
                              </div>
                            ) : (
                              <RemotePathStack raw={t.destination_fs} {...endpointLabels(t, 'destination')} />
                            )}
                          </td>
                        </>
                      ) : (
                        <td className="min-w-[160px] max-w-[320px] overflow-hidden px-3.5 py-2.5"><RemotePathStack raw={t.source_fs} {...endpointLabels(t, 'source')} /></td>
                      )}
                    </>)}
                    {(compact || visible('files')) && <td className="px-3.5 py-2.5">
                      <div className="flex flex-col gap-0.5">
                        <span className="text-[13px] font-semibold tabular-nums text-text">
                          {isManifestInsight(t)
                            ? (t.status === 'completed' ? fmtCount(t.difference_lines ?? 0) : t.source_status === 'completed' ? fmtCount(t.source_lines ?? 0) : '—')
                            : filesTotal > 0 ? `${fmtCount(filesDone)} / ${fmtCount(filesTotal)}` : fmtCount(filesDone)}
                        </span>
                        {t.insight_kind === 'diff' && <span className="text-[12px] text-text-muted">源 {fmtCount(t.source_lines ?? 0)} / 目标 {fmtCount(t.destination_lines ?? 0)}</span>}
                      </div>
                    </td>}
                    {!compact && (<>
                      {visible('created') && <td className="px-3.5 py-2.5 text-[13px] text-text-sub">{fmtTime(t.created_at)}</td>}
                      {visible('started') && <td className="px-3.5 py-2.5 text-[13px] text-text-sub">{fmtTime(t.last_run_at)}</td>}
                      {visible('finished') && <td className="px-3.5 py-2.5 text-[13px] text-text-sub">{terminal ? fmtTime(t.completed_at || t.finished_at || t.updated_at) : '—'}</td>}
                    </>)}
                    <td className="dm-pin-right px-3.5 py-2.5">
                      <div className="flex flex-nowrap gap-1">
                        {canManageRow(t) && <>{(!t.insight_kind || t.insight_kind === 'capacity') && !active && t.status !== 'pending' && canExecute && <button type="button" onClick={() => runScan(t.id)} className="rounded-[var(--radius-control)] border border-border-strong px-2 py-1 text-[13px] text-text-sub hover:border-text-hint hover:text-brand">重跑</button>}
                        {(taskType === 'sync' || taskType === 'insight') && canCreate && <button type="button" onClick={() => copyTask(t.id)} className="rounded-[var(--radius-control)] border border-border-strong px-2 py-1 text-[13px] text-text-sub hover:border-text-hint hover:text-brand">复制</button>}
                        {taskType === 'insight' && isManifestInsight(t) && !terminal && canExecute && <button type="button" onClick={() => runStop(t.id)} className="rounded-[var(--radius-control)] border border-danger-border px-2 py-1 text-[13px] text-failed">{t.status === 'canceling' ? '重试取消' : '取消'}</button>}
                        {!isManifestInsight(t) && t.status === 'running' && canExecute && <button type="button" onClick={() => runStop(t.id)} className="rounded-[var(--radius-control)] border border-border-strong px-2 py-1 text-[13px] text-text-sub hover:border-text-hint hover:text-brand">停止</button>}
                        {(!t.insight_kind || t.insight_kind === 'capacity') && canDelete && <button type="button" onClick={() => runDelete(t.id)} className="rounded-[var(--radius-control)] border border-danger-border px-2 py-1 text-[13px] text-failed hover:bg-danger-bg">删除</button>}
                        {isManifestInsight(t) && terminal && canDelete && <button type="button" onClick={() => runDelete(t.id)} className="rounded-[var(--radius-control)] border border-danger-border px-2 py-1 text-[13px] text-failed hover:bg-danger-bg">删除</button>}</>}
                      </div>
                    </td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>

        <Pager
          page={safePage}
          totalPages={totalPages}
          start={displayTotal === 0 ? 0 : (safePage - 1) * displayedSize + 1}
          end={Math.min(safePage * displayedSize, displayTotal)}
          total={displayTotal}
          onPage={setPage}
          trailing={
            <select value={size} onChange={(e) => { setSize(Number(e.target.value)); setPage(1) }} className="ml-1 rounded-[var(--radius-control)] border border-border-strong bg-card px-1.5 py-1 text-[13px]">
              {PAGE_SIZES.map((s) => <option key={s} value={s}>{s} 条/页</option>)}
            </select>
          }
        />
      </div>
    </div>
  )
}
