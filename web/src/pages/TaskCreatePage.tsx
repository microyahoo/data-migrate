import { useQuery, useQueryClient } from '@tanstack/react-query'
import { useEffect, useMemo, useRef, useState } from 'react'
import type { ReactNode } from 'react'
import { Link, useNavigate, useSearchParams } from 'react-router-dom'
import { listRemotes } from '@/api/remotes'
import { listRegions } from '@/api/regions'
import { listWorkers } from '@/api/workers'
import { createTask, getTask, listTaskFilterPaths, uploadPathsFile } from '@/api/tasks'
import { createInsightManifest, getInsightSelection, getInsightTask, type CreateInsightManifestRequest, type InsightManifestMode } from '@/api/manifests'
import type { ExportAttr, ExportHash, Remote, TaskType } from '@/api/types'
import { useAuthStore } from '@/stores/auth'
import { toast } from '@/components/shared/Toast'

/**
 * 导出指标（ExportAttrs）选项，顺序必须与后端 exportAttrCanonical 一致。
 * Name / CreationTime 故意不在列表里：Path 已含文件名，而三套生产存储都不提供
 * STATX_BTIME，选了只会得到一列空格子。
 */
/**
 * 导出指标（ExportAttrs），中文名逐字对齐火山云 vePFS Lens 的 CreateLensTask 文档：
 *
 *   Path：文件路径        Type：文件类型          Size：文件大小
 *   ModifyTime：最后数据修改时间
 *   AccessTime：最后访问时间
 *   ChangeTime：最后元数据变更时间
 *
 * 文档里的 Inode / Mode / NLink / Extension / Name / CreationTime 不在支持范围：
 * 前三项与「可拷贝的文件清单」无关，Name 是 Path 的子集，CreationTime 在三套生产
 * 存储上都返回 0（无 STATX_BTIME）。
 */
const EXPORT_ATTR_OPTIONS: ReadonlyArray<readonly [ExportAttr, string, string]> = [
  ['Path', '文件路径（Path）', '恒选：相对源根的完整路径'],
  ['Type', '文件类型（Type）', 'file / dir / symlink / other'],
  ['Size', '文件大小（Size）', '逻辑大小，非占用块数'],
  ['ModifyTime', '最后数据修改时间（ModifyTime）', '最后一次数据写入的时间'],
  ['AccessTime', '最后访问时间（AccessTime）', '受 relatime/noatime 影响，仅供参考'],
  ['ChangeTime', '最后元数据变更时间（ChangeTime）', '元数据变更时间，不是创建时间'],
]
/**
 * 洞察类型与清单范围的展示名。按钮和确认页摘要共用同一份，避免两处文案漂移。
 * 术语对齐火山云 vePFS Lens 的 CreateLensTask（AnalysisAttrs 等）。
 */
const INSIGHT_MODE_LABELS: Record<InsightManifestMode | 'capacity', string> = {
  capacity: '容量统计',
  export: '导出清单',
  diff: '差异比对',
}

const INSIGHT_LIST_TYPE_LABELS: Record<'all_files' | 'file_list' | 'dir_list', string> = {
  all_files: '全部文件',
  file_list: '指定文件',
  dir_list: '指定目录',
}


import { RemotePathPicker } from '@/components/shared/RemotePathPicker'
import { SegmentedControl } from '@/components/ui/SegmentedControl'
import { ArrowLeftIcon, CloudDownloadIcon, FileTextIcon, FolderIcon, PasteIcon, SwapIcon, UploadIcon } from '@/components/shared/icons'
import {
  CONFLICT_POLICY_LABEL,
  INLINE_FILTER_PATH_MAX_BYTES,
  INLINE_FILTER_PATH_MAX_BYTES_PER_LINE,
  INLINE_FILTER_PATH_MAX_LINES,
  MAX_TASK_NAME_LENGTH,
  inlineFilterPathsExceedLimits,
  isGeneratedManifestSource,
  nextCopyTaskName,
  normalizeInlineFilterPaths,
  TASK_TYPE_LABEL,
  withS3DirectoryMarker,
} from '@/lib/task'
import { fmtBytes } from '@/lib/format'
import { validateCron } from '@/lib/cron'
import { cn } from '@/lib/utils'

const TYPE_CONFIG: Record<TaskType, { title: string; sub: string; back: string; aType: string | null; bType: string | null; sideALabel: string; sideBLabel: string }> = {
  sync: { title: '新建同步任务', sub: '配置单向数据同步', back: '/tasks', aType: null, bType: null, sideALabel: '源端', sideBLabel: '目标端' },
  landing: { title: '新建归档任务', sub: '本地文件或 S3 对象 → S3 归档', back: '/landing', aType: null, bType: 's3', sideALabel: '源端', sideBLabel: 'S3 目标端' },
  warmup: { title: '新建预热任务', sub: 'S3 对象存储 → 本地文件', back: '/warmup', aType: 's3', bType: 'local', sideALabel: 'S3 端', sideBLabel: '本地端' },
  insight: { title: '新建洞察任务', sub: '统计目录文件数与总大小', back: '/insight', aType: null, bType: null, sideALabel: '数据源', sideBLabel: '' },
}

const SCHEDULE_OPTIONS = [
  { value: '', label: '不启用（仅手动触发）' },
  { value: '0 2 * * *', label: '每天 02:00' },
  { value: '0 3 * * *', label: '每天 03:00' },
  { value: '0 22 * * *', label: '每天 22:00' },
  { value: '0 3 * * 0', label: '每周日 03:00' },
  { value: '0 1 1 * *', label: '每月 1 日 01:00' },
  { value: 'custom', label: '自定义 Cron 表达式' },
]

type SectionKey = 'basic' | 'insightType' | 'path' | 'transfer' | 'schedule' | 'notify' | 'policy' | 'filter' | 'advanced' | 'manifest' | 'worker'

const SECTION_ORDER: Record<TaskType, { key: SectionKey; title: string; required?: boolean; optional?: boolean }[]> = {
  sync: [
    { key: 'basic', title: '基本信息', required: true },
    { key: 'path', title: '数据路径' },
    { key: 'transfer', title: '传输选项' },
    { key: 'filter', title: '文件筛选', optional: true },
    { key: 'schedule', title: '执行策略', optional: true },
    { key: 'notify', title: '通知', optional: true },
    { key: 'advanced', title: '高级选项', optional: true },
    { key: 'worker', title: '指定工作节点', optional: true },
  ],
  landing: [
    { key: 'basic', title: '基本信息', required: true },
    { key: 'path', title: '数据路径' },
    { key: 'transfer', title: '传输选项' },
    { key: 'filter', title: '文件筛选', optional: true },
    { key: 'schedule', title: '执行策略', optional: true },
    { key: 'notify', title: '通知', optional: true },
    { key: 'policy', title: '归档策略' },
    { key: 'worker', title: '指定工作节点', optional: true },
  ],
  warmup: [
    { key: 'basic', title: '基本信息', required: true },
    { key: 'path', title: '数据路径' },
    { key: 'transfer', title: '传输选项' },
    { key: 'schedule', title: '执行策略', optional: true },
    { key: 'notify', title: '通知', optional: true },
    { key: 'worker', title: '指定工作节点', optional: true },
  ],
  insight: [
    { key: 'basic', title: '基本信息', required: true },
    { key: 'insightType', title: '任务类型' },
    { key: 'path', title: '数据路径' },
    { key: 'manifest', title: '清单配置' },
    { key: 'schedule', title: '执行策略', optional: true },
    { key: 'worker', title: '指定工作节点', optional: true },
  ],
}

// Keep copy-prefill bounded even when the source task is within the server's
// 50,000-line creation limit. Larger lists should be copied through the
// manifest upload flow instead of materializing a huge textarea value.
const COPY_INLINE_FILTER_PATH_MAX_LINES = 10_000
const INLINE_FILTER_PATH_LIMIT_HINT = `最多 ${INLINE_FILTER_PATH_MAX_LINES.toLocaleString('zh-CN')} 条 / ${INLINE_FILTER_PATH_MAX_BYTES / 1024 / 1024} MiB；单条路径 ≤ ${INLINE_FILTER_PATH_MAX_BYTES_PER_LINE / 1024} KiB`

const INSIGHT_MODE_OPTIONS = [
  { value: 'capacity' as const, label: '容量统计', description: '统计目录的文件数与总容量' },
  { value: 'export' as const, label: '导出清单', description: '列举源端目录，导出可复用的文件清单' },
  { value: 'diff' as const, label: '差异比对', description: '比对源端与目标端，导出需拷贝的文件' },
]




function SectionCard({
  id,
  title,
  required,
  optional,
  error,
  children,
}: {
  id: SectionKey
  title: string
  required?: boolean
  optional?: boolean
  error?: string | null
  children: ReactNode
}) {
  return (
    <section
      id={`create-${id}`}
      tabIndex={-1}
      className={cn('scroll-mt-24 rounded-[var(--radius-card)] border bg-card p-5 shadow-[var(--shadow-card)]', error ? 'border-danger-border' : 'border-border')}
    >
      <div className="flex items-baseline gap-2">
        <h2 className="text-[14px] font-semibold text-text">{title}</h2>
        {optional && <span className="text-[13px] font-normal text-text-muted">（可选）</span>}
        {required && (
          <span className="text-[13px] text-text-muted">
            标 <span className="text-failed">*</span> 为必填
          </span>
        )}
      </div>
      {error && (
        <div role="alert" className="mt-2 flex items-center gap-2 rounded-[var(--radius-card)] border border-danger-border bg-danger-bg px-3 py-2 text-[14px] text-danger-text">
          <span aria-hidden>⚠</span>
          <span>{error}</span>
        </div>
      )}
      <div className="mt-4">{children}</div>
    </section>
  )
}


export function TaskCreatePage({ taskType }: { taskType: TaskType }) {
  const navigate = useNavigate()
  const queryClient = useQueryClient()
  const { can, user } = useAuthStore()
  const feishuEnabled = Boolean(user?.feishu_enabled)
  const [searchParams] = useSearchParams()
  const copyId = searchParams.get('copy')
  const cfg = TYPE_CONFIG[taskType]
  // Landing and warmup default to low priority on the server so bulk
  // background work cannot starve sync tasks.
  const bulkPriority = taskType === 'landing' || taskType === 'warmup'
  const canCreate = can(`${taskType === 'sync' ? 'task' : taskType}.create`)
  const capPrefix = taskType === 'sync' ? 'task' : taskType
  // Manifest upload/replacement is a task Update on the server (both sync and
  // landing); a role that only has Create can still create pasted-list tasks,
  // but cannot upload or re-upload a manifest file.
  const canUploadManifest = can(`${capPrefix}.update`)

  const { data: remotesData } = useQuery({ queryKey: ['remotes', 'all'], queryFn: () => listRemotes(1, 100) })
  const { data: regionsData } = useQuery({ queryKey: ['regions'], queryFn: listRegions })
  const { data: workersData } = useQuery({ queryKey: ['workers'], queryFn: listWorkers })
  const { data: copyTaskData, isFetchedAfterMount: copyFetched, error: copyError } = useQuery({
    queryKey: ['task-copy', copyId],
    queryFn: () => taskType === 'insight' ? getInsightTask(copyId || '') : getTask(copyId || ''),
    enabled: !!copyId,
  })
  const copyFilterPathCount = copyTaskData?.filter_paths_count ?? copyTaskData?.filter_paths?.length ?? 0
  const copyHasCompleteInlinePaths = !!copyTaskData
    && (copyTaskData.filter_paths?.length ?? 0) === copyFilterPathCount
  const copyNeedsFetchedPaths = !!copyId
    && !!copyTaskData
    && !copyTaskData.manifest_mode
    && (copyTaskData.filter_type || 'all') !== 'all'
    && !copyHasCompleteInlinePaths
    && copyFilterPathCount > 0
    && copyFilterPathCount <= COPY_INLINE_FILTER_PATH_MAX_LINES
  const {
    data: copyFilterPathsData,
    isFetched: copyFilterPathsFetched,
    error: copyFilterPathsError,
  } = useQuery({
    queryKey: ['task-copy-filter-paths', copyId],
    queryFn: () => listTaskFilterPaths(copyId || '', 1, 100, undefined, true),
    enabled: copyNeedsFetchedPaths,
  })

  const remotes: Remote[] = remotesData?.items ?? []
  const regions = regionsData?.items ?? []
  const workers = workersData ?? []

  const regionNameByCode = useMemo(() => {
    const map = new Map<string, string>()
    for (const r of regions) map.set(r.code, r.name || r.code)
    return map
  }, [regions])

  function regionName(code?: string) {
    if (!code) return '未上报区域'
    return regionNameByCode.get(code) || code
  }

  const [name, setName] = useState('')
  const nameTooLong = Array.from(name.trim()).length > MAX_TASK_NAME_LENGTH
  const nameLimitMessage = `任务名称最多 ${MAX_TASK_NAME_LENGTH} 个字符`
  // null means "未指定": the request omits priority and the server applies the
  // per-type default (sync 0, landing/warmup -1 low). An explicit value, even
  // 0, is sent as chosen.
  const [priority, setPriority] = useState<number | null>(null)
  // sync/landing/warmup/insight 的 new 路由渲染同一组件类型，React 复用实例不卸载。
  // 切换任务类型时必须把优先级重置为「未指定」，否则上一页显式选过的 0 会跟着带
  // 过去，让 landing/warmup 丢掉低优先级默认值。复制预填在后面的 effect 里按源
  // 任务重新覆盖，所以这里先重置、后填充。
  const lastTaskTypeRef = useRef(taskType)
  useEffect(() => {
    if (lastTaskTypeRef.current === taskType) return
    lastTaskTypeRef.current = taskType
    setPriority(null)
  }, [taskType])
  const [sourceFS, setSourceFS] = useState('')
  const [destinationFS, setDestinationFS] = useState('')

  // 源端所在区域是否配置了默认归档目标端。普通用户只能拿到布尔值
  // has_landing_target（不含远端/桶名）；管理员可能还拿到 landing_target。
  // 真正的解析、校验和任务 ID 前缀由后端在创建时完成。
  const landingRegion = useMemo(() => {
    if (taskType !== 'landing') return ''
    const sourceName = sourceFS.split(':', 1)[0]?.trim()
    if (!sourceName || !sourceFS.includes(':')) return ''
    const sourceRemote = remotes.find((remote) => remote.name === sourceName)
    return String(sourceRemote?.params?.dm_region || '').trim().toLowerCase()
  }, [remotes, sourceFS, taskType])
  const landingDefaultTarget = useMemo(() => {
    if (taskType !== 'landing') return null
    if (!landingRegion) return null
    const region = regions.find((item) => item.code === landingRegion)
    const target = region?.landing_target
    if (!target) return null
    return { ...target, region: landingRegion }
  }, [regions, landingRegion, taskType])
  const landingDefaultAvailable = useMemo(() => {
    if (taskType !== 'landing' || !landingRegion) return false
    if (landingDefaultTarget) return true
    return regions.some((item) => item.code === landingRegion && item.has_landing_target === true)
  }, [regions, landingRegion, landingDefaultTarget, taskType])
  // Admin-only target details (remote/bucket) are not shown up front: a user
  // choosing a destination only needs to know that the region has a default,
  // and the concrete archive address is revealed on explicit request.
  const [showDefaultTarget, setShowDefaultTarget] = useState(false)
  useEffect(() => {
    setShowDefaultTarget(false)
  }, [landingRegion, taskType])
  const [bwLimit, setBwLimit] = useState('')
  const [transfers, setTransfers] = useState('')
  const [checkers, setCheckers] = useState('')
  const [multiThreadStreams, setMultiThreadStreams] = useState('')
  // Options mirror what the server allows this account. The create path has no
  // "uncapped" option on purpose: a create request carries 0 for "use the
  // default", so offering 无限制 here would silently produce 1.
  const shardLimitMax = user?.console_max_shards_per_worker ?? 1
  const shardLimitOptions = Array.from({ length: Math.max(shardLimitMax, 1) }, (_, i) => i + 1)
  const [maxShardsPerWorker, setMaxShardsPerWorker] = useState('1')
  // A copied task may carry a limit above this account's ceiling (an admin can
  // raise an ordinary user's task). Keep that value as a disabled option: with
  // no matching <option> the browser falls back to showing "1" while the state
  // still holds the copied value, so picking 1 fires no change event and the
  // server rejects the create.
  const shardLimitValue = maxShardsPerWorker === '' ? 0 : Number(maxShardsPerWorker)
  const shardLimitOutOfRange = Number.isInteger(shardLimitValue) && shardLimitValue > shardLimitMax
    ? shardLimitValue
    : undefined
  const [capacitySharding, setCapacitySharding] = useState(false)
  const [conflictPolicy, setConflictPolicy] = useState('newest')
  const [links, setLinks] = useState(false)
  const [dryRun, setDryRun] = useState(false)
  const [feishuNotify, setFeishuNotify] = useState(false)
  const [filterScope, setFilterScope] = useState<'all' | 'list'>('all')
  const [listKind, setListKind] = useState<'file_list' | 'dir_list' | null>(null)
  const [filterPaths, setFilterPaths] = useState('')
  const [inputMode, setInputMode] = useState<'paste' | 'upload' | 'remote'>('paste')
  // An uploaded file_list is copied with --files-from-raw: links/min_age cannot
  // be expressed and directory entries are ignored. Inline paste keeps them.
  const uploadedFileList = (taskType === 'sync' || taskType === 'landing') &&
    filterScope === 'list' && inputMode !== 'paste' && listKind === 'file_list'
  const [manifestFile, setManifestFile] = useState<File | null>(null)
  const [manifestRemoteFs, setManifestRemoteFs] = useState('')
	const [listFirstCopy, setListFirstCopy] = useState(false)
	const [diffPrecheck, setDiffPrecheck] = useState(false)
	const [advancedOptionsOpen, setAdvancedOptionsOpen] = useState(false)
  const [insightMode, setInsightMode] = useState<'capacity' | InsightManifestMode>('capacity')
  const [insightListType, setInsightListType] = useState<'all_files' | 'file_list' | 'dir_list'>('all_files')
  const [insightCapacityListType, setInsightCapacityListType] = useState<'all' | 'dir_list'>('all')
  const [insightCapacityPaths, setInsightCapacityPaths] = useState('')
  const [insightManifestFs, setInsightManifestFs] = useState('')
  // 导出/差异清单的候选清单来源：粘贴（内联）或远端 TXT。
  // all_files 没有候选清单，这两项都不渲染。
  const [insightSelectionMode, setInsightSelectionMode] = useState<'paste' | 'remote'>('paste')
  const [insightSelectionText, setInsightSelectionText] = useState('')
  // 导出清单的属性列。Path 恒选（后端也会强制补回），其余可勾选。
  const [insightExportAttrs, setInsightExportAttrs] = useState<ExportAttr[]>(['Path'])
  // 哈希枚举：'' = 关闭（不读文件内容），'md5sum' = 算 MD5。
  const [insightExportHash, setInsightExportHash] = useState<ExportHash>('')
  const [insightOptions, setInsightOptions] = useState<Partial<CreateInsightManifestRequest>>({})
  const [manifestDragActive, setManifestDragActive] = useState(false)
  const [confirmOpen, setConfirmOpen] = useState(false)
  // 'delayed' was removed from the UI; the API still accepts delay_hours for
  // tasks that were created with it.
  const [executionMode, setExecutionMode] = useState<'immediate' | 'scheduled'>('immediate')
  const [schedule, setSchedule] = useState('')
  const [scheduleCustom, setScheduleCustom] = useState('')
  // Validation only shows after the field is touched, so a fresh form is not
  // red before the user has typed anything.
  const [scheduleTouched, setScheduleTouched] = useState(false)
  const [minAgeDays, setMinAgeDays] = useState('0')
  const [minAgeCustom, setMinAgeCustom] = useState('')
  const [pinned, setPinned] = useState<string[]>([])
  const [submitting, setSubmitting] = useState(false)
  const [attempted, setAttempted] = useState(false)
  const [sideAPathInfo, setSideAPathInfo] = useState<import('@/api/fs').PathCheckResult | null>(null)
  const [sideBPathInfo, setSideBPathInfo] = useState<import('@/api/fs').PathCheckResult | null>(null)

  function acceptManifestFile(file: File | undefined) {
    if (!file) return
    const maxManifestBytes = 10 * 1024 * 1024 * 1024
    if (file.size > maxManifestBytes) {
      toast('清单文件不能超过 10 GB', 'error')
      return
    }
    setManifestFile(file)
  }

  // 只在首次拿到该源任务（或 copy 目标/任务类型变化）时填充表单；后续 refetch
  // 返回的新对象引用（SSE 无差别 invalidate、切窗口 focus refetch）不得把用户
  // 已编辑的内容重置回源任务配置。sync/landing 路由渲染同一组件类型，React
  // 复用实例不卸载，填充 key 必须含 taskType；等待 isFetchedAfterMount 避免
  // 挂载时命中的 React Query 旧缓存抢先标记已填充、跳过 refetch 的最新配置；
  // copyId 清空时重置标记，允许再次进入同一 copy 链接时重新填充。
  // 注意：isFetchedAfterMount 在挂载后任一次 fetch 结束就置 true（失败也计入
  // errorUpdateCount，v5 queryObserver.ts 实现），且缓存命中时 status 仍是
  // success/isError=false，因此“缓存存在 + 刷新失败”场景只能靠 error 字段拦截，
  // 否则会用旧缓存填充表单且无任何提示。
  const filledCopyRef = useRef<string | null>(null)
  const copyErrorNotifiedRef = useRef(false)
  const copyPathsErrorNotifiedRef = useRef(false)
  useEffect(() => {
    if (!copyId) {
      filledCopyRef.current = null
      copyErrorNotifiedRef.current = false
      copyPathsErrorNotifiedRef.current = false
      return
    }
    if (copyError) {
      if (!copyErrorNotifiedRef.current) {
        copyErrorNotifiedRef.current = true
        toast('源任务配置加载失败，请刷新页面重试', 'error')
      }
      return
    }
    copyErrorNotifiedRef.current = false
    if (!copyTaskData || !copyFetched) return
    const key = `${taskType}:${copyId}`
    if (filledCopyRef.current === key) return
    const t = copyTaskData
    const ft = (t.list_first_copy || t.diff_precheck ? t.list_first_type : t.filter_type) || 'all'
    const inlinePaths = t.filter_paths || []
    const pathCount = t.filter_paths_count ?? inlinePaths.length
    const hasCompleteInlinePaths = inlinePaths.length === pathCount
    let copiedPaths = inlinePaths
    let copiedPathsTooLarge = false
    let copiedPathsUnavailable = false
    // A list-first task created from pasted paths is stored with manifest_mode and
    // a generated manifest_source, but its paths are still inline filter paths.
    const usesUserManifest = t.manifest_mode && !isGeneratedManifestSource(t.manifest_source)
    const insightCapacitySource = taskType === 'insight' && (t.insight_kind || 'capacity') === 'capacity' && ft === 'dir_list'
    if ((taskType === 'sync' || taskType === 'landing' || insightCapacitySource) && ft !== 'all' && !usesUserManifest) {
      const tooManyCopiedPaths = pathCount > COPY_INLINE_FILTER_PATH_MAX_LINES
      const copiedPathsExceedBytes = inlinePaths.length > 0 && inlineFilterPathsExceedLimits(inlinePaths)
      if (tooManyCopiedPaths || copiedPathsExceedBytes) {
        filledCopyRef.current = key
        copiedPathsTooLarge = true
        if (insightCapacitySource) {
          setInsightCapacityPaths('')
          toast(tooManyCopiedPaths
            ? '源任务目录清单超过 1 万条，无法自动回填，请手动粘贴目录路径'
            : '源任务目录清单内容过大，无法自动回填，请手动粘贴目录路径', 'error')
        } else {
          setInputMode('upload')
          setFilterPaths('')
          toast(tooManyCopiedPaths
            ? '源任务清单超过 1 万条，无法直接回填编辑，请改用上传清单文件'
            : '源任务清单内容过大，无法直接回填编辑，请改用上传清单文件', 'error')
        }
      } else if (!hasCompleteInlinePaths && pathCount > 0) {
        if (copyFilterPathsError) {
          copiedPathsUnavailable = true
          if (insightCapacitySource) {
            setInsightCapacityPaths('')
          } else {
            setInputMode('upload')
            setFilterPaths('')
          }
          if (!copyPathsErrorNotifiedRef.current) {
            copyPathsErrorNotifiedRef.current = true
            toast(insightCapacitySource ? '源任务目录清单加载失败，请刷新页面重试' : '源任务筛选路径加载失败，请刷新页面重试', 'error')
          }
        } else {
          copyPathsErrorNotifiedRef.current = false
          if (!copyFilterPathsFetched) return
          copiedPaths = copyFilterPathsData?.items || []
          if (!copyFilterPathsData || copyFilterPathsData.total !== pathCount || copiedPaths.length !== pathCount || inlineFilterPathsExceedLimits(copiedPaths)) {
            copiedPathsUnavailable = true
            if (insightCapacitySource) {
              setInsightCapacityPaths('')
              toast(copyFilterPathsData && copyFilterPathsData.total === pathCount && copiedPaths.length === pathCount
                ? '源任务目录清单内容过大，无法自动回填，请手动粘贴目录路径'
                : '源任务目录清单加载不完整，请刷新页面重试', 'error')
            } else {
              setInputMode('upload')
              setFilterPaths('')
              toast(copyFilterPathsData && copyFilterPathsData.total === pathCount && copiedPaths.length === pathCount
                ? '源任务清单内容过大，无法直接回填编辑，请改用上传清单文件'
                : '源任务筛选路径加载不完整，请刷新页面重试', 'error')
            }
          }
        }
      }
    }
    filledCopyRef.current = key
    setName(nextCopyTaskName(t.name))
    setPriority(t.priority ?? null)
    if (taskType === 'insight') {
      setInsightMode(t.insight_kind || 'capacity')
      setInsightListType(t.list_type || 'all_files')
      setInsightCapacityListType(t.filter_type === 'dir_list' ? 'dir_list' : 'all')
      setInsightCapacityPaths(t.filter_type === 'dir_list' && !copiedPathsTooLarge && !copiedPathsUnavailable ? copiedPaths.join('\n') : '')
      setInsightManifestFs(t.manifest_fs || '')
      // 复制时按源任务的来源回填：有 manifest_fs 就是远端 TXT，
      // 否则是粘贴清单。粘贴的内容现在持久化了，可以真正回填 —— 之前留空会让
      // 副本变成一个没有任何候选清单的 file_list 任务，跑出来 0 个文件。
      setInsightSelectionMode(t.manifest_fs ? 'remote' : 'paste')
      setInsightSelectionText('')
      if (!t.manifest_fs && t.selection_source === 'inline') {
        void (async () => {
          try {
            const res = await getInsightSelection(t.id, 1, 1000)
            if (res.total > res.items.length) {
              toast(`源任务清单共 ${res.total.toLocaleString('zh-CN')} 条，超过可回填上限，请改用远端清单文件`, 'error')
              return
            }
            setInsightSelectionText(res.items.join('\n'))
          } catch {
            toast('源任务清单加载失败，请手动重新粘贴', 'error')
          }
        })()
      }
      // 属性列与哈希是任务的一部分，复制时必须回填 —— 否则用户以为复制了
      // 一个带属性的任务，实际提交的是只有 path 列的版本。
      // Path 恒选由 normalizeExportAttrs 保证，这里只回填存储值。
      setInsightExportAttrs(t.export_attrs && t.export_attrs.length > 0 ? t.export_attrs : ['Path'])
      setInsightExportHash(t.export_hash ?? '')
      setInsightOptions({ source_region: t.source_region, destination_region: t.destination_region,
        source_list_mode: t.source_list_mode, destination_list_mode: t.destination_list_mode,
        list_concurrency: t.list_concurrency, sort_parallel: t.sort_parallel, sort_memory: t.sort_memory })
    }
    // 直接使用源端和目标端，不再需要方向交换
    setSourceFS(t.source_fs || '')
    // A copied landing task whose destination currently matches the region
    // default leaves the field empty so the new task resolves its own default
    // path instead of turning the hidden archive path into an explicit
    // destination the creator may not be allowed to use. The flag is a
    // per-read derived hint (not persisted provenance).
    setDestinationFS(taskType === 'landing' && t.destination_from_default ? '' : (t.destination_fs || ''))
    setBwLimit(t.bw_limit || '')
    setTransfers(t.transfers ? String(t.transfers) : '')
    setCheckers(t.checkers ? String(t.checkers) : '')
    setMultiThreadStreams(t.multi_thread_streams ? String(t.multi_thread_streams) : '')
    // A stored 0 (uncapped) or an absent field cannot be copied as-is: create
    // treats 0 as "use the default", which is 1. Start from that default so
    // the select's state and its visible option agree.
    setMaxShardsPerWorker(t.max_shards_per_worker ? String(t.max_shards_per_worker) : '1')
    setCapacitySharding(!!t.capacity_sharding)
    setConflictPolicy(t.conflict_policy || 'newest')
    setLinks(!!t.links)
    setDryRun(!!t.dry_run)
    setFeishuNotify(!!t.feishu_notify)
    if ((taskType === 'sync' || taskType === 'landing') && ft !== 'all') {
      setFilterScope('list')
      setListKind(ft === 'dir_list' ? 'dir_list' : 'file_list')
      if (usesUserManifest) {
        setInputMode(t.manifest_source ? 'remote' : 'upload')
        setManifestRemoteFs(t.manifest_source || '')
      } else {
        if (!copiedPathsTooLarge && !copiedPathsUnavailable) {
          setInputMode('paste')
          setFilterPaths(copiedPaths.join('\n'))
        }
      }
    } else {
      setFilterScope('all')
      setInputMode('paste')
    }
    setSchedule(t.schedule || '')
    setMinAgeDays(t.min_age_days ? String(t.min_age_days) : '0')
    setPinned(t.pinned_workers || [])
	setListFirstCopy(!!t.list_first_copy)
	setDiffPrecheck(!!t.diff_precheck)
	setAdvancedOptionsOpen(!!t.list_first_copy || !!t.diff_precheck)
  }, [copyTaskData, copyId, copyFetched, copyError, copyFilterPathsData, copyFilterPathsFetched, copyFilterPathsError, taskType])

  const insightSourceRegion = useMemo(() => {
    if (taskType !== 'insight') return null
    const remoteName = sourceFS.split(':', 1)[0]?.trim()
    if (!remoteName || !sourceFS.includes(':')) return null
    const region = String(remotes.find((remote) => remote.name === remoteName)?.params?.dm_region || '').trim()
    return region || null
  }, [remotes, sourceFS, taskType])

  const eligibleWorkers = useMemo(() => {
    return workers.filter((w) => {
      if (w.status !== 'online' || w.scheduling_disabled) return false
      if (w.connection_state && w.connection_state !== 'connected') return false
      if (w.scheduling_state && w.scheduling_state !== 'enabled') return false
      if (w.health_state && w.health_state !== 'healthy') return false
      if (taskType === 'insight' && (!insightSourceRegion || String(w.region || '').trim() !== insightSourceRegion)) return false
      return true
    })
  }, [insightSourceRegion, taskType, workers])

  useEffect(() => {
    if (taskType !== 'insight' || !insightSourceRegion) return
    setPinned((current) => current.filter((id) => eligibleWorkers.some((worker) => worker.id === id)))
  }, [eligibleWorkers, insightSourceRegion, taskType])

  const normalizedFilterPaths = useMemo(
    () => normalizeInlineFilterPaths(filterPaths),
    [filterPaths],
  )
  // 粘贴清单复用同一套归一化（去重 + 字节统计），限制也一致。
  const normalizedInsightSelection = useMemo(
    () => normalizeInlineFilterPaths(insightSelectionText),
    [insightSelectionText],
  )
  const normalizedInsightCapacityPaths = useMemo(
    () => normalizeInlineFilterPaths(insightCapacityPaths),
    [insightCapacityPaths],
  )

  // A manifest-driven task cannot run on a cron: the server re-runs it by
  // resetting its existing shards instead of regenerating the listing, and
  // rejects schedule with a 400. Mirror that rule here so the option is not
  // offered and then refused on submit.
  const usesManifestTask = useMemo(() => {
    const uploadsManifest = (taskType === 'sync' || taskType === 'landing') && filterScope === 'list' && inputMode !== 'paste'
    if (taskType === 'sync') return uploadsManifest || listFirstCopy || diffPrecheck
    return uploadsManifest
  }, [taskType, filterScope, inputMode, listFirstCopy, diffPrecheck])

  // Task types that expose the 执行策略 section at all. Shared by the request
  // builder and the confirmation summary so the two cannot drift apart.
  const hasSchedule = taskType === 'sync' || taskType === 'landing' || taskType === 'warmup' || taskType === 'insight'

  function computeSchedule() {
    if (schedule === 'custom') return scheduleCustom.trim()
    return schedule
  }

  // Live validation for the custom expression. Empty presets are not an error
  // here: choosing no frequency is caught by validateSection instead, so the
  // field only complains once there is something to complain about.
  const cronError = useMemo(() => {
    if (executionMode !== 'scheduled' || schedule !== 'custom') return ''
    if (!scheduleTouched && !scheduleCustom.trim()) return ''
    const result = validateCron(scheduleCustom)
    return result.ok ? '' : result.error
  }, [executionMode, schedule, scheduleCustom, scheduleTouched])

  function computeMinAge() {
    if (minAgeDays === 'custom') return Number(minAgeCustom) || 0
    return Number(minAgeDays) || 0
  }

  function buildBody() {
    const useManifest = (taskType === 'sync' || taskType === 'landing') && filterScope === 'list' && inputMode !== 'paste'
    const body: Record<string, unknown> = {
      name: name.trim(),
      task_type: taskType,
      source_fs: sourceFS,
      bw_limit: bwLimit || undefined,
      transfers: transfers ? Number(transfers) : undefined,
      checkers: checkers ? Number(checkers) : undefined,
      multi_thread_streams: multiThreadStreams ? Number(multiThreadStreams) : undefined,
    }
    // 未指定优先级时不发送该字段，交给服务端按任务类型取默认值。
    if (priority !== null) body.priority = priority
    if (taskType !== 'insight') {
      body.destination_fs = destinationFS
      body.conflict_policy = conflictPolicy || 'newest'
      body.links = (links && !uploadedFileList) || undefined
      body.dry_run = dryRun || undefined
      body.feishu_notify = feishuNotify || undefined
    }
    if (pinned.length) body.pinned_workers = pinned

    body.max_shards_per_worker = shardLimitValue
    if (taskType === 'sync') {
		if (listFirstCopy) body.list_first_copy = true
		if (diffPrecheck) body.diff_precheck = true
		// Opting in is only meaningful for a file list; the server rejects the
		// incompatible combinations, so do not send them from the form.
		if (capacitySharding && filterScope === 'list' && listKind === 'file_list' && !listFirstCopy && !diffPrecheck) {
			body.capacity_sharding = true
		}
    }
    if (taskType === 'sync' || taskType === 'landing') {
      body.filter_type = filterScope === 'all' ? 'all' : listKind
      body.filter_paths = filterScope === 'all' || useManifest
        ? undefined
        : normalizedFilterPaths.paths
    }
    if (taskType === 'insight' && insightMode === 'capacity' && insightCapacityListType === 'dir_list') {
      body.filter_type = 'dir_list'
      body.filter_paths = normalizedInsightCapacityPaths.paths
    }
    if (useManifest) {
      body.manifest_mode = true
    }

    if (hasSchedule && !usesManifestTask && executionMode === 'scheduled') {
      // Only cron is offered now; delay_hours stays supported by the API for
      // existing tasks but is no longer reachable from the form.
      const sched = computeSchedule()
      if (sched) body.schedule = sched
    }
    if (taskType === 'landing' && !uploadedFileList) {
      const days = computeMinAge()
      body.min_age_days = days
    }
    return { body, useManifest }
  }

  async function submit() {
    if (submitting) return
	if (taskType === 'insight' && insightMode !== 'capacity') {
		setSubmitting(true)
		try {
			const created = await createInsightManifest({
				...insightOptions,
				source_region: undefined,
				destination_region: undefined,
				mode: insightMode,
				name: name.trim(),
				source_fs: sourceFS,
				destination_fs: insightMode === 'diff' ? destinationFS : undefined,
				// 粘贴清单走 selection_paths，远端 TXT 走 manifest_fs；两者互斥。
				manifest_fs:
					insightListType === 'all_files' || insightSelectionMode === 'paste'
						? undefined
						: insightManifestFs,
				selection_paths:
					insightListType === 'all_files' || insightSelectionMode !== 'paste'
						? undefined
						: normalizedInsightSelection.paths,
				list_type: insightListType,
				// 只有导出清单支持属性列；切到差异清单时清空（后端会 400）。
				// Path 恒选且是隐含列：只勾 Path 等于「不要属性清单」，此时
				// 不发 export_attrs，让后端走直通分支（不产 attrs.tsv、不 lstat）。
				export_attrs: (() => {
					if (insightMode !== 'export') return undefined
					const requested = insightExportAttrs.filter((attr) => attr !== 'Path')
					return requested.length > 0 ? insightExportAttrs : undefined
				})(),
				export_hash: insightMode === 'export' ? insightExportHash : undefined,
			})
			toast(`${insightMode === 'export' ? '清单导出' : '差异清单'}任务已创建，结果路径：${created.output_path || '等待工作节点生成'}`, 'success')
			void queryClient.invalidateQueries({ queryKey: ['insight-manifests'] })
			void queryClient.invalidateQueries({ queryKey: ['tasks', 'insight'] })
			navigate(cfg.back)
		} catch (e) {
			toast(`创建失败: ${(e as Error).message}`, 'error')
		} finally {
			setSubmitting(false)
		}
		return
    }
    const { body, useManifest } = buildBody()
    if (filterScope === 'list' && !listKind) {
      toast('请选择清单内容', 'error')
      return
    }
    const selectedListKind = listKind
    if (useManifest) {
      if (inputMode === 'upload' && !manifestFile) { toast('请选择要上传的清单文件', 'error'); return }
      if (inputMode === 'remote' && !manifestRemoteFs) { toast('请选择清单所在远端和文件', 'error'); return }
    }

    setSubmitting(true)
    try {
      const created = await createTask(body)
      if (useManifest) {
        const formData = new FormData()
        formData.append('list_type', selectedListKind || 'file_list')
        if (inputMode === 'upload' && manifestFile) {
          formData.append('file', manifestFile)
        } else {
          formData.append('source_fs', manifestRemoteFs)
        }
        try {
          const res = await uploadPathsFile(created.id, formData)
          if (res.shards != null) toast(`任务创建成功，清单切分 ${res.shards} 个分片（${res.lines ?? 0} 条）`, 'success')
          else toast('任务创建成功，清单正在后台导入，请稍后在任务列表查看分片进度', 'success')
        } catch (uploadErr) {
          toast(`任务已创建，但清单上传失败：${(uploadErr as Error).message}。请到任务详情页重新上传清单。`, 'error')
          navigate(`/task/${encodeURIComponent(created.id)}`)
          return
        }
      } else {
        toast('任务创建成功', 'success')
      }
      queryClient.invalidateQueries({ queryKey: ['tasks'] })
      if (taskType !== 'insight') void queryClient.invalidateQueries({ queryKey: ['task-facets', taskType] })
      navigate(cfg.back)
    } catch (e) {
      toast(`创建失败: ${(e as Error).message}`, 'error')
    } finally {
      setSubmitting(false)
    }
  }

  function swapSides() {
    setSourceFS(destinationFS)
    setDestinationFS(sourceFS)
    setSideAPathInfo(sideBPathInfo)
    setSideBPathInfo(sideAPathInfo)
  }


  // syncSourceScopeError 拦截「源端选了远端根范围 + 筛选 all」：那等于把整个集群
  // 拷走，几乎总是误操作。判定与后端 validateSyncSourceScope 同语义，文案也逐字
  // 对齐——同一类错误不该因为在前端拦下还是后端拦下而换一种说法。
  //
  // 需要拦的五种「根」：
  //   1. 挂载点本身（通常就是集群根）；
  //   2. params.root 本身（对象存储是桶名，文件系统是普通目录）；
  //   3. 对象存储上只有桶名、没有桶内前缀的路径；
  //   4. 对象存储上什么都没填——远端根是整个服务，列出的是所有桶，比单个桶还大；
  //   5. 归一化后为 "/"（宿主机文件系统根目录）。
  //
  // 别名不在此展开：用户输入的是展示形态。后端会在真实形态上做权威判定，
  // 因此配置了 dm_path_display 的远端可能到提交时才报错。
  function syncSourceScopeError(fs: string): string {
    const blockMsg = '这会把整个集群复制到目标端，而非某个数据集。请在其下选择子目录，或改用清单（file_list / dir_list）'
    const colon = fs.indexOf(':')
    if (colon <= 0) {
      // 裸本地路径：只有根目录拦截。"//" 这类等价写法一并算根。
      return isRootOnlyPath(fs) ? `源端是本地文件系统的根目录。${blockMsg}` : ''
    }
    const remoteName = fs.slice(0, colon)
    const remote = remotes.find((r) => r.name === remoteName)
    if (!remote) return '' // 不是 dataflux 远端，交给后端

    // 对象存储按 "bucket[/prefix]" 寻址，桶名在路径首段而不在 params.root 里，
    // 所以即便远端没配 root，只写桶名也等于整个桶。
    const bucketAddressed = (remote.type || '').toLowerCase() === 's3'
    const paths = fs.slice(colon + 1)
    const segments = segmentsOf(paths)

    if (isRootOnlyPath(paths)) {
      const hasMounts = (remote.mount_points || []).some(Boolean)
      const hasRoot = !!(remote.params?.root || '').trim()
      if (hasMounts || hasRoot) return `源端是远端 "${remoteName}" 的根目录。${blockMsg}`
      if (remote.type === 'local') {
        // local 远端没配挂载点/root 时，解析到的是宿主机真实的 "/"。
        return `源端是远端 "${remoteName}" 所在主机的文件系统根目录。${blockMsg}`
      }
      if (bucketAddressed) {
        // 空路径 = 整个对象存储服务，列出的是该远端的全部桶。
        return `源端是远端 "${remoteName}" 能看到的全部存储桶（未指定桶和子目录）。${blockMsg}`
      }
      return ''
    }

    // 归一化成绝对形态再与挂载点比较。
    const candidate = '/' + paths
      .replace(/\/+/g, '/')
      .split('/')
      .filter((seg) => seg !== '' && seg !== '.')
      .join('/')
    for (const mount of remote.mount_points || []) {
      if (mount && candidate === toAbsolute(mount)) {
        return `源端是远端 "${remoteName}" 的挂载点根目录 "${mount}" 本身。${blockMsg}`
      }
    }
    const rootParam = segmentsOf(remote.params?.root || '')
    // 后端 ResolveTaskPath 会把相对路径拼到 params.root 下再做桶判定，这里照做，
    // 避免把 root 下的子前缀误判成「另一个整桶」。root 是桶名时 segments==root
    // 会保持单段，仍按整桶拦截，与后端 RootBucket 一致。
    const resolvedSegments = rootParam && segments !== rootParam
      ? `${rootParam}/${segments}`
      : segments
    if (bucketAddressed && resolvedSegments && !resolvedSegments.includes('/')) {
      return `源端是远端 "${remoteName}" 上的整个存储桶 "${resolvedSegments}"。${blockMsg}`
    }
    // 两侧都消解 "." 段，否则 "bucket/." 会绕过这项检查。到这里 root 必是桶内
    // 前缀（整桶已被上面的桶判定截住），叫「配置的根目录」。
    if (rootParam && segments === rootParam) {
      return `源端是远端 "${remoteName}" 配置的根目录 "${remote.params?.root}" 本身。${blockMsg}`
    }
    return ''
  }

  // 把任意形态的路径归一成 "/a/b"（用于与挂载点比较）。
  function toAbsolute(p: string): string {
    return '/' + p.split('/').filter((seg) => seg !== '' && seg !== '.').join('/')
  }

  // 消解空段与 "." 段，用于比较桶名等非绝对路径。
  function segmentsOf(p: string): string {
    return p.split('/').filter((seg) => seg !== '' && seg !== '.').join('/')
  }

  // 只有空、"/"、"." 及其组合才算「没有子目录」，与后端 IsRootOnlyPath 对齐。
  function isRootOnlyPath(p: string): boolean {
    return p.trim().split('/').every((seg) => seg === '' || seg === '.')
  }

  // 单块校验：返回当前分块第一个必填错误；没有错误返回空字符串。
  function validateShardLimit(): string {
    if (!Number.isInteger(shardLimitValue) || shardLimitValue < 1 || shardLimitValue > 100000) {
      return '每工作节点分片上限必须是 1 到 100000 之间的整数'
    }
    if (!user?.is_admin && shardLimitValue > shardLimitMax) {
      return `每工作节点分片上限 ${shardLimitValue} 超过当前账号上限 ${shardLimitMax}，请调低后再创建`
    }
    return ''
  }

  function validateSection(key: SectionKey): string {
    switch (key) {
      case 'basic':
        if (!name.trim()) return '请填写任务名称'
        if (nameTooLong) return nameLimitMessage
        break
      case 'path':
        if (!sourceFS) return `请选择${cfg.sideALabel}远端`
        if (taskType === 'insight' && insightMode === 'diff' && !destinationFS) return '请选择目标端远端'
        // landing 仅当源端区域确实配置了默认归档目标端时才可留空；普通用户用
        // /api/regions 的 has_landing_target 判断，不再依赖仅管理员可见的
        // landing_target，也不在未配置时承诺“服务端会解析”。
        if (taskType === 'landing') {
          if (!destinationFS && !landingDefaultAvailable) {
            return landingRegion
              ? `区域 ${landingRegion} 未配置默认归档目标端，请选择${cfg.sideBLabel}远端`
              : `源端远端未配置区域，无法使用默认归档目标端，请选择${cfg.sideBLabel}远端`
          }
        } else if (taskType !== 'insight' && !destinationFS) {
          return `请选择${cfg.sideBLabel}远端`
        }
        // 与后端 validateSyncSourceScope 对齐：sync / landing / warmup 在筛选
        // 全部文件时都拒绝源端为远端根，不再只拦 sync。
        if (taskType !== 'insight' && filterScope === 'all') {
          const scopeError = syncSourceScopeError(sourceFS)
          if (scopeError) return scopeError
        }
        break
		case 'manifest':
			if (taskType === 'insight' && insightMode === 'capacity') {
				if (insightCapacityListType === 'dir_list') {
					const normalized = normalizedInsightCapacityPaths
					if (normalized.paths.length === 0) return '请粘贴至少一个目录路径'
					if (normalized.paths.length > INLINE_FILTER_PATH_MAX_LINES) {
						return `目录清单不能超过 ${INLINE_FILTER_PATH_MAX_LINES.toLocaleString('zh-CN')} 条`
					}
					if (normalized.bytes > INLINE_FILTER_PATH_MAX_BYTES) {
						return `目录清单不能超过 ${INLINE_FILTER_PATH_MAX_BYTES / 1024 / 1024} MiB`
					}
					if (normalized.maxPathBytes > INLINE_FILTER_PATH_MAX_BYTES_PER_LINE) {
						return `单条路径不能超过 ${INLINE_FILTER_PATH_MAX_BYTES_PER_LINE / 1024} KiB`
					}
				}
				break
			}
			if (taskType === 'insight' && insightMode !== 'capacity' && insightListType !== 'all_files') {
				if (insightSelectionMode === 'paste') {
					if (normalizedInsightSelection.paths.length === 0) return '请粘贴候选清单内容'
					if (inlineFilterPathsExceedLimits(normalizedInsightSelection.paths)) {
						return `粘贴清单超出限制：${INLINE_FILTER_PATH_LIMIT_HINT}`
					}
				} else if (!insightManifestFs) {
					return '请选择候选清单文件'
				}
			}
			break
      case 'schedule':
        if (taskType === 'insight' && insightMode === 'capacity') {
          const error = validateShardLimit()
          if (error) return error
        }
        if (executionMode !== 'scheduled') break
        if (!computeSchedule()) return '请选择执行频率或填写自定义 Cron 表达式'
        if (schedule === 'custom') {
          const result = validateCron(scheduleCustom)
          if (!result.ok) return `Cron 表达式无效：${result.error}`
        }
        break
      case 'policy':
        if (minAgeDays === 'custom' && (!minAgeCustom || Number(minAgeCustom) < 0)) return '请填写归档策略天数（最小为 0）'
        break
      case 'filter':
        if (usesManifestTask && inputMode !== 'paste' && !canUploadManifest) {
          return '当前账号没有上传清单文件的权限（需要任务 Update 能力）；请改为直接粘贴清单，或联系管理员授予 Update'
        }
        if (filterScope === 'list') {
          if (!listKind) return '请选择清单内容'
          if (inputMode === 'paste') {
            const normalized = normalizedFilterPaths
            if (normalized.paths.length === 0) return listKind === 'dir_list' ? '请粘贴至少一个目录路径' : '请粘贴至少一个文件路径'
            if (normalized.paths.length > INLINE_FILTER_PATH_MAX_LINES) {
              return `粘贴清单不能超过 ${INLINE_FILTER_PATH_MAX_LINES.toLocaleString('zh-CN')} 条，请切换为上传清单文件`
            }
            if (normalized.bytes > INLINE_FILTER_PATH_MAX_BYTES) {
              return `粘贴清单不能超过 ${INLINE_FILTER_PATH_MAX_BYTES / 1024 / 1024} MiB，请切换为上传清单文件`
            }
            if (normalized.maxPathBytes > INLINE_FILTER_PATH_MAX_BYTES_PER_LINE) {
              return `单条路径不能超过 ${INLINE_FILTER_PATH_MAX_BYTES_PER_LINE / 1024} KiB，请切换为上传清单文件`
            }
          } else if (inputMode === 'upload' && !manifestFile) {
            return '请选择要上传的清单文件'
          } else if (inputMode === 'remote' && !manifestRemoteFs) {
            return '请选择清单所在远端和文件'
          }
        }
        break
      case 'advanced':
		if (diffPrecheck && conflictPolicy !== 'skip') return '差异清单预筛选仅适用于“跳过同名文件”'
		if ((listFirstCopy || diffPrecheck) && filterScope === 'list' && inputMode === 'upload') return '清单策略请使用远端 TXT 或粘贴路径，避免将大清单上传到浏览器'
		break
	  case 'transfer': {
		if (transfers !== '') {
		  const t = Number(transfers)
		  if (!Number.isInteger(t) || t < 1 || t > 64) {
			return '并发传输数必须是 1 到 64 之间的整数'
		  }
		}
		if (checkers !== '') {
		  const c = Number(checkers)
		  if (!Number.isInteger(c) || c < 1 || c > 256) {
			return '检查并发数必须是 1 到 256 之间的整数'
		  }
		}
        return validateShardLimit()
	  }
      default:
        break
    }
    return ''
  }

  // 单页多分块填写：按页面从上到下的分块顺序做整体校验，第一个错误落在对应分块内。
  function findFirstError(): { section: SectionKey; message: string } | null {
    for (const sec of SECTION_ORDER[taskType]) {
      const message = validateSection(sec.key)
      if (message) return { section: sec.key, message }
    }
    return null
  }

  // 点“新建任务”先做整体校验，通过后进入完整配置确认页，确认后才真正创建。
  //
  // 失败时除了把字段标红，还要在右下角弹一条提示：创建页很长，第一个错误所在
  // 的分块常常在视口之外，只靠滚动定位用户未必能察觉为什么点不动按钮。
  function requestCreate() {
    setAttempted(true)
    const firstError = findFirstError()
    if (firstError) {
      toast(firstError.message, 'error')
      return
    }
    setConfirmOpen(true)
  }

  function jumpToSection(key: SectionKey) {
    const section = document.getElementById(`create-${key}`)
    section?.focus({ preventScroll: true })
    section?.scrollIntoView?.({ block: 'start' })
  }

  const currentError = attempted ? findFirstError() : null
  const errorSig = currentError ? `${currentError.section}:${currentError.message}` : ''
  const transfersInvalid = transfers !== '' && (() => { const t = Number(transfers); return !Number.isInteger(t) || t < 1 || t > 64 })()
  const checkersInvalid = checkers !== '' && (() => { const c = Number(checkers); return !Number.isInteger(c) || c < 1 || c > 256 })()
  useEffect(() => {
    if (!errorSig || !currentError) return
    jumpToSection(currentError.section)
  }, [errorSig])

  const pageTopRef = useRef<HTMLDivElement>(null)
  useEffect(() => {
    if (confirmOpen) pageTopRef.current?.scrollIntoView?.({ block: 'start' })
    // Entering the confirmation view starts with the default target masked
    // again; revealing it while editing must not carry into the summary.
    setShowDefaultTarget(false)
  }, [confirmOpen])

  function summarySections(): { title: string; rows: [string, string][] }[] {
    // Format a fs string (e.g. "ttttt:test-dir") into a human-readable path.
    // For sftp/local remotes without mount_points, prepend the remote's root param.
    function formatFs(fsStr: string): string {
      if (!fsStr) return '—'
      const colonIdx = fsStr.indexOf(':')
      if (colonIdx <= 0) return fsStr
      const rname = fsStr.slice(0, colonIdx)
      const subPath = fsStr.slice(colonIdx + 1)
      const remote = remotes.find((r) => r.name === rname)
      if (!remote) return fsStr
      const hasMounts = (remote.mount_points || []).filter(Boolean).length > 0
      if (!hasMounts && (remote.type === 'sftp' || remote.type === 'local')) {
        const root = remote.params?.root?.replace(/\/+$/, '') || ''
        if (root) {
          const full = subPath ? `${root}/${subPath.replace(/^\/+/, '')}` : root
          return `${rname}:${full}`
        }
      }
      return fsStr
    }

    const sections: { title: string; rows: [string, string][] }[] = []
    const prioLabel = priority === null
      ? (bulkPriority ? '默认（低）' : '默认')
      : priority === -1 ? '低' : priority === 1 ? '高' : priority === 2 ? '紧急' : (bulkPriority ? '普通' : '默认')
    sections.push({
      title: '基本信息',
      rows: [
        ['任务名称', name.trim() || '—'],
        ['任务类型', taskType === 'insight' ? ({ capacity: '容量查询', export: '导出清单', diff: '差异清单' }[insightMode]) : TASK_TYPE_LABEL[taskType]],
        ['优先级', prioLabel],
      ],
    })
    sections.push({
      title: '数据路径',
      rows: taskType === 'insight'
        ? [
            [insightMode === 'capacity' ? cfg.sideALabel : '源端目录', formatFs(sourceFS)],
            ...(insightMode === 'diff' ? [['目标端目录', formatFs(destinationFS)] as [string, string]] : []),
          ]
        : [
            [cfg.sideALabel, formatFs(sourceFS)],
            [cfg.sideBLabel, destinationFS
              ? formatFs(destinationFS)
              : taskType === 'landing' && landingDefaultAvailable
                ? '区域默认归档目标端（由系统生成，创建时解析）'
                : taskType === 'landing'
                  ? '未配置（请返回填写目标端）'
                  : '—'],
          ],
    })
    if (taskType !== 'insight') {
      sections.push({
        title: '传输选项',
        rows: [
          ['限速', bwLimit || '不限'],
          ['并发传输数', transfers ? String(transfers) : '默认 4'],
          ['检查并发数', checkers ? String(checkers) : transfers ? `${Number(transfers) * 2}（自动）` : '默认 8（自动）'],
          ['单文件多线程流数', multiThreadStreams ? String(multiThreadStreams) : '默认 8'],
          ['每工作节点分片上限', `${shardLimitValue} 个`],
          ...(taskType !== 'landing' ? [['同名文件冲突策略', CONFLICT_POLICY_LABEL[conflictPolicy] || conflictPolicy || '—'] as [string, string]] : []),
          ...(taskType !== 'landing' ? [['拷贝符号链接', links ? '开启' : '关闭'] as [string, string]] : []),
          ['试运行', dryRun ? '开启（仅模拟，不传输）' : '关闭'],
        ],
      })
    }
    if (taskType === 'insight' && insightMode !== 'capacity') {
		sections.push({
			title: '清单配置',
			rows: [
				['列举范围', INSIGHT_LIST_TYPE_LABELS[insightListType]],
				...(insightListType === 'all_files'
					? []
					: insightSelectionMode === 'paste'
						? [['候选清单', `粘贴 ${normalizedInsightSelection.paths.length.toLocaleString('zh-CN')} 条路径`] as [string, string]]
						: [['候选清单文件', insightManifestFs || '—'] as [string, string]]),
			],
		})
	}
    if (taskType === 'insight' && insightMode === 'capacity' && insightCapacityListType === 'dir_list') {
		sections.push({
			title: '清单配置',
			rows: [
				['目录范围', '指定目录'],
				['目录清单', `粘贴 ${normalizedInsightCapacityPaths.paths.length.toLocaleString('zh-CN')} 条路径`],
			],
		})
	}
    if (hasSchedule && !usesManifestTask) {
      let execLabel = '立即执行'
      if (executionMode === 'scheduled') {
        execLabel = schedule
          ? schedule === 'custom'
            ? scheduleCustom || '自定义'
            : SCHEDULE_OPTIONS.find((o) => o.value === schedule)?.label || schedule
          : '定时执行（未配置）'
      }
      const rows: [string, string][] = [['执行方式', execLabel]]
      if (taskType === 'insight') rows.push(['每工作节点分片上限', `${shardLimitValue} 个`])
      sections.push({ title: '执行策略', rows })
    }
    if (feishuEnabled && taskType !== 'insight') {
      sections.push({ title: '通知', rows: [['飞书通知', feishuNotify ? '开启' : '关闭']] })
    }
    if (taskType === 'landing') {
      const ageLabel = minAgeDays === 'custom' ? `${minAgeCustom} 天` : minAgeDays === '0' ? '0 天（全部文件）' : `${minAgeDays} 天`
      sections.push({ title: '归档策略', rows: [['文件年龄', ageLabel]] })
    }
    if (taskType === 'sync' || taskType === 'landing') {
      const filterRows: [string, string][] = [['范围', filterScope === 'all' ? '全部文件' : '指定清单']]
		if (taskType === 'sync' && listFirstCopy) filterRows.push(['清单策略', '源端列举并流式同步'])
		if (taskType === 'sync' && diffPrecheck) filterRows.push(['预筛选', '差异清单（仅拷贝源端独有文件）'])
      let listDesc = ''
      if (filterScope === 'list') {
        if (inputMode === 'paste') {
          const count = normalizedFilterPaths.paths.length
          listDesc = `指定清单 · 直接粘贴（${count} 条${listKind === 'dir_list' ? '目录' : '文件'}路径）`
        } else if (inputMode === 'upload') {
          listDesc = manifestFile ? `上传文件：${manifestFile.name}（${fmtBytes(manifestFile.size)}）` : '上传文件（未选择文件）'
        } else {
          listDesc = manifestRemoteFs ? `从远端读取：${manifestRemoteFs}` : '从远端读取（未选择）'
        }
        filterRows.push(['清单内容', listKind === 'file_list'
          ? (inputMode === 'paste' ? '文件路径（每行也可为目录，自动识别）' : '文件路径（目录条目会被忽略）')
          : '目录路径'])
        filterRows.push(['清单提供方式', listDesc])
      }
      sections.push({ title: '文件筛选', rows: filterRows })
    }
    if (taskType !== 'insight' || insightMode === 'capacity') {
		sections.push({
			title: '指定工作节点',
			rows: [['指定工作节点', pinned.length ? pinned.join('、') : '不指定（自动分配）']],
		})
	}
    return sections
  }

  const shardLimitField = (
    <label
      title="限制该任务在每台工作节点上同时运行的分片数。默认 1，调高后可并行处理更多分片。工作节点自身的总分片上限始终生效。"
      className="block w-[190px] cursor-help text-[14px] font-medium text-text-sub"
    >
      每工作节点分片上限
      <select
        value={maxShardsPerWorker}
        onChange={(e) => setMaxShardsPerWorker(e.target.value)}
        className="mt-1 w-full rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 text-[14px]"
      >
        {shardLimitOutOfRange !== undefined && (
          <option value={String(shardLimitOutOfRange)} disabled>
            {shardLimitOutOfRange}（当前）
          </option>
        )}
        {shardLimitOptions.map((n) => (
          <option key={n} value={String(n)}>
            {n}
          </option>
        ))}
      </select>
    </label>
  )

  const defaultDestinationSummary = (
    <span className="inline-flex flex-wrap items-center gap-2">
      {showDefaultTarget && landingDefaultTarget && (
        <span className="font-mono">
          {landingDefaultTarget.remote_name}:{landingDefaultTarget.bucket}/{landingDefaultTarget.region}/&lt;任务ID&gt;/
        </span>
      )}
      {landingDefaultTarget && (
        <button
          type="button"
          onClick={() => setShowDefaultTarget((value) => !value)}
          aria-label={showDefaultTarget ? '隐藏目标端' : '查看目标端'}
          className="rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-0.5 text-[12px] font-medium text-text-sub hover:border-text-hint hover:text-brand"
        >
          {showDefaultTarget ? '隐藏' : '查看'}
        </button>
      )}
    </span>
  )

  const visibleSections = SECTION_ORDER[taskType].filter((section) => {
	// 清单类任务无法定时重跑（服务端按重置分片的方式重跑上一份清单），
	// 直接隐藏执行策略，避免用户选了频率再被 400 拒绝。
	if (section.key === 'schedule' && usesManifestTask) return false
	if (section.key === 'notify' && !feishuEnabled) return false
	// An uploaded file_list cannot use min_age, so its policy controls are
	// hidden; drop the now-empty section shell for landing tasks too.
	if (section.key === 'policy' && uploadedFileList) return false
	if (taskType !== 'insight') return true
	if (insightMode === 'capacity') return true
	return section.key !== 'schedule' && section.key !== 'worker'
  })
  const sectionIds = visibleSections.map(section => `create-${section.key}`).join(' ')
  const [activeId, setActiveId] = useState('create-basic')
  useEffect(() => {
    const form = pageTopRef.current
    const main = form?.closest('main')
    const nav = form?.querySelector('nav')
    if (!form || !main || !nav) return
    const sections = sectionIds.split(' ').map(id => document.getElementById(id)).filter((el): el is HTMLElement => !!el)
    const update = () => {
      const top = nav.getBoundingClientRect().bottom + 48
      const atEnd = main.scrollTop > 0 && main.scrollTop + main.clientHeight >= main.scrollHeight - 1
      const current = atEnd ? sections.at(-1) : sections.filter(el => el.getBoundingClientRect().top <= top).at(-1)
      setActiveId((current ?? sections[0])?.id ?? '')
    }
    update()
    main.addEventListener('scroll', update, { passive: true })
    const observer = typeof ResizeObserver === 'undefined' ? null : new ResizeObserver(update)
    observer?.observe(form)
    return () => {
      observer?.disconnect()
      main.removeEventListener('scroll', update)
    }
  }, [sectionIds, confirmOpen, canCreate])

  if (!canCreate) {
    return <div className="rounded-[var(--radius-card)] border border-border bg-card p-8 text-center text-[14px] text-text-muted">没有创建该类型任务的权限</div>
  }

  // 完整配置确认页：与新建任务页面同宽的大页面，不再是弹窗。
  if (confirmOpen) {
    return (
      <div ref={pageTopRef} className="dm-form-surface space-y-3">
        <div className="flex items-center gap-3 rounded-[var(--radius-card)] border border-border bg-card px-4 py-3 shadow-[var(--shadow-card)]">
          <button
            type="button"
            onClick={() => setConfirmOpen(false)}
            disabled={submitting}
            aria-label="返回"
            className="flex h-8 w-8 shrink-0 items-center justify-center rounded-[var(--radius-control)] border border-border-strong text-text-sub transition-colors hover:border-text-hint hover:bg-surface-sub hover:text-brand disabled:opacity-50"
          >
            <ArrowLeftIcon />
          </button>
          <div>
            <h1 className="text-[21px] font-semibold leading-6 tracking-tight text-text">确认任务配置</h1>
            <p className="text-[14px] text-text-muted">请核对以下完整配置，确认后才会真正创建任务</p>
          </div>
        </div>
        {summarySections().map((sec) => (
          <section key={sec.title} className="rounded-[var(--radius-card)] border border-border bg-card p-5 shadow-[var(--shadow-card)]">
            <h2 className="text-[14px] font-semibold text-text">{sec.title}</h2>
            <dl className="mt-3 grid grid-cols-1 gap-x-6 gap-y-1.5 sm:grid-cols-2">
              {sec.rows.map(([k, v]) => (
                <div key={k} className="flex gap-2 text-[14px]">
                  <dt className="shrink-0 text-text-muted">{k}</dt>
                  <dd className="min-w-0 flex-1 break-all text-right font-medium text-text-body sm:text-left">
                    {taskType === 'landing' && !destinationFS && landingDefaultAvailable && k === cfg.sideBLabel && sec.title === '数据路径'
                      ? defaultDestinationSummary
                      : v}
                  </dd>
                </div>
              ))}
            </dl>
          </section>
        ))}
        <div className="sticky bottom-0 z-10 flex justify-end gap-2 rounded-card border border-border bg-card p-3 shadow-card">
          <button type="button" onClick={() => setConfirmOpen(false)} disabled={submitting} className="inline-flex h-8 items-center rounded-[var(--radius-control)] border border-border-strong px-3 text-[13px] text-text-sub">
            返回修改
          </button>
          <button type="button" onClick={submit} disabled={submitting} className="inline-flex h-8 items-center rounded-[var(--radius-control)] bg-brand px-3 text-[13px] text-card disabled:opacity-50">
            {submitting ? '创建中…' : '确认创建'}
          </button>
        </div>
      </div>
    )
  }

  const pathPanel = (label: string, value: string, onChange: (v: string) => void, typeFilter: string | null, side: 'a' | 'b', required = true) => {
    const pathInfo = side === 'a' ? sideAPathInfo : sideBPathInfo
    const setPathInfo = side === 'a' ? setSideAPathInfo : setSideBPathInfo
    const showDestHint = side === 'b' && pathInfo && !pathInfo.exists && !pathInfo.inconclusive

    // 源端既可以是一个目录，也可以是一个文件：后端在派发时用
    // SplitSingleFileSource 把单文件折叠成 fs=父目录 + files-from=[文件名]，
    // 因此浏览框要同时给出文件和目录的选择。目标端始终是目录——单文件源会
    // 落到该目录下，若用户把目标填成同名文件，下面的 transform 会把文件名去掉。
    // insight 是列举/统计而不是搬运，源端必须是目录，保持只选目录。
    const browserKind = side === 'a' && taskType !== 'insight' ? 'both' : 'directory'

    // For destination: before path-check fires, strip the trailing filename if
    // source is a known file and destination ends with the same leaf name.
    const transformPathBeforeCheck = side === 'b' && sideAPathInfo?.type === 'file' && sourceFS
      ? (fsStr: string) => {
          const srcIdx = sourceFS.lastIndexOf('/')
          const srcLeaf = srcIdx >= 0 ? sourceFS.slice(srcIdx + 1) : sourceFS
          if (srcLeaf && fsStr.endsWith('/' + srcLeaf)) {
            const corrected = withS3DirectoryMarker(fsStr.slice(0, fsStr.length - srcLeaf.length - 1), remotes)
            toast(`目标端已自动去除文件名 "${srcLeaf}"，文件将拷贝到目录下`, 'info')
            return corrected
          }
          return fsStr
        }
      : undefined

    // For source: when detection completes and confirms it's a file, also check
    // whether the destination already has the same trailing filename and strip it.
    const handleSrcPathInfo = side === 'a'
      ? (info: import('@/api/fs').PathCheckResult | null) => {
          setSideAPathInfo(info)
          if (info?.type === 'file' && sourceFS && destinationFS) {
            const srcIdx = sourceFS.lastIndexOf('/')
            const srcLeaf = srcIdx >= 0 ? sourceFS.slice(srcIdx + 1) : sourceFS
            if (srcLeaf && destinationFS.endsWith('/' + srcLeaf)) {
              const corrected = withS3DirectoryMarker(destinationFS.slice(0, destinationFS.length - srcLeaf.length - 1), remotes)
              setDestinationFS(corrected)
              setSideBPathInfo(null)
              toast(`目标端已自动去除文件名 "${srcLeaf}"，文件将拷贝到目录下`, 'info')
            }
          }
        }
      : undefined
    return (
      <div className="flex-1 rounded-[var(--radius-card)] border border-border bg-surface-sub p-4">
        <RemotePathPicker
          label={label}
          value={value}
          onChange={onChange}
          onPathInfo={handleSrcPathInfo ?? setPathInfo}
          transformPathBeforeCheck={transformPathBeforeCheck}
          remotes={remotes}
          regions={regions}
          typeFilter={typeFilter}
          required={required}
          browserKind={browserKind}
          hint={side === 'a'
            ? '选择远端后填写目录或单个文件路径；留空表示同步根目录本身。'
            : '选择远端后填写目标目录；留空表示写入挂载点根目录。'}
        />
        {showDestHint && (
          <p className="mt-2 text-[13px] text-queued">⚠ 目标路径不存在，任务执行时将自动创建该目录</p>
        )}
      </div>
    )
  }

  return (
    <div ref={pageTopRef} className="dm-form-surface space-y-3">
      <div className="flex items-center gap-3 rounded-[var(--radius-card)] border border-border bg-card px-4 py-3 shadow-[var(--shadow-card)]">
        <Link
          to={cfg.back}
          aria-label="返回"
          className="flex h-8 w-8 shrink-0 items-center justify-center rounded-[var(--radius-control)] border border-border-strong text-text-sub transition-colors hover:border-text-hint hover:bg-surface-sub hover:text-brand"
        >
          <ArrowLeftIcon />
        </Link>
        <div>
          <h1 className="text-[21px] font-semibold leading-6 tracking-tight text-text">{copyId ? `复制${TASK_TYPE_LABEL[taskType]}任务` : cfg.title}</h1>
		  <p className="text-[14px] text-text-muted">{taskType === 'insight' && insightMode !== 'capacity' ? (insightMode === 'export' ? '列举源端目录并导出可复用文件清单' : '列举源端和目标端目录，导出仅存在于源端的文件清单') : cfg.sub}</p>
        </div>
      </div>

      <nav className="dm-form-nav" aria-label="任务配置导航">
        {visibleSections.map((sec, index) => (
          <button key={sec.key} type="button" aria-controls={`create-${sec.key}`}
            aria-current={activeId === `create-${sec.key}` ? 'location' : undefined}
            aria-invalid={currentError?.section === sec.key}
            onClick={() => jumpToSection(sec.key)}>
            <span aria-hidden="true" className="font-mono text-xs text-brand">{String(index + 1).padStart(2, '0')}</span>
            {sec.title}
          </button>
        ))}
      </nav>

      {visibleSections.map((sec) => {
        const error = currentError && currentError.section === sec.key ? currentError.message : null
        return (
          <SectionCard key={sec.key} id={sec.key} title={sec.title} required={sec.required} optional={sec.optional} error={error}>
            {sec.key === 'basic' && (
              <div className="grid grid-cols-[2fr_1fr] items-start gap-x-5">
                <label className="block min-w-0 text-[14px] font-medium text-text-sub">
                  任务名称<span className="text-failed">*</span>
                  <input value={name} onChange={(e) => setName(e.target.value)} placeholder="为该任务取一个名字" aria-invalid={nameTooLong || (attempted && !name.trim())} className="mt-1 w-full rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 text-[14px] aria-invalid:border-failed aria-invalid:bg-danger-bg" />
                </label>
                {attempted && !name.trim() && <p className="col-start-1 row-start-2 mt-1 text-[13px] text-failed">请填写任务名称</p>}
                {nameTooLong && <p className="col-start-1 row-start-2 mt-1 text-[13px] text-failed">{nameLimitMessage}</p>}
                <label className="col-start-2 row-start-1 min-w-0 text-[14px] font-medium text-text-sub">
                  优先级
                  <select value={priority === null ? (bulkPriority ? 'default' : '0') : String(priority)} onChange={(e) => setPriority(e.target.value === 'default' ? null : Number(e.target.value))} className="mt-1 w-full rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-1.5 text-[14px]">
                    {bulkPriority && <option value="default">默认（低）</option>}
                    <option value={0}>{bulkPriority ? '普通' : '默认'}</option>
                    <option value={-1}>低</option><option value={1}>高</option><option value={2}>紧急</option>
                  </select>
                </label>
              </div>
            )}
			{sec.key === 'insightType' && (
			  <div className="flex flex-wrap gap-2">
				<SegmentedControl
				  size="md"
				  value={insightMode}
				  onChange={setInsightMode}
				  options={INSIGHT_MODE_OPTIONS}
				/>
			  </div>
			)}
            {sec.key === 'path' && (
              <div className="space-y-3">
				{pathPanel(taskType === 'insight' && insightMode !== 'capacity' ? '源端目录' : cfg.sideALabel, sourceFS, setSourceFS, cfg.aType, 'a')}
                {taskType === 'sync' && (
                  <div className="flex justify-start">
                    <button type="button" onClick={swapSides} className="inline-flex items-center gap-1.5 rounded-[var(--radius-control)] border border-border-strong px-2.5 py-1.5 text-[14px] text-text-sub hover:text-brand" title="交换源端和目标端">
                      <SwapIcon />
                      交换源端和目标端
                    </button>
                  </div>
                )}
				{taskType === 'insight' && insightMode === 'diff' && pathPanel('目标端目录', destinationFS, setDestinationFS, cfg.bType, 'b')}
				{taskType !== 'insight' && pathPanel(cfg.sideBLabel, destinationFS, setDestinationFS, cfg.bType, 'b', taskType !== 'landing' || !landingDefaultAvailable)}
				{taskType === 'landing' && !destinationFS && (
					landingDefaultAvailable ? (
						<p className="rounded-[var(--radius-control)] border border-info-bg bg-info-bg px-3 py-2 text-[13px] leading-6 text-brand-hover">
							目标端可留空：将使用源端所在区域的默认归档目标端（归档地址由系统在创建时解析）。
							{landingDefaultTarget && (
								<span className="ml-2 inline-flex items-center gap-2">
									{showDefaultTarget && (
										<span className="font-mono">{landingDefaultTarget.remote_name}:{landingDefaultTarget.bucket}/{landingDefaultTarget.region}/&lt;任务ID&gt;/</span>
									)}
									<button
										type="button"
										onClick={() => setShowDefaultTarget((value) => !value)}
										aria-label={showDefaultTarget ? '隐藏目标端' : '查看目标端'}
										className="rounded-[var(--radius-control)] border border-brand-border bg-card px-2 py-0.5 text-[12px] font-medium text-brand-hover hover:border-brand-border"
									>
										{showDefaultTarget ? '隐藏' : '查看'}
									</button>
								</span>
							)}
						</p>
					) : (
						<p className="rounded-[var(--radius-control)] border border-warn-border bg-warn-bg px-3 py-2 text-[13px] leading-6 text-warn">
							{landingRegion
								? `源端所在区域 ${landingRegion} 未配置默认归档目标端，请填写目标端。`
								: sourceFS ? '源端远端未配置区域，无法使用默认归档目标端，请填写目标端。' : '请先选择源端；若源端区域未配置默认归档目标端，需要填写目标端。'}
						</p>
					)
				)}
              </div>
            )}
			{sec.key === 'manifest' && taskType === 'insight' && insightMode === 'capacity' && (
			  <div className="space-y-4">
				<div className="flex flex-wrap gap-2">
				  {([
					['all', '全部目录'],
					['dir_list', '目录清单'],
				  ] as const).map(([kind, label]) => (
					<button
					  key={kind}
					  type="button"
					  aria-pressed={insightCapacityListType === kind}
					  onClick={() => setInsightCapacityListType(kind)}
					  className={`inline-flex h-8 items-center rounded-[var(--radius-control)] border px-3 text-[13px] ${
						insightCapacityListType === kind
						  ? 'border-brand bg-info-bg text-brand'
						  : 'border-border-strong text-text-sub'
					  }`}
					>
					  {label}
					</button>
				  ))}
				</div>
				{insightCapacityListType === 'dir_list' && (
				  <div className="space-y-2 border-t border-border pt-3">
					<div>
					  <div className="mb-1 text-[14px] font-medium text-text-sub">目录路径列表</div>
					  <textarea
						aria-label="目录清单"
						value={insightCapacityPaths}
						onChange={(e) => setInsightCapacityPaths(e.target.value)}
						rows={8}
						placeholder={'每行一个目录路径，例如：\ndata/users/\nlogs/2024/'}
						className="w-full max-w-[640px] rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 font-mono text-[14px]"
					  />
					  <p className="text-[13px] text-text-muted">
						已添加 {normalizedInsightCapacityPaths.paths.length.toLocaleString('zh-CN')} 条去重路径
					  </p>
					</div>
					<p className="text-[13px] text-text-muted">
					  只统计清单中列出的目录（含子目录）；未列出的目录不会计入。{INLINE_FILTER_PATH_LIMIT_HINT}。
					</p>
				  </div>
				)}
			  </div>
			)}
			{sec.key === 'manifest' && taskType === 'insight' && insightMode !== 'capacity' && (
			  <div className="space-y-4">
				{/* 骨架与数据同步的「文件筛选」一致：第一层分段按钮（无标题），
				    后续子块用 border-t 分隔线切开，每块带一个 14px 的 mb-1 小标题。 */}
				<div className="flex flex-wrap gap-2">
				  {(['all_files', 'file_list', 'dir_list'] as const).map((kind) => (
					<button
					  key={kind}
					  type="button"
					  onClick={() => setInsightListType(kind)}
					  className={`inline-flex h-8 items-center rounded-[var(--radius-control)] border px-3 text-[13px] ${
						insightListType === kind
						  ? 'border-brand bg-info-bg text-brand'
						  : 'border-border-strong text-text-sub'
					  }`}
					>
					  {INSIGHT_LIST_TYPE_LABELS[kind]}
					</button>
				  ))}
				</div>

				{insightListType !== 'all_files' && (
				  <div className="space-y-4 border-t border-border pt-3">
					<div>
					  <div className="mb-1 text-[14px] font-medium text-text-sub">清单提供方式</div>
					  <div className="grid max-w-[820px] grid-cols-1 gap-2 sm:grid-cols-2">
						{([
						  ['paste', '直接粘贴清单', INLINE_FILTER_PATH_LIMIT_HINT, PasteIcon],
						  ['remote', '从远端读取', '适合大清单；需工作节点可访问', CloudDownloadIcon],
						] as const).map(([mode, label, hint, ModeIcon]) => (
						  <button
							key={mode}
							type="button"
							onClick={() => setInsightSelectionMode(mode)}
							title={hint}
							className={`inline-flex min-h-[58px] items-start gap-2 rounded-[var(--radius-card)] border px-3 py-2 text-left ${
							  insightSelectionMode === mode
								? 'border-brand bg-info-bg text-brand'
								: 'border-border-strong bg-card text-text-sub hover:border-border-strong'
							}`}
						  >
							<ModeIcon className="mt-0.5 shrink-0" />
							<span className="min-w-0">
							  <span className="block text-[14px] font-medium">{label}</span>
							  <span className="mt-0.5 block text-[12px] font-normal leading-4 text-text-muted">{hint}</span>
							</span>
						  </button>
						))}
					  </div>
					</div>

					{insightSelectionMode === 'paste' ? (
					  <div>
						<div className="mb-1 text-[14px] font-medium text-text-sub">路径列表</div>
						<textarea
						  value={insightSelectionText}
						  onChange={(e) => setInsightSelectionText(e.target.value)}
						  rows={8}
						  placeholder={
							insightListType === 'dir_list'
							  ? '每行一个目录路径，例如：\ndata/users/\nlogs/2024/'
							  : '每行一个文件路径，例如：\nreport.csv\ndata/users/profile.json'
						  }
						  className="w-full max-w-[640px] rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 font-mono text-[14px]"
						/>
						<p className="text-[13px] text-text-muted">
						  已添加 {normalizedInsightSelection.paths.length.toLocaleString('zh-CN')} 条去重路径
						</p>
					  </div>
					) : (
					  <RemotePathPicker
						label="候选清单文件"
						value={insightManifestFs}
						onChange={setInsightManifestFs}
						remotes={remotes}
						regions={regions}
						required
						browserKind="file"
						hint="选择候选路径 TXT 文件，每行一个路径：相对 source_fs，或以 source_fs 开头的绝对路径。生成结果保存在 Agent worker_dir 的任务目录。"
					  />
					)}
				  </div>
				)}

				{insightMode === 'export' && (
				  <div className="space-y-3 border-t border-border pt-3">
					<div>
					  <div className="mb-1 text-[14px] font-medium text-text-sub">导出属性</div>
					  <p className="text-[13px] text-text-muted">
						默认只输出路径；勾选后额外采集属性。属性取自工作节点本地 POSIX stat，仅支持 local 类型远端。
					  </p>
					</div>
					<div className="flex flex-wrap gap-2">
					  {EXPORT_ATTR_OPTIONS.map(([value, label, hint]) => {
						const checked = insightExportAttrs.includes(value)
						const locked = value === 'Path'
						return (
						  <button
							key={value}
							type="button"
							disabled={locked}
							title={hint}
							onClick={() =>
							  setInsightExportAttrs((current) =>
								checked ? current.filter((item) => item !== value) : [...current, value],
							  )
							}
							className={`inline-flex h-8 items-center rounded-[var(--radius-control)] border px-3 text-[13px] ${
							  checked
								? 'border-brand bg-info-bg text-brand'
								: 'border-border-strong text-text-sub'
							} ${locked ? 'cursor-not-allowed opacity-70' : ''}`}
						  >
							{label}
						  </button>
						)
					  })}
					</div>
					<label className="flex flex-wrap items-center gap-2 text-[14px] text-text-sub">
					  <input
						type="checkbox"
						checked={insightExportHash === 'md5sum'}
						onChange={(e) => setInsightExportHash(e.target.checked ? 'md5sum' : '')}
					  />
					  计算 MD5
					  <span className="text-[13px] text-text-muted">
						MD5 需读取全量数据，10 TiB 约需数小时；单文件无法并行。
					  </span>
					</label>
				  </div>
				)}
			  </div>
			)}
            {sec.key === 'transfer' && (
              <div className="space-y-4">
                <div className="flex flex-wrap items-end gap-4">
                  <label className="block w-[210px] text-[14px] font-medium text-text-sub">
                    限速
                    <input value={bwLimit} onChange={(e) => setBwLimit(e.target.value)} placeholder="如 10M、500k，留空不限制" className="mt-1 w-full rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 text-[14px]" />
                  </label>
                  <label className="relative block w-[150px] text-[14px] font-medium text-text-sub">
                    并发传输数
                    <input type="number" min={1} max={64} value={transfers} onChange={(e) => setTransfers(e.target.value)} placeholder="默认 4" aria-invalid={transfersInvalid} className={`mt-1 w-full rounded-[var(--radius-control)] border px-2 py-1.5 text-[14px] ${transfersInvalid ? 'border-failed bg-danger-bg' : 'border-border-strong'}`} />
                    {transfersInvalid && <p className="absolute left-0 top-full mt-1 whitespace-nowrap text-[13px] font-normal text-failed">须为 1 到 64 之间的整数</p>}
                  </label>
                  <label className="relative block w-[230px] text-[14px] font-medium text-text-sub">
                    检查并发数
                    <input type="number" min={1} max={256} value={checkers} onChange={(e) => setCheckers(e.target.value)} placeholder="默认 8，自动为传输数 ×2" aria-invalid={checkersInvalid} className={`mt-1 w-full rounded-[var(--radius-control)] border px-2 py-1.5 text-[14px] ${checkersInvalid ? 'border-failed bg-danger-bg' : 'border-border-strong'}`} />
                    {checkersInvalid && <p className="absolute left-0 top-full mt-1 whitespace-nowrap text-[13px] font-normal text-failed">须为 1 到 256 之间的整数</p>}
                  </label>
                  <label className="block w-[210px] text-[14px] font-medium text-text-sub">
                    单文件多线程流数
                    <input type="number" min={1} max={32} value={multiThreadStreams} onChange={(e) => setMultiThreadStreams(e.target.value)} placeholder="默认 8，大文件分块并行数" className="mt-1 w-full rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 text-[14px]" />
                  </label>
                  {shardLimitField}
                  {taskType === 'sync' && filterScope === 'list' && listKind === 'file_list' && !listFirstCopy && !diffPrecheck && (
                    <label
                      title="按抽样估计的平均文件大小决定每片文件数，让每片大约承载配置的目标数据量。默认关闭；开启后不能再指定每片文件数。"
                      className="flex w-[230px] cursor-help items-center gap-2 self-end pb-2 text-[14px] font-medium text-text-sub"
                    >
                      <input type="checkbox" checked={capacitySharding} onChange={(e) => setCapacitySharding(e.target.checked)} />
                      按容量智能分片
                    </label>
                  )}
                </div>
                {taskType !== 'landing' && (
                  <div>
                    <label className="block text-[14px] font-medium text-text-sub">同名文件冲突策略</label>
                    <div className="mt-1 flex flex-wrap gap-2">
                      {Object.entries(CONFLICT_POLICY_LABEL).map(([k, label]) => (
                        <button key={k} type="button" onClick={() => setConflictPolicy(k)} className={`inline-flex h-8 items-center rounded-[var(--radius-control)] border px-3 text-[13px] ${conflictPolicy === k ? 'border-brand bg-info-bg text-brand' : 'border-border-strong text-text-sub'}`}>{label}</button>
                      ))}
                    </div>
                  </div>
                )}
                {taskType !== 'landing' && !uploadedFileList && (
                  <label className="flex items-center gap-2 text-[14px] text-text-sub">
                    <input type="checkbox" checked={links} onChange={(e) => setLinks(e.target.checked)} />
                    拷贝符号链接（--links，仅限同 region 文件系统）
                  </label>
                )}
                <label
                  title="试运行只模拟传输过程（规划、过滤、日志），不会实际写入或删除任何数据（rclone --dry-run）。该设置会持久化，定时任务每次运行都会试运行，直到手动关闭。"
                  className="flex cursor-help items-center gap-2 text-[14px] text-text-sub"
                >
                  <input type="checkbox" checked={dryRun} onChange={(e) => setDryRun(e.target.checked)} />
                  试运行（--dry-run，仅模拟不实际传输）
                </label>
              </div>
            )}
            {sec.key === 'notify' && (
              <div className="flex items-center gap-2">
                <span className="text-[14px] font-medium text-text-sub">飞书通知</span>
                <span
                  title="数据流动 [运行] 和 [结束] 状态切换时，会向创建任务的用户，发出飞书通知"
                  className="inline-flex h-4 w-4 cursor-help items-center justify-center rounded-full border border-text-hint text-[11px] text-text-muted"
                >
                  i
                </span>
                <button
                  type="button"
                  role="switch"
                  aria-checked={feishuNotify}
                  aria-label="飞书通知"
                  onClick={() => setFeishuNotify((v) => !v)}
                  className={`relative h-5 w-9 rounded-full transition-colors ${feishuNotify ? 'bg-brand' : 'bg-text-hint'}`}
                >
                  <span className={`absolute top-0.5 h-4 w-4 rounded-full bg-card transition-all ${feishuNotify ? 'left-4' : 'left-0.5'}`} />
                </button>
              </div>
            )}
			            {sec.key === 'schedule' && (
              <div className="space-y-4">
                {taskType === 'insight' && shardLimitField}
                <div className="flex flex-wrap gap-2">
                  {(['immediate', 'scheduled'] as const).map((mode) => (
                    <button
                      key={mode}
                      type="button"
                      onClick={() => setExecutionMode(mode)}
                      className={`inline-flex h-8 items-center rounded-[var(--radius-control)] border px-3 text-[13px] ${
                        executionMode === mode
                          ? 'border-brand bg-info-bg text-brand'
                          : 'border-border-strong text-text-sub'
                      }`}
                    >
                      {mode === 'immediate' && '立即执行'}
                      {mode === 'scheduled' && '定时执行'}
                    </button>
                  ))}
                </div>

                {executionMode === 'scheduled' && (
                  <div className="space-y-2">
                    {/* The custom input sits directly beside the select: an
                        equal-width two-column grid pushed it far to the right
                        and made it read as a separate field. */}
                    <div className="flex flex-wrap items-end gap-3">
                      <label className="block w-[220px] text-[14px] font-medium text-text-sub">
                        执行频率
                        <select
                          value={schedule}
                          onChange={(e) => setSchedule(e.target.value)}
                          className="mt-1 w-full rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-1.5 text-[14px]"
                        >
                          {SCHEDULE_OPTIONS.map((o) => <option key={o.value} value={o.value}>{o.label}</option>)}
                        </select>
                      </label>
                      {schedule === 'custom' && (
                        <label className="block w-[260px] text-[14px] font-medium text-text-sub">
                          自定义 Cron 表达式
                          <input
                            value={scheduleCustom}
                            onChange={(e) => setScheduleCustom(e.target.value)}
                            onBlur={() => setScheduleTouched(true)}
                            aria-invalid={Boolean(cronError)}
                            aria-describedby={cronError ? 'cron-error' : undefined}
                            placeholder="0 2 * * *"
                            className={`mt-1 w-full rounded-[var(--radius-control)] border px-2 py-1.5 text-[14px] ${cronError ? 'border-failed bg-danger-bg' : 'border-border-strong'}`}
                          />
                        </label>
                      )}
                    </div>
                    {cronError && (
                      <p id="cron-error" role="alert" className="text-[13px] text-danger-text">
                        {cronError}
                      </p>
                    )}
                    <p className="text-[13px] text-text-muted">
                      按 <span className="font-medium text-text-sub">Asia/Shanghai</span> 时区解释，5 字段：分 时 日 月 周。
                      支持 <span className="font-mono">*</span>、<span className="font-mono">N</span>、<span className="font-mono">*/N</span>、<span className="font-mono">N-M</span> 及逗号列表；
                      不支持 <span className="font-mono">@daily</span> 等宏、秒字段和 MON 之类的星期名。
                      任务仍在运行时本次触发会被跳过（不排队、不补跑）。
                    </p>
                  </div>
                )}
              </div>
            )}
            {sec.key === 'policy' && !uploadedFileList && (
              <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                <label className="block max-w-[360px] text-[14px] font-medium text-text-sub">
                  仅下沉超过 N 天未修改的文件<span className="text-failed">*</span>
                  <select value={minAgeDays} onChange={(e) => setMinAgeDays(e.target.value)} className="mt-1 w-full rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-1.5 text-[14px]">
                    <option value="0">0 天（全部文件）</option>
                    <option value="30">30 天未修改</option><option value="60">60 天未修改</option><option value="90">90 天未修改</option><option value="180">180 天未修改</option><option value="365">365 天未修改</option><option value="custom">自定义天数</option>
                  </select>
                  <p className="mt-1 text-[13px] text-text-muted">选择 0 天表示下沉所有文件，无论最后修改时间</p>
                </label>
                {minAgeDays === 'custom' && (
                  <label className="block max-w-[360px] text-[14px] font-medium text-text-sub">
                    自定义天数
                    <input type="number" min={0} max={9999} value={minAgeCustom} onChange={(e) => setMinAgeCustom(e.target.value)} placeholder="天数" className="mt-1 w-full rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 text-[14px]" />
                  </label>
                )}
              </div>
            )}
            {sec.key === 'filter' && (
              <div className="space-y-4">
                <div className="flex flex-wrap gap-2">
                  {(['all', 'list'] as const).map((scope) => (
                    <button key={scope} type="button" onClick={() => setFilterScope(scope)} className={`inline-flex h-8 items-center rounded-[var(--radius-control)] border px-3 text-[13px] ${filterScope === scope ? 'border-brand bg-info-bg text-brand' : 'border-border-strong text-text-sub'}`}>
                      {scope === 'all' ? '全部文件' : '指定清单'}
                    </button>
                  ))}
                </div>

                {filterScope === 'list' && (
                  <div className="space-y-4 border-t border-border pt-3">
                    <div>
                      <div className="mb-1 text-[14px] font-medium text-text-sub">清单内容</div>
                      <div className="flex flex-wrap gap-2">
                        {([
                          ['file_list', '文件路径', FileTextIcon],
                          ['dir_list', '目录路径', FolderIcon],
                        ] as const).map(([kind, label, KindIcon]) => (
                          <button key={kind} type="button" onClick={() => setListKind(kind)} className={`inline-flex items-center gap-1.5 inline-flex h-8 items-center rounded-[var(--radius-control)] border px-3 text-[13px] ${listKind === kind ? 'border-brand bg-info-bg text-brand' : 'border-border-strong text-text-sub'}`}>
                            <KindIcon />
                            {label}
                          </button>
                        ))}
                      </div>
                    </div>
                    {uploadedFileList && (
                      <p className="text-[13px] text-warn">
                        file_list 清单按文件处理，目录条目（路径以 / 结尾，或实际是目录）不会被复制；需要目录请选择“目录路径”。
                      </p>
                    )}
                    {filterScope === 'list' && listKind === 'dir_list' && (
                      <p className="text-[13px] text-text-muted">
                        每行填一个目录路径，目录下的文件会递归复制；填成文件路径则不会复制任何内容。
                      </p>
                    )}
                    {!listKind ? (
                      <p className="text-[13px] text-text-muted">请先选择清单内容，再选择清单提供方式</p>
                    ) : (
                      <>
                        <div>
                          <div className="mb-1 text-[14px] font-medium text-text-sub">清单提供方式</div>
                          <div className="grid max-w-[820px] grid-cols-1 gap-2 sm:grid-cols-3">
                            {([
                              ['paste', '直接粘贴清单', INLINE_FILTER_PATH_LIMIT_HINT, PasteIcon],
                              ['upload', '上传文件', '文件不超过 10 GB', UploadIcon],
                              ['remote', '从远端读取', '适合大清单；需工作节点可访问', CloudDownloadIcon],
                            ] as const).map(([mode, label, hint, ModeIcon]) => (
                              <button key={mode} type="button" onClick={() => setInputMode(mode)} title={hint} className={`inline-flex min-h-[58px] items-start gap-2 rounded-[var(--radius-card)] border px-3 py-2 text-left ${inputMode === mode ? 'border-brand bg-info-bg text-brand' : 'border-border-strong bg-card text-text-sub hover:border-text-hint'}`}>
                                <ModeIcon className="mt-0.5 shrink-0" />
                                <span className="min-w-0">
                                  <span className="block text-[14px] font-medium">{label}</span>
                                  <span className="mt-0.5 block text-[12px] font-normal leading-4 text-text-muted">{hint}</span>
                                </span>
                              </button>
                            ))}
                          </div>
                        </div>

                        {inputMode === 'paste' ? (
                      <div>
                        <div className="mb-1 text-[14px] font-medium text-text-sub">路径列表</div>
                        <textarea value={filterPaths} onChange={(e) => setFilterPaths(e.target.value)} rows={8} placeholder={listKind === 'dir_list' ? '每行一个目录路径，例如：\ndata/users/\nlogs/2024/' : '每行一个文件或目录路径，例如：\nreport.csv\ndata/users/profile.json'} className="w-full max-w-[640px] rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 font-mono text-[14px]" />
                        <p className="text-[13px] text-text-muted">
                          已添加 {normalizedFilterPaths.paths.length.toLocaleString('zh-CN')} 条去重路径
                        </p>
                      </div>
                        ) : inputMode === 'upload' ? (
                      <div className="rounded-[var(--radius-card)] border border-border-strong bg-card p-4">
                        <div className="text-[14px] font-medium text-text-sub">清单文件</div>
                        {manifestFile ? (
                          <div className="mt-2 flex items-center justify-between rounded-[var(--radius-control)] border border-text-hint bg-surface-sub px-3 py-2 text-[14px]">
                            <span className="flex min-w-0 items-center gap-2">
                              <FileTextIcon className="shrink-0 text-text-muted" />
                              <span className="truncate font-mono">{manifestFile.name}</span>
                              <span className="shrink-0 text-text-muted">{fmtBytes(manifestFile.size)}</span>
                            </span>
                            <button type="button" onClick={() => setManifestFile(null)} className="ml-3 shrink-0 rounded-[var(--radius-control)] border border-border-strong px-2 py-0.5 text-[13px] text-failed hover:border-danger-border hover:bg-danger-bg">删除</button>
                          </div>
                        ) : (
                          <label
                            onDragOver={(e) => { e.preventDefault(); setManifestDragActive(true) }}
                            onDragLeave={() => setManifestDragActive(false)}
                            onDrop={(e) => {
                              e.preventDefault()
                              setManifestDragActive(false)
                              acceptManifestFile(e.dataTransfer.files?.[0])
                            }}
                            className={`mt-2 flex cursor-pointer items-center justify-center rounded-[var(--radius-card)] border-[1.5px] border-dashed bg-card px-4 py-6 text-[14px] text-text-sub transition-colors ${manifestDragActive ? 'border-brand bg-info-bg text-brand' : 'border-text-hint hover:border-brand-border'}`}
                          >
                            <input type="file" accept=".txt,.lst,.csv" className="hidden" onChange={(e) => acceptManifestFile(e.target.files?.[0] || undefined)} />
                            拖拽清单文件到此处，或 <span className="mx-1 text-brand">点击选择</span>
                          </label>
                        )}
                        <p className="mt-2 text-[13px] text-text-muted">{listKind === 'dir_list' ? '每行一个目录路径' : '每行一个文件路径'}；清单将流式解析并分片下发，不整文件载入内存</p>
                      </div>
                        ) : (
                      <div className="space-y-3">
                        <RemotePathPicker
                          label="清单文件"
                          value={manifestRemoteFs}
                          onChange={setManifestRemoteFs}
                          remotes={remotes}
                          regions={regions}
                          required
                          browserKind="file"
                          hint="选择远端、挂载点和清单文件路径（不含远端名/挂载点前缀）；控制面会挑选可达该远端的工作节点流式读取。"
                        />
                        <p className="text-[13px] text-text-muted">远端清单按“{listKind === 'dir_list' ? '目录路径' : '文件路径'}”逐行解析并分片下发</p>
                      </div>
                        )}
                      </>
                    )}
                  </div>
                )}
              </div>
            )}
            {sec.key === 'advanced' && (
              <details
                open={advancedOptionsOpen}
                onToggle={(event) => setAdvancedOptionsOpen(event.currentTarget.open)}
                className="max-w-[820px] rounded-[var(--radius-card)] border border-border-strong bg-surface-sub"
              >
                <summary className="flex cursor-pointer items-center justify-between px-3 py-2.5 text-[14px] text-text-sub">
                  <span>{listFirstCopy || diffPrecheck ? '已启用清单策略' : '展开配置'}</span>
                  <span className="text-[13px] text-text-muted">{listFirstCopy || diffPrecheck ? `${Number(listFirstCopy) + Number(diffPrecheck)} 项已启用` : '可选'}</span>
                </summary>
                <div className="space-y-2 border-t border-border p-3">
                  <label
                    title="源端工作节点列举文件时持续生成清单分片，首个分片完成后立即开始拷贝。支持全部文件、指定文件和指定目录。"
                    className="flex cursor-help items-center gap-2 rounded-[var(--radius-control)] px-1 py-1.5 text-[14px] text-text-sub hover:bg-card"
                  >
                    <input
                      type="checkbox"
                      checked={listFirstCopy}
                      onChange={(event) => {
                        setListFirstCopy(event.target.checked)
                        if (event.target.checked) setAdvancedOptionsOpen(true)
                      }}
                    />
                    <span className="font-medium text-text-body">源端列举并流式同步</span>
                  </label>
                  <label
                    title="支持全部文件、指定文件和指定目录；适用于单向、跳过同名文件。两端在对应区域列举，跨区域通过 RC 搬运清单，比较完成后再切分拷贝。源端不存在的文件记录在 source-missing.txt。"
                    className="flex cursor-help items-center gap-2 rounded-[var(--radius-control)] px-1 py-1.5 text-[14px] text-text-sub hover:bg-card"
                  >
                    <input
                      type="checkbox"
                      checked={diffPrecheck}
                      onChange={(event) => {
                        setDiffPrecheck(event.target.checked)
                        if (event.target.checked) setAdvancedOptionsOpen(true)
                      }}
                    />
                    <span className="font-medium text-text-body">差异清单预筛选</span>
                  </label>
                </div>
              </details>
            )}
            {sec.key === 'worker' && (
              <div>
                <details className="relative max-w-[560px]">
                  <summary className="cursor-pointer rounded-[var(--radius-control)] border border-border-strong px-3 py-2 text-[14px] text-text-sub">
                    {pinned.length ? `已选 ${pinned.length} 个工作节点` : '不指定（自动分配）'}
                  </summary>
                  <div className="mt-1 max-h-56 overflow-y-auto rounded-[var(--radius-control)] border border-border-strong p-2">
                    {eligibleWorkers.length === 0 ? (
                      <div className="p-3 text-center text-[14px] text-text-muted">暂无可调度工作节点</div>
                    ) : eligibleWorkers.map((w) => (
                      <label key={w.id} className="flex items-center gap-2 rounded-[var(--radius-control)] px-2 py-1.5 text-[14px] hover:bg-surface-sub">
                        <input type="checkbox" checked={pinned.includes(w.id)} onChange={(e) => setPinned((prev) => e.target.checked ? [...prev, w.id] : prev.filter((x) => x !== w.id))} />
                        <span className="font-mono">{w.id}</span>
                        <span className="rounded-[var(--radius-control)] bg-surface-sub px-1.5 py-0.5 text-[12px] text-text-sub">区域 {regionName(w.region)}</span>
                        <span className="rounded-[var(--radius-control)] bg-surface-sub px-1.5 py-0.5 font-mono text-[12px] text-text-sub">IP {w.ip_address || '未上报'}</span>
                      </label>
                    ))}
                  </div>
                </details>
                <p className="mt-2 text-[13px] text-text-muted">不指定则由调度器自动分配可用工作节点</p>
              </div>
            )}
          </SectionCard>
        )
      })}

      <div className="sticky bottom-0 z-10 flex justify-end gap-2 rounded-card border border-border bg-card p-3 shadow-card">
        <Link to={cfg.back} className="inline-flex h-8 items-center rounded-[var(--radius-control)] border border-border-strong px-3 text-[13px]">取消</Link>
        <button type="button" onClick={requestCreate} disabled={submitting} className="inline-flex h-8 items-center rounded-[var(--radius-control)] bg-brand px-3 text-[13px] text-card disabled:opacity-50">
		  {submitting
			? '创建中…'
			: taskType === 'insight' && insightMode !== 'capacity'
			  ? `新建${INSIGHT_MODE_LABELS[insightMode]}`
			  : cfg.title}
        </button>
      </div>
    </div>
  )
}
