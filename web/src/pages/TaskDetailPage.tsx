import { Throughput } from '@/components/shared/Throughput'
import { TaskHistory } from '@/components/monitoring/TaskHistory'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { Fragment, useEffect, useMemo, useRef, useState } from 'react'
import { Link, useNavigate, useParams, useSearchParams } from 'react-router-dom'
import { taskDetailQuery, listInsightHistory, listShardLogs, listShards, listTaskErrors, listTaskFilterPaths, listTaskRuns, retryFailedShards, retryShard, scanTask, shareTask, setTaskPublic, stopTask, deleteTask, updateTask, uploadPathsFile } from '@/api/tasks'
import { cancelInsightManifest, deleteInsightManifest, getInsightSelection } from '@/api/manifests'
import { listRegions } from '@/api/regions'
import { manifestSummary } from '@/lib/insightSummary'
import { insightStageLabel } from '@/lib/insight'
import { Card } from '@/components/ui/Card'
import { Field, FieldGrid } from '@/components/ui/Field'
import { StatTile } from '@/components/ui/StatTile'
import { PathText } from '@/components/ui/PathText'
import { GENERIC_WORKER_MESSAGE, composeErrorText, isGenericErrorMessage } from '@/lib/errorText'
import type { Shard, ShardLogItem, ShardStatus, Task, TaskErrorHistoryItem, TaskRun } from '@/api/types'
import { useAuthStore } from '@/stores/auth'
import { useProgressStore } from '@/stores/progress'
import { toast } from '@/components/shared/Toast'
import { StatusBadge } from '@/components/shared/StatusBadge'
import { FilterPopover, type FilterOption } from '@/components/shared/FilterPopover'
import { InsightTrendChart } from '@/components/insight/InsightTrendChart'
import { Pager } from '@/components/shared/Pager'
import { ArrowLeftIcon, FileTextIcon } from '@/components/shared/icons'
import { RefreshButton } from '@/components/shared/RefreshButton'
import { confirmDialog } from '@/components/shared/ConfirmDialog'
import { RCDResolutionForm } from '@/components/task/RCDResolutionForm'
import { DestPathList } from '@/components/task/DestPathList'
import { copyToClipboard } from '@/lib/clipboard'
import { fmtBytes, fmtCount, fmtDuration, fmtFileSpeed, fmtSpeed, fmtTime } from '@/lib/format'
import { insightAttrsFileURL, insightIssuesFileURL } from '@/api/manifests'
import { cn } from '@/lib/utils'
import { validateCron } from '@/lib/cron'
import {
  CONFLICT_POLICY_LABEL,
  FILTER_TYPE_LABEL,
  TASK_STATUS_LABEL,
  TASK_TYPE_LABEL,
  isGeneratedManifestSource,
  manifestSourceLabel,
  taskIsActive,
  taskIsScanning,
  taskIsTerminal,
} from '@/lib/task'

const SHARD_STATUS_LABEL: Record<ShardStatus, string> = {
  pending: '等待',
  assigned: '运行中',
  dispatched: '运行中',
  running: '运行中',
  unknown: '状态待确认',
  succeeded: '成功',
  failed: '失败',
  canceled: '已取消',
  interrupted: '失败',
}

const SHARD_STATUS_DOT: Record<ShardStatus, string> = {
  pending: 'var(--color-queued)',
  assigned: 'var(--color-brand)',
  dispatched: 'var(--color-brand)',
  running: 'var(--color-brand)',
  unknown: 'var(--color-queued)',
  succeeded: 'var(--color-success)',
  failed: 'var(--color-failed)',
  canceled: 'var(--color-failed)',
  interrupted: 'var(--color-failed)',
}

const SHARD_STATUS_OPTIONS: FilterOption[] = [
  { value: 'pending', label: '等待', dot: SHARD_STATUS_DOT.pending },
  { value: 'assigned,dispatched,running', label: '运行中', dot: SHARD_STATUS_DOT.running },
  { value: 'unknown', label: '状态待确认', dot: SHARD_STATUS_DOT.unknown },
  { value: 'succeeded', label: '成功', dot: SHARD_STATUS_DOT.succeeded },
  { value: 'failed,interrupted', label: '失败', dot: SHARD_STATUS_DOT.failed },
  { value: 'canceled', label: '已取消', dot: SHARD_STATUS_DOT.canceled },
]


function shardTone(status: ShardStatus) {
  switch (status) {
    case 'succeeded':
      return 'green' as const
    case 'failed':
    case 'canceled':
    case 'interrupted':
      return 'red' as const
    case 'running':
    case 'dispatched':
    case 'assigned':
      return 'blue' as const
    case 'pending':
    case 'unknown':
      return 'amber' as const
    default:
      return 'gray' as const
  }
}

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

function shardErrorText(s: Shard) {
  const detail = s.error_detail || {}
  const message = isGenericErrorMessage(detail.user_message) && detail.technical_message
    ? String(detail.technical_message)
    : (detail.user_message as string) || s.last_error || ''
  if (!message) return ''
  if (s.status === 'pending' && message.startsWith('等待调度：')) {
    return `等待中（${message.slice('等待调度：'.length)}）`
  }
  const extra: string[] = []
  if (detail.stage) extra.push(`阶段：${detail.stage}`)
  if (detail.code) extra.push(`错误码：${String(detail.code)}`)
  if (typeof detail.retryable === 'boolean') extra.push(`可重试：${detail.retryable ? '是' : '否'}`)
  if (detail.technical_message && detail.technical_message !== message) extra.push(`技术信息：${detail.technical_message}`)
  return extra.length ? `${message}（${extra.join('；')}）` : message
}

// 分片累计传输量：当前尝试 + 先前失败尝试。重试时服务端把 done 清零挪进
// *_prev，只读当前尝试会让重试过的分片显示 “—/—”（即使已传大量数据），
// 因此展示与速度估算统一用累计口径，与任务级聚合保持一致。
function shardBytesTotal(s: Shard): number {
  return (s.bytes_done_prev ?? 0) + (s.bytes_done ?? 0)
}
function shardFilesTotal(s: Shard): number {
  return (s.files_done_prev ?? 0) + (s.files_done ?? 0)
}

// 分片速度：优先用 rclone 上报的 avg_speed（当前尝试）；终态分片未记录时，
// 按 累计传输字节 / (完成时间 - 创建时间) 估算一个平均值——分母本就是跨
// 尝试的分片生命周期，分子用累计口径才不会低估，避免列表全是 “—“。
function shardSpeed(s: Shard): number {
  if (s.avg_speed && s.avg_speed > 0) return s.avg_speed
  const bytes = shardBytesTotal(s)
  if (bytes <= 0) return 0
  const start = s.created_at ? new Date(s.created_at).getTime() : 0
  const end = s.finished_at
    ? new Date(s.finished_at).getTime()
    : s.status === 'succeeded'
      ? new Date(s.updated_at).getTime()
      : 0
  if (!start || !end || end <= start) return 0
  const secs = (end - start) / 1000
  return secs >= 1 ? bytes / secs : 0
}

// 洞察任务分片速度（文件/秒）：按 累计处理文件数 / (完成时间 - 创建时间) 计算
function shardFileSpeed(s: Shard): number {
  const files = shardFilesTotal(s)
  if (files <= 0) return 0
  const start = s.created_at ? new Date(s.created_at).getTime() : 0
  const end = s.finished_at
    ? new Date(s.finished_at).getTime()
    : s.status === 'succeeded'
      ? new Date(s.updated_at).getTime()
      : 0
  if (!start || !end || end <= start) return 0
  const secs = (end - start) / 1000
  return secs >= 1 ? files / secs : 0
}

// RUN_STATUS_META maps a run outcome to the badge shown in the history list.
// Executions per page in the expanded history.
const RUNS_PAGE_SIZE = 10

const RUN_STATUS_META: Record<string, { label: string; className: string }> = {
  success: { label: '已完成', className: 'bg-success-bg text-success-text' },
  failed: { label: '失败', className: 'bg-danger-bg text-danger-text' },
  canceled: { label: '已取消', className: 'bg-surface-sub text-text-muted' },
  running: { label: '执行中', className: 'bg-info-bg text-brand-hover' },
}

// runLabel names a run by recency rather than by "next/last", which became
// meaningless once a task has more than two runs. run_number is 1-based and
// counted from the newest execution, and it continues across pages, so a run
// keeps its label however the history is paged.
function runLabel(runNumber: number, total: number): string {
  if (runNumber <= 1) return total > 1 ? '最新一次' : '最近一次'
  return `第 ${total - runNumber + 1} 次执行`
}


// RunRow renders one execution: time first, then outcome, then which run it
// was. Used both by the collapsed view (a single row) and the paged list.
function RunRow({ run, label }: { run: TaskRun; label: string }) {
  const meta = RUN_STATUS_META[run.status] || RUN_STATUS_META.running
  return (
    <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1 text-[13px]">
      {/* started_at is absent for a run adopted while already in flight, so say
          so instead of rendering a bare dash with no explanation. */}
      <span className="w-[92px] shrink-0 font-medium tabular-nums text-text-body">
        {run.started_at ? fmtTime(run.started_at) : <span className="text-text-muted">开始时间未知</span>}
      </span>
      <span className={`shrink-0 rounded-[var(--radius-control)] px-1.5 py-0.5 text-[12px] font-semibold ${meta.className}`}>{meta.label}</span>
      <span className="shrink-0 text-[12px] text-text-muted">{label}</span>
      {run.duration_ms != null && (
        <span className="shrink-0 text-[12px] text-text-muted">耗时 {fmtDuration(run.duration_ms)}</span>
      )}
    </div>
  )
}

function InfoRow({ label, value, full, hint }: { label: string; value: React.ReactNode; full?: boolean; hint?: string }) {
  return (
    <div className={cn('min-w-0', full && 'sm:col-span-2 lg:col-span-4')} title={hint}>
      <div className="text-[12px] font-medium tracking-wide text-text-muted">{label}</div>
      <div className="mt-0.5 break-all text-[14px] font-semibold text-text">{value}</div>
    </div>
  )
}

function StatBox({ value, label, color, tone }: { value: React.ReactNode; label: string; color?: string; tone?: 'warn' | 'success' | 'danger' }) {
  return (
    <div className="flex min-w-0 flex-col justify-center rounded-[var(--radius-card)] bg-surface-sub px-2 py-2.5 text-center [overflow-wrap:anywhere]">
      <div className={cn('text-[18px] font-bold tabular-nums text-text',
        tone === 'warn' && 'text-warn', tone === 'success' && 'text-success', tone === 'danger' && 'text-failed')}
        style={color ? { color } : undefined}>
        {value}
      </div>
      <div className="mt-1 text-[11px] font-medium uppercase tracking-wide text-text-muted">{label}</div>
    </div>
  )
}

function ShardProg({ s }: { s: Shard }) {
  if (s.status === 'succeeded') {
    return (
      <div className="flex items-center gap-2">
        <div className="h-1.5 min-w-[60px] flex-1 overflow-hidden rounded-full bg-border-strong">
          <div className="h-full rounded-full bg-success" style={{ width: '100%' }} />
        </div>
        <span className="min-w-[32px] text-right text-[13px] font-medium tabular-nums text-success">100%</span>
      </div>
    )
  }
  if (['failed', 'interrupted', 'canceled'].includes(s.status)) {
    const pct = s.files_done && s.bytes_done
      ? Math.min(100, Math.round(s.files_done / Math.max(s.files_done, s.bytes_done) * 100))
      : 0
    return (
      <div className="flex items-center gap-2">
        <div className="h-1.5 min-w-[60px] flex-1 overflow-hidden rounded-full bg-danger-bg">
          <div className="h-full rounded-full bg-failed" style={{ width: `${pct}%` }} />
        </div>
        <span className="min-w-[32px] text-right text-[13px] font-medium tabular-nums text-failed">{pct}%</span>
      </div>
    )
  }
  if (['running', 'dispatched', 'assigned', 'unknown'].includes(s.status)) {
    return (
      <div className="flex items-center gap-2">
        <div className="h-1.5 min-w-[60px] flex-1 overflow-hidden rounded-full bg-info-bg">
          <div className="h-full w-1/2 animate-pulse rounded-full bg-brand" />
        </div>
        <span className="min-w-[32px] whitespace-nowrap text-right text-[13px] font-medium text-brand">
          {shardFilesTotal(s) > 0 ? `${shardFilesTotal(s).toLocaleString('zh-CN')} 文件` : '进行中'}
        </span>
      </div>
    )
  }
  return <span className="text-[14px] text-text-muted">—</span>
}

const EVENT_LABELS: Record<string, string> = {
  job_failed: '执行失败',
  job_interrupted: '执行中断',
  job_unknown: '状态未知',
  cancel_failed: '取消失败',
  command_result: '命令失败',
}

function shardErrorMessage(item: TaskErrorHistoryItem): string {
  const detail = item.error || {}
  // The raw cause renders on its own line below, so only swap out a summary
  // that says nothing.
  if (isGenericErrorMessage(detail.user_message) && detail.technical_message) return String(detail.technical_message)
  return String(detail.user_message || detail.technical_message || GENERIC_WORKER_MESSAGE)
}

const SHARD_ERROR_PAGE_SIZE = 3

function ShardErrorList({ taskId, shardId, fallback, shareToken }: { taskId: string; shardId: string; fallback?: React.ReactNode; shareToken?: string }) {
  const [page, setPage] = useState(1)
  const { data, isLoading } = useQuery({
    queryKey: ['shard-errors', taskId, shardId, page, shareToken],
    queryFn: () => listTaskErrors(taskId, page, SHARD_ERROR_PAGE_SIZE, shardId, shareToken),
    enabled: !!taskId && !!shardId,
  })
  const items = data?.items ?? []
  const total = data?.total ?? 0
  const totalPages = Math.max(1, Math.ceil(total / SHARD_ERROR_PAGE_SIZE))

  if (isLoading) {
    return <div className="mt-2.5 text-[13px] text-text-muted">加载错误历史…</div>
  }
  if (!items.length) return fallback ?? null

  return (
    <div className="mt-2.5">
      <div className="space-y-2">
        {items.map((item) => {
          const detail = item.error || {}
          const type = EVENT_LABELS[item.event_type || ''] || item.event_type || '失败'
          const msg = shardErrorMessage(item)
          const technical = detail.technical_message && detail.technical_message !== msg
            ? String(detail.technical_message)
            : ''
          const related = [
            item.shard_id && `Shard: ${item.shard_id}`,
            item.attempt_id && `Attempt: ${item.attempt_id}`,
            item.command_id && `Command: ${item.command_id}`,
            item.worker_id && `工作节点: ${item.worker_id}`,
          ].filter(Boolean).join(' · ')
          return (
            <div key={item.event_id || `${item.occurred_at}-${item.shard_id}-${item.attempt_id}`} className="border-l-[3px] border-l-brand bg-danger-bg px-3 py-2">
              <div className="flex flex-wrap items-center gap-x-2.5 gap-y-1">
                <span className="text-[12px] font-semibold text-danger-text">{type}</span>
                {item.occurred_at && <span className="text-[12px] text-danger-text">{fmtTime(item.occurred_at)}</span>}
                {typeof detail.retryable === 'boolean' && (
                  <span className="rounded-[var(--radius-control)] bg-warn-bg px-1.5 py-0.5 text-[11px] font-medium text-warn">
                    {detail.retryable ? '可重试' : '不可重试'}
                  </span>
                )}
              </div>
              <div className="mt-1 break-all whitespace-pre-wrap text-[13px] leading-5 text-danger-text">{msg}</div>
              {technical && <div className="mt-1 break-all font-mono text-[12px] leading-5 text-text-muted">{technical}</div>}
              {related && <div className="mt-1 flex flex-wrap gap-x-3 text-[12px] text-text-muted">{related.split(' · ').map((part, i) => <span key={i} className="font-mono">{part}</span>)}</div>}
            </div>
          )
        })}
      </div>
      {total > SHARD_ERROR_PAGE_SIZE && (
        <div className="mt-2 flex items-center justify-between rounded-[var(--radius-control)] border border-danger-border bg-danger-bg px-2.5 py-1.5 text-[12px]">
          <span className="text-danger-text">显示 {(page - 1) * SHARD_ERROR_PAGE_SIZE + 1}-{Math.min(page * SHARD_ERROR_PAGE_SIZE, total)} / 共 {total} 条错误</span>
          <div className="flex items-center gap-1">
            <button type="button" disabled={page <= 1} onClick={() => setPage(page - 1)} className="flex h-[22px] w-[22px] items-center justify-center rounded-[var(--radius-control)] border border-danger-border bg-card text-[12px] text-danger-text hover:border-danger-border disabled:opacity-40">‹</button>
            {Array.from({ length: totalPages }, (_, i) => i + 1).map((p) => (
              <button
                key={p}
                type="button"
                onClick={() => setPage(p)}
                className={cn(
                  'flex h-[22px] w-[22px] items-center justify-center rounded-[var(--radius-control)] border text-[12px] transition-colors',
                  p === page ? 'border-failed bg-failed text-card' : 'border-danger-border bg-card text-danger-text hover:border-danger-border',
                )}
              >
                {p}
              </button>
            ))}
            <button type="button" disabled={page >= totalPages} onClick={() => setPage(page + 1)} className="flex h-[22px] w-[22px] items-center justify-center rounded-[var(--radius-control)] border border-danger-border bg-card text-[12px] text-danger-text hover:border-danger-border disabled:opacity-40">›</button>
          </div>
        </div>
      )}
    </div>
  )
}

function ShardDetailRow({ s, error, span, taskId, isInsight, shareToken, resolution }: { resolution?: React.ReactNode; s: Shard; error: string; span: number; taskId: string; isInsight?: boolean; shareToken?: string }) {
  const failed = ['failed', 'interrupted'].includes(s.status)
  const entries: [string, string][] = [
    ['分片 ID', s.id],
    ['状态', SHARD_STATUS_LABEL[s.status] || s.status],
    ['工作节点', s.worker_id || '—'],
    ['Attempt', s.attempt_id || '—'],
    ['独立 rcd 配额', s.rcd_assignment_held ? '原分配仍占用工作节点配额' : '未占用'],
    ['自动重试次数', String(s.retries ?? 0)],
    ['创建时间', fmtTime(s.created_at)],
    ['完成时间', fmtTime(s.finished_at || s.updated_at)],
    ...(isInsight
      ? [
          ['容量', shardBytesTotal(s) > 0 ? fmtBytes(shardBytesTotal(s)) : '—'],
          ['文件数', shardFilesTotal(s) > 0 ? Number(shardFilesTotal(s)).toLocaleString('zh-CN') : '—'],
        ] as [string, string][]
      : [
          ['已传输', fmtBytes(shardBytesTotal(s))],
          ['文件数', shardFilesTotal(s) > 0 ? Number(shardFilesTotal(s)).toLocaleString('zh-CN') : '—'],
          ['速度', shardSpeed(s) ? fmtSpeed(shardSpeed(s)) : '—'],
        ] as [string, string][]),
    ...(s.manifest_path ? [['清单', s.manifest_path] as [string, string]] : []),
  ]
  const listedPaths = [...(s.dirs || []), ...(s.paths || [])]
  return (
    <tr className={cn('border-b', failed ? 'border-danger-bg bg-danger-bg' : 'border-border bg-surface-sub')}>
      <td colSpan={span} className={cn('px-4 py-3', failed && 'border-l-[3px] border-l-failed')}>
        {!failed && (
          <>
            <div className="text-[14px] font-semibold text-text">分片详情</div>
            <dl className="mt-2 grid grid-cols-2 gap-x-6 gap-y-1.5 sm:grid-cols-3 lg:grid-cols-4">
              {entries.map(([k, v]) => (
                <div key={k} className="flex gap-2 text-[14px]">
                  <dt className="shrink-0 text-text-muted">{k}</dt>
                  <dd className="min-w-0 flex-1 break-all text-right font-medium text-text-body sm:text-left">{v}</dd>
                </div>
              ))}
            </dl>
          </>
        )}
        {resolution}
        {failed && (
          <ShardErrorList
            taskId={taskId}
            shardId={s.id}
            shareToken={shareToken}
            fallback={error ? (
          <div className="mt-2.5 rounded-[var(--radius-card)] border border-danger-bg bg-card px-3 py-2">
            <div className="whitespace-pre-wrap break-all text-[14px] leading-5 text-danger-text">{error}</div>
            {s.last_error && s.last_error !== error && (
              <div className="mt-1 text-[13px] text-text-muted">原始错误：{s.last_error}</div>
            )}
          </div>
            ) : null}
          />
        )}
        {listedPaths.length > 0 && (
          <details className="mt-2">
            <summary className="cursor-pointer text-[13px] text-brand">查看清单路径（{(s.dirs || []).length} 目录 / {(s.paths || []).length} 文件）</summary>
            <div className="mt-1 max-h-40 overflow-y-auto rounded-[var(--radius-control)] bg-card p-2 font-mono text-[13px] leading-5 text-text-body">
              {listedPaths.map((p, i) => <div key={`${p}-${i}`}>{p}</div>)}
            </div>
          </details>
        )}
      </td>
    </tr>
  )
}

const LOG_TERMINAL = new Set(['succeeded', 'failed', 'canceled', 'interrupted'])
const LOG_STATE_LABEL: Record<string, string> = {
  not_started: '该分片尚未开始执行，因此没有 Attempt 日志。',
  worker_offline: '工作节点当前未连接，恢复连接后可重试。',
  agent_unsupported: '该工作节点的 Agent 暂不支持分片日志。',
  timeout: '日志查询超时，将自动重试。',
  rate_limited: '日志查询过于频繁，将自动重试。',
  expired: '该 Attempt 的日志已过期或已被清理。',
  retryable_error: '日志查询暂时失败，将自动重试。',
  agent_error: 'Agent 无法读取该 Attempt 的日志。',
}

function ShardLogRow({ shardId, initialAttemptId, span, shareToken }: { shardId: string; initialAttemptId?: string; span: number; shareToken?: string }) {
  const [attemptId, setAttemptId] = useState(initialAttemptId || '')
  const [items, setItems] = useState<ShardLogItem[]>([])
  const [autoFollow, setAutoFollow] = useState(true)
  const [hasHiddenOlderLogs, setHasHiddenOlderLogs] = useState(false)
  const cursorRef = useRef('')
  const consumedResponseRef = useRef('')
  const pendingItems = useRef<ShardLogItem[]>([])
  const panelRef = useRef<HTMLDivElement>(null)
  const lastScrollTop = useRef(0)
  const { data, error, isFetching, refetch } = useQuery({
    queryKey: ['shard-logs', shardId, attemptId, shareToken],
    queryFn: () => listShardLogs(shardId, attemptId || undefined, cursorRef.current || undefined, shareToken),
    refetchInterval: (query) => {
      const current = query.state.data
      if (current?.state === 'not_started' || current?.state === 'expired' || current?.state === 'agent_unsupported') return false
      if (query.state.error || current?.state) return 2000
      if (current?.has_more) return 2000
      const selected = current?.attempts.find((attempt) => attempt.attempt_id === (attemptId || current?.attempt_id))
      return current && selected && LOG_TERMINAL.has(selected.status) ? false : 2000
    },
  })
  useEffect(() => {
    if (!data) return
    const responseKey = `${data.attempt_id}\u0000${data.next_cursor || ''}`
    if (consumedResponseRef.current === responseKey) return
    consumedResponseRef.current = responseKey
    if (data.next_cursor !== undefined) cursorRef.current = data.next_cursor
    if (!data.items.length) return
    if (!autoFollow) {
      pendingItems.current.push(...data.items)
      return
    }
    if (items.length + pendingItems.current.length + data.items.length > 1000) setHasHiddenOlderLogs(true)
    setItems((previous) => [...previous, ...pendingItems.current.splice(0), ...data.items].slice(-1000))
  }, [data, items.length])
  useEffect(() => {
    if (!autoFollow || pendingItems.current.length === 0) return
    if (items.length + pendingItems.current.length > 1000) setHasHiddenOlderLogs(true)
    setItems((previous) => [...previous, ...pendingItems.current.splice(0)].slice(-1000))
  }, [autoFollow, items.length])
  useEffect(() => {
    const panel = panelRef.current
    if (autoFollow && panel) {
      panel.scrollTop = panel.scrollHeight
      lastScrollTop.current = panel.scrollTop
    }
  }, [items, autoFollow])
  function handleLogScroll(panel: HTMLDivElement) {
    if (panel.scrollTop === lastScrollTop.current) return
    lastScrollTop.current = panel.scrollTop
    setAutoFollow(panel.scrollHeight - panel.scrollTop - panel.clientHeight <= 12)
  }
  const changeAttempt = (next: string) => {
    cursorRef.current = ''
    consumedResponseRef.current = ''
    pendingItems.current = []
    setItems([])
    setHasHiddenOlderLogs(false)
    setAttemptId(next)
  }
  return (
    <tr className="border-b border-border-strong bg-surface-sub">
      <td colSpan={span}>
        <div className="dm-shard-log-panel px-4 py-3">
          <div className="flex flex-wrap items-center gap-2">
            <div className="text-[14px] font-semibold text-text">执行日志</div>
            <select value={attemptId || data?.attempt_id || ''} onChange={(e) => changeAttempt(e.target.value)} className="h-7 max-w-[280px] rounded-[var(--radius-control)] border border-border-strong bg-card px-2 text-[12px] text-text-body">
              {(data?.attempts ?? []).map((attempt) => <option key={attempt.attempt_id} value={attempt.attempt_id}>#{attempt.attempt_number || '—'} · {attempt.status} · {attempt.worker_id}</option>)}
            </select>
            <label className="ml-auto inline-flex items-center gap-1.5 text-[12px] text-text-sub">
              <input type="checkbox" checked={autoFollow} onChange={(e) => setAutoFollow(e.target.checked)} /> 自动跟随
            </label>
            <button type="button" onClick={() => void refetch()} className="h-7 rounded-[var(--radius-control)] border border-border-strong bg-card px-2 text-[12px] text-text-sub hover:border-text-muted">刷新</button>
          </div>
          {data?.state && <div className="mt-2 text-[12px] text-warn">{LOG_STATE_LABEL[data.state] || data.state}</div>}
          {error && <div className="mt-2 text-[12px] text-warn">日志请求失败，将自动重试。</div>}
          {data?.truncated && <div className="mt-2 text-[12px] text-warn">日志达到保留上限，后续内容未记录。</div>}
          {hasHiddenOlderLogs && <div className="mt-2 text-[12px] text-text-muted">仅展示最近 1000 行，较早日志已隐藏。</div>}
          <div role="region" aria-label="分片日志正文" ref={panelRef} onScroll={(e) => handleLogScroll(e.currentTarget)} className="mt-2 max-h-72 overflow-auto overscroll-x-contain whitespace-pre rounded-[var(--radius-control)] border border-border-strong bg-text px-3 py-2 font-mono text-[12px] leading-5 text-info-bg">
            {items.length === 0 ? <div className="text-text-muted">{isFetching ? '读取日志中…' : '暂无可展示的日志。'}</div> : items.map((item, index) => <div key={`${item.occurred_at}-${index}`}><span className="text-text-muted">{fmtTime(item.occurred_at)}</span>{item.stage && <span className="ml-2 text-teal-border">[{item.stage}]</span>}<span className="ml-2">{item.message}</span></div>)}
          </div>
        </div>
      </td>
    </tr>
  )
}

// 并发传输数的可填范围，与 server 的校验（transfers must be between 1 and 64）一致。
// 显式写出来是为了在输入框旁展示，用户不必靠试错才知道边界。
const transfersMin = 1
const transfersMax = 64

export function TaskDetailPage() {
  const { id = '' } = useParams()
  const navigate = useNavigate()
  const queryClient = useQueryClient()
  const { can, user, isAdmin } = useAuthStore()
  const [searchParams] = useSearchParams()
  const shareParam = searchParams.get('share') || ''

  const { data: task, isLoading: taskLoading, error: taskError } = useQuery({
    ...taskDetailQuery(id, shareParam),
    refetchInterval: (query) => {
      const current = query.state.data
      // Archiving is a post-completion side effect: the task reaches `completed`
      // while the TSV is still being copied to the object store. Stopping the
      // poll at the terminal status left the page showing "正在上传到对象存储"
      // forever, because the ready state arrived after the last fetch.
      if (current?.manifest_download_status === 'uploading') return 3000
      if (current?.attrs_download_status === 'uploading' || current?.attrs_issues_status === 'uploading') return 3000
      // A manifest reports progress on the Agent's 30s checkpoint cadence, so a
      // faster poll would only re-read the same number. 30s also matches what the
      // page can show: rows move when the Agent checkpoints, not when it stats.
      if (current?.insight_kind && current.insight_kind !== 'capacity' && !taskIsTerminal(current)) return 30000
      return false
    },
    refetchOnWindowFocus: true,
  })
  // Options the server allows this account. "无限制" is admins only: PATCH rejects
  // 0 for anyone else, so offering it would be a button that always fails.
  //
  // A task whose current value is not in that list — 0 for a non-admin, or a
  // value set before the ceiling dropped — still needs to show its real state, so
  // it becomes an extra option rendered as "N（当前）" and disabled. Re-sending
  // that value would be rejected by the server, so the save button is disabled
  // while the draft still equals it.
  const monitorTab = searchParams.get('tab') === 'monitoring'
  const monitorAvailable = !!task?.monitoring_enabled && task.task_type !== 'insight'
  const overview = !monitorTab || (!!task && !monitorAvailable)
  const shardLimitMax = user?.console_max_shards_per_worker ?? 1
  const shardLimitOptions = useMemo(() => {
    const selectable = Array.from({ length: Math.max(shardLimitMax, 1) }, (_, i) => i + 1)
    const current = task?.max_shards_per_worker
    const outOfRange = current !== undefined && current > 0 && !selectable.includes(current)
    return { selectable, outOfRange: outOfRange ? current : undefined, unlimited: current === 0 }
  }, [shardLimitMax, task?.max_shards_per_worker])

  const liveProgress = useProgressStore((state) => state.progress[id])

  const isOwner = !!user && !!task?.owner && (
    task.owner === user.ownership_id || task.owner === user.username
  )
  const isOwnerOrAdmin = isAdmin() || isOwner
  const readonly = task?.read_only === true || !isOwnerOrAdmin
  const shareToken = readonly ? shareParam : undefined

  const isInsight = task?.task_type === 'insight'
  // landing/warmup 的 0 是用户显式选择的「普通」，类型默认是 -1（低）。
  // 与创建页的优先级命名保持一致。
  const bulkPriority = task?.task_type === 'landing' || task?.task_type === 'warmup'
  const isManifestInsight = isInsight && (task?.insight_kind === 'export' || task?.insight_kind === 'diff')
  const isActiveTask = taskIsActive(task)
  const isTerminalTask = taskIsTerminal(task)

  const [shardPage, setShardPage] = useState(1)
  const [shardSize, setShardSize] = useState(10)
  const shardSection = useRef<HTMLDivElement>(null)
  const [shardStatus, setShardStatus] = useState('')
  const [shardPath, setShardPath] = useState('')
  const [shardWorker, setShardWorker] = useState('')
  const [expandedShard, setExpandedShard] = useState<string | null>(null)
  const [expandedShardLog, setExpandedShardLog] = useState<string | null>(null)
  const [insightRunAt, setInsightRunAt] = useState<string | undefined>(undefined)
  const [insightPage, setInsightPage] = useState(1)
  const [insightSize, setInsightSize] = useState(10)
  const [filterPathsPage, setFilterPathsPage] = useState(1)
  const filterPathsSize = 100
  useEffect(() => {
    setFilterPathsPage(1)
  }, [id, task?.filter_paths_count])
  const [shardLimitDraft, setShardLimitDraft] = useState('')
  // True when the draft still holds the stored value, including the disabled
  // "（当前）" cases: submitting it would repeat a request the server rejects.
  const shardLimitUnchanged = shardLimitDraft === String(task?.max_shards_per_worker ?? 0)

  const [savingShardLimit, setSavingShardLimit] = useState(false)
  const [transfersDraft, setTransfersDraft] = useState('')
  const [savingTransfers, setSavingTransfers] = useState(false)
  const [scheduleEditing, setScheduleEditing] = useState(false)
  const [scheduleDraft, setScheduleDraft] = useState('')
  const [scheduleDraftTouched, setScheduleDraftTouched] = useState(false)
  const [savingSchedule, setSavingSchedule] = useState(false)
  const [runsExpanded, setRunsExpanded] = useState(false)
  const [runsPage, setRunsPage] = useState(1)
  const [savingVisibility, setSavingVisibility] = useState(false)
  const [uploadingManifest, setUploadingManifest] = useState(false)
  // A server-resolved default landing destination is shown masked until the
  // user asks for it: the default archive remote/prefix is not something a
  // creator choosing a destination needs to know up front.
  const [showDefaultDestination, setShowDefaultDestination] = useState(false)
  useEffect(() => {
    setShowDefaultDestination(false)
  }, [id, task?.destination_from_default, task?.destination_fs])
  const manifestFileInputRef = useRef<HTMLInputElement | null>(null)

  useEffect(() => {
    // 0 maps to the "无限制" option, not to an empty string: no option has an
    // empty value, so the browser would display the first number instead while
    // the draft stayed '' and saving would silently send 0.
    setShardLimitDraft(String(task?.max_shards_per_worker ?? 0))
  }, [task?.id, task?.max_shards_per_worker])

  useEffect(() => {
    setTransfersDraft(task?.transfers ? String(task.transfers) : '4')
  }, [task?.id, task?.transfers])

  const { data: shardData, isLoading: shardsLoading, isError: shardsError } = useQuery({
    queryKey: ['shards', id, shardPage, shardSize, shardStatus, shardPath, shardWorker, shareParam],
    queryFn: () => listShards(id, shardPage, shardSize, shardStatus ? shardStatus.split(',') : undefined, shardPath || undefined, shardWorker || undefined, shareToken),
    enabled: overview && !!id && !isManifestInsight,
    refetchInterval: (query) => (query.state.data?.has_live ? 3000 : false),
  })

  const { data: regionsData } = useQuery({
    queryKey: ['regions'],
    queryFn: listRegions,
    enabled: overview,
  })

  const regionMap = useMemo(() => {
    const map = new Map<string, string>()
    regionsData?.items?.forEach((r) => map.set(r.code, r.name))
    return map
  }, [regionsData])

  const errorSize = 1
  const { data: errorData } = useQuery({
    queryKey: ['task-errors', id, 1, errorSize, shareParam],
    queryFn: () => listTaskErrors(id, 1, errorSize, undefined, shareToken),
    enabled: overview && !!id && !isManifestInsight,
  })

  const inlineFilterPathCount = task?.filter_paths_count ?? task?.filter_paths?.length ?? 0
  // A list-first task created from pasted paths is manifest_mode, but its paths
  // are still stored inline; only a user-supplied manifest keeps them in shards.
  const usesUserManifest = !!task?.manifest_mode && !isGeneratedManifestSource(task.manifest_source)
  // 目标端文件路径框只在“文件粒度可确定”的任务上展示：
  // - 源端为单个文件：扫描时被后端改写为 file_list
  //   （filter_paths 不落库，此时 0 条筛选路径 + 已有分片）
  // - 筛选路径直接粘贴且为文件列表（有效清单类型为 file_list + 内联筛选路径）。
  //   list-first 任务即使选目录，filter_type 也会被后端改写为 file_list，
  //   因此这里必须用 list_first_type 还原用户真正的选择。
  const destFilesKind: 'single' | 'file_list' | null = (() => {
    if (!task || task.task_type === 'insight') return null
    const effectiveListType = task.list_first_type || task.filter_type
    if (!task.diff_precheck && effectiveListType === 'file_list' && inlineFilterPathCount > 0 && !usesUserManifest) return 'file_list'
    if (!task.manifest_mode && !task.list_first_copy && !task.diff_precheck
      && task.filter_type === 'file_list' && inlineFilterPathCount === 0
      && (task.shards_total ?? 0) > 0) return 'single'
    return null
  })()
  // Capacity insight tasks can narrow the scan to an explicit directory list
  // (filter_type=dir_list + filter_paths). Export/diff manifests keep their
  // own `list_type` field and never use filter paths.
  const capacityInsight = task?.task_type === 'insight' && (!task.insight_kind || task.insight_kind === 'capacity')
  const filterPathsEnabled = !!task && (task.task_type !== 'insight' || capacityInsight)
    && !usesUserManifest && task.filter_type !== undefined && task.filter_type !== 'all'
    && inlineFilterPathCount > 0
  const { data: filterPathsData, isLoading: filterPathsLoading, error: filterPathsError } = useQuery({
    queryKey: ['task-filter-paths', id, filterPathsPage, shareParam],
    queryFn: () => listTaskFilterPaths(id, filterPathsPage, filterPathsSize, shareToken),
    enabled: overview && filterPathsEnabled,
  })

  const totalShards = shardData?.total ?? 0
  const shardTotalPages = Math.max(1, Math.ceil(totalShards / shardSize))
  const safeShardPage = Math.min(shardPage, shardTotalPages)
  const shards = shardData?.items ?? []
  const workerOptions = useMemo(() => shardData?.workers ?? [], [shardData])
  const workerFilterOptions: FilterOption[] = useMemo(
    () => workerOptions.map((w) => ({
      value: w.id,
      label: w.id,
      meta: [w.region && `区域 ${w.region}`, w.ip_address && `IP ${w.ip_address}`].filter(Boolean).join(' · ') || '区域/IP 未上报',
    })),
    [workerOptions],
  )

  const errorTotal = errorData?.total ?? 0

  const { data: insightHistory, isLoading: insightHistoryLoading } = useQuery({
    queryKey: ['insight-history', id, insightRunAt, insightPage, insightSize, shareParam],
    queryFn: () => listInsightHistory(id, insightPage, insightSize, insightRunAt, shareToken),
    enabled: isInsight && !isManifestInsight && !!id,
  })

  function refreshShards() {
    return queryClient.invalidateQueries({ queryKey: ['shards', id] })
  }

  async function refresh() {
    await Promise.all([
      queryClient.invalidateQueries({ queryKey: ['task', id] }),
      refreshShards(),
      queryClient.invalidateQueries({ queryKey: ['task-errors', id] }),
      queryClient.invalidateQueries({ queryKey: ['shard-errors', id] }),
      queryClient.invalidateQueries({ queryKey: ['task-filter-paths', id] }),
      queryClient.invalidateQueries({ queryKey: ['insight-history', id] }),
    ])
  }

  async function updatePriority(value: number) {
    try {
      await updateTask(id, { priority: value })
      toast('优先级已更新', 'success')
      queryClient.invalidateQueries({ queryKey: ['task', id] })
    } catch (e) {
      toast(`更新失败: ${(e as Error).message}`, 'error')
    }
  }

  async function updateTransfers() {
    const value = Number(transfersDraft)
    if (!Number.isInteger(value) || value < transfersMin || value > transfersMax) {
      toast(`并发传输数必须是 ${transfersMin} 到 ${transfersMax} 之间的整数`, 'error')
      return
    }
    setSavingTransfers(true)
    try {
      await updateTask(id, { transfers: value })
      toast(`并发传输数已调整为 ${value}`, 'success')
      await queryClient.invalidateQueries({ queryKey: ['task', id] })
    } catch (e) {
      toast(`更新失败: ${(e as Error).message}`, 'error')
    } finally {
      setSavingTransfers(false)
    }
  }

  async function updateShardLimit() {
    const value = Number(shardLimitDraft)
    if (!Number.isInteger(value) || value < 0) {
      toast('每工作节点分片上限必须是非负整数', 'error')
      return
    }
    // The role ceiling is enforced server-side; its message names the actual
    // limit, which the console cannot compute on its own.
    setSavingShardLimit(true)
    try {
      await updateTask(id, { max_shards_per_worker: value })
      toast(value > 0 ? `每工作节点分片上限已调整为 ${value}` : '已取消每工作节点分片限制', 'success')
      await queryClient.invalidateQueries({ queryKey: ['task', id] })
    } catch (e) {
      toast(`更新失败: ${(e as Error).message}`, 'error')
    } finally {
      setSavingShardLimit(false)
    }
  }

  // Toggling or re-timing the cron goes through the existing PATCH: an empty
  // schedule clears it (and next_run_at), a non-empty one re-arms it. No new
  // endpoint or field is needed.
  async function persistSchedule(next: string) {
    setSavingSchedule(true)
    try {
      await updateTask(id, { schedule: next })
      toast(next ? '定时已更新' : '已关闭定时执行', 'success')
      setScheduleEditing(false)
      setScheduleDraftTouched(false)
      await queryClient.invalidateQueries({ queryKey: ['task', id] })
    } catch (e) {
      toast(`更新失败: ${(e as Error).message}`, 'error')
    } finally {
      setSavingSchedule(false)
    }
  }

  async function disableSchedule() {
    if (!(await confirmDialog({ title: '关闭定时执行', message: '确认关闭该任务的定时执行？已经开始的执行不会中断，只是不再自动触发。', tone: 'warning', confirmText: '关闭定时' }))) return
    await persistSchedule('')
  }

  async function enableSchedule() {
    // Turning a schedule off clears the expression server-side, so there is
    // nothing to restore: prefill the daily default and let the user confirm or
    // edit it rather than silently arming a schedule they did not type.
    setScheduleDraft(task?.schedule || '0 2 * * *')
    setScheduleDraftTouched(false)
    setScheduleEditing(true)
  }

  async function saveSchedule() {
    const result = validateCron(scheduleDraft)
    if (!result.ok) {
      setScheduleDraftTouched(true)
      toast(`Cron 表达式无效：${result.error}`, 'error')
      return
    }
    await persistSchedule(scheduleDraft.trim())
  }

  async function runStop() {
    const action = isManifestInsight ? '取消' : '停止'
    if (!(await confirmDialog({ title: `${action}任务`, message: isManifestInsight ? '确认取消该清单任务？进行中的列举、排序和对比将被中止。' : '确认停止该任务？进行中的传输将被中止。', tone: 'warning', confirmText: action }))) return
    try {
      if (isManifestInsight) await cancelInsightManifest(id)
      else await stopTask(id)
      toast(`已请求${action}任务`, 'info')
      queryClient.invalidateQueries({ queryKey: ['task', id] })
    } catch (e) {
      toast(`${action}失败: ${(e as Error).message}`, 'error')
    }
  }

  async function runDelete() {
    if (!(await confirmDialog({ title: '删除任务', message: '确认删除该任务？此操作不可撤销。', tone: 'danger', confirmText: '删除' }))) return
    try {
      if (isManifestInsight) await deleteInsightManifest(id)
      else await deleteTask(id)
      toast('任务已删除', 'success')
      navigate('/tasks')
    } catch (e) {
      toast(`删除失败: ${(e as Error).message}`, 'error')
    }
  }

  async function runScan() {
    try {
      const res = await scanTask(id)
      toast(res.status === 'pending' ? '任务已加入执行队列' : '任务已启动', 'info')
      queryClient.invalidateQueries({ queryKey: ['task', id] })
      queryClient.invalidateQueries({ queryKey: ['shards', id] })
    } catch (e) {
      toast(`启动失败: ${(e as Error).message}`, 'error')
    }
  }

  async function runRetry(shardId: string) {
    try {
      await retryShard(shardId)
      toast('已请求重试分片', 'success')
      queryClient.invalidateQueries({ queryKey: ['shards', id] })
    } catch (e) {
      toast(`重试失败: ${(e as Error).message}`, 'error')
    }
  }

  async function runReuploadManifest(file: File) {
    // Mirrors the create page's limit; the server rejects larger bodies too.
    if (file.size > 10 * 1024 * 1024 * 1024) {
      toast('清单文件不能超过 10 GB', 'error')
      return
    }
    const formData = new FormData()
    // filter_type, not list_type: model.Task carries the manifest's line
    // semantics in FilterType (the upload handler persists list_type into it),
    // and list_type only exists on insight/diff views. Reading list_type here
    // would send dir_list for every file_list task and re-import it with the
    // wrong semantics.
    formData.append('list_type', task?.filter_type === 'file_list' ? 'file_list' : 'dir_list')
    formData.append('file', file)
    setUploadingManifest(true)
    try {
      const res = await uploadPathsFile(id, formData)
      toast(
        res.shards != null
          ? `清单已重新上传，切分 ${res.shards} 个分片（${res.lines ?? 0} 条）`
          : '清单已重新上传，正在后台导入',
        'success',
      )
      setUploadingManifest(false)
      queryClient.invalidateQueries({ queryKey: ['task', id] })
      queryClient.invalidateQueries({ queryKey: ['shards', id] })
    } catch (e) {
      toast(`清单上传失败: ${(e as Error).message}`, 'error')
    } finally {
      setUploadingManifest(false)
    }
  }

  async function runRetryAll() {
    // The shard list is paged, so retrying only the rows on screen would
    // silently miss failures on other pages. One request covers the task.
    if (!(await confirmDialog({
      title: '重试失败分片',
      message: `确认重试该任务的全部失败分片${failedShards > 0 ? `（约 ${failedShards} 个）` : ''}？`,
      tone: 'warning',
      confirmText: '重试',
    }))) return
    try {
      const res = await retryFailedShards(id)
      const skipped = res.skipped_shards
      toast(
        res.retried_shards > 0
          ? `已请求重试 ${res.retried_shards} 个分片${skipped > 0 ? `，跳过 ${skipped} 个受保护分片` : ''}`
          : skipped > 0
            ? `没有可重试的失败分片（${skipped} 个受保护分片已跳过）`
            : '没有可重试的失败分片',
        res.retried_shards > 0 ? 'success' : 'info',
      )
    } catch (e) {
      toast(`重试失败: ${(e as Error).message}`, 'error')
    }
    queryClient.invalidateQueries({ queryKey: ['shards', id] })
    queryClient.invalidateQueries({ queryKey: ['task', id] })
  }

  async function runShare() {
    try {
      const { share_token } = await shareTask(id)
      const link = `${window.location.origin}${window.location.pathname}#/task/${id}?share=${encodeURIComponent(share_token)}`
      if (await copyToClipboard(link)) {
        toast('只读分享链接已复制到剪贴板', 'success')
      } else {
        toast(`复制失败，请手动复制分享链接：${link}`, 'info')
      }
    } catch (e) {
      toast(`生成分享链接失败: ${(e as Error).message}`, 'error')
    }
  }

  async function runVisibility() {
    if (!task || !isOwner || savingVisibility) return
    const isPublic = !task.is_public
    if (!(await confirmDialog({
      title: isPublic ? '公开任务' : '取消公开',
      message: isPublic ? '公开后，所有已登录用户都能在任务列表中查看该任务的进度、详情、分片和日志，但不能操作。请确认任务信息适合公开。' : '取消公开后，其他用户将无法通过任务列表或普通详情地址查看此任务。已有分享链接不受影响。',
      tone: 'warning',
      confirmText: isPublic ? '公开' : '取消公开',
    }))) return
    setSavingVisibility(true)
    try {
      await setTaskPublic(id, isPublic)
      toast(isPublic ? '任务已公开' : '已取消公开', 'success')
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: ['tasks'] }),
        queryClient.invalidateQueries({ queryKey: ['task', id] }),
      ])
    } catch (error) {
      toast(`更新公开状态失败: ${(error as Error).message}`, 'error')
    } finally {
      setSavingVisibility(false)
    }
  }

  // Execution history lives above the loading guard: hooks must run in the
  // same order on every render, and the guard returns before the render body.
  //
  // The detail response no longer carries the history, so it is fetched here.
  // Probe only when the task could plausibly have any: a schedule is armed, or
  // it has run at least once (last_run_at is on the task row, so this costs no
  // extra request). Expanding asks for it unconditionally. This keeps the
  // detail endpoint - polled while running and loaded by the shell on any page
  // with a task id - free of history queries, while the runs request happens
  // only on this page.
  const probeHistory = Boolean(task?.schedule) || Boolean(task?.last_run_at)
  const wantHistory = runsExpanded || probeHistory
  const runsQuery = useQuery({
    queryKey: ['task-runs', id, runsPage],
    queryFn: () => listTaskRuns(id, runsPage, RUNS_PAGE_SIZE, shareToken),
    // Insight manifests have no run history endpoint; asking produced a 404 on
    // every page load. The other task-only queries are already gated this way.
    enabled: overview && !!id && wantHistory && !isManifestInsight,
    // History only changes when a run finishes, so poll gently while a task is
    // active and not at all for a finished one.
    refetchInterval: wantHistory && (task?.status === 'running' || task?.status === 'canceling') ? 5000 : false,
  })
  // Page 1 is ordered newest first, so its first row is the latest run.
  const latestRun = runsPage === 1 ? runsQuery.data?.items?.[0] : undefined
  const runTotal = runsQuery.data?.total ?? 0

  if (taskLoading) {
    return <div className="rounded-[var(--radius-card)] border border-border bg-card p-8 text-center text-[14px] text-text-muted">加载中…</div>
  }

  if (taskError || !task) {
    return (
      <div className="rounded-[var(--radius-card)] border border-border bg-card p-8 text-center text-[14px] text-failed">
        任务加载失败或不存在
        <div className="mt-3"><Link to="/tasks" className="text-brand">返回任务列表</Link></div>
      </div>
    )
  }

  const backPath = task.task_type === 'sync' || !task.task_type ? '/tasks' : `/${task.task_type}`
  const tabURL = (monitor: boolean) => {
    const next = new URLSearchParams(searchParams)
    if (monitor) next.set('tab','monitoring')
    else next.delete('tab')
    return {pathname:'/task/'+encodeURIComponent(id),search:next.toString()}
  }
  const monitorTabs = monitorAvailable && <nav aria-label="任务详情分页" className="dm-detail-tabs">
    <Link aria-current={overview?'page':undefined} to={tabURL(false)}>概览</Link>
    <Link aria-current={!overview?'page':undefined} to={tabURL(true)}>监控</Link>
  </nav>
  if (!overview) {
    const subject = user?.ownership_id || user?.username || ''
    return <div className="dm-task-monitor-page space-y-4">
      <header className="flex flex-wrap items-center gap-3 rounded-[var(--radius-card)] border border-border bg-card px-4 py-3 shadow-[var(--shadow-card)]">
        <Link to={backPath} aria-label="返回" className="flex h-8 w-8 shrink-0 items-center justify-center rounded-[var(--radius-control)] border border-border-strong bg-card text-text-body"><ArrowLeftIcon/></Link>
        <div className="min-w-[min(240px,100%)] flex-1">
          <h1 className="truncate font-serif text-[19px] font-semibold leading-7 tracking-tight text-text">{task.name}</h1>
          <div className="mt-0.5 break-all text-[14px] text-text-muted">{id}</div>
        </div>
      </header>
      {monitorTabs}<TaskHistory key={JSON.stringify([id,subject,shareParam])} task={task} subject={subject}/>
    </div>
  }
  const prefix = task.task_type === 'sync' ? 'task' : task.task_type || 'task'
  const canExecute = can(`${prefix}.execute`)
  const canDelete = !isManifestInsight && can(`${prefix}.delete`)
  // Landing edits (share, priority, schedule) are authorised on
  // dataflux_landing:Update. Visibility is owner-controlled like sync and needs
  // no extra action; sync keeps its existing behaviour throughout.
  const canEditLanding = task.task_type !== 'landing' || can('landing.update')
  const canUpdateTask = task.task_type === 'landing' ? can('landing.update') : can('task.update')
  // Manifest insights live in a separate table; the backend only allows delete
  // once the task is terminal (a running one must be canceled first).
  const canDeleteManifest = isManifestInsight && !isActiveTask && task.status !== 'pending' && can(`${prefix}.delete`)
  // A single-shard retry re-runs part of the parent task, so besides the route's
  // shard.retry it requires the parent task type's Create capability (the
  // server enforces the same pair). Task-scoped bulk retry stays on Execute.
  const canRetry = can('shard.retry') && can(`${prefix}.create`)
  const canAdjustShardLimit = !readonly && !isManifestInsight && canUpdateTask &&
    !['completed', 'failed', 'canceled', 'canceling', 'deleting'].includes(task.status)
  const canAdjustTransfers = canAdjustShardLimit && (task.task_type === 'sync' || task.task_type === 'landing' || !task.task_type)
  const defaultDestinationHidden = Boolean(task.destination_from_default) && !!task.destination_fs && !showDefaultDestination

  // 并发参数展示值与调度保持一致：transfers/checkers 未设置时走 rclone 内置默认
  // （transfers=4 / checkers=8）；checkers 未设置但 transfers 已设置时，
  // 服务端按默认比率自动推算 checkers = transfers × 2。
  const transfersSet = (task.transfers ?? 0) > 0
  const checkersSet = (task.checkers ?? 0) > 0
  const transfersVal = transfersSet ? (task.transfers as number) : 4
  const checkersVal = checkersSet ? (task.checkers as number) : transfersSet ? (task.transfers as number) * 2 : 8
  const streamsSet = (task.multi_thread_streams ?? 0) > 0
  const streamsVal = streamsSet ? (task.multi_thread_streams as number) : 8
  const detailError = task.error_detail || {}
  const failureReason = task.status === 'failed'
    ? (composeErrorText(detailError.user_message, detailError.technical_message) || task.last_error || '未记录失败原因，请查看分片详情或服务日志')
    : ''
  const live = taskIsActive(task) ? liveProgress : undefined
  // 有效判据用分母而不是分子本身：requeue 清零后 live 事件合法地报告
  // files=0/transferred=0 而 total_files 保留分母；若以分子判有效性，旧
  // 持久化计数会遮住 live 的 0。bytes 无独立分母，借用文件分母作事件
  // 有效性标志。
  const files = live && live.total_files > 0
    ? live.files
    : (task.files_done && task.files_done > 0 ? task.files_done : (task.shard_files_done || 0))
  // bytes 有了独立分母（rclone totalBytes，SSE Total 字段），不再借用
  // 文件分母判有效性；持久化侧无字节分母，只回退已传字节。
  const bytes = live && live.total > 0
    ? live.transferred
    : (task.bytes_done && task.bytes_done > 0 ? task.bytes_done : (task.shard_bytes_done || 0))
  const totalBytes = live && live.total > 0 ? live.total : 0
  const totalFilesCount = live && live.total_files > 0
    ? live.total_files
    : (task.total_files ?? 0)
  // Manifest insight tasks report absolute counters from the Agent; the bar is
  // derived from progress_pct, which the Server only sets when it knows the
  // denominator (see manifestProgressPct).
  const attrsRowsDone = Number(task.attrs_rows_done ?? 0)
  const attrsRowsTotal = Number(task.source_lines ?? 0)
  const attrsPathsRows = Number(task.attrs_paths_rows ?? 0)
  // Live checksum bytes. It moves while a large file is still being digested, when
  // the row counters are flat.
  const hashBytesSeen = Number(task.hash_bytes ?? 0)
  const speed = live ? live.speed : task.avg_speed
  const totalShardsCount = live?.shards_total ?? task.shards_total ?? 0
  const doneShards = live?.shards_done ?? task.shards_done ?? 0
  const runningShards = live?.shards_running ?? task.shards_running ?? 0
  const failedShards = live?.shards_failed ?? task.shards_failed ?? 0
  const pendingShards = Math.max(0, totalShardsCount - doneShards - runningShards - failedShards)
  // live.pct and task.progress_pct are the same canonical server-side
  // snapshot. The durable task value is the only fallback when SSE is absent.
  const taskPct = task.status === 'completed'
    ? 100
    : live && typeof live.pct === 'number'
    ? Math.min(live.pct, 100)
    : (typeof task.progress_pct === 'number' ? Math.min(Math.max(task.progress_pct, 0), 100) : 0)
  // Only meaningful once the Server has a denominator: see manifestProgressPct.
  const manifestPctKnown = isManifestInsight && taskPct > 0
  // 仅当任务配置了路径筛选或清单时才展示筛选信息，避免默认“全部文件”任务出现空行
  const filterVisible = (task.task_type !== 'insight' || capacityInsight) && (
    (task.filter_type && task.filter_type !== 'all') || inlineFilterPathCount > 0 || task.manifest_mode || task.list_first_copy || task.diff_precheck
  )
  const filterPathsTotal = filterPathsData?.total ?? inlineFilterPathCount
  const filterPathsTotalPages = Math.max(1, Math.ceil(filterPathsTotal / filterPathsSize))
  const safeFilterPathsPage = Math.min(filterPathsPage, filterPathsTotalPages)
	const manifestVisible = task.manifest_mode || task.list_first_copy || task.diff_precheck
	// list-first copy / 清单相关字段统一收进「清单信息」卡片，避免散落在基础信息网格里。
	const manifestInfoRows: [string, React.ReactNode][] = []
	if (task.list_first_copy) manifestInfoRows.push(['清单策略', '源端列举并流式同步'])
	if (task.diff_precheck) manifestInfoRows.push(['预筛选', '差异清单（源端独有文件）'])
	if (task.diff_precheck_task_id) manifestInfoRows.push(['差异子任务', <Link className="text-brand" to={`/task/${task.diff_precheck_task_id}`}>{task.diff_precheck_task_id}</Link>])
	if (task.diff_precheck_missing_path) manifestInfoRows.push(['源端缺失文件', `${task.diff_precheck_missing_lines || 0} 条 · ${task.diff_precheck_missing_path}`])
	if (task.manifest_storage_fs) manifestInfoRows.push(['历史清单暂存位置', <span className="font-mono text-[12.5px] font-medium text-text-body">{task.manifest_storage_fs}</span>])
	if (task.manifest_state) manifestInfoRows.push(['生成状态', { reverted: '已回滚', listing: '列举中', committed: '已提交', failed: '失败', canceled: '已取消' }[task.manifest_state] || task.manifest_state])
	manifestInfoRows.push(['清单条数', task.manifest_lines ? `${Number(task.manifest_lines).toLocaleString('zh-CN')} 条` : '生成中…'])
	manifestInfoRows.push(['已生成分片', task.manifest_produced_shards ? `${Number(task.manifest_produced_shards).toLocaleString('zh-CN')} 个` : '等待首个分片…'])
	manifestInfoRows.push(['最终分片', task.manifest_state === 'committed' ? `${Number(task.manifest_shards || 0).toLocaleString('zh-CN')} 个` : '生成未提交'])
	// 导出/差异清单的结果卡片。版式对齐数据同步：一个「清单结果」指标块 +
	// 一个「产出文件」信息块 + 一个「执行详情」信息块，而不是把二十多行技术
	// 字段塞进基础信息网格。
	// 结果概览 / 产物与下载 / 执行详情由纯函数产出，JSX 里不再堆 if。
	// 见 web/src/lib/insightSummary.ts。
	const summary = isManifestInsight ? manifestSummary(task) : null

	const generatedManifestSource = manifestSourceLabel(task.manifest_source, task.list_first_type)
	// A failed archive upload is not retried in place: the server drops the
	// local copy on failure, so the only recovery is uploading the manifest
	// again. That re-imports the task, which is why it needs the same rights as
	// an edit. Deliberately not gated on the run state: an archive can fail
	// while the task is still running, and hiding the button there would leave
	// exactly the dead end this replaces. The server rejects the upload with
	// "task has active shards, stop the task first" and that message is
	// actionable.
	// Uploading/replacing a manifest is a task edit on the server for both sync
	// and landing (dataflux_task:Update / dataflux_landing:Update), so the
	// button follows update, not create.
	const canReuploadManifest = !readonly && can(`${prefix}.update`)
		&& Boolean(task.manifest_mode) && !task.manifest_source
		&& task.manifest_download_status === 'failed'
	const localManifestSource = (() => {
		if (task.manifest_source || !task.manifest_file_name) return null
		const fileName = task.manifest_file_name
		if (task.manifest_download_status === 'ready') {
			const href = `/api/tasks/${encodeURIComponent(task.id)}/manifest-file${shareToken ? `?share=${encodeURIComponent(shareToken)}` : ''}`
			return (
				<a href={href} className="text-brand hover:underline">
					{fileName} <span className="text-[12px]">下载</span>
				</a>
			)
		}
		if (task.manifest_download_status === 'uploading') {
			return <span>{fileName}（清单文件上传中…）</span>
		}
		if (task.manifest_download_status === 'failed') {
			const downloadError = task.manifest_download_error || ''
			return (
				<span title={downloadError || undefined}>
					{fileName}（归档失败{downloadError ? `：${downloadError}` : ''}）
				</span>
			)
		}
		return `本地上传 · ${fileName}`
	})()
	manifestInfoRows.push(['清单来源', generatedManifestSource ?? (task.manifest_source
		? <span className="font-mono text-[12.5px] font-medium text-text-body">{task.manifest_source}</span>
		: localManifestSource ?? `本地上传 · ${task.manifest_file_name || '—'}`)])
  // The card is worth showing while a schedule is armed, and also after one has
  // been switched off: the executions stay in the database, and a task that ran
  // more than once was almost certainly scheduled at some point. A one-shot task
  // that was re-run once still falls below the threshold, so it stays clean.
  // runTotal comes from the runs request now, not the detail payload.
  const hasRunHistory = runTotal > 1
  const showScheduleCard = !isManifestInsight
    && (task.task_type === 'sync' || task.task_type === 'landing' || task.task_type === 'warmup' || task.task_type === 'insight')
    && (Boolean(task.schedule) || hasRunHistory)
  const scheduleDraftError = (() => {
    if (!scheduleEditing) return ''
    if (!scheduleDraftTouched && !scheduleDraft.trim()) return ''
    const result = validateCron(scheduleDraft)
    return result.ok ? '' : result.error
  })()

	const scheduleLabels: Record<string, string> = {
    '0 2 * * *': '每天 02:00',
    '0 3 * * *': '每天 03:00',
    '0 22 * * *': '每天 22:00',
    '0 3 * * 0': '每周日 03:00',
    '0 1 1 * *': '每月 1 日 01:00',
  }

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center gap-3 rounded-[var(--radius-card)] border border-border bg-card px-4 py-3 shadow-[var(--shadow-card)]">
        <Link
          to={backPath}
          aria-label="返回"
          className="flex h-8 w-8 shrink-0 items-center justify-center rounded-[var(--radius-control)] border border-border-strong bg-card text-text-sub transition-colors hover:border-text-hint hover:bg-surface-sub hover:text-brand"
        >
          <ArrowLeftIcon />
        </Link>
        <div className="min-w-[240px] flex-1">
          <div className="flex min-w-0 items-center gap-2">
            <h1 className="truncate text-[22px] font-semibold leading-7 text-text">{task.name}</h1>
            {task.is_public && (task.task_type === 'sync' || task.task_type === 'landing' || !task.task_type) && <span className="shrink-0 rounded-[var(--radius-control)] bg-success-bg px-2 py-0.5 text-[13px] text-success-text">公开</span>}
            {task.dry_run && <span title="试运行：仅模拟不实际传输（rclone --dry-run）" className="shrink-0 rounded-[var(--radius-control)] bg-teal-bg px-2 py-0.5 text-[13px] font-semibold text-teal">试运行</span>}
          </div>
          <div className="mt-0.5 text-[14px] text-text-muted">
            {TASK_TYPE_LABEL[task.task_type || 'sync']} · {priorityLabel(task.priority, bulkPriority)} · {task.owner_display_name || task.owner || '—'}
          </div>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <RefreshButton onClick={refresh} />
          {isOwner && (task.task_type === 'sync' || task.task_type === 'landing' || !task.task_type) && <button type="button" disabled={savingVisibility} onClick={runVisibility} className="inline-flex h-8 items-center rounded-[var(--radius-control)] border border-border-strong bg-card px-3 text-[13px] font-medium text-text-sub disabled:opacity-50">{savingVisibility ? '保存中…' : task.is_public ? '取消公开' : '公开任务'}</button>}
          {task.task_type === 'insight' && (!task.insight_kind || task.insight_kind === 'capacity') && (
            <a href={`/api/tasks/${encodeURIComponent(task.id)}/insight/export.csv${shareToken ? `?share=${encodeURIComponent(shareToken)}` : ''}`} className="inline-flex h-8 items-center rounded-[var(--radius-control)] border border-border-strong bg-card px-3 text-[13px] font-medium text-text-sub hover:border-text-hint hover:bg-surface-sub">下载 CSV</a>
          )}
          {!readonly && !isManifestInsight && isOwnerOrAdmin && canEditLanding && (
            <button type="button" onClick={runShare} className="inline-flex h-8 items-center rounded-[var(--radius-control)] border border-border-strong bg-card px-3 text-[13px] font-medium text-text-sub hover:border-text-hint hover:bg-surface-sub">分享</button>
          )}
          {!readonly && !isManifestInsight && !isActiveTask && task.status !== 'pending' && canExecute && (
            <button type="button" onClick={runScan} className="inline-flex h-8 items-center rounded-[var(--radius-control)] border border-border-strong bg-card px-3 text-[13px] font-medium text-text-sub hover:border-text-hint hover:bg-surface-sub">重跑</button>
          )}
          {!readonly && !isManifestInsight && failedShards > 0 && !['canceled', 'canceling', 'deleting'].includes(task.status) && canExecute && (
            <button type="button" onClick={runRetryAll} className="inline-flex h-8 items-center rounded-[var(--radius-control)] bg-failed px-3 text-[13px] font-medium text-card hover:bg-danger-text">重试失败分片</button>
          )}
          {!readonly && isInsight && can('insight.create') && <Link to={`/insight/new?copy=${encodeURIComponent(id)}`} className="inline-flex h-8 items-center rounded-[var(--radius-control)] border border-border-strong px-3 text-[13px]">复制</Link>}
          {!readonly && (isActiveTask || (isInsight && task.status === 'pending')) && canExecute && <button type="button" onClick={runStop} className="inline-flex h-8 items-center rounded-[var(--radius-control)] border border-danger-border bg-card px-3 text-[13px] font-medium text-failed hover:border-danger-border hover:bg-danger-bg">{task.status === 'canceling' ? '重试取消' : isInsight ? '取消任务' : '停止任务'}</button>}
          {!readonly && ((!isManifestInsight && canDelete) || canDeleteManifest) && <button type="button" onClick={runDelete} className="inline-flex h-8 items-center rounded-[var(--radius-control)] border border-danger-border bg-card px-3 text-[13px] font-medium text-failed hover:border-danger-border hover:bg-danger-bg">删除</button>}
        </div>
      </div>

      {monitorTabs}
      {failureReason && (
        <div className="flex items-start gap-2.5 rounded-[var(--radius-card)] border border-danger-border bg-danger-bg p-3">
          <span className="flex h-6 w-6 shrink-0 items-center justify-center rounded-full bg-failed text-[14px] font-bold text-card">!</span>
          <div className="min-w-0 flex-1">
            <div className="text-[14px] font-semibold text-danger-text">{isManifestInsight ? '清单任务失败' : `任务失败 — ${failedShards} 个分片执行失败，共 ${errorTotal} 条错误`}</div>
            <div className="mt-1 max-h-32 overflow-auto whitespace-pre-wrap break-all text-[14px] leading-6 text-danger-text">最近错误：{failureReason}（{fmtTime(task.error_occurred_at)}）</div>
          </div>
        </div>
      )}

      <div className={cn('grid gap-4', !(isManifestInsight && isTerminalTask) && 'xl:grid-cols-[minmax(0,1fr)_280px]')}>
        {/* Progress is only meaningful while the pass can still move. A finished
            task renders its artifact card instead; the passthrough branch has no
            attribute pass at all, so a "0 / N 已生成属性" box there was simply wrong. */}
        {isManifestInsight && !isTerminalTask && <div className="rounded-[var(--radius-card)] border border-border bg-card p-[18px] shadow-[var(--shadow-card)]">
          <div className="flex items-baseline justify-between gap-2">
            <div className="text-[14px] font-semibold text-text">{task.insight_kind === 'diff' ? '差异清单进度' : '属性采集进度'}</div>
            <div className="whitespace-pre-line text-[12px] text-text-muted">{manifestProgressDetail(task)}</div>
          </div>
          <div className="mt-3 flex items-center gap-[18px]">
            <div className="h-2.5 flex-1 overflow-hidden rounded-full bg-border-strong">
              {task.status === 'canceling' ? (
                // 取消中还在等工作节点确认，实心进度条看起来像马上跑完。
                <div className="h-full w-full animate-pulse rounded-full bg-border-strong" />
              ) : manifestPctKnown || task.status === 'completed' ? (
                <div className={cn('h-full rounded-full transition-all', task.status === 'failed' ? 'bg-failed' : taskPct >= 100 ? 'bg-success' : 'bg-brand')} style={{ width: `${taskPct}%` }} />
              ) : task.status === 'failed' ? (
                <div className="h-full w-full rounded-full bg-failed" />
              ) : (
                // No denominator yet (file_list, or still listing). An animated bar
                // says "working" without inventing a percentage.
                <div className="h-full w-full animate-pulse rounded-full bg-brand/30" />
              )}
            </div>
            <div className={cn('min-w-[56px] text-right text-[26px] font-bold tabular-nums', task.status === 'failed' ? 'text-failed' : taskPct >= 100 ? 'text-success' : 'text-brand')}>
              {manifestPctKnown || task.status === 'completed' ? `${taskPct}%` : '—'}
            </div>
          </div>
          <div className="mt-4 grid grid-cols-2 gap-3 sm:grid-cols-4">
            <StatBox value={attrsRowsDone > 0 && attrsRowsTotal > 0 ? `${fmtCount(attrsRowsDone)} / ${fmtCount(attrsRowsTotal)}` : attrsRowsTotal > 0 ? fmtCount(attrsRowsTotal) : fmtCount(attrsRowsDone)} label={attrsRowsDone > 0 ? '已生成属性' : '文件总数'} />
            <StatBox value={attrsPathsRows > 0 ? fmtCount(attrsPathsRows) : '—'} label="已生产路径" />
            <StatBox value={task.attrs_missing != null ? fmtCount(task.attrs_missing) : '—'} label="已消失" tone="warn" />
            <StatBox value={task.attrs_skipped != null ? fmtCount(task.attrs_skipped) : '—'} label="已跳过" />
            {hashBytesSeen > 0 && !taskIsTerminal(task) && (
              <StatBox value={fmtBytes(hashBytesSeen)} label="已读取" />
            )}
          </div>
        </div>}

        {!isManifestInsight && <div className="rounded-[var(--radius-card)] border border-border bg-card p-[18px] shadow-[var(--shadow-card)]">
          <div className="text-[14px] font-semibold text-text">{isInsight ? '扫描进度' : '传输进度'}</div>
          <div className="mt-3 flex items-center gap-[18px]">
            <div role="progressbar" aria-label={isInsight ? '扫描进度' : '传输进度'} aria-valuenow={taskPct}
              className="h-2.5 flex-1 overflow-hidden rounded-full bg-border-strong">
              <div className={cn('h-full rounded-full transition-all', task.status === 'failed' ? 'bg-failed' : taskPct >= 100 && isTerminalTask ? 'bg-success' : 'bg-brand')} style={{ width: `${taskPct}%` }} />
            </div>
            <div className={cn('min-w-[56px] text-right text-[26px] font-bold tabular-nums', task.status === 'failed' ? 'text-failed' : taskPct >= 100 && isTerminalTask ? 'text-success' : 'text-brand')}>{taskPct}%</div>
          </div>
          <div className="mt-4 grid grid-cols-2 gap-3 sm:grid-cols-3">
            <StatBox value={totalShardsCount > 0 ? `${doneShards} / ${totalShardsCount}` : '—'} label="分片完成" />
            {task.status !== 'failed' && <StatBox value={runningShards} label={isInsight ? '扫描中' : '传输中'} color="var(--color-success)" />}
            <StatBox value={failedShards} label="失败" tone={failedShards > 0 ? 'danger' : undefined} />
            {isInsight ? (
              <>
                <StatBox value={pendingShards} label="待扫描" />
                <StatBox value={totalFilesCount > 0 ? `${Number(files).toLocaleString('zh-CN')} / ${Number(totalFilesCount).toLocaleString('zh-CN')}` : files > 0 ? Number(files).toLocaleString('zh-CN') : '—'} label="文件数" />
                <StatBox value={bytes > 0 ? fmtBytes(bytes) : '—'} label="容量" />
              </>
            ) : (
              <>
                <StatBox value={totalFilesCount > 0 ? `${Number(files).toLocaleString('zh-CN')} / ${Number(totalFilesCount).toLocaleString('zh-CN')}` : files > 0 ? Number(files).toLocaleString('zh-CN') : '—'} label="文件数" />
                <StatBox value={totalBytes > 0 ? `${fmtBytes(bytes)} / ${fmtBytes(totalBytes)}` : bytes > 0 ? fmtBytes(bytes) : '—'} label="已传输" />
                <StatBox value={speed ? fmtSpeed(speed) : '—'} label={live ? '实时速度' : '平均速度'} color={speed ? 'var(--color-teal)' : undefined} />
              </>
            )}
          </div>
          {!isInsight && task.status === 'running' && (
            <Throughput key={task.id + ':' + task.last_run_at} taskIds={[task.id]}
              remaining={totalBytes > 0 ? Math.max(0, totalBytes - bytes) : null} />
          )}
        </div>}

        <section aria-label="执行状态" className={cn('grid content-start gap-3 rounded-card border border-border bg-card p-5 shadow-card', isManifestInsight && isTerminalTask && 'grid-cols-3')}>
          <InfoRow label="状态" value={(
            <div className="flex flex-wrap items-center gap-2">
              <StatusBadge tone={taskStatusTone(task.status)} pulsing={isActiveTask}>
                {isManifestInsight ? insightStageLabel(task) : taskIsScanning(task) ? '扫描中' : (TASK_STATUS_LABEL[task.status] || task.status)}
              </StatusBadge>
              {isActiveTask && taskProgressDetail(task, isInsight) && (
                // 进度说明是两行：工作量一行、阶段与耗时一行。pre-line 保留换行，
                // 否则会挤成一句读不完的长句。
                <span className="whitespace-pre-line text-[12px] font-medium text-text-muted">{taskProgressDetail(task, isInsight)}</span>
              )}
            </div>
          )} />
          <InfoRow label="创建时间" value={fmtTime(task.created_at)} />
          <InfoRow label="结束时间" value={isTerminalTask ? fmtTime(task.finished_at || task.updated_at) : '—'} />
          {task.status === 'failed' && (
            <>
              <InfoRow label="失败阶段" value={(detailError.stage as string) || '—'} />
              <InfoRow label="执行工作节点" value={task.error_worker_id ? <span className="font-mono text-[12.5px] font-medium text-text-body">{task.error_worker_id}</span> : '—'} />
            </>
          )}
          {!isManifestInsight && failedShards > 0 && (
            <button type="button" className="mt-auto self-start rounded-control bg-danger-bg px-3 py-2 text-sm font-semibold text-failed hover:underline"
              onClick={() => {
                setShardPath('')
                setShardWorker('')
                setShardStatus('failed,interrupted')
                setShardPage(1)
                shardSection.current?.scrollIntoView?.({ block: 'start' })
              }}>
              查看失败分片 →
            </button>
          )}
        </section>
      </div>

      <div className="rounded-[var(--radius-card)] border border-border bg-card px-[18px] py-[16px] shadow-[var(--shadow-card)]">
        <h2 className="mb-4 text-[15px] font-semibold text-text">任务配置</h2>
        <div className="grid grid-cols-1 gap-x-5 gap-y-4 sm:grid-cols-2 lg:grid-cols-4">
          <InfoRow label="优先级" value={!readonly && canUpdateTask && !isTerminalTask
            ? <select value={task.priority || 0} onChange={(e) => updatePriority(Number(e.target.value))} className="rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-0.5 text-[13px] font-medium text-text">
                <option value={0}>{bulkPriority ? '普通' : '默认'}</option><option value={-1}>低</option><option value={1}>高</option><option value={2}>紧急</option>
              </select>
            : priorityLabel(task.priority, bulkPriority)} />
          {!isManifestInsight && (
            <InfoRow
              label="每工作节点分片上限"
              hint="限制该任务在每台工作节点上同时运行的分片数。降低限制不会中止正在运行的分片；工作节点自身总上限仍然生效。"
              value={canAdjustShardLimit
                ? <div className="flex items-center gap-1.5">
                    <select
                      aria-label="每工作节点分片上限"
                      value={shardLimitDraft}
                      onChange={(event) => setShardLimitDraft(event.target.value)}
                      className="w-[110px] rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-0.5 text-[13px] tabular-nums text-text"
                    >
                      {shardLimitOptions.unlimited && !isAdmin() && (
                        <option value="0" disabled>无限制（当前）</option>
                      )}
                      {shardLimitOptions.outOfRange !== undefined && (
                        <option value={String(shardLimitOptions.outOfRange)} disabled>
                          {shardLimitOptions.outOfRange}（当前）
                        </option>
                      )}
                      {shardLimitOptions.selectable.map((n) => (
                        <option key={n} value={String(n)}>{n}</option>
                      ))}
                      {isAdmin() && <option value="0">无限制</option>}
                    </select>
                    <button
                      type="button"
                      onClick={updateShardLimit}
                      aria-label="保存分片上限"
                      disabled={savingShardLimit || shardLimitUnchanged}
                      className="rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-0.5 text-[13px] text-text-sub hover:border-text-hint hover:text-brand disabled:opacity-50"
                    >
                      {savingShardLimit ? '保存中' : '保存'}
                    </button>
                  </div>
                : task.max_shards_per_worker ? `${task.max_shards_per_worker} 个` : '不限制'}
            />
          )}
          {(task.capacity_sharding ||
            ((task.task_type === 'sync' || !task.task_type) &&
              task.filter_type === 'file_list' &&
              !task.list_first_copy &&
              !task.diff_precheck &&
              !task.files_per_shard)) && (
            <InfoRow
              label="按容量智能分片"
              hint="按抽样估计的平均文件大小决定每片文件数，让每片大约承载目标数据量。创建后只读，如需调整请在创建任务时选择。"
              value={task.capacity_sharding ? '已开启' : '已关闭'}
            />
          )}
          <InfoRow label={isInsight ? "数据源" : "源端"} hint={task.source_fs} value={<span className="block break-all font-mono text-[12.5px] font-medium leading-snug text-text-body">{task.source_fs}</span>} full={isInsight && !isManifestInsight} />
          {(!isInsight || isManifestInsight) && (
            <InfoRow
              label="目标端"
              hint={defaultDestinationHidden ? undefined : task.destination_fs}
              value={defaultDestinationHidden ? (
                <span className="flex flex-wrap items-center gap-2">
                  <button
                    type="button"
                    onClick={() => setShowDefaultDestination(true)}
                    aria-label="查看目标端"
                    className="rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-0.5 text-[12px] font-medium text-text-sub hover:border-text-hint hover:text-brand"
                  >
                    查看
                  </button>
                </span>
              ) : (
                <span className="flex flex-wrap items-center gap-2">
                  <span className="block break-all font-mono text-[12.5px] font-medium leading-snug text-text-body">{task.destination_fs}</span>
                  {task.destination_from_default && (
                    <button
                      type="button"
                      onClick={() => setShowDefaultDestination(false)}
                      aria-label="隐藏目标端"
                      className="rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-0.5 text-[12px] font-medium text-text-sub hover:border-text-hint hover:text-brand"
                    >
                      隐藏
                    </button>
                  )}
                </span>
              )}
            />
          )}
          <InfoRow
            label="指定工作节点"
            hint="创建任务时限定的执行工作节点；不指定则由系统自动分配"
            value={task.pinned_workers?.length
              ? <span className="block break-all font-mono text-[12.5px] font-medium leading-snug text-text-body">{task.pinned_workers.join('、')}</span>
              : '不指定（自动分配）'}
          />
          {!isInsight && task.task_type !== 'landing' && (
            <InfoRow
              label="冲突策略"
              hint="目标端已存在同名文件时的处理方式"
              value={CONFLICT_POLICY_LABEL[task.conflict_policy || 'overwrite'] || '覆盖同名文件'}
            />
          )}
          {!isInsight && (
            <>
              <InfoRow
                label="限速"
                hint="传输带宽上限，留空表示不限速"
                value={task.bw_limit
                  ? <span className="font-mono text-[13px] font-semibold">{task.bw_limit}</span>
                  : '不限'}
              />
              <InfoRow
                label="并发传输数"
                hint="同时传输的文件数；创建任务时未填写，使用默认值 4"
                value={canAdjustTransfers
                  ? <div className="flex items-center gap-1.5">
                      <input
                        aria-label="并发传输数"
                        type="number"
                        min={transfersMin}
                        max={transfersMax}
                        step={1}
                        value={transfersDraft}
                        onChange={(event) => setTransfersDraft(event.target.value)}
                        placeholder={`${transfersMin}-${transfersMax}`}
                        className="w-[70px] rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-0.5 text-[13px] tabular-nums text-text"
                      />
                      <span className="text-[12px] text-text-muted">{transfersMin}–{transfersMax}</span>
                      <button
                        type="button"
                        onClick={updateTransfers}
                        aria-label="保存并发传输数"
                        disabled={savingTransfers}
                        className="rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-0.5 text-[13px] text-text-sub hover:border-text-hint hover:text-brand disabled:opacity-50"
                      >
                        {savingTransfers ? '保存中' : '保存'}
                      </button>
                      <span className="text-[12px] text-text-muted">仅对新分片生效</span>
                    </div>
                  : transfersSet
                    ? <span className="tabular-nums">{transfersVal}</span>
                    : <><span className="tabular-nums">{transfersVal}</span><span className="ml-1 text-[12px] font-normal text-text-muted">（默认）</span></>}
              />
              <InfoRow
                label="检查并发数"
                hint="rclone 同时扫描、比对文件时的并发数。该值不单独设置：未填写并发传输数时为 rclone 默认 8；已填写时系统自动按 并发传输数 × 2 推算。"
                value={checkersSet
                  ? <span className="tabular-nums">{checkersVal}</span>
                  : <><span className="tabular-nums">{checkersVal}</span><span className="ml-1 text-[12px] font-normal text-text-muted">（自动）</span></>}
              />
              {task.task_type !== 'landing' && (
                <InfoRow
                  label="单文件多线程流数"
                  hint="单个大文件分块并行传输的流数（rclone --multi-thread-streams）；创建任务时未填写，使用默认值 8"
                  value={streamsSet
                    ? <span className="tabular-nums">{streamsVal}</span>
                    : <><span className="tabular-nums">{streamsVal}</span><span className="ml-1 text-[12px] font-normal text-text-muted">（默认）</span></>}
                />
              )}
              {task.task_type !== 'landing' && (
                <InfoRow
                  label="拷贝软连接"
                  hint={task.links ? '同 region 文件系统之间拷贝符号链接（rclone --links），目标端还原为真正的符号链接' : '默认关闭：符号链接会被跳过'}
                  value={task.links ? '开启（--links）' : '关闭'}
                />
              )}
              <InfoRow
                label="试运行"
                hint={task.dry_run ? '仅模拟传输过程（规划、过滤、日志），不会实际写入或删除数据（rclone --dry-run）' : '默认关闭：正常执行传输'}
                value={task.dry_run ? '开启（--dry-run）' : '关闭'}
              />
              <InfoRow
                label="飞书通知"
                hint="数据流动 [运行] 和 [结束] 状态切换时，会向创建任务的用户，发出飞书通知"
                value={task.feishu_notify ? '开启' : '关闭'}
              />
            </>
          )}
          {filterVisible && (
            <>
			  <InfoRow label="筛选范围" value={FILTER_TYPE_LABEL[task.list_first_type || task.filter_type || 'all'] || '全部文件'} />
              <InfoRow
                label="筛选路径"
                full
                value={usesUserManifest || (task.manifest_mode && inlineFilterPathCount === 0)
                  ? '大清单模式（路径见清单信息 / 分片列表）'
                  : filterPathsLoading
                  ? '路径加载中…'
                  : filterPathsError
                  ? '路径加载失败，请刷新重试'
                  : filterPathsTotal > 0
                  ? <div className="w-full">
                      <div className="mb-1 text-[12px] text-text-muted">共 {filterPathsTotal.toLocaleString('zh-CN')} 条，当前显示第 {safeFilterPathsPage} 页</div>
                      <div className="flex flex-wrap gap-1">
                        {(filterPathsData?.items ?? []).map((p, i) => <span key={`${p}-${i}`} title={p} className="rounded-[var(--radius-control)] bg-surface-sub px-1.5 py-0.5 font-mono text-[12px] font-medium text-text-body">{p}</span>)}
                      </div>
                      <div className="mt-2">
                        <Pager
                          page={safeFilterPathsPage}
                          totalPages={filterPathsTotalPages}
                          start={(safeFilterPathsPage - 1) * filterPathsSize + 1}
                          end={Math.min(safeFilterPathsPage * filterPathsSize, filterPathsTotal)}
                          total={filterPathsTotal}
                          onPage={setFilterPathsPage}
                        />
                      </div>
                    </div>
                  : '—'}
              />
            </>
          )}
		  {isManifestInsight && (
		    <>
		      <InfoRow label="任务类型" value={task.insight_kind === 'diff' ? '差异比对（Diff）' : '导出清单（Export）'} />
		      <InfoRow label="清单范围" value={FILTER_TYPE_LABEL[task.list_type || 'all_files'] || task.list_type || '—'} />
		      <InfoRow label="源端区域" value={task.source_region || '—'} />
		      {task.insight_kind === 'diff' && <InfoRow label="目标端区域" value={task.destination_region || '—'} />}
		    </>
		  )}
          {task.task_type === 'landing' && (
            <InfoRow label="归档策略" value={task.min_age_days ? `${task.min_age_days} 天` : (task.min_age_date ? String(task.min_age_date).slice(0, 10) : '—（不过滤）')} />
          )}
        </div>
        <div className="mt-2.5 flex items-baseline gap-1.5 text-[12px] text-text-muted">
          <span>任务 ID</span>
          <span title={task.id} className="truncate font-mono text-[12px] text-text-muted">{task.id}</span>
        </div>
      </div>

      {summary && (
        <>
          <Card title={task.insight_kind === 'diff' ? '差异结果' : '导出结果'}>
            <p className="text-[13px] leading-5 text-text-muted">
              {summary.headline}
              {!summary.hasAttrs && summary.passthroughNote && (
                <span className="ml-1">（{summary.passthroughNote}）</span>
              )}
            </p>
            <div className="mt-3 grid grid-cols-2 gap-3 sm:grid-cols-3 lg:grid-cols-5">
              {summary.tiles.map((tile) => (
                <StatTile
                  key={tile.label}
                  value={tile.value}
                  label={tile.label}
                  tone={tile.tone}
                  hint={tile.hint}
                />
              ))}
            </div>
          </Card>

          <Card title="产物与下载">
            <FieldGrid cols={2}>
              {summary.outputs.map((field) => (
                <Field
                  key={field.label}
                  label={field.label}
                  full={Boolean(field.path && field.path.length > 0)}
                  value={
                    field.warning ? (
                      <span className="text-[13px] text-failed">{field.warning}</span>
                    ) : (
                      <span className="flex flex-col gap-1">
                        <span className="inline-flex flex-wrap items-baseline gap-2">
                          {field.path ? <PathText path={field.path} copyable /> : (field.value ?? '—')}
                          {field.downloadHref && (
                            <a
                              href={
                                field.downloadKind === 'issues'
                                  ? insightIssuesFileURL(field.downloadHref, shareToken)
                                  : insightAttrsFileURL(field.downloadHref, shareToken)
                              }
                              className="inline-flex items-center rounded-[var(--radius-control)] border border-brand bg-brand px-2.5 py-1 text-[13px] font-medium text-card hover:bg-[var(--color-brand-hover)]"
                            >
                              下载
                            </a>
                          )}
                        </span>
                        {/* 工作节点本地路径无法从浏览器直达，必须标出节点；否则用户
                            只拿到一个 /tmp/... 路径，不知道去哪台机器上找。 */}
                        {(field.node || field.notice) && (
                          <span className="flex flex-wrap items-center gap-x-2 gap-y-1 text-[12px] leading-5 text-text-muted">
                            {field.node && (
                              <span className="inline-flex items-center gap-1 rounded-[var(--radius-control)] bg-surface-sub px-1.5 py-0.5">
                                节点
                                <Link
                                  to={`/workers/${field.node}`}
                                  className="font-mono text-[12px] text-brand hover:underline"
                                >
                                  {field.node}
                                </Link>
                                {task.processor_worker_region && field.node === task.processor_worker_id && (
                                  <span className="text-text-muted">· {task.processor_worker_region}</span>
                                )}
                              </span>
                            )}
                            {field.notice && <span>{field.notice}</span>}
                          </span>
                        )}
                      </span>
                    )
                  }
                />
              ))}
            </FieldGrid>
          </Card>

          <details className="group rounded-[var(--radius-card)] border border-border bg-card shadow-[var(--shadow-card)]">
            <summary className="cursor-pointer list-none px-[18px] py-3 text-[14px] font-semibold text-text focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[var(--color-brand)]/30">
              <span className="inline-flex items-center gap-2">
                执行详情
                <span className="text-[12px] font-normal text-text-muted">
                  {summary.execution.length} 项
                </span>
                <span className="text-text-muted transition-transform group-open:rotate-180">▾</span>
              </span>
            </summary>
            <div className="border-t border-border px-[18px] py-4">
              {(() => {
                // 第一屏只回答「跑在哪、跑了多久、范围是什么」；并发、各阶段速度与
                // 时间戳收进「更多」。以前一口气列十几行，真正想看的三个值反而要
                // 在噪声里找。
                const primaryLabels = ['处理工作节点', '清单范围', '总耗时']
                const primary = summary.execution.filter((field) => primaryLabels.includes(field.label))
                const rest = summary.execution.filter((field) => !primaryLabels.includes(field.label))
                const renderField = (field: (typeof summary.execution)[number]) => (
                  // Execution fields can carry a path (the remote manifest a task
                  // was built from). Rendering only `value` showed "—" for those.
                  <Field
                    key={field.label}
                    label={field.label}
                    value={field.path ? <PathText path={field.path} copyable /> : (field.value ?? '—')}
                  />
                )
                return (
                  <>
                    <FieldGrid cols={3}>{primary.map(renderField)}</FieldGrid>
                    {rest.length > 0 && (
                      <details className="group mt-3 border-t border-border pt-3">
                        <summary className="cursor-pointer list-none text-[13px] text-text-muted focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[var(--color-brand)]/30">
                          <span className="inline-flex items-center gap-1.5">
                            更多 {rest.length} 项
                            <span className="transition-transform group-open:rotate-180">▾</span>
                          </span>
                        </summary>
                        <div className="mt-3">
                          <FieldGrid cols={3}>{rest.map(renderField)}</FieldGrid>
                        </div>
                      </details>
                    )}
                  </>
                )
              })()}
              {summary.execution.some((field) => field.expandableSelection) && (
                <InlineSelectionPanel taskId={id} total={task.selection_path_count ?? 0} />
              )}
            </div>
          </details>
        </>
      )}


      {showScheduleCard && (
        <div className="rounded-[var(--radius-card)] border border-border bg-card px-[18px] py-[16px] shadow-[var(--shadow-card)]">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex items-center gap-2">
              <span className="text-[14px] font-semibold text-text">执行策略</span>
              {task.schedule
                ? <span className="rounded-[var(--radius-control)] bg-warn-bg px-1.5 py-0.5 text-[12px] font-semibold text-warn">定时</span>
                : <span className="rounded-[var(--radius-control)] bg-surface-sub px-1.5 py-0.5 text-[12px] font-semibold text-text-muted">手动</span>}
            </div>
            {!readonly && canEditLanding && scheduleEditing ? (
              <div className="flex flex-wrap items-center gap-2">
                <input
                  value={scheduleDraft}
                  onChange={(e) => setScheduleDraft(e.target.value)}
                  onBlur={() => setScheduleDraftTouched(true)}
                  placeholder="0 2 * * *"
                  aria-label="Cron 表达式"
                  aria-invalid={Boolean(scheduleDraftError)}
                  className={`w-[180px] rounded-[var(--radius-control)] border px-2 py-1 font-mono text-[13px] ${scheduleDraftError ? 'border-failed bg-danger-bg' : 'border-border-strong'}`}
                />
                <button
                  type="button"
                  onClick={saveSchedule}
                  disabled={savingSchedule || Boolean(scheduleDraftError)}
                  className="rounded-[var(--radius-control)] bg-brand px-3 py-1 text-[13px] text-card disabled:opacity-50"
                >
                  {savingSchedule ? '保存中…' : '保存'}
                </button>
                <button
                  type="button"
                  onClick={() => { setScheduleEditing(false); setScheduleDraft(task.schedule || ''); setScheduleDraftTouched(false) }}
                  className="rounded-[var(--radius-control)] border border-border-strong px-3 py-1 text-[13px] text-text-sub"
                >
                  取消
                </button>
              </div>
            ) : (
              <div className="flex items-center gap-2">
                {task.schedule && (
                  <button
                    type="button"
                    disabled={readonly || !canEditLanding || savingSchedule}
                    onClick={() => setScheduleEditing(true)}
                    className="rounded-[var(--radius-control)] border border-border-strong px-3 py-1 text-[13px] text-text-sub disabled:opacity-50"
                  >
                    修改频率
                  </button>
                )}
                {task.schedule ? (
                  <button
                    type="button"
                    disabled={readonly || !canEditLanding || savingSchedule}
                    onClick={disableSchedule}
                    className="rounded-[var(--radius-control)] border border-danger-border px-3 py-1 text-[13px] text-danger-text disabled:opacity-50"
                  >
                    关闭定时
                  </button>
                ) : (
                  // A manual task has no frequency to show, but it must still be
                  // possible to arm one later. Keep it as a quiet link so the
                  // card stays minimal.
                  <button
                    type="button"
                    disabled={readonly || !canEditLanding || savingSchedule}
                    onClick={enableSchedule}
                    className="text-[13px] text-brand hover:underline disabled:opacity-50"
                  >
                    开启定时
                  </button>
                )}
              </div>
            )}
          </div>

          {scheduleEditing && scheduleDraftError && (
            <p role="alert" className="mt-2 text-[13px] text-danger-text">{scheduleDraftError}</p>
          )}

          {/* Only a scheduled task has a frequency and a next occurrence. For a
              manual task the 手动 badge above already says everything, so the
              rows are omitted rather than rendered with placeholder text. */}
          {task.schedule && (
            <dl className="mt-3 space-y-1.5 text-[13px]">
              <div className="flex items-baseline gap-2">
                <dt className="w-[92px] shrink-0 text-text-muted">执行频率</dt>
                <dd className="min-w-0 break-all font-medium text-text-body">
                  <span className="font-mono">{task.schedule}</span>
                  {scheduleLabels[task.schedule] ? <span className="ml-2 text-text-muted">（{scheduleLabels[task.schedule]}）</span> : null}
                  <span className="ml-2 text-[12px] font-normal text-text-muted">Asia/Shanghai 时区</span>
                </dd>
              </div>
              <div className="flex items-baseline gap-2">
                <dt className="w-[92px] shrink-0 text-text-muted">下次执行</dt>
                <dd className="min-w-0 font-medium text-text-body">{task.next_run_at ? fmtTime(task.next_run_at) : '计算中…'}</dd>
              </div>
            </dl>
          )}

          {/* Show history while a schedule is armed (even with no runs yet, so
              a freshly created task says 暂无执行记录), and keep showing it
              after the schedule is switched off, which clears the expression
              but leaves the executions. */}
          {(Boolean(task.schedule) || hasRunHistory) && (
            <div className="mt-3 border-t border-surface-sub pt-3">
              <div className="flex items-center justify-between gap-2">
                <div className="flex items-baseline gap-2">
                  <span className="text-[13px] font-semibold text-text">执行记录</span>
                  {runTotal > 0 && <span className="text-[12px] text-text-muted">共 {runTotal} 次</span>}
                </div>
                {runTotal > 1 && (
                  <button
                    type="button"
                    onClick={() => setRunsExpanded((v) => !v)}
                    aria-expanded={runsExpanded}
                    className="rounded-[var(--radius-control)] border border-border-strong px-2.5 py-1 text-[13px] text-text-sub hover:border-text-hint hover:text-brand"
                  >
                    {runsExpanded ? '收起' : '查看全部'}
                  </button>
                )}
              </div>

              {/* Collapsed: just the newest run, which is all most visits need. */}
              {!runsExpanded && (
                latestRun
                  ? <div className="mt-2"><RunRow run={latestRun} label={runTotal > 1 ? '最新一次' : '最近一次'} /></div>
                  : <p className="mt-1.5 text-[13px] text-text-muted">暂无执行记录</p>
              )}

              {/* Expanded: the full history, paged rather than capped. */}
              {runsExpanded && (
                <div className="mt-2 space-y-2">
                  {runsQuery.isLoading ? (
                    <p className="text-[13px] text-text-muted">加载中…</p>
                  ) : runsQuery.error ? (
                    <p className="text-[13px] text-danger-text">加载失败：{(runsQuery.error as Error).message}</p>
                  ) : (
                    <>
                      <ul className="space-y-1.5">
                        {(runsQuery.data?.items ?? []).map((run) => (
                          <li key={`${run.run_number}-${run.started_at ?? 'unknown'}`}>
                            <RunRow run={run} label={runLabel(run.run_number, runTotal)} />
                          </li>
                        ))}
                      </ul>
                      {runTotal > RUNS_PAGE_SIZE && (
                        <div className="flex items-center justify-end gap-2 pt-1">
                          <span className="text-[12px] text-text-muted">
                            第 {runsPage} / {Math.max(1, Math.ceil(runTotal / RUNS_PAGE_SIZE))} 页
                          </span>
                          <button
                            type="button"
                            disabled={runsPage <= 1}
                            onClick={() => setRunsPage((p) => Math.max(1, p - 1))}
                            className="rounded-[var(--radius-control)] border border-border-strong px-2 py-0.5 text-[12px] text-text-sub disabled:opacity-40"
                          >
                            上一页
                          </button>
                          <button
                            type="button"
                            disabled={runsPage >= Math.ceil(runTotal / RUNS_PAGE_SIZE)}
                            onClick={() => setRunsPage((p) => p + 1)}
                            className="rounded-[var(--radius-control)] border border-border-strong px-2 py-0.5 text-[12px] text-text-sub disabled:opacity-40"
                          >
                            下一页
                          </button>
                        </div>
                      )}
                    </>
                  )}
                </div>
              )}
            </div>
          )}
        </div>
      )}

      {manifestVisible && (
        <div className="rounded-[var(--radius-card)] border border-border bg-card px-[18px] py-[16px] shadow-[var(--shadow-card)]">
          <div className="flex items-center justify-between gap-3">
            <div className="text-[14px] font-semibold text-text">清单信息</div>
            {canReuploadManifest && (
              <button
                type="button"
                disabled={uploadingManifest}
                onClick={() => manifestFileInputRef.current?.click()}
                className="rounded-[var(--radius-card)] border border-border-strong bg-card px-3 py-1 text-[13px] font-medium text-brand hover:border-brand-border disabled:opacity-50"
              >
                {uploadingManifest ? '上传中…' : '重新上传清单'}
              </button>
            )}
          </div>
          {/* Re-uploading replaces the archive and re-imports the task, so it
              asks first. The input stays mounted to keep the click target
              stable; resetting its value lets the same file be picked again. */}
          <input
            ref={manifestFileInputRef}
            type="file"
            accept=".txt,.lst,.csv"
            className="hidden"
            onChange={(e) => {
              const file = e.target.files?.[0]
              e.target.value = ''
              if (!file) return
              void confirmDialog({
                title: '重新上传清单',
                message: `将用 ${file.name} 重新导入本任务的清单，已有的分片会作废并按新清单重新切分。确认继续？`,
                tone: 'warning',
                confirmText: '上传',
              }).then((ok) => {
                if (ok) return runReuploadManifest(file)
              })
            }}
          />
          <dl className="mt-3 grid grid-cols-2 gap-x-6 gap-y-2.5 sm:grid-cols-3 lg:grid-cols-4">
            {manifestInfoRows.map(([label, value]) => (
              <div key={label} className="min-w-0">
                <dt className="text-[12px] font-medium tracking-wide text-text-muted">{label}</dt>
                <dd className="mt-0.5 break-all text-[14px] font-semibold text-text">{value}</dd>
              </div>
            ))}
          </dl>
          {canReuploadManifest && !uploadingManifest && (
            <p className="mt-3 text-[13px] text-warn">
              清单归档失败，本地副本已删除。点右上角「重新上传清单」恢复，任务会按新清单重新导入。
            </p>
          )}
        </div>
      )}

      {destFilesKind && !defaultDestinationHidden && (
        <DestPathList
          taskId={id}
          destinationFs={task.destination_fs}
          singleSourceFs={destFilesKind === 'single' ? task.source_fs : undefined}
          total={destFilesKind === 'file_list' ? inlineFilterPathCount : undefined}
          shareToken={shareToken}
        />
      )}

      {isInsight && !isManifestInsight && (
        <div className="rounded-[var(--radius-card)] border border-border bg-card p-[18px] shadow-[var(--shadow-card)]">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <h2 className="text-[14px] font-semibold text-text">统计结果</h2>
            <div className="flex flex-wrap items-center gap-2">
              <select
                value={insightRunAt || ''}
                onChange={(e) => { setInsightRunAt(e.target.value || undefined); setInsightPage(1) }}
                className="h-[30px] rounded-[var(--radius-card)] border border-border-strong bg-card px-2 text-[13px] text-text-sub"
              >
                <option value="">最新一次</option>
                {(insightHistory?.runs ?? []).map((run) => (
                  <option key={run.run_at} value={run.run_at}>
                    {fmtTime(run.run_at)} · {fmtCount(run.snapshot_count)} 条
                  </option>
                ))}
              </select>
              <span className="text-[12px] text-text-muted">
                共 {fmtCount(insightHistory?.total ?? 0)} 条
              </span>
            </div>
          </div>
          <div className="dm-table-scroll mt-3">
            <table className="dm-data-table dm-table-insight text-left">
              <thead>
                <tr className="bg-surface-sub text-[12px] font-semibold uppercase tracking-wide text-text-muted">
                  <th className="dm-pin-1 px-3.5 py-2.5">目录路径</th>
                  <th className="dm-pin-2 px-3.5 py-2.5">容量</th>
                  <th className="px-3.5 py-2.5">文件数</th>
                </tr>
              </thead>
              <tbody>
                {(insightHistory?.items ?? []).length === 0 ? (
                  <tr><td colSpan={3} className="px-3 py-8 text-center text-[14px] text-text-muted">暂无统计结果</td></tr>
                ) : (insightHistory?.items ?? []).map((snapshot) => (
                  <tr key={snapshot.id} className="border-b border-border text-[13px] text-text-body">
                    <td className="dm-pin-1 px-3.5 py-2.5 break-all font-mono text-[13px]">{snapshot.path_prefix || '/'}</td>
                    <td className="dm-pin-2 px-3.5 py-2.5 font-medium">{fmtBytes(snapshot.bytes_done)}</td>
                    <td className="px-3.5 py-2.5 tabular-nums">{fmtCount(snapshot.files_done)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div className="mt-3 flex flex-wrap items-center justify-between gap-2">
            <Pager
              page={insightHistory?.page ?? insightPage}
              totalPages={Math.max(1, Math.ceil((insightHistory?.total ?? 0) / (insightHistory?.size ?? insightSize)))}
              start={Math.min((insightHistory?.page ?? insightPage), Math.max(1, Math.ceil((insightHistory?.total ?? 0) / (insightHistory?.size ?? insightSize)))) ? ((insightHistory?.page ?? insightPage) - 1) * (insightHistory?.size ?? insightSize) + 1 : 0}
              end={Math.min((insightHistory?.page ?? insightPage) * (insightHistory?.size ?? insightSize), insightHistory?.total ?? 0)}
              total={insightHistory?.total ?? 0}
              onPage={setInsightPage}
            />
            <div className="flex items-center gap-1.5 text-[12px] text-text-muted">
              每页
              <select
                value={insightSize}
                onChange={(e) => { setInsightSize(Number(e.target.value)); setInsightPage(1) }}
                className="h-[26px] rounded-[var(--radius-control)] border border-border-strong bg-card px-1.5 text-[13px] text-text-sub"
              >
                {[10, 20, 50, 100].map((size) => <option key={size} value={size}>{size} 条</option>)}
              </select>
            </div>
          </div>
        </div>
      )}

      {!isManifestInsight && <div ref={shardSection} className="scroll-mt-4 overflow-hidden rounded-[var(--radius-card)] border border-border bg-card shadow-[var(--shadow-card)]">
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border px-[18px] py-3.5">
          <h2 className="text-[14px] font-semibold text-text">Shard 列表</h2>
          <div className="flex flex-wrap items-center gap-2">
            <div className="flex items-center gap-1.5 rounded-[var(--radius-card)] border border-border-strong bg-card px-3 py-1.5">
              <input value={shardPath} onChange={(e) => { setShardPath(e.target.value); setShardPage(1) }} placeholder="搜索 Shard ID / 路径..." className="w-[190px] bg-transparent text-[14px] text-text outline-none placeholder:text-text-muted" />
            </div>
            <RefreshButton onClick={refreshShards} />
          </div>
        </div>
        <div className="dm-table-scroll dm-shards-scroll">
          <table className="dm-data-table dm-table-shards text-left">
            <thead>
              <tr className="bg-surface-sub text-[12px] font-semibold uppercase tracking-wide text-text-muted">
                <th className="dm-pin-1 w-[28px] px-3.5 py-2.5"></th>
                <th className="dm-pin-2 px-3.5 py-2.5">Shard ID</th>
                <th className="px-3.5 py-2.5">路径</th>
                <th className="px-3.5 py-2.5">
                  <FilterPopover variant="header" label="工作节点" options={workerFilterOptions} activeValues={shardWorker ? [shardWorker] : []} onChange={(values) => { setShardWorker(values[values.length - 1] || ''); setShardPage(1) }} single />
                </th>
                <th className="px-3.5 py-2.5">
                  <FilterPopover variant="header" label="状态" options={SHARD_STATUS_OPTIONS} activeValues={shardStatus ? [shardStatus] : []} onChange={(values) => { setShardStatus(values[values.length - 1] || ''); setShardPage(1) }} single />
                </th>
                {isInsight && !isManifestInsight ? (
                  <>
                    <th className="px-3.5 py-2.5">速度</th>
                    <th className="px-3.5 py-2.5">容量 / 文件数</th>
                  </>
                ) : (
                  <>
                    <th className="min-w-[150px] px-3.5 py-2.5">进度</th>
                    <th className="px-3.5 py-2.5">速度</th>
                    <th className="px-3.5 py-2.5">容量 / 文件数</th>
                    <th className="px-3.5 py-2.5">操作</th>
                  </>
                )}
              </tr>
            </thead>
            <tbody>
              {shardsLoading && shards.length === 0 ? (
                <tr><td colSpan={isInsight && !isManifestInsight ? 7 : 9} className="px-3 py-8 text-center text-[14px] text-text-muted">加载分片中…</td></tr>
              ) : shardsError && shards.length === 0 ? (
                <tr><td colSpan={isInsight && !isManifestInsight ? 7 : 9} className="px-3 py-8 text-center text-[14px] text-failed">分片加载失败，请稍后重试</td></tr>
              ) : shards.length === 0 ? (
                <tr><td colSpan={isInsight && !isManifestInsight ? 7 : 9} className="px-3 py-8 text-center text-[14px] text-text-muted">暂无分片数据</td></tr>
              ) : shards.map((s) => {
                const error = shardErrorText(s)
                const failed = ['failed', 'interrupted'].includes(s.status)
                const expanded = expandedShard === s.id
                const logExpanded = expandedShardLog === s.id
                return (
                  <Fragment key={s.id}>
                    <tr
                      onClick={() => setExpandedShard(expanded ? null : s.id)}
                      className={cn('cursor-pointer border-b border-border text-[13px] text-text-body', expanded ? 'bg-surface-sub' : 'hover:bg-surface-sub', failed && error && 'hover:bg-danger-bg')}
                    >
                      <td className="dm-pin-1 px-3.5 py-2.5 text-center">
                        <button type="button" aria-label={`展开 ${s.id}`} onClick={(e) => { e.stopPropagation(); setExpandedShard(expanded ? null : s.id) }} className="text-text-muted hover:text-text-sub">
                          <svg width="12" height="12" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" className={cn('transition-transform', expanded && 'rotate-90')}><polyline points="9 18 15 12 9 6" /></svg>
                        </button>
                      </td>
                      <td className="dm-pin-2 px-3.5 py-2.5 font-mono text-[13px] text-brand">{s.id}</td>
                      <td className="max-w-[340px] px-3.5 py-2.5">
                        <div className="flex flex-col gap-0.5">
                          <div className="flex items-center gap-1.5">
                            {!isInsight && <span className="shrink-0 rounded-[var(--radius-control)] bg-surface-sub px-1 py-0.5 text-[11px] font-medium text-text-muted">源</span>}
                            <span title={s.full_path || s.path_prefix} className="break-all font-mono text-[13px]">{s.full_path || s.path_prefix || '—'}</span>
                          </div>
                          {!isInsight && s.dest_full_path && (
                            <div className="flex items-center gap-1.5">
                              <span className="shrink-0 rounded-[var(--radius-control)] bg-surface-sub px-1 py-0.5 text-[11px] font-medium text-text-muted">目标</span>
                              <span title={s.dest_full_path} className="break-all font-mono text-[13px]">{s.dest_full_path}</span>
                            </div>
                          )}
                        </div>
                        {s.manifest_path && (
                          <div className="mt-0.5 flex items-center gap-1 text-[12px] text-text-sub">
                            <FileTextIcon size={12} className="shrink-0" />
                            <span title={s.manifest_path} className="truncate">{s.manifest_path}</span>
                          </div>
                        )}
                      </td>
                      <td className="px-3.5 py-2.5">
                        {s.worker_id ? (
                          <div className="flex items-center gap-2">
                            <Link to={`/workers/${s.worker_id}`} className="font-mono text-[13px] text-brand hover:underline">{s.worker_id}</Link>
                            {(() => {
                              const worker = shardData?.workers?.find((w: { id: string; region?: string }) => w.id === s.worker_id)
                              const regionCode = worker?.region
                              const regionName = regionCode ? regionMap.get(regionCode) : undefined
                              return regionName ? (
                                <span className="text-[11px] text-text-muted">{regionName}</span>
                              ) : regionCode ? (
                                <span className="text-[11px] text-text-muted">{regionCode}</span>
                              ) : null
                            })()}
                          </div>
                        ) : '—'}
                      </td>
                      <td className="px-3.5 py-2.5">
                        <StatusBadge tone={shardTone(s.status)} pulsing={['running', 'dispatched', 'assigned', 'succeeded'].includes(s.status)}>
                          {SHARD_STATUS_LABEL[s.status] || s.status}
                        </StatusBadge>
                        {s.retries > 0 && (
                          <span className="mt-1 block text-[11px] text-text-muted">
                            {s.status === 'pending' && s.next_retry_at
                              ? `第 ${s.retries} 次自动重试 · 最早 ${fmtTime(s.next_retry_at)}`
                              : `已自动重试 ${s.retries} 次`}
                          </span>
                        )}
                        {s.status === 'pending' && error && (
                          <span className="mt-1 block max-w-[280px] break-words text-[11px] leading-snug text-warn">{error}</span>
                        )}
                      </td>
                      {isInsight && !isManifestInsight ? (
                        <>
                          <td className="px-3.5 py-2.5">
                            <span className={cn('inline-flex items-baseline gap-1 font-mono text-[13px] font-semibold', shardFileSpeed(s) > 0 ? 'text-teal' : 'text-text-muted')}>
                              {['succeeded', 'failed', 'interrupted', 'canceled'].includes(s.status) && shardFileSpeed(s) > 0 && <span className="text-[11px] font-normal text-text-muted">平均</span>}
                              {shardFileSpeed(s) > 0 ? fmtFileSpeed(shardFileSpeed(s)) : '—'}
                            </span>
                          </td>
                          <td className="px-3.5 py-2.5 text-[13px] tabular-nums text-text-body">
                            {shardBytesTotal(s) > 0 ? fmtBytes(shardBytesTotal(s)) : '—'} / {shardFilesTotal(s) > 0 ? `${Number(shardFilesTotal(s)).toLocaleString('zh-CN')} 文件` : '—'}
                          </td>
                        </>
                      ) : (
                          <>
                            <td className="px-3.5 py-2.5"><ShardProg s={s} /></td>
                            <td className="px-3.5 py-2.5">
                              <span className={cn('inline-flex items-baseline gap-1 font-mono text-[13px] font-semibold', shardSpeed(s) > 0 ? 'text-teal' : 'text-text-muted')}>
                                {['succeeded', 'failed', 'interrupted', 'canceled'].includes(s.status) && shardSpeed(s) > 0 && <span className="text-[11px] font-normal text-text-muted">平均</span>}
                                {shardSpeed(s) > 0 ? fmtSpeed(shardSpeed(s)) : '—'}
                              </span>
                            </td>
                          <td className="px-3.5 py-2.5 text-[13px] tabular-nums text-text-body">
                            {shardBytesTotal(s) > 0 ? fmtBytes(shardBytesTotal(s)) : '—'} / {shardFilesTotal(s) > 0 ? `${Number(shardFilesTotal(s)).toLocaleString('zh-CN')} 文件` : '—'}
                          </td>
                          <td className="px-3.5 py-2.5">
                            {failed && error ? (
                              <span className="inline-flex items-center gap-2">
                                <button type="button" onClick={(e) => { e.stopPropagation(); setExpandedShard(expanded ? null : s.id) }} className="inline-flex h-7 w-[52px] items-center justify-center rounded-[var(--radius-control)] border border-danger-border bg-danger-bg text-[12px] font-semibold text-failed hover:border-danger-border">错误</button>
                                <button type="button" onClick={(e) => { e.stopPropagation(); setExpandedShardLog(logExpanded ? null : s.id) }} className="inline-flex h-7 w-[52px] items-center justify-center rounded-[var(--radius-control)] border border-border-strong bg-card text-[12px] text-text-sub hover:border-text-muted hover:text-brand">日志</button>
                                {!readonly && canRetry && !['canceled', 'canceling'].includes(task.status) && (
                                  <button type="button" onClick={(e) => { e.stopPropagation(); runRetry(s.id) }} className="inline-flex h-7 w-[52px] items-center justify-center rounded-[var(--radius-control)] border border-border-strong bg-card text-[12px] text-text-sub hover:border-text-muted hover:text-brand">重试</button>
                                )}
                              </span>
                            ) : (
                              <button type="button" onClick={(e) => { e.stopPropagation(); setExpandedShardLog(logExpanded ? null : s.id) }} className="inline-flex h-7 w-[52px] items-center justify-center rounded-[var(--radius-control)] border border-border-strong bg-card text-[12px] text-text-sub hover:border-text-muted hover:text-brand">日志</button>
                            )}
                          </td>
                        </>
                      )}
                    </tr>
                    {expanded && (
                      <ShardDetailRow
                        s={s}
                        resolution={isAdmin() && !readonly && !shareParam && s.rcd_resolution_eligible && s.attempt_id &&
                          <RCDResolutionForm key={JSON.stringify([s.attempt_id, s.assignment_version, s.scheduler_epoch, task.status, task.manifest_state])}
                            shard={s} task={task} refresh={refresh} />}
                        error={error}
                        taskId={id}
                        span={isInsight && !isManifestInsight ? 7 : 9}
                        isInsight={isInsight && !isManifestInsight}
                        shareToken={shareToken}
                      />
                    )}
                    {logExpanded && (
                      <ShardLogRow shardId={s.id} initialAttemptId={s.attempt_id} span={isInsight && !isManifestInsight ? 7 : 9} shareToken={shareToken} />
                    )}
                  </Fragment>
                )
              })}
            </tbody>
          </table>
        </div>
        <Pager
          page={safeShardPage}
          totalPages={shardTotalPages}
          start={(safeShardPage - 1) * shardSize + 1}
          end={Math.min(safeShardPage * shardSize, totalShards)}
          total={totalShards}
          onPage={setShardPage}
          trailing={
            <select value={shardSize} onChange={(e) => { setShardSize(Number(e.target.value)); setShardPage(1) }} className="h-[26px] rounded-[var(--radius-control)] border border-border-strong bg-card px-1.5 text-[13px] text-text-sub">
              {[10, 20, 50, 100].map((s) => <option key={s} value={s}>{s} 条/页</option>)}
            </select>
          }
        />
      </div>}

      {isInsight && !isManifestInsight && <InsightTrendChart runs={insightHistory?.runs} loading={insightHistoryLoading} />}
    </div>
  )
}

// InlineSelectionPanel shows a pasted candidate list on demand.
//
// The list is never part of the task payload: a 200k-line paste is megabytes, and
// the page would pay for it on every poll (this page refetches every 2s while the
// task runs). One page is fetched per click, so a huge list costs nothing until
// someone actually looks.
function InlineSelectionPanel({ taskId, total }: { taskId: string; total: number }) {
  const [open, setOpen] = useState(false)
  const [items, setItems] = useState<string[]>([])
  const [loadedTotal, setLoadedTotal] = useState(total)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')

  const load = async (page: number) => {
    setLoading(true)
    setError('')
    try {
      const res = await getInsightSelection(taskId, page)
      setLoadedTotal(res.total)
      setItems((prev) => (page === 1 ? res.items : [...prev, ...res.items]))
    } catch (e) {
      setError((e as Error).message || '加载失败')
    } finally {
      setLoading(false)
    }
  }

  return (
    <div className="mt-4 border-t border-border pt-3">
      <button
        type="button"
        onClick={() => {
          const next = !open
          setOpen(next)
          if (next && items.length === 0) void load(1)
        }}
        className="text-[13px] font-medium text-brand hover:underline"
      >
        {open ? '收起粘贴的清单' : `展开查看粘贴的清单（${fmtCount(loadedTotal)} 条）`}
      </button>
      {open && (
        <div className="mt-2">
          {error && <div className="text-[12px] text-failed">{error}</div>}
          <div className="max-h-[280px] overflow-auto rounded-[var(--radius-control)] border border-border-strong bg-surface-sub p-2">
            {items.map((path, index) => (
              <div key={`${index}-${path}`} className="font-mono text-[12px] leading-5 text-text-body">
                {path}
              </div>
            ))}
            {items.length === 0 && !loading && !error && (
              <div className="text-[12px] text-text-muted">没有记录</div>
            )}
          </div>
          {items.length < loadedTotal && (
            <button
              type="button"
              disabled={loading}
              onClick={() => void load(Math.floor(items.length / 200) + 1)}
              className="mt-2 text-[13px] font-medium text-brand hover:underline disabled:opacity-50"
            >
              {loading ? '加载中…' : `继续加载（已显示 ${fmtCount(items.length)} / ${fmtCount(loadedTotal)}）`}
            </button>
          )}
        </div>
      )}
    </div>
  )
}

function taskProgressDetail(task: Task, isInsight?: boolean) {
  if (task.status === 'canceling') return '等待工作节点确认…'
  // Manifest insight tasks (export/diff) have no shards, so the shard branch below
  // would answer "扫描数据中…" for the entire run -- including the attribute pass,
  // which is the longest part (9.18M files ≈ 12.8 min, 100M ≈ 2.3 h). Say which
  // stage it is in, and how much work that stage has to cover.
  if (isInsight && task.insight_kind && task.insight_kind !== 'capacity') return manifestProgressDetail(task)
  if (!task.shards_total) return task.status === 'importing' ? '导入清单中…' : '扫描数据中…'
  if (isInsight) {
    return `${task.shards_done || 0}/${task.shards_total} 分片 · ${fmtBytes(task.shard_bytes_done || 0)} 容量 · ${Number(task.shard_files_done || 0).toLocaleString('zh-CN')} 文件`
  }
  return `${task.shards_done || 0}/${task.shards_total} 分片 · ${fmtBytes(task.shard_bytes_done || 0)}`
}

// manifestProgressDetail describes where an export/diff manifest task is.
//
// There is no per-file progress to show: the attribute pass reports only once, at
// the end, and adding a real counter needs a new Agent→Server event (which forces
// a Server-first rollout). Until then the honest answer is the stage, the size of
// the job, and how long it has been running -- not a percentage derived from
// nothing.
//
// Two lines, not one: 「已处理 250 / 共 1,000 个文件 · 生成属性中 · 已用 1 分 30 秒」
// puts three different facts behind the same separator and the eye has to parse it.
// Line 1 is the work, line 2 is the stage and the clock.
export function manifestProgressDetail(task: Task) {
  const total = Number(task.source_lines ?? 0)
  // The listing stage does not know the total yet, so only the attribute stage can
  // state it. file_list selections never go through listing, so their total is 0
  // until the pass finishes -- the stage name has to carry the message alone.
  const totalText = total > 0 ? `共 ${total.toLocaleString('zh-CN')} 个文件` : ''
  const startedAt = (() => {
    switch (task.insight_stage) {
      case 'attributing':
        return task.attrs_started_at ?? task.source_started_at
      case 'listing':
        return task.source_started_at
      default:
        return task.started_at ?? task.source_started_at
    }
  })()
  // Stop the clock at completion: a finished task must not keep counting up.
  const finishedAt = task.completed_at ?? task.attrs_completed_at ?? task.source_completed_at
  const ended = task.status === 'completed' || task.status === 'failed' || task.status === 'canceled'
  const until = ended && finishedAt ? Date.parse(finishedAt) : Date.now()
  const elapsed = startedAt ? fmtDuration(until - Date.parse(startedAt)) : ''
  // Once the Server can compute a percentage, show the counters it came from
  // rather than a bare total.
  const done = Number(task.attrs_rows_done ?? 0)
  const work = done > 0
    ? `${total > 0 ? `已处理 ${done.toLocaleString('zh-CN')} / ` : `已处理 ${done.toLocaleString('zh-CN')}`}${total > 0 ? total.toLocaleString('zh-CN') : ''}`
    : totalText
  const label = (() => {
    switch (task.insight_stage) {
      case 'listing':
        return '扫描数据中…'
      case 'attributing':
        return '生成属性中…'
      case 'sorting':
        return '整理结果中…'
      case 'comparing':
        return '对比两侧清单中…'
      case 'completed':
        return '已完成'
      case 'failed':
        return '已失败'
      case 'canceled':
        return '已取消'
      case 'canceling':
        return '正在取消…'
      default:
        // `insight_stage` is omitted for some responses, so the mapped task
        // status is the reliable signal for a finished task.
        if (task.status === 'completed') return '已完成'
        if (task.status === 'failed') return '已失败'
        return '处理中…'
    }
  })()
  const timeline = [label.replace(/…$/, ''), elapsed ? `已用 ${elapsed}` : ''].filter(Boolean).join(' · ')
  return work ? `${work}\n${timeline}` : timeline
}

function priorityLabel(value: number | undefined, bulk = false) {
  if (value === 2) return '紧急'
  if (value === 1) return '高'
  if (value === -1) return '低'
  if (value === 0 && bulk) return '普通'
  return '默认'
}
