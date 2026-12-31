import { RemoteIcon } from '@/components/layout/icons'
import { ListStateRow } from '@/components/shared/ListState'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { useState } from 'react'
import { Link } from 'react-router-dom'
import { listRemotes, deleteRemote } from '@/api/remotes'
import { listRegions } from '@/api/regions'
import type { Remote } from '@/api/types'
import { toast } from '@/components/shared/Toast'
import { Pager } from '@/components/shared/Pager'
import { RefreshButton } from '@/components/shared/RefreshButton'
import { confirmDialog } from '@/components/shared/ConfirmDialog'
import { RemoteSyncStatus } from '@/components/shared/RemoteSyncStatus'

const SENSITIVE = new Set(['key_pem', 'secret_access_key', 'pass'])
const HIDDEN = new Set(['dm_region', 'sftp_enabled', 'dm_key_file'])

const REMOTE_TYPE_META: Record<string, string> = {
  local: 'bg-surface-sub text-text-sub',
  s3: 'bg-warn-bg text-warn',
}

// 类型展示名：local 呈现为「文件系统」。
const REMOTE_TYPE_LABEL: Record<string, string> = {
  local: '文件系统',
  s3: 'S3',
}

function maskedParamLines(params: Record<string, string>) {
  return Object.entries(params || {})
    .filter(([k]) => !HIDDEN.has(k))
    .map(([k, v]) => `${k}=${SENSITIVE.has(k) ? '***' : v}`)
}

// StackedCell mirrors the two-line treatment the task list uses for source and
// destination paths: an optional short headline that stays on one line, plus a
// detail line clamped to two lines. Long values (a dozen whitelisted users, an
// alias pair, a parameter dump) previously either stretched the whole table or
// were hard-truncated mid-token; clamping keeps every row the same height while
// the title attribute still exposes the full value on hover.
//
// The detail line reserves two lines' height so a row holding one short value
// and a row holding a long one line up instead of jittering between heights.
function StackedCell({ headline, detail, detailTitle, mono = true, muted }: {
  headline?: React.ReactNode
  detail: string
  detailTitle?: string
  mono?: boolean
  muted?: boolean
}) {
  if (!detail) return <span className="text-[13px] text-text-muted">—</span>
  return (
    <div className="flex min-w-0 flex-col gap-1">
      {headline ? (
        <span className="flex min-w-0 items-center gap-1.5 text-[13px] text-text-sub">{headline}</span>
      ) : null}
      <span
        title={detailTitle ?? detail}
        className={`line-clamp-2 min-h-[40px] whitespace-normal break-all text-[12.5px] leading-5 ${mono ? 'font-mono' : ''} ${muted ? 'text-text-muted' : 'text-text-sub'}`}
        style={{ display: '-webkit-box', WebkitBoxOrient: 'vertical', WebkitLineClamp: 2 }}
      >
        {detail}
      </span>
    </div>
  )
}

// UserListCell renders the whitelist one username per line so each entry is
// individually readable, unlike the previous 、-joined run-on string where a
// How many names fit on the second line before the rest collapse into an
// ellipsis. Two lines fixed: the count on top, the names below. A remote with
// fifty users still occupies exactly the height of two lines, and the column
// keeps its fixed width because the names line truncates.
const USERS_INLINE = 2

function UserListCell({ users }: { users: string[] }) {
  const inline = users.slice(0, USERS_INLINE)
  const hidden = users.length - inline.length
  // The tooltip carries the whole list, one name per line, and opens from the
  // count as well as the names so hovering "5 个用户" is enough.
  const fullList = `${users.length} 个用户\n${users.join('\n')}`
  return (
    <div className="flex min-w-0 flex-col gap-1" title={fullList}>
      {/* Same badge as the mount-point count in the 参数 column, so the two
          count-over-detail cells read as one pattern. */}
      <span className="flex min-w-0 items-center gap-1.5 text-[13px] text-text-sub">
        <span className="rounded-[var(--radius-control)] bg-surface-sub px-1.5 py-0.5 text-[12px] font-medium tabular-nums">{users.length} 个用户</span>
      </span>
      {/* truncate keeps this to one line; the height matches the 参数 cell,
          which reserves the same slot, so the two cells line up even when one
          carries a badge and the other does not. */}
      <span className="block min-h-[20px] truncate font-mono text-[12.5px] leading-5 text-text-muted">
        {inline.join(', ')}
        {hidden > 0 ? ', …' : ''}
      </span>
    </div>
  )
}

export function RemotesPage() {
  const queryClient = useQueryClient()
  const [page, setPage] = useState(1)
  const [size] = useState(10)
  const { data, isLoading, isError } = useQuery({
    queryKey: ['remotes', page, size],
    queryFn: () => listRemotes(page, size),
    refetchInterval: (query) => {
      const hasRunningSync = query.state.data?.items.some((r) => r.sync?.status === 'running')
      return hasRunningSync ? 3000 : false
    },
  })
  const { data: regionsData } = useQuery({ queryKey: ['regions'], queryFn: listRegions })
  const regions = regionsData?.items ?? []

  async function refresh() {
    await Promise.all([
      queryClient.invalidateQueries({ queryKey: ['remotes'] }),
      queryClient.invalidateQueries({ queryKey: ['regions'] }),
    ])
  }

  async function remove(r: Remote) {
    if (!(await confirmDialog({ title: '删除远端', message: '确认删除该远端？工作节点上的对应配置也会被移除。', tone: 'danger', confirmText: '删除' }))) return
    try {
      await deleteRemote(r.id)
      toast('远端已删除', 'success')
      await queryClient.invalidateQueries({ queryKey: ['remotes'] })
    } catch (e) {
      toast(`删除失败: ${(e as Error).message}`, 'error')
    }
  }

  const remotes = data?.items ?? []
  const total = data?.total ?? 0
  const totalPages = Math.max(1, Math.ceil(total / size))

  return (
    <div>
      <div className="mb-5 flex flex-wrap items-end gap-3">
        <h1 className="shrink-0 whitespace-nowrap font-serif text-[22px] font-semibold leading-7 tracking-tight text-text">远端管理</h1>
        <span className="order-3 w-full text-[13px] text-text-muted lg:order-none lg:w-auto">配置 rclone 远端，保存后后台同步到在线工作节点</span>
        <div className="ml-auto flex shrink-0 items-center gap-2 whitespace-nowrap">
          <RefreshButton onClick={refresh} />
          <Link to="/remotes/new" className="rounded-[var(--radius-control)] bg-brand px-3.5 py-1.5 text-[13px] font-medium text-card shadow-sm hover:bg-brand-hover">+ 添加远端</Link>
        </div>
      </div>

      <div className="overflow-hidden rounded-[var(--radius-card)] border border-border bg-card shadow-[var(--shadow-card)]">
        <div className="dm-table-scroll @container">
          <table className="dm-data-table dm-table-remotes text-left">
            <thead>
              <tr className="bg-surface-sub text-[12px] font-semibold uppercase tracking-wide text-text-muted">
                <th className="dm-pin-1 px-3.5 py-2.5">名称</th><th className="dm-pin-2 px-3.5 py-2.5">类型</th><th className="px-3.5 py-2.5">SFTP</th><th className="px-3.5 py-2.5">区域</th><th className="px-3.5 py-2.5">参数</th><th className="px-3.5 py-2.5">认证用户</th><th className="px-3.5 py-2.5">路径别名</th><th className="px-3.5 py-2.5">同步状态</th><th className="px-3.5 py-2.5">创建时间</th><th className="dm-pin-right px-3.5 py-2.5">操作</th>
              </tr>
            </thead>
            <tbody>
              {isLoading ? (
                <tr><td colSpan={10} className="px-3.5 py-10 text-center text-[13px] text-text-muted">加载中…</td></tr>
              ) : isError && !data ? (
                <ListStateRow columns={10} icon={<RemoteIcon />} error title="远端配置加载失败"
                  action={<button type="button" onClick={refresh}>重新加载</button>} />
              ) : remotes.length === 0 ? (
                <ListStateRow columns={10} icon={<RemoteIcon />} title="暂无远端配置"
                  action={<Link to="/remotes/new">配置第一个远端</Link>} />
              ) : remotes.map((r) => {
                const paramText = r.type === 'local'
                  ? [
                      r.mount_points?.length ? `挂载点=${r.mount_points.join(', ')}` : '',
                      r.params?.sftp_enabled === 'true' ? `SFTP=${r.params.user || ''}@${r.params.host || ''}` : '',
                    ].filter(Boolean).join('；')
                  : maskedParamLines(r.params).join(', ')
                const regionName = regions.find((x) => x.code === r.params?.dm_region)?.name || r.params?.dm_region || '—'
                const syncing = r.sync?.status === 'running'
                return (
                  <tr key={r.id} className="border-b border-border text-[13px] text-text-body transition-colors hover:bg-surface-sub">
                    <td className="dm-pin-1 px-3.5 py-2.5 align-top font-mono text-[13px] font-semibold text-text"><Link to={`/remotes/${encodeURIComponent(r.id)}`} title={`查看 ${r.name} 详情`} className="block truncate text-brand hover:underline">{r.name}</Link></td>
                    <td className="dm-pin-2 px-3.5 py-2.5 align-top">
                      <span className={`rounded-[var(--radius-control)] px-2 py-0.5 text-[13px] font-medium ${REMOTE_TYPE_META[r.type.toLowerCase()] || 'bg-surface-sub text-text-sub'}`}>{REMOTE_TYPE_LABEL[r.type.toLowerCase()] || r.type.toUpperCase()}</span>
                    </td>
                    <td className="px-3.5 py-2.5 align-top">
                      {r.type === 's3'
                        ? <span className="text-[13px] text-text-muted">—</span>
                        : r.params?.sftp_enabled === 'true'
                          ? <span className="rounded-[var(--radius-control)] bg-info-bg px-2 py-0.5 text-[13px] font-medium text-brand">已开启</span>
                          : <span className="text-[13px] text-text-muted">未开启</span>}
                    </td>
                    <td className="px-3.5 py-2.5 align-top text-[13px] text-text-sub">{regionName}</td>
                    <td className="overflow-hidden px-3.5 py-2.5 align-top text-[13px] text-text-sub">
                      {r.type === 'local' ? (
                        <StackedCell
                          headline={r.mount_points?.length
                            ? <span className="rounded-[var(--radius-control)] bg-surface-sub px-1.5 py-0.5 text-[12px] font-medium text-text-sub">{r.mount_points.length} 个挂载点</span>
                            : undefined}
                          detail={paramText}
                        />
                      ) : (
                        <StackedCell detail={paramText} />
                      )}
                    </td>
                    <td className="overflow-hidden px-3.5 py-2.5 align-top text-[13px] text-text-sub">
                      {Array.isArray(r.allowed_users)
                        ? r.allowed_users.length === 0
                          ? <span className="text-[13px] text-text-muted">全部用户</span>
                          : <UserListCell users={r.allowed_users} />
                        : <span className="text-[13px] text-text-muted" title="非管理员不可见">—</span>}
                    </td>
                    <td className="overflow-hidden px-3.5 py-2.5 align-top text-[13px] text-text-sub">
                      {(() => {
                        const alias = (r.params?.dm_path_display || '').trim()
                        const prefix = (r.params?.dm_path_actual || '').trim()
                        if (!alias || !prefix) return <span className="text-[13px] text-text-muted">—</span>
                        return (
                          <StackedCell
                            headline={<span className="min-w-0 truncate font-mono text-[12.5px] font-medium text-brand" title={alias}>{alias}</span>}
                            detail={prefix}
                            detailTitle={`${alias} → ${prefix}`}
                          />
                        )
                      })()}
                    </td>
                    <td className="px-3.5 py-2.5 align-top"><RemoteSyncStatus remote={r} /></td>
                    <td className="px-3.5 py-2.5 align-top text-[13px] whitespace-nowrap text-text-sub">{new Date(r.created_at).toLocaleString('zh-CN', { hour12: false })}</td>
                    <td className="dm-pin-right px-3.5 py-2.5 align-top">
                      <div className="flex flex-nowrap gap-1">
                        <Link to={`/remotes/${encodeURIComponent(r.id)}/clone`} className="rounded-[var(--radius-control)] border border-border-strong px-2 py-1 text-[13px] text-text-sub hover:border-text-hint hover:text-brand">复制</Link>
                        {syncing ? <button disabled title="等待远端同步完成" className="rounded-[var(--radius-control)] border border-border-strong px-2 py-1 text-[13px] text-text-muted">修改</button> : <Link to={`/remotes/${encodeURIComponent(r.id)}/edit`} className="rounded-[var(--radius-control)] border border-border-strong px-2 py-1 text-[13px] text-text-sub hover:border-text-hint hover:text-brand">修改</Link>}
                        <button type="button" disabled={syncing} onClick={() => remove(r)} className="rounded-[var(--radius-control)] border border-danger-border px-2 py-1 text-[13px] text-failed hover:bg-danger-bg disabled:cursor-not-allowed disabled:opacity-40">删除</button>
                      </div>
                    </td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>

        <Pager
          page={page}
          totalPages={totalPages}
          start={(page - 1) * size + 1}
          end={Math.min(page * size, total)}
          total={total}
          onPage={setPage}
        />
      </div>
    </div>
  )
}
