import { useQuery, useQueryClient } from '@tanstack/react-query'
import { useMemo, useState } from 'react'
import { listPools, createPool, updatePool, deletePool, setPoolMembers, setPoolWorkers, DEFAULT_POOL } from '@/api/pools'
import { listWorkers } from '@/api/workers'
import type { PoolItem } from '@/api/types'
import { toast } from '@/components/shared/Toast'
import { StatusBadge } from '@/components/shared/StatusBadge'
import { RefreshButton } from '@/components/shared/RefreshButton'
import { confirmDialog } from '@/components/shared/ConfirmDialog'
import { usableWorker } from '@/lib/stats'

type FormMode = 'create' | 'rename' | 'members' | 'workers'

const panelClass = 'rounded-[var(--radius-card)] border border-border bg-card p-4 shadow-[var(--shadow-card)]'

function parseUsernames(raw: string) {
  const names = new Set<string>()
  for (const part of raw.split(/[\s,，;；]+/)) {
    const name = part.trim().toLowerCase()
    if (name) names.add(name)
  }
  return [...names].sort()
}

export function PoolsPage() {
  const queryClient = useQueryClient()
  const { data, isLoading } = useQuery({ queryKey: ['pools'], queryFn: listPools })
  const workersQuery = useQuery({ queryKey: ['workers'], queryFn: listWorkers })
  const pools = data?.items ?? []
  const workers = useMemo(() => [...(workersQuery.data ?? [])].sort((a, b) => a.id.localeCompare(b.id)), [workersQuery.data])

  const poolNames = useMemo(() => new Map(pools.map((p) => [p.code, p.name])), [pools])
  const schedulableCounts = useMemo(() => {
    const counts = new Map<string, number>()
    for (const worker of workers) {
      if (!usableWorker(worker)) continue
      const code = worker.pool || DEFAULT_POOL
      counts.set(code, (counts.get(code) ?? 0) + 1)
    }
    return counts
  }, [workers])

  const [mode, setMode] = useState<FormMode | null>(null)
  const [editing, setEditing] = useState<PoolItem | null>(null)
  const [code, setCode] = useState('')
  const [name, setName] = useState('')
  const [membersText, setMembersText] = useState('')
  const [workerSelection, setWorkerSelection] = useState<Set<string>>(new Set())
  const [saving, setSaving] = useState(false)
  async function refresh() {
    await Promise.all([
      queryClient.invalidateQueries({ queryKey: ['pools'] }),
      queryClient.invalidateQueries({ queryKey: ['workers'] }),
    ])
  }

  function open(next: FormMode, pool: PoolItem | null) {
    setMode(next)
    setEditing(pool)
    setCode(pool?.code ?? '')
    setName(pool?.name ?? '')
    setMembersText((pool?.members ?? []).join('\n'))
    setWorkerSelection(new Set(pool?.worker_ids ?? []))
  }

  function close() {
    setMode(null)
    setEditing(null)
  }

  async function submit() {
    if (saving) return
    setSaving(true)
    try {
      if (mode === 'create') {
        const body = { code: code.trim().toLowerCase(), name: name.trim() }
        if (!body.code || !body.name) { toast('请填写资源池名称和标识', 'warn'); return }
        await createPool(body)
        toast('资源池已创建', 'success')
      } else if (mode === 'rename' && editing) {
        if (!name.trim()) { toast('请填写资源池名称', 'warn'); return }
        await updatePool(editing.id, { name: name.trim() })
        toast('资源池已更新', 'success')
      } else if (mode === 'members' && editing) {
        await setPoolMembers(editing.id, parseUsernames(membersText))
        toast('成员已更新', 'success')
      } else if (mode === 'workers' && editing) {
        await setPoolWorkers(editing.id, [...workerSelection].sort())
        toast('工作节点已更新', 'success')
      }
      close()
      await refresh()
    } catch (e) {
      toast(`保存失败: ${(e as Error).message}`, 'error')
    } finally {
      setSaving(false)
    }
  }

  async function remove(pool: PoolItem) {
    if (!(await confirmDialog({ title: '删除资源池', message: `确认删除资源池“${pool.name}”？`, tone: 'danger', confirmText: '删除' }))) return
    try {
      await deletePool(pool.id)
      toast('资源池已删除', 'success')
      await refresh()
    } catch (e) {
      toast(`删除失败: ${(e as Error).message}`, 'error')
    }
  }

  function toggleWorker(id: string) {
    setWorkerSelection((prev) => {
      const next = new Set(prev)
      if (next.has(id)) next.delete(id)
      else next.add(id)
      return next
    })
  }

  const formTitle = mode === 'create' ? '添加资源池'
    : mode === 'rename' ? `修改资源池“${editing?.name}”`
    : mode === 'members' ? `编辑成员：${editing?.name}`
    : `分配工作节点：${editing?.name}`
  return (
    <div className="w-full">
      <div className="mb-5 flex flex-wrap items-end gap-3">
        <h1 className="font-serif text-[22px] font-semibold leading-7 tracking-tight text-text">资源池</h1>
        <span className="text-[13px] text-text-muted">专属资源池的成员优先使用池内工作节点，无法调度时溢出到默认资源池</span>
        <div className="ml-auto flex items-center gap-2">
          <RefreshButton onClick={refresh} />
          <button type="button" onClick={() => open('create', null)} className="rounded-[var(--radius-control)] bg-brand px-3.5 py-1.5 text-[13px] font-medium text-card shadow-sm hover:bg-brand-hover">
            + 添加资源池
          </button>
        </div>
      </div>

      {mode && (
        <div className={`mb-4 ${panelClass}`}>
          <h3 className="mb-3 text-[13px] font-semibold text-text">{formTitle}</h3>
          {(mode === 'create' || mode === 'rename') && (
            <div className="mb-3 flex flex-wrap gap-4">
              <label className="block w-[320px] text-[13px] font-medium text-text-sub">
                资源池名称<span className="text-failed">*</span>
                <input value={name} onChange={(e) => setName(e.target.value)} placeholder="如 业务 A 专属" className="mt-1 w-full rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 text-[13px]" />
              </label>
              <label className="block w-[240px] text-[13px] font-medium text-text-sub">
                资源池标识<span className="text-failed">*</span>
                <input value={code} onChange={(e) => setCode(e.target.value)} disabled={mode === 'rename'} placeholder="如 biz_a" className="mt-1 w-full rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 text-[13px] disabled:bg-surface-sub" />
              </label>
            </div>
          )}
          {mode === 'members' && (
            <label className="mb-3 block text-[13px] font-medium text-text-sub">
              成员用户名
              <textarea value={membersText} onChange={(e) => setMembersText(e.target.value)} rows={6} placeholder="每行一个用户名" className="mt-1 w-full rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 font-mono text-[13px]" />
              <span className="mt-1 block text-[12px] font-normal text-text-muted">一个用户只能属于一个资源池；未分配的用户使用默认资源池。</span>
            </label>
          )}
          {mode === 'workers' && (
            <div className="mb-3">
              <div className="max-h-[320px] overflow-y-auto rounded-[var(--radius-control)] border border-border-strong">
                {workers.length === 0 ? <div className="px-3 py-4 text-[13px] text-text-muted">暂无工作节点</div> : workers.map((worker) => {
                  const current = worker.pool || DEFAULT_POOL
                  const elsewhere = current !== editing?.code && current !== DEFAULT_POOL
                  return (
                    <label key={worker.id} className="flex items-center gap-2 border-b border-surface-sub px-3 py-1.5 text-[13px] last:border-b-0">
                      <input type="checkbox" checked={workerSelection.has(worker.id)} onChange={() => toggleWorker(worker.id)} />
                      <span className="font-mono">{worker.id}</span>
                      <span className="text-text-muted">{worker.region || '未上报区域'}</span>
                      {elsewhere && <span className="text-[12px] text-warn">当前属于 {poolNames.get(current) ?? current}，勾选后将移入</span>}
                    </label>
                  )
                })}
              </div>
              <span className="mt-1 block text-[12px] text-text-muted">取消勾选的工作节点会回到默认资源池。</span>
            </div>
          )}
          <div className="flex justify-end gap-2">
            <button type="button" onClick={close} className="rounded-[var(--radius-control)] border border-border-strong px-3 py-1.5 text-[13px]">取消</button>
            <button type="button" onClick={submit} disabled={saving} className="rounded-[var(--radius-control)] bg-brand px-3 py-1.5 text-[13px] text-card disabled:opacity-60">保存</button>
          </div>
        </div>
      )}
      {isLoading ? (
        <div className={`${panelClass} py-12 text-center text-[13px] text-text-muted`}>加载中…</div>
      ) : (
        <div className="grid grid-cols-1 gap-4 md:grid-cols-2 xl:grid-cols-3">
          {pools.map((pool) => (
            <article key={pool.id} className={`${panelClass} transition-shadow hover:shadow-[0_4px_12px_rgba(23,43,77,0.10)]`}>
              <div className="flex items-start justify-between gap-3">
                <div className="min-w-0">
                  <h2 className="truncate text-[16px] font-semibold text-text" title={pool.name}>{pool.name}</h2>
                  <div className="mt-1 truncate font-mono text-[13px] text-text-muted" title={pool.code}>{pool.code}</div>
                </div>
                <StatusBadge tone={pool.built_in ? 'gray' : 'blue'}>{pool.built_in ? '内置' : '专属'}</StatusBadge>
              </div>

              <dl className="mt-4 grid grid-cols-2 gap-3 border-t border-surface-sub pt-3">
                <div>
                  <dt className="text-[12px] text-text-muted">工作节点</dt>
                  <dd aria-label={`${schedulableCounts.get(pool.code) ?? 0} / ${pool.worker_ids.length}`} className="mt-1 text-[20px] font-semibold tabular-nums text-text">
                    <span className="text-success">{schedulableCounts.get(pool.code) ?? 0}</span>
                    <span> / {pool.worker_ids.length}</span>
                  </dd>
                  <div className="text-[12px] text-text-muted">可调度 / 总数</div>
                </div>
                <div>
                  <dt className="text-[12px] text-text-muted">成员</dt>
                  <dd className="mt-1 text-[20px] font-semibold tabular-nums text-text">{pool.built_in ? '—' : pool.members.length}</dd>
                  <div className="text-[12px] text-text-muted">{pool.built_in ? '未分配用户' : '用户数'}</div>
                </div>
              </dl>

              {!pool.built_in && pool.members.length > 0 && (
                <div className="mt-3 flex flex-wrap gap-1">
                  {pool.members.map((member) => (
                    <span key={member} className="rounded-[var(--radius-control)] bg-surface-sub px-1.5 py-0.5 font-mono text-[12px] text-text-sub">{member}</span>
                  ))}
                </div>
              )}

              <div className="mt-4 flex items-center justify-between border-t border-surface-sub pt-3">
                <span className="text-[12px] text-text-muted">{pool.built_in ? '系统资源池' : pool.created_at ? `创建于 ${new Date(pool.created_at).toLocaleDateString('zh-CN')}` : '专属资源池'}</span>
                {!pool.built_in && (
                  <div className="flex gap-1.5">
                    <button type="button" onClick={() => open('members', pool)} className="rounded-[var(--radius-control)] border border-border-strong px-2 py-1 text-[13px] text-text-sub hover:border-text-hint hover:text-brand">成员</button>
                    <button type="button" onClick={() => open('workers', pool)} className="rounded-[var(--radius-control)] border border-border-strong px-2 py-1 text-[13px] text-text-sub hover:border-text-hint hover:text-brand">工作节点</button>
                    <button type="button" onClick={() => open('rename', pool)} className="rounded-[var(--radius-control)] border border-border-strong px-2 py-1 text-[13px] text-text-sub hover:border-text-hint hover:text-brand">修改</button>
                    <button type="button" onClick={() => remove(pool)} className="rounded-[var(--radius-control)] border border-danger-border px-2 py-1 text-[13px] text-failed hover:bg-danger-bg">删除</button>
                  </div>
                )}
              </div>
            </article>
          ))}
        </div>
      )}
    </div>
  )
}
