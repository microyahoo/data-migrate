import { RegionIcon } from '@/components/layout/icons'
import { ListState } from '@/components/shared/ListState'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { useMemo, useState } from 'react'
import {
  listRegions,
  createRegion,
  updateRegion,
  deleteRegion,
  setRegionLandingTarget,
  clearRegionLandingTarget,
} from '@/api/regions'
import { listAllRemotes } from '@/api/remotes'
import { listWorkers } from '@/api/workers'
import type { RegionItem } from '@/api/types'
import { useAuthStore } from '@/stores/auth'
import { toast } from '@/components/shared/Toast'
import { StatusBadge } from '@/components/shared/StatusBadge'
import { RefreshButton } from '@/components/shared/RefreshButton'
import { confirmDialog } from '@/components/shared/ConfirmDialog'
import { usableWorker } from '@/lib/stats'

function regionBucketHint(remotes: { id: string; params?: Record<string, string> }[], remoteId: string): string {
  // The server may strip landing metadata from non-admin responses, so a
  // missing hint is normal; the bucket stays editable.
  return remotes.find((item) => item.id === remoteId)?.params?.dm_landing_bucket ?? ''
}

const NO_REGION = '__none__'

export function RegionsPage() {
  const queryClient = useQueryClient()
  const isAdmin = useAuthStore((state) => Boolean(state.user?.is_admin))
  const { data, isLoading, isError } = useQuery({
    queryKey: ['regions'],
    queryFn: listRegions,
  })
  const workersQuery = useQuery({
    queryKey: ['workers'],
    queryFn: listWorkers,
  })
  const remotesQuery = useQuery({
    queryKey: ['remotes', 'region-counts'],
    queryFn: listAllRemotes,
  })
  const regions = data?.items ?? []
  const unconfiguredRegions = useMemo(() => regions.filter((region) => !region.manifest_dir), [regions])
  const workers = workersQuery.data ?? []
  const remotes = remotesQuery.data ?? []

  const workerCounts = useMemo(() => {
    const counts = new Map<string, { total: number; schedulable: number }>()
    for (const worker of workers) {
      if (!worker.region) continue
      const count = counts.get(worker.region) ?? { total: 0, schedulable: 0 }
      count.total += 1
      if (usableWorker(worker)) count.schedulable += 1
      counts.set(worker.region, count)
    }
    return counts
  }, [workers])

  const remoteCounts = useMemo(() => {
    const counts = new Map<string, number>()
    for (const remote of remotes) {
      const region = remote.params?.dm_region
      if (region) counts.set(region, (counts.get(region) ?? 0) + 1)
    }
    return counts
  }, [remotes])

  async function refresh() {
    await Promise.all([
      queryClient.invalidateQueries({ queryKey: ['regions'] }),
      queryClient.invalidateQueries({ queryKey: ['workers'] }),
      queryClient.invalidateQueries({ queryKey: ['remotes'] }),
    ])
  }

  const [formOpen, setFormOpen] = useState(false)
  const [editing, setEditing] = useState<RegionItem | null>(null)
  const [code, setCode] = useState('')
  const [name, setName] = useState('')
  const [manifestDir, setManifestDir] = useState('')
  const [landingEditing, setLandingEditing] = useState<RegionItem | null>(null)
  const [landingRegion, setLandingRegion] = useState('')
  const [landingRemoteId, setLandingRemoteId] = useState('')
  const [landingBucket, setLandingBucket] = useState('')
  const s3Remotes = useMemo(() => remotes.filter((item) => item.type === 's3'), [remotes])
  const landingRegionOptions = useMemo(() => {
    const withRemotes = new Set(s3Remotes.map((item) => item.params?.dm_region || NO_REGION))
    const options = regions
      .filter((region) => withRemotes.has(region.code))
      .map((region) => ({ value: region.code, label: `${region.name}（${region.code}）` }))
    for (const value of [...withRemotes].sort()) {
      if (value === NO_REGION) continue
      if (!regions.some((region) => region.code === value)) {
        options.push({ value, label: `${value}（未命名区域）` })
      }
    }
    if (withRemotes.has(NO_REGION)) options.push({ value: NO_REGION, label: '未配置区域' })
    return options
  }, [regions, s3Remotes])
  const landingRemoteOptions = useMemo(() => {
    if (!landingRegion) return []
    return s3Remotes.filter((item) => (item.params?.dm_region || NO_REGION) === landingRegion)
  }, [landingRegion, s3Remotes])

  function openCreate() {
    setEditing(null); setCode(''); setName(''); setManifestDir(''); setFormOpen(true)
  }
  function openEdit(region: RegionItem) {
    setEditing(region); setCode(region.code); setName(region.name); setManifestDir(region.manifest_dir ?? ''); setFormOpen(true)
  }

  async function submit() {
    const body = { code: code.trim().toLowerCase(), name: name.trim(), manifest_dir: manifestDir.trim() }
    if (!body.code || !body.name) { toast('请填写区域名称和标识', 'warn'); return }
    if (body.manifest_dir && !body.manifest_dir.startsWith('/')) { toast('manifest_dir 必须是绝对路径', 'warn'); return }
    try {
      if (editing) {
        await updateRegion(editing.id, { code: editing.code, name: editing.built_in ? editing.name : body.name, manifest_dir: body.manifest_dir })
        toast('区域已更新', 'success')
      } else {
        await createRegion(body)
        toast('区域已创建', 'success')
      }
      setFormOpen(false)
      await queryClient.invalidateQueries({ queryKey: ['regions'] })
    } catch (e) {
      toast(`保存失败: ${(e as Error).message}`, 'error')
    }
  }

  async function remove(region: RegionItem) {
    if (!(await confirmDialog({ title: '删除区域', message: `确认删除区域“${region.name}”？`, tone: 'danger', confirmText: '删除' }))) return
    try {
      await deleteRegion(region.id)
      toast('区域已删除', 'success')
      await queryClient.invalidateQueries({ queryKey: ['regions'] })
    } catch (e) {
      toast(`删除失败: ${(e as Error).message}`, 'error')
    }
  }

  function openLandingTarget(region: RegionItem) {
    setLandingEditing(region)
    const targetRemote = remotes.find((item) => item.id === region.landing_target?.remote_id)
    setLandingRegion(targetRemote ? (targetRemote.params?.dm_region || NO_REGION) : '')
    setLandingRemoteId(region.landing_target?.remote_id ?? '')
    setLandingBucket(region.landing_target?.bucket ?? '')
  }

  function selectLandingRegion(value: string) {
    setLandingRegion(value)
    const selected = remotes.find((item) => item.id === landingRemoteId)
    if (selected && (selected.params?.dm_region || NO_REGION) !== value) {
      setLandingRemoteId('')
      setLandingBucket('')
    }
  }

  function selectLandingRemote(remoteId: string) {
    setLandingRemoteId(remoteId)
    // dm_landing_bucket 是服务端管理的远端级归档桶；选择已有目标远端时回填。
    // 当前目标远端优先用区域列表里的 bucket，避免远端列表尚未刷新时清空输入。
    const current = landingEditing?.landing_target
    const currentBucket = current?.remote_id === remoteId ? current.bucket : ''
    setLandingBucket(regionBucketHint(remotes, remoteId) || currentBucket)
  }

  async function submitLandingTarget() {
    if (!landingEditing) return
    if (!landingRegion) { toast('请选择目标端区域', 'warn'); return }
    if (!landingRemoteId) { toast('请选择默认归档目标端远端', 'warn'); return }
    if (!landingBucket.trim()) { toast('请填写归档存储桶名', 'warn'); return }
    try {
      await setRegionLandingTarget(landingEditing.code, { remote_id: landingRemoteId, bucket: landingBucket.trim() })
      toast('默认归档目标端已更新', 'success')
      setLandingEditing(null)
      await queryClient.invalidateQueries({ queryKey: ['regions'] })
      await queryClient.invalidateQueries({ queryKey: ['remotes'] })
    } catch (e) {
      toast(`保存失败: ${(e as Error).message}`, 'error')
    }
  }

  async function clearLandingTarget(region: RegionItem) {
    if (!(await confirmDialog({ title: '清除默认归档目标端', message: `确认清除区域“${region.name}”的默认归档目标端？`, tone: 'danger', confirmText: '清除' }))) return
    try {
      await clearRegionLandingTarget(region.code)
      toast('默认归档目标端已清除', 'success')
      setLandingEditing(null)
      await queryClient.invalidateQueries({ queryKey: ['regions'] })
      await queryClient.invalidateQueries({ queryKey: ['remotes'] })
    } catch (e) {
      toast(`清除失败: ${(e as Error).message}`, 'error')
    }
  }

  const statsLoading = workersQuery.isLoading || remotesQuery.isLoading

  return (
    <div className="w-full">
      <div className="mb-5 flex flex-wrap items-end gap-3">
        <h1 className="font-serif text-[22px] font-semibold leading-7 tracking-tight text-text">区域管理</h1>
        <span className="text-[13px] text-text-muted">维护工作节点与存储远端使用的调度区域</span>
        <div className="ml-auto flex items-center gap-2">
          <RefreshButton onClick={refresh} />
          <button type="button" onClick={openCreate} className="rounded-[var(--radius-control)] bg-brand px-3.5 py-1.5 text-[13px] font-medium text-card shadow-sm hover:bg-brand-hover">
            + 添加区域
          </button>
        </div>
      </div>

      {formOpen && (
        <div className="mb-4 rounded-[var(--radius-card)] border border-border bg-card p-4 shadow-[var(--shadow-card)]">
            <h3 className="mb-3 text-[13px] font-semibold text-text">{editing ? '修改区域' : '添加区域'}</h3>
            <div className="mb-3 flex flex-wrap gap-4">
              <label className="block w-[320px] text-[13px] font-medium text-text-sub">
                区域名称<span className="text-failed">*</span>
                <input value={name} onChange={(e) => setName(e.target.value)} disabled={!!editing?.built_in} placeholder="如 华为云" className="mt-1 w-full rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 text-[13px] disabled:bg-surface-sub" />
              </label>
              <label className="block w-[240px] text-[13px] font-medium text-text-sub">
                区域标识<span className="text-failed">*</span>
                <input value={code} onChange={(e) => setCode(e.target.value)} disabled={!!editing} placeholder="如 huawei" pattern="[a-z0-9][a-z0-9._-]{0,63}" className="mt-1 w-full rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 text-[13px] disabled:bg-surface-sub" />
              </label>
              <label className="block w-[320px] text-[13px] font-medium text-text-sub">
                清单目录 manifest_dir
                <input value={manifestDir} onChange={(e) => setManifestDir(e.target.value)} placeholder="如 /mnt/nas/dataflux-manifests（挂载点下的子目录，不能和 worker_dir 同路径；留空用 worker_dir）" className="mt-1 w-full rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 font-mono text-[13px]" />
              </label>
            </div>
            <div className="flex justify-end gap-2">
              <button type="button" onClick={() => setFormOpen(false)} className="rounded-[var(--radius-control)] border border-border-strong px-3 py-1.5 text-[13px]">取消</button>
              <button type="button" onClick={submit} className="rounded-[var(--radius-control)] bg-brand px-3 py-1.5 text-[13px] text-card">保存区域</button>
            </div>
        </div>
      )}

      {landingEditing && (
        <div className="mb-4 rounded-[var(--radius-card)] border border-border bg-card p-4 shadow-[var(--shadow-card)]">
          <h3 className="mb-3 text-[13px] font-semibold text-text">
            设置“{landingEditing.name}”的默认归档目标端
          </h3>
          <div className="mb-3 flex flex-wrap gap-4">
            <label className="block w-[320px] text-[13px] font-medium text-text-sub">
              目标端区域<span className="text-failed">*</span>
              <select value={landingRegion} onChange={(e) => selectLandingRegion(e.target.value)} className="mt-1 w-full rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-1.5 text-[13px]">
                <option value="">请选择区域…</option>
                {landingRegionOptions.map((region) => (
                  <option key={region.value} value={region.value}>{region.label}</option>
                ))}
              </select>
            </label>
            <label className="block w-[320px] text-[13px] font-medium text-text-sub">
              目标远端<span className="text-failed">*</span>
              <select value={landingRemoteId} onChange={(e) => selectLandingRemote(e.target.value)} disabled={!landingRegion} className="mt-1 w-full rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-1.5 text-[13px] disabled:bg-surface-sub">
                <option value="">请选择 S3 远端…</option>
                {landingRemoteOptions.map((remote) => (
                  <option key={remote.id} value={remote.id}>{remote.name}</option>
                ))}
              </select>
            </label>
            <label className="block w-[320px] text-[13px] font-medium text-text-sub">
              归档存储桶名<span className="text-failed">*</span>
              <input value={landingBucket} onChange={(e) => setLandingBucket(e.target.value)} placeholder="如 cfs-archive" className="mt-1 w-full rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 text-[13px]" />
            </label>
          </div>
          <p className="mb-3 text-[12px] leading-5 text-text-muted">
            先按区域筛选目标远端，避免多个区域存在同名远端时选错。同一个目标远端和同一个桶可以绑定多个源端区域。未填写 landing 任务目标端时，归档路径为
            <code className="mx-1 rounded-[var(--radius-control)] bg-surface-sub px-1">{landingEditing.code}/&lt;任务 ID&gt;/</code>。
          </p>
          <div className="flex justify-end gap-2">
            <button type="button" onClick={() => setLandingEditing(null)} className="rounded-[var(--radius-control)] border border-border-strong px-3 py-1.5 text-[13px]">取消</button>
            <button type="button" onClick={submitLandingTarget} className="rounded-[var(--radius-control)] bg-brand px-3 py-1.5 text-[13px] text-card">保存默认归档目标端</button>
          </div>
        </div>
      )}

      {!isLoading && unconfiguredRegions.length > 0 && (
        <div className="mb-4 rounded-[var(--radius-control)] border border-warn-border bg-warn-bg px-3.5 py-2.5 text-[13px] leading-6 text-warn">
          ⚠ {unconfiguredRegions.length > 1 ? `${unconfiguredRegions.length} 个区域` : '区域'}
          {unconfiguredRegions.map((region) => region.name).join('、')}
          未配置 manifest_dir：清单产物会写入 worker_dir，且不会被自动清理；请为每个 region 配置挂载点下的共享子目录。
        </div>
      )}

      {isLoading ? (
        <div className="rounded-[var(--radius-card)] border border-border bg-card px-4 py-12 text-center text-[13px] text-text-muted shadow-[var(--shadow-card)]">加载中…</div>
      ) : isError && !data ? (
        <ListState icon={<RegionIcon />} error title="区域加载失败" action={<button type="button" onClick={refresh}>重新加载</button>} />
      ) : regions.length === 0 ? (
        <ListState icon={<RegionIcon />} title="暂无区域" hint="添加区域后，可在这里查看节点和远端数量" />
      ) : (
        <div className="grid grid-cols-1 gap-4 md:grid-cols-2 xl:grid-cols-3">
          {regions.map((region) => {
            const workerCount = workerCounts.get(region.code)
            const remoteCount = remoteCounts.get(region.code) ?? 0
            return (
              <article key={region.id} className="flex min-w-0 flex-col rounded-[var(--radius-card)] border border-border bg-card p-4 shadow-[var(--shadow-card)] transition-shadow hover:shadow-[0_4px_12px_rgba(23,43,77,0.10)]">
                <div className="flex items-start justify-between gap-3">
                  <div className="min-w-0">
                    <h2 className="truncate text-[16px] font-semibold text-text" title={region.name}>{region.name}</h2>
                    <div className="mt-1 truncate font-mono text-[13px] text-text-muted" title={region.code}>{region.code}</div>
                    <div
                      className={region.manifest_dir
                        ? 'mt-1 truncate font-mono text-[12px] text-text-muted'
                        : 'mt-1 truncate font-mono text-[12px] font-medium text-warn'}
                      title={region.manifest_dir || '未配置时清单会写入 worker_dir，且不会被自动清理'}
                    >
                      manifest_dir: {region.manifest_dir || '未配置（清单写入 worker_dir）'}
                    </div>
                  </div>
                  <StatusBadge tone={region.built_in ? 'gray' : 'blue'}>{region.built_in ? '内置' : '自定义'}</StatusBadge>
                </div>

                {region.warnings?.length ? (
                  <div className="mt-3 space-y-1 rounded-[var(--radius-control)] border border-warn-border bg-warn-bg px-2.5 py-2 text-[12px] leading-5 text-warn">
                    {region.warnings.map((warning) => <div key={warning} className="break-words">⚠ {warning}</div>)}
                  </div>
                ) : null}

                <div className="mt-auto pt-4">
                  <dl className="grid grid-cols-2 gap-3 border-t border-surface-sub pt-3">
                    <div>
                      <dt className="text-[12px] text-text-muted">工作节点</dt>
                      <dd
                        aria-label={statsLoading ? '加载中' : `${workerCount?.schedulable ?? 0} / ${workerCount?.total ?? 0}`}
                        className="mt-1 text-[20px] font-semibold tabular-nums text-text"
                      >
                        {statsLoading ? '—' : (
                          <>
                            <span className="text-success">{workerCount?.schedulable ?? 0}</span>
                            <span> / {workerCount?.total ?? 0}</span>
                          </>
                        )}
                      </dd>
                      <div className="text-[12px] text-text-muted">可调度 / 总数</div>
                    </div>
                    <div>
                      <dt className="text-[12px] text-text-muted">远端</dt>
                      <dd className="mt-1 text-[20px] font-semibold tabular-nums text-text">{statsLoading ? '—' : remoteCount}</dd>
                      <div className="text-[12px] text-text-muted">已配置数量</div>
                    </div>
                  </dl>
                </div>

                {isAdmin && (
                  <div className="mt-3 rounded-[var(--radius-control)] border border-border bg-surface-sub px-2.5 py-2 text-[12px] leading-5 text-text-sub">
                    <div className="text-text-muted">默认归档目标端</div>
                    {region.landing_target ? (
                      <div className="truncate font-mono text-text" title={`${region.landing_target.remote_name}:${region.landing_target.bucket}`}>
                        {region.landing_target.remote_name}:{region.landing_target.bucket}
                      </div>
                    ) : (
                      <div className="text-text-muted">未设置</div>
                    )}
                    <div className="mt-1.5 flex gap-1.5">
                      <button type="button" onClick={() => openLandingTarget(region)} className="rounded-[var(--radius-control)] border border-border-strong px-2 py-0.5 text-[12px] text-text-sub hover:border-text-hint hover:text-brand">
                        {region.landing_target ? '修改默认目标端' : '设置默认目标端'}
                      </button>
                      {region.landing_target && (
                        <button type="button" onClick={() => clearLandingTarget(region)} className="rounded-[var(--radius-control)] border border-danger-border px-2 py-0.5 text-[12px] text-failed hover:bg-danger-bg">
                          清除
                        </button>
                      )}
                    </div>
                  </div>
                )}

                <div className="mt-4 flex items-center justify-between border-t border-surface-sub pt-3">
                  <span className="text-[12px] text-text-muted">{region.built_in ? '系统区域' : region.created_at ? `创建于 ${new Date(region.created_at).toLocaleDateString('zh-CN')}` : '自定义区域'}</span>
                  <div className="flex gap-1.5">
                    <button type="button" onClick={() => openEdit(region)} className="rounded-[var(--radius-control)] border border-border-strong px-2 py-1 text-[13px] text-text-sub hover:border-text-hint hover:text-brand">修改</button>
                    {!region.built_in && (
                      <button type="button" onClick={() => remove(region)} className="rounded-[var(--radius-control)] border border-danger-border px-2 py-1 text-[13px] text-failed hover:bg-danger-bg">删除</button>
                    )}
                  </div>
                </div>
              </article>
            )
          })}
        </div>
      )}
    </div>
  )
}
