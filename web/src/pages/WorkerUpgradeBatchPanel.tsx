import { connected } from '@/lib/workerState'
import { useRef, useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { Link, useSearchParams } from 'react-router-dom'
import { createWorkerUpgradeBatch, getWorkerUpgradeBatch, releaseWorkerUpgradeSlot, withdrawWaitingWorkerUpgrades } from '@/api/workers'
import type { Worker } from '@/api/types'
import { alertDialog, confirmDialog } from '@/components/shared/ConfirmDialog'
import { toast } from '@/components/shared/Toast'
import { hasAgentUpgrade, upgradeStatus } from '@/lib/workerUpgrade'

export function WorkerUpgradeBatchPanel({ selected, onQueued }: { selected: Worker[]; onQueued: () => void }) {
  const [params, setParams] = useSearchParams()
  const id = params.get('upgrade_batch') ?? ''
  const [limit, setLimit] = useState('1')
  const [busy, setBusy] = useState(false)
  const request = useRef({ selection: '', id: '' })
  const client = useQueryClient()
  const batchQuery = useQuery({
    queryKey: ['worker-upgrade-batch', id],
    queryFn: () => getWorkerUpgradeBatch(id),
    enabled: Boolean(id),
    refetchInterval: ({ state }) => state.data?.items.every(i => !['waiting', 'queued', 'running', 'unknown'].includes(i.status)) ? false : 5000,
  })
  const eligible = selected.filter(w => connected(w) && hasAgentUpgrade(w))
  const max = Number(limit)
  function showBatch(id: string) {
    setParams(current => {
      const next = new URLSearchParams(current)
      if (id) next.set('upgrade_batch', id)
      else next.delete('upgrade_batch')
      return next
    })
  }

  async function submit() {
    const targets = eligible.map(w => ({ worker_id: w.id, target_version: w.available_agent_version! }))
    const ok = await confirmDialog({
      title: '批量升级 Agent',
      message: <><p>本批升级 {targets.length} 台，最多同时升级 {max} 台。正在运行的 rclone 传输会继续。</p>
        <ul className="max-h-52 overflow-y-auto">{targets.map(t => <li key={t.worker_id}>{t.worker_id} → {t.target_version}</li>)}</ul></>,
      confirmText: '确认升级',
    })
    if (!ok) return
    setBusy(true)
    try {
      const selection = JSON.stringify([targets, max])
      if (request.current.selection !== selection) {
        // getRandomValues also works when the admin console is served over HTTP.
        const bytes = crypto.getRandomValues(new Uint8Array(16))
        bytes[6] = (bytes[6] & 15) | 64
        bytes[8] = (bytes[8] & 63) | 128
        const hex = Array.from(bytes, n => n.toString(16).padStart(2, '0')).join('')
        request.current = { selection, id: [hex.slice(0,8),hex.slice(8,12),hex.slice(12,16),hex.slice(16,20),hex.slice(20)].join('-') }
      }
      const batch = await createWorkerUpgradeBatch(request.current.id, max, targets)
      client.setQueryData(['worker-upgrade-batch', batch.batch_id], batch)
      showBatch(batch.batch_id)
      request.current.selection = ''
      onQueued()
      await client.invalidateQueries({ queryKey: ['worker-upgrade'] })
    } catch (err) {
      await alertDialog({ title: '提交批量升级失败', message: <div className="max-h-64 overflow-y-auto break-words">{(err as Error).message}</div>, tone: 'warning' })
    } finally { setBusy(false) }
  }

  async function withdraw() {
    if (!(await confirmDialog({ title: '撤回排队节点', message: '确认撤回本批所有仍在等待并发名额的节点？已获得名额的节点会继续升级。', confirmText: '确认撤回' }))) return
    setBusy(true)
    try {
      client.setQueryData(['worker-upgrade-batch', id], await withdrawWaitingWorkerUpgrades(id))
      await client.invalidateQueries({ queryKey: ['worker-upgrade'] })
    } catch (err) {
      toast(`撤回失败：${(err as Error).message}`, 'error')
    } finally { setBusy(false) }
  }

  async function releaseSlot(worker: string, command: string) {
    if (!(await confirmDialog({ title: '释放批次名额', message: `请先核实 ${worker} 的升级情况。释放后其他节点可以开始升级，原升级可能仍在执行。迟到的结果仍会显示在本批次。`, confirmText: '释放名额' }))) return
    setBusy(true)
    try {
      client.setQueryData(['worker-upgrade-batch', id], await releaseWorkerUpgradeSlot(id, command))
    } catch (err) {
      toast(`释放失败：${(err as Error).message}`, 'error')
    } finally { setBusy(false) }
  }

  return <>
    {selected.length > 0 && <div className="mb-3 flex flex-wrap items-center gap-3 text-sm">
      <label>最大并发 <input aria-label="升级最大并发" type="number" min="1" max="10" value={limit} onChange={e => setLimit(e.target.value)} className="w-16 rounded-[var(--radius-control)] border px-2 py-1" /></label>
      <button type="button" onClick={submit} disabled={busy || !eligible.length || eligible.length > 100 || !Number.isInteger(max) || max < 1 || max > 10} className="rounded-[var(--radius-control)] border border-brand-border px-3 py-1 text-brand-hover disabled:opacity-50">批量升级 Agent（{eligible.length} 台）</button>
      {eligible.length > 100 && <span>每批最多 100 台</span>}
    </div>}
    {id && <section className="mb-3 rounded-[var(--radius-control)] border p-3 text-sm" aria-label="批次进度">
      <div className="flex justify-between"><strong>Agent 升级批次{batchQuery.data && ` · 并发 ${batchQuery.data.max_concurrent}`}</strong><div className="flex gap-3">{batchQuery.data?.items.some(i => i.status === 'waiting') && <button onClick={withdraw} disabled={busy}>撤回排队节点</button>}<button onClick={() => showBatch('')}>收起</button></div></div>
      {batchQuery.isLoading && <p>正在读取批次…</p>}
      {batchQuery.isError && <p>读取批次失败 · <button onClick={() => batchQuery.refetch()}>重新加载</button></p>}
      <ul className="max-h-64 overflow-y-auto">{batchQuery.data?.items.map(item => <li key={item.worker_id} className="mt-2 flex flex-wrap gap-3">
        <Link to={`/workers/${encodeURIComponent(item.worker_id)}`} className="text-brand-hover">{item.worker_id}</Link>
        <span>{item.target_version}</span><span title={item.detail}>{upgradeStatus[item.status] || item.status}</span>
        {item.status === 'unknown' && item.slot_released && <span>名额已释放</span>}
        {item.status === 'unknown' && !item.slot_released && item.command_id && <button disabled={busy} onClick={() => releaseSlot(item.worker_id, item.command_id!)}>释放名额</button>}
        {['skipped','failed','expired','rolled_back','interrupted'].includes(item.status) &&
          <Link to={`/workers/${encodeURIComponent(item.worker_id)}`} className="text-brand-hover">查看并单独重试</Link>}
      </li>)}</ul>
    </section>}
  </>
}
